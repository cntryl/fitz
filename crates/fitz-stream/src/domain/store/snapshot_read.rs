//! Portable capture reads one storage snapshot and releases each page to its caller.
use super::{
    encode_resource_meta_key, KeyPrefix, ReadResourceParams, ResourceMetaValue, StreamStore,
};
use crate::domain::protocol::StreamReadItem;
use crate::snapshot::{
    SnapshotDomain, SnapshotSelector, SnapshotStreamRecord, SnapshotStreamResource,
};
use cntryl_midge::{CacheFill, Query, Transaction};

impl StreamStore {
    pub(in crate::domain) fn visit_snapshot(
        &self,
        selector: &SnapshotSelector,
        mut visit: impl FnMut(SnapshotStreamResource) -> Result<(), String>,
    ) -> Result<(), String> {
        crate::domain::route_grammar::validate_snapshot_route(selector.route_pattern())?;
        if selector.domain() != SnapshotDomain::Stream {
            return Err("Stream snapshot requires a Stream selector".into());
        }

        let family = selector.route_family().as_u64();
        let txn = super::read_support::begin_read_tx(self, family, "Stream snapshot")?;
        let now_epoch_ms = self.now_epoch_ms();
        if selector.is_exact_resource() {
            let path = selector.route_pattern().trim_start_matches("stream://");
            let mut parts = path.split('/');
            let (Some(realm), Some(area), Some(resource)) =
                (parts.next(), parts.next(), parts.next())
            else {
                return Err("invalid concrete Stream snapshot selector".into());
            };
            let next_offset =
                self.load_next_resource_offset_from_txn(&txn, family, realm, area, resource)?;
            return self.visit_snapshot_resource(
                &txn,
                family,
                (realm, area, resource),
                next_offset,
                now_epoch_ms,
                &mut visit,
            );
        }

        Self::for_each_snapshot_resource(&txn, selector, |(realm, area, resource), next_offset| {
            self.visit_snapshot_resource(
                &txn,
                family,
                (&realm, &area, &resource),
                next_offset,
                now_epoch_ms,
                &mut visit,
            )
        })
    }

    pub(in crate::domain) fn validate_snapshot_destination(
        &self,
        selector: &SnapshotSelector,
    ) -> Result<(), String> {
        if selector.is_exact_resource() {
            // Restore checks the artifact's exact resource through a point read.
            return Ok(());
        }
        let txn = super::read_support::begin_read_tx(
            self,
            selector.route_family().as_u64(),
            "snapshot destination",
        )?;
        Self::for_each_snapshot_resource(&txn, selector, |(realm, area, resource), _| {
            Err(format!("Stream snapshot destination contains matching history at stream://{realm}/{area}/{resource}"))
        })
    }

    fn for_each_snapshot_resource(
        txn: &Transaction,
        selector: &SnapshotSelector,
        mut visit: impl FnMut((String, String, String), u64) -> Result<(), String>,
    ) -> Result<(), String> {
        let pattern = selector.route_pattern().trim_start_matches("stream://");
        let mut parts = pattern.split('/');
        let literal_realm = parts.next().filter(|part| !part.contains('*'));
        let literal_area = parts.next().filter(|part| !part.contains('*'));
        let mut read =
            |row: cntryl_midge::MidgeResult<(bytes::Bytes, bytes::Bytes)>| -> Result<(), String> {
                let (key, value) =
                    row.map_err(|error| format!("read Stream snapshot catalog: {error}"))?;
                let Ok(path) =
                    Self::resource_identity_from_key(KeyPrefix::ResourceMeta as u8, &key)
                else {
                    return Ok(());
                };
                let route = format!("stream://{}/{}/{}", path.0, path.1, path.2);
                if selector.matches(SnapshotDomain::Stream, selector.route_family(), &route) {
                    let meta = ResourceMetaValue::decode(&value)?;
                    if meta.next_offset > 0 {
                        visit(path, meta.next_offset)?;
                    }
                }
                Ok(())
            };
        if let Some(realm) = literal_realm {
            let prefix = literal_area.map_or_else(
                || super::inventory::resource_meta_prefix(realm),
                |area| encode_resource_meta_key(realm, area, ""),
            );
            let query = Query::new()
                .prefix(bytes::Bytes::from(prefix))
                .cache_fill(CacheFill::Bypass);
            for row in txn
                .scan(&query)
                .map_err(|error| format!("scan Stream snapshot scope: {error}"))?
            {
                read(row)?;
            }
        } else {
            let rows = fitz_storage::storage::domain_scan::scan_domain_marker_rows(
                txn,
                fitz_storage::utils::storage_key::DomainKeyspace::Stream,
                |marker| marker == KeyPrefix::ResourceMeta as u8,
            )
            .map_err(|error| format!("scan Stream snapshot catalog: {error}"))?;
            for row in rows {
                read(row)?;
            }
        }
        Ok(())
    }

    fn visit_snapshot_resource(
        &self,
        txn: &Transaction,
        family: u64,
        scope: (&str, &str, &str),
        watermark: u64,
        now_epoch_ms: u64,
        visit: &mut impl FnMut(SnapshotStreamResource) -> Result<(), String>,
    ) -> Result<(), String> {
        let (realm, area, resource) = scope;
        let route = format!("stream://{realm}/{area}/{resource}");
        let mut from_offset = 0;
        loop {
            let (items, cursor) = self.read_resource_from_snapshot(
                txn,
                &ReadResourceParams {
                    family,
                    realm,
                    area,
                    resource,
                    from_offset,
                    limit: 64,
                    max_bytes: Some(2 * 1024 * 1024),
                },
                None,
                now_epoch_ms,
            )?;
            let records = items
                .into_iter()
                .map(|item| {
                    let StreamReadItem::Event(record) = item else {
                        return Err("Stream snapshot read returned a filtered marker".into());
                    };
                    if record.resource_offset >= watermark {
                        return Err("Stream snapshot record exceeds captured watermark".into());
                    }
                    Ok(SnapshotStreamRecord {
                        body: record.body.to_vec(),
                        metadata: record.metadata.map(|meta| meta.to_vec()),
                    })
                })
                .collect::<Result<Vec<_>, String>>()?;
            if !records.is_empty() || from_offset == 0 {
                visit(SnapshotStreamResource {
                    route: route.clone(),
                    captured_watermark: watermark,
                    records,
                })?;
            }
            if !cursor.has_more {
                return Ok(());
            }
            let next = cursor.last_resource_offset.saturating_add(1);
            if next <= from_offset {
                return Err(format!("Stream snapshot read made no progress for {route}"));
            }
            from_offset = next;
        }
    }
}
