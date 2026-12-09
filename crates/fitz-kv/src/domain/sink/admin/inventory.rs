//! Resource inventory enumeration and estimate refresh behavior.
//!
//! Persisted estimates use the shared codec in `domains::kv::inventory`; the
//! actor-side update policy lives in `actor/inventory_delta.rs`.

use super::super::locks::KvResourceLockKey;
use super::super::state::KvFamilyRuntime;
use crate::domain::inventory::{decode_estimate, encode_estimate, KvInventoryEstimate};
use crate::domain::key_layout;

const ADMIN_INVENTORY_REFRESH_LIMIT: usize = 10_000;

impl KvFamilyRuntime<'_> {
    /// Read only the persisted metadata estimate for one resource; never refresh user values.
    pub(super) fn admin_inventory_metadata_resource(
        &self,
        family: fitz_core::runtime::routing::RouteFamily,
        realm: &str,
        area: &str,
        resource: &str,
    ) -> Result<Option<crate::control::admin::KvResourceInventoryEntry>, String> {
        let tx = self
            .core
            .store
            .begin(
                key_layout::resolve_column_family(family)?,
                crate::domain::TxMode::ReadOnly,
            )
            .map_err(|error| error.to_string())?;
        let Some(value) = tx
            .get(&key_layout::inventory_metadata_key(realm, area, resource))
            .map_err(|error| error.to_string())?
        else {
            return Ok(None);
        };
        let estimate = decode_estimate(&value)?;
        Ok(Some(Self::inventory_metadata_entry_from_estimate(
            family.as_u64(),
            realm,
            area,
            resource,
            estimate,
        )))
    }

    pub(super) fn admin_inventory_group_page(
        &self,
        family: fitz_core::runtime::routing::RouteFamily,
        realm: Option<&str>,
        after: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<String>, Option<String>), String> {
        use cntryl_midge::Query;
        use fitz_storage::utils::storage_key::{application_realm_start_after, prefix_range_end};

        let tx = self
            .core
            .store
            .begin(
                key_layout::resolve_column_family(family)?,
                crate::domain::TxMode::ReadOnly,
            )
            .map_err(|error| error.to_string())?;
        let first = |query| {
            tx.first_inventory_key(query)
                .map_err(|error| error.to_string())
        };
        let mut names = Vec::new();
        if let Some(realm) = realm {
            let prefix = bytes::Bytes::from(key_layout::inventory_realm_prefix(realm));
            let mut start = after.map_or_else(
                || prefix.clone(),
                |area| {
                    bytes::Bytes::from(prefix_range_end(&key_layout::inventory_area_prefix(
                        realm, area,
                    )))
                },
            );
            for _ in 0..limit {
                let Some(key) = first(Query::new().prefix(prefix.clone()).start_key(start))? else {
                    return Ok((names, None));
                };
                let (_, area, _) = key_layout::parse_inventory_metadata_key(&key)
                    .ok_or_else(|| "invalid KV inventory key".to_string())?;
                start = bytes::Bytes::from(prefix_range_end(&key_layout::inventory_area_prefix(
                    realm, &area,
                )));
                names.push(area);
            }
            let more = first(Query::new().prefix(prefix).start_key(start))?.is_some();
            let after = more.then(|| names.last().cloned()).flatten();
            return Ok((names, after));
        }
        let mut start = application_realm_start_after(after);
        let mut last = None;
        // A mixed-domain database can have realms with no KV resources.
        // Each page has a fixed realm probe budget even in that case.
        for _ in 0..limit {
            let Some(key) = first(Query::new().start_key(bytes::Bytes::from(start)))? else {
                return Ok((names, None));
            };
            let end = key
                .iter()
                .position(|byte| *byte == lexkey::LexKey::SEPARATOR)
                .ok_or_else(|| "missing KV inventory realm separator".to_string())?;
            let realm = std::str::from_utf8(&key[..end]).map_err(|error| error.to_string())?;
            start = prefix_range_end(&key[..=end]);
            last = Some(realm.to_owned());
            let prefix = bytes::Bytes::from(key_layout::inventory_realm_prefix(realm));
            if first(Query::new().prefix(prefix))?.is_some() {
                names.push(realm.to_owned());
            }
        }
        let more = first(Query::new().start_key(bytes::Bytes::from(start)))?.is_some();
        Ok((names, if more { last } else { None }))
    }

    /// Page persisted inventory estimates in one known realm without scanning user values.
    pub(super) fn admin_inventory_page(
        &self,
        route_family: fitz_core::runtime::routing::RouteFamily,
        realm: &str,
        area: Option<&str>,
        after: Option<(&str, &str)>,
        limit: usize,
    ) -> Result<(Vec<crate::control::admin::KvResourceInventoryEntry>, bool), String> {
        let family = route_family.as_u64();
        let prefix = area.map_or_else(
            || key_layout::inventory_realm_prefix(realm),
            |area| key_layout::inventory_area_prefix(realm, area),
        );
        let start = after.map_or_else(
            || prefix.clone(),
            |(area, resource)| {
                let mut key = key_layout::inventory_metadata_key(realm, area, resource);
                key.push(0);
                key
            },
        );
        let tx = self
            .core
            .store
            .begin(
                key_layout::resolve_column_family(route_family)?,
                crate::domain::TxMode::ReadOnly,
            )
            .map_err(|error| error.to_string())?;
        let mut rows = tx
            .scan(
                &prefix,
                start,
                fitz_storage::utils::storage_key::prefix_range_end(&prefix),
                limit.saturating_add(1),
                false,
            )
            .map_err(|error| error.to_string())?;
        let has_more = rows.len() > limit;
        rows.truncate(limit);
        let entries = rows
            .into_iter()
            .filter_map(|(key, value)| {
                key_layout::parse_inventory_metadata_key(&key)
                    .map(|(realm, area, resource)| (realm, area, resource, value))
            })
            .map(|(realm, area, resource, value)| {
                let estimate = decode_estimate(&value)?;
                // Estimates can be incomplete. Read-only diagnostics never refresh or write them.
                Ok(Self::inventory_metadata_entry_from_estimate(
                    family, &realm, &area, &resource, estimate,
                ))
            })
            .collect::<Result<Vec<_>, String>>()?;
        Ok((entries, has_more))
    }
    /// Build an admin inventory snapshot for the requested route family scope.
    ///
    /// # Errors
    ///
    /// Returns an error when the underlying storage inventory scan fails.
    pub(super) fn admin_inventory(
        &self,
        family: Option<fitz_core::runtime::routing::RouteFamily>,
    ) -> Result<Vec<crate::control::admin::KvResourceInventoryEntry>, String> {
        self.admin_inventory_scoped(family, None)
    }

    pub(super) fn admin_inventory_scoped(
        &self,
        family: Option<fitz_core::runtime::routing::RouteFamily>,
        scope: Option<(&str, &str)>,
    ) -> Result<Vec<crate::control::admin::KvResourceInventoryEntry>, String> {
        let families = if let Some(family) = family {
            vec![family.id()]
        } else {
            self.core
                .store
                .column_families()
                .map_err(|error| error.to_string())?
                .into_iter()
                .filter(|family_id| *family_id != 0)
                .collect::<Vec<_>>()
        };

        let mut entries = Vec::new();
        for family_id in families {
            entries.extend(self.admin_inventory_for_scope(u64::from(family_id), scope)?);
        }
        entries.sort_by(|left, right| {
            (
                left.route_family,
                left.realm.as_str(),
                left.area.as_str(),
                left.resource.as_str(),
            )
                .cmp(&(
                    right.route_family,
                    right.realm.as_str(),
                    right.area.as_str(),
                    right.resource.as_str(),
                ))
        });
        Ok(entries)
    }

    /// Read one admin inventory entry for a specific KV resource.
    ///
    /// # Errors
    ///
    /// Returns an error when storage reads, estimate refreshes, or estimate
    /// decoding fails.
    pub(super) fn admin_inventory_resource(
        &self,
        route_family: fitz_core::runtime::routing::RouteFamily,
        realm: &str,
        area: &str,
        resource: &str,
    ) -> Result<Option<crate::control::admin::KvResourceInventoryEntry>, String> {
        let family_id = route_family.as_u64();
        let column_family = key_layout::resolve_column_family(route_family)?;
        let key = key_layout::inventory_metadata_key(realm, area, resource);
        let tx = self
            .core
            .store
            .begin(column_family, crate::domain::TxMode::ReadOnly)
            .map_err(|error| error.to_string())?;

        let estimate = if let Some(value) = tx.get(&key).map_err(|error| error.to_string())? {
            decode_estimate(&value)?
        } else {
            let refreshed =
                self.refresh_inventory_estimate(family_id, realm, area, resource, false)?;
            if refreshed.estimated_record_count == 0 && refreshed.estimate_complete {
                return Ok(None);
            }
            refreshed
        };
        let estimate = if estimate.estimate_complete {
            estimate
        } else {
            self.refresh_inventory_estimate(family_id, realm, area, resource, true)?
        };

        Ok(Some(self.inventory_entry_from_estimate(
            family_id, realm, area, resource, estimate,
        )))
    }

    pub(super) fn admin_inventory_for_scope(
        &self,
        family_id: u64,
        scope: Option<(&str, &str)>,
    ) -> Result<Vec<crate::control::admin::KvResourceInventoryEntry>, String> {
        let route_family = fitz_core::runtime::routing::RouteFamily::try_from(family_id)
            .map_err(|_| format!("invalid route family ID: {family_id}"))?;
        let column_family = key_layout::resolve_column_family(route_family)?;
        let tx = self
            .core
            .store
            .begin(column_family, crate::domain::TxMode::ReadOnly)
            .map_err(|error| error.to_string())?;
        let mut discovered = Vec::new();
        let mut read = |key: &[u8], value: &[u8]| -> Result<(), String> {
            if let Some((realm, area, resource)) = key_layout::parse_inventory_metadata_key(key) {
                discovered.push((realm, area, resource, decode_estimate(value)?));
            }
            Ok(())
        };
        if let Some((realm, area)) = scope {
            let prefix = key_layout::inventory_area_prefix(realm, area);
            let end = fitz_storage::utils::storage_key::prefix_range_end(&prefix);
            for (key, value) in tx
                .scan(&prefix, prefix.clone(), end, usize::MAX, false)
                .map_err(|error| error.to_string())?
            {
                read(&key, &value)?;
            }
        } else {
            let rows = tx
                .scan_inventory_metadata()
                .map_err(|error| error.to_string())?;
            for row in rows {
                let (key, value) = row.map_err(|error| error.to_string())?;
                read(&key, &value)?;
            }
        }
        drop(tx);

        discovered
            .into_iter()
            .map(|(realm, area, resource, estimate)| {
                let estimate = if estimate.estimate_complete {
                    estimate
                } else {
                    self.refresh_inventory_estimate(family_id, &realm, &area, &resource, true)?
                };
                Ok(self
                    .inventory_entry_from_estimate(family_id, &realm, &area, &resource, estimate))
            })
            .collect()
    }

    pub(super) fn refresh_inventory_estimate(
        &self,
        family_id: u64,
        realm: &str,
        area: &str,
        resource: &str,
        persist_empty: bool,
    ) -> Result<KvInventoryEstimate, String> {
        // The admin façade runs outside the family actor. Keep its read/write
        // refresh indivisible with respect to DROP so stale estimates cannot
        // restore inventory entries after a successful deletion.
        let deadline = crate::domain::store::KvStore::write_admission_deadline();
        let route_family = fitz_core::runtime::routing::RouteFamily::try_from(family_id)
            .map_err(|_| format!("invalid route family ID: {family_id}"))?;
        let column_family = key_layout::resolve_column_family(route_family)?;
        let inventory_gate = self
            .core
            .store
            .inventory_gate_for(column_family, deadline)
            .map_err(|error| error.to_string())?;
        let _inventory_guard = inventory_gate
            .acquire_until(deadline)
            .map_err(|error| error.to_string())?;
        let mut tx = self
            .core
            .store
            .begin(column_family, crate::domain::TxMode::ReadWrite)
            .map_err(|error| error.to_string())?;
        let resource_prefix = key_layout::realm_resource_prefix(realm, area, resource);
        let metadata_key = key_layout::inventory_metadata_key(realm, area, resource);
        let original_metadata = tx.get(&metadata_key).map_err(|error| error.to_string())?;
        let mut rows = Self::scan_scoped_prefix(
            &tx,
            &resource_prefix,
            &resource_prefix,
            &resource_prefix,
            ADMIN_INVENTORY_REFRESH_LIMIT.saturating_add(1),
        )?;
        let has_more = rows.len() > ADMIN_INVENTORY_REFRESH_LIMIT;
        rows.truncate(ADMIN_INVENTORY_REFRESH_LIMIT);
        let count = u64::try_from(rows.len()).unwrap_or(u64::MAX);
        let storage_bytes = rows.iter().fold(0u64, |total, item| {
            total
                .saturating_add(item.key.len() as u64)
                .saturating_add(item.value.len() as u64)
        });

        let estimate_complete = !has_more;
        let estimate = KvInventoryEstimate {
            estimated_record_count: count,
            estimated_storage_bytes: storage_bytes,
            estimate_complete,
        };

        if (persist_empty && original_metadata.is_some())
            || estimate.estimated_record_count > 0
            || !estimate.estimate_complete
        {
            // DROP can return an indeterminate outcome before its tombstones
            // apply. The family mutex cannot fence that delayed application.
            // Keep the scan snapshot through commit and let storage reject a
            // point mutation or covering tombstone newer than this snapshot,
            // including a deletion of an initially absent metadata key.
            tx.assert_value(metadata_key.clone(), original_metadata.as_deref())
                .map_err(|error| error.to_string())?;
            tx.put(metadata_key, encode_estimate(estimate))
                .map_err(|error| error.to_string())?;
            tx.commit_until(self.core.sync_write_policy, deadline)
                .map_err(|error| error.to_string())?;
        }

        Ok(estimate)
    }

    pub(super) fn inventory_entry_from_estimate(
        &self,
        family_id: u64,
        realm: &str,
        area: &str,
        resource: &str,
        estimate: KvInventoryEstimate,
    ) -> crate::control::admin::KvResourceInventoryEntry {
        let resource_key = KvResourceLockKey::new(family_id, realm, area, resource);
        let (read_latency, write_latency) = self.latency_snapshots(&resource_key);
        let mut entry = Self::inventory_metadata_entry_from_estimate(
            family_id, realm, area, resource, estimate,
        );
        entry.read_latency_avg_ms = read_latency.avg_ms;
        entry.read_latency_p95_ms = read_latency.p95_ms;
        entry.write_latency_avg_ms = write_latency.avg_ms;
        entry.write_latency_p95_ms = write_latency.p95_ms;
        entry.transactions_active = self.active_transactions_for_resource(&resource_key);
        entry
    }

    /// Metadata reads have no live counters or latency samples. Their zero DTO
    /// defaults are unavailable values, not observations of idle resources.
    fn inventory_metadata_entry_from_estimate(
        family_id: u64,
        realm: &str,
        area: &str,
        resource: &str,
        estimate: KvInventoryEstimate,
    ) -> crate::control::admin::KvResourceInventoryEntry {
        crate::control::admin::KvResourceInventoryEntry {
            route_family: family_id,
            realm: realm.to_string(),
            area: area.to_string(),
            resource: resource.to_string(),
            estimated_record_count: estimate.estimated_record_count,
            estimated_storage_bytes: estimate.estimated_storage_bytes,
            estimate_complete: estimate.estimate_complete,
            read_latency_avg_ms: 0.0,
            read_latency_p95_ms: 0.0,
            write_latency_avg_ms: 0.0,
            write_latency_p95_ms: 0.0,
            transactions_active: 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::sink::KvDomain;

    #[test]
    fn should_keep_dropped_inventory_absent_when_refresh_requests_an_empty_estimate() {
        // Arrange
        let sink = KvDomain::new(
            crate::testkit::midge::create_in_memory_test_engine_with_cfs(&[1, 2]),
            std::sync::Arc::new(fitz_core::runtime::Router::new()),
            crate::control::admin::AdminReadModel::new(),
        );
        let mut core = sink.admin_core();
        let metadata_key = key_layout::inventory_metadata_key("acme", "jobs", "orders");
        let mut tx = core
            .store
            .begin(1, crate::domain::TxMode::ReadWrite)
            .unwrap();
        tx.put(metadata_key.clone(), b"old estimate".to_vec())
            .unwrap();
        tx.commit(fitz_storage::domains::WritePolicy::Sync).unwrap();
        let scope = crate::domain::KvDropScope::parse(
            fitz_core::runtime::routing::RouteFamily::new(1),
            "kv://acme/*",
        )
        .unwrap();
        core.store
            .drop_scope(&scope, fitz_storage::domains::WritePolicy::Sync)
            .unwrap();
        let runtime = KvFamilyRuntime { core: &mut core };

        // Act
        let estimate = runtime
            .refresh_inventory_estimate(1, "acme", "jobs", "orders", true)
            .unwrap();
        let persisted = runtime
            .core
            .store
            .begin(1, crate::domain::TxMode::ReadOnly)
            .unwrap()
            .get(&metadata_key)
            .unwrap();

        // Assert
        assert_eq!(estimate.estimated_record_count, 0);
        assert!(persisted.is_none());
    }
}
