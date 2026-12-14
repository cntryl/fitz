use super::{
    decode_area_offset_from_key, decode_realm_offset_from_key, decode_resource_offset_from_key,
    encode_area_counter_key, encode_realm_counter_key, encode_resource_meta_key,
    usize_to_u64_saturating, AreaCounterValue, Bytes, CompactAreaPageValue,
    CompactResourcePageValue, CompressedCompactRealmPageValue, DiscriminatorWriteRowsParams, Entry,
    EventPayload, RealmCounterValue, ResourceMetaValue, SequenceGuard, StreamFilterSet,
    StreamStore, WatermarkValue,
};
use cntryl_midge::{Direction, Query, Transaction};
use fitz_storage::storage::domain_scan::try_fold_scan;
use parking_lot::Mutex;
use std::ops::ControlFlow;
use std::sync::Arc;

#[cfg(test)]
use super::{FAIL_NEXT_AREA_WATERMARK_GUARD_READ, FAIL_NEXT_REALM_WATERMARK_GUARD_READ};

#[derive(Clone, Copy)]
enum WatermarkGuardScope {
    Area,
    Realm,
}

impl StreamStore {
    pub(super) fn global_completion_state(
        &self,
        family: u64,
    ) -> super::GlobalCompletionStateHandle {
        let mut states = self.global_completion_states.lock();
        match states.entry(family) {
            Entry::Occupied(entry) => entry.get().clone(),
            Entry::Vacant(entry) => {
                let state = Arc::new(Mutex::new(super::GlobalCompletionState::default()));
                entry.insert(state.clone());
                state
            }
        }
    }

    pub(super) fn family_sequence_guard(&self, family: u64) -> SequenceGuard {
        let mut guards = self.family_sequence_guards.lock();
        match guards.entry(family) {
            Entry::Occupied(entry) => entry.get().clone(),
            Entry::Vacant(entry) => {
                let guard = Arc::new(Mutex::new(()));
                entry.insert(guard.clone());
                guard
            }
        }
    }

    pub(super) fn resource_sequence_guard(
        &self,
        family: u64,
        realm: &str,
        area: &str,
        resource: &str,
    ) -> SequenceGuard {
        let mut guards = self.sequencing_guards.lock();
        let key = (
            family,
            realm.to_string(),
            area.to_string(),
            resource.to_string(),
        );

        match guards.entry(key) {
            Entry::Occupied(entry) => entry.get().clone(),
            Entry::Vacant(entry) => {
                let guard = Arc::new(Mutex::new(()));
                entry.insert(guard.clone());
                guard
            }
        }
    }

    pub(in crate::domain::store) fn now_epoch_ms(&self) -> u64 {
        self.clock.now_epoch_ms()
    }

    pub(in crate::domain::store) fn absolute_expiration(&self, created_at: u64) -> Option<u64> {
        self.ttl
            .ttl_seconds
            .map(|seconds| created_at.saturating_add(seconds.saturating_mul(1_000)))
    }

    pub(in crate::domain::store) fn event_size_bytes(event: &EventPayload) -> u64 {
        let total_bytes = event
            .body
            .len()
            .saturating_add(event.metadata.as_ref().map_or(0, Bytes::len))
            .saturating_add(
                event
                    .discriminator
                    .as_ref()
                    .map_or(0, |discriminator| discriminator.as_str().len()),
            );
        usize_to_u64_saturating(total_bytes)
    }

    /// Sidecar data is only needed when the caller supplies a read filter.
    pub(super) fn load_filtered_discriminator(
        txn: &cntryl_midge::Transaction,
        filter: Option<&StreamFilterSet>,
        key: impl FnOnce() -> Vec<u8>,
    ) -> Result<Option<String>, String> {
        if filter.is_some() {
            Self::load_optional_discriminator(txn, &key())
        } else {
            Ok(None)
        }
    }

    pub(super) fn load_optional_discriminator(
        txn: &cntryl_midge::Transaction,
        key: &[u8],
    ) -> Result<Option<String>, String> {
        match txn.get(key).map_err(|e| format!("get error: {e:?}"))? {
            Some(value_bytes) => String::from_utf8(value_bytes.to_vec())
                .map(Some)
                .map_err(|error| format!("invalid stream discriminator bytes: {error:?}")),
            None => Ok(None),
        }
    }

    pub(in crate::domain::store) fn write_discriminator_rows(
        txn: &mut cntryl_midge::Transaction,
        params: DiscriminatorWriteRowsParams<'_>,
    ) -> Result<(), String> {
        let DiscriminatorWriteRowsParams {
            realm,
            area,
            resource,
            first_resource_offset,
            first_area_offset,
            first_realm_offset,
            first_global_offset,
            events,
            ttl_opt,
        } = params;
        for (index, event) in events.iter().enumerate() {
            let Some(discriminator) = event.discriminator.as_ref() else {
                continue;
            };

            let index = usize_to_u64_saturating(index);
            let discriminator_bytes = discriminator.as_str().as_bytes().to_vec();

            let keys = [
                crate::domain::storage::encode_resource_discriminator_key(
                    realm,
                    area,
                    resource,
                    first_resource_offset + index,
                ),
                crate::domain::storage::encode_area_discriminator_key(
                    realm,
                    area,
                    first_area_offset + index,
                ),
                crate::domain::storage::encode_realm_discriminator_key(
                    realm,
                    first_realm_offset + index,
                ),
                crate::domain::storage::encode_global_discriminator_key(
                    first_global_offset + index,
                ),
            ];
            for key in keys {
                txn.put(key, discriminator_bytes.clone(), ttl_opt)
                    .map_err(|e| format!("txn put failed: {e:?}"))?;
            }
        }

        Ok(())
    }

    pub(in crate::domain::store) fn record_matches_filter(
        filter: Option<&StreamFilterSet>,
        discriminator: Option<&str>,
    ) -> bool {
        match filter {
            Some(filter) => filter.matches(discriminator),
            None => true,
        }
    }

    pub(super) fn load_existing_area_watermark_for_guard(
        txn: &cntryl_midge::Transaction,
        key: &[u8],
    ) -> Result<Option<u64>, String> {
        Self::load_existing_watermark_for_guard(txn, key, WatermarkGuardScope::Area)
    }

    pub(super) fn load_existing_realm_watermark_for_guard(
        txn: &cntryl_midge::Transaction,
        key: &[u8],
    ) -> Result<Option<u64>, String> {
        Self::load_existing_watermark_for_guard(txn, key, WatermarkGuardScope::Realm)
    }

    fn load_existing_watermark_for_guard(
        txn: &cntryl_midge::Transaction,
        key: &[u8],
        scope: WatermarkGuardScope,
    ) -> Result<Option<u64>, String> {
        #[cfg(test)]
        {
            let failpoint = match scope {
                WatermarkGuardScope::Area => &FAIL_NEXT_AREA_WATERMARK_GUARD_READ,
                WatermarkGuardScope::Realm => &FAIL_NEXT_REALM_WATERMARK_GUARD_READ,
            };
            let should_fail = failpoint.with(|cell| {
                let should_fail = cell.get();
                if should_fail {
                    cell.set(false);
                }
                should_fail
            });

            if should_fail {
                let scope = match scope {
                    WatermarkGuardScope::Area => "area",
                    WatermarkGuardScope::Realm => "realm",
                };
                return Err(format!("Injected {scope} watermark guard read failure"));
            }
        }

        #[cfg(not(test))]
        let _ = scope;

        txn.get(key)
            .map_err(|e| format!("midge get error: {e:?}"))
            .and_then(|existing| {
                existing
                    .map(|bytes| WatermarkValue::decode(&bytes).map(|value| value.watermark))
                    .transpose()
            })
    }

    #[cfg(test)]
    pub(super) fn fail_next_area_watermark_guard_read_for_tests() {
        FAIL_NEXT_AREA_WATERMARK_GUARD_READ.with(|cell| cell.set(true));
    }

    #[cfg(test)]
    pub(super) fn fail_next_realm_watermark_guard_read_for_tests() {
        FAIL_NEXT_REALM_WATERMARK_GUARD_READ.with(|cell| cell.set(true));
    }

    #[cfg(test)]
    pub(crate) fn fail_next_promotion_frontier_commit_for_tests(&self) {
        self.fail_next_promotion_frontier_commit
            .store(true, std::sync::atomic::Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn fence_next_promotion_frontier_commit_for_tests(&self) {
        self.fence_next_promotion_frontier_commit
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Data transactions submitted for Stream commits so far.
    #[cfg(test)]
    pub(crate) fn promotion_frontier_commits_for_tests(&self) -> u64 {
        self.promotion_frontier_commits
            .load(std::sync::atomic::Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn conflict_next_promotion_frontier_commit_for_tests(&self) {
        self.conflict_next_promotion_frontier_commit
            .store(true, std::sync::atomic::Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn fail_next_writer_epoch_recheck_for_tests(&self) {
        self.fail_next_writer_epoch_recheck
            .store(true, std::sync::atomic::Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn fence_next_global_reservation_for_tests(&self) {
        self.fence_next_global_reservation
            .store(true, std::sync::atomic::Ordering::Release);
    }

    pub(super) fn resource_identity_from_key(
        expected_prefix: u8,
        key: &[u8],
    ) -> Result<(String, String, String), String> {
        if let Some(body) = fitz_storage::utils::storage_key::strip_domain_prefix(
            key,
            fitz_storage::utils::storage_key::DomainKeyspace::Stream,
        ) {
            if body.first().copied() != Some(expected_prefix) {
                return Err("unexpected stream metadata key prefix".to_string());
            }

            let realm_end = key
                .iter()
                .position(|byte| *byte == 0)
                .ok_or_else(|| "missing stream realm in key".to_string())?;
            let realm = &key[..realm_end];
            let mut parts = body[1..].splitn(2, |byte| *byte == 0);
            let area = parts
                .next()
                .ok_or_else(|| "missing stream area in key".to_string())?;
            let resource = parts
                .next()
                .ok_or_else(|| "missing stream resource in key".to_string())?;

            return Ok((
                String::from_utf8(realm.to_vec())
                    .map_err(|_| "invalid stream realm key".to_string())?,
                String::from_utf8(area.to_vec())
                    .map_err(|_| "invalid stream area key".to_string())?,
                String::from_utf8(resource.to_vec())
                    .map_err(|_| "invalid stream resource key".to_string())?,
            ));
        }

        if key.first().copied() != Some(expected_prefix) {
            return Err("unexpected stream metadata key prefix".to_string());
        }

        let body = &key[1..];
        let mut parts = body.splitn(3, |byte| *byte == 0);
        let realm = parts
            .next()
            .ok_or_else(|| "missing stream realm in key".to_string())?;
        let area = parts
            .next()
            .ok_or_else(|| "missing stream area in key".to_string())?;
        let resource = parts
            .next()
            .ok_or_else(|| "missing stream resource in key".to_string())?;

        Ok((
            String::from_utf8(realm.to_vec())
                .map_err(|_| "invalid stream realm key".to_string())?,
            String::from_utf8(area.to_vec()).map_err(|_| "invalid stream area key".to_string())?,
            String::from_utf8(resource.to_vec())
                .map_err(|_| "invalid stream resource key".to_string())?,
        ))
    }

    fn fold_resource_pages<A>(
        txn: &Transaction,
        (realm, area, resource): (&str, &str, &str),
        direction: Direction,
        init: A,
        mut step: impl FnMut(A, u64, CompactResourcePageValue) -> Result<ControlFlow<A, A>, String>,
    ) -> Result<A, String> {
        let mut query = Query::new().prefix(Bytes::from(Self::build_compact_resource_page_prefix(
            realm, area, resource,
        )));
        query.direction = direction;
        try_fold_scan(
            txn,
            &query,
            "scan Stream resource pages",
            init,
            |state, key, value| {
                let page_start = decode_resource_offset_from_key(key)?;
                let page = CompactResourcePageValue::try_decode(value).map_err(|error| {
                    Self::invalid_compact_resource_page_error(
                        realm, area, resource, page_start, &error,
                    )
                })?;
                step(state, page_start, page)
            },
        )
    }

    fn scan_resource_stats(
        &self,
        txn: &Transaction,
        realm: &str,
        area: &str,
        resource: &str,
    ) -> Result<ResourceMetaValue, String> {
        let now = self.now_epoch_ms();
        // Count sparse discriminator rows once per contiguous run of live
        // offsets. A sidecar can outlive the event's absolute deadline.
        let mut live = 0..0;
        let discriminator_bytes = |offsets: std::ops::Range<u64>| {
            if offsets.is_empty() {
                return Ok(0);
            }
            let key = |offset| {
                Bytes::from(crate::domain::storage::encode_resource_discriminator_key(
                    realm, area, resource, offset,
                ))
            };
            let query = Query::new()
                .start_key(key(offsets.start))
                .end_key(key(offsets.end));
            try_fold_scan(
                txn,
                &query,
                "scan Stream resource discriminators",
                0_u64,
                |size, _, value| {
                    Ok(ControlFlow::Continue(
                        size.saturating_add(usize_to_u64_saturating(value.len())),
                    ))
                },
            )
        };
        let mut meta = Self::fold_resource_pages(
            txn,
            (realm, area, resource),
            Direction::Forward,
            ResourceMetaValue {
                next_offset: 0,
                committed_size_bytes: 0,
            },
            |mut meta, page_start, page| {
                if page.records.is_empty() {
                    return Ok(ControlFlow::Continue(meta));
                }
                meta.next_offset = meta
                    .next_offset
                    .max(page_start.saturating_add(usize_to_u64_saturating(page.records.len())));
                for (index, mut record) in page.records.into_iter().enumerate() {
                    // Fragments retain their offsets beyond the lifetime of
                    // the corresponding payload blobs.
                    if super::record_is_expired(record.expires_at, now) {
                        continue;
                    }
                    let offset = page_start.saturating_add(usize_to_u64_saturating(index));
                    if offset != live.end {
                        meta.committed_size_bytes = meta
                            .committed_size_bytes
                            .saturating_add(discriminator_bytes(live.clone())?);
                        live.start = offset;
                    }
                    live.end = offset.saturating_add(1);
                    super::read_support::resolve_blob_payload(
                        txn,
                        &mut record.body,
                        &mut record.metadata,
                    )?;
                    let bytes = usize_to_u64_saturating(record.body.len()).saturating_add(
                        usize_to_u64_saturating(record.metadata.as_ref().map_or(0, Bytes::len)),
                    );
                    meta.committed_size_bytes = meta.committed_size_bytes.saturating_add(bytes);
                }
                Ok(ControlFlow::Continue(meta))
            },
        )?;
        meta.committed_size_bytes = meta
            .committed_size_bytes
            .saturating_add(discriminator_bytes(live)?);
        Ok(meta)
    }

    pub(super) fn scan_next_area_offset(
        txn: &Transaction,
        realm: &str,
        area: &str,
    ) -> Result<u64, String> {
        let query = Query::new()
            .prefix(Bytes::from(Self::build_compact_area_page_prefix(
                realm, area,
            )))
            .reverse()
            .limit(1);
        try_fold_scan(txn, &query, "scan Stream area tail", 0, |_, key, value| {
            let start = decode_area_offset_from_key(key)?;
            let page = CompactAreaPageValue::try_decode(value).map_err(|error| {
                Self::invalid_compact_area_page_error(realm, area, start, &error)
            })?;
            Ok(ControlFlow::Break(start.saturating_add(
                usize_to_u64_saturating(page.records.len()),
            )))
        })
    }

    pub(super) fn scan_next_realm_offset(txn: &Transaction, realm: &str) -> Result<u64, String> {
        let query = Query::new()
            .prefix(Bytes::from(
                Self::build_compressed_compact_realm_page_prefix(realm),
            ))
            .reverse()
            .limit(1);
        try_fold_scan(txn, &query, "scan Stream realm tail", 0, |_, key, value| {
            let start = decode_realm_offset_from_key(key)?;
            let page = CompressedCompactRealmPageValue::try_decode(value)
                .map_err(|error| Self::invalid_compact_realm_page_error(start, &error))?;
            Ok(ControlFlow::Break(start.saturating_add(
                usize_to_u64_saturating(page.records.len()),
            )))
        })
    }

    pub(super) fn scan_resource_offset(
        txn: &Transaction,
        realm: &str,
        area: &str,
        resource: &str,
        direction: Direction,
    ) -> Result<Option<u64>, String> {
        // Keys sort by bucket, then first offset and generation. An empty
        // fragment cannot establish either boundary, so a row limit is unsafe.
        Self::fold_resource_pages(
            txn,
            (realm, area, resource),
            direction,
            None,
            |_, page_start, page| {
                let Some(last) = page.records.len().checked_sub(1) else {
                    return Ok(ControlFlow::Continue(None));
                };
                let offset = match direction {
                    Direction::Forward => page_start,
                    Direction::Reverse => page_start.saturating_add(usize_to_u64_saturating(last)),
                };
                Ok(ControlFlow::Break(Some(offset)))
            },
        )
    }

    pub(super) fn scan_next_resource_offset(
        txn: &Transaction,
        realm: &str,
        area: &str,
        resource: &str,
    ) -> Result<u64, String> {
        let last = Self::scan_resource_offset(txn, realm, area, resource, Direction::Reverse)?;
        Ok(last.map_or(0, |offset| offset.saturating_add(1)))
    }

    pub(super) fn load_resource_meta_snapshot(
        &self,
        family: u64,
        realm: &str,
        area: &str,
        resource: &str,
    ) -> Result<(ResourceMetaValue, bool), String> {
        let meta_key = encode_resource_meta_key(realm, area, resource);
        let txn = super::read_support::begin_read_tx(self, family, "Stream resource metadata")?;

        if let Some(bytes) = txn
            .get(&meta_key)
            .map_err(|e| format!("get error: {e:?}"))?
        {
            Ok((ResourceMetaValue::decode(&bytes)?, false))
        } else {
            Ok((self.scan_resource_stats(&txn, realm, area, resource)?, true))
        }
    }

    pub(super) fn load_next_resource_offset_from_txn(
        txn: &Transaction,
        realm: &str,
        area: &str,
        resource: &str,
    ) -> Result<u64, String> {
        let resource_meta_key = encode_resource_meta_key(realm, area, resource);

        match txn
            .get(&resource_meta_key)
            .map_err(|e| format!("get error: {e:?}"))?
        {
            Some(value_bytes) => Ok(ResourceMetaValue::decode(&value_bytes)?.next_offset),
            None => Self::scan_next_resource_offset(txn, realm, area, resource),
        }
    }

    pub(super) fn load_area_next_offset_snapshot(
        &self,
        family: u64,
        realm: &str,
        area: &str,
    ) -> Result<(u64, bool), String> {
        let key = encode_area_counter_key(realm, area);
        let txn = super::read_support::begin_read_tx(self, family, "Stream area counter")?;

        match txn.get(&key).map_err(|e| format!("get error: {e:?}"))? {
            Some(bytes) => Ok((AreaCounterValue::decode(&bytes)?.next_offset, false)),
            None => Ok((Self::scan_next_area_offset(&txn, realm, area)?, true)),
        }
    }

    pub(super) fn load_realm_next_offset_snapshot(
        &self,
        family: u64,
        realm: &str,
    ) -> Result<(u64, bool), String> {
        let key = encode_realm_counter_key(realm);
        let txn = super::read_support::begin_read_tx(self, family, "Stream realm counter")?;

        match txn.get(&key).map_err(|e| format!("get error: {e:?}"))? {
            Some(bytes) => Ok((RealmCounterValue::decode(&bytes)?.next_offset, false)),
            None => Ok((Self::scan_next_realm_offset(&txn, realm)?, true)),
        }
    }
}
