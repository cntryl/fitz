use super::{
    encode_area_counter_key, encode_compact_area_page_key, encode_compact_global_page_key,
    encode_compact_resource_page_key, encode_compressed_compact_realm_page_key,
    encode_family_writer_epoch_key, encode_global_area_posting_key,
    encode_global_area_resource_posting_key, encode_global_resource_posting_key,
    encode_realm_counter_key, encode_realm_resource_posting_key, encode_resource_meta_key,
    AreaCounterValue, Bytes, CommitPromotionFrontierBatchParams, CommitResponse,
    CompactAreaPageRecord, CompactAreaPageValue, CompactGlobalPageRecord, CompactGlobalPageValue,
    CompactRealmPageRecord, CompactResourcePageRecord, CompactResourcePageValue,
    CompressedCompactRealmPageValue, DiscriminatorWriteRowsParams, EventPayload, PostingEntry,
    PostingPageValue, PromotionCommitFailure, PromotionFrontierWriteRowsParams,
    PromotionTransactionFailure, PromotionWriteFailure, RealmCounterValue, ResourceMetaValue,
    StreamStore, GLOBAL_PAGE_RECORD_LIMIT, REALM_PAGE_RECORD_LIMIT,
};

#[cfg(test)]
use std::sync::atomic::Ordering;

fn u64_to_u32_saturating(value: u64) -> u32 {
    u32::try_from(value).unwrap_or(u32::MAX)
}

fn u64_to_usize_saturating(value: u64) -> usize {
    usize::try_from(value).unwrap_or(usize::MAX)
}

fn posting_entry_pages(entries: &[PostingEntry], page_size: u64) -> Vec<&[PostingEntry]> {
    let mut pages = Vec::new();
    let mut start = 0;
    while start < entries.len() {
        let bucket = entries[start].offset / page_size;
        let end = entries[start..]
            .iter()
            .position(|entry| entry.offset / page_size != bucket)
            .map_or(entries.len(), |relative| start + relative);
        pages.push(&entries[start..end]);
        start = end;
    }
    pages
}

pub(super) struct PromotionFrontierBatchWritePlan {
    created_at: u64,
    expires_at: Option<u64>,
    batch_size: usize,
    last_resource_offset: u64,
    pub(super) last_area_offset: u64,
    pub(super) last_realm_offset: u64,
    pub(super) last_global_offset: u64,
    committed_size_after: u64,
}

impl StreamStore {
    pub(super) fn queue_committed_maintenance_buckets(
        &self,
        params: &CommitPromotionFrontierBatchParams<'_>,
        plan: &PromotionFrontierBatchWritePlan,
    ) {
        let queue_range = |first: u64, last: u64, build_key: &dyn Fn(u64) -> Vec<u8>| {
            let mut offset = first;
            loop {
                self.queue_maintenance_key(params.family, &build_key(offset));
                if offset / GLOBAL_PAGE_RECORD_LIMIT == last / GLOBAL_PAGE_RECORD_LIMIT {
                    break;
                }
                offset = (offset / GLOBAL_PAGE_RECORD_LIMIT + 1) * GLOBAL_PAGE_RECORD_LIMIT;
            }
        };
        queue_range(
            params.first_resource_offset,
            plan.last_resource_offset,
            &|offset| {
                encode_compact_resource_page_key(params.realm, params.area, params.resource, offset)
            },
        );
        queue_range(params.first_area_offset, plan.last_area_offset, &|offset| {
            encode_compact_area_page_key(params.realm, params.area, offset)
        });
        queue_range(
            params.first_realm_offset,
            plan.last_realm_offset,
            &|offset| encode_compressed_compact_realm_page_key(params.realm, offset),
        );
        queue_range(
            params.global.first_offset,
            plan.last_global_offset,
            &|offset| encode_compact_global_page_key(offset),
        );
        queue_range(
            params.first_realm_offset,
            plan.last_realm_offset,
            &|offset| encode_realm_resource_posting_key(params.realm, params.resource, offset),
        );
        queue_range(
            params.global.first_offset,
            plan.last_global_offset,
            &|offset| encode_global_area_posting_key(params.area, offset),
        );
        queue_range(
            params.global.first_offset,
            plan.last_global_offset,
            &|offset| encode_global_resource_posting_key(params.resource, offset),
        );
        queue_range(
            params.global.first_offset,
            plan.last_global_offset,
            &|offset| encode_global_area_resource_posting_key(params.area, params.resource, offset),
        );
    }

    fn verify_current_writer_epoch(
        &self,
        family: u64,
        expected: u64,
        epoch_key: &[u8],
    ) -> Result<bool, String> {
        #[cfg(test)]
        if self
            .fail_next_writer_epoch_recheck
            .swap(false, Ordering::AcqRel)
        {
            return Err("Injected writer epoch recheck failure".to_string());
        }
        let actual = self
            .db
            .begin_tx(
                u64_to_u32_saturating(family),
                cntryl_midge::TransactionMode::ReadOnly,
            )
            .map_err(|error| format!("begin epoch recheck failed: {error:?}"))?
            .get(epoch_key)
            .map_err(|error| format!("re-read family writer epoch failed: {error:?}"))?
            .map_or(Ok(0), |bytes| {
                RealmCounterValue::decode(&bytes).map(|value| value.next_offset)
            })?;
        Ok(actual == expected)
    }

    pub(super) fn build_global_page_records(
        params: &CommitPromotionFrontierBatchParams<'_>,
        created_at: u64,
        expires_at: Option<u64>,
        events: &[EventPayload],
    ) -> Vec<CompactGlobalPageRecord> {
        let realm = std::sync::Arc::<str>::from(params.realm);
        let area = std::sync::Arc::<str>::from(params.area);
        let resource = std::sync::Arc::<str>::from(params.resource);
        events
            .iter()
            .enumerate()
            .map(|(index, event)| CompactGlobalPageRecord {
                realm: realm.clone(),
                area: area.clone(),
                resource: resource.clone(),
                resource_offset: params.first_resource_offset + index as u64,
                area_offset: params.first_area_offset + index as u64,
                realm_offset: params.first_realm_offset + index as u64,
                body: event.body.clone(),
                metadata: event.metadata.clone(),
                created_at,
                expires_at,
            })
            .collect()
    }

    fn write_large_payload_blobs(
        &self,
        txn: &mut cntryl_midge::Transaction,
        params: &CommitPromotionFrontierBatchParams<'_>,
    ) -> Result<Vec<EventPayload>, String> {
        params
            .events
            .iter()
            .enumerate()
            .map(|(index, event)| {
                let payload_bytes = event
                    .body
                    .len()
                    .saturating_add(event.metadata.as_ref().map_or(0, Bytes::len));
                let collides_with_blob_reference =
                    event.body.starts_with(&super::PAYLOAD_BLOB_REF_MARKER);
                if payload_bytes <= super::INLINE_PAYLOAD_LIMIT && !collides_with_blob_reference {
                    return Ok(event.clone());
                }
                let global_offset = params
                    .global
                    .first_offset
                    .checked_add(index as u64)
                    .ok_or_else(|| "ERR_STREAM_OFFSET_EXHAUSTED".to_string())?;
                let checksum = super::payload_checksum(&event.body, event.metadata.as_ref());
                txn.put(
                    super::encode_payload_blob_key(global_offset),
                    super::encode_payload_blob(&event.body, event.metadata.as_ref(), checksum)?,
                    self.ttl.ttl_seconds,
                )
                .map_err(|error| format!("write Stream payload blob failed: {error:?}"))?;
                Ok(EventPayload {
                    body: super::encode_payload_blob_ref(global_offset, checksum),
                    metadata: None,
                    discriminator: event.discriminator.clone(),
                })
            })
            .collect()
    }

    pub(super) fn build_realm_page_records(
        params: &PromotionFrontierWriteRowsParams<'_>,
        expires_at: Option<u64>,
    ) -> Vec<CompactRealmPageRecord> {
        let PromotionFrontierWriteRowsParams {
            area,
            resource,
            first_resource_offset,
            first_area_offset,
            first_global_offset,
            events,
            created_at,
            ..
        } = *params;
        let mut realm_records = Vec::with_capacity(events.len());
        let area = std::sync::Arc::<str>::from(area);
        let resource = std::sync::Arc::<str>::from(resource);

        for (index, _event) in events.iter().enumerate() {
            let resource_offset = first_resource_offset + index as u64;
            let area_offset = first_area_offset + index as u64;
            let global_offset = first_global_offset + index as u64;
            let parent_fragment_start = if global_offset / GLOBAL_PAGE_RECORD_LIMIT
                == first_global_offset / GLOBAL_PAGE_RECORD_LIMIT
            {
                first_global_offset
            } else {
                global_offset / GLOBAL_PAGE_RECORD_LIMIT * GLOBAL_PAGE_RECORD_LIMIT
            };

            realm_records.push(CompactRealmPageRecord {
                area: area.clone(),
                resource: resource.clone(),
                area_offset,
                resource_offset,
                body: super::encode_payload_locator(global_offset, parent_fragment_start),
                metadata: None,
                created_at,
                expires_at,
            });
        }

        realm_records
    }

    pub(super) fn build_promotion_frontier_area_records(
        events: &[EventPayload],
        resource: &str,
        first_resource_offset: u64,
        first_global_offset: u64,
        created_at: u64,
        expires_at: Option<u64>,
    ) -> Vec<CompactAreaPageRecord> {
        let mut records = Vec::with_capacity(events.len());
        let resource = std::sync::Arc::<str>::from(resource);

        for (index, _event) in events.iter().enumerate() {
            let global_offset = first_global_offset + index as u64;
            let parent_fragment_start = if global_offset / GLOBAL_PAGE_RECORD_LIMIT
                == first_global_offset / GLOBAL_PAGE_RECORD_LIMIT
            {
                first_global_offset
            } else {
                global_offset / GLOBAL_PAGE_RECORD_LIMIT * GLOBAL_PAGE_RECORD_LIMIT
            };
            records.push(CompactAreaPageRecord {
                resource: resource.clone(),
                resource_offset: first_resource_offset + index as u64,
                body: super::encode_payload_locator(global_offset, parent_fragment_start),
                metadata: None,
                created_at,
                expires_at,
            });
        }

        records
    }

    pub(super) fn build_promotion_frontier_resource_records(
        events: &[EventPayload],
        first_area_offset: u64,
        first_realm_offset: u64,
        created_at: u64,
        expires_at: Option<u64>,
    ) -> Vec<CompactResourcePageRecord> {
        let mut records = Vec::with_capacity(events.len());

        for (index, event) in events.iter().enumerate() {
            records.push(CompactResourcePageRecord {
                area_offset: first_area_offset + index as u64,
                realm_offset: first_realm_offset + index as u64,
                body: event.body.clone(),
                metadata: event.metadata.clone(),
                created_at,
                expires_at,
            });
        }

        records
    }

    pub(super) fn write_compact_area_records(
        txn: &mut cntryl_midge::Transaction,
        realm: &str,
        area: &str,
        first_area_offset: u64,
        records: &[CompactAreaPageRecord],
        ttl_opt: Option<u64>,
    ) -> Result<(), String> {
        if records.is_empty() {
            return Ok(());
        }

        // Broad-scope writes are immutable commit fragments keyed by their
        // exact first offset. Do not align and merge these rows: concurrent
        // resources can commit into the same 64-offset bucket. Area readers
        // prefix-scan every fragment in offset order.
        let mut next_record_index = 0usize;
        let mut current_area_offset = first_area_offset;

        while next_record_index < records.len() {
            let page_start_offset = Self::page_start_offset(current_area_offset);
            let page_offset = u64_to_usize_saturating(current_area_offset - page_start_offset);
            let append_count =
                (REALM_PAGE_RECORD_LIMIT - page_offset).min(records.len() - next_record_index);
            txn.put(
                encode_compact_area_page_key(realm, area, current_area_offset),
                CompactAreaPageValue {
                    records: records[next_record_index..next_record_index + append_count].to_vec(),
                }
                .encode(),
                ttl_opt,
            )
            .map_err(|e| format!("txn put failed: {e:?}"))?;

            next_record_index += append_count;
            current_area_offset = current_area_offset.saturating_add(append_count as u64);
        }

        Ok(())
    }

    pub(super) fn write_compact_resource_records(
        txn: &mut cntryl_midge::Transaction,
        realm: &str,
        area: &str,
        resource: &str,
        first_resource_offset: u64,
        records: &[CompactResourcePageRecord],
        ttl_opt: Option<u64>,
    ) -> Result<(), String> {
        if records.is_empty() {
            return Ok(());
        }

        // D4 resource history is immutable just like the broader planes. Each
        // commit writes a uniquely keyed fragment and never reads or rewrites
        // historical payload bytes.
        let mut next_record_index = 0usize;
        let mut current_resource_offset = first_resource_offset;

        while next_record_index < records.len() {
            let page_start_offset = Self::page_start_offset(current_resource_offset);
            let page_offset = u64_to_usize_saturating(current_resource_offset - page_start_offset);
            let append_count =
                (REALM_PAGE_RECORD_LIMIT - page_offset).min(records.len() - next_record_index);

            txn.put(
                encode_compact_resource_page_key(realm, area, resource, current_resource_offset),
                CompactResourcePageValue {
                    records: records[next_record_index..next_record_index + append_count].to_vec(),
                }
                .encode(),
                ttl_opt,
            )
            .map_err(|e| format!("txn put failed: {e:?}"))?;

            next_record_index += append_count;
            current_resource_offset = current_resource_offset.saturating_add(append_count as u64);
        }

        Ok(())
    }

    pub(super) fn write_compressed_compact_realm_records(
        txn: &mut cntryl_midge::Transaction,
        realm: &str,
        first_realm_offset: u64,
        records: &[CompactRealmPageRecord],
        ttl_opt: Option<u64>,
    ) -> Result<(), String> {
        if records.is_empty() {
            return Ok(());
        }

        // Realm posting entries retain this exact fragment start so filtered
        // reads can address immutable same-bucket fragments independently.
        let mut next_record_index = 0usize;
        let mut current_realm_offset = first_realm_offset;

        while next_record_index < records.len() {
            let page_start_offset = Self::page_start_offset(current_realm_offset);
            let page_offset = u64_to_usize_saturating(current_realm_offset - page_start_offset);
            let append_count =
                (REALM_PAGE_RECORD_LIMIT - page_offset).min(records.len() - next_record_index);
            txn.put(
                encode_compressed_compact_realm_page_key(realm, current_realm_offset),
                CompressedCompactRealmPageValue {
                    records: records[next_record_index..next_record_index + append_count].to_vec(),
                }
                .encode(),
                ttl_opt,
            )
            .map_err(|e| format!("txn put failed: {e:?}"))?;

            next_record_index += append_count;
            current_realm_offset = current_realm_offset.saturating_add(append_count as u64);
        }

        Ok(())
    }

    pub(super) fn write_promotion_frontier_event_rows(
        &self,
        txn: &mut cntryl_midge::Transaction,
        params: &PromotionFrontierWriteRowsParams<'_>,
    ) -> Result<(), String> {
        let PromotionFrontierWriteRowsParams {
            realm,
            area,
            resource,
            first_resource_offset,
            first_area_offset,
            first_realm_offset,
            first_global_offset,
            events,
            created_at,
        } = *params;
        let expires_at = self.absolute_expiration(created_at);
        let resource_records = Self::build_promotion_frontier_resource_records(
            events,
            first_area_offset,
            first_realm_offset,
            created_at,
            expires_at,
        );
        Self::write_compact_resource_records(
            txn,
            realm,
            area,
            resource,
            first_resource_offset,
            &resource_records,
            None,
        )?;

        let area_records = Self::build_promotion_frontier_area_records(
            events,
            resource,
            first_resource_offset,
            first_global_offset,
            created_at,
            expires_at,
        );
        Self::write_compact_area_records(txn, realm, area, first_area_offset, &area_records, None)?;

        let realm_records = Self::build_realm_page_records(params, expires_at);
        Self::write_compressed_compact_realm_records(
            txn,
            realm,
            first_realm_offset,
            &realm_records,
            None,
        )
    }

    pub(super) fn commit_promotion_frontier_batch(
        &self,
        params: CommitPromotionFrontierBatchParams<'_>,
    ) -> Result<(CommitResponse, ResourceMetaValue), PromotionCommitFailure> {
        let plan = match self.derive_promotion_frontier_batch_write_plan(&params) {
            Ok(plan) => plan,
            Err(error) => {
                let count = u64::try_from(params.events.len()).unwrap_or(u64::MAX);
                self.skip_failed_allocation(
                    &params,
                    params.global.first_offset.saturating_add(count),
                )
                .map_err(PromotionCommitFailure::Resolved)?;
                return Err(PromotionCommitFailure::Resolved(error));
            }
        };
        let end_global_offset = plan.last_global_offset.saturating_add(1);
        let admission = super::write_admission::StreamWriteAdmission::new(params.family);
        let resource_meta_after = loop {
            let mut txn = match self.write_promotion_frontier_batch_rows(&params, &plan) {
                Ok(txn) => txn,
                Err(
                    error @ (PromotionWriteFailure::WriterFenced | PromotionWriteFailure::Dropped),
                ) => {
                    self.skip_failed_allocation(&params, end_global_offset)
                        .map_err(PromotionCommitFailure::Resolved)?;
                    let code = if matches!(error, PromotionWriteFailure::Dropped) {
                        super::StreamStoreError::Dropped.store_code()
                    } else {
                        "ERR_STREAM_WRITER_FENCED"
                    };
                    return Err(PromotionCommitFailure::Resolved(code.to_string()));
                }
                Err(PromotionWriteFailure::ScopeConflict) => {
                    return Err(PromotionCommitFailure::ScopeConflict);
                }
                Err(PromotionWriteFailure::Other(error)) => {
                    return Err(PromotionCommitFailure::Retryable(error));
                }
            };
            let resource_meta_after =
                Self::persist_promotion_frontier_counters_and_metadata(&mut txn, &params, &plan)
                    .map_err(PromotionCommitFailure::Retryable)?;
            match self.commit_promotion_frontier_tx(txn, params.family, params.mode) {
                Ok(()) => break resource_meta_after,
                Err(PromotionTransactionFailure::AdmissionRejected) => {
                    admission.rejected();
                    admission
                        .wait(&self.db)
                        .map_err(PromotionCommitFailure::Retryable)?;
                }
                Err(PromotionTransactionFailure::WriteConflict) => {
                    let epoch_key = encode_family_writer_epoch_key();
                    match self.verify_current_writer_epoch(
                        params.family,
                        params.global.writer_epoch,
                        &epoch_key,
                    ) {
                        Ok(true) => {
                            return Err(PromotionCommitFailure::ScopeConflict);
                        }
                        Ok(false) => {
                            self.skip_failed_allocation(&params, end_global_offset)
                                .map_err(PromotionCommitFailure::Resolved)?;
                            return Err(PromotionCommitFailure::Resolved(
                                "ERR_STREAM_WRITER_FENCED".to_string(),
                            ));
                        }
                        Err(error) => {
                            return Err(PromotionCommitFailure::Retryable(error));
                        }
                    }
                }
                Err(PromotionTransactionFailure::Ambiguous(error)) => {
                    return Err(PromotionCommitFailure::Ambiguous(error));
                }
                Err(PromotionTransactionFailure::Other(error)) => {
                    return Err(PromotionCommitFailure::Retryable(error));
                }
            }
        };
        self.queue_committed_maintenance_buckets(&params, &plan);
        #[cfg(feature = "benchkit")]
        let checkpoint_started = crate::commit_timing::start();
        self.resolve_durable_global_range(
            params.family,
            params.global.first_offset,
            end_global_offset,
        );

        #[cfg(feature = "benchkit")]
        crate::commit_timing::finish(checkpoint_started, "global_checkpoint", params.family);
        Ok((
            Self::build_promotion_frontier_commit_response(params, &plan),
            resource_meta_after,
        ))
    }

    pub(super) fn derive_promotion_frontier_batch_write_plan(
        &self,
        params: &CommitPromotionFrontierBatchParams<'_>,
    ) -> Result<PromotionFrontierBatchWritePlan, String> {
        let created_at = self.now_epoch_ms();
        let batch_size = params.events.len();
        let batch_size_u64 =
            u64::try_from(batch_size).map_err(|_| "ERR_STREAM_OFFSET_EXHAUSTED".to_string())?;
        let next_resource_offset = params
            .first_resource_offset
            .checked_add(batch_size_u64)
            .ok_or_else(|| "ERR_STREAM_OFFSET_EXHAUSTED".to_string())?;
        let next_area_offset = params
            .first_area_offset
            .checked_add(batch_size_u64)
            .ok_or_else(|| "ERR_STREAM_OFFSET_EXHAUSTED".to_string())?;
        let next_realm_offset = params
            .first_realm_offset
            .checked_add(batch_size_u64)
            .ok_or_else(|| "ERR_STREAM_OFFSET_EXHAUSTED".to_string())?;
        let last_resource_offset = next_resource_offset - 1;
        let last_area_offset = next_area_offset - 1;
        let last_realm_offset = next_realm_offset - 1;
        let last_global_offset = params
            .global
            .first_offset
            .checked_add(batch_size_u64)
            .ok_or_else(|| "ERR_STREAM_OFFSET_EXHAUSTED".to_string())?
            - 1;
        let committed_size_delta = params
            .events
            .iter()
            .map(Self::event_size_bytes)
            .try_fold(0_u64, u64::checked_add)
            .ok_or_else(|| "ERR_STREAM_SIZE_EXHAUSTED".to_string())?;
        let committed_size_after = params
            .committed_size_before
            .checked_add(committed_size_delta)
            .ok_or_else(|| "ERR_STREAM_SIZE_EXHAUSTED".to_string())?;

        Ok(PromotionFrontierBatchWritePlan {
            created_at,
            expires_at: self.absolute_expiration(created_at),
            batch_size,
            last_resource_offset,
            last_area_offset,
            last_realm_offset,
            last_global_offset,
            committed_size_after,
        })
    }

    fn write_promotion_frontier_batch_rows(
        &self,
        params: &CommitPromotionFrontierBatchParams<'_>,
        plan: &PromotionFrontierBatchWritePlan,
    ) -> Result<cntryl_midge::Transaction, PromotionWriteFailure> {
        let mut txn = self.begin_promotion_frontier_tx(params.family)?;
        self.guard_append_reset(&mut txn, params)?;
        self.assert_promotion_writer_epoch(&mut txn, params.family, params.global.writer_epoch)?;
        params
            .global
            .claim_with_event(&mut txn, plan.last_global_offset + 1)?;
        self.write_promotion_frontier_item_rows(&mut txn, params, plan)?;
        Ok(txn)
    }

    pub(super) fn begin_promotion_frontier_tx(
        &self,
        family: u64,
    ) -> Result<cntryl_midge::Transaction, PromotionWriteFailure> {
        let mut txn = self
            .db
            .begin_tx(
                u64_to_u32_saturating(family),
                cntryl_midge::TransactionMode::ReadWrite,
            )
            .map_err(|e| PromotionWriteFailure::Other(format!("begin_tx failed: {e:?}")))?;
        txn.set_conflict_policy(cntryl_midge::ConflictPolicy::AbortOnWriteConflict);
        Ok(txn)
    }

    #[cfg_attr(not(test), allow(clippy::unused_self))]
    pub(super) fn assert_promotion_writer_epoch(
        &self,
        txn: &mut cntryl_midge::Transaction,
        family: u64,
        writer_epoch: u64,
    ) -> Result<(), PromotionWriteFailure> {
        #[cfg(not(test))]
        let _ = family;
        let epoch_key = encode_family_writer_epoch_key();
        let current_epoch = txn
            .get(&epoch_key)
            .map_err(|error| {
                PromotionWriteFailure::Other(format!("read family writer epoch failed: {error:?}"))
            })?
            .map_or(Ok(0), |bytes| {
                RealmCounterValue::decode(&bytes).map(|value| value.next_offset)
            })?;
        if current_epoch != writer_epoch {
            return Err(PromotionWriteFailure::WriterFenced);
        }
        txn.assert_value(
            epoch_key.clone(),
            Some(
                RealmCounterValue {
                    next_offset: writer_epoch,
                }
                .encode(),
            ),
        )
        .map_err(|error| {
            PromotionWriteFailure::Other(format!("assert family writer epoch failed: {error:?}"))
        })?;
        #[cfg(test)]
        if self
            .fence_next_global_reservation
            .swap(false, Ordering::AcqRel)
        {
            self.advance_family_writer_epoch(family)
                .map_err(PromotionWriteFailure::Other)?;
        }
        // The assertion validates the frozen epoch and rejects any later
        // epoch change at Midge's serialized commit boundary. A separate
        // read-only transaction here cannot close that race and duplicates
        // the point read on every healthy append. Recheck only after conflict
        // to distinguish writer fencing from a broad-scope conflict.
        Ok(())
    }

    /// Write one resource's rows and broad-scope counters into `txn`. The
    /// caller has already guarded the resource reset, asserted the writer
    /// epoch and claimed the global range.
    pub(super) fn write_promotion_frontier_item_rows(
        &self,
        txn: &mut cntryl_midge::Transaction,
        params: &CommitPromotionFrontierBatchParams<'_>,
        plan: &PromotionFrontierBatchWritePlan,
    ) -> Result<(), PromotionWriteFailure> {
        self.reserve_broad_scope_ranges(txn, params, plan)?;

        let stored_events = self.write_large_payload_blobs(txn, params)?;

        self.write_promotion_frontier_event_rows(
            txn,
            &PromotionFrontierWriteRowsParams {
                realm: params.realm,
                area: params.area,
                resource: params.resource,
                first_resource_offset: params.first_resource_offset,
                first_area_offset: params.first_area_offset,
                first_realm_offset: params.first_realm_offset,
                first_global_offset: params.global.first_offset,
                events: &stored_events,
                created_at: plan.created_at,
            },
        )?;
        Self::write_discriminator_rows(
            txn,
            DiscriminatorWriteRowsParams {
                realm: params.realm,
                area: params.area,
                resource: params.resource,
                first_resource_offset: params.first_resource_offset,
                first_area_offset: params.first_area_offset,
                first_realm_offset: params.first_realm_offset,
                first_global_offset: params.global.first_offset,
                events: params.events,
                ttl_opt: self.ttl.ttl_seconds,
            },
        )?;
        let global_records = Self::build_global_page_records(
            params,
            plan.created_at,
            plan.expires_at,
            &stored_events,
        );
        let mut record_index = 0usize;
        while record_index < global_records.len() {
            let fragment_start = params.global.first_offset + record_index as u64;
            let room = GLOBAL_PAGE_RECORD_LIMIT - fragment_start % GLOBAL_PAGE_RECORD_LIMIT;
            let count = usize::try_from(room)
                .unwrap_or(usize::MAX)
                .min(global_records.len() - record_index);
            txn.put(
                encode_compact_global_page_key(fragment_start),
                CompactGlobalPageValue {
                    records: global_records[record_index..record_index + count].to_vec(),
                }
                .encode(),
                None,
            )
            .map_err(|error| format!("write compact global page failed: {error:?}"))?;
            record_index += count;
        }

        Self::write_posting_rows(txn, params, plan, None)?;
        Ok(())
    }

    fn reserve_broad_scope_ranges(
        &self,
        txn: &mut cntryl_midge::Transaction,
        params: &CommitPromotionFrontierBatchParams<'_>,
        plan: &PromotionFrontierBatchWritePlan,
    ) -> Result<(), PromotionWriteFailure> {
        let area_key = encode_area_counter_key(params.realm, params.area);
        let first_area_offset = txn
            .get(&area_key)
            .map_err(|error| {
                PromotionWriteFailure::Other(format!("read area counter failed: {error:?}"))
            })?
            .map_or_else(
                || self.scan_next_area_offset(params.family, params.realm, params.area),
                |bytes| AreaCounterValue::decode(&bytes).map(|value| value.next_offset),
            )
            .map_err(PromotionWriteFailure::Other)?;
        if first_area_offset != params.first_area_offset {
            return Err(PromotionWriteFailure::ScopeConflict);
        }

        let realm_key = encode_realm_counter_key(params.realm);
        let first_realm_offset = txn
            .get(&realm_key)
            .map_err(|error| {
                PromotionWriteFailure::Other(format!("read realm counter failed: {error:?}"))
            })?
            .map_or_else(
                || self.scan_next_realm_offset(params.family, params.realm),
                |bytes| RealmCounterValue::decode(&bytes).map(|value| value.next_offset),
            )
            .map_err(PromotionWriteFailure::Other)?;
        if first_realm_offset != params.first_realm_offset {
            return Err(PromotionWriteFailure::ScopeConflict);
        }

        txn.put(
            area_key,
            AreaCounterValue {
                next_offset: plan.last_area_offset.saturating_add(1),
            }
            .encode(),
            None,
        )
        .map_err(|error| {
            PromotionWriteFailure::Other(format!("write area counter failed: {error:?}"))
        })?;
        txn.put(
            realm_key,
            RealmCounterValue {
                next_offset: plan.last_realm_offset.saturating_add(1),
            }
            .encode(),
            None,
        )
        .map_err(|error| {
            PromotionWriteFailure::Other(format!("write realm counter failed: {error:?}"))
        })?;
        Ok(())
    }

    fn write_posting_rows(
        txn: &mut cntryl_midge::Transaction,
        params: &CommitPromotionFrontierBatchParams<'_>,
        plan: &PromotionFrontierBatchWritePlan,
        ttl: Option<u64>,
    ) -> Result<(), String> {
        let fragment_start = |offset: u64, first: u64, page_size: u64| {
            if offset / page_size == first / page_size {
                first
            } else {
                offset / page_size * page_size
            }
        };
        let realm_entries: Vec<PostingEntry> = (params.first_realm_offset..=plan.last_realm_offset)
            .map(|offset| PostingEntry {
                offset,
                parent_fragment_start: fragment_start(
                    offset,
                    params.first_realm_offset,
                    REALM_PAGE_RECORD_LIMIT as u64,
                ),
                expires_at: plan.expires_at,
            })
            .collect();
        for entries in posting_entry_pages(&realm_entries, REALM_PAGE_RECORD_LIMIT as u64) {
            txn.put(
                encode_realm_resource_posting_key(params.realm, params.resource, entries[0].offset),
                PostingPageValue {
                    entries: entries.to_vec(),
                }
                .encode(),
                ttl,
            )
            .map_err(|error| format!("write realm-resource posting failed: {error:?}"))?;
        }

        let global_entries: Vec<PostingEntry> = (params.global.first_offset
            ..=plan.last_global_offset)
            .map(|offset| PostingEntry {
                offset,
                parent_fragment_start: fragment_start(
                    offset,
                    params.global.first_offset,
                    GLOBAL_PAGE_RECORD_LIMIT,
                ),
                expires_at: plan.expires_at,
            })
            .collect();
        for entries in posting_entry_pages(&global_entries, GLOBAL_PAGE_RECORD_LIMIT) {
            let encoded = PostingPageValue {
                entries: entries.to_vec(),
            }
            .encode();
            for key in [
                encode_global_area_posting_key(params.area, entries[0].offset),
                encode_global_resource_posting_key(params.resource, entries[0].offset),
                encode_global_area_resource_posting_key(
                    params.area,
                    params.resource,
                    entries[0].offset,
                ),
            ] {
                txn.put(key, encoded.clone(), ttl)
                    .map_err(|error| format!("write global posting failed: {error:?}"))?;
            }
        }

        Ok(())
    }

    pub(super) fn persist_promotion_frontier_counters_and_metadata(
        txn: &mut cntryl_midge::Transaction,
        params: &CommitPromotionFrontierBatchParams<'_>,
        plan: &PromotionFrontierBatchWritePlan,
    ) -> Result<ResourceMetaValue, String> {
        let resource_meta_after = ResourceMetaValue {
            next_offset: plan.last_resource_offset.saturating_add(1),
            committed_size_bytes: plan.committed_size_after,
        };
        txn.put(
            encode_resource_meta_key(params.realm, params.area, params.resource),
            resource_meta_after.encode(),
            None,
        )
        .map_err(|e| format!("txn put failed: {e:?}"))?;

        Ok(resource_meta_after)
    }

    pub(super) fn build_promotion_frontier_commit_response(
        params: CommitPromotionFrontierBatchParams<'_>,
        plan: &PromotionFrontierBatchWritePlan,
    ) -> CommitResponse {
        CommitResponse {
            first_resource_offset: params.first_resource_offset,
            last_resource_offset: plan.last_resource_offset,
            first_area_offset: params.first_area_offset,
            last_area_offset: plan.last_area_offset,
            first_realm_offset: params.first_realm_offset,
            last_realm_offset: plan.last_realm_offset,
            first_global_offset: params.global.first_offset,
            last_global_offset: plan.last_global_offset,
            batch_size: plan.batch_size,
            ingest_metadata: params.ingest_metadata,
        }
    }
}
