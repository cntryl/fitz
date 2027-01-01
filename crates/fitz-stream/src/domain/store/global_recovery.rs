use super::{
    encode_compact_global_page_key, encode_family_writer_epoch_key, encode_global_counter_key,
    encode_global_watermark_key, family_to_storage_partition, Bytes, CompactGlobalPageValue,
    RealmCounterValue, StreamStore, WatermarkValue,
};

impl StreamStore {
    /// Whether the family needs no recovery before it is used.
    pub(in crate::domain) fn is_recovered(&self, family: u64) -> bool {
        self.recovered_global_families.lock().contains(&family)
    }

    pub(super) fn recover_global_ordering_once(&self, family: u64) -> Result<(), String> {
        if self.recovered_global_families.lock().contains(&family) {
            return Ok(());
        }

        let guard = self.family_sequence_guard(family);
        let _lock = guard.lock();
        if self.recovered_global_families.lock().contains(&family) {
            return Ok(());
        }

        self.recover_global_ordering_locked(family, None)
    }

    /// The caller holds this family's sequencing mutex. `deadline` is the DROP
    /// request's deadline when a DROP runs the recovery.
    pub(super) fn recover_global_ordering_locked(
        &self,
        family: u64,
        deadline: Option<std::time::Instant>,
    ) -> Result<(), String> {
        let admission = super::write_admission::StreamWriteAdmission::within_drop(family, deadline);
        loop {
            let (txn, repaired_head) = self.prepare_global_recovery(family)?;
            match Self::submit(txn, admission.limit(self.sync_write_options)) {
                Ok(()) => return self.finish_recovery_cache(family, repaired_head, deadline),
                Err(cntryl_midge::MidgeError::WriteConflict(_)) => {
                    if deadline.is_some_and(|limit| std::time::Instant::now() >= limit) {
                        return Err(super::drop_mutation::timeout());
                    }
                }
                Err(error) => {
                    return Err(admission
                        .refusal(&error)
                        .unwrap_or_else(|| format!("commit global recovery failed: {error:?}")))
                }
            }
        }
    }

    fn prepare_global_recovery(
        &self,
        family: u64,
    ) -> Result<(cntryl_midge::Transaction, u64), String> {
        let mut txn = self
            .db
            .begin_tx(
                family_to_storage_partition(family),
                cntryl_midge::TransactionMode::ReadWrite,
            )
            .map_err(|error| format!("begin global recovery failed: {error:?}"))?;

        // An event can claim the global head while this fence is being prepared.
        // Rebuild the repair from a fresh snapshot if that claim commits first.
        txn.set_conflict_policy(cntryl_midge::ConflictPolicy::AbortOnWriteConflict);
        let epoch_key = encode_family_writer_epoch_key();
        let current_epoch = txn
            .get(&epoch_key)
            .map_err(|error| format!("read writer epoch during recovery failed: {error:?}"))?
            .map_or(Ok(0), |bytes| {
                RealmCounterValue::decode(&bytes).map(|value| value.next_offset)
            })?;
        let next_epoch = current_epoch
            .checked_add(1)
            .ok_or_else(|| "ERR_STREAM_WRITER_EPOCH_EXHAUSTED".to_string())?;
        let counter_key = encode_global_counter_key();
        let persisted_head = txn
            .get(&counter_key)
            .map_err(|error| format!("read global head during recovery failed: {error:?}"))?
            .map_or(Ok(0), |bytes| {
                RealmCounterValue::decode(&bytes).map(|value| value.next_offset)
            })?;
        let ceiling = super::global_allocation::read_global_ceiling(&txn)?;
        let mut prefix = encode_compact_global_page_key(0);
        prefix.truncate(prefix.len().saturating_sub(24));
        // Delay staging writes until after the scan so Midge can read the
        // snapshot directly without merging a transaction write set.
        let query = cntryl_midge::Query::new()
            .prefix(Bytes::from(prefix))
            .reverse()
            .limit(1);
        let durable_head = fitz_storage::storage::domain_scan::try_fold_scan(
            &txn,
            &query,
            "scan global fragments during recovery failed",
            0,
            |_, key, value| {
                let first = super::decode_realm_offset_from_key(key)?;
                let page = CompactGlobalPageValue::try_decode(value)?;
                let count = u64::try_from(page.records.len())
                    .map_err(|_| "ERR_STREAM_OFFSET_EXHAUSTED".to_string())?;
                Ok(std::ops::ControlFlow::Break(first.saturating_add(count)))
            },
        )?;
        txn.put(
            epoch_key,
            RealmCounterValue {
                next_offset: next_epoch,
            }
            .encode(),
            None,
        )
        .map_err(|error| format!("write writer epoch during recovery failed: {error:?}"))?;
        // The durable epoch fence above makes every missing reservation below
        // the allocation head terminal: an old writer either committed before
        // this transaction or conflicts on the epoch key afterward. Those
        // missing ranges are therefore resolved skips, so the repaired global
        // watermark intentionally advances to the allocation head rather than
        // stopping at the highest record-bearing fragment.
        // A crash can lose Buffered events together with their grants. Readers
        // may have seen them, so continue at the synced ceiling above them.
        let repaired_head = persisted_head.max(durable_head).max(ceiling);
        txn.put(
            counter_key,
            RealmCounterValue {
                next_offset: repaired_head,
            }
            .encode(),
            None,
        )
        .map_err(|error| format!("repair global head failed: {error:?}"))?;
        txn.put(
            encode_global_watermark_key(),
            WatermarkValue {
                watermark: repaired_head,
            }
            .encode(),
            None,
        )
        .map_err(|error| format!("repair global watermark failed: {error:?}"))?;
        Ok((txn, repaired_head))
    }

    fn finish_recovery_cache(
        &self,
        family: u64,
        repaired_head: u64,
        deadline: Option<std::time::Instant>,
    ) -> Result<(), String> {
        let completion = if let Some(deadline) = deadline {
            let mut states = self
                .global_completion_states
                .try_lock_until(deadline)
                .ok_or_else(super::drop_mutation::timeout)?;
            states.entry(family).or_default().clone()
        } else {
            self.global_completion_state(family)
        };
        let mut completion = if let Some(deadline) = deadline {
            completion
                .try_lock_until(deadline)
                .ok_or_else(super::drop_mutation::timeout)?
        } else {
            completion.lock()
        };
        // The new writer epoch fences the open reservations, and the repaired
        // head skips them. A retried COMMIT has to reserve its range again.
        self.pending_global_reservations
            .lock()
            .retain(|(pending_family, ..), _| *pending_family != family);
        completion.watermark = Some(repaired_head);
        completion.resolved.clear();
        let mut recovered = if let Some(deadline) = deadline {
            self.recovered_global_families
                .try_lock_until(deadline)
                .ok_or_else(super::drop_mutation::timeout)?
        } else {
            self.recovered_global_families.lock()
        };
        recovered.insert(family);
        Ok(())
    }
}
