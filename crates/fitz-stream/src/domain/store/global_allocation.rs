use super::{
    encode_family_writer_epoch_key, encode_global_counter_key, encode_global_watermark_key,
    family_to_storage_partition, Bytes, CommitPromotionFrontierBatchParams, GlobalAllocation,
    GlobalReservation, PromotionWriteFailure, RealmCounterValue, StreamStore, WatermarkValue,
};
use cntryl_midge::Transaction;

fn stage_global_head(
    txn: &mut Transaction,
    observed: Option<Bytes>,
    next: u64,
) -> Result<(), String> {
    let key = encode_global_counter_key();
    txn.assert_value(key.clone(), observed.map(|bytes| bytes.to_vec()))
        .map_err(|error| format!("assert global allocation head failed: {error:?}"))?;
    txn.put(key, RealmCounterValue { next_offset: next }.encode(), None)
        .map_err(|error| format!("write global counter failed: {error:?}"))
}

impl GlobalReservation {
    pub(super) fn claim_with_event(
        self,
        txn: &mut Transaction,
        end: u64,
    ) -> Result<(), PromotionWriteFailure> {
        if self.allocation == GlobalAllocation::Reserved {
            return Ok(());
        }

        let current = txn
            .get(&encode_global_counter_key())
            .map_err(|error| format!("read global allocation head failed: {error:?}"))?;
        let head = current.as_deref().map_or(Ok(0), |bytes| {
            RealmCounterValue::decode(bytes).map(|value| value.next_offset)
        })?;
        if head != self.first_offset {
            return Err(PromotionWriteFailure::ScopeConflict);
        }

        // Recheck contiguity in the event transaction before advancing visibility.
        let key = encode_global_watermark_key();
        let checkpoint = txn
            .get(&key)
            .map_err(|error| format!("read global watermark failed: {error:?}"))?;
        let watermark = checkpoint.as_deref().map_or(Ok(0), |bytes| {
            WatermarkValue::decode(bytes).map(|value| value.watermark)
        })?;
        if watermark != self.first_offset {
            return Err(PromotionWriteFailure::ScopeConflict);
        }

        stage_global_head(txn, current, end)?;
        txn.assert_value(key.clone(), checkpoint.map(|bytes| bytes.to_vec()))
            .map_err(|error| format!("assert global watermark failed: {error:?}"))?;
        txn.put(key, WatermarkValue { watermark: end }.encode(), None)
            .map_err(|error| format!("write global watermark failed: {error:?}"))?;
        Ok(())
    }
}

impl StreamStore {
    pub(super) fn skip_failed_allocation(
        &self,
        params: &CommitPromotionFrontierBatchParams<'_>,
        end: u64,
    ) -> Result<(), String> {
        if params.global.allocation == GlobalAllocation::Reserved {
            self.resolve_global_range(params.family, params.global.first_offset, end)?;
        }
        Ok(())
    }

    pub(super) fn reserve_global_range(
        &self,
        family: u64,
        batch_size: usize,
    ) -> Result<GlobalReservation, String> {
        self.allocate_global_range(family, batch_size, None, None)
    }

    pub(super) fn allocate_global_range(
        &self,
        family: u64,
        batch_size: usize,
        event_fence: Option<super::DropFence>,
        expected_epoch: Option<u64>,
    ) -> Result<GlobalReservation, String> {
        let guard = self.family_sequence_guard(family);
        let sequence_lock = guard.lock();
        let admission = super::write_admission::StreamWriteAdmission::new(family);
        loop {
            let mut txn = self
                .db
                .begin_tx(
                    family_to_storage_partition(family),
                    cntryl_midge::TransactionMode::ReadWrite,
                )
                .map_err(|error| format!("begin global reservation tx failed: {error:?}"))?;
            let key = encode_global_counter_key();
            let writer_epoch = txn
                .get(&encode_family_writer_epoch_key())
                .map_err(|error| format!("read family writer epoch failed: {error:?}"))?
                .map_or(Ok(0), |bytes| {
                    RealmCounterValue::decode(&bytes).map(|value| value.next_offset)
                })?;
            if expected_epoch.is_some_and(|epoch| epoch != writer_epoch) {
                return Err("ERR_STREAM_WRITER_FENCED".into());
            }
            let observed = txn
                .get(&key)
                .map_err(|error| format!("read global counter failed: {error:?}"))?;
            let first = observed.as_deref().map_or(Ok(0), |bytes| {
                RealmCounterValue::decode(bytes).map(|value| value.next_offset)
            })?;
            // A repeated DROP at the same head would rewrite the same cutoff.
            // Advance the head first in that case so DROP can fence this writer.
            if event_fence.is_some_and(|fence| !fence.matches_head(first)) {
                let watermark = txn
                    .get(&encode_global_watermark_key())
                    .map_err(|error| format!("read global watermark failed: {error:?}"))?
                    .map_or(Ok(0), |bytes| {
                        WatermarkValue::decode(&bytes).map(|value| value.watermark)
                    })?;
                if watermark == first {
                    return Ok(GlobalReservation {
                        first_offset: first,
                        writer_epoch,
                        allocation: GlobalAllocation::WithEvent,
                    });
                }
            }
            let count =
                u64::try_from(batch_size).map_err(|_| "ERR_STREAM_OFFSET_EXHAUSTED".to_string())?;
            let next = first
                .checked_add(count)
                .ok_or_else(|| "ERR_STREAM_OFFSET_EXHAUSTED".to_string())?;
            stage_global_head(&mut txn, observed, next)?;
            match Self::commit_storage_transaction(txn, self.sync_write_options) {
                Ok(()) => {
                    return Ok(GlobalReservation {
                        first_offset: first,
                        writer_epoch,
                        allocation: GlobalAllocation::Reserved,
                    })
                }
                Err(cntryl_midge::MidgeError::WriteConflict(_)) => {}
                Err(error)
                    if fitz_storage::storage::write_admission::is_l0_admission_rejection(
                        &error,
                        family_to_storage_partition(family),
                    ) =>
                {
                    admission.rejected();
                    admission.wait(&self.db)?;
                }
                Err(error) => {
                    let prefix = if matches!(&error, cntryl_midge::MidgeError::Timeout(_)) {
                        crate::domain::protocol::ERR_STREAM_TIMEOUT
                    } else {
                        ""
                    };
                    if matches!(
                        &error,
                        cntryl_midge::MidgeError::OutcomeUnknown(_)
                            | cntryl_midge::MidgeError::Timeout(_)
                    ) {
                        drop(sequence_lock);
                        self.recover_global_ordering_after_unknown_commit(family).map_err(|recovery_error| {
                            format!(
                                "{prefix}commit global reservation failed with unknown outcome: {error:?}; recovery failed: {recovery_error}"
                            )
                        })?;
                    }
                    return Err(format!(
                        "{prefix}commit global reservation failed: {error:?}"
                    ));
                }
            }
        }
    }
}
