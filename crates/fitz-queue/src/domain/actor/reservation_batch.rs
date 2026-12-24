//! Persist one batch of reservation counters before granting live tokens.

use super::mutation_storage::QueueMutationError;
use super::recovery_store::QueueTransaction;
use super::{
    Bytes, Inflight, QueueActor, QueueCommit, QueueRecord, QueueState, ReadyEntry, ReservedMessage,
};
use crate::domain::QueueResponse;

pub(super) struct PreparedReservation {
    pub(super) ready: ReadyEntry,
    pub(super) record: QueueRecord,
    pub(super) inflight: Inflight,
    pub(super) message: ReservedMessage,
}

impl QueueActor {
    pub(super) fn next_reservation_epoch(&self, id: super::MessageId) -> Option<u64> {
        self.records
            .get(&id)
            .map_or(Some(1), |record| record.inflight_epoch.checked_add(1))
    }

    pub(super) fn prepare_reservation(
        &self,
        ready: ReadyEntry,
        body: Bytes,
        inflight: Inflight,
        inflight_seconds: u64,
        now_ms: u64,
    ) -> PreparedReservation {
        let mut record = self
            .records
            .get(&ready.id)
            .expect("hydrated reservation record")
            .metadata_only_from();
        record.attempts = inflight.attempts;
        record.state = QueueState::Ready;
        record.visible_at_ms = 0;
        record.inflight_epoch = inflight.inflight_epoch;
        record.inflight_token = None;
        record.inflight_expires_at_ms = None;
        record.last_inflight_at_ms = Some(now_ms);
        PreparedReservation {
            ready,
            record,
            message: ReservedMessage {
                id: ready.id,
                body,
                token: inflight.token,
                inflight_seconds,
                attempts: inflight.attempts,
            },
            inflight,
        }
    }

    pub(super) fn commit_reservation_batch(
        &mut self,
        prepared: Vec<PreparedReservation>,
    ) -> Result<(Vec<ReservedMessage>, bool), QueueResponse> {
        if self.storage_outcome_is_unknown() {
            // Moving an earlier message to the dead letters was not confirmed.
            self.restore_prepared_reservations(prepared.into_iter(), false);
            return Err(QueueResponse::Unsettled);
        }
        if prepared.is_empty() {
            return Ok((Vec::new(), false));
        }
        if let Err(error) = self.persist_reservation_counters(&prepared) {
            if self.storage_outcome_is_unknown() {
                self.remember_undelivered_attempts(&prepared);
            }
            self.restore_prepared_reservations(prepared.into_iter(), false);
            return Err(error.into_response());
        }

        let mut live = Vec::with_capacity(prepared.len());
        // The counters are committed. A failed cleanup must not cost live
        // messages their attempt. Leave expired entries for due work and stop
        // writing after the first failure.
        let mut expired = Vec::new();
        for item in prepared {
            if !self.record_has_expired(&item.record) {
                live.push(item);
                continue;
            }
            if expired.is_empty() {
                match self.remove_expired_prepared_message(item.message.id) {
                    Ok(()) => continue,
                    Err(error) => tracing::warn!(
                        message_id = item.message.id.as_u64(),
                        error = %error,
                        "Failed to remove an expired message after reserving a batch"
                    ),
                }
            }
            expired.push(item);
        }
        let cleanup_failed = !expired.is_empty();
        // The writes above can have waited for storage, and a worker has the
        // lease only from now on.
        let now = self.clock.now_instant();
        let now_epoch_ms = self.clock.now_epoch_ms();
        let mut messages = Vec::with_capacity(live.len());
        for mut item in live {
            let id = item.message.id;
            // A later cleanup can outlast an earlier item's retention.
            if item
                .record
                .retention_expires_at_ms
                .is_some_and(|end| end <= now_epoch_ms)
            {
                expired.push(item);
                continue;
            }
            // The request was refused at its start if its time does not fit.
            if let Ok((expires_at, expires_at_epoch_ms)) =
                Self::inflight_expiration(now, now_epoch_ms, item.message.inflight_seconds)
            {
                item.inflight.expires_at = expires_at;
                item.inflight.expires_at_epoch_ms = expires_at_epoch_ms;
            }
            self.undelivered_attempts.remove(&id);
            self.cache_record(id, item.record);
            self.update_cached_inflight_metadata(
                id,
                item.inflight.inflight_epoch,
                Some(item.inflight.token),
                Some(item.inflight.expires_at_epoch_ms),
                self.records
                    .get(&id)
                    .and_then(|record| record.last_inflight_at_ms),
            );
            self.schedule_inflight_expiration(
                id,
                item.inflight.inflight_epoch,
                item.inflight.expires_at,
                item.inflight.expires_at_epoch_ms,
            );
            self.inflight.insert(id, item.inflight);
            self.evict_cached_body(id);
            messages.push(item.message);
        }
        if !expired.is_empty() {
            expired.sort_unstable_by_key(|item| item.ready.ready_seq);
            self.restore_prepared_reservations(expired.into_iter(), true);
        }
        Ok((messages, cleanup_failed))
    }

    fn restore_prepared_reservations(
        &mut self,
        prepared: impl DoubleEndedIterator<Item = PreparedReservation>,
        counters_committed: bool,
    ) {
        for item in prepared.rev() {
            if counters_committed {
                self.cache_record(item.message.id, item.record);
            }
            self.ready.push_front(item.ready);
        }
        self.refresh_ready_count();
        self.recompute_oldest_ready_enqueued_at_ms();
    }

    fn persist_reservation_counters(
        &self,
        prepared: &[PreparedReservation],
    ) -> Result<(), QueueMutationError> {
        let prepare = |txn: &mut QueueTransaction| -> Result<(), String> {
            for item in prepared {
                txn.put(
                    self.cached_header_key(item.message.id),
                    Self::encode_record_header(&item.record),
                    self.record_ttl_seconds(&item.record),
                )
                .map_err(|error| error.to_string())?;
            }
            Ok(())
        };
        let mut txn = self.persistence.store.begin(
            self.queue_key.family.id(),
            super::recovery_store::QueueTransactionMode::ReadWrite,
        )?;
        prepare(&mut txn)?;
        self.commit_prepared_with_admission_retry(txn, QueueCommit::Reserve, prepare)
    }
}
