//! Inflight-expiration and redelivery timer processing.

use super::{
    dlq::{decide_redelivery, DeadLetterCause, RedeliveryOutcome},
    Inflight, InflightExpiry, Instant, MessageId, QueueActor, QueueCommit, QueueRecord, Reverse,
    QUEUE_IDLE_HORIZON, QUEUE_STORAGE_RETRY_BACKOFF,
};
use crate::observability as obs;

impl QueueActor {
    pub(super) fn compact_inflight_timers(&mut self) {
        if self.timers.len() > self.inflight.len().saturating_mul(2).saturating_add(64) {
            // Failed token operations can schedule retries for the same live
            // epoch. Keep its earliest check instead of every duplicate.
            let mut earliest =
                super::FastMap::with_capacity_and_hasher(self.inflight.len(), super::FxBuildHasher);
            for Reverse(expiry) in self.timers.drain() {
                if self
                    .inflight
                    .get(&expiry.id)
                    .is_none_or(|inflight| inflight.inflight_epoch != expiry.inflight_epoch)
                {
                    continue;
                }
                match earliest.entry(expiry.id) {
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        entry.insert(expiry);
                    }
                    std::collections::hash_map::Entry::Occupied(mut entry)
                        if expiry.expires_at < entry.get().expires_at =>
                    {
                        entry.insert(expiry);
                    }
                    std::collections::hash_map::Entry::Occupied(_) => {}
                }
            }
            self.timers.extend(earliest.into_values().map(Reverse));
            self.next_expiration_deadline = self.timers.peek().map_or_else(
                || self.clock.now_instant() + QUEUE_IDLE_HORIZON,
                |expiry| expiry.0.expires_at,
            );
        }
    }

    pub(super) fn handle_inflight_expired(&mut self, id: MessageId) -> bool {
        if self.storage_outcome_is_unknown() {
            return false;
        }
        let Some(inflight) = self.load_expired_inflight(id) else {
            return false;
        };
        let now_epoch_ms = self.clock.now_epoch_ms();
        let Some(mut record) = self.load_redelivery_record(id, &inflight) else {
            return false;
        };
        if self.record_has_expired(&record) {
            return self.remove_unavailable_message(id).is_ok();
        }

        let outcome = decide_redelivery(self.max_attempts, &record, &inflight);
        let Some(txn) = self.begin_redelivery_transaction(id, &inflight) else {
            return false;
        };
        if outcome == RedeliveryOutcome::DeadLetter {
            let moved = self.persist_dlq_transition(
                id,
                &inflight,
                &mut record,
                txn,
                now_epoch_ms,
                DeadLetterCause::LeaseExpired,
            );
            if let Err(error) = &moved {
                tracing::warn!(
                    queue = ?self.queue_key,
                    route_family = self.queue_key.family.as_u64(),
                    message_id = id.as_u64(),
                    error = %error,
                    "Failed to move an expired queue message to the dead letters"
                );
                self.schedule_inflight_retry(id, &inflight);
            }
            return moved.is_ok();
        }

        if !self.persist_redelivery_attempt(id, &inflight, &record, txn) {
            return false;
        }

        Self::increment_counter(obs::METRIC_QUEUE_REDELIVERIES);
        self.inflight.remove(&id);
        self.finish_redelivery_retry(id, &inflight, &record);
        true
    }

    /// # Panics
    ///
    /// Panics only if the timer heap is internally inconsistent after a successful `peek`.
    pub fn process_expired_timers(&mut self) -> bool {
        if self.storage_outcome_is_unknown() {
            return false;
        }
        let now = self.clock.now_instant();
        let mut mutated = false;
        let mut processed = 0;

        // Storage that is stalled refuses every write of the family. One wait
        // is enough; the other leases stay in the timer list.
        while processed < super::MAX_DUE_ITEMS_PER_PASS
            && !self.persistence.store.due_work_is_paused()
            && !self.storage_outcome_is_unknown()
        {
            let Some(Reverse(expiry)) = self.timers.peek() else {
                break;
            };
            if expiry.expires_at > now {
                self.next_expiration_deadline = expiry.expires_at;
                break;
            }

            let expiry = self.timers.pop().unwrap().0;
            processed += 1;

            if let Some(inflight) = self.inflight.get(&expiry.id) {
                if inflight.inflight_epoch != expiry.inflight_epoch {
                    continue;
                }
            }

            mutated |= self.handle_inflight_expired(expiry.id);
        }

        if self.timers.is_empty() {
            self.next_expiration_deadline = now + QUEUE_IDLE_HORIZON;
        }
        mutated
    }

    pub(super) fn schedule_inflight_retry(&mut self, id: MessageId, inflight: &Inflight) {
        let retry_at = self.clock.now_instant() + QUEUE_STORAGE_RETRY_BACKOFF;
        self.timers.push(Reverse(InflightExpiry {
            id,
            inflight_epoch: inflight.inflight_epoch,
            expires_at: retry_at,
            expires_at_ms: inflight.expires_at_epoch_ms,
        }));
        if retry_at < self.next_expiration_deadline {
            self.next_expiration_deadline = retry_at;
        }
    }

    fn load_expired_inflight(&self, id: MessageId) -> Option<Inflight> {
        let inflight = self.inflight.get(&id)?.clone();
        if inflight.expires_at > self.clock.now_instant() {
            return None;
        }

        Some(inflight)
    }

    fn load_redelivery_record(
        &mut self,
        id: MessageId,
        inflight: &Inflight,
    ) -> Option<QueueRecord> {
        if let Some(cached) = self.records.get(&id) {
            return Some(cached.clone());
        }

        match self.load_record_metadata_from_store(id) {
            Ok(record) => Some(record),
            Err(error) if error == format!("Message {id} disappeared from storage") => {
                if self.remove_unavailable_message(id).is_err() {
                    self.schedule_inflight_retry(id, inflight);
                }
                None
            }
            Err(error) => {
                self.warn_redelivery_load_error(id, error.as_str());
                // The expiry timer was already popped; re-arm it like every other
                // redelivery failure path so the message is not stranded in flight.
                self.schedule_inflight_retry(id, inflight);
                None
            }
        }
    }

    fn warn_redelivery_load_error(&self, id: MessageId, error: &str) {
        tracing::warn!(
            queue = ?self.queue_key,
            route_family = self.queue_key.family.as_u64(),
            message_id = id.as_u64(),
            error_reason = %error,
            "Failed to load queue message during redelivery"
        );
    }

    fn begin_redelivery_transaction(
        &mut self,
        id: MessageId,
        inflight: &Inflight,
    ) -> Option<super::recovery_store::QueueTransaction> {
        match self.persistence.store.begin(
            self.queue_key.family.id(),
            super::recovery_store::QueueTransactionMode::ReadWrite,
        ) {
            Ok(txn) => Some(txn),
            Err(error) => {
                tracing::warn!(
                    queue = ?self.queue_key,
                    route_family = self.queue_key.family.as_u64(),
                    message_id = id.as_u64(),
                    error = ?error,
                    "Failed to begin queue redelivery transaction"
                );
                self.schedule_inflight_retry(id, inflight);
                None
            }
        }
    }

    fn persist_redelivery_attempt(
        &mut self,
        id: MessageId,
        inflight: &Inflight,
        record: &QueueRecord,
        mut txn: super::recovery_store::QueueTransaction,
    ) -> bool {
        let write_result = self.persist_split_redelivery_attempt(id, record, &mut txn);

        if let Err(error) = write_result {
            tracing::warn!(
                queue = ?self.queue_key,
                route_family = self.queue_key.family.as_u64(),
                message_id = id.as_u64(),
                error = ?error,
                "Failed to persist queue redelivery attempt update"
            );
            self.schedule_inflight_retry(id, inflight);
            return false;
        }

        let update_start = Instant::now();
        if let Err(error) = Self::commit_transaction(txn, QueueCommit::Redelivery) {
            tracing::warn!(
                queue = ?self.queue_key,
                route_family = self.queue_key.family.as_u64(),
                message_id = id.as_u64(),
                error = ?error,
                "Failed to commit queue redelivery retry transaction"
            );
            self.schedule_inflight_retry(id, inflight);
            return false;
        }

        Self::observe_elapsed_us(obs::METRIC_QUEUE_REDELIVERY_UPDATE_LATENCY, update_start);
        true
    }

    fn persist_split_redelivery_attempt(
        &self,
        id: MessageId,
        record: &QueueRecord,
        txn: &mut super::recovery_store::QueueTransaction,
    ) -> Result<(), String> {
        let header_key = self.cached_header_key(id);
        match txn.get(&header_key) {
            Ok(Some(_)) => txn
                .put(
                    header_key,
                    Self::encode_record_header(record),
                    self.record_ttl_seconds(record),
                )
                .map_err(|error| format!("persist split redelivery failed: {error:?}")),
            Ok(None) => Err("Queue message disappeared during redelivery".to_string()),
            Err(error) => Err(format!(
                "Failed to read queue message during redelivery: {error:?}"
            )),
        }
    }

    fn finish_redelivery_retry(
        &mut self,
        id: MessageId,
        inflight: &Inflight,
        record: &QueueRecord,
    ) {
        self.cache_record(id, record.metadata_only_from());
        self.update_cached_inflight_metadata(
            id,
            inflight.inflight_epoch,
            None,
            None,
            record.last_inflight_at_ms,
        );
        self.push_ready(id);
    }
}
