//! Dead-letter administration and delayed-message promotion.

use super::{
    DelayedMessage, MessageId, QueueActor, QueueCommit, QueueState, Reverse, QUEUE_IDLE_HORIZON,
    QUEUE_STORAGE_RETRY_BACKOFF,
};

impl QueueActor {
    /// # Errors
    ///
    /// Returns an error when the dead-letter replay transaction cannot be persisted.
    pub fn replay_dead_letter(&mut self, id: MessageId) -> Result<bool, String> {
        let Some(record) = self.current_record(id)? else {
            return Ok(false);
        };
        if !matches!(record.state, QueueState::Dlq) {
            return Ok(false);
        }
        if self.record_has_expired(&record) {
            self.remove_unavailable_message(id)
                .map_err(|error| error.to_string())?;
            return Ok(false);
        }
        self.cache_record(id, record);
        let mut record = self.load_full_record_for_admin_mutation(id)?;

        let dead_lettered_at_ms = record
            .dead_lettered_at_ms
            .or_else(|| self.persisted_dlq.get(&id).copied())
            .unwrap_or(record.first_enqueued_at_ms);
        let ready_seq = self.next_ready_seq;
        let (ready_shard, ready_range) = Self::prepare_persisted_ready_append(
            self.persisted_ready_shards[Self::shard_for_id(id)]
                .back()
                .copied(),
            id,
        );

        record.state = QueueState::Ready;
        record.ready_seq = Some(ready_seq);
        record.attempts = 0;
        record.visible_at_ms = 0;
        record.inflight_token = None;
        record.inflight_expires_at_ms = None;
        record.dead_lettered_at_ms = None;
        record.dlq_reason = None;
        record.retention_expires_at_ms = record.expires_at_ms;

        let cf_id = self.queue_key.family.id();
        let mut txn = self
            .persistence
            .store
            .begin(
                cf_id,
                super::recovery_store::QueueTransactionMode::ReadWrite,
            )
            .map_err(|e| format!("Failed to begin replay tx for message {id}: {e:?}"))?;

        let prepare = |txn: &mut super::recovery_store::QueueTransaction| {
            self.write_record_as_split(txn, id, &record)?;
            txn.delete(self.dlq_index_key(dead_lettered_at_ms, id))
                .map_err(|e| format!("Failed to delete queue DLQ index for message {id}: {e:?}"))?;
            txn.put(
                self.ready_range_key(ready_shard, ready_range.next),
                Self::encode_ready_range_value(ready_range),
                None,
            )
            .map_err(|e| format!("Failed to write queue ready index for message {id}: {e:?}"))?;
            txn.put(
                self.persistence.recovery.index_meta_key.clone(),
                Self::encode_index_meta(
                    self.next_id_limit,
                    Self::usize_to_u64(self.persisted_ready_count.saturating_add(1)),
                    Self::usize_to_u64(self.persisted_delayed.len()),
                    self.min_persisted_delayed_visibility_ms(),
                ),
                None,
            )
            .map_err(|e| format!("Failed to update queue index meta for message {id}: {e:?}"))
        };
        prepare(&mut txn)?;
        txn.commit()
            .or_else(|error| {
                self.retry_without_trace_contexts(&error, QueueCommit::Reserve, prepare)
            })
            .map_err(|e| format!("Failed to commit replay tx for message {id}: {e}"))?;

        self.remove_persisted_dlq(id);
        self.cache_record_state(id, &record);
        self.push_ready_entry(ready_seq, id);
        self.next_ready_seq = self.next_ready_seq.saturating_add(1);
        self.push_persisted_ready(id);

        Ok(true)
    }

    /// # Errors
    ///
    /// Returns an error when the dead-letter purge transaction cannot be persisted.
    pub fn purge_dead_letter(&mut self, id: MessageId) -> Result<bool, String> {
        let record = if let Some(record) = self.records.get(&id).cloned() {
            record
        } else {
            match self.load_record_metadata_from_store(id) {
                Ok(record) => record,
                Err(error) if error == format!("Message {id} disappeared from storage") => {
                    return Ok(false);
                }
                Err(error) => return Err(error),
            }
        };

        if !matches!(record.state, QueueState::Dlq) {
            return Ok(false);
        }

        let dead_lettered_at_ms = record
            .dead_lettered_at_ms
            .or_else(|| self.persisted_dlq.get(&id).copied())
            .unwrap_or(record.first_enqueued_at_ms);
        let cf_id = self.queue_key.family.id();
        let mut txn = self
            .persistence
            .store
            .begin(
                cf_id,
                super::recovery_store::QueueTransactionMode::ReadWrite,
            )
            .map_err(|e| format!("Failed to begin purge tx for message {id}: {e:?}"))?;

        self.delete_record(&mut txn, id)
            .map_err(|e| format!("Failed to delete message {id} in purge tx: {e:?}"))?;
        txn.delete(self.dlq_index_key(dead_lettered_at_ms, id))
            .map_err(|e| format!("Failed to delete queue DLQ index for message {id}: {e:?}"))?;
        txn.put(
            self.persistence.recovery.index_meta_key.clone(),
            Self::encode_index_meta(
                self.next_id_limit,
                Self::usize_to_u64(self.persisted_ready_count),
                Self::usize_to_u64(self.persisted_delayed.len()),
                self.min_persisted_delayed_visibility_ms(),
            ),
            None,
        )
        .map_err(|e| format!("Failed to update queue index meta for message {id}: {e:?}"))?;
        txn.commit()
            .map_err(|e| format!("Failed to commit purge tx for message {id}: {e:?}"))?;

        self.remove_persisted_dlq(id);
        self.evict_cached_record(id);
        self.evict_cached_body(id);
        self.retention_schedule.schedule(id, None);

        Ok(true)
    }

    fn promote_delayed_message(&mut self, delayed: DelayedMessage) -> bool {
        let id = delayed.id;
        if self.persisted_delayed.get(&id) != Some(&delayed.visible_at_ms) {
            return true;
        }
        match self.message_is_live(id) {
            Ok(true) => self.persist_delayed_promotion(delayed),
            Ok(false) => true,
            Err(_) => false,
        }
    }

    fn persist_delayed_promotion(&mut self, delayed: DelayedMessage) -> bool {
        let id = delayed.id;
        let visible_at_ms = delayed.visible_at_ms;
        let ready_seq = self.next_ready_seq;
        let (ready_shard, ready_range) = Self::prepare_persisted_ready_append(
            self.persisted_ready_shards[Self::shard_for_id(id)]
                .back()
                .copied(),
            id,
        );
        let staged_delayed_count = self
            .persisted_delayed
            .len()
            .saturating_sub(usize::from(self.persisted_delayed.contains_key(&id)));
        let staged_next_delayed_visibility = if self.persisted_delayed.contains_key(&id) {
            self.min_persisted_delayed_visibility_ms_excluding(id)
        } else {
            self.min_persisted_delayed_visibility_ms()
        };
        let cf_id = self.queue_key.family.id();
        let mut txn = match self.persistence.store.begin(
            cf_id,
            super::recovery_store::QueueTransactionMode::ReadWrite,
        ) {
            Ok(txn) => txn,
            Err(error) => {
                tracing::warn!(
                    queue = ?self.queue_key,
                    route_family = self.queue_key.family.as_u64(),
                    message_id = id.as_u64(),
                    error = ?error,
                    "Failed to begin queue delayed promotion transaction"
                );
                return false;
            }
        };

        if let Err(error) = txn.delete(self.delayed_index_key(visible_at_ms, id)) {
            tracing::warn!(
                queue = ?self.queue_key,
                route_family = self.queue_key.family.as_u64(),
                message_id = id.as_u64(),
                error = ?error,
                "Failed to delete queue delayed index during promotion"
            );
            return false;
        }

        if let Err(error) = txn.put(
            self.ready_range_key(ready_shard, ready_range.next),
            Self::encode_ready_range_value(ready_range),
            None,
        ) {
            tracing::warn!(
                queue = ?self.queue_key,
                route_family = self.queue_key.family.as_u64(),
                message_id = id.as_u64(),
                error = ?error,
                "Failed to write queue ready index during delayed promotion"
            );
            return false;
        }

        if let Err(error) = txn.put(
            self.persistence.recovery.index_meta_key.clone(),
            Self::encode_index_meta(
                self.next_id_limit,
                Self::usize_to_u64(self.persisted_ready_count.saturating_add(1)),
                Self::usize_to_u64(staged_delayed_count),
                staged_next_delayed_visibility,
            ),
            None,
        ) {
            tracing::warn!(
                queue = ?self.queue_key,
                route_family = self.queue_key.family.as_u64(),
                message_id = id.as_u64(),
                error = ?error,
                "Failed to update queue index meta during delayed promotion"
            );
            return false;
        }

        if let Err(error) = txn.commit_due_work() {
            tracing::warn!(
                queue = ?self.queue_key,
                route_family = self.queue_key.family.as_u64(),
                message_id = id.as_u64(),
                error = ?error,
                "Failed to commit queue delayed promotion"
            );
            return false;
        }

        self.remove_persisted_delayed(id);
        self.push_persisted_ready(id);
        self.push_ready_entry(ready_seq, id);
        self.next_ready_seq = self.next_ready_seq.saturating_add(1);
        self.index_meta_written = true;
        true
    }

    /// Process delayed messages that are now visible and update the next delayed deadline.
    ///
    /// # Panics
    ///
    /// Panics only if the delayed heap is internally inconsistent after a successful `peek`.
    pub fn process_delayed_messages(&mut self) -> bool {
        if self.storage_outcome_is_unknown() {
            return false;
        }
        let now = self.clock.now_instant();
        let mut mutated = false;
        let mut processed = 0;

        while processed < super::MAX_DUE_ITEMS_PER_PASS
            && !self.persistence.store.due_work_is_paused()
        {
            let Some(Reverse(delayed)) = self.delayed.peek() else {
                break;
            };
            if delayed.visible_at > now {
                // Found next delayed message deadline, cache it
                self.next_delayed_deadline = delayed.visible_at;
                break;
            }

            // Pop now-visible message
            let delayed = self.delayed.pop().unwrap().0;
            processed += 1;

            if !self.promote_delayed_message(delayed) {
                self.delayed.push(Reverse(delayed));
                self.next_delayed_deadline = now + QUEUE_STORAGE_RETRY_BACKOFF;
                break;
            }
            mutated = true;
        }

        // If no more delayed messages, set deadline to far future
        if self.delayed.is_empty() {
            self.next_delayed_deadline = now + QUEUE_IDLE_HORIZON;
        }

        mutated
    }

    /// Process only the timer and delayed-message work that is actually due.
    pub fn process_due_work(&mut self) -> bool {
        if self.storage_outcome_is_unknown() {
            return false;
        }
        let now = self.clock.now_instant();
        let mut mutated = self.process_retention_expirations();
        self.compact_inflight_timers();

        if now >= self.next_expiration_deadline {
            mutated |= self.process_expired_timers();
        }

        if now >= self.next_delayed_deadline {
            mutated |= self.process_delayed_messages();
        }

        self.check_ready_head() || mutated
    }
}
