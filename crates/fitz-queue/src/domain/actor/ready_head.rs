//! The first ready message, which decides what RESERVE returns next.
//!
//! Recovery restores the IDs of ready messages without reading them, so the
//! head can turn out to be expired. Reading it ahead of a worker keeps the age
//! of the oldest message, and finds a live message behind expired ones.

use super::{
    Duration, Instant, MessageId, QueueActor, QueueRecord, MAX_DUE_ITEMS_PER_PASS,
    QUEUE_STORAGE_RETRY_BACKOFF,
};

impl QueueActor {
    pub(super) fn enqueued_at_or_now(&self, record: &QueueRecord) -> u64 {
        match record.first_enqueued_at_ms {
            0 => self.clock.now_epoch_ms(),
            enqueued_at_ms => enqueued_at_ms,
        }
    }

    /// Read the oldest ready and the oldest delayed message once after
    /// recovery. IDs grow with every ENQUEUE, so the lowest one is the oldest.
    pub(super) fn learn_oldest_times(&mut self) {
        if let Some(id) = self.ready.front().map(|entry| entry.id) {
            if let Some(record) = self.live_record(id) {
                self.learn_ready_head(&record);
                self.retention_schedule
                    .schedule(id, record.retention_expires_at_ms);
            }
        }
        let oldest_delayed = self
            .persisted_delayed
            .keys()
            .filter(|id| !self.matured_delayed.contains(id))
            .min_by_key(|id| id.as_u64())
            .copied();
        if let Some(id) = oldest_delayed {
            if let Some(record) = self.live_record(id) {
                self.cache_record(id, record);
            }
        }
    }

    fn live_record(&self, id: MessageId) -> Option<QueueRecord> {
        self.current_record(id)
            .ok()
            .flatten()
            .filter(|record| !self.record_has_expired(record))
    }

    /// A worker found nothing although messages are ready. Look for a live one
    /// after `delay` and report it like a new message.
    pub(super) fn recheck_ready_head_after(&mut self, delay: Duration) {
        self.ready_check_at = Some(self.clock.now_instant() + delay);
    }

    /// A RESERVE that finds nothing while messages are ready met too many
    /// expired messages, or storage failed.
    pub(super) fn recheck_after_empty_reserve(&mut self, limit_reached: bool) {
        if self.ready_count > 0 {
            self.recheck_ready_head_after(if limit_reached {
                Duration::ZERO
            } else {
                QUEUE_STORAGE_RETRY_BACKOFF
            });
        }
    }

    pub(crate) fn is_rechecking_ready_head(&self) -> bool {
        self.ready_check_at.is_some()
    }

    fn ready_head_is_unknown(&self) -> bool {
        self.ready
            .front()
            .is_some_and(|entry| entry.enqueued_at_ms.is_none())
    }

    /// When the head has to be read. It stays due while it is unknown, also
    /// after the queue has left memory.
    pub(super) fn ready_head_due_at(&self) -> Option<Instant> {
        self.ready_check_at.or_else(|| {
            self.ready_head_is_unknown()
                .then(|| self.clock.now_instant())
        })
    }

    /// Remove messages from the head that expired or are gone, up to a limit.
    /// Returns whether any was removed.
    pub(super) fn check_ready_head(&mut self) -> bool {
        let due = self
            .ready_head_due_at()
            .is_some_and(|due_at| due_at <= self.clock.now_instant());
        let mut removed = false;
        if !due || self.storage_outcome_is_unknown() || self.persistence.store.due_work_is_paused()
        {
            return removed;
        }
        for _ in 0..MAX_DUE_ITEMS_PER_PASS {
            let Some(id) = self.ready.front().map(|entry| entry.id) else {
                self.ready_check_at = None;
                return removed;
            };
            if self.expired_ready.contains(&id) {
                self.pop_ready_entry();
                continue;
            }
            match self.current_record(id) {
                Ok(Some(record)) if !self.record_has_expired(&record) => {
                    self.learn_ready_head(&record);
                    self.cache_record(id, record);
                    if self.ready_check_at.take().is_some() {
                        self.ready_arrived = true;
                    }
                    return removed;
                }
                Ok(_) if self.remove_unavailable_message(id).is_ok() => removed = true,
                Ok(_) | Err(_) => {
                    self.recheck_ready_head_after(QUEUE_STORAGE_RETRY_BACKOFF);
                    return removed;
                }
            }
        }
        removed
    }

    fn learn_ready_head(&mut self, record: &QueueRecord) {
        let enqueued_at_ms = Some(self.enqueued_at_or_now(record));
        if let Some(head) = self.ready.front_mut() {
            head.enqueued_at_ms = enqueued_at_ms;
        }
        self.oldest_ready_enqueued_at_ms = [self.oldest_ready_enqueued_at_ms, enqueued_at_ms]
            .into_iter()
            .flatten()
            .min();
    }

    /// Time until `process_due_work` has something to do if nobody uses this
    /// queue before. `None` when only a request can change it.
    pub(crate) fn next_due_in(&self) -> Option<Duration> {
        let now = self.clock.now_instant();
        let lease = (!self.timers.is_empty()).then_some(self.next_expiration_deadline);
        let delayed = (!self.delayed.is_empty()).then_some(self.next_delayed_deadline);
        let head = self.ready_head_due_at();
        let retention = self
            .retention_schedule
            .next_check_at_ms()
            .map(|at_ms| Duration::from_millis(at_ms.saturating_sub(self.clock.now_epoch_ms())));
        [lease, delayed, head]
            .into_iter()
            .flatten()
            .map(|at| at.saturating_duration_since(now))
            .chain(retention)
            .min()
            .map(|due_in| due_in.max(self.persistence.store.due_work_pause()))
    }
}
