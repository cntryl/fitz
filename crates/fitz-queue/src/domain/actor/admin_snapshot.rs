#[cfg(any(test, feature = "test-support", feature = "benchkit"))]
use super::MessageId;
use super::{
    QueueActor, QueueActorLiveCounts, QueueAdminSnapshot, QueueInflightSnapshot, QueueState,
};
use crate::control::admin::QueueAgeBuckets;

#[derive(Default)]
pub(super) struct WaitingAges {
    pub(super) oldest_ready_at_ms: Option<u64>,
    /// Oldest message that is ready or delayed.
    pub(super) oldest_waiting_at_ms: Option<u64>,
    backlog_buckets: QueueAgeBuckets,
    delay_buckets: QueueAgeBuckets,
}

impl WaitingAges {
    fn see_ready(&mut self, enqueued_at_ms: u64) {
        super::stored_summary::earliest(&mut self.oldest_ready_at_ms, enqueued_at_ms);
        self.see_waiting(enqueued_at_ms);
    }

    fn see_waiting(&mut self, enqueued_at_ms: u64) {
        super::stored_summary::earliest(&mut self.oldest_waiting_at_ms, enqueued_at_ms);
    }
}

impl QueueActor {
    #[must_use]
    pub fn ready_len(&self) -> usize {
        self.ready_count
    }

    #[must_use]
    pub(crate) fn live_counts(&self) -> QueueActorLiveCounts {
        QueueActorLiveCounts {
            ready: self.ready_count,
            delayed: self.delayed_count(),
            inflight: self.inflight.len(),
            dead_letters: self.persisted_dlq.len(),
        }
    }

    /// Messages that came due before recovery are ready, not delayed.
    pub(super) fn delayed_count(&self) -> usize {
        self.persisted_delayed
            .len()
            .saturating_sub(self.matured_delayed.len())
    }

    /// Ages of the messages that no worker holds, as far as they are known
    /// without reading storage.
    pub(super) fn waiting_ages(&self) -> WaitingAges {
        let now_ms = self.clock.now_epoch_ms();
        let mut ages = WaitingAges::default();
        for (id, record) in &self.records {
            if self.inflight.contains_key(id) {
                continue;
            }
            let enqueued_at_ms = record.first_enqueued_at_ms;
            let age_seconds = now_ms.saturating_sub(enqueued_at_ms) / 1_000;
            match record.state {
                QueueState::Ready => ages.see_ready(enqueued_at_ms),
                QueueState::Delayed => {
                    ages.see_waiting(enqueued_at_ms);
                    ages.delay_buckets.record_age_seconds(age_seconds);
                }
                QueueState::Inflight | QueueState::Dlq => continue,
            }
            ages.backlog_buckets.record_age_seconds(age_seconds);
        }
        if let Some(head_enqueued_at_ms) = self.oldest_ready_enqueued_at_ms {
            ages.see_ready(head_enqueued_at_ms);
        }
        ages
    }

    #[must_use]
    pub fn admin_snapshot(&self) -> QueueAdminSnapshot {
        let now_epoch_ms = self.clock.now_epoch_ms();
        let age_seconds = |enqueued_at_ms: Option<u64>| {
            enqueued_at_ms.map_or(0, |at| now_epoch_ms.saturating_sub(at) / 1_000)
        };
        let ages = self.waiting_ages();
        QueueAdminSnapshot {
            messages_ready: self.ready_count,
            messages_delayed: self.delayed_count(),
            messages_inflight: self.inflight.len(),
            messages_dead_lettered: self.persisted_dlq.len(),
            messages_total: self.ready_count
                + self.inflight.len()
                + self.delayed_count()
                + self.persisted_dlq.len(),
            oldest_message_age_seconds: age_seconds(ages.oldest_ready_at_ms),
            oldest_backlog_age_seconds: age_seconds(ages.oldest_waiting_at_ms),
            backlog_age_buckets: ages.backlog_buckets,
            delay_age_buckets: ages.delay_buckets,
            enqueue_success_total: self.enqueue_success_window.total(),
            complete_success_total: self.complete_success_window.total(),
            in_rate_per_second: self.enqueue_success_window.rate_per_second(now_epoch_ms),
            out_rate_per_second: self.complete_success_window.rate_per_second(now_epoch_ms),
        }
    }

    #[must_use]
    pub fn admin_inflight(&self) -> Vec<QueueInflightSnapshot> {
        let now_instant = self.clock.now_instant();
        let now_epoch_ms = self.clock.now_epoch_ms();

        self.inflight
            .iter()
            .map(|(id, inflight)| QueueInflightSnapshot {
                message_id: id.as_u64(),
                inflight_token: inflight.token,
                session_id: inflight.owner_session_id,
                expires_at_epoch_ms: now_epoch_ms.saturating_add(
                    u64::try_from(
                        inflight
                            .expires_at
                            .saturating_duration_since(now_instant)
                            .as_millis(),
                    )
                    .unwrap_or(u64::MAX),
                ),
                attempts: usize::try_from(inflight.attempts).unwrap_or(usize::MAX),
            })
            .collect()
    }

    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    #[must_use]
    pub fn ready_contains(&self, id: MessageId) -> bool {
        !self.expired_ready.contains(&id) && self.ready.iter().any(|entry| entry.id == id)
    }

    /// Whether a message became available since the last call.
    pub fn take_ready_arrival(&mut self) -> bool {
        if self.refused_head.is_some() && self.refused_head != self.first_ready() {
            self.refused_head = None;
            self.ready_arrived = true;
        }
        std::mem::take(&mut self.ready_arrived)
    }

    pub(super) fn first_ready(&self) -> Option<MessageId> {
        let mut ready = self.ready.iter().map(|entry| entry.id);
        ready.find(|id| !self.expired_ready.contains(id))
    }
}
