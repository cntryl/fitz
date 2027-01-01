//! What the family keeps about a queue whose messages are only in storage.

use super::{QueueActor, QueueActorLiveCounts, QueueState};

/// Enough to report the queue, to offer it to a wildcard RESERVE and to load
/// it when something in it comes due.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct StoredQueueSummary {
    pub(crate) counts: QueueActorLiveCounts,
    pub(crate) oldest_ready_at_ms: Option<u64>,
    /// Oldest message that is ready or delayed.
    pub(crate) oldest_waiting_at_ms: Option<u64>,
    /// When a delayed message becomes ready, a message expires, or the first
    /// ready message has to be read.
    pub(crate) due_at_ms: Option<u64>,
}

pub(super) fn earliest(current: &mut Option<u64>, candidate: u64) {
    *current = Some(current.map_or(candidate, |value| value.min(candidate)));
}

impl StoredQueueSummary {
    /// Count one stored message header.
    ///
    /// # Errors
    ///
    /// Returns an error when the header cannot be read. RESERVE could not get
    /// past that message, so the broker must not start with it.
    pub(crate) fn add_header(&mut self, header: &[u8], now_ms: u64) -> Result<(), String> {
        let record = QueueActor::decode_record_header(header)?;
        if let Some(deadline) = record.retention_expires_at_ms {
            if deadline <= now_ms {
                return Ok(());
            }
            earliest(&mut self.due_at_ms, deadline);
        }
        if matches!(record.state, QueueState::Dlq) {
            self.counts.dead_letters += 1;
            return Ok(());
        }
        earliest(&mut self.oldest_waiting_at_ms, record.first_enqueued_at_ms);
        if record.visible_at_ms <= now_ms {
            self.counts.ready += 1;
            earliest(&mut self.oldest_ready_at_ms, record.first_enqueued_at_ms);
        } else {
            self.counts.delayed += 1;
            earliest(&mut self.due_at_ms, record.visible_at_ms);
        }
        Ok(())
    }
}

impl QueueActor {
    /// Summary of this queue without its leases, which end when it is unloaded.
    pub(crate) fn stored_summary(&self) -> StoredQueueSummary {
        let mut counts = self.live_counts();
        counts.ready += std::mem::take(&mut counts.inflight);
        let ages = self.waiting_ages();
        let next_delayed_at_ms = self
            .persisted_delayed
            .iter()
            .filter(|(id, _)| !self.matured_delayed.contains(id))
            .map(|(_, visible_at_ms)| *visible_at_ms)
            .min();
        let head_check_at_ms = self.ready_head_due_at().map(|at| {
            let wait = at.saturating_duration_since(self.clock.now_instant());
            let wait_ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX);
            self.clock.now_epoch_ms().saturating_add(wait_ms)
        });
        StoredQueueSummary {
            counts,
            oldest_ready_at_ms: ages.oldest_ready_at_ms,
            oldest_waiting_at_ms: ages.oldest_waiting_at_ms,
            due_at_ms: self
                .retention_schedule
                .deadlines
                .values()
                .copied()
                .chain(next_delayed_at_ms)
                .chain(head_check_at_ms)
                .min(),
        }
    }
}
