//! What the admin view shows about each dead letter, kept in memory.
//!
//! Recovery knows only the IDs. The rest is read from storage once, in bounded
//! steps, so a refresh does not read the stored dead letters again.

use super::{DlqReason, FastMap, MessageId, QueueActor, QueueDeadLetterSnapshot, QueueState};

#[derive(Debug, Clone, Copy)]
struct DeadLetterDetail {
    dead_lettered_at_epoch_ms: u64,
    attempts: u32,
    reason: &'static str,
    expires_at_ms: Option<u64>,
}

#[derive(Default)]
pub(super) struct DeadLetterDetails {
    known: FastMap<MessageId, DeadLetterDetail>,
    unread: Vec<MessageId>,
    changed: bool,
}

impl DeadLetterDetails {
    pub(super) fn add(&mut self, id: MessageId) {
        self.known.remove(&id);
        self.unread.push(id);
        self.changed = true;
    }

    pub(super) fn remove(&mut self, id: MessageId) {
        self.known.remove(&id);
        self.changed = true;
    }

    pub(super) fn clear(&mut self) {
        *self = Self {
            changed: true,
            ..Self::default()
        };
    }
}

impl QueueActor {
    /// Whether dead letters were added or removed since the last call.
    pub(crate) fn take_dead_letters_changed(&mut self) -> bool {
        std::mem::take(&mut self.dead_letter_details.changed)
    }

    /// Read up to `budget` dead letters that were not read yet. Returns whether
    /// some are left. One that cannot be read stays out of the admin view.
    pub(crate) fn read_dead_letter_details(&mut self, budget: &mut usize) -> bool {
        while *budget > 0 {
            let Some(id) = self.dead_letter_details.unread.pop() else {
                return false;
            };
            if !self.persisted_dlq.contains_key(&id) {
                continue;
            }
            *budget -= 1;
            match self.dead_letter_detail(id) {
                Ok(Some(detail)) => {
                    self.dead_letter_details.known.insert(id, detail);
                }
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(
                        queue = ?self.queue_key,
                        message_id = id.as_u64(),
                        error_reason = %error,
                        "Failed to read a dead letter for the admin view"
                    );
                }
            }
        }
        !self.dead_letter_details.unread.is_empty()
    }

    /// The dead letters read so far, oldest first.
    pub(crate) fn known_dead_letters(&self) -> Vec<QueueDeadLetterSnapshot> {
        let now_ms = self.clock.now_epoch_ms();
        let mut dead_letters: Vec<_> = self
            .dead_letter_details
            .known
            .iter()
            .filter(|(_, detail)| {
                detail
                    .expires_at_ms
                    .is_none_or(|deadline| deadline > now_ms)
            })
            .map(|(id, detail)| QueueDeadLetterSnapshot {
                message_id: id.as_u64(),
                dead_lettered_at_epoch_ms: detail.dead_lettered_at_epoch_ms,
                attempts: usize::try_from(detail.attempts).unwrap_or(usize::MAX),
                reason: detail.reason,
            })
            .collect();
        dead_letters.sort_by_key(|entry| (entry.dead_lettered_at_epoch_ms, entry.message_id));
        dead_letters
    }

    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    pub fn admin_dead_letters(&mut self) -> Vec<QueueDeadLetterSnapshot> {
        let mut unlimited = usize::MAX;
        self.read_dead_letter_details(&mut unlimited);
        self.known_dead_letters()
    }

    fn dead_letter_detail(&self, id: MessageId) -> Result<Option<DeadLetterDetail>, String> {
        Ok(self
            .current_record(id)?
            .filter(|record| matches!(record.state, QueueState::Dlq))
            .map(|record| DeadLetterDetail {
                dead_lettered_at_epoch_ms: record
                    .dead_lettered_at_ms
                    .or_else(|| self.persisted_dlq.get(&id).copied())
                    .unwrap_or(record.first_enqueued_at_ms),
                attempts: record.attempts,
                reason: record.dlq_reason.map_or("unknown", DlqReason::as_str),
                expires_at_ms: record.retention_expires_at_ms,
            }))
    }

    /// One dead letter as it is stored now.
    ///
    /// # Errors
    /// Returns an error if the persisted message cannot be read.
    pub fn admin_dead_letter(
        &self,
        id: MessageId,
    ) -> Result<Option<QueueDeadLetterSnapshot>, String> {
        let now_ms = self.clock.now_epoch_ms();
        Ok(self
            .dead_letter_detail(id)?
            .filter(|detail| {
                detail
                    .expires_at_ms
                    .is_none_or(|deadline| deadline > now_ms)
            })
            .map(|detail| QueueDeadLetterSnapshot {
                message_id: id.as_u64(),
                dead_lettered_at_epoch_ms: detail.dead_lettered_at_epoch_ms,
                attempts: usize::try_from(detail.attempts).unwrap_or(usize::MAX),
                reason: detail.reason,
            }))
    }
}
