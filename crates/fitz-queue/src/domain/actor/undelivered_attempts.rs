//! Attempts that storage may count although no worker got the message.
//!
//! RESERVE raises the attempts of its messages before it answers. If storage
//! does not confirm that write, the client gets an error and no message, but
//! the write can still land. The queue is read again before it goes on, and
//! then these attempts are taken back whenever a message is read, in memory
//! only: the next RESERVE writes the count anyway. They still count if the queue
//! leaves memory before that.

use super::reservation_batch::PreparedReservation;
use super::{MessageId, QueueActor, QueueRecord, QueueState};

impl QueueActor {
    /// The write of these reservations was not confirmed.
    pub(super) fn remember_undelivered_attempts(&mut self, prepared: &[PreparedReservation]) {
        self.undelivered_attempts.extend(
            prepared
                .iter()
                .map(|item| (item.message.id, item.record.attempts)),
        );
    }

    /// Storage has settled all writes of `previous`, and `self` was just read
    /// from it.
    pub(super) fn take_back_undelivered_attempts(&mut self, previous: &QueueActor) {
        self.undelivered_attempts
            .clone_from(&previous.undelivered_attempts);
        for id in previous.undelivered_attempts.keys() {
            if let Some(record) = self.records.get(id).cloned() {
                self.cache_record(*id, self.without_undelivered_attempt(*id, record));
            }
        }
    }

    /// Correct a message that was just read from storage.
    pub(super) fn without_undelivered_attempt(
        &self,
        id: MessageId,
        mut record: QueueRecord,
    ) -> QueueRecord {
        // A lower count shows that the write never landed.
        let undelivered = self.undelivered_attempts.get(&id);
        if record.state == QueueState::Ready && undelivered == Some(&record.attempts) {
            record.attempts -= 1;
        }
        record
    }
}
