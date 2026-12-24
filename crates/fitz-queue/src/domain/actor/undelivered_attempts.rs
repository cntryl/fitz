//! Attempts that storage may count although no worker got the message.
//!
//! RESERVE raises the attempts of its messages before it answers. If storage
//! does not confirm that write, the client gets an error and no message, but
//! the write can still land. The queue is read again before it goes on, and
//! then these attempts are taken back, in memory only: the next RESERVE writes
//! the count anyway. They still count if the queue leaves memory before that.

use super::reservation_batch::PreparedReservation;
use super::{QueueActor, QueueState};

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
        for (&id, &undelivered) in &previous.undelivered_attempts {
            let Ok(Some(mut record)) = self.current_record(id) else {
                continue;
            };
            // A lower count shows that the write never landed.
            if record.state == QueueState::Ready && record.attempts == undelivered {
                record.attempts -= 1;
                self.cache_record(id, record);
                self.undelivered_attempts.insert(id, undelivered);
            }
        }
    }
}
