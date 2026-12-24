//! Leases of a queue that is read from storage again. Storage knows nothing
//! about leases.

use super::QueueActor;

impl QueueActor {
    /// Take over the leases of `previous`, whose state in memory may differ
    /// from storage after an unconfirmed write.
    ///
    /// A lease on a message that is not ready in storage has ended: the
    /// unconfirmed write completed, delayed or dead-lettered the message.
    pub(crate) fn adopt_leases(&mut self, previous: &QueueActor) {
        self.take_back_undelivered_attempts(previous);
        if previous.inflight.is_empty() {
            return;
        }
        let mut leased = Vec::new();
        self.ready.retain(|entry| {
            let lease = previous.inflight.get(&entry.id);
            leased.extend(lease.map(|lease| (entry.id, lease.clone())));
            lease.is_none()
        });
        for (id, lease) in leased {
            self.schedule_inflight_expiration(
                id,
                lease.inflight_epoch,
                lease.expires_at,
                lease.expires_at_epoch_ms,
            );
            self.inflight.insert(id, lease);
        }
        self.refresh_ready_count();
        self.recompute_oldest_ready_enqueued_at_ms();
        self.learn_oldest_times();
    }
}
