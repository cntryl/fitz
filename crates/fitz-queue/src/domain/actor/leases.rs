//! Leases of a queue that is read from storage again. Storage knows nothing
//! about leases.

use super::{MessageId, QueueActor};
use crate::domain::{QueueResponse, ReservedMessage};
use std::time::Duration;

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
    /// Let a lease of this queue end `inflight_seconds` from now.
    pub(super) fn restart_lease(&mut self, id: MessageId, inflight_seconds: u64) -> QueueResponse {
        let now_epoch_ms = self.clock.now_epoch_ms();
        let end =
            Self::inflight_expiration(self.clock.now_instant(), now_epoch_ms, inflight_seconds);
        let (expires_at, expires_at_epoch_ms) = match end {
            Ok(end) => end,
            Err(response) => return response,
        };
        let Some(inflight) = self.inflight.get_mut(&id) else {
            return self.response_without_lease(id);
        };
        let Some(inflight_epoch) = inflight.inflight_epoch.checked_add(1) else {
            return QueueResponse::Error {
                message: "queue inflight epoch exhausted".to_string(),
            };
        };
        inflight.inflight_epoch = inflight_epoch;
        inflight.expires_at = expires_at;
        inflight.expires_at_epoch_ms = expires_at_epoch_ms;
        let token = inflight.token;

        // The old timer is ignored when it fires, because its epoch differs.
        self.schedule_inflight_expiration(id, inflight_epoch, expires_at, expires_at_epoch_ms);
        self.update_cached_inflight_metadata(
            id,
            inflight_epoch,
            Some(token),
            Some(expires_at_epoch_ms),
            Some(now_epoch_ms),
        );
        QueueResponse::Extended
    }

    /// Give messages that a RESERVE just took their full time again if the rest
    /// of the request lasted longer than a tenth of it.
    pub(crate) fn restart_late_leases<'a>(
        &mut self,
        messages: impl Iterator<Item = &'a ReservedMessage>,
    ) {
        let now = self.clock.now_instant();
        for message in messages {
            let full = Duration::from_secs(message.inflight_seconds);
            let is_late = self.inflight.get(&message.id).is_some_and(|lease| {
                lease.token == message.token
                    && lease.expires_at.saturating_duration_since(now) < full / 10 * 9
            });
            if is_late {
                self.restart_lease(message.id, message.inflight_seconds);
            }
        }
    }
}
