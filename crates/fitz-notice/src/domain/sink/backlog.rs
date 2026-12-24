//! The room for publishes that wait for delivery, counted in bytes.
//!
//! All families take it from one count without a lock. It is given back when the
//! waiting publish is dropped, so nothing that ends a publish can forget it.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// Memory that the waiting publishes of all families may hold together before
/// each family is limited to its share. The shares add up to the same amount, so
/// the broker never holds much more than twice of it. The family threads are much
/// faster than delivery, so a low bound would lose bursts to healthy subscribers.
const NOTICE_BACKLOG_BYTES: usize = 64 * 1024 * 1024;

/// What the waiting publishes of one family hold. Only that family's thread
/// takes room here.
pub(super) struct NoticeBacklog {
    family_bytes: AtomicUsize,
    /// What the waiting publishes of all families hold together.
    broker_bytes: Arc<AtomicUsize>,
    /// What this family may hold even when the broker is full.
    share: usize,
}

impl NoticeBacklog {
    /// The backlog of one out of `families`, which all count in `broker_bytes`.
    pub(super) fn new(broker_bytes: Arc<AtomicUsize>, families: usize) -> Arc<Self> {
        Arc::new(Self {
            family_bytes: AtomicUsize::new(0),
            broker_bytes,
            share: NOTICE_BACKLOG_BYTES / families.max(1),
        })
    }

    /// Takes room for one publish, unless the family has used its share and the
    /// broker is full as well.
    ///
    /// The size of the publish does not matter, so one with an audience larger
    /// than the whole backlog is still served when nothing of its family waits. A
    /// limit can therefore be exceeded by one publish.
    pub(super) fn reserve(self: &Arc<Self>, bytes: usize) -> Option<NoticeBacklogRoom> {
        let is_within_share = self.family_bytes.load(Ordering::Relaxed) < self.share;
        // One step, so two families cannot both take the last room.
        self.broker_bytes
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                (is_within_share || used < NOTICE_BACKLOG_BYTES).then_some(used + bytes)
            })
            .ok()?;
        self.family_bytes.fetch_add(bytes, Ordering::Relaxed);
        Some(NoticeBacklogRoom {
            backlog: self.clone(),
            bytes,
        })
    }
}

/// The room of one waiting publish. Dropping it gives the room back.
pub(super) struct NoticeBacklogRoom {
    backlog: Arc<NoticeBacklog>,
    bytes: usize,
}

impl Drop for NoticeBacklogRoom {
    fn drop(&mut self) {
        let NoticeBacklog {
            family_bytes,
            broker_bytes,
            ..
        } = &*self.backlog;
        family_bytes.fetch_sub(self.bytes, Ordering::Relaxed);
        broker_bytes.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}
