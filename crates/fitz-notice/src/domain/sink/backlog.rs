//! The room for publishes that wait for delivery, counted in bytes.
//!
//! All families take it from one count without a lock. It is given back when the
//! waiting publish is dropped, so nothing that ends a publish can forget it.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// Memory that the waiting publishes of all families may hold together. A single
/// busy family gets half of it. The family threads are much faster than delivery,
/// so a low bound would lose bursts to healthy subscribers.
const NOTICE_BACKLOG_BYTES: usize = 128 * 1024 * 1024;
/// A family that holds less than this always gets room, so a burst of small
/// publishes gets through even when the other families hold everything.
const NOTICE_FAMILY_FLOOR_BYTES: usize = 64 * 1024;

/// What the waiting publishes of one family hold. Only that family's thread
/// takes room here.
pub(super) struct NoticeBacklog {
    family_bytes: AtomicUsize,
    /// What the waiting publishes of all families hold together.
    broker_bytes: Arc<AtomicUsize>,
}

impl NoticeBacklog {
    /// The backlog of one family. All of them count in `broker_bytes`.
    pub(super) fn new(broker_bytes: Arc<AtomicUsize>) -> Arc<Self> {
        Arc::new(Self {
            family_bytes: AtomicUsize::new(0),
            broker_bytes,
        })
    }

    /// Takes room for one publish while the family holds less than the broker
    /// has left. A busy family thus leaves room for a burst of a quiet one, and
    /// busy families end up with equal parts.
    ///
    /// The size of the publish does not matter, and a family below its floor
    /// always gets room, so any audience is served. Each family can therefore
    /// exceed the limit by its floor and one publish.
    pub(super) fn reserve(self: &Arc<Self>, bytes: usize) -> Option<NoticeBacklogRoom> {
        let held = self.family_bytes.load(Ordering::Relaxed);
        // One step, so two families cannot both take the last room.
        self.broker_bytes
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                (held < NOTICE_FAMILY_FLOOR_BYTES || held + used < NOTICE_BACKLOG_BYTES)
                    .then_some(used + bytes)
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
