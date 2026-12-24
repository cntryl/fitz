//! The two bounded lanes of one family, and how they end.
//!
//! Dropping the receivers of a bounded channel leaves its messages, and the
//! reply senders in them, where they are. Their callers would wait for the whole
//! reply timeout. So the lanes are closed when their worker ends, and no message
//! stays behind:
//!
//! - `close` sets the flag, and then empties the lanes.
//! - `push` adds its message, and then reads the flag.
//!
//! All of these are sequentially consistent, also what the channel does. So if
//! `push` does not see the flag, `close` finds its message when it empties the
//! lanes. If `push` sees the flag, it empties them itself.

use super::{
    FamilyActorEnqueueError, FamilyActorLane, FAMILY_ACTOR_CONTROL_LANE_CAPACITY,
    FAMILY_ACTOR_NORMAL_LANE_CAPACITY,
};
use crate::runtime::routing::RouteFamily;
use crossbeam_channel::{bounded, Receiver, Sender, TrySendError};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::thread::Thread;

pub(super) struct FamilyActorSender<M> {
    normal: Sender<M>,
    control: Sender<M>,
    worker: Arc<OnceLock<Thread>>,
    pub(super) receivers: Arc<FamilyActorReceivers<M>>,
}

/// The receiving end, which the worker shares with the senders so that they
/// can empty closed lanes.
pub(super) struct FamilyActorReceivers<M> {
    pub(super) family: RouteFamily,
    pub(super) normal: Receiver<M>,
    pub(super) control: Receiver<M>,
    closed: AtomicBool,
}

pub(super) fn open<M>(
    family: RouteFamily,
    worker: Arc<OnceLock<Thread>>,
) -> (FamilyActorSender<M>, Arc<FamilyActorReceivers<M>>) {
    let (normal, normal_receiver) = bounded(FAMILY_ACTOR_NORMAL_LANE_CAPACITY);
    let (control, control_receiver) = bounded(FAMILY_ACTOR_CONTROL_LANE_CAPACITY);
    let receivers = Arc::new(FamilyActorReceivers {
        family,
        normal: normal_receiver,
        control: control_receiver,
        closed: AtomicBool::new(false),
    });
    let sender = FamilyActorSender {
        normal,
        control,
        worker,
        receivers: receivers.clone(),
    };
    (sender, receivers)
}

impl<M> FamilyActorSender<M> {
    /// Add a message, or give it back with the reason.
    pub(super) fn push(
        &self,
        lane: FamilyActorLane,
        message: M,
    ) -> Result<(), (FamilyActorEnqueueError, M)> {
        let (result, full) = match lane {
            FamilyActorLane::Normal => (
                self.normal.try_send(message),
                FamilyActorEnqueueError::NormalLaneFull,
            ),
            FamilyActorLane::Control => (
                self.control.try_send(message),
                FamilyActorEnqueueError::ControlLaneFull,
            ),
        };
        result.map_err(|error| match error {
            TrySendError::Full(message) => (full, message),
            TrySendError::Disconnected(message) => (FamilyActorEnqueueError::ActorStopped, message),
        })?;
        if self.receivers.is_closed() {
            // Still accepted: the worker may have run the message before it
            // ended. If not, it is dropped, and its owner sees that.
            self.receivers.discard_waiting();
        } else if let Some(worker) = self.worker.get() {
            worker.unpark();
        }
        Ok(())
    }
}

impl<M> FamilyActorReceivers<M> {
    /// Messages in both lanes.
    pub(super) fn waiting(&self) -> usize {
        self.normal.len() + self.control.len()
    }

    /// Whether the family has ended. A worker asks again when it has taken a
    /// message, and then drops it: an earlier one of the lane may have been
    /// dropped, and what runs must have no gap. It cannot miss that, because
    /// `close` sets the flag before it drops anything.
    pub(super) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    /// Take no more messages, and drop those that wait.
    pub(super) fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.discard_waiting();
    }

    fn discard_waiting(&self) {
        while self.control.try_recv().is_ok() {}
        while self.normal.try_recv().is_ok() {}
    }
}
