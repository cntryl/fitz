//! Admin refreshes: at most one waits in each family's control lane.
//!
//! All requests that arrive while a refresh waits share it. The worker ends the
//! sharing before it reads any state, so everything that the family confirmed
//! before a request is in the rows which that request waits for. A request that
//! arrives later needs a refresh of its own.

use super::{FamilyActorEnqueueError, FamilyActorLane, FamilyActorPoolRuntime};
use crate::runtime::routing::RouteFamily;
use crossbeam_channel::{bounded, Receiver, Sender};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;

/// The refresh of one family that has not begun, if there is one.
#[derive(Default)]
pub(super) struct WaitingRefresh(Mutex<Option<RefreshReply>>);

pub(super) fn none_waiting(families: &[RouteFamily]) -> HashMap<u32, Arc<WaitingRefresh>> {
    families
        .iter()
        .map(|family| (family.id(), Arc::default()))
        .collect()
}

/// The answer to one refresh, for everybody who shares it.
#[derive(Clone)]
pub struct RefreshReply {
    done: Arc<AtomicBool>,
    /// Closes when the refresh is done or discarded.
    ended: Receiver<()>,
}

impl RefreshReply {
    /// Whether the family published its rows by `deadline`. Does not wait for
    /// a refresh that was discarded.
    #[must_use]
    pub fn wait_until(&self, deadline: Instant) -> bool {
        let _ = self.ended.recv_deadline(deadline);
        self.done.load(Ordering::Acquire)
    }
}

/// Travels in the refresh command. A command that is refused or discarded
/// drops it, which tells everybody who waits and lets the next request ask.
pub struct RefreshTicket {
    waiting: Arc<WaitingRefresh>,
    done: Arc<AtomicBool>,
    _ended: Sender<()>,
}

impl RefreshTicket {
    /// Publish the rows with `refresh`, and answer everybody who shares it.
    pub fn run(self, refresh: impl FnOnce()) {
        self.stop_sharing();
        refresh();
        self.done.store(true, Ordering::Release);
    }

    fn stop_sharing(&self) {
        let mut waiting = self.waiting.0.lock();
        // A later refresh may wait there by now.
        if waiting
            .as_ref()
            .is_some_and(|reply| Arc::ptr_eq(&reply.done, &self.done))
        {
            *waiting = None;
        }
    }
}

impl Drop for RefreshTicket {
    fn drop(&mut self) {
        self.stop_sharing();
    }
}

impl<M: Send + 'static> FamilyActorPoolRuntime<M> {
    /// Ask `family` to publish its admin rows with the `command` that gets the
    /// ticket, unless such a command waits already.
    ///
    /// # Errors
    ///
    /// Returns an error when the command cannot be added to the control lane.
    pub fn request_refresh(
        &self,
        family: RouteFamily,
        command: impl FnOnce(RefreshTicket) -> M,
    ) -> Result<RefreshReply, FamilyActorEnqueueError> {
        let waiting = self
            .refreshes
            .get(&family.id())
            .ok_or(FamilyActorEnqueueError::UnknownFamily)?;
        let (ended_tx, ended) = bounded(1);
        let reply = RefreshReply {
            done: Arc::default(),
            ended,
        };
        {
            let mut waiting = waiting.0.lock();
            if let Some(shared) = &*waiting {
                return Ok(shared.clone());
            }
            *waiting = Some(reply.clone());
        }
        let ticket = RefreshTicket {
            waiting: waiting.clone(),
            done: reply.done.clone(),
            _ended: ended_tx,
        };
        self.try_enqueue(family, FamilyActorLane::Control, command(ticket))?;
        Ok(reply)
    }
}
