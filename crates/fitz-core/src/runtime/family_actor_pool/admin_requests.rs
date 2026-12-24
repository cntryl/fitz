//! Admin requests: at most a few wait in each family's control lane.
//!
//! A caller that gives up leaves its request in the lane. Without a limit, the
//! requests to a family that does not answer would take the room that session
//! cleanup needs. Reads and changes are counted apart, so that dashboards that
//! keep reading do not keep an operator from acting.

use super::{FamilyActorEnqueueError, FamilyActorLane, FamilyActorPoolRuntime};
use crate::runtime::routing::RouteFamily;
use crossbeam_channel::{bounded, Receiver, Sender};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// Most admin reads, and most admin changes, that wait or run in one family.
pub(super) const MAX_ADMIN_REQUESTS: usize = 16;

/// How many requests wait or run in each family.
pub(super) type Counts = HashMap<u32, Arc<AtomicUsize>>;

/// Answers one admin request. It travels in the command, and its family counts
/// the request until this is used or dropped.
pub struct AdminReply<T> {
    answer: Sender<T>,
    counted: CountedRequest,
}

/// One of the requests in this count, until it is dropped.
struct CountedRequest(Arc<AtomicUsize>);

impl<T> AdminReply<T> {
    /// Answer the caller, if it still waits.
    pub fn send(self, value: T) {
        // First, so that a caller with an answer can ask again.
        drop(self.counted);
        let _ = self.answer.send(value);
    }
}

impl Drop for CountedRequest {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

impl<M: Send + 'static> FamilyActorPoolRuntime<M> {
    /// Ask `family` with the `command` that gets the reply, and return where
    /// the answer arrives.
    ///
    /// # Errors
    ///
    /// Returns an error when the command cannot be added to the control lane,
    /// or when too many reads of the family are not answered yet.
    pub fn request_read<T>(
        &self,
        family: RouteFamily,
        command: impl FnOnce(AdminReply<T>) -> M,
    ) -> Result<Receiver<T>, FamilyActorEnqueueError> {
        self.request_counted(&self.reads, family, command)
    }

    /// Like [`Self::request_read`], for a command that changes something.
    ///
    /// # Errors
    ///
    /// Returns an error when the command cannot be added to the control lane,
    /// or when too many changes of the family are not answered yet. The family
    /// never sees the command then.
    pub fn request_change<T>(
        &self,
        family: RouteFamily,
        command: impl FnOnce(AdminReply<T>) -> M,
    ) -> Result<Receiver<T>, FamilyActorEnqueueError> {
        self.request_counted(&self.changes, family, command)
    }

    fn request_counted<T>(
        &self,
        counts: &Counts,
        family: RouteFamily,
        command: impl FnOnce(AdminReply<T>) -> M,
    ) -> Result<Receiver<T>, FamilyActorEnqueueError> {
        let count = counts
            .get(&family.id())
            .ok_or(FamilyActorEnqueueError::UnknownFamily)?;
        count
            .try_update(Ordering::Acquire, Ordering::Relaxed, |count| {
                (count < MAX_ADMIN_REQUESTS).then_some(count + 1)
            })
            .map_err(|_| FamilyActorEnqueueError::TooManyAdminRequests)?;
        let (answer, answered) = bounded(1);
        let reply = AdminReply {
            answer,
            counted: CountedRequest(count.clone()),
        };
        self.try_enqueue(family, FamilyActorLane::Control, command(reply))?;
        Ok(answered)
    }
}
