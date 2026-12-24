//! Admin reads: at most a few wait in each family's control lane.
//!
//! A caller that gives up leaves its read in the lane. Without a limit, the
//! reads of a family that does not answer would take the room that session
//! cleanup needs.

use super::{FamilyActorEnqueueError, FamilyActorLane, FamilyActorPoolRuntime};
use crate::runtime::routing::RouteFamily;
use crossbeam_channel::{bounded, Receiver, Sender};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// Most admin reads that wait or run in one family.
pub(super) const MAX_ADMIN_READS: usize = 16;

/// Answers one admin read. It travels in the command, and its family counts
/// the read until this is used or dropped.
pub struct ReadReply<T> {
    answer: Sender<T>,
    counted: CountedRead,
}

/// One of the reads in this count, until it is dropped.
struct CountedRead(Arc<AtomicUsize>);

impl<T> ReadReply<T> {
    /// Answer the caller, if it still waits.
    pub fn send(self, value: T) {
        // First, so that a caller with an answer can ask again.
        drop(self.counted);
        let _ = self.answer.send(value);
    }
}

impl Drop for CountedRead {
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
        command: impl FnOnce(ReadReply<T>) -> M,
    ) -> Result<Receiver<T>, FamilyActorEnqueueError> {
        let reads = self
            .reads
            .get(&family.id())
            .ok_or(FamilyActorEnqueueError::UnknownFamily)?;
        reads
            .try_update(Ordering::Acquire, Ordering::Relaxed, |count| {
                (count < MAX_ADMIN_READS).then_some(count + 1)
            })
            .map_err(|_| FamilyActorEnqueueError::TooManyReads)?;
        let (answer, answered) = bounded(1);
        let reply = ReadReply {
            answer,
            counted: CountedRead(reads.clone()),
        };
        self.try_enqueue(family, FamilyActorLane::Control, command(reply))?;
        Ok(answered)
    }
}
