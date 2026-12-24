//! What happens to a family that hangs while many clients ask it.

use crate::runtime::routing::RouteAddress;
use crate::runtime::{DeliveryError, Envelope, MailboxSink, SessionCleanup};
use crossbeam_channel::Sender;
use std::thread;

/// Make a thousand calls, a hundred at a time, and return what each returned.
///
/// # Panics
///
/// Panics if a call does.
pub fn a_thousand_calls<T: Send>(call: impl Fn() -> T + Sync) -> Vec<T> {
    let ten_calls = || (0..10).map(|_| call()).collect::<Vec<_>>();
    thread::scope(|scope| {
        let callers: Vec<_> = (0..100).map(|_| scope.spawn(ten_calls)).collect();
        let results = callers.into_iter().map(thread::ScopedJoinHandle::join);
        results.flat_map(|result| result.expect("caller")).collect()
    })
}

/// Deliver a session cleanup to a family that hangs, let the family go on once
/// the cleanup waits or is refused, and return the result of the delivery.
///
/// `queued` counts the commands that wait, and `release` ends the hanging. A
/// cleanup that was accepted and is late on a busy machine is asked again.
///
/// # Errors
///
/// Returns the error of the delivery.
///
/// # Panics
///
/// Panics if the delivery does, or if the family does not hang.
pub fn clean_up_session(
    sink: &impl MailboxSink,
    address: &RouteAddress,
    session_id: u64,
    queued: impl Fn() -> usize,
    release: &Sender<()>,
) -> Result<(), DeliveryError> {
    let before = queued();
    let deliver = || {
        let cleanup = SessionCleanup { session_id };
        sink.deliver_high_priority(Envelope::new(address.clone(), cleanup))
    };
    let first = thread::scope(|scope| {
        let cleanup = scope.spawn(deliver);
        while queued() == before && !cleanup.is_finished() {
            thread::yield_now();
        }
        release.send(()).expect("the family hangs");
        cleanup.join().expect("cleanup")
    });
    match first {
        Err(DeliveryError::Timeout) => (0..60)
            .map(|_| deliver())
            .find(|again| *again != Err(DeliveryError::Timeout))
            .unwrap_or(first),
        answered => answered,
    }
}

/// Ask a family that no longer hangs until it answers. Each request has a time
/// limit, which a busy machine can miss.
pub fn answers_again(answered: impl Fn() -> bool) -> bool {
    (0..60).any(|_| answered())
}
