//! A pool whose messages are jobs that its workers run.

use super::*;
use crossbeam_channel::Sender;

/// How long a lost request may hang before the test gives up on it.
pub(super) const LOST: Duration = Duration::from_secs(20);

pub(super) type Job = Box<dyn FnOnce() + Send>;

pub(super) fn job_runtime(families: &[RouteFamily]) -> FamilyActorPoolRuntime<Job> {
    let pool = FamilyActorPool::new(families).expect("pool");
    let active = Arc::new(AtomicBool::new(true));
    FamilyActorPoolRuntime::spawn(pool, active, |_| (), |(), _, _, job: Job| job())
}

/// Occupy the worker of `family` until the returned sender is used, then `end`.
pub(super) fn occupy(
    runtime: &FamilyActorPoolRuntime<Job>,
    family: RouteFamily,
    end: impl FnOnce() + Send + 'static,
) -> Sender<()> {
    let (entered_tx, entered_rx) = bounded(1);
    let (release_tx, release_rx) = bounded(1);
    let job = Box::new(move || {
        entered_tx.send(()).expect("test waits");
        let _ = release_rx.recv();
        end();
    });
    runtime
        .try_enqueue(family, FamilyActorLane::Normal, job)
        .expect("occupy the worker");
    entered_rx.recv().expect("worker is busy");
    release_tx
}
