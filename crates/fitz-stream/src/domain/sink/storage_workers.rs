//! One storage job per family. Its reserved completion never competes with
//! ordinary deliveries or cleanup.
use super::model::{StreamDomainCommand, StreamFamilyRuntime};
#[cfg(test)]
use crate::domain::store::write_admission::Faults;
use crossbeam_channel::{bounded, Sender};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::thread::JoinHandle;

type Job = Box<dyn FnOnce() + Send>;
pub(super) type Finalize = Box<dyn FnOnce(&mut StreamFamilyRuntime) + Send>;

#[derive(Clone)]
pub(super) struct StorageWorkers(Sender<Job>);

/// The threads of a [`StorageWorkers`]. They end when its last clone is dropped,
/// which happens when the family actors have ended.
#[derive(Default)]
pub(super) struct StorageThreads(parking_lot::Mutex<Vec<JoinHandle<()>>>);

impl StorageThreads {
    /// Wait for the jobs that have started. Stop the family actors first.
    pub(super) fn join(&self) {
        for thread in std::mem::take(&mut *self.0.lock()) {
            if thread.join().is_err() {
                tracing::error!(domain = "stream", "Stream storage thread panicked");
            }
        }
    }
}

impl Drop for StorageThreads {
    fn drop(&mut self) {
        self.join();
    }
}

impl StorageWorkers {
    pub(super) fn spawn(shards: usize, families: usize) -> (Self, StorageThreads) {
        let (jobs, requests) = bounded::<Job>(families);
        let threads = (0..shards)
            .map(|index| {
                let requests = requests.clone();
                std::thread::Builder::new()
                    .name(format!("stream-storage-{index}"))
                    .spawn(move || {
                        for job in requests {
                            job();
                        }
                    })
                    .expect("start Stream storage worker")
            })
            .collect();
        (Self(jobs), StorageThreads(parking_lot::Mutex::new(threads)))
    }
}

impl StreamFamilyRuntime {
    pub(super) fn persist(&mut self, work: impl FnOnce() -> Finalize + Send + 'static) {
        let group = &mut self.commit_group;
        let Some(ingress) = group.ingress.as_ref() else {
            work()(self);
            return;
        };
        let slot = ingress
            .reserve_completion(self.core.family)
            .expect("one storage job per family");
        group.busy = true;
        #[cfg(test)]
        let faults = Faults::take();
        let job = Box::new(move || {
            if slot.is_closed() {
                return;
            }
            #[cfg(test)]
            faults.install();
            let result = catch_unwind(AssertUnwindSafe(work));
            #[cfg(test)]
            let result = {
                let faults = Faults::take();
                result.map(|finish| {
                    Box::new(move |state: &mut StreamFamilyRuntime| {
                        faults.install();
                        finish(state);
                    }) as Finalize
                })
            };
            slot.complete(StreamDomainCommand::StorageComplete(result.ok()));
        });
        group
            .workers
            .as_ref()
            .expect("storage workers")
            .0
            .try_send(job)
            .expect("reserved family storage capacity");
    }
}
