//! One storage job per family. Its reserved completion never competes with
//! ordinary deliveries or cleanup.
use super::model::{StreamDomainCommand, StreamFamilyRuntime};
#[cfg(test)]
use crate::domain::store::write_admission::Faults;
use crossbeam_channel::{bounded, Sender};
use std::panic::{catch_unwind, AssertUnwindSafe};

type Job = Box<dyn FnOnce() + Send>;
pub(super) type Finalize = Box<dyn FnOnce(&mut StreamFamilyRuntime) + Send>;

#[derive(Clone)]
pub(super) struct StorageWorkers(Sender<Job>);

impl StorageWorkers {
    pub(super) fn new(shards: usize, families: usize) -> Self {
        let (jobs, requests) = bounded::<Job>(families);
        for index in 0..shards {
            let requests = requests.clone();
            std::thread::Builder::new()
                .name(format!("stream-storage-{index}"))
                .spawn(move || {
                    for job in requests {
                        job();
                    }
                })
                .expect("start Stream storage worker");
        }
        Self(jobs)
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
