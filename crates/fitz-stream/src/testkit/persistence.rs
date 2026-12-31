//! Observe the commits of one storage engine. Other stores of the process,
//! which tests may write to directly, do not reach the observer.
//! Delay publication after the storage call has made the rows locally readable.
use fitz_storage::storage::FitzStorageEngine;
use parking_lot::Mutex;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

type Observer = Arc<dyn Fn(Duration) + Send + Sync>;
static ADMISSIONS: Mutex<Option<Vec<u128>>> = Mutex::new(None);
static OBSERVER: Mutex<Option<(Weak<cntryl_midge::Engine>, Observer)>> = Mutex::new(None);

#[must_use]
pub struct CommitProbe;

impl CommitProbe {
    /// Transport arrival to first domain admission attempt, in microseconds.
    #[must_use]
    pub fn admission_waits(&self) -> Vec<u128> {
        ADMISSIONS.lock().take().unwrap_or_default()
    }

    #[doc(hidden)]
    pub fn observe_admission(wait: Duration) {
        if let Some(samples) = ADMISSIONS.lock().as_mut() {
            samples.push(wait.as_micros());
        }
    }

    /// Observe commits to `engine`. Install while holding the test server
    /// permit: the process has one probe at a time.
    pub fn install(
        engine: &Arc<cntryl_midge::Engine>,
        observer: impl Fn(Duration) + Send + Sync + 'static,
    ) -> Self {
        *ADMISSIONS.lock() = Some(Vec::new());
        *OBSERVER.lock() = Some((Arc::downgrade(engine), Arc::new(observer)));
        Self
    }
}

impl Drop for CommitProbe {
    fn drop(&mut self) {
        ADMISSIONS.lock().take();
        OBSERVER.lock().take();
    }
}

pub(crate) fn applied(db: &FitzStorageEngine, start: Instant) {
    let observer = OBSERVER.lock().clone();
    if let Some((engine, observer)) = observer {
        if db.uses(&engine) {
            observer(start.elapsed());
        }
    }
}
