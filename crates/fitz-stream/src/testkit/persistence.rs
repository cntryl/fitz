//! An isolated transport test server holds the process-wide server permit.
//! Delay publication after the storage call has made the rows locally readable.
use parking_lot::Mutex;
use std::sync::Arc;
use std::time::{Duration, Instant};

type Observer = Arc<dyn Fn(Duration) + Send + Sync>;
static ADMISSIONS: Mutex<Option<Vec<u128>>> = Mutex::new(None);
static OBSERVER: Mutex<Option<Observer>> = Mutex::new(None);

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

    /// Install while holding the test server permit.
    pub fn install(observer: impl Fn(Duration) + Send + Sync + 'static) -> Self {
        *ADMISSIONS.lock() = Some(Vec::new());
        *OBSERVER.lock() = Some(Arc::new(observer));
        Self
    }
}

impl Drop for CommitProbe {
    fn drop(&mut self) {
        ADMISSIONS.lock().take();
        OBSERVER.lock().take();
    }
}

pub(crate) fn applied(start: Instant) {
    let observer = OBSERVER.lock().clone();
    if let Some(observer) = observer {
        observer(start.elapsed());
    }
}
