//! Memory that storage cannot free, because a scan still reads it.

use cntryl_midge::{Engine, Query, TransactionMode};
use std::sync::mpsc::{channel, Sender};
use std::sync::Arc;
use std::thread::JoinHandle;

/// A scan at its start. It keeps the memtable that the family had when the scan
/// began, also after a flush. Dropping this ends the scan.
pub struct HeldMemory {
    end: Option<Sender<()>>,
    scan: Option<JoinHandle<()>>,
}

impl HeldMemory {
    /// # Panics
    ///
    /// Panics when the scan cannot start.
    #[must_use]
    pub fn of_family(engine: &Arc<Engine>, family: u32) -> Self {
        let engine = engine.clone();
        let (started, has_started) = channel();
        let (end, ended) = channel::<()>();
        // The scan borrows its transaction, so a thread owns both.
        let scan = std::thread::spawn(move || {
            let reader = engine
                .begin_tx(family, TransactionMode::ReadOnly)
                .expect("begin read");
            let rows = reader.scan(&Query::new()).expect("open scan");
            started.send(()).expect("report the scan");
            let _ = ended.recv();
            drop(rows);
        });
        has_started.recv().expect("the scan has started");
        Self {
            end: Some(end),
            scan: Some(scan),
        }
    }
}

impl Drop for HeldMemory {
    fn drop(&mut self) {
        drop(self.end.take());
        if let Some(scan) = self.scan.take() {
            let _ = scan.join();
        }
    }
}
