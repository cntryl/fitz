//! Storage that is slow or fails, for tests. The faults belong to the thread
//! that reads, so a test sets them on the thread of its family.

use crate::domain::QueueKey;
use std::cell::{Cell, RefCell};
use std::time::Duration;

#[derive(Clone, Copy)]
pub(crate) struct ReadFaults {
    /// How long it takes to load a queue. An error means that it fails then.
    pub(crate) load: fn(&QueueKey) -> Result<Duration, Duration>,
    /// Whether the messages of a queue can be read.
    pub(crate) has_messages: fn(&QueueKey) -> bool,
}

impl ReadFaults {
    pub(crate) const NONE: Self = Self {
        load: |_| Ok(Duration::ZERO),
        has_messages: |_| true,
    };

    pub(crate) fn set(self) {
        FAULTS.set(self);
    }
}

std::thread_local! {
    static FAULTS: Cell<ReadFaults> = const { Cell::new(ReadFaults::NONE) };
    static LOADS: RefCell<Vec<QueueKey>> = const { RefCell::new(Vec::new()) };
}

/// The queues that were loaded since the last call, also without success.
pub(crate) fn take_loads() -> Vec<QueueKey> {
    LOADS.take()
}

pub(super) fn on_load(key: &QueueKey) -> Result<(), String> {
    LOADS.with_borrow_mut(|loads| loads.push(key.clone()));
    let result = (FAULTS.get().load)(key);
    std::thread::sleep(result.unwrap_or_else(|took| took));
    result
        .map(|_| ())
        .map_err(|_| "Injected slow queue load failure".to_string())
}

pub(super) fn on_message(key: &QueueKey) -> Result<(), String> {
    if (FAULTS.get().has_messages)(key) {
        Ok(())
    } else {
        Err("Injected message read failure".to_string())
    }
}
