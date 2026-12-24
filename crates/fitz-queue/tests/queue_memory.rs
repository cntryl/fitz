//! The memory that one queue takes. Many can be in memory at the same time.
//!
//! A test binary of its own, because it counts the bytes of the whole process.

use bytes::Bytes;
use fitz_core::runtime::routing::{Route, RouteFamily};
use fitz_queue::domain::QueueKey;
use fitz_queue::testkit::create_in_memory_test_engine_with_cfs;
use fitz_queue::testkit::domain_internals::QueueActor;
use fitz_queue::utils::idempotency::default_dedup_store;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

static ALLOCATED: AtomicUsize = AtomicUsize::new(0);

struct CountingAllocator;

// SAFETY: every call is forwarded unchanged to the system allocator.
#[allow(unsafe_code)]
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATED.fetch_add(layout.size(), Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        ALLOCATED.fetch_sub(layout.size(), Ordering::Relaxed);
        unsafe { System.dealloc(pointer, layout) }
    }
}

#[global_allocator]
static GLOBAL: CountingAllocator = CountingAllocator;

const QUEUES: usize = 500;

/// Dropping the queues leaves out what storage keeps for them.
#[test]
fn should_take_little_memory_for_a_queue_with_one_message() {
    // Arrange
    let family = RouteFamily::new(1);
    let store = create_in_memory_test_engine_with_cfs(&[1]);
    let dedup_store = default_dedup_store();
    let queues: Vec<_> = (0..QUEUES)
        .map(|number| {
            let route = Route::new(format!("queue://acme/jobs/n{number}"));
            let key = QueueKey::from_route(family, &route).expect("queue route");
            let mut queue = QueueActor::new(family, key, store.clone(), None, dedup_store.clone());
            queue.handle_send(Bytes::from_static(b"work"), None);
            queue
        })
        .collect();
    let with_queues = ALLOCATED.load(Ordering::Relaxed);

    // Act
    drop(queues);

    // Assert
    let bytes_each = (with_queues - ALLOCATED.load(Ordering::Relaxed)) / QUEUES;
    assert!(bytes_each < 8_000, "{bytes_each} bytes for each queue");
}
