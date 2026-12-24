//! How creates, cancels, startup and memory change with the family's size.

use bytes::Bytes;
use cntryl_stress::{stress, stress_main, ObservationDirection, ObservationUnit, StressContext};
use fitz_core::runtime::routing::RouteFamily;
use fitz_core::runtime::Router;
use fitz_schedule::control::admin::AdminReadModel;
use fitz_schedule::domain::protocol::Clock;
use fitz_schedule::domain::{
    ScheduleCreateEntry, ScheduleDeliveryMode, ScheduleDomain, ScheduleMessage, ScheduleResponse,
};
use fitz_schedule::testkit::create_write_heavy_bench_store_with_cfs;
use fitz_schedule::testkit::domain_internals::{ScheduleActor, ScheduleStore};
use fitz_storage::domains::WritePolicy;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const CREATED_AT_MS: u64 = 1_775_200_000_000;
const DAY_MS: u64 = 24 * 60 * 60 * 1_000;
const SINGLE_OPERATIONS: usize = 2_048;

static LIVE_BYTES: AtomicUsize = AtomicUsize::new(0);

/// Counts live heap bytes, which is what the schedules cost in memory.
struct CountingAllocator;

// SAFETY: every call forwards the caller's pointer and layout to the system
// allocator unchanged. The counter does not affect allocation.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller upholds the `GlobalAlloc` contract.
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            LIVE_BYTES.fetch_add(layout.size(), Ordering::Relaxed);
        }
        pointer
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        LIVE_BYTES.fetch_sub(layout.size(), Ordering::Relaxed);
        // SAFETY: the caller upholds the `GlobalAlloc` contract.
        unsafe { System.dealloc(pointer, layout) };
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

fn bytes_released_by(release: impl FnOnce()) -> usize {
    let before = LIVE_BYTES.load(Ordering::Relaxed);
    release();
    before.saturating_sub(LIVE_BYTES.load(Ordering::Relaxed))
}

struct SetClock(AtomicU64, Instant);

impl Clock for SetClock {
    fn now_instant(&self) -> Instant {
        self.1
    }

    fn now_epoch_ms(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

fn clock_at(epoch_ms: u64) -> Arc<SetClock> {
    Arc::new(SetClock(AtomicU64::new(epoch_ms), Instant::now()))
}

fn route(index: usize) -> String {
    format!("schedule://acme/jobs/task{index:06}/run")
}

fn definition(index: usize) -> ScheduleCreateEntry {
    ScheduleCreateEntry {
        route: route(index),
        cron: "0 9 * * *".to_string(),
        delivery_mode: ScheduleDeliveryMode::Broadcast,
        payload: Bytes::from_static(b"payload"),
    }
}

fn start(store: &ScheduleStore, clock: &Arc<SetClock>) -> ScheduleActor {
    ScheduleActor::new_with_clock(
        RouteFamily::new(1),
        store.clone(),
        WritePolicy::Buffered,
        clock.clone(),
    )
}

fn populated(count: usize, cron: &str, clock: &Arc<SetClock>) -> (ScheduleStore, ScheduleActor) {
    let store = ScheduleStore::new(create_write_heavy_bench_store_with_cfs([1]));
    let mut actor = start(&store, clock);
    let entries: Vec<_> = (0..count)
        .map(|index| ScheduleCreateEntry {
            cron: cron.to_string(),
            ..definition(index)
        })
        .collect();
    for batch in entries.chunks(1_000) {
        actor.create_schedules(batch.to_vec()).expect("create");
    }
    (store, actor)
}

/// Create new schedules one at a time in a family of `count`, then cancel them.
fn single_operations(ctx: &mut StressContext, name: &str, count: usize, cancel: bool) {
    let (_store, mut actor) = populated(count, "0 9 * * *", &clock_at(CREATED_AT_MS));
    let creates: Vec<_> = (count..count + SINGLE_OPERATIONS)
        .map(|index| {
            let entry = definition(index);
            ScheduleMessage::Create {
                route: entry.route,
                cron: entry.cron,
                delivery_mode: entry.delivery_mode,
                payload: entry.payload,
            }
        })
        .collect();
    let cancels: Vec<_> = (count..count + SINGLE_OPERATIONS)
        .map(|index| ScheduleMessage::Cancel {
            route: route(index),
        })
        .collect();

    let mut run = |messages: Vec<ScheduleMessage>| {
        let started = Instant::now();
        for message in messages {
            assert!(matches!(actor.handle(message), ScheduleResponse::Ok));
        }
        started.elapsed()
    };
    let create_time = run(creates);
    let cancel_time = run(cancels);

    ctx.parameter("schedules", count);
    ctx.record_external(
        name,
        if cancel { cancel_time } else { create_time },
        u64::try_from(SINGLE_OPERATIONS).expect("operation count"),
    );
}

/// Start a family from storage. `overdue` means that every occurrence passed
/// while the broker was down, so startup moves every definition forward.
fn startup(ctx: &mut StressContext, name: &str, count: usize, overdue: bool) {
    let clock = clock_at(CREATED_AT_MS);
    let (store, actor) = populated(count, "0 9 * * *", &clock);
    drop(actor);
    if overdue {
        clock.0.fetch_add(30 * DAY_MS, Ordering::Relaxed);
    }

    let started = Instant::now();
    let actor = start(&store, &clock);
    let elapsed = started.elapsed();

    assert_eq!(actor.schedule_count(), count);
    ctx.parameter("schedules", count);
    ctx.parameter("overdue", overdue);
    ctx.record_external(name, elapsed, u64::try_from(count).expect("count"));
}

fn per_schedule(bytes: usize, count: usize) -> f64 {
    let whole = u32::try_from(bytes / count).expect("bytes per schedule");
    f64::from(whole)
}

/// Live heap per schedule in the family actor, and in the admin model that a
/// starting broker fills.
/// `* * * * *` is the expression whose parsed form used to be the largest.
fn memory(ctx: &mut StressContext, name: &str, count: usize) {
    let clock = clock_at(CREATED_AT_MS);
    let (store, actor) = populated(count, "* * * * *", &clock);
    drop(actor);

    let started = Instant::now();
    let actor = start(&store, &clock);
    let elapsed: Duration = started.elapsed();
    let actor_bytes = bytes_released_by(|| drop(actor));

    let model = AdminReadModel::new();
    let domain = ScheduleDomain::new(store, Arc::new(Router::new()), model.clone());
    domain.preload_persisted_families().expect("start");
    assert_eq!(model.schedule_count(), count);
    let model_bytes = bytes_released_by(|| model.replace_schedules(Vec::new()));

    ctx.parameter("schedules", count);
    ctx.record_external(name, elapsed, u64::try_from(count).expect("count"));
    ctx.record_observation(
        "actor_bytes_per_schedule",
        per_schedule(actor_bytes, count),
        ObservationUnit::Bytes,
        ObservationDirection::LowerIsBetter,
    );
    ctx.record_observation(
        "admin_model_bytes_per_schedule",
        per_schedule(model_bytes, count),
        ObservationUnit::Bytes,
        ObservationDirection::LowerIsBetter,
    );
}

#[stress(tier = 2, name = "create_single_in_1000")]
fn should_create_single_in_1000(ctx: &mut StressContext) {
    single_operations(ctx, "create_single_in_1000", 1_000, false);
}

#[stress(tier = 2, name = "create_single_in_10000")]
fn should_create_single_in_10000(ctx: &mut StressContext) {
    single_operations(ctx, "create_single_in_10000", 10_000, false);
}

#[stress(tier = 2, name = "create_single_in_100000")]
fn should_create_single_in_100000(ctx: &mut StressContext) {
    single_operations(ctx, "create_single_in_100000", 100_000, false);
}

#[stress(tier = 2, name = "cancel_single_in_1000")]
fn should_cancel_single_in_1000(ctx: &mut StressContext) {
    single_operations(ctx, "cancel_single_in_1000", 1_000, true);
}

#[stress(tier = 2, name = "cancel_single_in_10000")]
fn should_cancel_single_in_10000(ctx: &mut StressContext) {
    single_operations(ctx, "cancel_single_in_10000", 10_000, true);
}

#[stress(tier = 2, name = "cancel_single_in_100000")]
fn should_cancel_single_in_100000(ctx: &mut StressContext) {
    single_operations(ctx, "cancel_single_in_100000", 100_000, true);
}

#[stress(tier = 2, name = "startup_10000")]
fn should_start_10000(ctx: &mut StressContext) {
    startup(ctx, "startup_10000", 10_000, false);
}

#[stress(tier = 2, name = "startup_100000")]
fn should_start_100000(ctx: &mut StressContext) {
    startup(ctx, "startup_100000", 100_000, false);
}

#[stress(tier = 2, name = "startup_overdue_10000")]
fn should_start_overdue_10000(ctx: &mut StressContext) {
    startup(ctx, "startup_overdue_10000", 10_000, true);
}

#[stress(tier = 2, name = "startup_overdue_100000")]
fn should_start_overdue_100000(ctx: &mut StressContext) {
    startup(ctx, "startup_overdue_100000", 100_000, true);
}

#[stress(tier = 2, name = "memory_per_schedule_100000")]
fn should_measure_memory_per_schedule_100000(ctx: &mut StressContext) {
    memory(ctx, "memory_per_schedule_100000", 100_000);
}

stress_main!();
