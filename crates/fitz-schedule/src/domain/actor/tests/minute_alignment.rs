//! "Execution does not occur before due time", with a clock that keeps moving
//! between reads the way the real one does.

use super::*;
use std::sync::atomic::{AtomicU64, Ordering};

const NINE: (i32, u8, u8) = (2026, 6, 2);

struct MovingClock {
    base: Instant,
    wall_ns: u64,
    elapsed_ns: AtomicU64,
    ns_per_read: AtomicU64,
}

impl MovingClock {
    /// 400 microseconds into the given millisecond, 700 ns between reads.
    fn new(epoch: u64) -> Self {
        Self {
            base: Instant::now(),
            wall_ns: epoch * 1_000_000 + 400_000,
            elapsed_ns: AtomicU64::new(0),
            ns_per_read: AtomicU64::new(700),
        }
    }

    fn tick(&self) -> u64 {
        self.elapsed_ns
            .fetch_add(self.ns_per_read.load(Ordering::SeqCst), Ordering::SeqCst)
    }

    /// Stop moving and jump to an exact wall time.
    fn freeze_at(&self, epoch: u64) {
        self.ns_per_read.store(0, Ordering::SeqCst);
        self.elapsed_ns
            .store(epoch * 1_000_000 - self.wall_ns, Ordering::SeqCst);
    }
}

impl Clock for MovingClock {
    fn now_instant(&self) -> Instant {
        self.base + Duration::from_nanos(self.tick())
    }

    fn now_epoch_ms(&self) -> u64 {
        (self.wall_ns + self.tick()) / 1_000_000
    }
}

fn nine() -> u64 {
    epoch_ms(NINE.0, NINE.1, NINE.2, 9, 0, 0)
}

fn start(store: &ScheduleStore, clock: Arc<dyn Clock>) -> ScheduleActor {
    ScheduleActor::new_with_clock(
        RouteFamily::new(1),
        store.clone(),
        fitz_storage::domains::WritePolicy::Buffered,
        clock,
    )
}

fn restart_with_overdue_definitions(count: usize) -> (Arc<MovingClock>, ScheduleActor) {
    let store = ScheduleStore::new(create_in_memory_test_engine_with_cfs(&[1]));
    let entries = (0..count)
        .map(|index| ScheduleCreateEntry {
            route: format!("schedule://acme/jobs/job-{index:05}/run"),
            cron: "0 9 * * *".to_string(),
            delivery_mode: crate::domain::ScheduleDeliveryMode::Broadcast,
            payload: Bytes::new(),
        })
        .collect();
    start(
        &store,
        Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 0, 0))),
    )
    .create_schedules(entries)
    .expect("create definitions");
    let clock = Arc::new(MovingClock::new(epoch_ms(2026, 6, 2, 8, 0, 0)));
    let actor = start(&store, clock.clone());
    (clock, actor)
}

#[test]
fn should_store_next_fire_on_the_exact_minute_given_a_moving_clock() {
    // Arrange
    let expected = nine();

    // Act
    let (_clock, actor) = restart_with_overdue_definitions(20_000);

    // Assert
    let stored = actor.store.load_all(1).expect("load");
    let wrong = stored
        .iter()
        .filter(|definition| definition.next_fire_ms != expected)
        .count();
    assert_eq!((stored.len(), wrong), (20_000, 0));
}

#[test]
fn should_fire_once_at_the_due_minute_given_a_moving_clock() {
    // Arrange
    let (clock, mut actor) = restart_with_overdue_definitions(200);

    // Act: one scan lands in the last millisecond before 09:00.
    clock.freeze_at(nine() - 1);
    let early = actor.claim_due_fires().len();
    let mut fired = Vec::new();
    for tick in 1..=20_u64 {
        clock.freeze_at(nine() + tick * 250);
        fired.extend(actor.claim_due_fires().into_iter().map(|claim| claim.route));
    }

    // Assert
    let distinct: std::collections::HashSet<_> = fired.iter().collect();
    assert_eq!((early, fired.len(), distinct.len()), (0, 200, 200));
}
