//! "Execution does not occur before due time", with a clock that keeps moving
//! between reads the way the real one does, and with fire times that an older
//! broker stored a few milliseconds off their minute.

use super::*;
use std::sync::atomic::{AtomicU64, Ordering};

const NINE: (i32, u32, u32) = (2026, 6, 2);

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
    let stored = actor.store.load_all(1).expect("load").schedules;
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

/// Store a definition that is due `offset` milliseconds off 09:00, restart at
/// `restart_ms` and return the occurrences that fire until 09:10.
fn fires_given_stored_offset(cron: &str, offset: i64, restart_ms: u64) -> Vec<u64> {
    let store = ScheduleStore::new(create_in_memory_test_engine_with_cfs(&[1]));
    store
        .insert(
            1,
            ScheduleInsert {
                route: "schedule://acme/jobs/offset/run",
                cron,
                delivery_mode: crate::domain::ScheduleDeliveryMode::Broadcast,
                payload: &Bytes::new(),
                next_fire_ms: nine().saturating_add_signed(offset),
                last_fire_ms: None,
                executions_total: 0,
            },
            fitz_storage::domains::WritePolicy::Buffered,
        )
        .expect("store definition");
    let clock = Arc::new(MockClock::new(restart_ms));
    let mut actor = start(&store, clock.clone());
    let mut fires = Vec::new();
    while clock.now_epoch_ms() < epoch_ms(2026, 6, 2, 9, 10, 0) {
        let now = clock.now_epoch_ms();
        fires.extend(actor.claim_due_fires().iter().map(|claim| {
            assert!(claim.fire_ms <= now, "fired before its minute");
            claim.fire_ms
        }));
        clock.advance(Duration::from_millis(250));
    }
    fires
}

#[test]
fn should_fire_once_on_the_minute_given_a_stored_time_just_off_it() {
    // Arrange: restart well before, and inside the last quarter second.
    let restarts = [
        nine() - 3_600_000,
        nine() - 250,
        nine() - 3,
        nine() - 2,
        nine() - 1,
    ];

    for restart_ms in restarts {
        for offset in [-2, -1, 0, 1, 2] {
            // Act
            let daily = fires_given_stored_offset("0 9 * * *", offset, restart_ms);
            let frequent = fires_given_stored_offset("*/4 9 * * *", offset, restart_ms);

            // Assert
            let label = format!(
                "offset {offset}, restarted {} ms before",
                nine() - restart_ms
            );
            assert_eq!(daily, [nine()], "{label}");
            let every_four_minutes = [0, 4, 8].map(|minute| nine() + minute * 60_000);
            assert_eq!(frequent, every_four_minutes, "{label}");
        }
    }
}

#[test]
fn should_not_fire_again_given_a_stored_time_just_after_the_minute_that_fired() {
    // Arrange: 09:00 has fired, and the next fire was stored 1 ms early or late.
    let next = 24 * 60 * 60 * 1_000;

    for offset in [next - 1, next, next + 1] {
        // Act
        let fires = fires_given_stored_offset("0 9 * * *", offset, nine() + 100);

        // Assert
        assert!(fires.is_empty(), "offset {offset}: {fires:?}");
    }
}
