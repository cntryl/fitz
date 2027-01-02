//! Storage holds a commit until it has room, or refuses it without a trace.

use super::claim_outage::{Family, ROUTE};
use super::*;
use fitz_storage::testkit::held_memory::HeldMemory;

const LONG: Duration = Duration::from_secs(30);

/// A family whose storage is full, and gets room while the next commit waits.
fn family_with_room_soon() -> (Family, std::thread::JoinHandle<()>) {
    let mut family = Family::new();
    family.actor.store = family.actor.store.with_room_wait(LONG);
    let scan = family.fill_storage();
    (family, release_soon(scan))
}

fn release_soon(scan: HeldMemory) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(100));
        drop(scan);
    })
}

fn create(actor: &mut ScheduleActor, route: &str) -> Result<bool, String> {
    actor.create_schedule(route.to_string(), "* * * * *".to_string(), Bytes::new())
}

#[test]
fn should_create_a_schedule_when_storage_gets_room_in_time() {
    // Arrange
    let (mut family, release) = family_with_room_soon();

    // Act
    let created = create(&mut family.actor, "schedule://acme/jobs/other/run");

    // Assert
    release.join().expect("end the scan");
    assert_eq!(created, Ok(true));
}

#[test]
fn should_delete_a_schedule_when_storage_gets_room_in_time() {
    // Arrange
    let (mut family, release) = family_with_room_soon();

    // Act
    let deleted = family.actor.delete_schedule(ROUTE);

    // Assert
    release.join().expect("end the scan");
    assert_eq!(deleted, Ok(true));
}

#[test]
fn should_claim_a_due_schedule_when_storage_gets_room_in_time() {
    // Arrange
    let (mut family, release) = family_with_room_soon();

    // Act
    let claimed = family.actor.claim_due_fires();

    // Assert
    release.join().expect("end the scan");
    assert_eq!(claimed.len(), 1);
}

#[test]
fn should_acknowledge_a_claim_when_storage_gets_room_in_time() {
    // Arrange
    let mut family = Family::new();
    family.actor.store = family.actor.store.with_room_wait(LONG);
    let claimed = family.actor.claim_due_fires();
    let release = release_soon(family.fill_storage());

    // Act
    let acked = family
        .actor
        .ack_pending_fire_claims(&[(claimed[0].fire_ms, ROUTE.into())]);

    // Assert
    release.join().expect("end the scan");
    assert_eq!(acked.map(|(count, _)| count), Ok(1));
    assert_eq!(family.actor.pending_fire_count(), 0);
}

/// Startup waits longer than a request, whatever the store was set to.
#[test]
fn should_start_when_storage_gets_room_in_time() {
    // Arrange
    let family = Family::new();
    let store = family.actor.store.clone();
    let release = release_soon(family.fill_storage());

    // Act
    let restarted = ScheduleActor::try_new_with_clock(
        RouteFamily::new(1),
        store.clone(),
        fitz_storage::domains::WritePolicy::Buffered,
        family.clock.clone(),
    )
    .map(|actor| actor.overdue_normalization_count());

    // Assert
    release.join().expect("end the scan");
    assert_eq!(restarted, Ok(1), "startup moved the overdue schedule");
}

#[test]
fn should_store_nothing_of_a_schedule_that_storage_refused() {
    // Arrange
    let mut family = Family::new();
    let scan = family.fill_storage();

    // Act
    let created = create(&mut family.actor, "schedule://acme/jobs/other/run");

    // Assert
    drop(scan);
    family.wait_until_storage_accepts_writes();
    family.actor.store.settle_commits(1).expect("settle");
    let stored = family.actor.store.load_all(1).expect("load");
    assert!(created.is_err());
    assert_eq!(stored.len(), 1);
}

/// Storage stays full. A family that waited for each of its writes would serve
/// nothing else for as long as requests and scans keep coming.
#[test]
fn should_wait_for_room_only_once_when_writes_follow_each_other() {
    // Arrange
    const WAIT: Duration = Duration::from_secs(1);
    const CREATES: u32 = 20;
    let mut family = Family::new();
    family.actor.store = family.actor.store.with_room_wait(WAIT);
    let claimed = family.actor.claim_due_fires();
    let _scan = family.fill_storage();
    let started = Instant::now();

    // Act
    let acked = family
        .actor
        .ack_pending_fire_claims(&[(claimed[0].fire_ms, ROUTE.into())]);
    let created = (0..CREATES)
        .filter(|index| {
            let route = format!("schedule://acme/jobs/other-{index}/run");
            create(&mut family.actor, &route).is_ok()
        })
        .count();

    // Assert: twenty waits take at least twenty seconds.
    assert!(acked.is_err());
    assert_eq!(created, 0);
    assert!(started.elapsed() >= WAIT, "the first write waits");
    assert!(started.elapsed() < WAIT * CREATES);
}

#[test]
fn should_wait_for_room_again_when_storage_took_a_write_since() {
    // Arrange
    let mut family = Family::new();
    family.actor.store = family
        .actor
        .store
        .with_room_wait(Duration::from_millis(500));
    let scan = family.fill_storage();
    create(&mut family.actor, "schedule://acme/jobs/refused/run").expect_err("no room");
    drop(scan);
    family.wait_until_storage_accepts_writes();
    create(&mut family.actor, "schedule://acme/jobs/stored/run").expect("room");

    // Act
    let waits = family.actor.store.next_room_wait();

    // Assert
    assert_eq!(waits, Duration::from_millis(500));
}
