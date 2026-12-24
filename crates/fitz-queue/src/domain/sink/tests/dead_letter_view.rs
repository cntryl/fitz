//! The admin view of dead letters is kept up to date without reading all of
//! them again.

use super::client_bench::*;
use super::*;
use crate::domain::MessageId;

const OTHER: &str = "queue://acme/jobs/other";

fn store_with_dead_letters(dead_letters: usize) -> Arc<cntryl_midge::Engine> {
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    add_dead_letters(&store, ROUTE, dead_letters);
    store
}

fn add_dead_letters(store: &Arc<cntryl_midge::Engine>, route: &str, dead_letters: usize) {
    let bench = Bench::on(store.clone());
    let key = bench.key(route);
    let mut actor = crate::domain::QueueActor::with_clock(
        key.family,
        key,
        bench.sink.config.store.clone(),
        Box::new(fitz_core::runtime::clock::SystemClock),
        Some(1),
        bench.sink.config.dedup_store.clone(),
    );
    let mut left = dead_letters;
    while left > 0 {
        let batch = left.min(500);
        actor.handle_send_batch(&vec![(Bytes::from_static(b"x"), None); batch]);
        let _ = actor.handle_receive_for_session(7, 0, Some(batch));
        while actor.process_expired_timers() {}
        left -= batch;
    }
}

/// A restarted broker that has loaded the queue and shown all dead letters.
pub(super) fn restarted_with_dead_letters(dead_letters: usize) -> (Bench, Client) {
    let bench = Bench::on(store_with_dead_letters(dead_letters));
    let client = bench.client(3);
    bench.call(&client, RESERVE, encode_queue_reserve(ROUTE, 30, 1));
    for _ in 0..10 {
        bench.sink.refresh_admin_snapshot_if_dirty();
    }
    assert_eq!(shown_dead_letters(&bench), dead_letters);
    (bench, client)
}

/// Ask for one refresh and wait until the family has published it.
fn refresh(bench: &Bench) {
    bench.sink.refresh_admin_snapshot_if_dirty();
    // That waits for a second at most. The family may need longer.
    bench.sink.inspect_family_for_tests(bench.family, |_| ());
}

pub(super) fn shown_dead_letters(bench: &Bench) -> usize {
    refresh(bench);
    bench.read_model.queue_dead_letters(Some("acme")).len()
}

fn refresh_time(dead_letters: usize) -> Duration {
    let (bench, client) = restarted_with_dead_letters(dead_letters);
    (0..9)
        .map(|_| {
            bench.call(&client, ENQUEUE, encode_queue_send(OTHER, b"x"));
            bench.sink.inspect_family_for_tests(bench.family, |state| {
                let started = Instant::now();
                state.refresh_admin_snapshot_if_dirty();
                started.elapsed()
            })
        })
        .min()
        .expect("measured")
}

/// Allowed growth: the refresh may be 40 times slower with 8,000 dead letters.
#[test]
fn should_refresh_the_admin_snapshot_without_rereading_every_dead_letter() {
    // Arrange
    let few = refresh_time(8);
    let many = refresh_time(8_000);

    // Act
    let ratio = many.as_secs_f64() / few.as_secs_f64();

    // Assert
    assert!(
        ratio < 40.0,
        "8: {few:?}, 8,000: {many:?}, ratio {ratio:.0}"
    );
}

#[test]
fn should_list_the_dead_letters_of_a_queue_that_an_inspection_loaded() {
    // Arrange
    let bench = Bench::on(store_with_dead_letters(3));
    let before = shown_dead_letters(&bench);

    // Act
    let inspected = bench
        .sink
        .inspect_dead_letter(&bench.key(ROUTE), MessageId::new(1));

    // Assert
    assert!(matches!(inspected, Ok(Some(_))), "{inspected:?}");
    assert_eq!((before, shown_dead_letters(&bench)), (0, 3));
}

#[test]
fn should_show_the_change_when_a_dead_letter_is_purged() {
    // Arrange
    let (bench, _client) = restarted_with_dead_letters(3);

    // Act
    let purged = bench
        .sink
        .purge_dead_letter(&bench.key(ROUTE), MessageId::new(2));

    // Assert
    assert_eq!(purged, Ok(true));
    assert_eq!(shown_dead_letters(&bench), 2);
}

#[test]
fn should_keep_dead_letters_in_view_while_another_queue_changes() {
    // Arrange
    let (bench, client) = restarted_with_dead_letters(3);

    // Act
    bench.call(&client, ENQUEUE, encode_queue_send(OTHER, b"x"));

    // Assert
    assert_eq!(shown_dead_letters(&bench), 3);
}

/// One dead letter in view, and `unread` more in a queue that was loaded just
/// now.
fn with_unread_dead_letters(unread: usize) -> Bench {
    let store = store_with_dead_letters(1);
    add_dead_letters(&store, OTHER, unread);
    let bench = Bench::on(store);
    let client = bench.client(3);
    bench.call(&client, RESERVE, encode_queue_reserve(ROUTE, 30, 1));
    assert_eq!(shown_dead_letters(&bench), 1);
    bench.call(&client, RESERVE, encode_queue_reserve(OTHER, 30, 1));
    bench
}

fn shown_in(bench: &Bench, resource: &str) -> usize {
    bench
        .read_model
        .queue_dead_letters(Some("acme"))
        .iter()
        .filter(|letter| letter.resource == resource)
        .count()
}

#[test]
fn should_hide_a_purged_dead_letter_while_others_are_unread() {
    // Arrange
    let bench = with_unread_dead_letters(5_000);
    let key = bench.key(ROUTE);

    // Act
    let purged = bench.sink.purge_dead_letter(&key, MessageId::new(1));
    refresh(&bench);

    // Assert
    assert_eq!(purged, Ok(true));
    assert_eq!(shown_in(&bench, &key.resource), 0);
}

#[test]
fn should_show_the_dead_letters_that_are_read_while_others_are_unread() {
    // Arrange
    let bench = with_unread_dead_letters(5_000);

    // Act
    let shown = shown_dead_letters(&bench);

    // Assert
    assert!((2..5_001).contains(&shown), "{shown} of 5,001");
}

#[test]
fn should_show_every_dead_letter_when_all_are_read() {
    // Arrange
    let bench = with_unread_dead_letters(5_000);

    // Act
    for _ in 0..3 {
        bench.sink.refresh_admin_snapshot_if_dirty();
    }

    // Assert
    assert_eq!(shown_dead_letters(&bench), 5_001);
}

/// Load a queue with three dead letters while the first read of one fails.
/// Returns how many are shown after several refreshes in a row.
fn first_read_fails() -> (Bench, usize, Duration) {
    let bench = Bench::on(store_with_dead_letters(3));
    let client = bench.client(3);
    bench.call(&client, RESERVE, encode_queue_reserve(ROUTE, 30, 1));
    let read_model = bench.read_model.clone();
    let (shown, elapsed) = bench
        .sink
        .inspect_family_for_tests(bench.family, move |state| {
            crate::domain::QueueActor::fail_next_record_load_for_tests();
            let started = Instant::now();
            for _ in 0..3 {
                state.mark_admin_snapshot_dirty();
                state.refresh_admin_snapshot_if_dirty();
            }
            (
                read_model.queue_dead_letters(Some("acme")).len(),
                started.elapsed(),
            )
        });
    (bench, shown, elapsed)
}

#[test]
fn should_wait_before_reading_a_dead_letter_again_after_a_failed_read() {
    // Arrange
    let retry_interval = crate::domain::sink::model::QUEUE_LOAD_RETRY_INTERVAL;

    // Act
    let (_bench, shown, elapsed) = first_read_fails();

    // Assert
    assert!(
        shown == 2 || elapsed >= retry_interval,
        "{shown} shown after {elapsed:?}"
    );
}

#[test]
fn should_show_a_dead_letter_when_a_later_read_succeeds() {
    // Arrange
    let (bench, shown, _) = first_read_fails();
    assert!(shown < 3, "the first read fails");

    // Act
    let deadline = Instant::now() + Duration::from_secs(10);
    while shown_dead_letters(&bench) < 3 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
    }

    // Assert
    assert_eq!(shown_dead_letters(&bench), 3);
}
