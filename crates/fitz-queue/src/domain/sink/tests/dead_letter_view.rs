//! The admin view of dead letters is kept up to date without reading all of
//! them again.

use super::client_bench::*;
use super::*;
use crate::domain::MessageId;

const OTHER: &str = "queue://acme/jobs/other";

fn store_with_dead_letters(dead_letters: usize) -> Arc<cntryl_midge::Engine> {
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let bench = Bench::on(store.clone());
    let key = bench.key(ROUTE);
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
    store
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

pub(super) fn shown_dead_letters(bench: &Bench) -> usize {
    bench.sink.refresh_admin_snapshot_if_dirty();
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
