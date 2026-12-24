//! Compaction keeps up with writes, and finds its work in bounded steps.

use super::*;
use crate::domain::store::maintenance_queue::{DISCOVERY_BUDGET, MAX_QUEUED_BUCKETS};

const MOST_FRAGMENTS: usize = 8;
const BUCKET_OFFSETS: usize = 64;

fn commit(store: &StreamStore, area: &str, resource: &str, offset: u64, events: &[EventPayload]) {
    store
        .commit_records(CommitRecordsParams {
            family: 1,
            realm: "acme",
            area,
            resource,
            expected_resource_next_offset: offset,
            events,
            ingest_metadata: None,
            mode: StreamWriteMode::Buffered,
        })
        .expect("commit events");
}

/// Run slices until nothing is left. Returns the most rows one slice read.
fn finish_maintenance(store: &StreamStore) -> usize {
    let mut most_rows = 0;
    for _ in 0..20_000 {
        if !store.has_pending_maintenance(1) {
            return most_rows;
        }
        let slice = store.run_maintenance(1).expect("run maintenance slice");
        most_rows = most_rows.max(slice.rows_examined);
    }
    panic!("maintenance did not finish");
}

fn most_fragments_in_a_bucket(store: &StreamStore) -> usize {
    let buckets = store.fragments_by_bucket_for_tests(1);
    buckets.into_values().max().unwrap_or(0)
}

/// Buckets still queued after each tick of `slices` maintenance slices.
fn backlog_after_ticks(
    ticks: u64,
    slices: usize,
    write: impl Fn(&StreamStore, u64),
) -> (StreamStore, Vec<usize>) {
    let store = StreamStore::new(create_test_engine_with_cfs(vec![1]));
    let backlog = (0..ticks)
        .map(|second| {
            write(&store, second);
            for _ in 0..slices {
                store.run_maintenance(1).expect("run maintenance slice");
            }
            store.queued_maintenance_buckets_for_tests(1)
        })
        .collect();
    (store, backlog)
}

#[test]
fn should_settle_when_one_resource_gets_a_steady_stream_of_events() {
    // Arrange
    const EVENTS_PER_TICK: u64 = 64;

    // Act
    let (_, backlog) = backlog_after_ticks(8, 24, |store, second| {
        for index in 0..EVENTS_PER_TICK {
            let offset = second * EVENTS_PER_TICK + index;
            commit(store, "orders", "42", offset, &single_event(b"x"));
        }
    });

    // Assert
    assert_eq!(backlog, [0; 8], "buckets waiting after each tick");
}

#[test]
fn should_settle_when_every_event_has_a_new_resource() {
    // Arrange
    let write = |store: &StreamStore, second: u64| {
        commit(store, "orders", &second.to_string(), 0, &single_event(b"x"));
    };

    // Act
    let (store, backlog) = backlog_after_ticks(240, 2, write);

    // Assert
    assert_eq!(backlog.last(), Some(&0));
    assert!(backlog.iter().all(|waiting| *waiting <= 4), "{backlog:?}");
    assert!(most_fragments_in_a_bucket(&store) <= 2 * MOST_FRAGMENTS);
}

#[test]
fn should_queue_only_shared_buckets_when_every_event_has_a_new_resource() {
    // Arrange
    let store = StreamStore::new(create_test_engine_with_cfs(vec![1]));

    // Act
    for index in 0..256 {
        commit(&store, "orders", &index.to_string(), 0, &single_event(b"x"));
    }

    // Assert
    let shared_buckets = 3 * 256 / BUCKET_OFFSETS;
    assert_eq!(
        store.queued_maintenance_buckets_for_tests(1),
        shared_buckets
    );
}

#[test]
fn should_compact_every_plane_of_single_event_history() {
    // Arrange
    let store = StreamStore::new(create_test_engine_with_cfs(vec![1]));
    finish_maintenance(&store);
    for offset in 0..256 {
        commit(&store, "orders", "42", offset, &single_event(b"x"));
    }

    // Act
    finish_maintenance(&store);

    // Assert
    let buckets = store.fragments_by_bucket_for_tests(1);
    assert_eq!(buckets.len(), 8 * 256 / BUCKET_OFFSETS);
    assert!(buckets.values().all(|fragments| *fragments == 1));
}

#[test]
fn should_leave_no_full_bucket_above_the_threshold_for_any_mix_of_batches() {
    // Arrange
    let store = StreamStore::new(create_test_engine_with_cfs(vec![1]));
    finish_maintenance(&store);
    let mut offsets = [0_u64; 6];
    let mut seed = 7_u64;

    // Act
    for step in 0..450 {
        seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        let pick = usize::try_from((seed >> 33) % 6).expect("small index");
        let size = usize::try_from([1, 1, 1, 2, 5, 70][(seed >> 41) as usize % 6]).expect("size");
        let area = ["orders", "billing"][pick % 2];
        let events = vec![single_event(b"x")[0].clone(); size];
        commit(
            &store,
            area,
            &format!("r{}", pick / 2),
            offsets[pick],
            &events,
        );
        offsets[pick] += size as u64;
        if step % 50 == 0 {
            finish_maintenance(&store);
        }
    }
    finish_maintenance(&store);

    // Assert
    // Only the last bucket of a scope is not full. It waits for the next step.
    let buckets = store.fragments_by_bucket_for_tests(1);
    let above = |limit| buckets.values().filter(|count| **count > limit).count();
    assert_eq!(above(2 * MOST_FRAGMENTS), 0);
    let unfinished_scopes = 6 + 2 + 1 + 1 + 3 + 2 + 3 + 6;
    assert!(above(MOST_FRAGMENTS) <= unfinished_scopes, "{buckets:?}");
}

#[test]
fn should_compact_the_postings_of_a_global_page_with_a_gap() {
    // Arrange
    let store = StreamStore::new(create_test_engine_with_cfs(vec![1]));
    finish_maintenance(&store);
    commit(&store, "orders", "42", 0, &single_event(b"x"));
    let skipped = store.reserve_global_range(1, 1).expect("reserve an offset");
    store
        .resolve_global_range(1, skipped.first_offset, skipped.first_offset + 1)
        .expect("leave a gap");
    for offset in 1..40 {
        commit(&store, "orders", "42", offset, &single_event(b"x"));
    }

    // Act
    finish_maintenance(&store);

    // Assert
    let crowded = store
        .fragments_by_bucket_for_tests(1)
        .into_iter()
        .filter(|(_, fragments)| *fragments > MOST_FRAGMENTS)
        .map(|(bucket, _)| crate::domain::storage::stream_key_suffix(&bucket)[0])
        .collect::<Vec<_>>();
    assert_eq!(crowded, [KeyPrefix::CompactGlobalPage as u8]);
}

#[test]
fn should_find_a_bucket_that_did_not_fit_in_the_queue() {
    // Arrange
    let store = StreamStore::new(create_test_engine_with_cfs(vec![1]));
    finish_maintenance(&store);
    for index in 0..=MAX_QUEUED_BUCKETS {
        let empty = encode_compact_resource_page_key("acme", "none", &index.to_string(), 0);
        store.queue_maintenance_key(1, &empty);
    }
    for offset in 0..9 {
        commit(&store, "orders", "42", offset, &single_event(b"x"));
    }
    let queued = store.queued_maintenance_buckets_for_tests(1);

    // Act
    finish_maintenance(&store);

    // Assert
    assert_eq!(queued, MAX_QUEUED_BUCKETS);
    assert_eq!(most_fragments_in_a_bucket(&store), 1);
}

#[test]
fn should_read_a_bounded_number_of_rows_per_slice_after_a_restart() {
    // Arrange
    let engine = create_test_engine_with_cfs(vec![1]);
    let before_restart = StreamStore::new(engine.clone());
    for offset in 0..320 {
        commit(&before_restart, "orders", "42", offset, &single_event(b"x"));
    }
    let restarted = StreamStore::new(engine);

    // Act
    let most_rows = finish_maintenance(&restarted);

    // Assert
    let history: usize = 8 * 320;
    assert!(
        most_rows <= DISCOVERY_BUDGET.rows + BUCKET_OFFSETS && most_rows < history,
        "{most_rows} rows in one slice"
    );
    assert_eq!(most_fragments_in_a_bucket(&restarted), 1);
    assert_eq!(restarted.maintenance_full_scan_count_for_tests(), 1);
}

#[test]
fn should_read_a_bounded_number_of_bytes_per_slice_after_a_restart() {
    // Arrange
    static BODY: [u8; 15 * 1024] = [7; 15 * 1024];
    let engine = create_test_engine_with_cfs(vec![1]);
    let before_restart = StreamStore::new(engine.clone());
    let event = single_event(&BODY);
    for offset in 0..256 {
        commit(&before_restart, "orders", "42", offset, &event);
    }
    let restarted = StreamStore::new(engine);

    // Act
    let first = restarted.run_maintenance(1).expect("first slice");

    // Assert
    let largest_bucket = BUCKET_OFFSETS * 16 * 1024;
    let largest_row = 16 * 1024;
    let most_bytes = DISCOVERY_BUDGET.bytes + largest_row + largest_bucket;
    assert!(256 * BODY.len() > most_bytes, "the history is larger");
    assert!(first.bytes_examined <= most_bytes);
    assert!(restarted.has_pending_maintenance(1));
}

/// Compact a bucket of nine fragments that `earlier_rows` other rows precede.
fn fragments_after_restart_behind(earlier_rows: usize) -> usize {
    let engine = create_test_engine_with_cfs(vec![1]);
    let before_restart = StreamStore::new(engine.clone());
    for offset in 0..9 {
        commit(&before_restart, "orders", "42", offset, &single_event(b"x"));
    }
    let mut rows = engine
        .begin_tx(1, cntryl_midge::TransactionMode::ReadWrite)
        .expect("begin earlier rows");
    for index in 0..earlier_rows {
        let key = encode_compact_resource_page_key("acme", "earlier", &index.to_string(), 0);
        rows.put(key, vec![0], None).expect("put earlier row");
    }
    rows.commit(cntryl_midge::WriteOptions::buffered())
        .expect("commit earlier rows");
    let restarted = StreamStore::new(engine);
    finish_maintenance(&restarted);
    most_fragments_in_a_bucket(&restarted)
}

#[test]
fn should_find_a_bucket_wherever_a_discovery_step_ends() {
    // Arrange
    // Six other planes of nine fragments each precede the bucket too, so the
    // first step ends inside its nine fragments for some of these counts.
    let earlier_rows = (DISCOVERY_BUDGET.rows - 72..=DISCOVERY_BUDGET.rows - 48).step_by(4);

    // Act
    let fragments = earlier_rows.map(fragments_after_restart_behind);

    // Assert
    assert_eq!(fragments.collect::<Vec<_>>(), [1; 7]);
}
