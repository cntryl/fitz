//! A COMMIT that waits for storage memory while the family keeps working.

use super::broker::Broker;
use super::storage_pressure::{fill_until_refused, memory_limited_engine};
use super::*;
use crate::domain::store::inject_admission;
use fitz_storage::testkit::held_memory::HeldMemory;

const READER: &str = "kv://acme/app/reader";
const WRITER: &str = "kv://acme/app/writer";

/// A broker whose storage memory is held by an open scan in family 1, a COMMIT
/// from session 8 that waits for it, and an idle reader.
struct Waiting {
    broker: Broker,
    reader: u64,
    writer: u64,
    scan: Option<HeldMemory>,
    engine: std::sync::Weak<cntryl_midge::Engine>,
    _directory: tempfile::TempDir,
}

impl Waiting {
    fn new() -> Self {
        Self::for_up_to(Duration::from_secs(60))
    }

    fn for_up_to(admission_limit: Duration) -> Self {
        let directory = tempfile::tempdir().expect("directory");
        let engine = memory_limited_engine(directory.path());
        let mut broker = Broker::with_store(engine.clone(), &[1, 2], |sink| sink);
        broker
            .sink
            .run_on_family_for_tests(RouteFamily::new(1), move |runtime| {
                runtime.core.admission_limit = admission_limit;
                runtime.core.stop_limit = Duration::from_millis(500);
            });
        let reader = broker.begin(1, 7, READER, 0);
        let scan = HeldMemory::of_family(&engine, 1);
        assert!(
            fill_until_refused(&engine, Duration::from_millis(500)),
            "the open scan must hold enough memory"
        );
        let writer = broker.begin(1, 8, WRITER, 1);
        broker
            .put(1, 8, writer, WRITER, (b"key", b"value"))
            .expect("PUT");
        broker.send(1, 8, 101, encode_kv_commit(writer, WRITER, 0));
        wait_until_waiting(&broker, 1);
        Self {
            broker,
            reader,
            writer,
            scan: Some(scan),
            engine: Arc::downgrade(&engine),
            _directory: directory,
        }
    }

    fn waiting(&self) -> usize {
        waiting(&self.broker)
    }

    fn free_memory(&mut self) {
        drop(self.scan.take());
    }

    /// What the writer's key holds after the scan has freed the memory.
    fn stored_value(&mut self) -> Option<Bytes> {
        self.free_memory();
        let check = self.broker.begin(1, 9, WRITER, 0);
        self.broker.get(1, 9, check, WRITER, b"key")
    }
}

/// COMMITs that wait in family 1. This request overtakes those of clients.
fn waiting(broker: &Broker) -> usize {
    broker
        .sink
        .run_on_family_for_tests(RouteFamily::new(1), |runtime| {
            runtime.core.open_commits.len()
        })
}

/// Give the family time to handle the COMMITs that were just sent.
fn wait_until_waiting(broker: &Broker, commits: usize) -> usize {
    let deadline = Instant::now() + Duration::from_secs(20);
    while waiting(broker) != commits && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    waiting(broker)
}

#[test]
fn should_commit_once_a_scan_releases_the_memory_the_commit_waits_for() {
    // Arrange
    let mut waiting = Waiting::new();
    waiting.broker.maintained = true;

    // Act
    let sent = Instant::now();
    let rolled_back = waiting.broker.rollback(1, 7, waiting.reader, READER);
    let rollback_wait = sent.elapsed();
    waiting.free_memory();
    let commit = waiting.broker.receive(1, 8);

    // Assert
    assert!(rolled_back.is_ok(), "{rolled_back:?}");
    assert!(
        rollback_wait < Duration::from_secs(5),
        "ROLLBACK waited {rollback_wait:?} behind the COMMIT"
    );
    assert!(commit.is_ok(), "{commit:?}");
}

#[test]
fn should_serve_other_requests_while_a_commit_waits() {
    // Arrange
    let mut waiting = Waiting::new();

    // Act
    let started = Instant::now();
    let read = waiting.broker.get(1, 7, waiting.reader, READER, b"missing");
    let repeated = waiting.broker.rollback(1, 8, waiting.writer, WRITER);
    let served_in = started.elapsed();

    // Assert
    assert_eq!(read, None);
    assert_eq!(repeated.map_err(|(code, _)| code), Err(1050));
    assert!(served_in < Duration::from_secs(5), "took {served_in:?}");
}

#[test]
fn should_keep_the_write_lock_while_a_commit_waits() {
    // Arrange
    let mut waiting = Waiting::new();

    // Act
    let competing = waiting.broker.try_begin(1, 9, WRITER, 1);
    let dropped = waiting.broker.drop_scope(1, 9, "kv://acme/*");
    let listed = waiting.broker.read_model.kv_transactions(None).len();

    // Assert
    assert_eq!(competing.map_err(|(code, _)| code), Err(1053));
    assert_eq!(dropped.map_err(|(code, _)| code), Err(1053));
    assert_eq!(listed, 2);
}

#[test]
fn should_reject_a_restore_of_a_resource_whose_commit_waits() {
    // Arrange
    let mut waiting = Waiting::new();
    let sink = &waiting.broker.sink;

    // Act
    let restored = sink.restore_kv_snapshot(super::late_commit::empty_snapshot(WRITER));
    waiting.free_memory();
    waiting.broker.maintained = true;
    let commit = waiting.broker.receive(1, 8);

    // Assert: storage is full too, but that is not the reason.
    let reason = restored.expect_err("a rejected restore");
    assert!(reason.contains("locked by an open transaction"), "{reason}");
    assert!(commit.is_ok(), "{commit:?}");
}

#[test]
fn should_answer_aborted_when_no_memory_is_freed_in_time() {
    // Arrange
    let mut waiting = Waiting::for_up_to(Duration::from_secs(1));

    // Act
    let commit = waiting.broker.receive(1, 8);
    let next_writer = waiting.broker.try_begin(1, 9, WRITER, 1);
    let stored = waiting.stored_value();

    // Assert
    assert_eq!(commit.map_err(|(code, _)| code), Err(1057));
    assert!(next_writer.is_ok(), "{next_writer:?}");
    assert_eq!(stored, None);
}

#[test]
fn should_not_expire_a_transaction_whose_commit_waits() {
    // Arrange
    let mut waiting = Waiting::new();
    let family = RouteFamily::new(1);
    waiting
        .broker
        .sink
        .run_on_family_for_tests(family, |runtime| {
            runtime.core.idle_transaction_ttl = Duration::ZERO;
        });
    waiting.broker.overdue = Duration::MAX;

    // Act: first a competing BEGIN, then maintenance, which ends the reader.
    let competing = waiting.broker.try_begin(1, 9, WRITER, 1);
    waiting.free_memory();
    waiting.broker.maintained = true;
    let commit = waiting.broker.receive(1, 8);

    // Assert
    assert_eq!(competing.map_err(|(code, _)| code), Err(1053));
    assert!(commit.is_ok(), "{commit:?}");
}

#[test]
fn should_answer_a_commit_without_writes_while_another_commit_waits() {
    // Arrange
    let mut waiting = Waiting::new();
    let other = waiting.broker.begin(1, 9, READER, 0);

    // Act
    let commit = waiting.broker.commit(1, 9, other, READER);

    // Assert
    assert!(commit.is_ok(), "{commit:?}");
    assert_eq!(waiting.waiting(), 1);
}

#[test]
fn should_answer_every_waiting_commit_when_their_time_limit_has_passed() {
    // Arrange
    let mut waiting = Waiting::for_up_to(Duration::from_secs(1));
    let sessions = 20..40_u64;
    for session in sessions.clone() {
        let route = format!("kv://acme/app/writer-{session}");
        let tx = waiting.broker.begin(1, session, &route, 1);
        waiting
            .broker
            .put(1, session, tx, &route, (b"key", b"value"))
            .expect("PUT");
        waiting
            .broker
            .send(1, session, 101, encode_kv_commit(tx, &route, 0));
    }

    // Act
    let first = waiting.broker.receive(1, 8);
    let others: Vec<_> = sessions
        .map(|session| waiting.broker.receive(1, session))
        .collect();

    // Assert
    assert_eq!(first.map_err(|(code, _)| code), Err(1057));
    for answer in others {
        assert_eq!(answer.map_err(|(code, _)| code), Err(1057));
    }
}

#[test]
fn should_spend_most_time_on_requests_while_a_commit_waits() {
    // Arrange
    let mut waiting = Waiting::new();

    // Act
    let started = Instant::now();
    for _ in 0..200 {
        waiting.broker.get(1, 7, waiting.reader, READER, b"missing");
    }
    let served_in = started.elapsed();

    // Assert: none of them waits for storage.
    assert!(served_in < Duration::from_secs(5), "took {served_in:?}");
    assert_eq!(waiting.waiting(), 1);
}

#[test]
fn should_answer_a_waiting_commit_once_when_its_family_fails() {
    // Arrange
    let waiting = Waiting::new();

    // Act
    waiting
        .broker
        .sink
        .fail_family_for_tests(RouteFamily::new(1));
    let commit = waiting.broker.receive(1, 8);
    let second = waiting
        .broker
        .receive_within(1, 8, Duration::from_millis(50));

    // Assert
    assert_eq!(commit.map_err(|(code, _)| code), Err(1006));
    assert!(second.is_none());
    assert_eq!(waiting.broker.sink.active_transaction_count(), 0);
    assert!(waiting.broker.read_model.kv_transactions(None).is_empty());
}

#[test]
fn should_skip_the_reply_to_a_waiting_commit_when_the_session_ends_before_family_failure() {
    // Arrange
    let waiting = Waiting::new();
    waiting.broker.end_session(1, 8);

    // Act
    waiting
        .broker
        .sink
        .fail_family_for_tests(RouteFamily::new(1));

    // Assert
    assert!(waiting
        .broker
        .receive_within(1, 8, Duration::from_millis(50))
        .is_none());
    assert_eq!(waiting.broker.sink.active_transaction_count(), 0);
}

#[test]
fn should_report_an_unknown_outcome_when_the_broker_stops_while_a_commit_waits() {
    // Arrange
    let waiting = Waiting::new();

    // Act
    waiting.broker.sink.stop();
    let commit = waiting.broker.receive(1, 8);

    // Assert
    assert_eq!(commit.map_err(|(code, _)| code), Err(1006));
}

#[test]
fn should_let_storage_close_when_the_broker_stops_while_a_commit_waits() {
    // Arrange
    let waiting = Waiting::new();
    let Waiting {
        broker,
        scan,
        engine,
        ..
    } = waiting;

    // Act
    broker.sink.stop();
    drop(broker);
    let still_in_use = engine.strong_count();

    // Assert: only the scan uses the engine, not the thread of the COMMIT.
    assert!(scan.is_some());
    assert_eq!(still_in_use, 1);
}

#[test]
fn should_answer_with_the_outcome_when_memory_is_freed_before_the_broker_stops() {
    // Arrange
    let mut waiting = Waiting::new();

    // Act
    waiting.free_memory();
    waiting.broker.sink.stop();
    let commit = waiting.broker.receive(1, 8);

    // Assert
    assert!(commit.is_ok(), "{commit:?}");
}

#[test]
fn should_keep_the_write_lock_when_the_session_of_a_waiting_commit_ends() {
    // Arrange
    let mut waiting = Waiting::new();

    // Act
    let cleaned = waiting.broker.disconnect(1, 8);
    let while_waiting = waiting.broker.try_begin(1, 9, WRITER, 1);
    waiting.free_memory();
    wait_until_waiting(&waiting.broker, 0);
    let next_writer = waiting.broker.begin(1, 9, WRITER, 1);
    let stored = waiting.broker.get(1, 9, next_writer, WRITER, b"key");

    // Assert: nobody can take back what storage has been given.
    assert_eq!(cleaned, Ok(()));
    assert_eq!(while_waiting.map_err(|(code, _)| code), Err(1053));
    assert_eq!(stored, Some(Bytes::from_static(b"value")));
}

#[test]
fn should_commit_every_waiting_transaction_once_memory_is_free() {
    // Arrange: more than the family has threads for, and one of 40 MiB.
    let mut waiting = Waiting::new();
    let sessions = 20..40_u64;
    for session in sessions.clone() {
        let route = format!("kv://acme/app/writer-{session}");
        let tx = waiting.broker.begin(1, session, &route, 1);
        let (rows, size) = if session == 20 {
            (5, 8 * 1024 * 1024)
        } else {
            (1, 1)
        };
        for key in 0..rows {
            waiting
                .broker
                .put(1, session, tx, &route, (&[key], &vec![7; size]))
                .expect("PUT");
        }
        waiting
            .broker
            .send(1, session, 101, encode_kv_commit(tx, &route, 0));
    }
    let open = wait_until_waiting(&waiting.broker, 21);

    // Act
    waiting.free_memory();
    let answers: Vec<_> = std::iter::once(8)
        .chain(sessions)
        .map(|session| waiting.broker.receive(1, session))
        .collect();

    // Assert
    assert_eq!(open, 21);
    assert!(answers.iter().all(Result::is_ok), "{answers:?}");
}

#[test]
fn should_commit_over_an_estimate_that_was_saved_after_the_transaction_read_it() {
    // Arrange
    let store =
        crate::domain::store::KvStore::new(crate::testkit::create_test_engine_with_cfs(vec![1]));
    let mut broker = Broker::with_store(store.clone(), &[1], |sink| sink);
    let family = RouteFamily::new(1);
    broker.write(1, 8, WRITER, b"old", b"value").expect("write");
    let tx = broker.begin(1, 8, WRITER, 1);
    broker
        .put(1, 8, tx, WRITER, (b"new", b"value"))
        .expect("PUT");
    let save_estimate = move |_, _| {
        let mut refresh = store.begin(1, crate::domain::TxMode::ReadWrite).unwrap();
        let estimate = crate::domain::inventory::KvInventoryEstimate {
            estimated_record_count: 1,
            estimated_storage_bytes: 8,
            coverage: crate::domain::inventory::KvEstimateCoverage::Complete,
        };
        let key = crate::domain::key_layout::inventory_metadata_key("acme", "app", "writer");
        let estimate = crate::domain::inventory::encode_estimate(estimate);
        refresh.put(key, estimate).unwrap();
        refresh
            .commit(fitz_storage::domains::WritePolicy::Sync)
            .unwrap();
        Ok(true)
    };
    broker.sink.run_on_family_for_tests(family, move |_| {
        // The COMMIT runs after this closure, and uses the hook up.
        std::mem::forget(inject_admission(Box::new(save_estimate)));
    });

    // Act
    let commit = broker.commit(1, 8, tx, WRITER);
    let listed = broker
        .sink
        .admin_inventory_resource(family, "acme", "app", "writer")
        .expect("admin read")
        .expect("entry");

    // Assert
    assert!(commit.is_ok(), "{commit:?}");
    assert_eq!(
        (listed.estimated_record_count, listed.estimate_complete),
        (2, true)
    );
}
