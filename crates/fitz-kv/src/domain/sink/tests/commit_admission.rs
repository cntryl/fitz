//! A COMMIT that waits for storage memory while the family keeps working.

use super::broker::{Answer, Broker};
use super::storage_pressure::{fill_until_refused, memory_limited_engine};
use super::*;
use crate::domain::store::{inject_admission, AdmissionHook};
use std::sync::atomic::{AtomicBool, Ordering};

const READER: &str = "kv://acme/app/reader";
const WRITER: &str = "kv://acme/app/writer";

/// A broker whose storage memory is held by an open reader in family 1, and a
/// COMMIT from session 8 that waits for it.
struct Waiting {
    broker: Broker,
    reader: u64,
    writer: u64,
    _directory: tempfile::TempDir,
}

impl Waiting {
    fn new() -> Self {
        let directory = tempfile::tempdir().expect("directory");
        let engine = memory_limited_engine(directory.path());
        let mut broker = Broker::with_store(engine.clone(), &[1, 2], |sink| sink);
        let reader = broker.begin(1, 7, READER, 0);
        assert!(
            fill_until_refused(&engine),
            "the open reader must hold enough memory"
        );
        let writer = broker.begin(1, 8, WRITER, 1);
        broker
            .put(1, 8, writer, WRITER, (b"key", b"value"))
            .expect("PUT");
        broker.send(1, 8, 101, encode_kv_commit(writer, WRITER, 0));
        wait_until_parked(&broker, 1);
        Self {
            broker,
            reader,
            writer,
            _directory: directory,
        }
    }

    /// Let the family give up on the COMMIT as it does after its time limit.
    fn reach_time_limit(&mut self) -> Answer {
        self.broker
            .sink
            .run_on_family_for_tests(RouteFamily::new(1), |runtime| {
                runtime.core.parked_commits.give_up_now_for_tests();
            });
        self.broker.maintained = true;
        self.broker.receive(1, 8)
    }

    fn parked(&self) -> usize {
        parked(&self.broker)
    }

    /// What the writer's key holds after the reader has freed the memory.
    fn stored_value(&mut self) -> Option<Bytes> {
        self.broker
            .rollback(1, 7, self.reader, READER)
            .expect("ROLLBACK");
        let check = self.broker.begin(1, 9, WRITER, 0);
        self.broker.get(1, 9, check, WRITER, b"key")
    }
}

/// COMMITs that wait in family 1. This request overtakes those of clients.
fn parked(broker: &Broker) -> usize {
    broker
        .sink
        .run_on_family_for_tests(RouteFamily::new(1), |runtime| {
            runtime.core.parked_commits.len()
        })
}

/// Give the family time to handle the COMMITs that were just sent.
fn wait_until_parked(broker: &Broker, commits: usize) -> usize {
    let deadline = Instant::now() + Duration::from_secs(20);
    while parked(broker) != commits && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    parked(broker)
}

#[test]
fn should_commit_once_a_reader_releases_the_memory_the_commit_waits_for() {
    // Arrange
    let mut waiting = Waiting::new();
    waiting.broker.maintained = true;

    // Act
    let sent = Instant::now();
    let rolled_back = waiting.broker.rollback(1, 7, waiting.reader, READER);
    let rollback_wait = sent.elapsed();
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
fn should_not_wait_for_memory_that_only_the_committing_transaction_holds() {
    // Arrange
    let directory = tempfile::tempdir().expect("directory");
    let engine = memory_limited_engine(directory.path());
    let mut broker = Broker::with_store(engine.clone(), &[1, 2], |sink| sink);
    let writer = broker.begin(1, 8, WRITER, 1);
    broker
        .put(1, 8, writer, WRITER, (b"key", b"value"))
        .expect("PUT");
    assert!(
        fill_until_refused(&engine),
        "the open writer must hold enough memory"
    );
    broker.maintained = true;

    // Act
    let sent = Instant::now();
    let commit = broker.commit(1, 8, writer, WRITER);
    let commit_wait = sent.elapsed();

    // Assert
    assert!(commit.is_ok(), "{commit:?}");
    assert!(
        commit_wait < Duration::from_secs(5),
        "COMMIT waited {commit_wait:?} for its own memory"
    );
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
    waiting
        .broker
        .rollback(1, 7, waiting.reader, READER)
        .expect("ROLLBACK");
    waiting.broker.maintained = true;
    let commit = waiting.broker.receive(1, 8);

    // Assert: storage is full too, but that is not the reason.
    let reason = restored.expect_err("a rejected restore");
    assert!(reason.contains("locked by an open transaction"), "{reason}");
    assert!(commit.is_ok(), "{commit:?}");
}

/// Storage without room for writes until the flag is cleared.
fn full_while(is_full: Arc<AtomicBool>) -> AdmissionHook {
    Box::new(move |_, _| {
        let still_full = is_full.load(Ordering::SeqCst);
        if still_full {
            std::mem::forget(inject_admission(full_while(is_full)));
        }
        Ok(!still_full)
    })
}

/// Storage that is too busy to answer in time looks full, so a COMMIT can wait
/// even with room to spare. Only another request or maintenance retries it.
#[test]
fn should_answer_a_commit_that_storage_was_too_busy_to_admit() {
    // Arrange
    let mut broker = Broker::new(&[1], |sink| sink);
    broker
        .sink
        .run_on_family_for_tests(RouteFamily::new(1), |_| {
            // The probe of the COMMIT, and that of the retry right after it.
            std::mem::forget(inject_admission(Box::new(|_, _| {
                std::mem::forget(inject_admission(Box::new(|_, _| Ok(false))));
                Ok(false)
            })));
        });

    // Act
    let written = broker.write(1, 8, WRITER, b"key", b"value");

    // Assert
    assert!(written.is_ok(), "{written:?}");
}

#[test]
fn should_commit_over_an_estimate_that_was_saved_while_the_commit_waited() {
    // Arrange
    let mut broker = Broker::new(&[1], |sink| sink);
    let family = RouteFamily::new(1);
    let listed = |broker: &Broker| {
        let resource = broker
            .sink
            .admin_inventory_resource(family, "acme", "app", "writer");
        let entry = resource.expect("admin read").expect("entry");
        (entry.estimated_record_count, entry.estimate_complete)
    };
    broker.write(1, 8, WRITER, b"old", b"value").expect("write");
    let tx = broker.begin(1, 8, WRITER, 1);
    broker
        .put(1, 8, tx, WRITER, (b"new", b"value"))
        .expect("PUT");
    let is_full = Arc::new(AtomicBool::new(true));
    let still_full = is_full.clone();
    broker.sink.run_on_family_for_tests(family, |_| {
        std::mem::forget(inject_admission(full_while(still_full)));
    });
    broker.send(1, 8, 101, encode_kv_commit(tx, WRITER, 0));
    let parked = wait_until_parked(&broker, 1);

    // Act
    let while_waiting = listed(&broker);
    is_full.store(false, Ordering::SeqCst);
    broker.maintained = true;
    let commit = broker.receive(1, 8);

    // Assert
    assert_eq!((parked, while_waiting), (1, (1, true)));
    assert!(commit.is_ok(), "{commit:?}");
    assert_eq!(listed(&broker), (2, true));
}

#[test]
fn should_answer_aborted_when_no_memory_is_freed_in_time() {
    // Arrange
    let mut waiting = Waiting::new();

    // Act
    let commit = waiting.reach_time_limit();
    let next_writer = waiting.broker.try_begin(1, 9, WRITER, 1);
    let stored = waiting.stored_value();

    // Assert
    assert_eq!(commit.map_err(|(code, _)| code), Err(1057));
    assert!(next_writer.is_ok(), "{next_writer:?}");
    assert_eq!(stored, None);
}

#[test]
fn should_discard_a_waiting_commit_when_its_session_disconnects() {
    // Arrange
    let mut waiting = Waiting::new();

    // Act
    let cleaned = waiting.broker.disconnect(1, 8);
    let next_writer = waiting.broker.try_begin(1, 9, WRITER, 1);
    let stored = waiting.stored_value();

    // Assert
    assert_eq!(cleaned, Ok(()));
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
    assert_eq!(waiting.parked(), 1);
}

#[test]
fn should_submit_waiting_commits_in_the_order_they_arrived() {
    // Arrange
    let mut waiting = Waiting::new();
    waiting
        .broker
        .call(1, 6, 109, encode_kv_subscribe("kv://acme/app/*"))
        .expect("SUBSCRIBE");
    let later = "kv://acme/app/a-later-writer";
    let tx = waiting.broker.begin(1, 9, later, 1);
    waiting
        .broker
        .put(1, 9, tx, later, (b"key", b"value"))
        .expect("PUT");
    waiting
        .broker
        .send(1, 9, 101, encode_kv_commit(tx, later, 0));

    // Act
    waiting
        .broker
        .rollback(1, 7, waiting.reader, READER)
        .expect("ROLLBACK");
    waiting.broker.maintained = true;
    let commits = [
        waiting.broker.receive(1, 8).is_ok(),
        waiting.broker.receive(1, 9).is_ok(),
    ];
    let committed = [(); 2].map(|()| {
        let notify = waiting.broker.receive_within(1, 6, Duration::from_secs(5));
        decode_kv_watch_delivery(&notify.expect("NOTIFY")).1
    });

    // Assert
    assert_eq!(commits, [true, true]);
    assert_eq!(committed, [WRITER, later]);
}

#[test]
fn should_answer_every_waiting_commit_when_their_time_limit_has_passed() {
    // Arrange
    let mut waiting = Waiting::new();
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
    let first = waiting.reach_time_limit();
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

    // Assert: asking storage for room takes 25 ms, so 200 times take 5 s.
    assert!(served_in < Duration::from_secs(5), "took {served_in:?}");
    assert_eq!(waiting.parked(), 1);
}

#[test]
fn should_refuse_to_wait_when_waiting_commits_use_all_memory_set_aside_for_them() {
    // Arrange
    let mut waiting = Waiting::new();
    let value = vec![7; 8 * 1024 * 1024];
    let mut send_large_commit = |session: u64| {
        let route = format!("kv://acme/app/large-{session}");
        let tx = waiting.broker.begin(1, session, &route, 1);
        for key in 0..5_u8 {
            waiting
                .broker
                .put(1, session, tx, &route, (&[key], &value))
                .expect("PUT");
        }
        waiting
            .broker
            .send(1, session, 101, encode_kv_commit(tx, &route, 0));
    };

    // Act
    send_large_commit(9);
    send_large_commit(10);
    let refused = waiting.broker.receive(1, 10);

    // Assert
    assert_eq!(refused.map_err(|(code, _)| code), Err(1057));
    assert_eq!(waiting.parked(), 2);
}

#[test]
fn should_let_a_commit_wait_that_wrote_one_large_key_many_times() {
    // Arrange
    let mut waiting = Waiting::new();
    let route = "kv://acme/app/overwritten";
    let tx = waiting.broker.begin(1, 9, route, 1);
    let value = vec![7; 8 * 1024 * 1024];
    for _ in 0..9 {
        waiting
            .broker
            .put(1, 9, tx, route, (b"key", &value))
            .expect("PUT");
    }

    // Act
    waiting
        .broker
        .send(1, 9, 101, encode_kv_commit(tx, route, 0));

    // Assert
    assert_eq!(wait_until_parked(&waiting.broker, 2), 2);
}

#[test]
fn should_abort_a_waiting_commit_when_its_family_fails() {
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
    assert_eq!(commit.map_err(|(code, _)| code), Err(1057));
    assert!(second.is_none());
    assert_eq!(waiting.broker.sink.active_transaction_count(), 0);
    assert!(waiting.broker.read_model.kv_transactions(None).is_empty());
}

#[test]
fn should_skip_the_parked_commit_reply_when_the_session_ends_before_family_failure() {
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
fn should_answer_a_waiting_commit_when_its_family_fails_while_committing_it() {
    // Arrange
    let mut waiting = Waiting::new();
    waiting
        .broker
        .sink
        .run_on_family_for_tests(RouteFamily::new(1), |_| {
            crate::domain::KvActor::panic_after_next_data_commit_for_tests();
        });

    // Act: the ROLLBACK frees the memory, and the retry after it panics.
    waiting
        .broker
        .rollback(1, 7, waiting.reader, READER)
        .expect("ROLLBACK");
    waiting.broker.maintained = true;
    let commit = waiting.broker.receive(1, 8);

    // Assert
    assert_eq!(commit.map_err(|(code, _)| code), Err(1006));
}

#[test]
fn should_abort_a_waiting_commit_when_the_broker_stops() {
    // Arrange
    let waiting = Waiting::new();

    // Act
    waiting.broker.sink.stop();
    let commit = waiting.broker.receive(1, 8);

    // Assert
    assert_eq!(commit.map_err(|(code, _)| code), Err(1057));
}

#[test]
fn should_let_other_families_write_after_a_family_with_open_transactions_fails() {
    // Arrange
    let mut waiting = Waiting::new();
    waiting
        .broker
        .sink
        .fail_family_for_tests(RouteFamily::new(1));
    waiting.broker.maintained = true;

    // Act
    let written = waiting.broker.write(2, 9, WRITER, b"key", b"value");

    // Assert
    assert!(written.is_ok(), "{written:?}");
}
