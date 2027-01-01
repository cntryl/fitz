//! Writes that storage refused or never got leave their queue open.

use super::super::client_bench::*;
use super::super::*;
use super::broker::*;
use crate::domain::actor::recovery_store::QueueStore;
use cntryl_midge::MidgeError;

/// Answers of a request that storage refuses and of its repetition.
fn after_refusal(error: MidgeError) -> [Answer<()>; 2] {
    let bench = Bench::new();
    let client = bench.client(2);
    let held = bench.lease(&client, "held");
    bench.sink.inspect_family_for_tests(bench.family, move |_| {
        QueueStore::fail_next_commit_for_tests(error);
    });
    [(); 2].map(|()| bench.complete(&client, &held))
}

#[test]
fn should_keep_a_queue_open_after_storage_refused_a_write() {
    // Arrange
    let refusals = [
        MidgeError::WriteConflict("row changed".into()),
        MidgeError::Aborted("transaction ended".into()),
        MidgeError::InvalidArgument("value too large".into()),
        cntryl_midge::MidgeError::resource_limit(
            cntryl_midge::ResourceLimitReason::TransactionTooLarge { bytes: 9, limit: 8 },
            "transaction too large".into(),
        ),
        MidgeError::NoSpace("disk is full".into()),
        MidgeError::Fenced("another writer took over".into()),
    ];

    // Act
    let answers = refusals.map(after_refusal);

    // Assert
    for answer in answers {
        assert_eq!(answer, [Err(UNKNOWN), Ok(())]);
    }
}

#[test]
fn should_close_a_queue_after_an_error_that_does_not_rule_out_the_write() {
    // Arrange
    let error = MidgeError::Internal("event loop is gone".into());

    // Act
    let answers = after_refusal(error);

    // Assert
    assert_eq!(answers, [Err(UNKNOWN), Err(BUSY)]);
}

const FIRST: &str = "queue://acme/jobs/a";
const SECOND: &str = "queue://acme/jobs/b";

/// The broker was started with a lower message limit, so a RESERVE has to move
/// the large message to the dead letters. In its queue the messages `ahead` come
/// before it. The second queue has the messages `second`.
fn bench_with_a_large_message(ahead: &[&str], second: &[&str]) -> (Bench, Client) {
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let earlier = Bench::on(store.clone());
    let producer = earlier.client(2);
    let large = "x".repeat(4_000);
    let first = [ahead, &[large.as_str()]].concat();
    for (route, bodies) in [(FIRST, first.as_slice()), (SECOND, second)] {
        for body in bodies {
            earlier.enqueue(&producer, route, body).expect("ENQUEUE");
        }
    }
    let bench = Bench::with_message_limit(store, 2_000);
    let client = bench.client(3);
    (bench, client)
}

fn refuse_next_commit(bench: &Bench) {
    bench.sink.inspect_family_for_tests(bench.family, |_| {
        QueueStore::fail_next_commit_for_tests(MidgeError::NoSpace("disk is full".into()));
    });
}

/// Reserve up to five messages of all queues.
fn reserve_five(bench: &Bench, client: &Client) -> Answer<Vec<Job>> {
    let request = encode_queue_reserve(ANY, 300, 5);
    jobs(&bench.call(client, RESERVE, request), true)
}

#[test]
fn should_not_call_a_queue_empty_when_storage_refuses_the_dead_letter() {
    // Arrange
    let selectors = [FIRST, ANY];

    // Act
    let answers = selectors.map(|selector| {
        let (bench, client) = bench_with_a_large_message(&[], &[]);
        refuse_next_commit(&bench);
        [(); 2].map(|()| bench.reserve(&client, selector))
    });

    // Assert
    for answer in answers {
        assert_eq!(answer, [Err(BUSY), Ok(Vec::new())]);
    }
}

/// Each further queue could hold up the family for as long as the first one.
#[test]
fn should_stop_a_wildcard_reserve_at_the_first_queue_whose_write_failed() {
    // Arrange
    let faults = [refuse_next_commit, Bench::delay_next_commit];

    // Act
    let answers = faults.map(|fault| {
        let (bench, client) = bench_with_a_large_message(&[], &["fresh"]);
        fault(&bench);
        [(); 2].map(|()| {
            let answer = bench.reserve(&client, ANY);
            answer.map(|jobs| bodies(&Ok(jobs)).join(" "))
        })
    });

    // Assert
    for answer in answers {
        assert_eq!(answer, [Err(BUSY), Ok("fresh".to_string())]);
    }
}

#[test]
fn should_answer_with_the_messages_that_were_taken_before_storage_refused_a_write() {
    // Arrange
    let (bench, client) = bench_with_a_large_message(&["taken"], &["not visited"]);
    refuse_next_commit(&bench);

    // Act
    let answers = [(); 2].map(|()| reserve_five(&bench, &client));

    // Assert
    assert_eq!(bodies(&answers[0]), ["taken"]);
    assert_eq!(bodies(&answers[1]), ["not visited"]);
}

#[test]
fn should_let_a_waiting_wildcard_reserve_go_on_behind_a_refused_queue() {
    // Arrange
    let (bench, client) = bench_with_a_large_message(&[], &["fresh"]);
    refuse_next_commit(&bench);
    bench.wait_for_job(&client, ANY, 300);

    // Act
    bench.sweep(1);

    // Assert
    let frames = client.frames();
    assert_eq!(frames.len(), 1);
    assert_eq!(bodies(&jobs(&frames[0], true)), ["fresh"]);
}

#[test]
fn should_defer_other_arrivals_after_a_waiting_reserve_meets_a_refused_write() {
    // Arrange
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let bench = Bench::with_message_limit(store, 2_000);
    let client = bench.client(2);
    let younger = bench.client(3);
    bench.wait_for_job(&client, ANY, 300);
    bench.wait_for_job(&younger, SECOND, 300);
    let arrivals = [
        (bench.key(FIRST), Bytes::from(vec![0; 4_000])),
        (bench.key(SECOND), Bytes::from_static(b"fresh")),
    ];
    bench
        .sink
        .inspect_family_for_tests(bench.family, move |state| {
            for (key, body) in arrivals {
                state
                    .with_actor(&key, |actor| {
                        actor.handle_send_unvalidated_for_tests(body, None)
                    })
                    .unwrap();
            }
            QueueStore::fail_next_commit_for_tests(MidgeError::NoSpace("disk is full".into()));
        });

    // Act
    bench.sweep(1);
    let first = client.frames();
    bench.sweep(1);

    // Assert
    assert!(first.is_empty());
    assert!(younger.frames().is_empty());
    assert_eq!(bench.sink.counts().dead_letters, 0);
    let frames = client.frames();
    assert_eq!(frames.len(), 1);
    assert_eq!(bodies(&jobs(&frames[0], true)), ["fresh"]);
}

#[test]
fn should_wake_the_next_waiter_after_a_rejected_counter_write() {
    // Arrange
    let bench = Bench::new();
    let clock = bench.install_clocked_actor(FIRST);
    let first = bench.client(2);
    let second = bench.client(3);
    bench.wait_for_job(&first, FIRST, 300);
    bench.wait_for_job(&second, ANY, 300);
    bench.sink.inspect_family_for_tests(bench.family, |_| {
        QueueStore::during_next_commit_for_tests(|| {
            QueueStore::fail_next_commit_for_tests(MidgeError::NoSpace("disk is full".into()));
        });
    });
    bench.enqueue(&bench.client(4), FIRST, "job").unwrap();
    bench.sink.inspect_family_for_tests(bench.family, |_| ());
    clock.advance(Duration::from_secs(2));

    // Act
    bench.sweep(1);

    // Assert
    assert_eq!(error_code(&first.frames()[0]), UNKNOWN);
    let frames = second.frames();
    assert_eq!(frames.len(), 1);
    assert_eq!(bodies(&jobs(&frames[0], true)), ["job"]);
}

#[test]
fn should_not_end_a_wait_with_an_empty_answer_after_storage_refused_the_dead_letter() {
    // Arrange
    let after_the_wait = Instant::now() + Duration::from_secs(600);

    // Act
    let answers = [FIRST, ANY].map(|selector| {
        let (bench, client) = bench_with_a_large_message(&[], &[]);
        // The queue can be tried again before the time is up.
        for _ in 0..5 {
            refuse_next_commit(&bench);
        }
        bench.wait_for_job(&client, selector, 300);
        bench.sink.sweep_runtime_state_at(after_the_wait);
        bench.sink.inspect_family_for_tests(bench.family, |_| ());
        client.frames().first().map(error_code)
    });

    // Assert
    assert_eq!(answers, [Some(BUSY); 2]);
}
