//! COMMITs of a family that has no place in storage left.

use super::super::state::KvFamilyState;
use super::broker::{Answer, Broker};
use super::cloud_commits::{broker, is_silent, send_save, Storage};
use super::*;
use cntryl_midge::__internal::simulation::{Schedule, SimulatedObjectStore};
use fitz_storage::domains::WritePolicy;

const FIRST: &str = "kv://acme/app/first";
const SECOND: &str = "kv://acme/app/second";
const THIRD: &str = "kv://acme/app/third";

fn configure(broker: &Broker, change: impl FnOnce(&mut KvFamilyState) + Send + 'static) {
    broker
        .sink
        .run_on_family_for_tests(RouteFamily::new(1), |runtime| change(runtime.core));
}

/// A family with one place, which the COMMIT of session 7 has taken.
fn full_family() -> (Broker, Storage) {
    let (mut broker, storage) = broker();
    configure(&broker, |core| core.open_commits.limit_places_for_tests(1));
    send_save(&mut broker, 7, FIRST, b"1");
    storage.wait_for_commit();
    (broker, storage)
}

fn code(answer: Answer) -> Result<(), u16> {
    answer.map(drop).map_err(|(code, _)| code)
}

/// More commits than storage accepts from all families, for a slow provider.
#[test]
fn should_commit_in_one_family_while_another_has_many_open_commits() {
    // Arrange
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let directory = tempfile::tempdir().unwrap();
    let options = cntryl_midge::OpenOptions::cloud_simulated(directory.path(), "kv", "places")
        .object_store_for_testing(Arc::new(objects.process()))
        .build()
        .unwrap();
    let engine = Arc::new(cntryl_midge::Engine::open(options).unwrap());
    engine.create_column_family("cf_1").unwrap();
    engine.create_column_family("cf_2").unwrap();
    let mut broker = Broker::with_store(engine, &[1, 2], |sink| {
        sink.with_write_policies(WritePolicy::CloudStrict, WritePolicy::CloudBuffered)
    });
    let in_flight_per_session = 64;
    let writes: Vec<_> = (0..1_100)
        .map(|index| {
            let session = 100 + index / in_flight_per_session;
            let route = format!("kv://acme/app/resource-{index}");
            let tx = broker.begin(1, session, &route, 1);
            broker.put(1, session, tx, &route, (b"key", b"1")).unwrap();
            (session, route, tx)
        })
        .collect();
    let other = broker.begin(2, 7, FIRST, 1);
    broker.put(2, 7, other, FIRST, (b"key", b"1")).unwrap();
    objects.delay_requests("", Duration::from_secs(5));

    // Act
    for (session, route, tx) in &writes {
        broker.send(1, *session, 101, encode_kv_commit(*tx, route, 1));
    }
    configure(&broker, |_| ());
    broker.begin(1, 9, THIRD, 0);
    let in_other_family = broker.commit(2, 7, other, FIRST);
    objects.delay_requests("", Duration::ZERO);
    let answers: Vec<_> = writes
        .iter()
        .map(|(session, ..)| code(broker.receive(1, *session)))
        .collect();

    // Assert
    assert_eq!(code(in_other_family), Ok(()));
    assert_eq!(answers, vec![Ok(()); writes.len()]);
}

#[test]
fn should_keep_the_limits_of_all_families_below_that_of_storage() {
    // Arrange
    let families = [1, 2, 7, 256, 896];

    // Act
    let places = families.map(super::super::open_commits::places_per_family);

    // Assert
    assert_eq!(places, [896, 448, 128, 3, 1]);
}

#[test]
fn should_give_the_next_free_place_to_the_commit_that_waits_longest() {
    // Arrange
    let (mut broker, storage) = full_family();
    send_save(&mut broker, 8, SECOND, b"2");
    send_save(&mut broker, 9, THIRD, b"3");
    let queued = is_silent(&broker, 8);

    // Act
    storage.release(1);
    let first = broker.receive(1, 7);
    storage.release(1);
    let second = broker.receive(1, 8);
    let third_waits = is_silent(&broker, 9);
    storage.release(1);
    let third = broker.receive(1, 9);

    // Assert
    assert!(queued);
    assert!(third_waits);
    assert_eq!([first, second, third].map(code), [Ok(()); 3]);
}

#[test]
fn should_let_a_begin_wait_for_a_commit_without_a_place() {
    // Arrange
    let (mut broker, storage) = full_family();
    send_save(&mut broker, 8, SECOND, b"2");

    // Act
    broker.send(1, 9, 100, encode_kv_begin(SECOND, 1));
    let waited = is_silent(&broker, 9);
    storage.release(2);
    let begun = broker
        .receive(1, 9)
        .map(|body| decode_kv_begin_tx_id(&body));
    let value = begun.map(|tx| broker.get(1, 9, tx, SECOND, b"key"));

    // Assert
    assert!(waited);
    assert_eq!(value, Ok(Some(Bytes::from_static(b"2"))));
}

#[test]
fn should_answer_a_read_only_commit_while_no_place_is_free() {
    // Arrange
    let (mut broker, storage) = full_family();
    send_save(&mut broker, 8, SECOND, b"2");
    let reader = broker.begin(1, 9, THIRD, 0);

    // Act
    let read = broker.call(1, 9, 101, encode_kv_commit(reader, THIRD, 1));
    let second_waits = is_silent(&broker, 8);
    storage.release(2);

    // Assert
    assert_eq!(code(read), Ok(()));
    assert!(second_waits);
}

#[test]
fn should_abort_a_commit_that_gets_no_place_in_time() {
    // Arrange
    let (mut broker, storage) = full_family();
    configure(&broker, |core| {
        core.admission_limit = Duration::from_millis(1);
    });

    // Act
    send_save(&mut broker, 8, SECOND, b"2");
    let commit = broker.receive(1, 8);
    let next = broker.begin(1, 9, SECOND, 1);
    let value = broker.get(1, 9, next, SECOND, b"key");
    storage.release(1);

    // Assert
    assert_eq!(code(commit), Err(1057));
    assert_eq!(value, None);
    assert_eq!(code(broker.receive(1, 7)), Ok(()));
}

#[test]
fn should_take_back_a_commit_without_a_place_when_its_session_ends() {
    // Arrange
    let (mut broker, storage) = full_family();
    send_save(&mut broker, 8, SECOND, b"2");
    broker.send(1, 9, 100, encode_kv_begin(SECOND, 1));
    let waited = is_silent(&broker, 9);

    // Act
    broker.end_session(1, 8);
    broker.disconnect(1, 8).unwrap();
    let begun = broker
        .receive(1, 9)
        .map(|body| decode_kv_begin_tx_id(&body));
    let value = begun.map(|tx| broker.get(1, 9, tx, SECOND, b"key"));
    let unanswered = is_silent(&broker, 8);
    storage.release(1);

    // Assert
    assert!(waited);
    assert_eq!(value, Ok(None));
    assert!(unanswered);
}

#[test]
fn should_abort_commits_without_a_place_when_the_broker_stops() {
    // Arrange
    let (mut broker, _storage) = full_family();
    configure(&broker, |core| core.stop_limit = Duration::ZERO);
    send_save(&mut broker, 8, SECOND, b"2");
    let queued = is_silent(&broker, 8);

    // Act
    broker.sink.stop();
    let answer = broker.receive(1, 8);

    // Assert
    assert!(queued);
    assert_eq!(code(answer), Err(1057));
}

#[test]
fn should_count_a_commit_until_storage_has_answered_it() {
    // Arrange
    let (mut broker, storage) = broker();
    configure(&broker, |core| {
        core.open_commits.limit_places_for_tests(1);
        core.admission_limit = Duration::from_millis(50);
        core.store = core.store.clone().with_answer_limit(Duration::ZERO);
    });
    send_save(&mut broker, 7, FIRST, b"1");
    // The family stops waiting before storage reports an answer. On a busy
    // machine, there is none yet.
    let given_up = code(broker.receive(1, 7));

    // Act
    send_save(&mut broker, 8, SECOND, b"2");
    let without_a_place = broker.receive(1, 8);
    storage.release(1);

    // Assert
    assert!(matches!(given_up, Ok(()) | Err(1006)), "{given_up:?}");
    assert_eq!(code(without_a_place), Err(1057));
}
