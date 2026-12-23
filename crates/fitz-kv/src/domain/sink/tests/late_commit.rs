//! A COMMIT whose storage answer timed out can still be applied later.

use super::broker::Broker;
use super::*;
use crate::domain::store::{inject_admission, KvStore};
use crate::domain::{KvDropScope, KvError};
use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions};
use std::sync::atomic::{AtomicBool, Ordering};

const ROUTE: &str = "kv://acme/app/counter";

/// An engine that gives up waiting for a commit long before it applies it.
fn impatient_engine(directory: &std::path::Path) -> Arc<Engine> {
    // Prepared with normal limits, which only the test itself must exceed.
    let mut prepared = Engine::open(OpenOptions::local(directory).build().unwrap()).unwrap();
    prepared.create_column_family("cf_1").unwrap();
    prepared.create_column_family("cf_2").unwrap();
    prepared.shutdown(Duration::from_secs(30)).unwrap();
    let options = OpenOptions::local(directory)
        .storage_io_timeout(Duration::from_millis(30))
        .runtime_response_timeout(Duration::from_millis(60))
        .build()
        .unwrap();
    Arc::new(Engine::open(options).unwrap())
}

/// Queues other storage work between admission and submission of one COMMIT.
struct Blocker {
    armed: Arc<AtomicBool>,
    running: Arc<parking_lot::Mutex<Option<std::thread::JoinHandle<()>>>>,
}

impl Blocker {
    fn attach(engine: &Arc<Engine>, store: KvStore) -> (Self, KvStore) {
        let armed = Arc::new(AtomicBool::new(false));
        let running = Arc::new(parking_lot::Mutex::new(None));
        let (observed, slot, engine) = (armed.clone(), running.clone(), engine.clone());
        let store = store.with_get_observer(Arc::new(move || {
            if !observed.swap(false, Ordering::SeqCst) {
                return;
            }
            let mut large = engine.begin_tx(2, TransactionMode::ReadWrite).unwrap();
            for index in 0..60_u32 {
                large
                    .put(index.to_be_bytes().to_vec(), vec![7; 1024 * 1024], None)
                    .unwrap();
            }
            let slot = slot.clone();
            std::mem::forget(inject_admission(Box::new(move |_, _| {
                *slot.lock() = Some(std::thread::spawn(move || {
                    let _ = large.commit(WriteOptions::sync());
                }));
                std::thread::sleep(Duration::from_millis(3));
                Ok(true)
            })));
        }));
        (Self { armed, running }, store)
    }

    /// The next GET prepares the hook that delays the COMMIT after it.
    fn arm(&self) {
        self.armed.store(true, Ordering::SeqCst);
    }

    fn finish(&self) {
        self.running.lock().take().unwrap().join().unwrap();
    }
}

#[test]
fn should_not_commit_over_a_write_whose_storage_answer_timed_out() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let engine = impatient_engine(directory.path());
    let (blocker, store) = Blocker::attach(&engine, KvStore::new(engine.clone()));
    let mut broker = Broker::with_store(store, &[1], |sink| sink);
    let first = broker.begin(1, 7, ROUTE, 1);
    broker.put(1, 7, first, ROUTE, (b"count", b"1")).unwrap();
    broker
        .put(1, 7, first, ROUTE, (b"first-writer", b"yes"))
        .unwrap();
    blocker.arm();
    broker.get(1, 7, first, ROUTE, b"count");
    let first_commit = broker.commit(1, 7, first, ROUTE);
    assert!(
        first_commit.is_err(),
        "the first COMMIT must time out for this test"
    );

    // Act
    let while_unsettled = broker.try_begin(1, 8, ROUTE, 1);
    blocker.finish();
    let settled_by = Instant::now() + Duration::from_secs(30);
    let second = loop {
        broker.sink.settle_unknown_writes();
        match broker.try_begin(1, 8, ROUTE, 1) {
            Ok(tx) => break tx,
            Err(refused) => assert!(Instant::now() < settled_by, "{refused:?}"),
        }
    };
    let second_read = broker.get(1, 8, second, ROUTE, b"count");

    // Assert
    assert_eq!(while_unsettled.map_err(|(code, _)| code), Err(1005));
    assert_eq!(second_read.as_deref(), Some(&b"1"[..]));
}

/// Leave one write to [`ROUTE`] with an unknown outcome.
fn broker_with_unsettled_write() -> Broker {
    let broker = Broker::new(&[1], |sink| sink);
    broker
        .sink
        .run_on_family_for_tests(RouteFamily::new(1), |runtime| {
            let scope = KvDropScope::parse(RouteFamily::new(1), ROUTE).unwrap();
            runtime.close_scope_if_unsettled(&KvError::Timeout("late".to_string()), scope);
        });
    broker
}

#[test]
fn should_refuse_writers_but_not_readers_while_a_write_is_unsettled() {
    // Arrange
    let mut broker = broker_with_unsettled_write();

    // Act
    let write = broker.try_begin(1, 7, ROUTE, 1);
    let dropped = broker.drop_scope(1, 7, "kv://acme/*");
    let read = broker.try_begin(1, 7, ROUTE, 0);
    let elsewhere = broker.write(1, 7, "kv://acme/app/other", b"key", b"value");

    // Assert
    assert_eq!(write.map_err(|(code, _)| code), Err(1005));
    assert_eq!(dropped.map_err(|(code, _)| code), Err(1005));
    assert!(read.is_ok(), "{read:?}");
    assert!(elsewhere.is_ok(), "{elsewhere:?}");
}

#[test]
fn should_accept_writers_again_after_storage_has_settled_the_write() {
    // Arrange
    let mut broker = broker_with_unsettled_write();

    // Act
    broker.sink.settle_unknown_writes();
    let write = broker.write(1, 7, ROUTE, b"key", b"value");
    let dropped = broker.drop_scope(1, 7, "kv://acme/*");

    // Assert
    assert!(write.is_ok(), "{write:?}");
    assert!(dropped.is_ok(), "{dropped:?}");
}

#[test]
fn should_reject_a_restore_over_an_unsettled_write() {
    // Arrange
    let mut broker = broker_with_unsettled_write();
    let artifact = || {
        let family = RouteFamily::new(1);
        let domain = crate::snapshot::SnapshotDomain::Kv;
        let selector = crate::snapshot::SnapshotSelector::new(domain, family, ROUTE).unwrap();
        let resource = crate::snapshot::SnapshotKvResource {
            route: ROUTE.to_string(),
            entries: Vec::new(),
        };
        crate::snapshot::SnapshotArtifact::from_kv_resources(&selector, vec![resource]).unwrap()
    };

    // Act
    let while_unsettled = broker.sink.restore_kv_snapshot(artifact());
    broker.sink.settle_unknown_writes();
    let after_settling = broker.sink.restore_kv_snapshot(artifact());

    // Assert
    assert!(while_unsettled.is_err());
    assert!(after_settling.is_ok(), "{after_settling:?}");
    assert!(broker.write(1, 7, ROUTE, b"key", b"value").is_ok());
}
