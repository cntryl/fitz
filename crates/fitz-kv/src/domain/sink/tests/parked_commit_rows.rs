//! A parked COMMIT stores exactly what a direct COMMIT stores.
//!
//! The same requests go to two resources. One COMMIT is parked and the other is
//! not. Each resource must then hold the rows of a plain map to which the
//! requests that the broker accepted were applied in order.

use super::broker::{encode_kv_fields, Broker};
use super::*;
use crate::domain::inventory::decode_estimate;
use crate::domain::key_layout;
use crate::domain::store::{inject_admission, KvStore};
use crate::domain::TxMode;
use cntryl_midge::__internal::simulation::{CrashDevice, Fault, FaultEffect, FaultError, FaultOp};
use proptest::prelude::*;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};

type Rows = BTreeMap<Vec<u8>, Vec<u8>>;

const KEYS: [&[u8]; 7] = [b"\x00", b"a", b"ab", b"b", b"ba", b"c", b"\xff"];
/// Sorts after all of [`KEYS`]. A range from an empty key to here covers a whole
/// resource.
const END: &[u8] = b"\xff\xff\xff\xff";
const LARGE: usize = 100 * 1024;
const MEMORY_POOL: usize = 4 * 1024 * 1024;

#[derive(Clone, Debug)]
enum Operation {
    Get(&'static [u8]),
    Put(&'static [u8], Vec<u8>),
    Insert(&'static [u8], Vec<u8>),
    Delete(&'static [u8]),
    DeleteRange(&'static [u8], &'static [u8]),
}

impl Operation {
    fn request(&self, tx: u64, route: &str) -> (u16, Bytes) {
        let route = route.as_bytes();
        match self {
            Self::Get(key) => (103, encode_kv_fields(tx, &[route, key])),
            Self::Put(key, value) => (104, encode_kv_fields(tx, &[route, key, value])),
            Self::Insert(key, value) => (105, encode_kv_fields(tx, &[route, key, value])),
            Self::Delete(key) => (106, encode_kv_fields(tx, &[route, key])),
            Self::DeleteRange(start, end) => (107, encode_kv_fields(tx, &[route, start, end])),
        }
    }

    /// The error that the broker answers without asking storage to write.
    fn own_error(&self, rows: &Rows) -> Option<u16> {
        match self {
            Self::Insert(key, _) if rows.contains_key(*key) => Some(1055),
            Self::DeleteRange(start, end) if start >= end => Some(1008),
            _ => None,
        }
    }

    fn apply(&self, rows: &mut Rows) {
        match self {
            Self::Get(_) => {}
            Self::Put(key, value) | Self::Insert(key, value) => {
                rows.insert(key.to_vec(), value.clone());
            }
            Self::Delete(key) => {
                rows.remove(*key);
            }
            Self::DeleteRange(start, end) => {
                rows.retain(|key, _| key.as_slice() < *start || key.as_slice() >= *end);
            }
        }
    }
}

/// One request, and whether storage has no room for a write when it arrives.
#[derive(Clone, Debug)]
struct Step {
    operation: Operation,
    is_full: bool,
}

/// Storage whose room for the writes of open transactions a test can use up.
enum Storage {
    /// It has nowhere to move them, and another transaction takes all memory.
    Memory(Arc<cntryl_midge::Engine>),
    /// It moves them to a disk that can be full.
    Disk {
        engine: Arc<cntryl_midge::Engine>,
        device: CrashDevice,
        _directory: tempfile::TempDir,
    },
}

impl Storage {
    fn memory() -> Self {
        let options =
            cntryl_midge::OpenOptions::in_memory().transaction_memory_pool_size(MEMORY_POOL);
        Self::Memory(open(options))
    }

    /// Writes stay in memory while they fit into `pool` bytes.
    fn disk(pool: usize) -> Self {
        let directory = tempfile::tempdir().expect("directory");
        let device = CrashDevice::new();
        let options = cntryl_midge::OpenOptions::local(directory.path())
            .filesystem_for_testing(Arc::new(device.fs()))
            .transaction_memory_pool_size(pool);
        Self::Disk {
            engine: open(options),
            device,
            _directory: directory,
        }
    }

    fn engine(&self) -> &Arc<cntryl_midge::Engine> {
        let (Self::Memory(engine) | Self::Disk { engine, .. }) = self;
        engine
    }

    /// Wait until earlier commits hold no memory. Midge may answer a commit
    /// before it releases that commit's memory, so the memory that looks full
    /// could get room again before the request arrives. Its runtime releases it
    /// before it takes the next message, such as this one.
    fn release_finished_commits(&self) {
        let limit = std::time::Duration::from_secs(60);
        let reached = self.engine().wait_for_write_stall_clear(1, limit);
        assert!(reached.expect("ask the storage runtime"), "no answer");
    }

    fn while_full<T>(&self, request: impl FnOnce() -> T) -> T {
        self.release_finished_commits();
        match self {
            Self::Memory(engine) => {
                let mode = cntryl_midge::TransactionMode::ReadWrite;
                let mut other = engine.begin_tx(2, mode).expect("begin other transaction");
                for size in
                    std::iter::successors(Some(MEMORY_POOL), |size| (*size > 0).then_some(size / 2))
                {
                    while other.put(b"key".to_vec(), vec![0; size], None).is_ok() {}
                }
                request()
            }
            Self::Disk { device, .. } => {
                let _ = device.inject(Fault {
                    op: FaultOp::Write,
                    path: "txn".to_string(),
                    nth: 1,
                    effect: FaultEffect::Before,
                    error: FaultError::NoSpace,
                });
                let answer = request();
                device.disarm_faults();
                answer
            }
        }
    }
}

fn open(options: cntryl_midge::OpenOptionsBuilder) -> Arc<cntryl_midge::Engine> {
    let engine = cntryl_midge::Engine::open(options.build().expect("options")).expect("engine");
    engine.create_column_family("cf_1").expect("family 1");
    engine.create_column_family("cf_2").expect("family 2");
    Arc::new(engine)
}

/// What storage holds for `kv://acme/app/{name}`: its rows, and whether the
/// COMMIT has told the admin view to count them again. The count itself follows
/// in another commit, which storage may refuse.
fn stored(store: &KvStore, name: &str) -> (Rows, bool) {
    let prefix = key_layout::realm_resource_prefix("acme", "app", name);
    let end = fitz_storage::utils::storage_key::prefix_range_end(&prefix);
    let tx = store.begin(1, TxMode::ReadOnly).expect("begin check");
    let rows = tx
        .scan(&prefix, prefix.clone(), end, 1_000, false)
        .expect("scan")
        .map(|row| row.expect("row"))
        .map(|(key, value)| (key[prefix.len()..].to_vec(), value.to_vec()))
        .collect();
    let estimate = tx.get(&key_layout::inventory_metadata_key("acme", "app", name));
    let estimate = estimate.expect("read estimate").expect("estimate");
    (rows, decode_estimate(&estimate).is_outdated())
}

/// Run the steps in one transaction and commit it. Return the rows that the
/// resource must have now, and how many requests storage refused.
fn run(
    storage: &Storage,
    broker: &mut Broker,
    name: &str,
    steps: &[Step],
    parks: bool,
) -> (Rows, usize) {
    let route = format!("kv://acme/app/{name}");
    let mut rows = Rows::new();
    for key in [&b"a"[..], b"b", b"c"] {
        broker.write(1, 8, &route, key, b"seed").expect("seed");
        rows.insert(key.to_vec(), b"seed".to_vec());
    }
    let tx = broker.begin(1, 8, &route, 1);
    let (mut has_writes, mut refused) = (false, 0);
    for Step { operation, is_full } in steps {
        let (message_type, payload) = operation.request(tx, &route);
        let call = || broker.call(1, 8, message_type, payload);
        let answer = if *is_full {
            storage.while_full(call)
        } else {
            call()
        };
        match (operation, answer) {
            (Operation::Get(key), answer) => {
                let answer = answer.expect("GET");
                let value = (answer[1] == 1).then(|| answer[6..].to_vec());
                assert_eq!(value.as_ref(), rows.get(*key), "{operation:?}");
            }
            (_, Ok(_)) => {
                assert_eq!(operation.own_error(&rows), None, "{operation:?}");
                operation.apply(&mut rows);
                has_writes = true;
            }
            (_, Err((code, _))) if operation.own_error(&rows).is_some() => {
                assert_eq!(operation.own_error(&rows), Some(code), "{operation:?}");
            }
            (_, Err(error)) => {
                assert!(is_full, "{operation:?} got {error:?}");
                refused += 1;
            }
        }
    }
    let was_parked = Arc::new(AtomicBool::new(false));
    // A transaction without writes never waits.
    if parks && has_writes {
        let was_parked = was_parked.clone();
        let family = RouteFamily::new(1);
        broker.sink.run_on_family_for_tests(family, move |_| {
            // The COMMIT runs after this closure, and uses the hook up.
            std::mem::forget(inject_admission(Box::new(move |_, _| {
                was_parked.store(true, Ordering::SeqCst);
                Ok(false)
            })));
        });
    }
    broker.maintained = true;
    broker.commit(1, 8, tx, &route).expect("COMMIT");
    broker.maintained = false;
    assert_eq!(was_parked.load(Ordering::SeqCst), parks && has_writes);
    (rows, refused)
}

/// Check both ways to commit, and return how many requests storage refused.
fn check(storage: &Storage, steps: &[Step]) -> usize {
    let store = KvStore::new(storage.engine().clone());
    let mut broker = Broker::with_store(store.clone(), &[1], |sink| sink);
    let (direct_rows, direct_refused) = run(storage, &mut broker, "direct", steps, false);
    let (parked_rows, parked_refused) = run(storage, &mut broker, "parked", steps, true);
    let (direct, parked) = (stored(&store, "direct"), stored(&store, "parked"));
    assert!(direct.0 == direct_rows, "direct: {steps:?}");
    assert!(parked.0 == parked_rows, "parked: {steps:?}");
    assert!(direct.1 && parked.1, "{steps:?}");
    assert_eq!(direct_refused, parked_refused, "{steps:?}");
    direct_refused
}

fn key() -> impl Strategy<Value = &'static [u8]> {
    prop::sample::select(&KEYS[..])
}

fn value() -> impl Strategy<Value = Vec<u8>> {
    let size = prop_oneof![4 => 0..20_usize, 1 => Just(LARGE)];
    (any::<u8>(), size).prop_map(|(byte, size)| vec![byte; size])
}

fn steps() -> impl Strategy<Value = Vec<Step>> {
    let start = prop_oneof![4 => key(), 1 => Just(&b""[..])];
    let end = prop_oneof![4 => key(), 1 => Just(END)];
    let operation = prop_oneof![
        2 => key().prop_map(Operation::Get),
        4 => (key(), value()).prop_map(|(key, value)| Operation::Put(key, value)),
        2 => (key(), value()).prop_map(|(key, value)| Operation::Insert(key, value)),
        2 => key().prop_map(Operation::Delete),
        // Many of these are empty, because their ends are in no order.
        4 => (start, end).prop_map(|(start, end)| Operation::DeleteRange(start, end)),
    ];
    let step = (operation, prop::bool::weighted(0.3))
        .prop_map(|(operation, is_full)| Step { operation, is_full });
    prop::collection::vec(step, 0..20)
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 64, ..ProptestConfig::default() })]

    #[test]
    fn should_store_the_rows_of_a_direct_commit_when_memory_is_full_at_times(steps in steps()) {
        check(&Storage::memory(), &steps);
    }

    #[test]
    fn should_store_the_rows_of_a_direct_commit_when_the_disk_is_full_at_times(
        steps in steps(),
        // Everything goes to disk, or only what does not fit into memory.
        pool in prop::sample::select(vec![1, 2 * 1024, 64 * 1024]),
    ) {
        // Arrange
        let storage = Storage::disk(pool);

        // Act
        let refused = check(&storage, &steps);

        // Assert: `check` compares the rows.
        prop_assert!(refused <= steps.iter().filter(|step| step.is_full).count());
    }
}

#[test]
fn should_store_the_rows_of_a_direct_commit_whichever_write_is_refused() {
    // Arrange
    let operations = [
        Operation::Put(b"ab", b"before a range".to_vec()),
        Operation::DeleteRange(b"", END),
        Operation::Put(b"a", b"after the range".to_vec()),
        Operation::Insert(b"b", vec![7; LARGE]),
        Operation::DeleteRange(b"a", b"b"),
        Operation::DeleteRange(b"ab", b"c"),
        Operation::Put(b"b", b"last".to_vec()),
        Operation::Delete(b"b"),
        Operation::Put(b"ba", b"kept".to_vec()),
        Operation::DeleteRange(b"c", END),
    ];

    // Act
    let refused: Vec<_> = (0..operations.len())
        .map(|full_at| {
            let steps: Vec<_> = operations
                .iter()
                .enumerate()
                .map(|(index, operation)| Step {
                    operation: operation.clone(),
                    is_full: index == full_at,
                })
                .collect();
            [Storage::memory(), Storage::disk(1)].map(|storage| check(&storage, &steps))
        })
        .collect();

    // Assert
    assert_eq!(refused, vec![[1, 1]; operations.len()]);
}

/// Requests of a run that failed once: one COMMIT saw three requests refused
/// and the other four.
#[test]
fn should_refuse_as_often_for_both_commits_in_a_recorded_run() {
    // Arrange
    let step = |operation, is_full| Step { operation, is_full };
    let steps = [
        step(Operation::DeleteRange(b"\x00", END), true),
        step(Operation::Get(b"\x00"), false),
        step(Operation::DeleteRange(b"ab", b"\x00"), false),
        step(Operation::Get(b"b"), false),
        step(Operation::Insert(b"ba", b"NN".to_vec()), false),
        step(Operation::DeleteRange(b"ab", b"b"), false),
        step(Operation::DeleteRange(b"c", END), true),
        step(Operation::Insert(b"c", vec![121; 14]), false),
        step(Operation::Put(b"\x00", vec![164; 15]), true),
        step(Operation::Put(b"c", vec![83; 19]), false),
        step(Operation::Insert(b"c", vec![128; 3]), false),
        step(Operation::DeleteRange(b"ab", b"b"), true),
    ];

    // Act
    let refused = check(&Storage::memory(), &steps);

    // Assert: `check` compares the rows and the refusals of both commits.
    assert_eq!(refused, 4);
}
