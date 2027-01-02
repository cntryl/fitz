//! The optional trace context row of an event.

use super::super::trace_contexts::TracedRealms;
use super::super::write_admission::inject_commit_outcomes;
use super::*;
use crate::domain::StreamDropScope;
use fitz_core::runtime::routing::RouteFamily;
use fitz_storage::domains::WritePolicy;
use fitz_storage::utils::storage_key::{domain_marker_encoder, DomainKeyspace};

/// `[string traceparent][string tracestate]`, opaque to the store.
const TRACE: &[u8] = b"\0\0\0\x0200\0\0\0\0";
const NOW: u64 = 1_700_000_000_000;
const NOW_LE: [u8; 8] = [0x00, 0x68, 0xe5, 0xcf, 0x8b, 0x01, 0x00, 0x00];

/// The resource page of the first event `job` in a family, committed at
/// [`NOW`], as Fitz 0.5.4 stores it.
fn page_0_5_4() -> Vec<u8> {
    [
        &[0x00, 0xea][..], // marker
        &[1, 0, 0, 0],     // records
        &[0; 8],           // area offset
        &[0; 8],           // realm offset
        &NOW_LE,           // created at
        &[0xff; 8],        // no expiry
        &[3, 0, 0, 0],     // body length
        &[0xff; 4],        // no metadata
        b"job",
    ]
    .concat()
}

struct Fixture {
    engine: Arc<cntryl_midge::Engine>,
    clock: Arc<TestStreamClock>,
}

impl Fixture {
    fn new() -> Self {
        Self {
            engine: create_test_engine_with_cfs(vec![1]),
            clock: Arc::new(TestStreamClock::new(NOW)),
        }
    }

    /// The store after a start of the broker.
    fn store(&self) -> StreamStore {
        let store = StreamStore::new(self.engine.clone()).with_clock_for_tests(self.clock.clone());
        store.ensure_layout_activation_for_family(1).unwrap();
        store
    }

    fn put(&self, key: Vec<u8>, value: Vec<u8>) {
        let mut txn = self
            .engine
            .begin_tx(1, cntryl_midge::TransactionMode::ReadWrite)
            .unwrap();
        txn.put(key, value, None).unwrap();
        txn.commit(cntryl_midge::WriteOptions::strict()).unwrap();
    }

    /// The stored values of one kind of row in the realm `north`.
    fn rows(&self, kind: KeyPrefix) -> Vec<Vec<u8>> {
        let prefix = domain_marker_encoder("north", DomainKeyspace::Stream, kind as u8, 0);
        let query = cntryl_midge::Query::new().prefix(Bytes::from(prefix.into_vec()));
        self.engine
            .read_tx(1)
            .scan(&query)
            .unwrap()
            .map(|row| row.unwrap().1.to_vec())
            .collect()
    }
}

fn traced(indexes: &[usize]) -> Vec<EventTraceContext> {
    indexes
        .iter()
        .map(|&index| EventTraceContext {
            index,
            value: Bytes::from_static(TRACE),
        })
        .collect()
}

fn events(count: usize) -> Vec<EventPayload> {
    vec![single_event(b"job").remove(0); count]
}

fn params<'a>(
    resource: &'a str,
    offset: u64,
    events: &'a [EventPayload],
) -> CommitRecordsParams<'a> {
    CommitRecordsParams {
        family: 1,
        realm: "north",
        area: "orders",
        resource,
        expected_resource_next_offset: offset,
        events,
        ingest_metadata: None,
        mode: StreamWriteMode::Sync,
    }
}

fn fence(store: &StreamStore, resource: &str) -> DropFence {
    store
        .resource_drop_fence(1, "north", "orders", resource)
        .unwrap()
}

/// Commit `count` events, of which those at `traced_indexes` have [`TRACE`].
fn commit(
    store: &StreamStore,
    resource: &str,
    offset: u64,
    count: usize,
    traced_indexes: &[usize],
) {
    let events = events(count);
    store
        .commit_records_fenced(
            params(resource, offset, &events),
            &traced(traced_indexes),
            fence(store, resource),
        )
        .unwrap();
}

fn read(store: &StreamStore, resource: &str) -> Vec<StreamReadItem> {
    let params = ReadResourceParams {
        family: 1,
        realm: "north",
        area: "orders",
        resource,
        from_offset: 0,
        limit: 1_000,
        max_bytes: None,
    };
    store.read_resource(&params).unwrap().0
}

fn listed(store: &StreamStore, items: &[StreamReadItem]) -> Option<Bytes> {
    store.read_trace_contexts(1, items, 0, None)
}

/// The `trace_contexts` field when the items at `indexes` have [`TRACE`].
fn field(indexes: &[u32]) -> Bytes {
    let mut value = u32::try_from(indexes.len()).unwrap().to_be_bytes().to_vec();
    for index in indexes {
        value.extend_from_slice(&index.to_be_bytes());
        value.extend_from_slice(TRACE);
    }
    value.into()
}

#[test]
fn should_store_an_event_without_a_trace_context_as_before() {
    // Arrange
    let fixture = Fixture::new();
    let store = fixture.store();

    // Act
    commit(&store, "created", 0, 1, &[]);

    // Assert
    assert_eq!(fixture.rows(KeyPrefix::CompactResourcePage), [page_0_5_4()]);
    assert_eq!(fixture.rows(KeyPrefix::EventTraceContext).len(), 0);
}

#[test]
fn should_change_only_the_added_row_for_an_event_with_a_trace_context() {
    // Arrange
    let fixture = Fixture::new();
    let store = fixture.store();

    // Act
    commit(&store, "created", 0, 1, &[0]);

    // Assert
    assert_eq!(fixture.rows(KeyPrefix::CompactResourcePage), [page_0_5_4()]);
    assert_eq!(
        fixture.rows(KeyPrefix::EventTraceContext),
        [[&[1][..], &NOW_LE, TRACE].concat()]
    );
}

#[test]
fn should_read_an_event_that_an_older_broker_stored() {
    // Arrange
    let fixture = Fixture::new();
    let store = fixture.store();
    fixture.put(
        encode_compact_resource_page_key("north", "orders", "created", 0),
        page_0_5_4(),
    );

    // Act
    let items = read(&store, "created");

    // Assert
    assert_eq!(listed(&store, &items), None);
    let records = event_records(items);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].body, b"job"[..]);
    assert_eq!(records[0].created_at, NOW);
}

#[test]
fn should_keep_trace_contexts_across_a_restart() {
    // Arrange
    let fixture = Fixture::new();
    commit(&fixture.store(), "created", 0, 3, &[0, 2]);
    let restarted = fixture.store();

    // Act
    let items = read(&restarted, "created");

    // Assert
    assert_eq!(listed(&restarted, &items), Some(field(&[0, 2])));
}

#[test]
fn should_keep_trace_contexts_through_compaction() {
    // Arrange
    let fixture = Fixture::new();
    let store = fixture.store();
    // One bucket holds at most 8 fragments before it is compacted.
    for offset in 0..10 {
        commit(&store, "created", offset, 1, &[0]);
    }
    let compacted = drain_maintenance(&store, 1);

    // Act
    let items = read(&store, "created");

    // Assert
    assert!(compacted.buckets_compacted > 0);
    assert_eq!(
        listed(&store, &items),
        Some(field(&[0, 1, 2, 3, 4, 5, 6, 7, 8, 9]))
    );
}

#[test]
fn should_return_trace_contexts_from_an_area_read() {
    // Arrange
    let store = Fixture::new().store();
    commit(&store, "created", 0, 1, &[0]);
    commit(&store, "paid", 0, 2, &[1]);

    // Act
    let (items, _) = store.read_area(1, "north", "orders", 0, 10, None).unwrap();

    // Assert
    assert_eq!(listed(&store, &items), Some(field(&[0, 2])));
}

#[test]
fn should_return_trace_contexts_from_a_realm_read() {
    // Arrange
    let store = Fixture::new().store();
    commit(&store, "created", 0, 1, &[]);
    commit(&store, "paid", 0, 1, &[0]);

    // Act
    let (items, _) = store.read_realm(1, "north", 0, 10, None).unwrap();

    // Assert
    assert_eq!(listed(&store, &items), Some(field(&[1])));
}

#[test]
fn should_return_trace_contexts_from_a_global_read() {
    // Arrange
    let store = Fixture::new().store();
    commit(&store, "created", 0, 1, &[0]);
    commit(&store, "paid", 0, 1, &[0]);
    let params = ReadGlobalPostingParams {
        family: 1,
        from_offset: 0,
        limit: 10,
        max_bytes: None,
        area: Some("orders"),
        resource: Some("paid"),
    };

    // Act
    let (items, _) = store.read_global_posting(&params, None).unwrap();

    // Assert
    assert_eq!(event_records(items.clone()).len(), 1);
    assert_eq!(listed(&store, &items), Some(field(&[0])));
}

#[test]
fn should_store_the_trace_contexts_of_every_commit_in_a_group() {
    // Arrange
    let store = Fixture::new().store();
    let events = events(2);
    let trace_contexts = [traced(&[0]), traced(&[1])];
    let items: Vec<_> = ["created", "paid"]
        .into_iter()
        .zip(&trace_contexts)
        .map(|(resource, trace_contexts)| GroupCommitItem {
            params: params(resource, 0, &events),
            trace_contexts,
            drop_fence: fence(&store, resource),
        })
        .collect();

    // Act
    let results = store.commit_records_group(&items);

    // Assert
    assert!(results.iter().all(Result::is_ok));
    assert_eq!(listed(&store, &read(&store, "created")), Some(field(&[0])));
    assert_eq!(listed(&store, &read(&store, "paid")), Some(field(&[1])));
}

#[test]
fn should_keep_trace_contexts_when_only_the_group_is_too_large() {
    // Arrange
    let store = Fixture::new().store();
    let events = events(1);
    let trace_contexts = traced(&[0]);
    let items = ["created", "paid"].map(|resource| GroupCommitItem {
        params: params(resource, 0, &events),
        trace_contexts: &trace_contexts,
        drop_fence: fence(&store, resource),
    });
    let refusal = "transaction needs 9 WAL replay bytes; recovery replays at most 8 bytes";
    let refusal = cntryl_midge::MidgeError::resource_limit(
        cntryl_midge::ResourceLimitReason::TransactionTooLarge { bytes: 9, limit: 8 },
        refusal.to_string(),
    );
    let _outcomes = inject_commit_outcomes([Some(refusal)]);

    // Act
    let results = store.commit_records_group(&items);

    // Assert
    assert!(results.iter().all(Result::is_ok));
    assert_eq!(listed(&store, &read(&store, "created")), Some(field(&[0])));
    assert_eq!(listed(&store, &read(&store, "paid")), Some(field(&[0])));
}

/// Storage in cloud mode with a memory budget that allows 1 MiB for a transaction.
fn cloud_store_within_one_mib() -> (
    tempfile::TempDir,
    Arc<cntryl_midge::Engine>,
    Arc<StreamStore>,
) {
    let directory = tempfile::tempdir().unwrap();
    let options = cntryl_midge::OpenOptions::cloud_simulated(directory.path(), "stream", "size")
        .memory_budget(cntryl_midge::MemoryBudget::Bytes(16 * 1024 * 1024))
        .build()
        .unwrap();
    let engine = Arc::new(cntryl_midge::Engine::open(options).unwrap());
    engine.create_column_family("tenant_default").unwrap();
    let store = StreamDomainStorage::from(engine.clone()).into_store(
        StreamStorageLayout::PromotionFrontier,
        WritePolicy::CloudBuffered,
        WritePolicy::CloudBuffered,
        fitz_core::protocol::wire2::DEFAULT_MAX_MESSAGE_BYTES as usize,
    );
    store
        .ensure_layout_activation_for_existing_families()
        .unwrap();
    (directory, engine, store)
}

/// Commit 1,000 small events in cloud mode with a memory budget that allows 1 MiB
/// for a transaction. The first `traced` ones have a trace context of 1,000
/// bytes. Returns the numbers of stored events and trace contexts.
fn commit_within_one_mib(traced: usize) -> (usize, u64) {
    let (_directory, engine, store) = cloud_store_within_one_mib();
    let shutdown_budget = std::time::Duration::from_mins(1);
    let events = vec![single_event(b"ten bytes.").remove(0); 1_000];
    let trace_contexts: Vec<_> = (0..traced)
        .map(|index| EventTraceContext {
            index,
            value: Bytes::from(vec![7; 1_000]),
        })
        .collect();

    store
        .commit_records_fenced(
            params("created", 0, &events),
            &trace_contexts,
            fence(&store, "created"),
        )
        .unwrap();

    let stored_events = event_records(read(&store, "created")).len();
    let prefix = domain_marker_encoder(
        "north",
        DomainKeyspace::Stream,
        KeyPrefix::EventTraceContext as u8,
        0,
    );
    let query = cntryl_midge::Query::new().prefix(Bytes::from(prefix.into_vec()));
    let stored_trace_contexts = engine.read_tx(1).count_scan(&query).unwrap();
    drop(store);
    fitz_storage::testkit::midge::shutdown_test_engine_with_timeout(engine, shutdown_budget);
    (stored_events, stored_trace_contexts)
}

#[test]
fn should_commit_events_whose_trace_contexts_are_too_large_for_storage() {
    // Arrange
    let trace_contexts = 1_000;

    // Act
    let stored = commit_within_one_mib(trace_contexts);

    // Assert
    assert_eq!(stored, (1_000, 0));
}

#[test]
fn should_keep_trace_contexts_that_are_small_enough_for_storage() {
    // Arrange
    let trace_contexts = 10;

    // Act
    let stored = commit_within_one_mib(trace_contexts);

    // Assert
    assert_eq!(stored, (1_000, 10));
}

#[test]
fn should_not_list_the_trace_context_of_a_filtered_event() {
    // Arrange
    let store = Fixture::new().store();
    let events = [
        single_event_with_discriminator(b"job", "other").remove(0),
        single_event_with_discriminator(b"job", "match").remove(0),
    ];
    store
        .commit_records_fenced(
            params("created", 0, &events),
            &traced(&[0, 1]),
            fence(&store, "created"),
        )
        .unwrap();
    let filter = StreamFilterSet {
        clauses: vec![StreamFilterClause::Equals("match".to_string())],
    };
    let params = ReadResourceParams {
        family: 1,
        realm: "north",
        area: "orders",
        resource: "created",
        from_offset: 0,
        limit: 10,
        max_bytes: None,
    };

    // Act
    let (items, _) = store
        .read_resource_with_filter(&params, Some(&filter))
        .unwrap();

    // Assert
    assert_eq!(items.len(), 2);
    assert_eq!(listed(&store, &items), Some(field(&[1])));
}

fn rows_after_drop(selector: &str) -> usize {
    let fixture = Fixture::new();
    let store = fixture.store();
    commit(&store, "created", 0, 1, &[0]);
    let scope = StreamDropScope::parse(RouteFamily::new(1), selector).unwrap();
    store.drop_scope(&scope, StreamWriteMode::Sync).unwrap();
    fixture.rows(KeyPrefix::EventTraceContext).len()
}

#[test]
fn should_delete_trace_contexts_with_a_dropped_resource() {
    assert_eq!(rows_after_drop("stream://north/orders/created"), 0);
}

#[test]
fn should_delete_trace_contexts_with_a_dropped_area() {
    assert_eq!(rows_after_drop("stream://north/orders/*"), 0);
}

#[test]
fn should_delete_trace_contexts_with_a_dropped_realm() {
    assert_eq!(rows_after_drop("stream://north/*"), 0);
}

#[test]
fn should_return_the_first_trace_context_of_a_realm_that_had_none() {
    // Arrange
    let store = Fixture::new().store();
    commit(&store, "created", 0, 1, &[]);
    let before = listed(&store, &read(&store, "created"));
    commit(&store, "created", 1, 1, &[0]);

    // Act
    let after = listed(&store, &read(&store, "created"));

    // Assert
    assert_eq!(before, None);
    assert_eq!(after, Some(field(&[1])));
}

/// A READ that looked before a COMMIT can remember its result after it.
#[test]
fn should_not_forget_a_realm_with_trace_contexts() {
    // Arrange
    let realms = TracedRealms::default();
    realms.remember(1, "north", true);

    // Act
    realms.remember(1, "north", false);

    // Assert
    assert_eq!(realms.get(1, "north"), Some(true));
}

#[test]
fn should_keep_what_is_known_about_a_realm_to_its_family() {
    // Arrange
    let realms = TracedRealms::default();

    // Act
    realms.remember(1, "north", false);

    // Assert
    assert_eq!(realms.get(1, "north"), Some(false));
    assert_eq!(realms.get(2, "north"), None);
}

#[test]
fn should_not_return_the_trace_context_of_an_earlier_event_at_the_same_offset() {
    // Arrange
    let fixture = Fixture::new();
    let store = fixture.store();
    commit(&store, "created", 0, 1, &[]);
    let earlier = [&[1][..], &(NOW - 1).to_le_bytes(), TRACE].concat();
    fixture.put(
        encode_event_trace_context_key("north", "orders", "created", 0),
        earlier,
    );

    // Act
    let items = read(&store, "created");

    // Assert
    assert_eq!(items.len(), 1);
    assert_eq!(listed(&store, &items), None);
}

#[test]
fn should_read_an_event_whose_trace_context_row_is_unreadable() {
    // Arrange
    let fixture = Fixture::new();
    let store = fixture.store();
    commit(&store, "created", 0, 1, &[]);
    fixture.put(
        encode_event_trace_context_key("north", "orders", "created", 0),
        vec![0xff],
    );
    let restarted = fixture.store();

    // Act
    let items = read(&restarted, "created");

    // Assert
    assert_eq!(items.len(), 1);
    assert_eq!(listed(&restarted, &items), None);
}

#[test]
fn should_leave_out_trace_contexts_that_exceed_the_requested_bytes() {
    // Arrange
    let store = Fixture::new().store();
    commit(&store, "created", 0, 2, &[0, 1]);
    let items = read(&store, "created");
    let data_len = 500;
    let room_for_one = 4 + 6 + 4 + 4 + TRACE.len();

    // Act
    let value = store.read_trace_contexts(1, &items, data_len, Some(data_len + room_for_one));

    // Assert
    assert_eq!(value, Some(field(&[0])));
}

#[test]
fn should_expire_a_trace_context_with_its_event() {
    // Arrange
    let fixture = Fixture::new();
    let store = StreamStore::with_config(
        fixture.engine.clone(),
        BatchLimits::default(),
        StreamTTL::with_seconds(1),
    );
    commit(&store, "created", 0, 1, &[0]);

    // Act
    // Storage counts the TTL of a row in real time.
    std::thread::sleep(std::time::Duration::from_millis(2_100));

    // Assert
    assert_eq!(fixture.rows(KeyPrefix::EventTraceContext).len(), 0);
}

/// Bytes that do not compress.
fn noise(len: usize) -> Bytes {
    let mut state = 7919_u64;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[0]
        })
        .collect()
}

#[test]
fn should_answer_that_a_batch_is_too_large_when_storage_refuses_its_size() {
    // Arrange
    let (_directory, engine, store) = cloud_store_within_one_mib();
    let event = EventPayload {
        body: noise(300_000),
        metadata: None,
        discriminator: None,
    };
    let too_many = vec![event; 4];

    // Act
    let refused = store
        .commit_records(params("created", 0, &too_many))
        .map(drop)
        .map_err(crate::domain::StreamClientError::from);
    let smaller = store.commit_records(params("created", 0, &too_many[..1]));

    // Assert
    let stored = event_records(read(&store, "created")).len();
    drop(store);
    fitz_storage::testkit::midge::shutdown_test_engine_with_timeout(
        engine,
        std::time::Duration::from_mins(1),
    );
    assert_eq!(
        refused.expect_err("too large").kind,
        crate::domain::protocol::StreamClientErrorKind::BadRequest
    );
    assert!(smaller.is_ok(), "{smaller:?}");
    assert_eq!(stored, 1);
}
