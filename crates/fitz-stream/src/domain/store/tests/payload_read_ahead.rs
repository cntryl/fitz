//! Reads of events whose payloads are stored outside their fragments.

use super::super::payload_read_ahead::{FAIL_NEXT_GROUP, PAYLOADS_READ};
use super::*;
use cntryl_midge::__internal::simulation::{Operation, Schedule, SimulatedObjectStore};
use fitz_storage::domains::WritePolicy;

const VIEWS: [View; 4] = [View::Resource, View::Area, View::Realm, View::Global];
const LARGE: usize = 32 * 1024;

#[derive(Clone, Copy, Debug)]
enum View {
    Resource,
    Area,
    Realm,
    Global,
}

impl View {
    fn read(
        self,
        store: &StreamStore,
        from_offset: u64,
        limit: u64,
        max_bytes: Option<usize>,
    ) -> Result<(Vec<Bytes>, bool), String> {
        let (items, cursor) = match self {
            Self::Resource => store.read_resource(&ReadResourceParams {
                family: 1,
                realm: "north",
                area: "orders",
                resource: "large",
                from_offset,
                limit,
                max_bytes,
            }),
            Self::Area => store.read_area(1, "north", "orders", from_offset, limit, max_bytes),
            Self::Realm => store.read_realm(1, "north", from_offset, limit, max_bytes),
            Self::Global => store.read_global(1, from_offset, limit, max_bytes, None),
        }?;
        let bodies = items
            .into_iter()
            .map(|item| match item {
                StreamReadItem::Event(record) => record.body,
                other => panic!("expected an event, got {other:?}"),
            })
            .collect();
        Ok((bodies, cursor.has_more))
    }
}

/// A body that does not compress, different for each event.
fn body(index: usize, len: usize) -> Bytes {
    let mut state = usize_to_u64_saturating(index) + 1;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[0]
        })
        .collect()
}

fn append(store: &StreamStore, bodies: &[Bytes], events_per_commit: usize) {
    let mut next = 0;
    for bodies in bodies.chunks(events_per_commit) {
        let events: Vec<_> = bodies
            .iter()
            .map(|body| EventPayload {
                body: body.clone(),
                metadata: None,
                discriminator: None,
            })
            .collect();
        store
            .commit_records(CommitRecordsParams {
                family: 1,
                realm: "north",
                area: "orders",
                resource: "large",
                expected_resource_next_offset: next,
                events: &events,
                ingest_metadata: None,
                mode: StreamWriteMode::Sync,
            })
            .expect("append events");
        next += usize_to_u64_saturating(events.len());
    }
}

/// A bucket with flushed events, which every reader opens with an empty cache.
struct ColdBucket(SimulatedObjectStore);

impl ColdBucket {
    fn with_events(events_per_commit: usize) -> Self {
        let bucket = Self(SimulatedObjectStore::versioned(Schedule::Eager));
        bucket.open(|engine, store| {
            let bodies: Vec<_> = (0..30).map(|index| body(index, LARGE - 200)).collect();
            append(store, &bodies, events_per_commit);
            let family = engine.get_column_family("tenant_default").unwrap();
            engine.flush_cf(&family).unwrap();
        });
        bucket
    }

    fn open(&self, run: impl FnOnce(&cntryl_midge::Engine, &StreamStore)) {
        let cache = tempfile::tempdir().unwrap();
        let options = cntryl_midge::OpenOptions::cloud_simulated(cache.path(), "stream", "ahead")
            .object_store_for_testing(Arc::new(self.0.process()))
            // Compaction reads the same tables at any time.
            .background_compaction_for_testing(false)
            .build()
            .unwrap();
        let budget = options.operation_timeout();
        let engine = Arc::new(cntryl_midge::Engine::open(options).unwrap());
        if engine.get_column_family("tenant_default").is_none() {
            engine.create_column_family("tenant_default").unwrap();
        }
        let store = StreamDomainStorage::from(engine.clone()).into_store(
            StreamStorageLayout::PromotionFrontier,
            WritePolicy::CloudBuffered,
            WritePolicy::CloudBuffered,
            fitz_core::protocol::wire2::DEFAULT_MAX_MESSAGE_BYTES as usize,
        );
        store
            .ensure_layout_activation_for_existing_families()
            .unwrap();
        run(&engine, &store);
        drop(store);
        crate::testkit::midge::shutdown_test_engine_with_timeout(engine, budget);
    }

    /// Requests for table data to read all events in pages of `page` events.
    fn table_requests(&self, view: View, page: u64) -> usize {
        let count = || {
            let trace = self.0.trace();
            trace
                .iter()
                .filter(|(id, _)| id.operation == Operation::RangeRead && id.key.contains("sst/"))
                .count()
        };
        let mut requests = 0;
        self.open(|_, store| {
            let before = count();
            for from in (0..30).step_by(usize::try_from(page).unwrap()) {
                let (bodies, _) = view.read(store, from, page, None).unwrap();
                assert_eq!(usize_to_u64_saturating(bodies.len()), page, "{view:?}");
            }
            requests = count() - before;
        });
        requests
    }
}

fn assert_fewer_requests_together(events_per_commit: usize, views: &[View]) {
    let bucket = ColdBucket::with_events(events_per_commit);
    for view in views {
        let single = bucket.table_requests(*view, 1);
        let together = bucket.table_requests(*view, 30);
        assert!(
            together * 3 < single,
            "{view:?}: together {together}, single {single}"
        );
    }
}

#[test]
fn should_return_every_event_once_when_pages_mix_small_and_large_payloads() {
    // Arrange
    let bodies: Vec<_> = (0..70)
        .map(|index| body(index, if index % 3 == 0 { 100 } else { LARGE }))
        .collect();
    for events_per_commit in [1, 7, 70] {
        let store = StreamStore::new(create_test_engine_with_cfs(vec![1]));
        append(&store, &bodies, events_per_commit);
        for (view, limit, max_bytes) in VIEWS.into_iter().flat_map(|view| {
            [(1, None), (9, None), (70, None), (70, Some(150_000))]
                .map(|(limit, max_bytes)| (view, limit, max_bytes))
        }) {
            // Act
            let mut read = Vec::new();
            loop {
                let from = usize_to_u64_saturating(read.len());
                let (page, has_more) = view.read(&store, from, limit, max_bytes).unwrap();
                assert!(!page.is_empty() && page.len() <= usize::try_from(limit).unwrap());
                read.extend(page);
                assert_eq!(has_more, read.len() < bodies.len(), "{view:?} {limit}");
                if !has_more {
                    break;
                }
            }

            // Assert
            assert!(read == bodies, "{view:?}, limit {limit}, {max_bytes:?}");
        }
    }
}

#[test]
fn should_fail_only_reads_that_reach_an_unreadable_payload() {
    // Arrange
    let bodies: Vec<_> = (0..20).map(|index| body(index, LARGE)).collect();
    for damaged in [None, Some(b"damaged".to_vec())] {
        let engine = create_test_engine_with_cfs(vec![1]);
        let store = StreamStore::new(engine.clone());
        append(&store, &bodies, 20);
        let mut txn = engine
            .begin_tx(1, cntryl_midge::TransactionMode::ReadWrite)
            .unwrap();
        let key = encode_payload_blob_key(12);
        match damaged {
            Some(value) => txn.put(key, value, None).unwrap(),
            None => txn.delete(key).unwrap(),
        }
        txn.commit(cntryl_midge::WriteOptions::strict()).unwrap();

        // Act
        let reads = VIEWS.map(|view| {
            (
                view.read(&store, 0, 12, None),
                view.read(&store, 0, 13, None),
                view.read(&store, 0, 20, Some(200_000)),
            )
        });

        // Assert
        for (before, reached, full) in reads {
            assert_eq!(before.unwrap().0.len(), 12);
            assert!(reached.unwrap_err().contains("ERR_STREAM_CORRUPT_BLOB"));
            assert_eq!(full.unwrap().0.len(), 6);
        }
    }
}

#[test]
fn should_read_payloads_on_their_own_when_reading_them_together_fails() {
    // Arrange
    let store = StreamStore::new(create_test_engine_with_cfs(vec![1]));
    let bodies: Vec<_> = (0..12).map(|index| body(index, LARGE)).collect();
    append(&store, &bodies, 12);
    for view in VIEWS {
        FAIL_NEXT_GROUP.set(true);

        // Act
        let read = view.read(&store, 0, 12, None);

        // Assert
        assert!(!FAIL_NEXT_GROUP.get(), "{view:?} read no group");
        assert!(read.unwrap().0 == bodies, "{view:?}");
    }
}

#[test]
fn should_use_fewer_cloud_requests_when_large_events_share_a_commit() {
    assert_fewer_requests_together(30, &VIEWS);
}

#[test]
fn should_use_fewer_cloud_requests_when_large_events_have_their_own_commits() {
    assert_fewer_requests_together(1, &VIEWS);
}

#[test]
fn should_load_few_payloads_beyond_the_end_of_a_page() {
    // Arrange
    let store = StreamStore::new(create_test_engine_with_cfs(vec![1]));
    let bodies: Vec<_> = (0..60).map(|index| body(index, LARGE)).collect();
    append(&store, &bodies, 60);
    for view in VIEWS {
        for (limit, max_bytes, returned, most_loaded) in [
            (3, None, 3, 3),
            (60, Some(100_000), 3, 6),
            (60, None, 31, 32),
        ] {
            PAYLOADS_READ.set(0);

            // Act
            let (page, _) = view.read(&store, 0, limit, max_bytes).unwrap();

            // Assert
            assert_eq!(page.len(), returned, "{view:?}");
            let loaded = PAYLOADS_READ.get();
            assert!(loaded <= most_loaded, "{view:?} loaded {loaded}");
        }
    }
}

#[test]
fn should_rarely_load_a_payload_twice_when_replaying_the_largest_events() {
    // Arrange
    let store = StreamStore::new(create_test_engine_with_cfs(vec![1]));
    let bodies: Vec<_> = (0..12).map(|index| body(index, 390 * 1024)).collect();
    append(&store, &bodies, 1);
    for view in VIEWS {
        PAYLOADS_READ.set(0);
        let mut returned = 0;

        // Act
        loop {
            let from = usize_to_u64_saturating(returned);
            let (page, has_more) = view.read(&store, from, 60, None).unwrap();
            returned += page.len();
            if !has_more {
                break;
            }
        }

        // Assert
        assert_eq!(returned, bodies.len(), "{view:?}");
        let loaded = PAYLOADS_READ.get();
        assert!(loaded <= 2 * returned, "{view:?} loaded {loaded}");
    }
}

#[test]
fn should_not_load_payloads_of_dropped_events_ahead() {
    // Arrange
    let store = StreamStore::new(create_test_engine_with_cfs(vec![1]));
    let append_to = |resource: &str, expected| {
        store
            .commit_records(CommitRecordsParams {
                family: 1,
                realm: "north",
                area: "orders",
                resource,
                expected_resource_next_offset: expected,
                events: &[EventPayload {
                    body: body(0, LARGE),
                    metadata: None,
                    discriminator: None,
                }],
                ingest_metadata: None,
                mode: StreamWriteMode::Sync,
            })
            .expect("append event");
    };
    for index in 0..6 {
        append_to("large", index);
        append_to("dropped", index);
    }
    store
        .drop_scope(
            &crate::domain::StreamDropScope::parse(
                fitz_core::runtime::routing::RouteFamily::new(1),
                "stream://north/orders/dropped",
            )
            .unwrap(),
            StreamWriteMode::Sync,
        )
        .unwrap();
    for view in [View::Area, View::Realm, View::Global] {
        PAYLOADS_READ.set(0);

        // Act
        let (page, _) = view.read(&store, 0, 64, None).unwrap();

        // Assert
        assert_eq!(page.len(), 6, "{view:?}");
        assert_eq!(PAYLOADS_READ.get(), 6, "{view:?}");
    }
}
