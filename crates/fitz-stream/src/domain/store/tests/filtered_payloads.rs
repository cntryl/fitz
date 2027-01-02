//! How much a filtered READ loads for events that it leaves out.

use super::super::payload_read_ahead::PAYLOADS_READ;
use super::*;
use crate::domain::protocol::ReadCursor;

/// Small, so that few events fill a page.
const MAX_MESSAGE: usize = 64 * 1024;
/// Stored outside the fragments.
const LARGE: usize = 20 * 1024;
const EVENTS: u64 = 100;
/// A page examines eight responses of payloads, and may have loaded the next
/// group of them.
const MOST_LOADED: usize = 8 * MAX_MESSAGE / LARGE + MAX_MESSAGE / LARGE + 1;

#[derive(Clone, Copy, Debug)]
enum View {
    Resource,
    Area,
    Realm,
    RealmResource,
    Global,
    GlobalArea,
}

const VIEWS: [View; 6] = [
    View::Resource,
    View::Area,
    View::Realm,
    View::RealmResource,
    View::Global,
    View::GlobalArea,
];

impl View {
    /// One page, and the position that its cursor names.
    fn read(
        self,
        store: &StreamStore,
        from_offset: u64,
        filter: &StreamFilterSet,
    ) -> (Vec<StreamReadItem>, ReadCursor, Option<u64>) {
        let (family, limit, max_bytes) = (1, 1_000, None);
        let (realm, area, resource) = ("north", "orders", "created");
        let filter = Some(filter);
        let global_posting = |area| {
            let params = ReadGlobalPostingParams {
                family,
                from_offset,
                limit,
                max_bytes,
                area,
                resource: None,
            };
            store.read_global_posting(&params, filter)
        };
        let page = match self {
            Self::Resource => store.read_resource_with_filter(
                &ReadResourceParams {
                    family,
                    realm,
                    area,
                    resource,
                    from_offset,
                    limit,
                    max_bytes,
                },
                filter,
            ),
            Self::Area => store.read_area_with_filter(
                &crate::domain::store::ReadAreaParams {
                    family,
                    realm,
                    area,
                    from_offset,
                    limit,
                    max_bytes,
                },
                filter,
            ),
            Self::Realm => {
                store.read_realm_with_filter(family, realm, from_offset, limit, max_bytes, filter)
            }
            Self::RealmResource => store.read_realm_resource_posting(
                &ReadRealmPostingParams {
                    family,
                    realm,
                    resource,
                    from_offset,
                    limit,
                    max_bytes,
                },
                filter,
            ),
            Self::Global => global_posting(None),
            Self::GlobalArea => global_posting(Some(area)),
        };
        let (items, cursor) = page.unwrap_or_else(|error| panic!("{self:?}: {error}"));
        let position = match self {
            Self::Resource => Some(cursor.last_resource_offset),
            Self::Area => cursor.last_area_offset,
            Self::Realm | Self::RealmResource => cursor.last_realm_offset,
            Self::Global | Self::GlobalArea => cursor.last_global_offset,
        };
        (items, cursor, position)
    }
}

/// Large events in one resource. Only the last one matches the filter.
fn store_with_a_match_at_the_end() -> (StreamStore, StreamFilterSet) {
    let store =
        StreamStore::new(create_test_engine_with_cfs(vec![1])).with_max_message_bytes(MAX_MESSAGE);
    for offset in 0..EVENTS {
        let wanted = offset == EVENTS - 1;
        store
            .commit_records(CommitRecordsParams {
                family: 1,
                realm: "north",
                area: "orders",
                resource: "created",
                expected_resource_next_offset: offset,
                events: &[EventPayload {
                    body: vec![b'x'; LARGE].into(),
                    metadata: None,
                    discriminator: Some(if wanted { "wanted" } else { "other" }.into()),
                }],
                ingest_metadata: None,
                mode: StreamWriteMode::Buffered,
            })
            .expect("commit");
    }
    let filter = StreamFilterSet {
        clauses: vec![StreamFilterClause::Equals("wanted".into())],
    };
    (store, filter)
}

#[test]
fn should_bound_the_payloads_that_one_filtered_page_loads() {
    // Arrange
    let (store, filter) = store_with_a_match_at_the_end();
    for view in VIEWS {
        PAYLOADS_READ.set(0);

        // Act
        let (items, cursor, _) = view.read(&store, 0, &filter);

        // Assert
        let loaded = PAYLOADS_READ.get();
        assert!(loaded <= MOST_LOADED, "{view:?} loaded {loaded}");
        assert!(!items.is_empty(), "{view:?}");
        assert!(cursor.has_more, "{view:?}");
    }
}

#[test]
fn should_find_a_match_behind_many_excluded_payloads_by_following_the_cursor() {
    // Arrange
    let (store, filter) = store_with_a_match_at_the_end();
    for view in VIEWS {
        let mut from = 0;
        let mut offsets = Vec::new();

        // Act
        loop {
            let (items, cursor, position) = view.read(&store, from, &filter);
            offsets.extend(
                event_records(items)
                    .iter()
                    .map(|event| event.resource_offset),
            );
            if !cursor.has_more {
                break;
            }
            let position = position.expect("a position");
            assert!(position >= from, "{view:?} makes no progress from {from}");
            from = position + 1;
        }

        // Assert
        assert_eq!(offsets, [EVENTS - 1], "{view:?}");
    }
}
