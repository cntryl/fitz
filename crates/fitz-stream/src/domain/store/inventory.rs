//! Bounded reads of the durable Stream inventory using its existing keys.

use super::{encode_resource_meta_key, KeyPrefix, ResourceMetaValue, StreamStore};
use bytes::Bytes;
use cntryl_midge::{CacheFill, Query, Transaction};
use fitz_storage::storage::domain_scan::{
    try_fold_scan, visit_domain_marker_rows, visit_domain_marker_rows_from, ScanBudget,
};
use fitz_storage::utils::storage_key::{self, DomainKeyspace};
use serde::Serialize;
use std::ops::ControlFlow;

/// What one part of an event count may read.
pub(super) const EVENT_COUNT_BUDGET: ScanBudget = ScanBudget {
    rows: 1_024,
    bytes: 1024 * 1024,
};

#[derive(Clone, Copy)]
pub enum StreamInventoryScope<'a> {
    Realms,
    Areas { realm: &'a str },
    Resources { realm: &'a str, area: &'a str },
}

#[derive(Serialize)]
pub struct StreamInventoryEntry {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub committed_event_count: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sessions_active: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subscriptions_active: Option<usize>,
}

impl StreamInventoryEntry {
    fn named(name: String) -> Self {
        Self {
            name,
            committed_event_count: None,
            size_bytes: None,
            sessions_active: None,
            subscriptions_active: None,
        }
    }
}

#[derive(Serialize)]
pub struct StreamInventoryPage {
    pub entries: Vec<StreamInventoryEntry>,
    pub next_after: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, Serialize)]
pub struct StreamCatalogPosition {
    pub realm: String,
    pub area: String,
    pub resource: String,
}

pub struct StreamCatalogPage {
    pub entries: Vec<StreamCatalogPosition>,
    /// Last key examined, including a realm boundary on a sparse page.
    pub next_after: Option<StreamCatalogPosition>,
}

pub(in crate::domain) struct ScopedInventoryRollup {
    pub areas: Vec<String>,
    pub resource_count: usize,
    pub watermark: Option<u64>,
}

impl StreamStore {
    pub(in crate::domain) fn stream_inventory_page(
        &self,
        family: u64,
        scope: StreamInventoryScope<'_>,
        after: Option<&str>,
        limit: usize,
    ) -> Result<StreamInventoryPage, String> {
        let transaction = super::read_support::begin_read_tx(self, family, "Stream inventory")?;
        let limit = limit.clamp(1, 100);
        match scope {
            StreamInventoryScope::Realms => realm_page(&transaction, after, limit),
            StreamInventoryScope::Areas { realm } => area_page(&transaction, realm, after, limit),
            StreamInventoryScope::Resources { realm, area } => resource_page(
                &transaction,
                &encode_resource_meta_key(realm, area, ""),
                after,
                limit,
            ),
        }
    }

    pub(in crate::domain) fn stream_catalog_page(
        &self,
        family: u64,
        realm: Option<&str>,
        area: Option<&str>,
        after: Option<StreamCatalogPosition>,
        budget: usize,
    ) -> Result<StreamCatalogPage, String> {
        let txn = super::read_support::begin_read_tx(self, family, "Stream catalog")?;
        let mut after = after.or_else(|| {
            realm.map(|realm| StreamCatalogPosition {
                realm: realm.into(),
                area: String::new(),
                resource: String::new(),
            })
        });
        let mut remaining = budget.clamp(1, 100);
        let mut entries = Vec::with_capacity(remaining);
        while remaining > 0 {
            if let Some(position) = &after {
                let mut query = resource_query(&position.realm, area);
                if !position.area.is_empty() {
                    let mut key = encode_resource_meta_key(
                        &position.realm,
                        &position.area,
                        &position.resource,
                    );
                    key.push(0);
                    query = query.start_key(Bytes::from(key));
                }
                let before = entries.len();
                try_fold_scan(
                    &txn,
                    &query.limit(remaining),
                    "read Stream catalog",
                    (),
                    |(), key, _| {
                        let (realm, area, resource) =
                            Self::resource_identity_from_key(KeyPrefix::ResourceMeta as u8, key)?;
                        entries.push(StreamCatalogPosition {
                            realm,
                            area,
                            resource,
                        });
                        Ok(ControlFlow::Continue(()))
                    },
                )?;
                remaining -= entries.len() - before;
                if remaining == 0 {
                    after = entries.last().cloned();
                    break;
                }
                if realm.is_some() {
                    return Ok(StreamCatalogPage {
                        entries,
                        next_after: None,
                    });
                }
            }

            let start = storage_key::application_realm_start_after(
                after.as_ref().map(|position| position.realm.as_str()),
            );
            let Some(key) = first_key(&txn, Query::new().start_key(Bytes::from(start)))? else {
                return Ok(StreamCatalogPage {
                    entries,
                    next_after: None,
                });
            };
            let (realm, _) = inventory_group(&key)?;
            after = Some(StreamCatalogPosition {
                realm: realm.into(),
                area: String::new(),
                resource: String::new(),
            });
            remaining -= 1;
        }
        Ok(StreamCatalogPage {
            entries,
            next_after: after,
        })
    }

    pub(in crate::domain) fn list_inventory_groups(
        &self,
        family: u64,
        realm: Option<&str>,
    ) -> Result<Vec<String>, String> {
        let txn = super::read_support::begin_read_tx(self, family, "Stream inventory groups")?;
        let mut names = Vec::new();
        let mut after = None;
        loop {
            let page = match realm {
                Some(realm) => area_page(&txn, realm, after.as_deref(), 100)?,
                None => realm_page(&txn, after.as_deref(), 100)?,
            };
            names.extend(page.entries.into_iter().map(|entry| entry.name));
            after = page.next_after;
            if after.is_none() {
                return Ok(names);
            }
        }
    }

    pub(in crate::domain) fn visit_scoped_inventory(
        &self,
        family: u64,
        realm: &str,
        area: Option<&str>,
        mut visit: impl FnMut(&str, &str, ResourceMetaValue),
    ) -> Result<(), String> {
        let txn = super::read_support::begin_read_tx(self, family, "Stream scoped inventory")?;
        visit_scoped_metadata(&txn, realm, area, |suffix, meta| {
            let (area, resource) = if let Some(area) = area {
                (area, suffix)
            } else {
                let (area, end) = inventory_group(suffix)?;
                (area, &suffix[end + 1..])
            };
            visit(area, decode_name(resource)?, meta);
            Ok(())
        })
    }

    pub(in crate::domain) fn scoped_inventory_rollup(
        &self,
        family: u64,
        realm: &str,
        area: Option<&str>,
    ) -> Result<ScopedInventoryRollup, String> {
        self.ensure_layout_activation_for_family(family)?;
        let txn = super::read_support::begin_read_tx(self, family, "Stream inventory rollup")?;
        Self::scoped_inventory_rollup_in(&txn, realm, area)
    }

    fn scoped_inventory_rollup_in(
        txn: &Transaction,
        realm: &str,
        area: Option<&str>,
    ) -> Result<ScopedInventoryRollup, String> {
        let mut areas = Vec::<String>::new();
        let mut resource_count = 0;
        visit_scoped_metadata(txn, realm, area, |suffix, _| {
            resource_count += 1;
            if area.is_none() {
                let (name, _) = inventory_group(suffix)?;
                // A realm scan orders resource metadata by area.
                if areas.last().is_none_or(|previous| previous != name) {
                    areas.push(name.to_owned());
                }
            }
            Ok(())
        })?;
        let watermark = if resource_count == 0 {
            None
        } else {
            let end = match area {
                Some(area) => Self::area_visible_end_in(txn, realm, area)?,
                None => Self::realm_visible_end_in(txn, realm)?,
            };
            Some(end.saturating_sub(1))
        };
        Ok(ScopedInventoryRollup {
            areas,
            resource_count,
            watermark,
        })
    }

    /// Add up the committed events of the next resource rows. Returns the key
    /// to continue from, or `None` at the end of the family.
    pub(in crate::domain) fn count_events_from(
        &self,
        family: u64,
        start: Option<Vec<u8>>,
    ) -> Result<(u64, Option<Vec<u8>>), String> {
        let txn = super::read_support::begin_read_tx(self, family, "Stream event count")?;
        let mut events = 0_u64;
        let next = visit_domain_marker_rows_from(
            &txn,
            DomainKeyspace::Stream,
            |marker| marker == KeyPrefix::ResourceMeta as u8,
            "count Stream events",
            start,
            EVENT_COUNT_BUDGET,
            |key, value| {
                if Self::resource_identity_from_key(KeyPrefix::ResourceMeta as u8, key).is_ok() {
                    let meta = ResourceMetaValue::decode(value)?;
                    events = events.saturating_add(meta.next_offset);
                }
                Ok(())
            },
        )?;
        Ok((events, next))
    }

    /// Add up the events of the included resource rows in a DROP scope.
    /// `None` means that the scope has too many rows to read at once.
    pub(in crate::domain) fn count_events_in(
        &self,
        scope: &crate::domain::StreamDropScope,
        include: impl Fn(&[u8]) -> bool,
    ) -> Result<Option<u64>, String> {
        use crate::domain::StreamDropTarget;

        let family = scope.route_family.as_u64();
        let txn = super::read_support::begin_read_tx(self, family, "Stream DROP event count")?;
        let area = match &scope.target {
            StreamDropTarget::Realm => None,
            StreamDropTarget::Area { area } => Some(area.as_str()),
            StreamDropTarget::Resource { area, resource } => {
                let key = encode_resource_meta_key(&scope.realm, area, resource);
                let row = txn.get(&key).map_err(|error| error.to_string())?;
                let meta = row.filter(|_| include(&key));
                let meta = meta
                    .map(|row| ResourceMetaValue::decode(&row))
                    .transpose()?;
                return Ok(Some(meta.map_or(0, |meta| meta.next_offset)));
            }
        };
        let limit = EVENT_COUNT_BUDGET.rows;
        let (rows, events) = try_fold_scan(
            &txn,
            &resource_query(&scope.realm, area).limit(limit + 1),
            "count Stream events of a DROP scope",
            (0, 0_u64),
            |(rows, events), key, value| {
                let counted = if include(key) {
                    ResourceMetaValue::decode(value)?.next_offset
                } else {
                    0
                };
                Ok(ControlFlow::Continue((
                    rows + 1,
                    events.saturating_add(counted),
                )))
            },
        )?;
        Ok((rows <= limit).then_some(events))
    }

    pub(in crate::domain) fn exact_stream_inventory(
        &self,
        family: u64,
        realm: &str,
        area: &str,
        resource: &str,
    ) -> Result<Option<ResourceMetaValue>, String> {
        let transaction = super::read_support::begin_read_tx(self, family, "Stream resource")?;
        transaction
            .get(&encode_resource_meta_key(realm, area, resource))
            .map_err(|error| format!("read Stream metadata: {error}"))?
            .map(|value| ResourceMetaValue::decode(&value))
            .transpose()
    }
}

/// Pass the encoded value through so snapshot selectors can filter before decoding.
pub(super) fn visit_resource_metadata(
    txn: &Transaction,
    realm: Option<&str>,
    area: Option<&str>,
    mut visit: impl FnMut((String, String, String), &[u8]) -> Result<(), String>,
) -> Result<(), String> {
    let mut read = |key: &[u8], value: &[u8]| -> Result<(), String> {
        if let Ok(path) =
            StreamStore::resource_identity_from_key(KeyPrefix::ResourceMeta as u8, key)
        {
            visit(path, value)?;
        }
        Ok(())
    };
    if let Some(realm) = realm {
        try_fold_scan(
            txn,
            &resource_query(realm, area),
            "scan Stream resource metadata",
            (),
            |(), key, value| {
                read(key, value)?;
                Ok(ControlFlow::Continue(()))
            },
        )
    } else {
        visit_domain_marker_rows(
            txn,
            DomainKeyspace::Stream,
            |marker| marker == KeyPrefix::ResourceMeta as u8,
            "scan Stream resource metadata",
            read,
        )
    }
}

fn visit_scoped_metadata(
    txn: &Transaction,
    realm: &str,
    area: Option<&str>,
    mut visit: impl FnMut(&[u8], ResourceMetaValue) -> Result<(), String>,
) -> Result<(), String> {
    let prefix = resource_prefix(realm, area);
    let prefix_len = prefix.len();
    try_fold_scan(
        txn,
        &inventory_query(prefix),
        "read Stream resource metadata",
        (),
        |(), key, value| {
            let meta = ResourceMetaValue::decode(value)?;
            if meta.next_offset > 0 {
                visit(&key[prefix_len..], meta)?;
            }
            Ok(ControlFlow::Continue(()))
        },
    )
}

fn resource_query(realm: &str, area: Option<&str>) -> Query {
    inventory_query(resource_prefix(realm, area))
}

fn inventory_query(prefix: Bytes) -> Query {
    Query::new().prefix(prefix).cache_fill(CacheFill::Bypass)
}

fn resource_prefix(realm: &str, area: Option<&str>) -> Bytes {
    Bytes::from(area.map_or_else(
        || resource_meta_prefix(realm),
        |area| encode_resource_meta_key(realm, area, ""),
    ))
}

fn resource_meta_prefix(realm: &str) -> Vec<u8> {
    storage_key::domain_marker_encoder(
        realm,
        DomainKeyspace::Stream,
        KeyPrefix::ResourceMeta as u8,
        0,
    )
    .into_vec()
}

fn decode_name(value: &[u8]) -> Result<&str, String> {
    std::str::from_utf8(value).map_err(|error| format!("invalid Stream inventory key: {error}"))
}

fn resource_page(
    transaction: &Transaction,
    prefix: &[u8],
    after: Option<&str>,
    limit: usize,
) -> Result<StreamInventoryPage, String> {
    let mut query = Query::new()
        .prefix(Bytes::copy_from_slice(prefix))
        .cache_fill(CacheFill::Bypass)
        .limit(limit + 1);
    if let Some(after) = after {
        let mut start = prefix.to_vec();
        storage_key::push_segment(&mut start, after);
        query = query.start_key(Bytes::from(start));
    }
    let mut entries = Vec::with_capacity(limit);
    let more = try_fold_scan(
        transaction,
        &query,
        "read Stream inventory page",
        false,
        |_, key, value| {
            if entries.len() == limit {
                return Ok(ControlFlow::Break(true));
            }
            let mut entry =
                StreamInventoryEntry::named(decode_name(&key[prefix.len()..])?.to_owned());
            let meta = ResourceMetaValue::decode(value)?;
            entry.committed_event_count = Some(meta.next_offset);
            entry.size_bytes = Some(meta.committed_size_bytes);
            entries.push(entry);
            Ok(ControlFlow::Continue(false))
        },
    )?;
    let next_after = if more {
        entries.last().map(|entry| entry.name.clone())
    } else {
        None
    };
    Ok(StreamInventoryPage {
        entries,
        next_after,
    })
}

fn first_key(transaction: &Transaction, query: Query) -> Result<Option<Bytes>, String> {
    transaction
        .scan(&query.cache_fill(CacheFill::Bypass).limit(1))
        .map_err(|error| format!("open Stream inventory seek: {error}"))?
        .next()
        .transpose()
        .map(|row| row.map(|(key, _)| key))
        .map_err(|error| format!("seek Stream inventory: {error}"))
}

fn has_inventory_row(transaction: &Transaction, query: Query) -> Result<bool, String> {
    transaction
        .count_scan(&query.cache_fill(CacheFill::Bypass).limit(1))
        .map(|count| count != 0)
        .map_err(|error| format!("probe Stream inventory: {error}"))
}

fn inventory_group(key: &[u8]) -> Result<(&str, usize), String> {
    let end = key
        .iter()
        .position(|byte| *byte == lexkey::LexKey::SEPARATOR)
        .ok_or_else(|| "Stream inventory key has no scope separator".to_string())?;
    Ok((decode_name(&key[..end])?, end))
}

fn area_page(
    transaction: &Transaction,
    realm: &str,
    after: Option<&str>,
    limit: usize,
) -> Result<StreamInventoryPage, String> {
    let prefix = Bytes::from(resource_meta_prefix(realm));
    let mut start = prefix.clone();
    if let Some(after) = after {
        start = Bytes::from(storage_key::prefix_range_end(&encode_resource_meta_key(
            realm, after, "",
        )));
    }
    let mut entries = Vec::with_capacity(limit);
    for _ in 0..limit {
        let query = Query::new().prefix(prefix.clone()).start_key(start);
        let Some(key) = first_key(transaction, query)? else {
            return Ok(StreamInventoryPage {
                entries,
                next_after: None,
            });
        };
        let (area, end) = inventory_group(&key[prefix.len()..])?;
        entries.push(StreamInventoryEntry::named(area.to_owned()));
        start = Bytes::from(storage_key::prefix_range_end(&key[..=prefix.len() + end]));
    }
    let next_after =
        if has_inventory_row(transaction, Query::new().prefix(prefix).start_key(start))? {
            entries.last().map(|entry| entry.name.clone())
        } else {
            None
        };
    Ok(StreamInventoryPage {
        entries,
        next_after,
    })
}

fn realm_page(
    transaction: &Transaction,
    after: Option<&str>,
    limit: usize,
) -> Result<StreamInventoryPage, String> {
    let mut start = storage_key::application_realm_start_after(after);
    let mut entries = Vec::with_capacity(limit);
    let mut last_examined = None;
    // Other domains share this column family. A page can be sparse, but it
    // only seeks to the next realm and checks for one committed resource there.
    for _ in 0..limit {
        let Some(key) = first_key(transaction, Query::new().start_key(Bytes::from(start)))? else {
            return Ok(StreamInventoryPage {
                entries,
                next_after: None,
            });
        };
        let (realm, realm_end) = inventory_group(&key)?;
        start = storage_key::prefix_range_end(&key[..=realm_end]);
        last_examined = Some(realm.to_owned());
        if has_inventory_row(
            transaction,
            Query::new().prefix(Bytes::from(resource_meta_prefix(realm))),
        )? {
            entries.push(StreamInventoryEntry::named(realm.to_owned()));
        }
    }
    let next_after = if has_inventory_row(transaction, Query::new().start_key(Bytes::from(start)))?
    {
        last_examined
    } else {
        None
    };
    Ok(StreamInventoryPage {
        entries,
        next_after,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use cntryl_midge::{TransactionMode, WriteOptions};
    use fitz_storage::testkit::create_test_engine_with_cfs;

    #[test]
    fn should_resume_resource_inventory_after_exact_key() {
        // Arrange
        let db = create_test_engine_with_cfs(vec![1]);
        let store = StreamStore::new(db.clone());
        let mut transaction = db.begin_tx(1, TransactionMode::ReadWrite).unwrap();
        let value = ResourceMetaValue {
            next_offset: 2,
            committed_size_bytes: 19,
        }
        .encode();
        for resource in ["a", "a-1", "b"] {
            transaction
                .put(
                    encode_resource_meta_key("north", "orders", resource),
                    value.clone(),
                    None,
                )
                .unwrap();
        }
        transaction
            .put(
                encode_resource_meta_key("north", "other", "a-1"),
                value,
                None,
            )
            .unwrap();
        transaction.commit(WriteOptions::strict()).unwrap();

        // Act
        let page = store
            .stream_inventory_page(
                1,
                StreamInventoryScope::Resources {
                    realm: "north",
                    area: "orders",
                },
                Some("a"),
                1,
            )
            .unwrap();

        // Assert
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.entries[0].name, "a-1");
        assert_eq!(page.entries[0].committed_event_count, Some(2));
        assert_eq!(page.next_after.as_deref(), Some("a-1"));
    }

    #[test]
    fn should_resume_a_batched_stream_catalog_in_the_requested_area() {
        // Arrange
        let db = create_test_engine_with_cfs(vec![1]);
        let store = StreamStore::new(db.clone());
        let mut transaction = db.begin_tx(1, TransactionMode::ReadWrite).unwrap();
        let value = ResourceMetaValue {
            next_offset: 1,
            committed_size_bytes: 1,
        }
        .encode();
        for (area, resource) in [
            ("orders", "a"),
            ("orders", "a-1"),
            ("orders", "b"),
            ("orders-archive", "excluded"),
        ] {
            transaction
                .put(
                    encode_resource_meta_key("north", area, resource),
                    value.clone(),
                    None,
                )
                .unwrap();
        }
        transaction.commit(WriteOptions::strict()).unwrap();

        // Act
        let first = store
            .stream_catalog_page(1, Some("north"), Some("orders"), None, 2)
            .unwrap();
        let second = store
            .stream_catalog_page(1, Some("north"), Some("orders"), first.next_after, 2)
            .unwrap();

        // Assert
        assert_eq!(
            first
                .entries
                .iter()
                .map(|entry| entry.resource.as_str())
                .collect::<Vec<_>>(),
            ["a", "a-1"]
        );
        assert_eq!(second.entries.len(), 1);
        assert_eq!(second.entries[0].resource, "b");
        assert!(second.next_after.is_none());
    }

    #[test]
    fn should_keep_inventory_rollup_consistent_during_commits() {
        // Arrange
        use crate::domain::protocol::StreamWriteMode;
        use crate::domain::store::{CommitRecordsParams, EventPayload};

        let db = create_test_engine_with_cfs(vec![1]);
        let store = StreamStore::new(db.clone());
        let events = [EventPayload {
            body: Bytes::from_static(b"event"),
            metadata: None,
            discriminator: None,
        }];
        let commit = |resource| {
            store
                .commit_records(CommitRecordsParams {
                    family: 1,
                    realm: "north",
                    area: "orders",
                    resource,
                    expected_resource_next_offset: 0,
                    events: &events,
                    ingest_metadata: None,
                    mode: StreamWriteMode::Sync,
                })
                .unwrap();
        };
        commit("first");
        let before = db.begin_tx(1, TransactionMode::ReadOnly).unwrap();
        commit("second");

        // Act
        let frozen = StreamStore::scoped_inventory_rollup_in(&before, "north", None).unwrap();
        let current = store.scoped_inventory_rollup(1, "north", None).unwrap();

        // Assert
        assert_eq!((frozen.resource_count, frozen.watermark), (1, Some(0)));
        assert_eq!((current.resource_count, current.watermark), (2, Some(1)));
        assert_eq!(current.areas, ["orders"]);
    }

    #[test]
    fn should_return_continuation_for_a_sparse_realm_page() {
        // Arrange
        let db = create_test_engine_with_cfs(vec![1]);
        let store = StreamStore::new(db.clone());
        store.ensure_layout_activation_for_family(1).unwrap();
        let mut transaction = db.begin_tx(1, TransactionMode::ReadWrite).unwrap();
        transaction
            .put(
                storage_key::prefixed_key("kv-only", DomainKeyspace::Kv, b"key"),
                vec![1],
                None,
            )
            .unwrap();
        transaction
            .put(
                encode_resource_meta_key("north", "orders", "a"),
                ResourceMetaValue {
                    next_offset: 1,
                    committed_size_bytes: 1,
                }
                .encode(),
                None,
            )
            .unwrap();
        transaction.commit(WriteOptions::strict()).unwrap();

        // Act
        let page = store
            .stream_inventory_page(1, StreamInventoryScope::Realms, None, 1)
            .unwrap();

        // Assert
        assert!(page.entries.is_empty());
        assert_eq!(page.next_after.as_deref(), Some("kv-only"));
    }

    #[test]
    fn should_seek_to_the_next_area_after_a_dense_area() {
        // Arrange
        let db = create_test_engine_with_cfs(vec![1]);
        let store = StreamStore::new(db.clone());
        let mut transaction = db.begin_tx(1, TransactionMode::ReadWrite).unwrap();
        let value = ResourceMetaValue {
            next_offset: 1,
            committed_size_bytes: 8,
        }
        .encode();
        for index in 0..1024 {
            transaction
                .put(
                    encode_resource_meta_key("north", "orders", &format!("order-{index:04}")),
                    value.clone(),
                    None,
                )
                .unwrap();
        }
        transaction
            .put(
                encode_resource_meta_key("north", "orders-archive", "archive"),
                value,
                None,
            )
            .unwrap();
        transaction.commit(WriteOptions::strict()).unwrap();

        // Act
        let page = store
            .stream_inventory_page(
                1,
                StreamInventoryScope::Areas { realm: "north" },
                Some("orders"),
                1,
            )
            .unwrap();

        // Assert
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.entries[0].name, "orders-archive");
        assert_eq!(page.next_after, None);
    }
}
