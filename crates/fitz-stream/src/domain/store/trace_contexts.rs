//! The optional trace context of an event.
//!
//! The `trace_context` value that came with an APPEND has its own row:
//! `[version][created_at u64 LE][trace_context]`. The rows of the event stay
//! as they were, so an event without a value is stored as before, and a broker
//! that does not know the row ignores it.
//!
//! `created_at` is that of the event. An older broker that deletes a resource
//! leaves this row behind, and a later event at the same offset must not get
//! it.

use super::read_support::begin_read_tx;
use super::{
    bounded_max_bytes, encode_event_trace_context_key, usize_to_u64_saturating, Bytes,
    CommitPromotionFrontierBatchParams, KeyPrefix, StreamReadItem, StreamStore,
};
use fitz_core::protocol::wire3::extensions::TraceContextList;
use fitz_core::runtime::routing::{route_exact_triplet, RouteTriplet};
use fitz_storage::utils::storage_key::{domain_marker_encoder, DomainKeyspace};
use parking_lot::Mutex;
use std::collections::HashMap;

const VERSION: u8 = 1;
const CREATED_AT_LEN: usize = 8;
/// Realms of one family to remember. READ looks at any other one each time.
const MAX_KNOWN_REALMS: usize = 10_000;

/// Whether the realms of each family may have a row. A READ learns it with one
/// look, so that realms without trace contexts cost it nothing more. Only the
/// store with this record writes rows while the broker runs.
#[derive(Default)]
pub(super) struct TracedRealms(Mutex<HashMap<u64, HashMap<String, bool>>>);

impl TracedRealms {
    pub(super) fn get(&self, family: u64, realm: &str) -> Option<bool> {
        self.0.lock().get(&family)?.get(realm).copied()
    }

    /// `true` stays: a READ that looked before a COMMIT must not hide its rows.
    pub(super) fn remember(&self, family: u64, realm: &str, may_have_rows: bool) {
        let mut families = self.0.lock();
        let realms = families.entry(family).or_default();
        if let Some(known) = realms.get_mut(realm) {
            *known |= may_have_rows;
        } else if realms.len() < MAX_KNOWN_REALMS {
            realms.insert(realm.to_string(), may_have_rows);
        }
    }
}

/// The trace context of the event at `index` in its batch.
#[derive(Debug, Clone)]
pub(crate) struct EventTraceContext {
    pub(crate) index: usize,
    pub(crate) value: Bytes,
}

fn encode_row(created_at: u64, trace_context: &[u8]) -> Vec<u8> {
    let mut row = Vec::with_capacity(1 + CREATED_AT_LEN + trace_context.len());
    row.push(VERSION);
    row.extend_from_slice(&created_at.to_le_bytes());
    row.extend_from_slice(trace_context);
    row
}

/// The trace context in `row`, if it belongs to the event of `created_at`. An
/// unknown version counts as no trace context.
fn decode_row(row: &[u8], created_at: u64) -> Option<&[u8]> {
    let (stored_at, trace_context) = row
        .strip_prefix(&[VERSION])?
        .split_first_chunk::<CREATED_AT_LEN>()?;
    (u64::from_le_bytes(*stored_at) == created_at).then_some(trace_context)
}

fn row_key(resource: &RouteTriplet<'_>, offset: u64) -> Vec<u8> {
    encode_event_trace_context_key(resource.realm, resource.area, resource.resource, offset)
}

/// Whether any event from `first` to `last` has a row.
fn has_rows(
    txn: &cntryl_midge::Transaction,
    resource: &RouteTriplet<'_>,
    (first, last): (u64, u64),
) -> Result<bool, String> {
    let query = cntryl_midge::Query::new()
        .start_key(Bytes::from(row_key(resource, first)))
        .end_key(Bytes::from(row_key(resource, last.saturating_add(1))));
    finds_row(txn, query)
}

fn finds_row(txn: &cntryl_midge::Transaction, query: cntryl_midge::Query) -> Result<bool, String> {
    txn.count_scan(&query.limit(1))
        .map(|count| count != 0)
        .map_err(|error| format!("scan Stream trace contexts failed: {error:?}"))
}

impl StreamStore {
    /// Write the rows of one batch in the transaction that stores its events.
    pub(super) fn write_trace_context_rows(
        &self,
        txn: &mut cntryl_midge::Transaction,
        params: &CommitPromotionFrontierBatchParams<'_>,
        created_at: u64,
    ) -> Result<(), String> {
        if !params.trace_contexts.is_empty() {
            // Before the commit: a READ can find its events right after it.
            self.traced_realms
                .remember(params.family, params.realm, true);
        }
        for trace_context in params.trace_contexts {
            let index = usize_to_u64_saturating(trace_context.index);
            txn.put(
                encode_event_trace_context_key(
                    params.realm,
                    params.area,
                    params.resource,
                    params.first_resource_offset + index,
                ),
                encode_row(created_at, &trace_context.value),
                self.ttl.ttl_seconds,
            )
            .map_err(|error| format!("write Stream trace context failed: {error:?}"))?;
        }
        Ok(())
    }

    /// The `trace_contexts` field of an answer to READ with `items`, which take
    /// `data_len` encoded bytes.
    ///
    /// The field takes only what the events leave free in the answer. The events
    /// are complete without it, so a failure here is not one of the READ.
    pub(crate) fn read_trace_contexts(
        &self,
        family: u64,
        items: &[StreamReadItem],
        data_len: usize,
        max_bytes: Option<usize>,
    ) -> Option<Bytes> {
        let limit = bounded_max_bytes(max_bytes, self.response_payload_limit);
        let mut list = TraceContextList::new(data_len, limit);
        if let Err(error) = self.list_trace_contexts(family, items, &mut list) {
            tracing::warn!(
                domain = "stream",
                family,
                error,
                "Stream trace contexts are unreadable; returning the events without them"
            );
        }
        list.finish()
    }

    fn list_trace_contexts(
        &self,
        family: u64,
        items: &[StreamReadItem],
        list: &mut TraceContextList,
    ) -> Result<(), String> {
        let mut resources: HashMap<&str, (u64, u64)> = HashMap::new();
        for item in items {
            if let StreamReadItem::Event(record) = item {
                let offset = record.resource_offset;
                resources
                    .entry(record.route.as_str())
                    .and_modify(|(first, last)| {
                        *first = offset.min(*first);
                        *last = offset.max(*last);
                    })
                    .or_insert((offset, offset));
            }
        }
        let resources: Vec<_> = resources
            .into_iter()
            .filter_map(|(route, offsets)| Some((route, route_exact_triplet(route)?, offsets)))
            .filter(|(_, resource, _)| {
                self.traced_realms.get(family, resource.realm) != Some(false)
            })
            .collect();
        if resources.is_empty() {
            return Ok(());
        }

        // Most resources have no trace contexts; one look at each finds out.
        let txn = begin_read_tx(self, family, "Stream trace contexts")?;
        let mut traced = HashMap::new();
        for (route, resource, offsets) in resources {
            if self.realm_may_have_rows(&txn, family, resource.realm)?
                && has_rows(&txn, &resource, offsets)?
            {
                traced.insert(route, resource);
            }
        }
        for (index, item) in items.iter().enumerate() {
            let StreamReadItem::Event(record) = item else {
                continue;
            };
            let Some(resource) = traced.get(record.route.as_str()) else {
                continue;
            };
            let row = txn
                .get(&row_key(resource, record.resource_offset))
                .map_err(|error| format!("read Stream trace context failed: {error:?}"))?;
            let trace_context = row
                .as_ref()
                .and_then(|row| decode_row(row, record.created_at));
            if trace_context.is_some_and(|value| !list.push(index, value)) {
                break;
            }
        }
        Ok(())
    }

    fn realm_may_have_rows(
        &self,
        txn: &cntryl_midge::Transaction,
        family: u64,
        realm: &str,
    ) -> Result<bool, String> {
        if let Some(known) = self.traced_realms.get(family, realm) {
            return Ok(known);
        }
        let kind = KeyPrefix::EventTraceContext as u8;
        let prefix = domain_marker_encoder(realm, DomainKeyspace::Stream, kind, 0).into_vec();
        let found = finds_row(txn, cntryl_midge::Query::new().prefix(Bytes::from(prefix)))?;
        self.traced_realms.remember(family, realm, found);
        Ok(found)
    }
}
