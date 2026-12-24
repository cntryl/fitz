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
    CommitPromotionFrontierBatchParams, StreamReadItem, StreamStore,
};
use fitz_core::protocol::wire3::extensions::TraceContextList;
use fitz_core::runtime::routing::{route_exact_triplet, RouteTriplet};
use std::collections::HashMap;

const VERSION: u8 = 1;
const CREATED_AT_LEN: usize = 8;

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
        .end_key(Bytes::from(row_key(resource, last.saturating_add(1))))
        .limit(1);
    txn.count_scan(&query)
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
        if resources.is_empty() {
            return Ok(());
        }

        // Most resources have no trace contexts; one look at each finds out.
        let txn = begin_read_tx(self, family, "Stream trace contexts")?;
        let mut traced = HashMap::new();
        for (route, offsets) in resources {
            let Some(resource) = route_exact_triplet(route) else {
                continue;
            };
            if has_rows(&txn, &resource, offsets)? {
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
}
