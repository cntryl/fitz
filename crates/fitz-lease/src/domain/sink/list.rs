//! Patterned Lease `LIST`: a bounded, paginated read of the current held-lease
//! inventory matching a selector (issue #219 §2).
//!
//! `LIST` never mutates ownership. An exact selector is a direct keyed
//! `BTreeMap` lookup — a zero-or-one read, never paginated. A wildcard scan
//! is materialized eagerly in one atomic pass over exactly the requesting
//! family's keys, narrowed to the realm and area the selector names before its
//! first wildcard (bounded by `LEASE_LIST_MAX_CANDIDATES_PER_SCAN`), and
//! stored as a true point-in-time snapshot; pages are then drained off it
//! without ever re-reading `core.leases`. A cursor from a different
//! selector, `RouteFamily`, unknown/evicted snapshot, wrong offset, or a
//! prior broker lifetime fails explicitly (`InvalidListCursor`) rather than
//! silently narrowing or restarting the read. See `LeaseListSnapshot` in
//! `model.rs` for the full consistency contract.

use super::model::{LeaseFamilyRuntime, LeaseListSnapshot};
use crate::calendar::Calendar;
use crate::domain::protocol::{
    LeaseKey, LeaseListCursor, LeaseListItem, LeaseResponse, LEASE_LIST_DEFAULT_PAGE_SIZE,
    LEASE_LIST_MAX_CANDIDATES_PER_SCAN, LEASE_LIST_MAX_PAGE_SIZE,
    LEASE_LIST_MAX_RETAINED_BYTES_PER_SESSION, LEASE_LIST_MAX_RETAINED_BYTES_TOTAL,
    LEASE_LIST_MAX_RETAINED_ITEMS_TOTAL, LEASE_LIST_MAX_SNAPSHOTS,
    LEASE_LIST_MAX_SNAPSHOTS_PER_SESSION, LEASE_LIST_PAGE_BYTE_BUDGET,
};
use fitz_core::runtime::routing::{Route, RouteFamily};
use std::sync::atomic::Ordering;
use std::time::Instant;

fn usize_to_u32_saturating(value: usize) -> u32 {
    u32::try_from(value).unwrap_or(u32::MAX)
}

/// Wire-encoded byte cost of one item, matching `encode_list_page_into` in
/// `lease_codec.rs` exactly: four length-prefixed fields plus
/// three fixed-width ones.
fn encoded_item_bytes(item: &LeaseListItem) -> usize {
    4 + item.route.as_str().len()
        + 4
        + item.owner_id.len()
        + 8 // holder_incarnation
        + 4
        + item.acquired_at.len()
        + 8 // expires_in_secs
        + 4 // renewals
}

/// The realm and area a selector names before its first wildcard. Every match
/// has them, and key order keeps those keys together.
fn literal_scope(pattern_route: &str) -> (Option<&str>, Option<&str>) {
    let path = pattern_route
        .split_once("://")
        .map_or(pattern_route, |(_, path)| path);
    let mut literals = path.split('/').take_while(|segment| !segment.contains('*'));
    (literals.next(), literals.next())
}

impl LeaseFamilyRuntime<'_> {
    pub(super) fn handle_list(
        &mut self,
        family_id: RouteFamily,
        pattern_route: &Route,
        cursor: Option<LeaseListCursor>,
        limit: Option<u32>,
        session_id: u64,
    ) -> LeaseResponse {
        let page_size = limit
            .unwrap_or(LEASE_LIST_DEFAULT_PAGE_SIZE)
            .clamp(1, LEASE_LIST_MAX_PAGE_SIZE) as usize;

        match cursor {
            Some(cursor) => {
                self.continue_list_scan(family_id, pattern_route, cursor, page_size, session_id)
            }
            None => self.start_list_scan(family_id, pattern_route, page_size, session_id),
        }
    }

    /// Commits a page only after its reply was accepted by the caller's
    /// mailbox. On failed delivery, restore a continuation page so its cursor
    /// remains retryable; a failed first page discards its undisclosed cursor.
    pub(super) fn finish_list_response_delivery(
        &mut self,
        family_id: RouteFamily,
        pattern_route: &str,
        cursor: Option<LeaseListCursor>,
        session_id: u64,
        response: &LeaseResponse,
        delivered: bool,
    ) {
        let LeaseResponse::ListPage { items, next_cursor } = response else {
            return;
        };
        let mut snapshots = self.core.list_snapshots.lock();

        match (cursor, delivered) {
            (Some(cursor), false) => {
                let Some(snapshot) = snapshots.get_mut(&cursor.snapshot_id) else {
                    return;
                };
                if snapshot.session_id != session_id
                    || snapshot.family_id != family_id
                    || snapshot.pattern_route != pattern_route
                    || snapshot.served_count
                        != cursor
                            .offset
                            .saturating_add(usize_to_u32_saturating(items.len()))
                {
                    return;
                }
                let restored_bytes = items.iter().map(encoded_item_bytes).sum::<usize>();
                snapshot.items.splice(0..0, items.iter().cloned());
                snapshot.retained_bytes = snapshot.retained_bytes.saturating_add(restored_bytes);
                snapshot.served_count = cursor.offset;
                snapshot.last_touched_at = Instant::now();
            }
            (Some(cursor), true) if next_cursor.is_none() => {
                if snapshots.get(&cursor.snapshot_id).is_some_and(|snapshot| {
                    snapshot.session_id == session_id
                        && snapshot.family_id == family_id
                        && snapshot.pattern_route == pattern_route
                }) {
                    snapshots.remove(&cursor.snapshot_id);
                }
            }
            (None, false) => {
                if let Some(next_cursor) = next_cursor {
                    if snapshots
                        .get(&next_cursor.snapshot_id)
                        .is_some_and(|snapshot| {
                            snapshot.session_id == session_id
                                && snapshot.family_id == family_id
                                && snapshot.pattern_route == pattern_route
                        })
                    {
                        snapshots.remove(&next_cursor.snapshot_id);
                    }
                }
            }
            _ => {}
        }
    }

    fn start_list_scan(
        &mut self,
        family_id: RouteFamily,
        pattern_route: &Route,
        page_size: usize,
        session_id: u64,
    ) -> LeaseResponse {
        // Exact selectors are a zero-or-one keyed read: parse straight to a
        // LeaseKey and look it up directly rather than scanning and
        // pattern-matching the whole family (issue #219 review: exact LIST
        // must use the same keyed-lookup path QUERY does).
        if let Some(key) = LeaseKey::from_route(family_id, pattern_route) {
            let calendar = Calendar::read();
            let hasher = self.core.holder_incarnation_hasher.clone();
            let item = self
                .core
                .leases
                .get(&key)
                .filter(|state| state.expiry > calendar.now)
                .map(|state| Self::to_list_item(&hasher, &key, state, &calendar));
            return LeaseResponse::ListPage {
                items: item.into_iter().collect(),
                next_cursor: None,
            };
        }

        let pattern = match fitz_core::runtime::DomainKind::Lease
            .descriptor()
            .compile_registration_pattern(pattern_route.as_str())
        {
            Ok(pattern) => pattern,
            Err(message) => return LeaseResponse::InvalidListPattern(message),
        };

        // Materialize the full, exact match set in one atomic pass — this
        // is what makes the scan a true point-in-time snapshot (issue #219
        // §2). A selector whose candidate count exceeds the bound fails
        // outright rather than silently doing unbounded work or filling
        // across multiple actor messages, which would let concurrent
        // mutation of the not-yet-examined tail affect the outcome.
        let calendar = Calendar::read();
        let (realm, area) = literal_scope(pattern_route.as_str());
        let first = LeaseKey::from_parts(
            family_id,
            realm.unwrap_or_default(),
            area.unwrap_or_default(),
            "",
        );
        let mut items: Vec<LeaseListItem> = Vec::new();
        let mut captured_bytes = 0_usize;
        let hasher = self.core.holder_incarnation_hasher.clone();
        {
            let candidates = self.core.leases.range(first..).take_while(|(key, _)| {
                key.family == family_id
                    && realm.is_none_or(|realm| key.realm() == realm)
                    && area.is_none_or(|area| key.area() == area)
            });
            for (examined, (key, state)) in candidates.enumerate() {
                if examined >= LEASE_LIST_MAX_CANDIDATES_PER_SCAN {
                    return LeaseResponse::Error(format!(
                        "selector matched too many candidates (over {LEASE_LIST_MAX_CANDIDATES_PER_SCAN}) to scan in one pass; narrow the selector"
                    ));
                }
                // Expiry is checked here (not just at Tick) so a
                // not-yet-swept expired entry is never reported as held,
                // matching Query.
                if state.expiry > calendar.now && pattern.matches_str(key.to_route().as_str()) {
                    let item = Self::to_list_item(&hasher, key, state, &calendar);
                    captured_bytes = captured_bytes.saturating_add(encoded_item_bytes(&item));
                    // One page is returned immediately; only the remainder
                    // is retained. Cap materialization at that page plus the
                    // per-session retained-byte ceiling so the temporary
                    // vector itself cannot grow toward the candidate-count
                    // bound using maximum-sized items.
                    if captured_bytes
                        > LEASE_LIST_MAX_RETAINED_BYTES_PER_SESSION
                            .saturating_add(LEASE_LIST_PAGE_BYTE_BUDGET)
                    {
                        return LeaseResponse::Error(
                            "selector matched too much inventory to snapshot; narrow the selector"
                                .to_string(),
                        );
                    }
                    items.push(item);
                }
            }
        }
        // core.leases's BTreeMap orders by (family, realm, area, resource),
        // which is exactly route order within one family — already sorted.

        self.store_and_serve(
            family_id,
            pattern_route.as_str(),
            items,
            page_size,
            session_id,
        )
    }

    fn continue_list_scan(
        &mut self,
        family_id: RouteFamily,
        pattern_route: &Route,
        cursor: LeaseListCursor,
        page_size: usize,
        session_id: u64,
    ) -> LeaseResponse {
        let mut snapshots = self.core.list_snapshots.lock();
        let matches = snapshots.get(&cursor.snapshot_id).is_some_and(|snapshot| {
            snapshot.session_id == session_id
                && snapshot.family_id == family_id
                && snapshot.pattern_route == pattern_route.as_str()
                // The offset must be exactly the next expected one, not
                // merely in bounds: an opaque continuation is not a
                // client-editable seek position (issue #219 review).
                && cursor.offset == snapshot.served_count
        });
        if !matches {
            // A mismatched request (wrong session/family/pattern/offset)
            // never consumes the snapshot: a legitimate retry with the
            // correct request can still resolve it. A snapshot ID that
            // genuinely doesn't exist falls into the same `false` case via
            // `get` returning `None`.
            return LeaseResponse::InvalidListCursor;
        }
        let snapshot = snapshots
            .get_mut(&cursor.snapshot_id)
            .expect("checked present and matching above");
        snapshot.last_touched_at = Instant::now();

        let end = Self::budgeted_page_end(&snapshot.items, page_size);
        let drained_bytes = snapshot.items[..end]
            .iter()
            .map(encoded_item_bytes)
            .sum::<usize>();
        let page: Vec<_> = snapshot.items.drain(..end).collect();
        snapshot.retained_bytes = snapshot.retained_bytes.saturating_sub(drained_bytes);
        snapshot.served_count = snapshot
            .served_count
            .saturating_add(usize_to_u32_saturating(end));

        if snapshot.items.is_empty() {
            LeaseResponse::ListPage {
                items: page,
                next_cursor: None,
            }
        } else {
            let next_cursor = Some(LeaseListCursor {
                snapshot_id: cursor.snapshot_id,
                offset: snapshot.served_count,
            });
            LeaseResponse::ListPage {
                items: page,
                next_cursor,
            }
        }
    }

    /// Slices a byte- and count-bounded first page out of a freshly
    /// materialized item set, then either finishes (no cursor, nothing
    /// retained) or stores the remainder as a snapshot for continuation.
    fn store_and_serve(
        &mut self,
        family_id: RouteFamily,
        pattern_route: &str,
        mut items: Vec<LeaseListItem>,
        page_size: usize,
        session_id: u64,
    ) -> LeaseResponse {
        let end = Self::budgeted_page_end(&items, page_size);
        if end >= items.len() {
            return LeaseResponse::ListPage {
                items,
                next_cursor: None,
            };
        }

        let remainder = items.split_off(end);
        let page = items;
        let served_count = usize_to_u32_saturating(page.len());
        let retained_bytes = remainder.iter().map(encoded_item_bytes).sum::<usize>();

        let Ok(snapshot_id) = self.core.next_list_snapshot_id.try_update(
            Ordering::Relaxed,
            Ordering::Relaxed,
            |current| current.checked_add(1),
        ) else {
            // Snapshot ID space exhausted: serve this page without a
            // cursor rather than issuing one that can never resolve.
            return LeaseResponse::ListPage {
                items: page,
                next_cursor: None,
            };
        };

        let mut snapshots = self.core.list_snapshots.lock();
        if !Self::admit_snapshot(&mut snapshots, session_id, remainder.len(), retained_bytes) {
            return LeaseResponse::Error(
                "LIST remainder exceeds the snapshot limit. Increase the page size or narrow the selector".to_string(),
            );
        }
        snapshots.insert(
            snapshot_id,
            LeaseListSnapshot {
                session_id,
                family_id,
                pattern_route: pattern_route.to_string(),
                items: remainder,
                retained_bytes,
                served_count,
                last_touched_at: Instant::now(),
            },
        );
        drop(snapshots);

        LeaseResponse::ListPage {
            items: page,
            next_cursor: Some(LeaseListCursor {
                snapshot_id,
                offset: served_count,
            }),
        }
    }

    /// Bounds total memory retained by outstanding `LIST` scans (issue #219
    /// §8) by snapshot count, not-yet-served item count, and bytes. Until the
    /// new snapshot fits, this evicts the least recently touched one: the
    /// session's own while it is over its share, otherwise anyone's. Only a
    /// snapshot that exceeds the limits on its own can still be refused.
    fn admit_snapshot(
        snapshots: &mut std::collections::HashMap<u64, LeaseListSnapshot>,
        session_id: u64,
        incoming_items: usize,
        incoming_bytes: usize,
    ) -> bool {
        if incoming_bytes > LEASE_LIST_MAX_RETAINED_BYTES_PER_SESSION
            || incoming_bytes > LEASE_LIST_MAX_RETAINED_BYTES_TOTAL
            || incoming_items > LEASE_LIST_MAX_RETAINED_ITEMS_TOTAL
        {
            return false;
        }
        loop {
            let total_items: usize = snapshots
                .values()
                .map(|snapshot| snapshot.items.len())
                .sum();
            let total_bytes = snapshots
                .values()
                .map(|snapshot| snapshot.retained_bytes)
                .sum::<usize>();
            let (session_scans, session_bytes) = snapshots
                .values()
                .filter(|snapshot| snapshot.session_id == session_id)
                .fold((0_usize, 0_usize), |(scans, bytes), snapshot| {
                    (scans + 1, bytes.saturating_add(snapshot.retained_bytes))
                });
            let over_own_share = session_scans >= LEASE_LIST_MAX_SNAPSHOTS_PER_SESSION
                || session_bytes.saturating_add(incoming_bytes)
                    > LEASE_LIST_MAX_RETAINED_BYTES_PER_SESSION;
            let fits = !over_own_share
                && snapshots.len() < LEASE_LIST_MAX_SNAPSHOTS
                && total_items.saturating_add(incoming_items)
                    <= LEASE_LIST_MAX_RETAINED_ITEMS_TOTAL
                && total_bytes.saturating_add(incoming_bytes)
                    <= LEASE_LIST_MAX_RETAINED_BYTES_TOTAL;
            if fits {
                return true;
            }
            let Some(&oldest_id) = snapshots
                .iter()
                .filter(|(_, snapshot)| !over_own_share || snapshot.session_id == session_id)
                .min_by_key(|(_, snapshot)| snapshot.last_touched_at)
                .map(|(id, _)| id)
            else {
                // Nothing left to evict and still over budget: the
                // incoming snapshot alone exceeds the total bound.
                return false;
            };
            snapshots.remove(&oldest_id);
            fitz_core::observability::counter_inc("fitz_lease_list_snapshot_evictions_total");
        }
    }

    /// Bounds one page by both item count (`page_size`) and encoded byte
    /// size (`LEASE_LIST_PAGE_BYTE_BUDGET`), returning the exclusive end
    /// index into `items`. Always includes at least one item when one is
    /// available, even if it alone exceeds the byte budget — omitting a
    /// match entirely is not an option. In practice no single item can
    /// exceed the budget: `LEASE_MAX_OWNER_ID_BYTES` bounds every variable-
    /// length field this response encodes.
    fn budgeted_page_end(items: &[LeaseListItem], page_size: usize) -> usize {
        let capped = page_size.min(items.len());
        let mut end = 0;
        let mut bytes = 0_usize;
        while end < capped {
            let item_bytes = encoded_item_bytes(&items[end]);
            if end > 0 && bytes.saturating_add(item_bytes) > LEASE_LIST_PAGE_BYTE_BUDGET {
                break;
            }
            bytes = bytes.saturating_add(item_bytes);
            end += 1;
        }
        end
    }

    fn to_list_item(
        hasher: &std::collections::hash_map::RandomState,
        key: &LeaseKey,
        state: &super::model::SinkLeaseState,
        calendar: &Calendar,
    ) -> LeaseListItem {
        LeaseListItem {
            route: key.to_route(),
            owner_id: crate::domain::protocol::logical_owner_id(&state.record.owner_id).to_string(),
            holder_incarnation: crate::domain::protocol::holder_incarnation(
                hasher,
                state.owner_session_id,
            ),
            acquired_at: calendar.rfc3339(state.record.acquired_at),
            expires_in_secs: state
                .expiry
                .saturating_duration_since(calendar.now)
                .as_secs(),
            renewals: u32::try_from(state.record.renewals()).unwrap_or(u32::MAX),
        }
    }

    /// Removes every `LIST` snapshot owned by `session_id` (disconnect
    /// cleanup — issue #219 §8: an abandoned scan must not outlive the
    /// session that started it).
    pub(super) fn remove_list_snapshots_for_session(&mut self, session_id: u64) {
        self.core
            .list_snapshots
            .lock()
            .retain(|_, snapshot| snapshot.session_id != session_id);
    }

    /// Removes every `LIST` snapshot idle longer than
    /// `LEASE_LIST_SNAPSHOT_IDLE_TTL_SECS`, as a backstop for a session that
    /// fetches one page and then never returns for the rest without ever
    /// disconnecting.
    pub(super) fn sweep_idle_list_snapshots(&mut self) {
        let ttl = std::time::Duration::from_secs(
            crate::domain::protocol::LEASE_LIST_SNAPSHOT_IDLE_TTL_SECS,
        );
        let now = Instant::now();
        self.core
            .list_snapshots
            .lock()
            .retain(|_, snapshot| now.saturating_duration_since(snapshot.last_touched_at) < ttl);
    }
}
