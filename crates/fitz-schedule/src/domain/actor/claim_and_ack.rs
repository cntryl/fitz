use super::model::{FastMap, PendingClaim, PendingScheduleFire, ScheduleActor};
use crate::domain::list_wire_budget::{
    list_entry_bytes, list_page_bytes, MAX_SCHEDULE_RESPONSE_PAYLOAD_BYTES,
};
use crate::domain::protocol::ScheduleListEntry;
use crate::domain::store::{
    PersistedPendingFireClaim, ScheduleAckDefinition, ScheduleFireClaim,
    SchedulePendingFireClaimAck, SchedulePersistence, SchedulePersistenceError,
};
#[cfg(any(test, feature = "test-support", feature = "benchkit"))]
use bytes::Bytes;
use rustc_hash::FxBuildHasher;
use std::cmp::Reverse;
use std::collections::{binary_heap::PeekMut, Bound, HashMap};
use std::hash::Hasher;
use std::sync::Arc;
use tracing::{debug, warn};

fn persist_claim_batch<P: SchedulePersistence>(
    persistence: &P,
    family_id: u64,
    claims: &[ScheduleFireClaim<'_>],
    write_policy: fitz_storage::domains::WritePolicy,
) -> Result<(), SchedulePersistenceError> {
    persistence.persist_claims(family_id, claims, write_policy)
}

fn acknowledge_claim_batch<P: SchedulePersistence>(
    persistence: &P,
    family_id: u64,
    claims: &[SchedulePendingFireClaimAck<'_>],
    write_policy: fitz_storage::domains::WritePolicy,
) -> Result<(), SchedulePersistenceError> {
    persistence.acknowledge_claims(family_id, claims, write_policy)
}

/// What a claim adds to its transaction: the timing of the definition, and the
/// pending row with a copy of the payload.
fn claim_commit_bytes(route: &str, payload: &[u8]) -> usize {
    super::row_commit_bytes(route.len(), 0) + super::row_commit_bytes(route.len(), payload.len())
}

/// What became of one claim transaction.
enum ClaimCommit {
    Stored,
    /// Storage has no room for a transaction of this size, and stored nothing.
    /// Smaller ones may still fit.
    TooLarge(ClaimFailure),
    Failed(ClaimFailure),
}

pub(super) struct ClaimFailure {
    pub(super) error: String,
    pub(super) out_of_memory: bool,
}

/// Starts a list position that is not a route.
const SHORT_LIST_POSITION_MARKER: char = '#';

const SHORT_LIST_POSITION_BYTES: usize = 1 + 16;

/// Names a route by its hash, for a page that has no room to name it in full.
/// Only one large entry with a long route, stored before CREATE counted the
/// continuation, can fill a page that far.
fn short_list_position(route: &str) -> String {
    let mut hasher = rustc_hash::FxHasher::default();
    hasher.write(route.as_bytes());
    format!("{SHORT_LIST_POSITION_MARKER}{:016x}", hasher.finish())
}

/// One page of schedule definitions: entries, whether more remain, and the
/// continuation cursor.
pub(crate) type ScheduleListPage = (Arc<Vec<Arc<ScheduleListEntry>>>, bool, Option<String>);

impl ScheduleActor {
    pub(crate) fn unknown_commit_generation(&self) -> u64 {
        self.store.unknown_commit_generation()
    }

    pub(crate) fn reconcile_unknown_commit(&mut self) -> Result<bool, String> {
        if self.reconciled_commit_generation == self.store.unknown_commit_generation() {
            return Ok(false);
        }
        // Every scan and request retries a failed reload. Log only the changes.
        let was_failing = self.reload_failing;
        if let Err(error) = self.reload_from_store() {
            self.reload_failing = true;
            if !was_failing {
                warn!(route_family = self.family.id(), %error, "Schedule state cannot be reloaded after an unknown commit outcome; nothing in this family fires until it can");
            }
            return Err(error);
        }
        if was_failing {
            warn!(
                route_family = self.family.id(),
                "Schedule state reloaded; this family fires again"
            );
        }
        Ok(true)
    }

    /// Catch up with storage after a failed write, and return the error of that
    /// write. A failed reload logs its own error, and the next request or scan
    /// tries it again.
    pub(super) fn reconcile_after_failed_write(&mut self, error: String) -> String {
        let _ = self.reconcile_unknown_commit();
        error
    }

    pub(super) fn insert_pending_claim(
        &mut self,
        fire_ms: u64,
        route: Arc<str>,
        claim: PendingClaim,
    ) {
        self.pending_fire_times_by_route
            .entry(Arc::clone(&route))
            .or_default()
            .insert(fire_ms);
        self.pending_claimed_occurrences
            .insert((fire_ms, route), claim);
    }

    pub(super) fn pending_fire_times_for_route(&self, route: &str) -> Vec<u64> {
        self.pending_fire_times_by_route
            .get(route)
            .map_or_default(|fire_times| fire_times.iter().copied().collect())
    }

    pub(super) fn remove_pending_claim(&mut self, claim: &(u64, Arc<str>)) -> bool {
        let removed = self.pending_claimed_occurrences.remove(claim).is_some();
        if !removed {
            return false;
        }

        let (fire_ms, route) = claim;
        let remove_route =
            self.pending_fire_times_by_route
                .get_mut(route)
                .is_some_and(|fire_times| {
                    fire_times.remove(fire_ms);
                    fire_times.is_empty()
                });
        if remove_route {
            self.pending_fire_times_by_route.remove(route);
        }
        true
    }

    pub(super) fn remove_pending_claims_for_route(&mut self, route: &str) {
        let Some((route, fire_times)) = self.pending_fire_times_by_route.remove_entry(route) else {
            return;
        };
        for fire_ms in fire_times {
            self.pending_claimed_occurrences
                .remove(&(fire_ms, Arc::clone(&route)));
        }
    }

    /// # Errors
    ///
    /// Returns the offending route when a stored definition is too large to
    /// appear in any list response. Creation refuses such definitions, so this
    /// only covers entries stored before that check existed. Leaving one out
    /// would hide it, so the error names the schedule to cancel.
    pub fn list_entries(
        &mut self,
        cursor: Option<&str>,
        limit: u64,
    ) -> Result<ScheduleListPage, String> {
        const MAX_LIMIT: usize = 1_000;
        let take = usize::try_from(limit)
            .unwrap_or(MAX_LIMIT)
            .clamp(1, MAX_LIMIT);
        let family_prefix = format!("schedule-list-v1:{}:", self.family.as_u64());
        // An empty, foreign-family, or unprefixed cursor lists from the first
        // page, as LIST always has; only a cursor naming a route in this
        // family continues after that route (even if it was since deleted).
        let after = cursor
            .and_then(|value| value.strip_prefix(&family_prefix))
            .and_then(|position| self.list_position(position));
        let mut following = self
            .routes
            .range::<str, _>((
                after.map_or(Bound::Unbounded, Bound::Excluded),
                Bound::Unbounded,
            ))
            .filter_map(|route| self.schedules.get(route))
            .map(|schedule| &schedule.entry)
            .peekable();

        let mut entries: Vec<Arc<ScheduleListEntry>> = Vec::new();
        let mut entry_bytes = 0;
        while let Some(entry) = following.peek().filter(|_| entries.len() < take) {
            let with_entry =
                entry_bytes + list_entry_bytes(&entry.route, &entry.cron, entry.payload.len());
            // The first entry always fits with a short continuation, unless it
            // is too large for any page.
            let continuation_len = if entries.is_empty() {
                family_prefix.len() + SHORT_LIST_POSITION_BYTES
            } else {
                family_prefix.len() + entry.route.len()
            };
            let page_bytes = list_page_bytes(with_entry, continuation_len);
            if page_bytes > MAX_SCHEDULE_RESPONSE_PAYLOAD_BYTES {
                if entries.is_empty() {
                    return Err(format!(
                        "schedule {} needs a list response of {page_bytes} bytes, exceeding the \
                         {MAX_SCHEDULE_RESPONSE_PAYLOAD_BYTES}-byte limit",
                        entry.route
                    ));
                }
                break;
            }
            entry_bytes = with_entry;
            entries.push(Arc::clone(entry));
            following.next();
        }

        let has_more = following.peek().is_some();
        let continuation = entries.last().filter(|_| has_more).map(|last| {
            let position_len = family_prefix.len() + last.route.len();
            if list_page_bytes(entry_bytes, position_len) <= MAX_SCHEDULE_RESPONSE_PAYLOAD_BYTES {
                format!("{family_prefix}{}", last.route)
            } else {
                format!("{family_prefix}{}", short_list_position(&last.route))
            }
        });
        Ok((Arc::new(entries), has_more, continuation))
    }

    /// The route after which a page starts, or `None` for the first page.
    fn list_position<'a>(&'a self, position: &'a str) -> Option<&'a str> {
        if position.starts_with(SHORT_LIST_POSITION_MARKER) {
            return self
                .routes
                .iter()
                .map(|route| &**route)
                .find(|route| short_list_position(route) == position);
        }
        (!position.is_empty()).then_some(position)
    }

    fn store_claims_for<'a>(
        &'a self,
        to_reschedule: &'a [PendingScheduleFire],
        claimed_at_ms: u64,
    ) -> Vec<ScheduleFireClaim<'a>> {
        to_reschedule
            .iter()
            .filter_map(|item| {
                let schedule = self.schedules.get(&item.route)?;

                Some(ScheduleFireClaim {
                    route: &item.route,
                    cron: &schedule.entry.cron,
                    delivery_mode: schedule.entry.delivery_mode,
                    payload: &schedule.entry.payload,
                    claimed_at_ms,
                    next_fire_ms: item.next_fire_ms,
                    previous_fire_ms: item.previous_fire_ms,
                    last_fire_ms: schedule.last_fire_ms,
                    executions_total: schedule.executions_total,
                })
            })
            .collect()
    }

    /// Take the due occurrences for one transaction off the heap, at most `limit`,
    /// and tell whether more may be due. Entries left behind by a cancelled or
    /// changed schedule do not count, so they can neither shrink a transaction nor
    /// end a burst early. The first occurrence always fits, whatever its size.
    fn pop_due_from_heap(
        &mut self,
        now_ms: u64,
        limit: usize,
        max_bytes: usize,
    ) -> (Vec<(u64, Arc<str>)>, bool) {
        let mut popped: Vec<(u64, Arc<str>)> = Vec::with_capacity(limit);
        let mut commit_bytes = 0;
        while popped.len() < limit {
            let Some(next) = self.ready_heap.peek_mut() else {
                return (popped, false);
            };
            let (Reverse(fire_ms), route) = &*next;
            if *fire_ms > now_ms {
                return (popped, false);
            }
            let current = self
                .schedules
                .get(route)
                .filter(|schedule| schedule.next_fire_ms == *fire_ms);
            // Equal entries leave the heap one after the other.
            let repeated = popped
                .last()
                .is_some_and(|(last_ms, last)| last_ms == fire_ms && last == route);
            let Some(schedule) = current.filter(|_| !repeated) else {
                PeekMut::pop(next);
                continue;
            };
            commit_bytes += claim_commit_bytes(route, &schedule.entry.payload);
            if !popped.is_empty() && commit_bytes > max_bytes {
                return (popped, true);
            }
            let (Reverse(fire_ms), route) = PeekMut::pop(next);
            popped.push((fire_ms, route));
        }
        (popped, true)
    }

    fn recompute_next_fires(
        &mut self,
        popped: Vec<(u64, Arc<str>)>,
        now_ms: u64,
    ) -> Vec<PendingScheduleFire> {
        let mut rescheduled = Vec::with_capacity(popped.len());
        for (previous_fire_ms, route) in popped {
            let Some(schedule) = self.schedules.get(&route) else {
                continue;
            };
            match schedule.cron.next_fire_ms(now_ms) {
                Ok(next_fire_ms) => rescheduled.push(PendingScheduleFire {
                    route,
                    next_fire_ms,
                    previous_fire_ms,
                }),
                Err(error) => {
                    warn!(%route, cron = %schedule.entry.cron, %error, "Schedule next-fire calculation failed closed");
                    self.ready_heap.push((Reverse(previous_fire_ms), route));
                }
            }
        }
        rescheduled
    }

    /// Store the claims in one transaction. Without success they are due again.
    fn persist_claims(
        &mut self,
        claims: &[PendingScheduleFire],
        claimed_at_ms: u64,
    ) -> ClaimCommit {
        let store_items = self.store_claims_for(claims, claimed_at_ms);
        let (mut too_large, mut always, mut out_of_memory) = (false, false, false);
        let result = super::retry_persistence(|| {
            persist_claim_batch(
                &self.store,
                self.family.as_u64(),
                &store_items,
                self.write_policy,
            )
            .inspect_err(|error| {
                too_large = error.is_refused_for_size();
                always = error.exceeds_transaction_limit();
                out_of_memory = error.is_out_of_memory();
            })
        });
        let Err(error) = result else {
            return ClaimCommit::Stored;
        };
        let failure = ClaimFailure {
            error,
            out_of_memory,
        };
        if always {
            self.max_bytes_per_claim_commit = super::MAX_BYTES_PER_COMMIT;
        }
        if !too_large {
            // A reload has already made the claims due again, if they are.
            if self.reconcile_unknown_commit().unwrap_or(false) {
                return ClaimCommit::Failed(failure);
            }
        }
        for item in claims {
            self.ready_heap
                .push((Reverse(item.previous_fire_ms), Arc::clone(&item.route)));
        }
        if too_large {
            ClaimCommit::TooLarge(failure)
        } else {
            ClaimCommit::Failed(failure)
        }
    }

    fn apply_claims_to_state(
        &mut self,
        claims: Vec<PendingScheduleFire>,
        claimed_at_ms: u64,
    ) -> Vec<PersistedPendingFireClaim> {
        let mut claimed = Vec::with_capacity(claims.len());
        for item in claims {
            let Some(schedule) = self.schedules.get_mut(&item.route) else {
                continue;
            };
            schedule.next_fire_ms = item.next_fire_ms;
            let payload = schedule.entry.payload.clone();
            let delivery_mode = schedule.entry.delivery_mode;
            self.admin_changed_routes.insert(Arc::clone(&item.route));
            self.ready_heap
                .push((Reverse(item.next_fire_ms), Arc::clone(&item.route)));
            self.insert_pending_claim(
                item.previous_fire_ms,
                Arc::clone(&item.route),
                PendingClaim {
                    payload: payload.clone(),
                    delivery_mode,
                    claimed_at_ms,
                },
            );
            debug!(
                route = %item.route,
                fire_ms = item.previous_fire_ms,
                next_fire_ms = item.next_fire_ms,
                "Schedule occurrence claimed"
            );
            claimed.push(PersistedPendingFireClaim {
                route: item.route,
                payload,
                delivery_mode,
                claimed_at_ms,
                fire_ms: item.previous_fire_ms,
            });
        }
        claimed
    }

    /// Claim up to `MAX_DUE_CLAIMS_PER_SCAN` occurrences in one transaction, or in
    /// several small ones where storage has no room for a large one. Any other
    /// failure ends the scan.
    fn claim_due_fires_at(&mut self, now_ms: u64) -> Vec<PersistedPendingFireClaim> {
        let mut claimed = Vec::new();
        let mut max_bytes = self.max_bytes_per_claim_commit;
        loop {
            let limit = super::MAX_DUE_CLAIMS_PER_SCAN - claimed.len();
            let (popped, more_due) = self.pop_due_from_heap(now_ms, limit, max_bytes);
            let to_reschedule = self.recompute_next_fires(popped, now_ms);
            if to_reschedule.is_empty() {
                let now = self.clock.now_instant();
                self.claim_outage.end(self.family, now);
            }
            // Schedules whose next fire cannot be computed stay due, and must not
            // keep a burst going.
            let stored = !to_reschedule.is_empty()
                && match self.persist_claims(&to_reschedule, now_ms) {
                    ClaimCommit::Stored => {
                        let now = self.clock.now_instant();
                        self.claim_outage.end(self.family, now);
                        true
                    }
                    ClaimCommit::TooLarge(_) if max_bytes > super::MAX_BYTES_PER_COMMIT => {
                        max_bytes = super::MAX_BYTES_PER_COMMIT;
                        continue;
                    }
                    ClaimCommit::TooLarge(failure) | ClaimCommit::Failed(failure) => {
                        let now = self.clock.now_instant();
                        self.claim_outage.claim_failed(self.family, now, &failure);
                        false
                    }
                };
            self.due_backlog = stored && more_due;
            if stored {
                claimed.extend(self.apply_claims_to_state(to_reschedule, now_ms));
            }
            if !self.due_backlog || claimed.len() >= super::MAX_DUE_CLAIMS_PER_SCAN {
                return claimed;
            }
        }
    }

    pub(crate) fn claim_due_fires(&mut self) -> Vec<PersistedPendingFireClaim> {
        if self.reconcile_unknown_commit().is_err() {
            return Vec::new();
        }
        let now = self.clock.now_instant();
        let continues_burst = std::mem::take(&mut self.due_backlog);
        if !continues_burst && now.duration_since(self.last_scan_time) < self.scan_dedup_window {
            return Vec::new();
        }
        self.last_scan_time = now;
        self.claim_due_fires_at(self.clock.now_epoch_ms())
    }

    /// A claim can fail to reload the family partway through a scan.
    pub(crate) fn reload_failed(&self) -> bool {
        self.reload_failing
    }

    /// Whether the last scan stopped at its limit with work possibly left.
    pub(crate) fn has_due_backlog(&self) -> bool {
        self.due_backlog
    }

    /// Whether a schedule is due that no scan has claimed.
    pub(crate) fn has_due_schedule(&self) -> bool {
        self.ready_heap
            .peek()
            .is_some_and(|(Reverse(fire_ms), _)| *fire_ms <= self.clock.now_epoch_ms())
    }

    /// Claim what is due at `now_ms`, whenever the last scan was.
    #[cfg(test)]
    pub(super) fn collect_due_occurrences_for_publish_at(
        &mut self,
        now_ms: u64,
    ) -> Vec<(String, Bytes)> {
        self.due_backlog = false;
        self.claim_due_fires_at(now_ms)
            .into_iter()
            .map(|item| (item.route.to_string(), item.payload))
            .collect()
    }

    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    pub fn collect_due_occurrences_for_publish(&mut self) -> Vec<(String, Bytes)> {
        self.claim_due_fires()
            .into_iter()
            .map(|item| (item.route.to_string(), item.payload))
            .collect()
    }

    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    #[doc(hidden)]
    pub fn bench_claim_due_fires(&mut self) -> Vec<PersistedPendingFireClaim> {
        self.claim_due_fires()
    }

    pub(crate) fn pending_claimed_occurrences_for_publish(&self) -> Vec<PersistedPendingFireClaim> {
        self.pending_claimed_occurrences
            .iter()
            .map(|((fire_ms, route), claim)| PersistedPendingFireClaim {
                route: Arc::clone(route),
                payload: claim.payload.clone(),
                delivery_mode: claim.delivery_mode,
                claimed_at_ms: claim.claimed_at_ms,
                fire_ms: *fire_ms,
            })
            .collect()
    }

    pub(crate) fn admin_pending_claims(
        &self,
    ) -> Vec<crate::control::admin::SchedulePendingClaimInfo> {
        self.pending_claimed_occurrences
            .iter()
            .map(
                |((fire_ms, route), claim)| crate::control::admin::SchedulePendingClaimInfo {
                    route_family: self.family.as_u64(),
                    route: route.to_string(),
                    delivery_mode: claim.delivery_mode,
                    fire_ms: *fire_ms,
                    claimed_at_ms: claim.claimed_at_ms,
                },
            )
            .collect()
    }

    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    #[doc(hidden)]
    #[must_use]
    pub fn bench_pending_claimed_occurrences_for_publish(&self) -> Vec<PersistedPendingFireClaim> {
        self.pending_claimed_occurrences_for_publish()
    }

    /// Acknowledges occurrences handed off to the live publish path.
    /// Returns `(acked_count, acknowledged_at_ms)`.
    /// `acknowledged_at_ms` is only meaningful when `acked_count > 0`.
    ///
    /// # Errors
    ///
    /// Returns an error when the pending-claim acknowledgement batch cannot be
    /// persisted.
    pub(crate) fn ack_pending_fire_claims(
        &mut self,
        handed_off_occurrences: &[(u64, Arc<str>)],
    ) -> Result<(usize, u64), String> {
        if handed_off_occurrences.is_empty() {
            return Ok((0, 0));
        }

        let acknowledged_at_ms = self.clock.now_epoch_ms();
        let mut acknowledgement_counts: FastMap<&str, u64> =
            HashMap::with_capacity_and_hasher(handed_off_occurrences.len(), FxBuildHasher);
        // `handed_off_occurrences` comes from the pending-claim BTreeMap in ascending
        // `(fire_ms, route)` order. Preserve that order: each per-route running count below must
        // describe the number of earlier occurrences included in this same persisted batch.
        let store_items: Vec<_> = handed_off_occurrences
            .iter()
            .map(|(fire_ms, route)| {
                let route: &str = route;
                let definition = self.schedules.get(route).map(|schedule| {
                    let acknowledgement_count = acknowledgement_counts.entry(route).or_insert(0);
                    *acknowledgement_count = acknowledgement_count.saturating_add(1);

                    ScheduleAckDefinition {
                        next_fire_ms: schedule.next_fire_ms,
                        cron: &schedule.entry.cron,
                        payload: &schedule.entry.payload,
                        executions_total: schedule
                            .executions_total
                            .saturating_add(*acknowledgement_count),
                    }
                });

                SchedulePendingFireClaimAck {
                    route,
                    fire_ms: *fire_ms,
                    acknowledged_at_ms,
                    definition,
                }
            })
            .collect();

        if let Err(error) = super::retry_persistence(|| {
            acknowledge_claim_batch(
                &self.store,
                self.family.as_u64(),
                &store_items,
                self.write_policy,
            )
        }) {
            return Err(self.reconcile_after_failed_write(error));
        }

        let mut acked = 0;
        for claim in handed_off_occurrences {
            if self.remove_pending_claim(claim) {
                let route = &claim.1;
                if let Some(schedule) = self.schedules.get_mut(route) {
                    schedule.last_fire_ms = Some(acknowledged_at_ms);
                    schedule.executions_total = schedule.executions_total.saturating_add(1);
                    self.admin_changed_routes.insert(Arc::clone(route));
                }
                acked += 1;
            }
        }

        Ok((acked, acknowledged_at_ms))
    }

    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    #[doc(hidden)]
    pub fn bench_ack_pending_fire_claims(
        &mut self,
        delivered: &[(u64, Arc<str>)],
    ) -> Result<(usize, u64), String> {
        self.ack_pending_fire_claims(delivered)
    }

    pub(crate) fn pending_fire_count(&self) -> usize {
        self.pending_claimed_occurrences.len()
    }

    pub(crate) fn oldest_pending_claim_age_seconds(&self, now_epoch_ms: u64) -> u64 {
        self.pending_claimed_occurrences
            .values()
            .map(|claim| now_epoch_ms.saturating_sub(claim.claimed_at_ms) / 1_000)
            .max()
            .unwrap_or(0)
    }

    /// Returns all acknowledged live-handoff timestamps after `cutoff_ms`.
    /// Used by the sink to seed its rolling-window acknowledgement counter on startup.
    pub(crate) fn last_fire_timestamps_since(&self, cutoff_ms: u64) -> Vec<u64> {
        self.schedules
            .values()
            .filter_map(|def| def.last_fire_ms)
            .filter(|&ts| ts > cutoff_ms)
            .collect()
    }

    pub(crate) fn overdue_normalization_count(&self) -> u64 {
        self.overdue_normalizations
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fitz_core::runtime::routing::RouteFamily;

    struct FailingPersistence;

    impl SchedulePersistence for FailingPersistence {
        fn persist_claims(
            &self,
            _family_id: u64,
            _claims: &[ScheduleFireClaim<'_>],
            _write_policy: fitz_storage::domains::WritePolicy,
        ) -> Result<(), SchedulePersistenceError> {
            Err("claim failed".to_string().into())
        }

        fn acknowledge_claims(
            &self,
            _family_id: u64,
            _claims: &[SchedulePendingFireClaimAck<'_>],
            _write_policy: fitz_storage::domains::WritePolicy,
        ) -> Result<(), SchedulePersistenceError> {
            Err("ack failed".to_string().into())
        }
    }

    #[test]
    fn should_surface_claim_error_from_fake_persistence() {
        // Arrange
        let persistence = FailingPersistence;
        let claims = [];

        // Act
        let result = persist_claim_batch(
            &persistence,
            1,
            &claims,
            fitz_storage::domains::WritePolicy::Buffered,
        );

        // Assert
        assert_eq!(
            result.map_err(|error| error.to_string()),
            Err("claim failed".to_string())
        );
    }

    #[test]
    fn should_surface_ack_error_from_fake_persistence() {
        // Arrange
        let persistence = FailingPersistence;
        let claims = [];

        // Act
        let result = acknowledge_claim_batch(
            &persistence,
            1,
            &claims,
            fitz_storage::domains::WritePolicy::Buffered,
        );

        // Assert
        assert_eq!(
            result.map_err(|error| error.to_string()),
            Err("ack failed".to_string())
        );
    }

    #[test]
    fn should_skip_claim_persistence_item_when_schedule_disappears() {
        // Arrange
        let actor = ScheduleActor::new(
            RouteFamily::new(1),
            crate::domain::ScheduleStore::new(crate::testkit::create_test_engine_with_cfs(vec![1])),
            fitz_storage::domains::WritePolicy::Buffered,
        );
        let pending = [PendingScheduleFire {
            route: "schedule://acme/jobs/missing/run".into(),
            next_fire_ms: 2,
            previous_fire_ms: 1,
        }];

        // Act
        let claims = actor.store_claims_for(&pending, 1);

        // Assert
        assert!(claims.is_empty());
    }
}
