use super::model::{
    FastMap, FastSet, PendingClaim, PendingDefinition, ScheduleActor, ScheduleDef, StoredFireTimes,
};
#[cfg(any(test, feature = "test-support", feature = "benchkit"))]
use crate::control::admin::ScheduleInfo;
use crate::control::admin::{ScheduleIdentity, ScheduleRow};
use crate::domain::cron::CronSchedule;
use crate::domain::protocol::ScheduleCreateEntry;
use crate::domain::route_grammar::parse_concrete_schedule_route;
use crate::domain::store::{
    LoadedSchedules, PersistedSchedule, ScheduleNormalization, SchedulePersistenceError,
    ScheduleStore,
};
use fitz_core::runtime::clock::{Clock, SystemClock};
use fitz_core::runtime::routing::RouteFamily;
use fitz_core::runtime::utc::{from_epoch_ms, MAX_TIMESTAMP};
use rustc_hash::FxBuildHasher;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap};
use std::sync::Arc;
use std::time::Instant;
use time::UtcDateTime;

/// How far back the wall clock may step across a restart before an occurrence
/// that already fired can fire again.
const CLOCK_STEP_TOLERANCE_MS: u64 = 5 * 60 * 1_000;

/// Older brokers could store a fire time a millisecond off its minute. Half a
/// minute is the largest distance at which the intended minute is certain.
const HALF_MINUTE_MS: u64 = 30_000;

/// Definitions whose stored fire time a start had to change.
#[derive(Default)]
struct ResumedFireTimes {
    moved: Vec<ScheduleNormalization>,
    /// How many of them were too far ahead.
    moved_back: usize,
}

/// When a definition fires next after a restart at `now_ms`.
///
/// Normally that is its stored time. A stored time that passed while the broker
/// was down is skipped. One that a clock running ahead put too far into the
/// future is moved back, unless it is so close that the clock may just have
/// stepped back after the occurrence fired.
fn resumed_fire_ms(cron: &CronSchedule, stored_ms: u64, now_ms: u64) -> Result<u64, String> {
    let next = cron.next_fire_ms(now_ms)?;
    let latest_plausible = cron.next_fire_ms(now_ms.saturating_add(CLOCK_STEP_TOLERANCE_MS))?;
    if stored_ms <= next || stored_ms > latest_plausible + HALF_MINUTE_MS {
        return Ok(next);
    }
    cron.next_fire_ms(stored_ms - HALF_MINUTE_MS)
}

impl ScheduleActor {
    pub(super) const READY_HEAP_REBUILD_SLACK: usize = 32;

    /// # Errors
    ///
    /// Returns an error when schedule storage initialization or preload fails.
    pub fn try_new(
        family: RouteFamily,
        store: ScheduleStore,
        write_policy: fitz_storage::domains::WritePolicy,
    ) -> Result<Self, String> {
        Self::try_new_with_clock(family, store, write_policy, Arc::new(SystemClock))
    }

    /// # Errors
    ///
    /// Returns an error when schedule storage initialization or preload fails.
    pub fn try_new_with_clock(
        family: RouteFamily,
        store: ScheduleStore,
        write_policy: fitz_storage::domains::WritePolicy,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, String> {
        let now = clock.now_instant();
        let mut actor = Self::unloaded(family, store, write_policy, clock, now);
        actor.preload_from_store(StoredFireTimes::Resume)?;
        Ok(actor)
    }

    /// # Panics
    ///
    /// Panics when schedule actor startup fails.
    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    #[must_use]
    pub fn new(
        family: RouteFamily,
        store: ScheduleStore,
        write_policy: fitz_storage::domains::WritePolicy,
    ) -> Self {
        Self::try_new(family, store, write_policy).expect("schedule actor startup should succeed")
    }

    /// # Panics
    ///
    /// Panics when schedule actor startup fails.
    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    #[must_use]
    pub fn new_with_clock(
        family: RouteFamily,
        store: ScheduleStore,
        write_policy: fitz_storage::domains::WritePolicy,
        clock: Arc<dyn Clock>,
    ) -> Self {
        Self::try_new_with_clock(family, store, write_policy, clock)
            .expect("schedule actor startup should succeed")
    }

    /// Replace this running actor's state with what storage holds.
    ///
    /// The commit that made this necessary may still be waiting in the engine,
    /// so a barrier commit goes first: once it succeeds, the lost commit has
    /// either applied or never will, and the read below shows which. Changes no
    /// schedule row. On failure `self` stays unchanged and unreconciled, so the
    /// next request or scan tries again.
    ///
    /// # Errors
    ///
    /// Returns a classified error when the barrier cannot be committed or
    /// persisted state cannot be loaded.
    pub(super) fn reload_from_store(&mut self) -> Result<(), String> {
        super::retry_persistence(|| {
            self.store
                .commit_barrier(self.family.as_u64(), self.write_policy)
        })?;
        let mut reloaded = Self::unloaded(
            self.family,
            self.store.clone(),
            self.write_policy,
            self.clock.clone(),
            self.last_scan_time,
        );
        reloaded.overdue_normalizations = self.overdue_normalizations;
        reloaded.due_backlog = self.due_backlog;
        reloaded.max_bytes_per_claim_commit = self.max_bytes_per_claim_commit;
        reloaded.claim_outage = self.claim_outage;
        reloaded.preload_from_store(StoredFireTimes::Keep)?;
        *self = reloaded;
        Ok(())
    }

    fn unloaded(
        family: RouteFamily,
        store: ScheduleStore,
        write_policy: fitz_storage::domains::WritePolicy,
        clock: Arc<dyn Clock>,
        last_scan_time: Instant,
    ) -> Self {
        Self {
            family,
            reconciled_commit_generation: store.unknown_commit_generation(),
            reload_failing: false,
            store,
            schedules: HashMap::with_capacity_and_hasher(128, FxBuildHasher),
            routes: BTreeSet::new(),
            crons: FastMap::default(),
            admin_changed_routes: FastSet::default(),
            admin_projection_reset: true,
            write_policy,
            last_scan_time,
            scan_dedup_window: super::SCAN_DEDUP_WINDOW,
            due_backlog: false,
            max_bytes_per_claim_commit: usize::MAX,
            claim_outage: super::claim_outage::ClaimOutage::default(),
            ready_heap: BinaryHeap::new(),
            pending_claimed_occurrences: BTreeMap::new(),
            pending_fire_times_by_route: HashMap::with_capacity_and_hasher(32, FxBuildHasher),
            clock,
            overdue_normalizations: 0,
        }
    }

    /// # Errors
    ///
    /// Returns an error when persisted schedules cannot be loaded, parsed, or
    /// normalized, or when pending claimed occurrences cannot be loaded.
    pub(super) fn preload_from_store(&mut self, fire_times: StoredFireTimes) -> Result<(), String> {
        let now_ms = self.clock.now_epoch_ms();
        let LoadedSchedules {
            schedules,
            obsolete_due_keys,
        } = self.store.load_all(self.family.as_u64())?;
        let mut resumed = ResumedFireTimes::default();
        for schedule in schedules {
            // A stored row this broker cannot use is a backend failure, not a bad request.
            self.preload_schedule(schedule, now_ms, fire_times, &mut resumed)
                .map_err(SchedulePersistenceError::from)?;
        }
        if fire_times == StoredFireTimes::Resume {
            self.persist_startup_rows(&resumed.moved, &obsolete_due_keys)?;
            if resumed.moved_back > 0 {
                tracing::warn!(
                    route_family = self.family.id(),
                    schedules = resumed.moved_back,
                    "Stored fire times were too far ahead, as after a start with a wrong clock; these schedules resume at their next cron time"
                );
            }
        }
        self.preload_pending_fire_claims()?;

        Ok(())
    }

    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    #[must_use]
    pub fn admin_snapshot(&self) -> Vec<ScheduleInfo> {
        let mut snapshot: Vec<_> = self.admin_rows().collect();
        snapshot.sort_by(|left, right| left.0.cmp(&right.0));
        snapshot
            .into_iter()
            .map(|(identity, row)| row.info(&identity))
            .collect()
    }

    pub(crate) fn publish_admin_changes(&mut self, model: &crate::control::admin::AdminReadModel) {
        let changed = std::mem::take(&mut self.admin_changed_routes);
        if std::mem::take(&mut self.admin_projection_reset) {
            model.replace_schedule_family(self.family.as_u64(), self.admin_rows());
            return;
        }
        for route in changed {
            let Some(identity) = self.admin_identity(&route) else {
                continue;
            };
            if let Some(schedule) = self.schedules.get(&route) {
                model.upsert_schedule_row(identity, Self::admin_row(schedule));
            } else {
                model.remove_schedule_row(&identity);
            }
        }
    }

    fn admin_rows(&self) -> impl Iterator<Item = (ScheduleIdentity, ScheduleRow)> + '_ {
        self.schedules.iter().filter_map(|(route, schedule)| {
            Some((self.admin_identity(route)?, Self::admin_row(schedule)))
        })
    }

    /// `None` only for a route that is not concrete, and no such route is stored.
    fn admin_identity(&self, route: &str) -> Option<ScheduleIdentity> {
        let route = parse_concrete_schedule_route(route).ok()?;
        Some((
            self.family.as_u64(),
            route.realm.to_string(),
            route.area.to_string(),
            route.resource.to_string(),
            route.operation.to_string(),
        ))
    }

    fn admin_row(schedule: &ScheduleDef) -> ScheduleRow {
        ScheduleRow {
            cron: Arc::clone(&schedule.entry.cron),
            delivery_mode: schedule.entry.delivery_mode,
            next_run: Self::timestamp(schedule.next_fire_ms),
            last_run: schedule.last_fire_ms.map(Self::timestamp),
            executions_total: schedule.executions_total,
            enabled: true,
        }
    }

    fn timestamp(epoch_ms: u64) -> UtcDateTime {
        i64::try_from(epoch_ms)
            .ok()
            .and_then(from_epoch_ms)
            .unwrap_or(MAX_TIMESTAMP)
    }

    fn preload_schedule(
        &mut self,
        schedule: PersistedSchedule,
        now_ms: u64,
        fire_times: StoredFireTimes,
        resumed: &mut ResumedFireTimes,
    ) -> Result<(), String> {
        let PersistedSchedule {
            route,
            cron: expression,
            delivery_mode,
            payload,
            next_fire_ms: stored_ms,
            last_fire_ms,
            executions_total,
        } = schedule;
        parse_concrete_schedule_route(&route)?;
        let cron = self.parsed_cron_for(&expression).map_err(|error| {
            format!(
                "parse persisted schedule cron failed for {route} with cron {expression:?}: {error}"
            )
        })?;

        let next_fire_ms = match fire_times {
            StoredFireTimes::Keep => stored_ms,
            StoredFireTimes::Resume => {
                resumed_fire_ms(&cron, stored_ms, now_ms).map_err(|error| {
                    format!(
                        "resume persisted schedule failed for route {route} with cron {expression:?}: {error}"
                    )
                })?
            }
        };
        if next_fire_ms != stored_ms {
            self.overdue_normalizations += u64::from(stored_ms <= now_ms);
            resumed.moved_back += usize::from(next_fire_ms + HALF_MINUTE_MS < stored_ms);
            resumed.moved.push(ScheduleNormalization {
                route: route.clone(),
                next_fire_ms,
                last_fire_ms,
                executions_total,
            });
        }
        self.insert_definition(PendingDefinition {
            entry: ScheduleCreateEntry {
                route,
                cron: expression,
                delivery_mode,
                payload,
            },
            cron,
            next_fire_ms,
            last_fire_ms,
            executions_total,
        });
        Ok(())
    }

    /// Write what startup changed, in bounded transactions. Every batch is
    /// valid on its own, so a start that stops halfway resumes on the next one.
    ///
    /// Nothing reads due rows, so failing to delete them is not a reason to
    /// stop the broker. The next start tries again.
    fn persist_startup_rows(
        &mut self,
        moved: &[ScheduleNormalization],
        obsolete_due_keys: &[Vec<u8>],
    ) -> Result<(), String> {
        let family_id = self.family.as_u64();
        for batch in super::startup_batches(moved, |row| row.route.len()) {
            super::retry_startup_write(|| {
                self.store
                    .normalize_batch(family_id, batch, self.write_policy)
            })?;
        }
        for batch in super::startup_batches(obsolete_due_keys, Vec::len) {
            if let Err(error) = super::retry_startup_write(|| {
                self.store
                    .delete_obsolete_due_keys(family_id, batch, self.write_policy)
            }) {
                tracing::warn!(family_id, %error, "Obsolete schedule due rows were not deleted; the next start tries again");
                break;
            }
        }
        Ok(())
    }

    fn preload_pending_fire_claims(&mut self) -> Result<(), String> {
        for pending_claimed_occurrence in
            self.store.load_pending_fire_claims(self.family.as_u64())?
        {
            let claimed_at_ms = if pending_claimed_occurrence.claimed_at_ms == 0 {
                pending_claimed_occurrence.fire_ms
            } else {
                pending_claimed_occurrence.claimed_at_ms
            };
            self.insert_pending_claim(
                pending_claimed_occurrence.fire_ms,
                pending_claimed_occurrence.route,
                PendingClaim {
                    payload: pending_claimed_occurrence.payload,
                    delivery_mode: pending_claimed_occurrence.delivery_mode,
                    claimed_at_ms,
                },
            );
        }

        Ok(())
    }
}
