use super::model::{OverdueLoad, PendingClaim, ScheduleActor, ScheduleDef};
use crate::domain::route_grammar::parse_concrete_schedule_route;
use crate::domain::store::{
    LoadedSchedules, PersistedSchedule, ScheduleNormalization, SchedulePersistenceError,
    ScheduleStore,
};
use fitz_core::runtime::clock::{Clock, SystemClock};
use fitz_core::runtime::routing::RouteFamily;
use rustc_hash::FxBuildHasher;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap};
use std::sync::Arc;
use std::time::Instant;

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
        Self::try_new_at_with_clock(family, store, write_policy, clock, now)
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

    #[cfg(test)]
    pub(super) fn try_new_at(
        family: RouteFamily,
        store: ScheduleStore,
        write_policy: fitz_storage::domains::WritePolicy,
        now: Instant,
    ) -> Result<Self, String> {
        Self::try_new_at_with_clock(family, store, write_policy, Arc::new(SystemClock), now)
    }

    pub(super) fn try_new_at_with_clock(
        family: RouteFamily,
        store: ScheduleStore,
        write_policy: fitz_storage::domains::WritePolicy,
        clock: Arc<dyn Clock>,
        now: Instant,
    ) -> Result<Self, String> {
        let mut actor = Self::unloaded(family, store, write_policy, clock, now);
        actor.preload_from_store_at(now, OverdueLoad::SkipForward)?;
        Ok(actor)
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
        reloaded.preload_from_store_at(self.clock.now_instant(), OverdueLoad::KeepDue)?;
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
            cron_cache: HashMap::with_capacity_and_hasher(32, FxBuildHasher),
            cron_cache_order: std::collections::VecDeque::new(),
            list_entries: Vec::new(),
            list_entries_by_route: BTreeMap::new(),
            admin_changed_routes: super::model::FastSet::default(),
            admin_projection_reset: true,
            write_policy,
            last_scan_time,
            scan_dedup_window: super::SCAN_DEDUP_WINDOW,
            due_backlog: false,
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
    pub(super) fn preload_from_store_at(
        &mut self,
        now: Instant,
        overdue: OverdueLoad,
    ) -> Result<(), String> {
        let now_ms = Self::instant_to_ms_at_with_clock(now, now, self.clock.as_ref());
        let LoadedSchedules {
            schedules,
            obsolete_due_keys,
        } = self.store.load_all(self.family.as_u64())?;
        // A stored row this broker cannot use is a backend failure, not a bad request.
        let normalized = self
            .preload_persisted_schedules(schedules, now, now_ms, overdue)
            .map_err(SchedulePersistenceError::from)?;
        if overdue == OverdueLoad::SkipForward {
            self.persist_startup_rows(&normalized, &obsolete_due_keys)?;
        }
        self.preload_pending_fire_claims()?;

        Ok(())
    }

    #[must_use]
    pub fn admin_snapshot(&self) -> Vec<crate::control::admin::ScheduleInfo> {
        let mut snapshot: Vec<_> = self
            .schedules
            .values()
            .map(|schedule| self.admin_entry(schedule))
            .collect();

        snapshot.sort_by(|left, right| {
            (&left.realm, &left.area, &left.resource, &left.operation).cmp(&(
                &right.realm,
                &right.area,
                &right.resource,
                &right.operation,
            ))
        });

        snapshot
    }

    pub(crate) fn publish_admin_changes(&mut self, model: &crate::control::admin::AdminReadModel) {
        if std::mem::take(&mut self.admin_projection_reset) {
            model.replace_schedule_family(self.family.as_u64(), self.admin_snapshot());
            self.admin_changed_routes.clear();
            return;
        }
        for route in std::mem::take(&mut self.admin_changed_routes) {
            if let Some(schedule) = self.schedules.get(&route) {
                model.upsert_schedule(self.admin_entry(schedule));
            } else if let Ok(route) = parse_concrete_schedule_route(&route) {
                model.remove_schedule(
                    self.family.as_u64(),
                    &route.realm,
                    &route.area,
                    &route.resource,
                    &route.operation,
                );
            }
        }
    }

    fn admin_entry(&self, schedule: &ScheduleDef) -> crate::control::admin::ScheduleInfo {
        let route = &schedule.route_parts;
        crate::control::admin::ScheduleInfo {
            route_family: self.family.as_u64(),
            realm: route.realm.clone(),
            area: route.area.clone(),
            resource: route.resource.clone(),
            operation: route.operation.clone(),
            cron: schedule.cron.clone(),
            delivery_mode: schedule.delivery_mode,
            next_run: chrono::DateTime::<chrono::Utc>::from_timestamp_millis(
                Self::u64_to_i64_saturating(schedule.next_fire_ms),
            )
            .map_or_default(|timestamp| timestamp.to_rfc3339()),
            last_run: schedule.last_fire_ms.and_then(|timestamp_ms| {
                chrono::DateTime::<chrono::Utc>::from_timestamp_millis(Self::u64_to_i64_saturating(
                    timestamp_ms,
                ))
                .map(|timestamp| timestamp.to_rfc3339())
            }),
            executions_total: schedule.executions_total,
            enabled: true,
        }
    }

    fn u64_to_i64_saturating(value: u64) -> i64 {
        i64::try_from(value).unwrap_or(i64::MAX)
    }

    fn preload_persisted_schedules(
        &mut self,
        entries: Vec<PersistedSchedule>,
        now: Instant,
        now_ms: u64,
        overdue: OverdueLoad,
    ) -> Result<Vec<ScheduleNormalization>, String> {
        let mut normalized = Vec::new();

        for entry in entries {
            self.preload_schedule_entry(entry, now, now_ms, overdue, &mut normalized)?;
        }

        Ok(normalized)
    }

    fn preload_schedule_entry(
        &mut self,
        entry: PersistedSchedule,
        now: Instant,
        now_ms: u64,
        overdue: OverdueLoad,
        normalized: &mut Vec<ScheduleNormalization>,
    ) -> Result<(), String> {
        let PersistedSchedule {
            route,
            cron,
            delivery_mode,
            payload,
            next_fire_ms: stored_next_fire_ms,
            last_fire_ms,
            executions_total,
        } = entry;
        let route_parts = parse_concrete_schedule_route(&route)?;
        let parsed_cron = self.parsed_cron_for(&cron).map_err(|error| {
            format!("parse persisted schedule cron failed for {route} with cron {cron:?}: {error}")
        })?;

        let skip_forward = overdue == OverdueLoad::SkipForward && stored_next_fire_ms <= now_ms;
        let (next_fire_time, next_fire_ms) = if skip_forward {
            let next_fire_time = parsed_cron
                .try_next_fire_time_with_clock(now, self.clock.as_ref())
                .map_err(|error| {
                    format!(
                        "normalize persisted schedule failed for route {route} with cron {cron:?}: {error}"
                    )
                })?;
            let next_fire_ms =
                Self::instant_to_ms_at_with_clock(next_fire_time, now, self.clock.as_ref());
            normalized.push(ScheduleNormalization {
                route: route.clone(),
                next_fire_ms,
                last_fire_ms,
                executions_total,
            });
            (next_fire_time, next_fire_ms)
        } else {
            (
                Self::ms_to_instant_at_with_clock(stored_next_fire_ms, now, self.clock.as_ref()),
                stored_next_fire_ms,
            )
        };
        let list_index =
            self.push_list_entry(route.as_str(), cron.as_str(), delivery_mode, &payload);
        let def = ScheduleDef {
            route: route.clone(),
            route_parts,
            cron,
            delivery_mode,
            parsed_cron,
            payload,
            next_fire_time,
            next_fire_ms,
            last_fire_ms,
            executions_total,
            list_index,
        };

        self.schedules.insert(route.clone(), def);
        self.ready_heap.push((Reverse(next_fire_ms), route));
        Ok(())
    }

    /// Write what startup changed, in bounded transactions. Every batch is
    /// valid on its own, so a start that stops halfway resumes on the next one.
    ///
    /// Nothing reads due rows, so failing to delete them is not a reason to
    /// stop the broker. The next start tries again.
    fn persist_startup_rows(
        &mut self,
        normalized: &[ScheduleNormalization],
        obsolete_due_keys: &[Vec<u8>],
    ) -> Result<(), String> {
        let family_id = self.family.as_u64();
        self.overdue_normalizations = normalized.len() as u64;
        for batch in normalized.chunks(super::MAX_STARTUP_ROWS_PER_COMMIT) {
            super::retry_startup_write(|| {
                self.store
                    .normalize_batch(family_id, batch, self.write_policy)
            })?;
        }
        for batch in obsolete_due_keys.chunks(super::MAX_STARTUP_ROWS_PER_COMMIT) {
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
