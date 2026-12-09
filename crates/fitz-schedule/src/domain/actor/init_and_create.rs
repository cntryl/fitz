use super::model::{PendingClaim, ScheduleActor, ScheduleDef};
use crate::domain::cron::CronSchedule;
use crate::domain::route_grammar::parse_concrete_schedule_route;
use crate::domain::store::{PersistedSchedule, ScheduleStore};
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
        let mut actor = Self {
            family,
            reconciled_commit_generation: store.unknown_commit_generation(),
            store,
            schedules: HashMap::with_capacity_and_hasher(128, FxBuildHasher),
            cron_cache: HashMap::with_capacity_and_hasher(32, FxBuildHasher),
            cron_cache_order: std::collections::VecDeque::new(),
            list_entries: Vec::new(),
            list_entries_by_route: BTreeMap::new(),
            admin_changed_routes: super::model::FastSet::default(),
            admin_projection_reset: true,
            write_policy,
            last_scan_time: now,
            scan_dedup_window: super::SCAN_DEDUP_WINDOW,
            ready_heap: BinaryHeap::new(),
            pending_claimed_occurrences: BTreeMap::new(),
            pending_fire_times_by_route: HashMap::with_capacity_and_hasher(32, FxBuildHasher),
            clock,
            overdue_normalizations: 0,
        };

        actor.preload_from_store_at(now)?;
        Ok(actor)
    }

    /// # Errors
    ///
    /// Returns an error when persisted schedules cannot be loaded, parsed, or
    /// normalized, or when pending claimed occurrences cannot be loaded.
    pub(super) fn preload_from_store_at(&mut self, now: Instant) -> Result<(), String> {
        let now_ms = Self::instant_to_ms_at_with_clock(now, now, self.clock.as_ref());
        let entries = self
            .store
            .load_all(self.family.as_u64(), self.write_policy)?;
        let normalization_batch = self.preload_persisted_schedules(entries, now, now_ms)?;
        self.persist_normalization_batch(&normalization_batch)?;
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
    ) -> Result<Vec<crate::domain::store::ScheduleBatchInsert>, String> {
        let mut normalization_batch = Vec::new();

        for entry in entries {
            self.preload_schedule_entry(entry, now, now_ms, &mut normalization_batch)?;
        }

        Ok(normalization_batch)
    }

    fn preload_schedule_entry(
        &mut self,
        entry: PersistedSchedule,
        now: Instant,
        now_ms: u64,
        normalization_batch: &mut Vec<crate::domain::store::ScheduleBatchInsert>,
    ) -> Result<(), String> {
        let PersistedSchedule {
            route,
            cron,
            delivery_mode,
            payload,
            next_fire_ms,
            last_fire_ms,
            executions_total,
        } = entry;
        let route_parts = parse_concrete_schedule_route(&route)?;
        let parsed_cron = self.parsed_cron_for(&cron).map_err(|error| {
            format!("parse persisted schedule cron failed for {route} with cron {cron:?}: {error}")
        })?;

        let (effective_next_fire_time, effective_next_fire_ms) = self.resolve_preloaded_fire_time(
            &route,
            &cron,
            delivery_mode,
            &payload,
            next_fire_ms,
            last_fire_ms,
            executions_total,
            &parsed_cron,
            now,
            now_ms,
            normalization_batch,
        )?;
        let list_index =
            self.push_list_entry(route.as_str(), cron.as_str(), delivery_mode, &payload);
        let def = ScheduleDef {
            route: route.clone(),
            route_parts,
            cron,
            delivery_mode,
            parsed_cron,
            payload,
            next_fire_time: effective_next_fire_time,
            next_fire_ms: effective_next_fire_ms,
            last_fire_ms,
            executions_total,
            list_index,
        };

        self.schedules.insert(route.clone(), def);
        self.ready_heap
            .push((Reverse(effective_next_fire_ms), route));
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn resolve_preloaded_fire_time(
        &self,
        route: &str,
        cron: &str,
        delivery_mode: crate::domain::ScheduleDeliveryMode,
        payload: &bytes::Bytes,
        next_fire_ms: u64,
        last_fire_ms: Option<u64>,
        executions_total: u64,
        parsed_cron: &CronSchedule,
        now: Instant,
        now_ms: u64,
        normalization_batch: &mut Vec<crate::domain::store::ScheduleBatchInsert>,
    ) -> Result<(Instant, u64), String> {
        if next_fire_ms <= now_ms {
            let normalized_next_fire_time = parsed_cron
                .try_next_fire_time_with_clock(now, self.clock.as_ref())
                .map_err(|error| {
                    format!(
                        "normalize persisted schedule failed for route {route} with cron {cron:?}: {error}"
                    )
                })?;
            let normalized_next_fire_ms = Self::instant_to_ms_at_with_clock(
                normalized_next_fire_time,
                now,
                self.clock.as_ref(),
            );
            normalization_batch.push(crate::domain::store::ScheduleBatchInsert {
                route: route.to_string(),
                cron: cron.to_string(),
                delivery_mode,
                payload: payload.clone(),
                next_fire_ms: normalized_next_fire_ms,
                previous_fire_ms: Some(next_fire_ms),
                last_fire_ms,
                executions_total,
            });
            Ok((normalized_next_fire_time, normalized_next_fire_ms))
        } else {
            Ok((
                Self::ms_to_instant_at_with_clock(next_fire_ms, now, self.clock.as_ref()),
                next_fire_ms,
            ))
        }
    }

    fn persist_normalization_batch(
        &mut self,
        normalization_batch: &[crate::domain::store::ScheduleBatchInsert],
    ) -> Result<(), String> {
        if normalization_batch.is_empty() {
            return Ok(());
        }

        self.overdue_normalizations = normalization_batch.len() as u64;
        super::retry_persistence(|| {
            self.store
                .insert_batch(self.family.as_u64(), normalization_batch, self.write_policy)
        })?;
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
