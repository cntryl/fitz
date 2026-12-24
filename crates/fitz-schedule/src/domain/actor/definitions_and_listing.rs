use super::model::{FastSet, PendingDefinition, ScheduleActor, ScheduleDef};
use crate::domain::cron::CronSchedule;
use crate::domain::metrics::{
    METRIC_CANCEL_PERSISTENCE_FAILURES_TOTAL, METRIC_CREATE_PERSISTENCE_FAILURES_TOTAL,
    METRIC_UPSERT_PERSISTENCE_FAILURES_TOTAL,
};
use crate::domain::protocol::{ScheduleCreateEntry, ScheduleDeliveryMode, ScheduleListEntry};
use crate::domain::route_grammar::parse_concrete_schedule_route;
use bytes::Bytes;
use rustc_hash::FxBuildHasher;
use std::cmp::Reverse;
use std::sync::Arc;

impl ScheduleActor {
    pub(crate) fn run_now_definition(
        &self,
        route: &str,
    ) -> Option<(ScheduleDeliveryMode, bytes::Bytes)> {
        self.schedules
            .get(route)
            .map(|def| (def.entry.delivery_mode, def.entry.payload.clone()))
    }

    /// The parsed form of `expression`, shared with the schedules that use it.
    ///
    /// # Errors
    ///
    /// Returns an error when the cron expression is invalid.
    pub(super) fn parsed_cron_for(&self, expression: &str) -> Result<Arc<CronSchedule>, String> {
        match self.crons.get(expression) {
            Some(cron) => Ok(Arc::clone(cron)),
            None => CronSchedule::parse(expression).map(Arc::new),
        }
    }

    /// Drop a parsed cron with the last schedule that used it.
    fn release_cron(&mut self, removed: ScheduleDef) {
        let expression = Arc::clone(&removed.entry.cron);
        drop(removed);
        if self
            .crons
            .get(&expression)
            .is_some_and(|cron| Arc::strong_count(cron) == 1)
        {
            self.crons.remove(&expression);
        }
    }

    /// Whether the stored definition of `route` equals this one.
    pub(crate) fn stores_definition(
        &self,
        route: &str,
        cron: &str,
        delivery_mode: ScheduleDeliveryMode,
        payload: &[u8],
    ) -> bool {
        self.schedules.get(route).is_some_and(|stored| {
            *stored.entry.cron == *cron
                && stored.entry.delivery_mode == delivery_mode
                && stored.entry.payload == payload
        })
    }

    /// Check a definition and calculate its next fire. `None` when it equals
    /// the stored one, which then keeps its fire time.
    fn prepare_definition(
        &self,
        entry: ScheduleCreateEntry,
        now_ms: u64,
    ) -> Result<Option<PendingDefinition>, String> {
        parse_concrete_schedule_route(&entry.route)?;
        if self.stores_definition(
            &entry.route,
            &entry.cron,
            entry.delivery_mode,
            &entry.payload,
        ) {
            return Ok(None);
        }
        let existing = self.schedules.get(entry.route.as_str());
        crate::domain::list_wire_budget::validate_listable_definition(
            &entry.route,
            &entry.cron,
            entry.payload.len(),
        )?;

        let cron = self.parsed_cron_for(&entry.cron)?;
        let next_fire_ms = cron.next_fire_ms(now_ms)?;
        Ok(Some(PendingDefinition {
            entry,
            cron,
            next_fire_ms,
            last_fire_ms: existing.and_then(|existing| existing.last_fire_ms),
            executions_total: existing.map_or(0, |existing| existing.executions_total),
        }))
    }

    /// Put a definition into the actor's state, in place of any earlier one
    /// with the same route. Returns the shared route text.
    pub(super) fn insert_definition(&mut self, definition: PendingDefinition) -> Arc<str> {
        let ScheduleCreateEntry {
            route,
            cron: expression,
            delivery_mode,
            payload,
        } = definition.entry;
        let route = self
            .schedules
            .get(route.as_str())
            .map_or_else(|| Arc::from(route), |old| Arc::clone(&old.entry.route));
        let shared = self
            .crons
            .get_key_value(expression.as_str())
            .map(|(expression, cron)| (Arc::clone(expression), Arc::clone(cron)));
        let (expression, cron) = shared.unwrap_or_else(|| {
            let added = (Arc::from(expression), definition.cron);
            self.crons
                .insert(Arc::clone(&added.0), Arc::clone(&added.1));
            added
        });
        let schedule = ScheduleDef {
            entry: Arc::new(ScheduleListEntry {
                route: Arc::clone(&route),
                cron: expression,
                delivery_mode,
                payload,
            }),
            cron,
            next_fire_ms: definition.next_fire_ms,
            last_fire_ms: definition.last_fire_ms,
            executions_total: definition.executions_total,
        };

        self.ready_heap
            .push((Reverse(schedule.next_fire_ms), Arc::clone(&route)));
        self.routes.insert(Arc::clone(&route));
        if let Some(replaced) = self.schedules.insert(Arc::clone(&route), schedule) {
            self.release_cron(replaced);
        }
        route
    }

    /// # Errors
    ///
    /// Returns an error when cron parsing fails or the definition cannot be
    /// persisted.
    #[cfg(test)]
    pub(super) fn create_schedule_at(
        &mut self,
        route: String,
        cron: String,
        payload: Bytes,
        now_ms: u64,
    ) -> Result<bool, String> {
        let entry = ScheduleCreateEntry {
            route,
            cron,
            delivery_mode: ScheduleDeliveryMode::Broadcast,
            payload,
        };
        self.create_schedules_at(vec![entry], now_ms)
            .map(|changed| changed > 0)
    }

    /// # Errors
    ///
    /// Returns an error when validation or durable persistence fails.
    pub fn create_schedule_with_mode(
        &mut self,
        route: String,
        cron: String,
        delivery_mode: ScheduleDeliveryMode,
        payload: Bytes,
    ) -> Result<bool, String> {
        self.create_schedules(vec![ScheduleCreateEntry {
            route,
            cron,
            delivery_mode,
            payload,
        }])
        .map(|changed| changed > 0)
    }

    /// # Errors
    ///
    /// Returns an error when validation or durable persistence fails.
    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    pub fn create_schedule(
        &mut self,
        route: String,
        cron: String,
        payload: Bytes,
    ) -> Result<bool, String> {
        self.create_schedule_with_mode(route, cron, ScheduleDeliveryMode::Broadcast, payload)
    }

    /// # Errors
    ///
    /// Returns an error when the batch is empty, contains duplicate routes,
    /// includes an invalid cron expression, or cannot be persisted.
    pub(super) fn create_schedules_at(
        &mut self,
        entries: Vec<ScheduleCreateEntry>,
        now_ms: u64,
    ) -> Result<usize, String> {
        if entries.is_empty() {
            return Err("schedule batch must not be empty".to_string());
        }

        let mut seen_routes = FastSet::with_capacity_and_hasher(entries.len(), FxBuildHasher);
        let mut pending = Vec::with_capacity(entries.len());
        for entry in entries {
            if !seen_routes.insert(entry.route.clone()) {
                return Err(format!(
                    "duplicate schedule route in batch: {}",
                    entry.route
                ));
            }
            pending.extend(self.prepare_definition(entry, now_ms)?);
        }
        if pending.is_empty() {
            return Ok(0);
        }

        let store_items: Vec<_> = pending.iter().map(PendingDefinition::as_insert).collect();
        if let Err(error) = super::retry_persistence(|| {
            self.store
                .insert_batch(self.family.as_u64(), &store_items, self.write_policy)
        }) {
            self.record_create_failures(&pending);
            return Err(self.reconcile_after_failed_write(error));
        }

        let changed = pending.len();
        for definition in pending {
            let route = self.insert_definition(definition);
            self.admin_changed_routes.insert(route);
        }
        self.compact_ready_heap_if_needed();

        Ok(changed)
    }

    /// # Errors
    ///
    /// Returns an error when the batch is empty, contains duplicate routes,
    /// includes an invalid cron expression, or cannot be persisted.
    pub fn create_schedules(&mut self, entries: Vec<ScheduleCreateEntry>) -> Result<usize, String> {
        self.create_schedules_at(entries, self.clock.now_epoch_ms())
    }

    /// # Errors
    ///
    /// Returns an error when the route cannot be parsed or the deletion cannot
    /// be persisted.
    pub fn delete_schedule(&mut self, route: &str) -> Result<bool, String> {
        parse_concrete_schedule_route(route)?;
        if !self.schedules.contains_key(route) {
            return Ok(false);
        }
        let pending_fire_ms = self.pending_fire_times_for_route(route);

        if let Err(error) = super::retry_persistence(|| {
            self.store.delete_current(
                self.family.as_u64(),
                route,
                &pending_fire_ms,
                self.write_policy,
            )
        }) {
            fitz_core::observability::counter_inc(METRIC_CANCEL_PERSISTENCE_FAILURES_TOTAL);
            return Err(self.reconcile_after_failed_write(error));
        }

        let Some(removed) = self.schedules.remove(route) else {
            return Ok(false);
        };
        self.remove_pending_claims_for_route(route);
        self.routes.remove(route);
        self.admin_changed_routes
            .insert(Arc::clone(&removed.entry.route));
        self.release_cron(removed);
        self.compact_ready_heap_if_needed();
        Ok(true)
    }

    fn record_create_failures(&self, pending: &[PendingDefinition]) {
        let upserts = pending
            .iter()
            .filter(|definition| self.schedules.contains_key(definition.entry.route.as_str()))
            .count() as u64;
        let creates = pending.len() as u64 - upserts;

        if creates > 0 {
            fitz_core::observability::counter_add(
                METRIC_CREATE_PERSISTENCE_FAILURES_TOTAL,
                creates,
            );
        }
        if upserts > 0 {
            fitz_core::observability::counter_add(
                METRIC_UPSERT_PERSISTENCE_FAILURES_TOTAL,
                upserts,
            );
        }
    }

    #[must_use]
    pub fn schedule_count(&self) -> usize {
        self.schedules.len()
    }

    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    #[must_use]
    pub fn list_defs(&self) -> Vec<(String, String, ScheduleDeliveryMode, Bytes)> {
        self.routes
            .iter()
            .filter_map(|route| self.schedules.get(route))
            .map(|schedule| {
                (
                    schedule.entry.route.to_string(),
                    schedule.entry.cron.to_string(),
                    schedule.entry.delivery_mode,
                    schedule.entry.payload.clone(),
                )
            })
            .collect()
    }

    /// Rebuild the ready heap once most of it is stale. The threshold grows with
    /// the family, so the cost per change does not.
    pub(super) fn compact_ready_heap_if_needed(&mut self) {
        let live_entries = self.schedules.len();
        if live_entries == 0 {
            self.ready_heap.clear();
        } else if self.ready_heap.len()
            > live_entries
                .saturating_mul(2)
                .saturating_add(Self::READY_HEAP_REBUILD_SLACK)
        {
            self.ready_heap = self
                .schedules
                .iter()
                .map(|(route, schedule)| (Reverse(schedule.next_fire_ms), Arc::clone(route)))
                .collect();
        }
    }
}
