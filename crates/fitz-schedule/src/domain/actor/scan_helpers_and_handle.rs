use super::model::ScheduleActor;
#[cfg(any(test, feature = "test-support", feature = "benchkit"))]
use crate::domain::protocol::{
    ScheduleFailure, ScheduleFailureCategory, ScheduleMessage, ScheduleResponse,
};
#[cfg(any(test, feature = "test-support", feature = "benchkit"))]
use crate::domain::route_grammar::parse_concrete_schedule_route;
#[cfg(test)]
use fitz_core::runtime::clock::SystemClock;
use fitz_core::runtime::clock::{
    epoch_ms_to_instant_with_reference, instant_to_epoch_ms_with_reference, Clock,
};
use std::cmp::Reverse;
use std::time::{Duration, Instant};

impl ScheduleActor {
    #[doc(hidden)]
    pub fn bench_prepare_scan(&mut self, ready_count: usize) {
        let now = self.clock.now_instant();
        let ready_limit = ready_count.min(self.list_entries.len());
        let ready_ms =
            Self::instant_to_ms_at_with_clock(now, now, self.clock.as_ref()).saturating_sub(1);
        let not_ready_time = now.checked_add(Duration::from_mins(1)).unwrap_or(now);
        let not_ready_ms =
            Self::instant_to_ms_at_with_clock(not_ready_time, now, self.clock.as_ref());
        let routes: Vec<_> = self
            .list_entries
            .iter()
            .map(|entry| entry.route.clone())
            .collect();

        self.admin_projection_reset = true;
        self.ready_heap.clear();

        for (idx, route) in routes.into_iter().enumerate() {
            if let Some(def) = self.schedules.get_mut(&route) {
                let (next_fire_time, next_fire_ms) = if idx < ready_limit {
                    (now, ready_ms)
                } else {
                    (not_ready_time, not_ready_ms)
                };

                def.next_fire_time = next_fire_time;
                def.next_fire_ms = next_fire_ms;
                self.ready_heap.push((Reverse(next_fire_ms), route));
            }
        }

        self.last_scan_time = now
            .checked_sub(self.scan_dedup_window + Duration::from_millis(1))
            .unwrap_or(now);
    }

    /// # Errors
    ///
    /// Returns an error when the backing schedule family cannot be flushed.
    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    #[doc(hidden)]
    pub fn bench_drain_storage(&self) -> Result<(), String> {
        self.store
            .sync_family(self.family.as_u64(), self.write_policy)
    }

    #[cfg(test)]
    pub(crate) fn fail_next_store_commit_for_tests(&self) {
        self.store.fail_next_commit_for_tests();
    }

    #[cfg(test)]
    pub(super) fn current_epoch_ms() -> u64 {
        Self::current_epoch_ms_with_clock(&SystemClock)
    }

    #[cfg(test)]
    pub(super) fn current_epoch_ms_with_clock(clock: &dyn Clock) -> u64 {
        clock.now_epoch_ms()
    }

    pub(super) fn anchor_epoch_ms_with_clock(anchor: Instant, clock: &dyn Clock) -> u64 {
        instant_to_epoch_ms_with_reference(anchor, clock.now_instant(), clock.now_epoch_ms())
    }

    #[cfg(test)]
    pub(super) fn instant_to_ms_at(instant: Instant, anchor: Instant) -> u64 {
        Self::instant_to_ms_at_with_clock(instant, anchor, &SystemClock)
    }

    pub(in crate::domain::actor) fn instant_to_ms_at_with_clock(
        instant: Instant,
        anchor: Instant,
        clock: &dyn Clock,
    ) -> u64 {
        let anchor_ms = Self::anchor_epoch_ms_with_clock(anchor, clock);
        instant_to_epoch_ms_with_reference(instant, anchor, anchor_ms)
    }

    pub(in crate::domain::actor) fn ms_to_instant_at_with_clock(
        timestamp_ms: u64,
        anchor: Instant,
        clock: &dyn Clock,
    ) -> Instant {
        let anchor_ms = Self::anchor_epoch_ms_with_clock(anchor, clock);
        epoch_ms_to_instant_with_reference(timestamp_ms, anchor, anchor_ms)
    }

    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    pub fn handle(&mut self, msg: ScheduleMessage) -> ScheduleResponse {
        if let Err(error) = self.reconcile_unknown_commit() {
            return ScheduleResponse::Error(ScheduleFailure::operation_error(error));
        }
        match msg {
            ScheduleMessage::Create {
                route,
                cron,
                delivery_mode,
                payload,
            } => {
                if let Some(failure) =
                    crate::domain::definition_validation::schedule_definition_failure(&route, &cron)
                {
                    return ScheduleResponse::Error(failure);
                }
                match self.create_schedule_with_mode(route, cron, delivery_mode, payload) {
                    Ok(_) => ScheduleResponse::Ok,
                    Err(e) => ScheduleResponse::Error(ScheduleFailure::operation_error(e)),
                }
            }
            ScheduleMessage::CreateBatch { entries } => {
                if let Some(failure) = entries.iter().find_map(|entry| {
                    crate::domain::definition_validation::schedule_definition_failure(
                        &entry.route,
                        &entry.cron,
                    )
                }) {
                    return ScheduleResponse::Error(failure);
                }
                match self.create_schedules(entries) {
                    Ok(_) => ScheduleResponse::Ok,
                    Err(e) => ScheduleResponse::Error(ScheduleFailure::operation_error(e)),
                }
            }
            ScheduleMessage::Cancel { route } => {
                if let Err(error) = parse_concrete_schedule_route(&route) {
                    return ScheduleResponse::Error(ScheduleFailure::new(
                        ScheduleFailureCategory::InvalidTarget,
                        error,
                    ));
                }
                match self.delete_schedule(&route) {
                    Ok(_) => ScheduleResponse::Ok,
                    Err(e) => ScheduleResponse::Error(ScheduleFailure::operation_error(e)),
                }
            }
            ScheduleMessage::List { cursor, limit } => {
                match self.list_entries(cursor.as_deref(), limit) {
                    Ok((entries, has_more, continuation)) => ScheduleResponse::ListPage {
                        entries,
                        has_more,
                        continuation,
                    },
                    Err(error) => ScheduleResponse::Error(ScheduleFailure::new(
                        ScheduleFailureCategory::InvalidTarget,
                        error,
                    )),
                }
            }
            ScheduleMessage::Subscribe { .. }
            | ScheduleMessage::Unsubscribe { .. }
            | ScheduleMessage::UnsubscribeAll { .. } => {
                ScheduleResponse::Error(ScheduleFailure::new(
                    ScheduleFailureCategory::InvalidTarget,
                    "schedule subscription state is owned by the schedule domain sink",
                ))
            }
        }
    }
}
