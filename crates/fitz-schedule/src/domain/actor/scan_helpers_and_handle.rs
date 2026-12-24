use super::model::ScheduleActor;
#[cfg(any(test, feature = "test-support", feature = "benchkit"))]
use crate::domain::protocol::{
    ScheduleFailure, ScheduleFailureCategory, ScheduleMessage, ScheduleResponse,
};
#[cfg(any(test, feature = "test-support", feature = "benchkit"))]
use crate::domain::route_grammar::parse_concrete_schedule_route;
use std::cmp::Reverse;
use std::sync::Arc;
use std::time::Duration;

impl ScheduleActor {
    #[doc(hidden)]
    pub fn bench_prepare_scan(&mut self, ready_count: usize) {
        let now_ms = self.clock.now_epoch_ms();
        let ready_ms = now_ms.saturating_sub(1);
        let not_ready_ms = now_ms.saturating_add(60_000);

        self.admin_projection_reset = true;
        self.ready_heap.clear();
        for (index, route) in self.routes.iter().enumerate() {
            if let Some(schedule) = self.schedules.get_mut(route) {
                schedule.next_fire_ms = if index < ready_count {
                    ready_ms
                } else {
                    not_ready_ms
                };
                self.ready_heap
                    .push((Reverse(schedule.next_fire_ms), Arc::clone(route)));
            }
        }

        let now = self.clock.now_instant();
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
                    crate::domain::definition_validation::schedule_definition_failure(
                        self,
                        &route,
                        &cron,
                        delivery_mode,
                        &payload,
                    )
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
                        self,
                        &entry.route,
                        &entry.cron,
                        entry.delivery_mode,
                        &entry.payload,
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
