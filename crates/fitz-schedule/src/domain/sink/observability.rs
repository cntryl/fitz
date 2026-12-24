//! Admin read-model projection and metrics glue: when and how live Schedule
//! state is mirrored into the admin snapshot and metric gauges.
//!
//! Projection failure must never affect domain correctness.

use super::model::{now_epoch_ms, ScheduleDomainRuntime, ScheduleLiveCounts, EXECUTIONS_WINDOW_MS};

/// How stale the age of the oldest pending claim may be.
const OLDEST_CLAIM_KEPT: std::time::Duration = std::time::Duration::from_millis(250);

impl ScheduleDomainRuntime<'_> {
    pub(super) fn subscription_count(&mut self) -> usize {
        self.core.subscriptions.subscription_count()
    }

    pub(super) fn schedule_count(&mut self) -> usize {
        self.core
            .actor
            .as_ref()
            .map_or(0, crate::domain::ScheduleActor::schedule_count)
    }

    pub(super) fn pending_fire_count(&mut self) -> usize {
        self.core
            .actor
            .as_ref()
            .map_or(0, crate::domain::ScheduleActor::pending_fire_count)
    }

    /// Legacy metric name: counts acknowledged live handoffs over the last minute.
    pub(super) fn executions_per_minute(&mut self) -> f64 {
        let now_ms = now_epoch_ms();
        let cutoff = now_ms.saturating_sub(EXECUTIONS_WINDOW_MS);
        let deque = &mut self.core.recent_acknowledgement_ms;
        while deque.front().copied().is_some_and(|t| t < cutoff) {
            deque.pop_front();
        }
        f64::from(u32::try_from(deque.len()).unwrap_or(u32::MAX))
    }

    pub(super) fn notify_failure_count(&mut self) -> u64 {
        self.core.live_publish_failures
    }

    pub(super) fn ack_failure_count(&mut self) -> u64 {
        self.core.ack_failures
    }

    pub(super) fn pending_ack_retry_count(&mut self) -> usize {
        let pending_ack_retries = &mut self.core.pending_ack_retries;
        pending_ack_retries
            .values()
            .map(std::collections::HashMap::len)
            .sum()
    }

    pub(super) fn admin_pending_claims(
        &mut self,
        route_family: fitz_core::runtime::routing::RouteFamily,
    ) -> Vec<crate::control::admin::SchedulePendingClaimInfo> {
        (route_family == self.core.route_family)
            .then_some(self.core.actor.as_ref())
            .flatten()
            .map_or_default(crate::domain::ScheduleActor::admin_pending_claims)
    }

    /// Looking for it walks all pending claims, so the answer is kept for a
    /// while. The timer scan publishes often enough to renew it.
    fn oldest_pending_claimed_at_ms(&mut self) -> Option<u64> {
        let pending = self.pending_fire_count();
        if pending == 0 {
            self.core.oldest_claim = None;
            return None;
        }
        if let Some((looked_at, claimed_at_ms)) = self.core.oldest_claim {
            if looked_at.elapsed() < OLDEST_CLAIM_KEPT {
                return Some(claimed_at_ms);
            }
        }
        let now_ms = now_epoch_ms();
        let actor = self.core.actor.as_ref()?;
        let age_ms = actor.oldest_pending_claim_age_seconds(now_ms) * 1_000;
        let claimed_at_ms = now_ms.saturating_sub(age_ms);
        self.core.oldest_claim = Some((std::time::Instant::now(), claimed_at_ms));
        Some(claimed_at_ms)
    }

    /// Show this family's counts to admin reads. Call it before an answer that
    /// the counts must already agree with.
    pub(super) fn publish_live_counts(&mut self) {
        let counts = self.live_counts();
        self.core.published_counts.publish(counts);
    }

    pub(super) fn overdue_normalization_count(&mut self) -> u64 {
        self.core
            .actor
            .as_ref()
            .map_or(0, crate::domain::ScheduleActor::overdue_normalization_count)
    }

    pub(super) fn live_counts(&mut self) -> ScheduleLiveCounts {
        ScheduleLiveCounts {
            loaded: self.core.nothing_stored || self.core.actor.is_some(),
            subscriptions: self.subscription_count(),
            schedules: self.schedule_count(),
            pending_fires: self.pending_fire_count(),
            executions_per_minute: self.executions_per_minute(),
            notify_failures: self.notify_failure_count(),
            ack_failures: self.ack_failure_count(),
            pending_ack_retries: self.pending_ack_retry_count(),
            oldest_pending_claimed_at_ms: self.oldest_pending_claimed_at_ms(),
            overdue_normalizations: self.overdue_normalization_count(),
        }
    }

    pub(super) fn schedule_admin_snapshot(&mut self, force: bool) {
        if let Some(actor) = self
            .core
            .actor
            .as_mut()
            .filter(|_| force || !cfg!(feature = "bench-no-snapshot"))
        {
            actor.publish_admin_changes(&self.core.admin_read_model);
        }
        let pending = self.pending_fire_count();
        self.core
            .admin_read_model
            .set_schedule_family_pending_fire_count(self.core.route_family.as_u64(), pending);
        let schedules = self.schedule_count();
        if let Some(metrics) = &self.core.metrics {
            // This family's part only; the gauges add up the families.
            metrics.set_schedule_count(schedules);
            metrics.set_pending_fire_count(pending);
        }
        self.publish_live_counts();
    }

    /// Take a failed family's schedules and watches out of the gauges. The pool
    /// keeps its state, so nothing else would.
    pub(super) fn withdraw_failed_family(&mut self) {
        self.core.subscriptions = super::model::ScheduleSubscriptionSet::new();
        if let Some(metrics) = &self.core.metrics {
            metrics.set_schedule_count(0);
            metrics.set_pending_fire_count(0);
        }
        // Its counters stay, so that the broker's totals never go down.
        self.core.published_counts.revise(|counts| {
            *counts = ScheduleLiveCounts {
                loaded: counts.loaded,
                notify_failures: counts.notify_failures,
                ack_failures: counts.ack_failures,
                overdue_normalizations: counts.overdue_normalizations,
                ..ScheduleLiveCounts::default()
            };
        });
    }

    pub(super) fn schedule_response_is_failure(response: &crate::domain::ScheduleResponse) -> bool {
        matches!(response, crate::domain::ScheduleResponse::Error(_))
    }

    pub(super) fn refresh_admin_snapshot_if_dirty(&mut self) {
        self.schedule_admin_snapshot(true);
    }

    pub(super) fn bench_publish_event(&mut self, event: &fitz_core::runtime::DomainPublishEvent) {
        self.handle_domain_publish(event);
    }
}
