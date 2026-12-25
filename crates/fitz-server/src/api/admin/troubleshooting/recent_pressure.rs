//! Broker counters only grow, so only their increase within the recent window
//! says anything about the broker now. Totals are shown as information.

use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, Instant};

use super::RECENT_WINDOW_SECS;
use crate::api::admin::list::ScheduleLatencyBuckets;
use crate::boot::Runtime;

/// How often the broker samples its counters, with or without admin requests.
pub(crate) const PRESSURE_SAMPLE_INTERVAL: Duration = Duration::from_secs(30);

/// Samples closer together than this are not stored, so that a burst of admin
/// requests cannot grow the history.
const MIN_SAMPLE_SPACING: Duration = Duration::from_secs(1);

/// Counters that troubleshooting does not judge, but that mark a lane of the
/// topology.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct LaneTotals {
    pub(crate) queue_failures: u64,
    pub(crate) queue_notify_drops: u64,
    pub(crate) queue_complete_rejected: u64,
    pub(crate) rpc_calls_without_worker: u64,
    pub(crate) rpc_lost_worker_calls: u64,
    pub(crate) rpc_failed_families: u64,
    pub(crate) notice_failures: u64,
    pub(crate) notice_wildcard_rejects: u64,
    pub(crate) stream_failures: u64,
    pub(crate) stream_append_conflicts: u64,
    pub(crate) stream_notify_drops: u64,
    pub(crate) kv_commit_failures: u64,
    pub(crate) kv_invalid_rejects: u64,
    pub(crate) schedule_persistence_failures: u64,
}

impl LaneTotals {
    fn from_runtime(runtime: &Runtime) -> Self {
        Self {
            queue_failures: runtime.queue_failure_total(),
            queue_notify_drops: runtime.queue_notify_drops_total(),
            queue_complete_rejected: runtime.queue_complete_rejected_total(),
            rpc_calls_without_worker: runtime.rpc_calls_without_worker_total(),
            rpc_lost_worker_calls: runtime.rpc_lost_worker_calls_total(),
            rpc_failed_families: runtime.rpc_failed_families_total(),
            notice_failures: runtime.notice_failure_total(),
            notice_wildcard_rejects: runtime.notice_wildcard_limit_rejects_total(),
            stream_failures: runtime.stream_failure_total(),
            stream_append_conflicts: runtime.stream_append_conflicts_total(),
            stream_notify_drops: runtime.stream_notify_drops_total(),
            kv_commit_failures: runtime.kv_commits_failed_total(),
            kv_invalid_rejects: runtime.kv_invalid_transaction_rejects_total(),
            schedule_persistence_failures: runtime
                .schedule_create_persistence_failures_total()
                .saturating_add(runtime.schedule_upsert_persistence_failures_total())
                .saturating_add(runtime.schedule_cancel_persistence_failures_total()),
        }
    }

    fn increase_since(&self, earlier: &Self) -> Self {
        Self {
            queue_failures: self.queue_failures.saturating_sub(earlier.queue_failures),
            queue_notify_drops: self
                .queue_notify_drops
                .saturating_sub(earlier.queue_notify_drops),
            queue_complete_rejected: self
                .queue_complete_rejected
                .saturating_sub(earlier.queue_complete_rejected),
            rpc_calls_without_worker: self
                .rpc_calls_without_worker
                .saturating_sub(earlier.rpc_calls_without_worker),
            rpc_lost_worker_calls: self
                .rpc_lost_worker_calls
                .saturating_sub(earlier.rpc_lost_worker_calls),
            rpc_failed_families: self
                .rpc_failed_families
                .saturating_sub(earlier.rpc_failed_families),
            notice_failures: self.notice_failures.saturating_sub(earlier.notice_failures),
            notice_wildcard_rejects: self
                .notice_wildcard_rejects
                .saturating_sub(earlier.notice_wildcard_rejects),
            stream_failures: self.stream_failures.saturating_sub(earlier.stream_failures),
            stream_append_conflicts: self
                .stream_append_conflicts
                .saturating_sub(earlier.stream_append_conflicts),
            stream_notify_drops: self
                .stream_notify_drops
                .saturating_sub(earlier.stream_notify_drops),
            kv_commit_failures: self
                .kv_commit_failures
                .saturating_sub(earlier.kv_commit_failures),
            kv_invalid_rejects: self
                .kv_invalid_rejects
                .saturating_sub(earlier.kv_invalid_rejects),
            schedule_persistence_failures: self
                .schedule_persistence_failures
                .saturating_sub(earlier.schedule_persistence_failures),
        }
    }
}

/// The counters that troubleshooting and the topology judge.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct PressureTotals {
    pub(crate) rpc_request_timeouts: u64,
    pub(crate) rpc_backpressure_rejects: u64,
    pub(crate) rpc_duplicate_correlation_rejects: u64,
    pub(crate) rpc_wrong_worker_rejects: u64,
    pub(crate) rpc_responses_missing_pending: u64,
    pub(crate) queue_dead_letter_transitions: u64,
    pub(crate) notice_delivery_drops: u64,
    pub(crate) schedule_notify_failures: u64,
    pub(crate) schedule_ack_failures: u64,
    pub(crate) schedule_latency: ScheduleLatencyBuckets,
    pub(crate) router_backpressure: u64,
    pub(crate) router_high_lane_backpressure: u64,
    pub(crate) lanes: LaneTotals,
}

impl PressureTotals {
    /// Read the counters. No domain is asked: they are process counters or
    /// published by the families.
    fn from_runtime(runtime: &Runtime) -> Self {
        Self {
            rpc_request_timeouts: runtime.rpc_request_timeouts_total(),
            rpc_backpressure_rejects: runtime.rpc_backpressure_rejects_total(),
            rpc_duplicate_correlation_rejects: runtime.rpc_duplicate_correlation_rejects_total(),
            rpc_wrong_worker_rejects: runtime.rpc_wrong_worker_rejects_total(),
            rpc_responses_missing_pending: runtime.rpc_responses_missing_pending_total(),
            queue_dead_letter_transitions: runtime.queue_dead_letter_transitions_total(),
            notice_delivery_drops: runtime.notice_delivery_drops_total(),
            schedule_notify_failures: runtime.schedule_notify_failures(),
            schedule_ack_failures: runtime.schedule_ack_failures(),
            schedule_latency: runtime.schedule_request_latency_buckets(),
            router_backpressure: runtime.router_backpressure_total(),
            router_high_lane_backpressure: runtime.router_high_lane_backpressure_total(),
            lanes: LaneTotals::from_runtime(runtime),
        }
    }

    fn increase_since(&self, earlier: &Self) -> Self {
        let now = &self.schedule_latency;
        let then = &earlier.schedule_latency;
        Self {
            rpc_request_timeouts: self
                .rpc_request_timeouts
                .saturating_sub(earlier.rpc_request_timeouts),
            rpc_backpressure_rejects: self
                .rpc_backpressure_rejects
                .saturating_sub(earlier.rpc_backpressure_rejects),
            rpc_duplicate_correlation_rejects: self
                .rpc_duplicate_correlation_rejects
                .saturating_sub(earlier.rpc_duplicate_correlation_rejects),
            rpc_wrong_worker_rejects: self
                .rpc_wrong_worker_rejects
                .saturating_sub(earlier.rpc_wrong_worker_rejects),
            rpc_responses_missing_pending: self
                .rpc_responses_missing_pending
                .saturating_sub(earlier.rpc_responses_missing_pending),
            queue_dead_letter_transitions: self
                .queue_dead_letter_transitions
                .saturating_sub(earlier.queue_dead_letter_transitions),
            notice_delivery_drops: self
                .notice_delivery_drops
                .saturating_sub(earlier.notice_delivery_drops),
            schedule_notify_failures: self
                .schedule_notify_failures
                .saturating_sub(earlier.schedule_notify_failures),
            schedule_ack_failures: self
                .schedule_ack_failures
                .saturating_sub(earlier.schedule_ack_failures),
            schedule_latency: ScheduleLatencyBuckets {
                under_1ms: now.under_1ms.saturating_sub(then.under_1ms),
                under_5ms: now.under_5ms.saturating_sub(then.under_5ms),
                under_10ms: now.under_10ms.saturating_sub(then.under_10ms),
                under_50ms: now.under_50ms.saturating_sub(then.under_50ms),
                under_100ms: now.under_100ms.saturating_sub(then.under_100ms),
                under_500ms: now.under_500ms.saturating_sub(then.under_500ms),
                under_1s: now.under_1s.saturating_sub(then.under_1s),
                under_5s: now.under_5s.saturating_sub(then.under_5s),
                over_5s: now.over_5s.saturating_sub(then.over_5s),
            },
            router_backpressure: self
                .router_backpressure
                .saturating_sub(earlier.router_backpressure),
            router_high_lane_backpressure: self
                .router_high_lane_backpressure
                .saturating_sub(earlier.router_high_lane_backpressure),
            lanes: self.lanes.increase_since(&earlier.lanes),
        }
    }

    /// Broker-wide counts cannot be attributed to a queue or a route family.
    pub(crate) fn queue_notes(&self) -> Vec<String> {
        notes(&[
            (
                self.queue_dead_letter_transitions,
                "dead-letter transition(s)",
            ),
            (
                self.lanes.queue_complete_rejected,
                "queue complete rejection(s)",
            ),
        ])
    }

    /// The RPC totals, for people.
    pub(crate) fn rpc_notes(&self) -> Vec<String> {
        notes(&[
            (self.rpc_request_timeouts, "request timeout(s)"),
            (self.rpc_backpressure_rejects, "backpressure reject(s)"),
            (
                self.rpc_duplicate_correlation_rejects,
                "duplicate correlation rejection(s)",
            ),
            (self.rpc_wrong_worker_rejects, "wrong worker rejection(s)"),
            (
                self.rpc_responses_missing_pending,
                "response(s) without a pending request",
            ),
        ])
    }

    /// The Notice totals, for people.
    pub(crate) fn notice_notes(&self) -> Vec<String> {
        notes(&[(self.notice_delivery_drops, "dropped notification(s)")])
    }

    /// The Schedule totals, for people.
    pub(crate) fn schedule_notes(&self) -> Vec<String> {
        notes(&[
            (self.schedule_notify_failures, "notify failure(s)"),
            (self.schedule_ack_failures, "ack failure(s)"),
        ])
    }
}

fn notes(counts: &[(u64, &str)]) -> Vec<String> {
    counts
        .iter()
        .filter(|(count, _)| *count > 0)
        .map(|(count, what)| format!("{count} {what} since the broker started"))
        .collect()
}

/// Schedule notify and ack failures of each family that has any.
pub(crate) type FamilyFailures = BTreeMap<u64, (u64, u64)>;

/// The samples of the recent window, oldest first.
pub(crate) struct PressureHistory {
    samples: VecDeque<(Instant, PressureTotals)>,
    families: VecDeque<(Instant, FamilyFailures)>,
}

/// Drop the samples that the window no longer covers.
fn prune<T>(samples: &mut VecDeque<(Instant, T)>, now: Instant) {
    let window = Duration::from_secs(RECENT_WINDOW_SECS.unsigned_abs());
    while samples
        .front()
        .is_some_and(|(at, _)| now.saturating_duration_since(*at) > window)
    {
        samples.pop_front();
    }
}

fn record<T>(samples: &mut VecDeque<(Instant, T)>, now: Instant, sample: T) {
    if samples
        .back()
        .is_none_or(|(at, _)| now.saturating_duration_since(*at) >= MIN_SAMPLE_SPACING)
    {
        samples.push_back((now, sample));
    }
}

impl PressureHistory {
    /// Every counter is zero when the broker starts.
    pub(crate) fn starting_at(start: Instant) -> Self {
        Self {
            samples: VecDeque::from([(start, PressureTotals::default())]),
            families: VecDeque::from([(start, FamilyFailures::new())]),
        }
    }

    /// Nothing to compare with, so no counter is recent. Tests use it to stay
    /// independent of counters that other tests in the process raise.
    #[cfg(test)]
    pub(crate) fn without_samples() -> Self {
        Self {
            samples: VecDeque::new(),
            families: VecDeque::new(),
        }
    }

    /// Record `totals` and return how much they grew within the window.
    pub(crate) fn observe(&mut self, now: Instant, totals: &PressureTotals) -> PressureTotals {
        let recent = self.increase(now, totals);
        record(&mut self.samples, now, *totals);
        recent
    }

    /// How much `totals` grew within the window. Without an earlier sample in
    /// the window nothing is known to be recent.
    fn increase(&mut self, now: Instant, totals: &PressureTotals) -> PressureTotals {
        prune(&mut self.samples, now);
        self.samples
            .front()
            .map_or_else(PressureTotals::default, |(_, earlier)| {
                totals.increase_since(earlier)
            })
    }

    pub(crate) fn observe_families(&mut self, now: Instant, failures: FamilyFailures) {
        prune(&mut self.families, now);
        record(&mut self.families, now, failures);
    }

    /// How much the notify and ack failures of `family` grew within the window.
    pub(crate) fn family_increase(
        &mut self,
        now: Instant,
        family: u64,
        (notify, ack): (u64, u64),
    ) -> (u64, u64) {
        prune(&mut self.families, now);
        self.families.front().map_or((0, 0), |(_, earlier)| {
            let (earlier_notify, earlier_ack) = earlier.get(&family).copied().unwrap_or_default();
            (
                notify.saturating_sub(earlier_notify),
                ack.saturating_sub(earlier_ack),
            )
        })
    }
}

impl Runtime {
    /// Sample the pressure counters. Returns the totals since start and their
    /// increase within the recent window.
    pub(crate) fn observe_pressure(&self, now: Instant) -> (PressureTotals, PressureTotals) {
        let totals = PressureTotals::from_runtime(self);
        let failures = self.schedule_failures_by_family();
        let mut history = self.pressure_history.lock();
        history.observe_families(now, failures);
        (totals, history.observe(now, &totals))
    }

    /// Like [`Self::observe_pressure`], but records no sample, so that bounded
    /// reads leave the history to the others.
    pub(crate) fn bounded_pressure(&self, now: Instant) -> (PressureTotals, PressureTotals) {
        let totals = PressureTotals::from_runtime(self);
        let recent = self.pressure_history.lock().increase(now, &totals);
        (totals, recent)
    }

    /// The recent increase of what is counted for one family: its Schedule
    /// notify and ack failures. Everything else is zero.
    pub(crate) fn recent_family_pressure(&self, now: Instant, family: u64) -> PressureTotals {
        let failures = self
            .schedule_family_counts(family)
            .map_or((0, 0), |counts| {
                (counts.notify_failures, counts.ack_failures)
            });
        let (schedule_notify_failures, schedule_ack_failures) = self
            .pressure_history
            .lock()
            .family_increase(now, family, failures);
        PressureTotals {
            schedule_notify_failures,
            schedule_ack_failures,
            ..PressureTotals::default()
        }
    }
}
