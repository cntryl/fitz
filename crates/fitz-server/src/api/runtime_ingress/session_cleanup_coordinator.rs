use super::types_and_helpers::dispatch_session_cleanup_outcome;
use super::{obs, DispatchDomain, PendingSessionCleanup, RuntimeIngress};
use std::sync::atomic::Ordering;
use std::time::Duration;

const INITIAL_RETRY_DELAY: Duration = Duration::from_millis(10);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(1);
const RETRY_BATCH_SIZE: usize = 64;

/// Keeps cleanup confirmation waits from exhausting Tokio's blocking pool
/// during independent disconnect storms.
pub(super) const SESSION_CLEANUP_CONCURRENCY: usize = 32;

pub(super) struct SessionCleanupCoordinator {
    pub(super) pending_session_cleanups:
        std::sync::Arc<dashmap::DashMap<u64, PendingSessionCleanup>>,
    pub(super) inflight_session_cleanups: dashmap::DashMap<u64, std::time::Instant>,
    pub(super) cleanup_wake: std::sync::Arc<tokio::sync::Notify>,
    pub(super) cleanup_worker_started: std::sync::Arc<std::sync::atomic::AtomicBool>,
    // 0: running, 1: draining, 2: stopped after listener finalizers join.
    pub(super) cleanup_shutdown: std::sync::Arc<std::sync::atomic::AtomicU8>,
    pub(super) reservations:
        std::sync::Arc<dashmap::DashMap<u64, tokio::sync::OwnedSemaphorePermit>>,
    pub(super) reservation_capacity: std::sync::Arc<tokio::sync::Semaphore>,
    pub(super) permanently_failed: std::sync::Arc<std::sync::atomic::AtomicBool>,
    pub(super) failure_reports: std::sync::atomic::AtomicU64,
    pub(super) cleanup_permits: std::sync::Arc<tokio::sync::Semaphore>,
    pub(super) router: Option<std::sync::Arc<crate::runtime::Router>>,
}

impl RuntimeIngress {
    pub(super) fn session_cleanup_coordinator(&self) -> &SessionCleanupCoordinator {
        &self.cleanup
    }

    pub(super) async fn drain_cleanup_tickets(&self) {
        self.cleanup.drain_cleanup_tickets().await;
    }

    pub(crate) fn stop_cleanup_worker(&self) {
        self.cleanup.cleanup_shutdown.store(2, Ordering::Release);
        self.cleanup.cleanup_wake.notify_one();
    }

    pub(crate) fn refresh_cleanup_inflight_age(&self) {
        let oldest = self
            .cleanup
            .inflight_session_cleanups
            .iter()
            .map(|entry| u64::try_from(entry.value().elapsed().as_millis()).unwrap_or(u64::MAX))
            .max()
            .unwrap_or(0);
        crate::observability::gauge_set("fitz_session_cleanup_inflight_oldest_age_ms", oldest);
    }
}

impl SessionCleanupCoordinator {
    pub(super) fn reserve(&self, session_id: u64) -> Result<(), String> {
        let permit = self
            .reservation_capacity
            .clone()
            .try_acquire_owned()
            .map_err(|_| "session cleanup capacity is full".to_string())?;
        match self.reservations.entry(session_id) {
            dashmap::mapref::entry::Entry::Vacant(entry) => {
                entry.insert(permit);
                Ok(())
            }
            dashmap::mapref::entry::Entry::Occupied(_) => {
                Err("session ID already reserved".to_string())
            }
        }
    }

    fn mark_permanent_failure(&self) {
        if !self.permanently_failed.swap(true, Ordering::AcqRel) {
            crate::observability::counter_inc(obs::METRIC_SESSION_CLEANUP_PERMANENT_FAILURES);
            tracing::error!(
                "Session cleanup encountered a permanent domain failure; readiness withdrawn"
            );
        }
    }

    fn ensure_cleanup_worker(&self) {
        if self.cleanup_shutdown.load(Ordering::Acquire) == 2 {
            return;
        }
        let Some(router) = self.router.clone() else {
            return;
        };
        if tokio::runtime::Handle::try_current().is_err()
            || self
                .cleanup_worker_started
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
        {
            return;
        }

        let pending = self.pending_session_cleanups.clone();
        let wake = self.cleanup_wake.clone();
        let shutdown = self.cleanup_shutdown.clone();
        let started = self.cleanup_worker_started.clone();
        let reservations = self.reservations.clone();
        let permanently_failed = self.permanently_failed.clone();
        tokio::spawn(async move {
            run_cleanup_worker(
                pending,
                router,
                wake,
                shutdown,
                started,
                reservations,
                permanently_failed,
            )
            .await;
        });
    }

    /// Drain cleanup tickets during broker shutdown. The worker keeps retrying
    /// only the domains that have not accepted a cleanup yet.
    async fn drain_cleanup_tickets(&self) {
        self.ensure_cleanup_worker();
        self.cleanup_shutdown.fetch_max(1, Ordering::AcqRel);
        self.cleanup_wake.notify_one();

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !self.pending_session_cleanups.is_empty() {
            if tokio::time::Instant::now() >= deadline {
                tracing::warn!(
                    pending_sessions = self.pending_session_cleanups.len(),
                    "session cleanup drain timed out"
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    pub(super) fn record_failure(
        &self,
        session_id: u64,
        route_family: crate::runtime::routing::RouteFamily,
        failed_domains: &[DispatchDomain],
        store_retry_ticket: bool,
    ) {
        if let Ok(collector) = std::panic::catch_unwind(crate::observability::metrics) {
            collector.counter_add(
                obs::METRIC_SESSION_CLEANUP_FAILURES,
                failed_domains.len() as u64,
            );
        }

        if store_retry_ticket && !failed_domains.is_empty() {
            let failed_domains = failed_domains.to_vec();
            if let Some(mut ticket) = self.pending_session_cleanups.get_mut(&session_id) {
                ticket.route_family = route_family;
                ticket.pending_domains = failed_domains;
            } else {
                self.pending_session_cleanups.insert(
                    session_id,
                    PendingSessionCleanup {
                        route_family,
                        pending_domains: failed_domains,
                        created_at: std::time::Instant::now(),
                        attempts: 0,
                    },
                );
            }
            self.ensure_cleanup_worker();
            self.cleanup_wake.notify_one();
            update_cleanup_gauges(&self.pending_session_cleanups);
        }

        let failures = self
            .failure_reports
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);
        if failures.is_power_of_two() {
            tracing::warn!(failures, session_id, route_family = route_family.id(), failed_domains = ?failed_domains,
                retry_pending = store_retry_ticket && !failed_domains.is_empty(), "Ingress: session cleanup incomplete");
        }
    }

    pub(super) async fn cleanup_on_close(
        &self,
        session_id: u64,
        route_family: Option<crate::runtime::routing::RouteFamily>,
    ) {
        let (Some(router), Some(route_family)) = (&self.router, route_family) else {
            self.reservations.remove(&session_id);
            return;
        };

        self.inflight_session_cleanups
            .insert(session_id, std::time::Instant::now());
        crate::observability::gauge_inc("fitz_session_cleanup_inflight");
        let mut cancellation_guard = CleanupCancellationGuard {
            coordinator: self,
            session_id,
            route_family,
            completed: false,
        };

        let Ok(permit) = self.cleanup_permits.clone().acquire_owned().await else {
            self.record_failure(
                session_id,
                route_family,
                &crate::runtime::DomainKind::SESSION_CLEANUP_ORDER,
                true,
            );
            cancellation_guard.completed = true;
            return;
        };

        let router = router.clone();
        match tokio::task::spawn_blocking(move || {
            // The job keeps its capacity even if its async waiter is canceled.
            let _permit = permit;
            dispatch_session_cleanup_outcome(
                router.as_ref(),
                route_family,
                session_id,
                &crate::runtime::DomainKind::SESSION_CLEANUP_ORDER,
            )
        })
        .await
        {
            Ok((failed_domains, permanent)) => {
                if permanent {
                    self.mark_permanent_failure();
                }
                if failed_domains.is_empty() {
                    self.reservations.remove(&session_id);
                    tracing::debug!(
                        session_id = session_id,
                        route_family = route_family.id(),
                        "Ingress: dispatched session cleanup to every domain"
                    );
                } else {
                    self.record_failure(session_id, route_family, &failed_domains, true);
                }
            }
            Err(error) => {
                self.record_failure(
                    session_id,
                    route_family,
                    &crate::runtime::DomainKind::SESSION_CLEANUP_ORDER,
                    true,
                );
                tracing::warn!(
                    session_id = session_id,
                    route_family = route_family.id(),
                    error = %error,
                    "Ingress: cleanup worker task failed"
                );
            }
        }
        cancellation_guard.completed = true;
    }
}

struct CleanupCancellationGuard<'a> {
    coordinator: &'a SessionCleanupCoordinator,
    session_id: u64,
    route_family: crate::runtime::routing::RouteFamily,
    completed: bool,
}

impl Drop for CleanupCancellationGuard<'_> {
    fn drop(&mut self) {
        self.coordinator
            .inflight_session_cleanups
            .remove(&self.session_id);
        crate::observability::gauge_dec("fitz_session_cleanup_inflight");
        if !self.completed {
            self.coordinator.record_failure(
                self.session_id,
                self.route_family,
                &crate::runtime::DomainKind::SESSION_CLEANUP_ORDER,
                true,
            );
        }
    }
}

async fn run_cleanup_worker(
    pending: std::sync::Arc<dashmap::DashMap<u64, PendingSessionCleanup>>,
    router: std::sync::Arc<crate::runtime::Router>,
    wake: std::sync::Arc<tokio::sync::Notify>,
    shutdown: std::sync::Arc<std::sync::atomic::AtomicU8>,
    started: std::sync::Arc<std::sync::atomic::AtomicBool>,
    reservations: std::sync::Arc<dashmap::DashMap<u64, tokio::sync::OwnedSemaphorePermit>>,
    permanently_failed: std::sync::Arc<std::sync::atomic::AtomicBool>,
) {
    let mut retry_delay = INITIAL_RETRY_DELAY;
    let mut cursor = 0_u64;

    loop {
        if shutdown.load(Ordering::Acquire) == 2 {
            started.store(false, Ordering::Release);
            break;
        }
        if pending.is_empty() {
            if shutdown.load(Ordering::Acquire) == 1 {
                // A finalizer may enqueue while the shutdown drain and listener
                // teardown overlap. Hand off ownership without losing its wakeup.
                started.store(false, Ordering::Release);
                if pending.is_empty()
                    || started
                        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                        .is_err()
                {
                    break;
                }
                continue;
            }
            wake.notified().await;
            continue;
        }

        let mut snapshot = pending
            .iter()
            .map(|entry| (*entry.key(), entry.value().clone()))
            .collect::<Vec<_>>();
        snapshot.sort_unstable_by_key(|(session_id, _)| *session_id);
        let split = snapshot.partition_point(|(session_id, _)| *session_id <= cursor);
        snapshot.rotate_left(split);
        snapshot.truncate(RETRY_BATCH_SIZE);
        if let Some((session_id, _)) = snapshot.last() {
            cursor = *session_id;
        }
        let retry_router = router.clone();
        let outcomes = tokio::task::spawn_blocking(move || {
            snapshot
                .into_iter()
                .map(|(session_id, ticket)| {
                    let (failed, permanent) = dispatch_session_cleanup_outcome(
                        retry_router.as_ref(),
                        ticket.route_family,
                        session_id,
                        &ticket.pending_domains,
                    );
                    (session_id, ticket, failed, permanent)
                })
                .collect::<Vec<_>>()
        })
        .await;

        match outcomes {
            Ok(outcomes) => {
                let mut made_progress = false;
                for (session_id, ticket, failed_domains, permanent) in outcomes {
                    if permanent && !permanently_failed.swap(true, Ordering::AcqRel) {
                        crate::observability::counter_inc(
                            obs::METRIC_SESSION_CLEANUP_PERMANENT_FAILURES,
                        );
                        tracing::error!(session_id, "Session cleanup encountered a permanent domain failure; readiness withdrawn");
                    }
                    if failed_domains.is_empty() {
                        pending.remove(&session_id);
                        reservations.remove(&session_id);
                        crate::observability::counter_inc(obs::METRIC_SESSION_CLEANUP_SUCCESSES);
                        made_progress = true;
                    } else if let Some(mut current) = pending.get_mut(&session_id) {
                        let attempts = ticket.attempts.saturating_add(1);
                        current.pending_domains = failed_domains;
                        current.attempts = attempts;
                        crate::observability::counter_inc(obs::METRIC_SESSION_CLEANUP_RETRIES);
                    }
                }
                update_cleanup_gauges(&pending);
                retry_delay = if made_progress {
                    INITIAL_RETRY_DELAY
                } else {
                    retry_delay.saturating_mul(2).min(MAX_RETRY_DELAY)
                };
            }
            Err(error) => {
                tracing::warn!(error = %error, "session cleanup retry worker failed");
                retry_delay = retry_delay.saturating_mul(2).min(MAX_RETRY_DELAY);
            }
        }

        tokio::select! {
            () = wake.notified() => {}
            () = tokio::time::sleep(retry_delay) => {}
        }
    }
}

fn update_cleanup_gauges(pending: &dashmap::DashMap<u64, PendingSessionCleanup>) {
    crate::observability::gauge_set(obs::METRIC_SESSION_CLEANUP_PENDING, pending.len() as u64);
    let oldest_age_ms = pending
        .iter()
        .map(|entry| {
            entry
                .created_at
                .elapsed()
                .as_millis()
                .try_into()
                .unwrap_or(u64::MAX)
        })
        .max()
        .unwrap_or(0);
    crate::observability::gauge_set(obs::METRIC_SESSION_CLEANUP_OLDEST_AGE_MS, oldest_age_ms);
}
