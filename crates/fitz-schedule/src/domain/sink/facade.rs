//! Public `ScheduleDomain` API and actor lifecycle management.

use super::model::{
    duration_millis, ScheduleDomain, ScheduleDomainCommand, ScheduleDomainConfig,
    ScheduleDomainRuntime, ScheduleFamilyState, ScheduleLiveCounts,
};
use crate::domain::ScheduleMetrics;
use fitz_core::runtime::routing::RouteFamily;
use fitz_core::runtime::{FamilyActorIngress, Router};
use std::collections::{HashMap, VecDeque};
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

pub const DEFAULT_SCHEDULE_PRELOAD_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(120);

impl ScheduleFamilyState {
    fn new_family(
        config: &ScheduleDomainConfig,
        route_family: RouteFamily,
        ingress: FamilyActorIngress<ScheduleDomainCommand>,
    ) -> Self {
        Self {
            route_family,
            store: config.store.for_family(),
            actor: None,
            subscriptions: super::model::ScheduleSubscriptionSet::new(),
            cleaned_up_sessions: fitz_core::runtime::CleanedUpSessions::new(
                fitz_core::domains::DOMAIN_ACTOR_MAILBOX_CAPACITY,
            ),
            next_sub_id: config.next_sub_id.clone(),
            router: config.router.clone(),
            admin_read_model: config.admin_read_model.clone(),
            live_publish_failures: 0,
            ack_failures: 0,
            pending_ack_retries: HashMap::new(),
            recent_acknowledgement_ms: VecDeque::new(),
            write_policy: config.write_policy,
            metrics: config.metrics.clone(),
            ingress,
            follow_up_scan_queued: false,
            recipient_full: false,
            timer_paced_scans: 0,
        }
    }
}

impl ScheduleDomain {
    pub fn new(
        store: crate::domain::ScheduleStore,
        router: Arc<Router>,
        admin_read_model: Arc<crate::control::admin::AdminReadModel>,
    ) -> Self {
        Self::new_with_store_and_families(
            store,
            router,
            admin_read_model,
            &[RouteFamily::new(1), RouteFamily::new(2)],
        )
    }

    /// Build the Schedule domain on the broker's provisioned storage engine.
    pub fn new_with_engine_and_families(
        storage: fitz_storage::storage::FitzStorageEngine,
        router: Arc<Router>,
        admin: Arc<crate::control::admin::AdminReadModel>,
        route_families: &[RouteFamily],
    ) -> Self {
        Self::new_with_store_and_families(
            crate::domain::store::ScheduleStore::new_with_storage(storage),
            router,
            admin,
            route_families,
        )
    }

    pub(crate) fn new_with_store_and_families(
        store: crate::domain::ScheduleStore,
        router: Arc<Router>,
        admin_read_model: Arc<crate::control::admin::AdminReadModel>,
        route_families: &[RouteFamily],
    ) -> Self {
        assert!(
            !route_families.is_empty(),
            "Schedule route families must not be empty"
        );
        let config = ScheduleDomainConfig {
            store,
            router,
            admin_read_model,
            next_sub_id: Arc::new(AtomicU64::new(1)),
            write_policy: fitz_storage::domains::WritePolicy::Buffered,
            metrics: None,
        };
        let active = Arc::new(AtomicBool::new(true));
        let family_runtime =
            Self::spawn_family_runtime(config.clone(), active.clone(), route_families);
        Self {
            family_runtime,
            route_families: route_families.to_vec(),
            due_scans_taken: route_families.iter().map(|_| Arc::default()).collect(),
            active,
            config,
        }
    }

    fn spawn_family_runtime(
        config: ScheduleDomainConfig,
        active: Arc<AtomicBool>,
        route_families: &[RouteFamily],
    ) -> fitz_core::runtime::FamilyActorPoolRuntime<ScheduleDomainCommand> {
        let pool = fitz_core::runtime::FamilyActorPool::new(route_families)
            .expect("validated Schedule family actor pool configuration");
        let ingress = pool.ingress();
        fitz_core::runtime::FamilyActorPoolRuntime::spawn_with_family_failed_metric(
            pool,
            active,
            move |family| ScheduleFamilyState::new_family(&config, family, ingress.clone()),
            |state, _, _, command| {
                let mut runtime = ScheduleDomainRuntime { core: state };
                let received = catch_unwind(AssertUnwindSafe(|| runtime.receive(command)));
                if let Err(panic) = received {
                    // The pool keeps a failed family's state but never uses it.
                    runtime.withdraw_failed_family();
                    resume_unwind(panic);
                }
            },
            crate::domain::metrics::METRIC_FAMILY_FAILED_CLOSED_TOTAL,
        )
    }

    fn rebuild_family_runtime(&mut self) {
        self.family_runtime.stop();
        self.active = Arc::new(AtomicBool::new(true));
        self.family_runtime = Self::spawn_family_runtime(
            self.config.clone(),
            self.active.clone(),
            &self.route_families,
        );
    }

    pub(super) fn try_send(
        &self,
        family: RouteFamily,
        lane: fitz_core::runtime::FamilyActorLane,
        command: ScheduleDomainCommand,
    ) -> Result<(), fitz_core::runtime::DeliveryError> {
        self.family_runtime
            .try_enqueue(family, lane, command)
            .map_err(fitz_core::runtime::family_actor_enqueue_error_to_delivery_error)
    }

    #[must_use]
    pub fn with_write_policy(mut self, write_policy: fitz_storage::domains::WritePolicy) -> Self {
        self.family_runtime.stop();
        self.config.write_policy = write_policy;
        self.rebuild_family_runtime();
        self
    }

    #[must_use]
    pub fn with_metrics(
        mut self,
        collector: fitz_core::observability::metrics::MetricsCollector,
    ) -> Self {
        self.family_runtime.stop();
        self.config.metrics = Some(ScheduleMetrics::new(collector));
        self.rebuild_family_runtime();
        self
    }

    pub fn stop(&self) {
        self.active.store(false, Ordering::Relaxed);
        self.family_runtime.stop();
    }

    #[cfg(test)]
    pub(super) fn is_actor_running(&self) -> bool {
        self.family_runtime.is_running()
    }

    #[cfg(test)]
    pub(super) fn is_family_running(&self, family: RouteFamily) -> bool {
        self.family_runtime.is_family_running(family)
    }

    #[cfg(test)]
    pub(super) fn panic_family_for_tests(&self, family: RouteFamily) {
        self.try_send(
            family,
            fitz_core::runtime::FamilyActorLane::Control,
            ScheduleDomainCommand::PanicForFailpoint,
        )
        .expect("enqueue Schedule family panic");
    }

    /// Pool availability uses the existing aggregate flags without copying family health rows.
    pub fn has_usable_family(&self) -> bool {
        self.family_runtime.is_running()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn family_health_snapshot(
        &self,
    ) -> fitz_core::runtime::family_actor_pool::FamilyActorPoolHealthSnapshot {
        self.family_runtime.health_snapshot()
    }

    pub fn panic_actor_for_failpoint(&self) {
        for family in &self.route_families {
            self.panic_family_actor_for_failpoint(*family);
        }
    }

    pub fn panic_family_actor_for_failpoint(&self, family: RouteFamily) {
        let _ = self.try_send(
            family,
            fitz_core::runtime::FamilyActorLane::Control,
            ScheduleDomainCommand::PanicForFailpoint,
        );
    }

    #[cfg(test)]
    pub(super) fn stop_actor_for_tests(&self) {
        self.family_runtime.stop();
    }

    #[cfg(test)]
    pub(super) fn block_actor_for_tests(
        &self,
        entered: crossbeam_channel::Sender<()>,
        release: crossbeam_channel::Receiver<()>,
    ) {
        self.try_send(
            self.route_families[0],
            fitz_core::runtime::FamilyActorLane::Control,
            ScheduleDomainCommand::BlockForTests(entered, release),
        )
        .expect("enqueue Schedule actor test block");
    }

    /// # Errors
    ///
    /// Returns an error when listing column families or preloading a persisted
    /// schedule actor fails.
    pub fn preload_persisted_families(&self) -> Result<(), String> {
        self.preload_persisted_families_with_timeout(DEFAULT_SCHEDULE_PRELOAD_TIMEOUT)
    }

    /// # Errors
    ///
    /// Returns an error when the actor cannot be reached, preload fails, or the
    /// actor does not reply before `timeout`.
    pub fn preload_persisted_families_with_timeout(
        &self,
        timeout: std::time::Duration,
    ) -> Result<(), String> {
        let started_at = std::time::Instant::now();
        let timeout_ms = duration_millis(timeout);
        tracing::info!(domain = "schedule", timeout_ms, "Schedule preload started");
        let mut replies = Vec::with_capacity(self.route_families.len());
        for family in &self.route_families {
            let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
            if let Err(error) = self.try_send(
                *family,
                fitz_core::runtime::FamilyActorLane::Control,
                ScheduleDomainCommand::PreloadPersistedFamilies(reply_tx),
            ) {
                return Err(format!("schedule preload enqueue failed: {error}"));
            }
            replies.push(reply_rx);
        }
        for reply_rx in replies {
            match reply_rx.recv_timeout(timeout) {
                Ok(result) => result?,
                Err(crossbeam_channel::RecvTimeoutError::Timeout) => {
                    tracing::error!(
                        domain = "schedule",
                        timeout_ms,
                        "Schedule preload timed out"
                    );
                    return Err(format!(
                        "schedule preload reply timed out after {timeout_ms}ms"
                    ));
                }
                Err(crossbeam_channel::RecvTimeoutError::Disconnected) => {
                    return Err(
                        "schedule preload reply failed: actor reply channel disconnected"
                            .to_string(),
                    );
                }
            }
        }
        tracing::info!(
            domain = "schedule",
            elapsed_ms = duration_millis(started_at.elapsed()),
            "Schedule preload completed"
        );
        Ok(())
    }

    pub fn is_active(&self) -> bool {
        debug_assert_ne!(self.route_families, Vec::<RouteFamily>::new());
        self.active.load(Ordering::Relaxed)
    }

    /// Ask every family to fire its due schedules. A family still busy with the
    /// previous request is skipped, so ticks cannot fill its control lane.
    pub fn scan_due_schedules(&self) {
        for (family, taken) in self.route_families.iter().zip(&self.due_scans_taken) {
            // A failed family is logged once when it fails and fires nothing.
            if self.family_runtime.is_family_failed(*family) {
                continue;
            }
            let Some(permit) = fitz_core::runtime::PeriodicPermit::try_acquire(taken) else {
                continue;
            };
            if let Err(error) = self.try_send(
                *family,
                fitz_core::runtime::FamilyActorLane::Control,
                ScheduleDomainCommand::ScanDueSchedules(permit),
            ) {
                tracing::warn!(domain = "schedule", route_family = family.id(), error = %error, "Schedule due scan enqueue failed");
            }
        }
    }

    pub fn force_due_scan_for_tests(&self, ready_count: usize) {
        let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
        if let Err(error) = self.try_send(
            self.route_families[0],
            fitz_core::runtime::FamilyActorLane::Control,
            ScheduleDomainCommand::ForceDueScanForTests(ready_count, reply_tx),
        ) {
            tracing::warn!(domain = "schedule", error = %error, "Schedule forced due scan enqueue failed");
            return;
        }

        if let Err(error) = reply_rx.recv_timeout(std::time::Duration::from_secs(1)) {
            tracing::warn!(domain = "schedule", error = %error, "Schedule forced due scan reply failed");
        }
    }

    pub fn admin_pending_claims(
        &self,
        route_family: fitz_core::runtime::routing::RouteFamily,
    ) -> Vec<crate::control::admin::SchedulePendingClaimInfo> {
        let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
        if let Err(error) = self.try_send(
            route_family,
            fitz_core::runtime::FamilyActorLane::Control,
            ScheduleDomainCommand::ReadPendingClaims(route_family, reply_tx),
        ) {
            tracing::warn!(domain = "schedule", error = %error, "Schedule pending claim read enqueue failed");
            return Vec::new();
        }

        reply_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .unwrap_or_default()
    }

    ///
    /// # Errors
    /// Returns an error if the route is invalid, the family cannot accept the command, or its reply times out.
    pub fn run_now(
        &self,
        family: RouteFamily,
        route: String,
        timeout: std::time::Duration,
    ) -> Result<Option<super::model::ScheduleRunNowResult>, super::model::ScheduleRunNowError> {
        super::validate_run_now_route(&route)?;
        let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
        let deadline = Instant::now()
            .checked_add(timeout)
            .unwrap_or_else(Instant::now);
        self.try_send(
            family,
            fitz_core::runtime::FamilyActorLane::Control,
            ScheduleDomainCommand::RunNow(route, deadline, reply_tx),
        )
        .map_err(super::model::ScheduleRunNowError::Enqueue)?;
        reply_rx
            .recv_timeout(timeout)
            .map_err(|error| super::model::ScheduleRunNowError::from_reply_wait(error, timeout))?
    }

    fn live_counts(&self) -> ScheduleLiveCounts {
        let mut replies = Vec::with_capacity(self.route_families.len());
        for family in &self.route_families {
            if self.family_runtime.is_family_failed(*family) {
                continue;
            }
            let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
            if let Err(error) = self.try_send(
                *family,
                fitz_core::runtime::FamilyActorLane::Control,
                ScheduleDomainCommand::ReadLiveCounts(reply_tx),
            ) {
                tracing::warn!(domain = "schedule", route_family = family.id(), error = %error, "Schedule live-count query enqueue failed");
                continue;
            }
            replies.push(reply_rx);
        }
        replies
            .into_iter()
            .filter_map(|reply| reply.recv_timeout(std::time::Duration::from_secs(1)).ok())
            .fold(ScheduleLiveCounts::default(), |counts, family_counts| {
                counts.merge(&family_counts)
            })
    }

    pub fn refresh_admin_snapshot_if_dirty(&self) {
        if self.family_runtime.is_family_failed(self.route_families[0]) {
            return;
        }
        let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
        if let Err(error) = self.try_send(
            self.route_families[0],
            fitz_core::runtime::FamilyActorLane::Control,
            ScheduleDomainCommand::RefreshAdminSnapshotIfDirty(reply_tx),
        ) {
            tracing::warn!(domain = "schedule", error = %error, "Schedule admin snapshot refresh enqueue failed");
            return;
        }

        if let Err(error) = reply_rx.recv_timeout(std::time::Duration::from_secs(1)) {
            tracing::warn!(domain = "schedule", error = %error, "Schedule admin snapshot refresh reply failed");
        }
    }

    #[doc(hidden)]
    pub fn bench_publish_event(&self, event: &fitz_core::runtime::DomainPublishEvent) {
        let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
        if let Err(error) = self.try_send(
            event.family_id,
            fitz_core::runtime::FamilyActorLane::Control,
            ScheduleDomainCommand::BenchPublishEvent(event.clone(), reply_tx),
        ) {
            tracing::warn!(domain = "schedule", error = %error, "Schedule bench publish enqueue failed");
            return;
        }

        if let Err(error) = reply_rx.recv_timeout(std::time::Duration::from_secs(1)) {
            tracing::warn!(domain = "schedule", error = %error, "Schedule bench publish reply failed");
        }
    }
}

/// Narrow read-only surface used by metrics and administration code.
impl ScheduleDomain {
    pub fn subscription_count(&self) -> usize {
        self.live_counts().subscriptions
    }

    pub fn schedule_count(&self) -> usize {
        self.live_counts().schedules
    }

    pub fn pending_fire_count(&self) -> usize {
        self.live_counts().pending_fires
    }

    pub fn executions_per_minute(&self) -> f64 {
        self.live_counts().executions_per_minute
    }

    pub fn notify_failure_count(&self) -> u64 {
        self.live_counts().notify_failures
    }

    pub fn ack_failure_count(&self) -> u64 {
        self.live_counts().ack_failures
    }

    pub fn pending_ack_retry_count(&self) -> usize {
        self.live_counts().pending_ack_retries
    }

    pub fn oldest_pending_claim_age_seconds(&self) -> u64 {
        self.live_counts().oldest_pending_claim_age_seconds
    }

    pub fn overdue_normalization_count(&self) -> u64 {
        self.live_counts().overdue_normalizations
    }
}
