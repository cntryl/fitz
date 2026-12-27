//! `LeaseDomain` family-runtime composition and synchronous facade.

#[cfg(any(test, feature = "benchkit"))]
use super::model::LeaseAcquireRequest;
use super::model::{
    LeaseDomain, LeaseDomainCommand, LeaseDomainConfig, LeaseFamilyRuntime, LeaseFamilyState,
    LeaseListSnapshotCoordinator, LeaseStateBudget, LEASE_ACTOR_REPLY_TIMEOUT,
};
use crate::domain::LeaseMetrics;
use fitz_core::runtime::routing::RouteFamily;
#[cfg(any(test, feature = "benchkit"))]
use fitz_core::runtime::routing::{Route, RouteAddress};
use fitz_core::runtime::{DeliveryError, FamilyActorLane, Router};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

impl LeaseDomainConfig {
    fn new(
        router: Arc<Router>,
        admin_read_model: Arc<crate::control::admin::AdminReadModel>,
    ) -> Self {
        Self {
            next_token: Arc::new(AtomicU64::new(1)),
            last_answer: super::responses::last_answer(router.clone()),
            router,
            next_sub_id: Arc::new(AtomicU64::new(1)),
            state_budget: Arc::new(LeaseStateBudget::default()),
            holder_incarnation_hasher: Arc::new(std::collections::hash_map::RandomState::new()),
            list_snapshots: Arc::new(LeaseListSnapshotCoordinator::new()),
            next_list_snapshot_id: Arc::new(AtomicU64::new(Self::random_list_snapshot_seed())),
            admin_read_model,
            metrics: None,
        }
    }

    fn random_list_snapshot_seed() -> u64 {
        let mut bytes = [0_u8; 8];
        getrandom::fill(&mut bytes).expect("OS randomness required for Lease cursor identity");
        u64::from_ne_bytes(bytes) & (u64::MAX >> 1)
    }
}

impl LeaseFamilyState {
    fn new(config: &LeaseDomainConfig, route_family: RouteFamily) -> Self {
        Self {
            activity: config.admin_read_model.activity.register(route_family),
            route_family,
            leases: super::held_leases::HeldLeases::default(),
            reserved_held_keys: HashSet::default(),
            session_leases: HashMap::new(),
            pending_acquires: super::waiter_queues::WaiterQueues::default(),
            session_waiters: HashMap::new(),
            cleaned_up_sessions: fitz_core::runtime::CleanedUpSessions::new(
                fitz_core::domains::DOMAIN_ACTOR_MAILBOX_CAPACITY,
            ),
            next_token: config.next_token.clone(),
            state_budget: config.state_budget.clone(),
            router: config.router.clone(),
            last_answer: config.last_answer.clone(),
            families: HashMap::new(),
            next_sub_id: config.next_sub_id.clone(),
            holder_incarnation_hasher: config.holder_incarnation_hasher.clone(),
            list_snapshots: config.list_snapshots.clone(),
            next_list_snapshot_id: config.next_list_snapshot_id.clone(),
            admin_read_model: config.admin_read_model.clone(),
            metrics: config.metrics.clone(),
        }
    }
}

impl LeaseDomain {
    pub fn new(
        router: Arc<Router>,
        admin_read_model: Arc<crate::control::admin::AdminReadModel>,
    ) -> Self {
        Self::new_with_families(
            router,
            admin_read_model,
            &[RouteFamily::new(1), RouteFamily::new(2)],
        )
    }

    pub fn new_with_families(
        router: Arc<Router>,
        admin_read_model: Arc<crate::control::admin::AdminReadModel>,
        route_families: &[RouteFamily],
    ) -> Self {
        let config = LeaseDomainConfig::new(router, admin_read_model);
        let active = Arc::new(AtomicBool::new(true));
        let families = route_families.to_vec();
        let family_runtime = Self::spawn_family_runtime(&config, active.clone(), &families);
        Self {
            config,
            active,
            family_runtime,
            sweeps_taken: families.iter().map(|_| Arc::default()).collect(),
            route_families: families,
        }
    }

    fn spawn_family_runtime(
        config: &LeaseDomainConfig,
        active: Arc<AtomicBool>,
        families: &[RouteFamily],
    ) -> fitz_core::runtime::FamilyActorPoolRuntime<LeaseDomainCommand> {
        let pool = fitz_core::runtime::FamilyActorPool::new(families)
            .expect("validated Lease family actor pool configuration");
        let family_config = config.clone();
        fitz_core::runtime::FamilyActorPoolRuntime::spawn_with_family_failed_metric(
            pool,
            active.clone(),
            move |family| LeaseFamilyState::new(&family_config, family),
            move |state, _family, _lane, command| {
                let mut runtime = LeaseFamilyRuntime {
                    core: state,
                    active: active.as_ref(),
                };
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    runtime.receive(command);
                }));
                if let Err(panic) = result {
                    runtime.core.activity.stop();
                    runtime.clear_failed_family_projection();
                    std::panic::resume_unwind(panic);
                }
            },
            crate::domain::metrics::METRIC_FAMILY_FAILED_CLOSED_TOTAL,
        )
    }

    fn rebuild_family_runtime(&mut self) {
        self.family_runtime.stop();
        self.config.state_budget.reset();
        self.family_runtime =
            Self::spawn_family_runtime(&self.config, self.active.clone(), &self.route_families);
    }

    pub(super) fn enqueue(
        &self,
        family: RouteFamily,
        lane: FamilyActorLane,
        command: LeaseDomainCommand,
    ) -> Result<(), DeliveryError> {
        self.family_runtime
            .offer(family, lane, command)
            .map_err(|(error, refused)| {
                if let LeaseDomainCommand::Deliver(request) = refused {
                    // The caller retries the request or answers it.
                    request.release();
                }
                fitz_core::runtime::family_actor_enqueue_error_to_delivery_error(error)
            })
    }

    #[must_use]
    pub fn with_metrics(
        mut self,
        collector: fitz_core::observability::metrics::MetricsCollector,
    ) -> Self {
        self.family_runtime.stop();
        self.config.metrics = Some(LeaseMetrics::new(collector));
        self.rebuild_family_runtime();
        self
    }

    pub fn stop(&self) {
        self.active.store(false, Ordering::Relaxed);
        self.family_runtime.stop();
    }

    pub fn is_active(&self) -> bool {
        self.active.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(in crate::domain::sink) fn is_actor_running(&self) -> bool {
        self.family_runtime.is_running()
    }

    #[cfg(test)]
    pub(in crate::domain::sink) fn is_family_running(&self, family: RouteFamily) -> bool {
        self.family_runtime.is_family_running(family)
    }

    /// Pool availability uses the existing aggregate flags without copying family health rows.
    pub fn has_usable_family(&self) -> bool {
        self.family_runtime.is_running()
    }

    /// Families that serve nothing until the broker restarts.
    #[must_use]
    pub fn failed_families(&self) -> Vec<fitz_core::runtime::routing::RouteFamily> {
        self.family_runtime.health_snapshot().failed_families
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
        let _ = self.enqueue(
            family,
            FamilyActorLane::Control,
            LeaseDomainCommand::PanicForFailpoint,
        );
    }

    #[cfg(test)]
    pub(in crate::domain::sink) fn panic_family_for_tests(&self, family: RouteFamily) {
        self.enqueue(
            family,
            FamilyActorLane::Control,
            LeaseDomainCommand::PanicForFailpoint,
        )
        .expect("enqueue Lease family panic");
    }

    #[cfg(test)]
    pub(in crate::domain::sink) fn stop_actor_for_tests(&self) {
        self.family_runtime.stop();
    }

    #[cfg(test)]
    pub(in crate::domain::sink) fn block_actor_for_tests(
        &self,
        entered: crossbeam_channel::Sender<()>,
        release: crossbeam_channel::Receiver<()>,
    ) {
        self.enqueue(
            self.route_families[0],
            FamilyActorLane::Control,
            LeaseDomainCommand::BlockForTests(entered, release),
        )
        .expect("enqueue Lease family test block");
    }

    /// Remove all ephemeral Lease state owned by `session_id` across families.
    ///
    /// # Errors
    ///
    /// Returns a bounded-lane delivery failure or a reply timeout when every
    /// provisioned family cannot confirm cleanup.
    #[cfg(test)]
    pub fn cleanup_session(&self, session_id: u64) -> Result<(), DeliveryError> {
        let mut replies = Vec::with_capacity(self.route_families.len());
        for family in &self.route_families {
            let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
            self.enqueue(
                *family,
                FamilyActorLane::Control,
                LeaseDomainCommand::CleanupSession(session_id, reply_tx),
            )?;
            replies.push(reply_rx);
        }
        for reply in replies {
            reply
                .recv_timeout(LEASE_ACTOR_REPLY_TIMEOUT)
                .map_err(fitz_core::runtime::reply_wait::map_reply_wait_error)?;
        }
        Ok(())
    }

    pub(super) fn cleanup_family_session(
        &self,
        family: RouteFamily,
        session_id: u64,
    ) -> Result<(), DeliveryError> {
        let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
        self.enqueue(
            family,
            FamilyActorLane::Control,
            LeaseDomainCommand::CleanupSession(session_id, reply_tx),
        )?;
        reply_rx
            .recv_timeout(LEASE_ACTOR_REPLY_TIMEOUT)
            .map_err(fitz_core::runtime::reply_wait::map_reply_wait_error)
    }

    /// Ask every family to expire its leases and waiters. A family still busy
    /// with the previous request is skipped, so ticks cannot fill its control
    /// lane.
    pub fn sweep_expired_state(&self) {
        let mut first_error = None;
        for (family, taken) in self.route_families.iter().zip(&self.sweeps_taken) {
            // Logged once when it failed; it holds nothing left to expire.
            if self.family_runtime.is_family_failed(*family) {
                continue;
            }
            let Some(permit) = fitz_core::runtime::PeriodicPermit::try_acquire(taken) else {
                continue;
            };
            if let Err(error) = self.enqueue(
                *family,
                FamilyActorLane::Control,
                LeaseDomainCommand::SweepExpiredState(permit),
            ) {
                first_error.get_or_insert((*family, error));
            }
        }
        if let Some((family, error)) = first_error {
            self.record_sweep_enqueue_failure(family, &error);
        }
    }

    fn record_sweep_enqueue_failure(&self, family: RouteFamily, error: &DeliveryError) {
        if let Some(metrics) = self.config.metrics.as_ref() {
            metrics.counter_inc(crate::domain::metrics::METRIC_SWEEP_ENQUEUE_FAILURES_TOTAL);
        } else {
            fitz_core::observability::counter_inc(
                crate::domain::metrics::METRIC_SWEEP_ENQUEUE_FAILURES_TOTAL,
            );
        }
        tracing::warn!(
            domain = "lease",
            route_family = family.id(),
            error = %error,
            "Lease sweep enqueue failed"
        );
    }

    /// The leases held now. The admin read model has each of them, so this
    /// asks no family.
    pub fn lease_count(&self) -> usize {
        // A stopped broker holds no leases, whatever the read model last showed.
        if self.family_runtime.is_stopped() {
            return 0;
        }
        self.config.admin_read_model.lease_count()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn subscription_count(&self) -> usize {
        let mut total = 0_usize;
        for family in &self.route_families {
            let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
            let command = LeaseDomainCommand::ReadLiveCounts(reply_tx);
            if self
                .enqueue(*family, FamilyActorLane::Control, command)
                .is_ok()
            {
                if let Ok(counts) = reply_rx.recv_timeout(LEASE_ACTOR_REPLY_TIMEOUT) {
                    total = total.saturating_add(counts.subscriptions);
                }
            }
        }
        total
    }

    /// The acquires waiting in `family`, or in every family. All families are
    /// asked at once and share one reply timeout.
    ///
    /// The second value lists the families that did not answer. A read of
    /// every family leaves out the failed ones, whose waiters are gone.
    pub fn read_waiters(
        &self,
        family: Option<RouteFamily>,
    ) -> (
        Vec<crate::control::admin::LeaseWaiterInfo>,
        Vec<RouteFamily>,
    ) {
        let deadline = std::time::Instant::now() + LEASE_ACTOR_REPLY_TIMEOUT;
        let mut unanswered = Vec::new();
        let mut replies = Vec::new();
        for target in &self.route_families {
            if family.map_or_else(
                || self.family_runtime.is_family_failed(*target),
                |wanted| wanted != *target,
            ) {
                continue;
            }
            let read = LeaseDomainCommand::ReadWaiters;
            match self.family_runtime.request_read(*target, read) {
                Ok(reply) => replies.push((*target, reply)),
                Err(_) => unanswered.push(*target),
            }
        }
        let mut waiters = Vec::new();
        for (target, reply) in replies {
            match reply.recv_deadline(deadline) {
                Ok(rows) => waiters.extend(rows),
                Err(_) => unanswered.push(target),
            }
        }
        for target in &unanswered {
            tracing::warn!(
                domain = "lease",
                route_family = target.id(),
                "Lease waiter read got no answer"
            );
        }
        (waiters, unanswered)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn admin_waiters(&self) -> Vec<crate::control::admin::LeaseWaiterInfo> {
        self.read_waiters(None).0
    }

    #[must_use]
    #[cfg(any(test, feature = "benchkit"))]
    pub fn acquire_for_bench(
        &self,
        key: &crate::domain::protocol::LeaseKey,
        owner_session_id: u64,
        owner_id: &str,
        ttl_secs: u64,
        route_family: RouteFamily,
    ) -> crate::domain::protocol::LeaseResponse {
        let request = LeaseAcquireRequest {
            key: key.clone(),
            owner_session_id,
            owner_id: owner_id.to_owned(),
            ttl_secs,
            wait_seconds: 0,
            reply_source: Self::internal_route_address(),
            reply_destination: None,
            channel: fitz_core::runtime::ClientChannel::Lease,
            route_family,
            correlation: None,
        };
        let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
        if self
            .enqueue(
                route_family,
                FamilyActorLane::Normal,
                LeaseDomainCommand::ApplyAcquireForBench(request, reply_tx),
            )
            .is_err()
        {
            return crate::domain::protocol::LeaseResponse::Error(
                "Lease benchmark actor unavailable".to_string(),
            );
        }
        reply_rx
            .recv_timeout(LEASE_ACTOR_REPLY_TIMEOUT)
            .unwrap_or_else(|_| {
                crate::domain::protocol::LeaseResponse::Error(
                    "Lease benchmark actor response timed out".to_string(),
                )
            })
    }

    #[must_use]
    #[cfg(any(test, feature = "benchkit"))]
    pub fn release_for_bench(
        &self,
        key: &crate::domain::protocol::LeaseKey,
        owner_id: &str,
        fencing_token: u64,
    ) -> crate::domain::protocol::LeaseResponse {
        let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
        if self
            .enqueue(
                key.family,
                FamilyActorLane::Normal,
                LeaseDomainCommand::ApplyReleaseForBench(
                    key.clone(),
                    owner_id.to_string(),
                    fencing_token,
                    reply_tx,
                ),
            )
            .is_err()
        {
            return crate::domain::protocol::LeaseResponse::Error(
                "Lease benchmark actor unavailable".to_string(),
            );
        }
        reply_rx
            .recv_timeout(LEASE_ACTOR_REPLY_TIMEOUT)
            .unwrap_or_else(|_| {
                crate::domain::protocol::LeaseResponse::Error(
                    "Lease benchmark actor response timed out".to_string(),
                )
            })
    }

    #[cfg(any(test, feature = "benchkit"))]
    fn internal_route_address() -> RouteAddress {
        RouteAddress::new(RouteFamily::new(0), Route::new("internal://domain/lease"))
    }
}
