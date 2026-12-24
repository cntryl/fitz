//! Public `RpcDomain` API and actor identity/lifecycle queries.

use super::state_model::{RpcDomain, RpcDomainCommand, RpcLiveCounts};
#[cfg(test)]
use super::state_model::{
    RpcFamilyState, RpcPendingRequest, RpcQueuedDispatch, RpcQueuedRequest,
    RpcSessionCleanupResult, RpcState, RpcWorker, RpcWorkerCleanupResult,
};
use fitz_core::runtime::routing::RouteFamily;
#[cfg(test)]
use fitz_core::runtime::routing::{Route, RouteAddress};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

impl RpcDomain {
    fn control_targets(&self) -> Vec<Option<RouteFamily>> {
        self.family_families.iter().copied().map(Some).collect()
    }

    /// The targets that periodic work and admin reads still have to reach. A
    /// failed family is logged once when it fails and serves nothing after that.
    fn serving_targets(&self) -> impl Iterator<Item = Option<RouteFamily>> + '_ {
        self.family_families
            .iter()
            .copied()
            .filter(|family| !self.family_runtime.is_family_failed(*family))
            .map(Some)
    }

    #[cfg(test)]
    fn primary_control_target(&self) -> Option<RouteFamily> {
        self.family_families.first().copied()
    }

    fn try_send_control(
        &self,
        family: Option<RouteFamily>,
        command: RpcDomainCommand,
    ) -> Result<(), String> {
        let family = family.ok_or_else(|| "RPC family target is missing".to_string())?;
        self.family_runtime
            .try_enqueue(
                family,
                fitz_core::runtime::FamilyActorLane::Control,
                command,
            )
            .map_err(|error| error.to_string())
    }

    pub fn stop(&self) {
        self.active.store(false, Ordering::Relaxed);
        self.family_runtime.stop();
    }

    pub fn is_active(&self) -> bool {
        self.active.load(Ordering::Relaxed)
    }

    pub fn timeout_sweep_interval(&self) -> Duration {
        super::state_model::rpc_timeout_sweep_interval(self.config.request_timeout)
    }

    pub fn expire_timed_out_requests(&self) {
        for family in self.serving_targets() {
            if let Err(error) = self.try_send_control(
                family,
                RpcDomainCommand::ExpireTimedOutRequestsAt(Instant::now(), None),
            ) {
                tracing::warn!(
                    domain = "rpc",
                    family = family.map(|target| target.id()),
                    error = %error,
                    "RPC timeout sweep enqueue failed"
                );
            }
        }
    }

    #[cfg(test)]
    pub(super) fn expire_timed_out_requests_at(&self, now: Instant) {
        for family in self.control_targets() {
            let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
            if let Err(error) = self.try_send_control(
                family,
                RpcDomainCommand::ExpireTimedOutRequestsAt(now, Some(reply_tx)),
            ) {
                tracing::warn!(
                    domain = "rpc",
                    family = family.map(|target| target.id()),
                    error = %error,
                    "RPC timeout sweep enqueue failed"
                );
                continue;
            }
            let _ = reply_rx.recv_timeout(Duration::from_secs(1));
        }
    }

    #[cfg(test)]
    pub(super) fn is_actor_running(&self) -> bool {
        self.family_runtime.is_running()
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

    /// Panic every provisioned family's handler. Used by the opt-in failpoint and tests to
    /// drive the pool to full exhaustion; a single family's panic must never
    /// be conflated with domain-wide health, so covering every family here
    /// is required to actually observe pool-wide fail-closed behavior.
    pub fn panic_actor_for_failpoint(&self) {
        for family in self.control_targets() {
            let _ = self.try_send_control(family, RpcDomainCommand::PanicForFailpoint);
        }
    }

    pub fn panic_family_actor_for_failpoint(&self, family: RouteFamily) {
        let _ = self.try_send_control(Some(family), RpcDomainCommand::PanicForFailpoint);
    }

    #[cfg(test)]
    pub(super) fn stop_actor_for_tests(&self) {
        self.family_runtime.stop();
    }

    /// Occupy a family's thread until `release` ends.
    ///
    /// # Panics
    ///
    /// Panics if the family cannot take the command.
    #[cfg(any(test, feature = "test-support"))]
    pub fn block_family_actor_for_tests(
        &self,
        family: RouteFamily,
        entered: crossbeam_channel::Sender<()>,
        release: crossbeam_channel::Receiver<()>,
    ) {
        self.try_send_control(
            Some(family),
            RpcDomainCommand::BlockForTests(entered, release),
        )
        .expect("enqueue RPC family actor test block");
    }

    #[cfg(test)]
    pub(super) fn register_registration_for_tests(&self, registration: RpcWorker) {
        let family = *registration.addr.family();
        self.inspect_family_for_tests(family, move |state| {
            state.state.register_registration(registration);
        });
    }

    #[cfg(test)]
    pub(super) fn track_pending_request_for_tests(
        &self,
        correlation_id: uuid::Uuid,
        pending: RpcPendingRequest,
    ) {
        let family = pending.dispatch_info.family;
        self.inspect_family_for_tests(family, move |family_state| {
            let previous_count = family_state.state.live_request_count();
            let current_count = family_state.state.pending.track_pending_for_family(
                family,
                correlation_id,
                pending,
            );
            if current_count > previous_count {
                family_state.state.global_capacity_reservations = family_state
                    .state
                    .global_capacity_reservations
                    .saturating_add(current_count - previous_count);
                family_state
                    .global_pending_count
                    .fetch_add(current_count - previous_count, Ordering::AcqRel);
            }
        });
    }

    #[cfg(test)]
    pub(super) fn queue_request_for_tests(
        &self,
        correlation_id: uuid::Uuid,
        queued: RpcQueuedRequest,
    ) {
        let family = queued.request.family_id;
        self.inspect_family_for_tests(family, move |state| {
            state.state.queue_request(correlation_id, queued);
        });
    }

    #[cfg(test)]
    pub(super) fn live_request_count_for_tests(&self) -> usize {
        self.inspect_primary_state_for_tests(|state| state.live_request_count())
    }

    #[cfg(test)]
    pub(super) fn pending_table_len_for_tests(&self) -> usize {
        self.inspect_primary_state_for_tests(|state| state.pending.len())
    }

    #[cfg(test)]
    pub(super) fn worker_correlation_for_tests(
        &self,
        family: RouteFamily,
        caller_id: uuid::Uuid,
    ) -> uuid::Uuid {
        self.inspect_family_for_tests(family, move |state| {
            state
                .state
                .pending
                .pending_for_key(&super::state_model::RpcCorrelationKey {
                    family,
                    correlation_id: caller_id,
                })
                .map_or(caller_id, |pending| {
                    pending.dispatch_info.worker_correlation_id
                })
        })
    }

    #[cfg(test)]
    pub(super) fn queued_request_count_for_tests(&self) -> usize {
        self.inspect_primary_state_for_tests(|state| state.pending.queued_len())
    }

    #[cfg(test)]
    pub(super) fn route_queued_len_for_tests(&self, route: &Route) -> usize {
        let route = route.clone();
        self.inspect_primary_state_for_tests(move |state| {
            state
                .route_state(&route)
                .map_or(0, |route_state| route_state.queued_len())
        })
    }

    #[cfg(test)]
    pub(super) fn inspect_primary_state_for_tests<T>(
        &self,
        inspect: impl FnOnce(&mut RpcState) -> T + Send + 'static,
    ) -> T
    where
        T: Send + 'static,
    {
        let family = self
            .family_families
            .first()
            .copied()
            .expect("RPC test family inventory");
        self.inspect_family_for_tests(family, move |state| inspect(&mut state.state))
    }

    #[cfg(test)]
    fn inspect_family_for_tests<T>(
        &self,
        family: RouteFamily,
        inspect: impl FnOnce(&mut RpcFamilyState) -> T + Send + 'static,
    ) -> T
    where
        T: Send + 'static,
    {
        let (result_tx, result_rx) = crossbeam_channel::bounded(1);
        let (done_tx, _done_rx) = crossbeam_channel::bounded(1);
        self.try_send_control(
            Some(family),
            RpcDomainCommand::InspectForTests(
                Box::new(move |state| {
                    let _ = result_tx.send(inspect(state));
                }),
                done_tx,
            ),
        )
        .expect("enqueue RPC family-state inspection");
        result_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("receive RPC family-state inspection")
    }

    #[cfg(test)]
    pub(super) fn forward_queued_dispatch_for_tests(&self, dispatch: RpcQueuedDispatch) {
        let family = dispatch.request.family_id;
        let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
        self.try_send_control(
            Some(family),
            RpcDomainCommand::ForwardQueuedDispatchForTests(dispatch, reply_tx),
        )
        .expect("enqueue RPC queued dispatch");
        reply_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("complete RPC queued dispatch");
    }

    pub fn worker_count(&self) -> usize {
        self.live_counts().workers
    }

    pub fn pending_request_count(&self) -> usize {
        self.live_counts().pending_requests
    }

    /// What the families last published. Asks none of them.
    fn live_counts(&self) -> RpcLiveCounts {
        if self.family_runtime.is_stopped() {
            return RpcLiveCounts::default();
        }
        self.config
            .published_counts
            .fold(RpcLiveCounts::default(), |mut total, counts| {
                total.workers = total.workers.saturating_add(counts.workers);
                total.pending_requests = total
                    .pending_requests
                    .saturating_add(counts.pending_requests);
                total
            })
            .0
    }

    #[cfg(test)]
    pub(super) fn sync_admin_snapshot(&self) {
        for family in self.control_targets() {
            let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
            if let Err(error) =
                self.try_send_control(family, RpcDomainCommand::SyncAdminSnapshot(Some(reply_tx)))
            {
                tracing::warn!(domain = "rpc", error = %error, "RPC admin snapshot enqueue failed");
                continue;
            }
            let _ = reply_rx.recv_timeout(Duration::from_secs(1));
        }
    }

    /// Ask each of `families` that serves, or every one that serves without a
    /// list, to publish its admin rows if they changed, and wait for none. A family that could not be asked has no
    /// reply.
    pub fn request_admin_snapshot_refresh(
        &self,
        families: Option<&[RouteFamily]>,
    ) -> Vec<(RouteFamily, Option<crossbeam_channel::Receiver<()>>)> {
        self.family_families
            .iter()
            .copied()
            .filter(|family| families.is_none_or(|wanted| wanted.contains(family)))
            .filter(|family| !self.family_runtime.is_family_failed(*family))
            .map(|family| {
                let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
                let command = RpcDomainCommand::RefreshAdminSnapshotIfDirty(Some(reply_tx));
                let sent = self.try_send_control(Some(family), command);
                (family, sent.ok().map(|()| reply_rx))
            })
            .collect()
    }

    pub fn refresh_admin_snapshot_if_dirty(&self) {
        let deadline = Instant::now() + Duration::from_secs(1);
        let mut replies = Vec::new();
        for family in self.serving_targets() {
            let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
            if let Err(error) = self.try_send_control(
                family,
                RpcDomainCommand::RefreshAdminSnapshotIfDirty(Some(reply_tx)),
            ) {
                tracing::warn!(domain = "rpc", error = %error, "RPC admin snapshot refresh enqueue failed");
                continue;
            }
            replies.push(reply_rx);
        }
        // All families share the wait. A busy one keeps its older rows.
        for reply in replies {
            let _ = reply.recv_deadline(deadline);
        }
    }

    #[cfg(test)]
    pub(super) fn apply_session_cleanup(&self, session_id: u64) -> RpcSessionCleanupResult {
        let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
        if let Err(error) = self.try_send_control(
            self.primary_control_target(),
            RpcDomainCommand::ApplySessionCleanupForTests(session_id, reply_tx),
        ) {
            tracing::warn!(domain = "rpc", error = %error, "RPC session cleanup enqueue failed");
            return RpcSessionCleanupResult::default();
        }

        reply_rx
            .recv_timeout(Duration::from_secs(1))
            .unwrap_or_default()
    }

    #[cfg(test)]
    pub(super) fn apply_worker_unsubscribe(
        &self,
        worker_addr: &RouteAddress,
        session_id: u64,
    ) -> RpcWorkerCleanupResult {
        let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
        if let Err(error) = self.try_send_control(
            Some(*worker_addr.family()),
            RpcDomainCommand::ApplyWorkerUnsubscribeForTests(
                worker_addr.clone(),
                session_id,
                reply_tx,
            ),
        ) {
            tracing::warn!(domain = "rpc", error = %error, "RPC worker unsubscribe enqueue failed");
            return RpcWorkerCleanupResult::default();
        }

        reply_rx
            .recv_timeout(Duration::from_secs(1))
            .unwrap_or_default()
    }
}
