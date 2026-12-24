use super::observability::HandledCall;
use super::state_model::{
    RpcDomain, RpcDomainCommand, RpcDomainConfig, RpcFamilyRuntime, RpcFamilyState, RpcLiveCounts,
    RpcState, RPC_DEFAULT_CANCELLATION_GRACE, RPC_DEFAULT_REQUEST_TIMEOUT,
    RPC_DEFAULT_ROUTE_PENDING_CAPACITY, RPC_MIN_TIMEOUT_SWEEP_INTERVAL,
};
use fitz_core::runtime::routing::RouteFamily;
use fitz_core::runtime::{DeliveryError, Router};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn configured_cancellation_grace_period() -> Duration {
    const SETTING: &str = "FITZ_RPC_CANCELLATION_GRACE_MS";
    match std::env::var(SETTING) {
        Err(std::env::VarError::NotPresent) => {
            cancellation_grace_period_from_setting(None).expect("absent setting uses the default")
        }
        Ok(value) => {
            if let Some(grace) = cancellation_grace_period_from_setting(Some(&value)) {
                grace
            } else {
                tracing::warn!(
                    setting = SETTING,
                    value = %value,
                    "Invalid RPC cancellation grace; using five seconds"
                );
                RPC_DEFAULT_CANCELLATION_GRACE
            }
        }
        Err(error) => {
            tracing::warn!(
                setting = SETTING,
                error = %error,
                "Could not read RPC cancellation grace; using five seconds"
            );
            RPC_DEFAULT_CANCELLATION_GRACE
        }
    }
}

fn cancellation_grace_period_from_setting(value: Option<&str>) -> Option<Duration> {
    match value {
        None => Some(RPC_DEFAULT_CANCELLATION_GRACE),
        Some(value) => value
            .parse::<u32>()
            .ok()
            .filter(|millis| *millis <= crate::wire::rpc_codec::MAX_RPC_BUDGET_MILLIS)
            .map(|millis| Duration::from_millis(u64::from(millis))),
    }
}

impl RpcDomain {
    pub fn new(
        router: Arc<Router>,
        admin_read_model: Arc<crate::control::admin::AdminReadModel>,
    ) -> Self {
        Self::new_inner(router, admin_read_model, vec![RouteFamily::new(1)])
    }

    pub fn new_with_families(
        router: Arc<Router>,
        admin_read_model: Arc<crate::control::admin::AdminReadModel>,
        provisioned_families: &[RouteFamily],
    ) -> Self {
        Self::new_inner(router, admin_read_model, provisioned_families.to_vec())
    }

    fn new_inner(
        router: Arc<Router>,
        admin_read_model: Arc<crate::control::admin::AdminReadModel>,
        family_families: Vec<RouteFamily>,
    ) -> Self {
        let config = RpcDomainConfig {
            router,
            admin_read_model,
            request_timeout: RPC_DEFAULT_REQUEST_TIMEOUT,
            max_message_bytes: fitz_core::protocol::wire2::DEFAULT_MAX_MESSAGE_BYTES as usize,
            cancellation_grace_period: configured_cancellation_grace_period(),
            route_pending_capacity: RPC_DEFAULT_ROUTE_PENDING_CAPACITY,
            global_pending_capacity: super::state_model::RPC_MAX_PENDING_REQUESTS,
            global_pending_count: Arc::new(AtomicUsize::new(0)),
            snapshot_epoch: Instant::now(),
            published_counts: Arc::default(),
            metrics: None,
        };
        let active = Arc::new(AtomicBool::new(true));
        let family_runtime = Self::spawn_family_runtime(&config, active.clone(), &family_families)
            .expect("validated RPC family actor pool configuration");
        Self {
            config,
            active,
            family_runtime,
            family_families,
        }
    }

    fn spawn_family_runtime(
        config: &RpcDomainConfig,
        active: Arc<AtomicBool>,
        families: &[RouteFamily],
    ) -> Result<fitz_core::runtime::FamilyActorPoolRuntime<RpcDomainCommand>, String> {
        let pool = fitz_core::runtime::FamilyActorPool::new(families)
            .map_err(|error| format!("create RPC family actor pool: {error}"))?;
        let family_config = config.clone();
        Ok(
            fitz_core::runtime::FamilyActorPoolRuntime::spawn_with_family_failed_metric(
                pool,
                active.clone(),
                move |family| Self::new_family_state(&family_config, family),
                move |state, family, _lane, command| {
                    let mut runtime = RpcFamilyRuntime {
                        core: state,
                        active: active.as_ref(),
                        undecided_call: None,
                    };
                    let mut handled = None;
                    let mut handled_reply = None;
                    let result =
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match command {
                            RpcDomainCommand::Deliver(envelope, reply) => {
                                handled = HandledCall::from_envelope(&envelope);
                                let reply = handled_reply.insert(reply);
                                let result = if *envelope.destination().family() == family {
                                    runtime.deliver_envelope(&envelope)
                                } else {
                                    Err(DeliveryError::ActorStopped)
                                };
                                runtime.publish_live_counts();
                                let _ = reply.send(result);
                            }
                            RpcDomainCommand::ExpireTimedOutRequestsAt(now, reply) => {
                                runtime.expire_timed_out_requests_at(now);
                                runtime.publish_live_counts();
                                if let Some(reply) = reply {
                                    let _ = reply.send(());
                                }
                            }
                            #[cfg(test)]
                            RpcDomainCommand::SyncAdminSnapshot(reply) => {
                                runtime.sync_admin_snapshot();
                                if let Some(reply) = reply {
                                    let _ = reply.send(());
                                }
                            }
                            RpcDomainCommand::RefreshAdminSnapshotIfDirty(reply) => {
                                runtime.refresh_admin_snapshot_if_dirty();
                                if let Some(reply) = reply {
                                    let _ = reply.send(());
                                }
                            }
                            #[cfg(test)]
                            RpcDomainCommand::ApplySessionCleanupForTests(session_id, reply) => {
                                let cleaned = runtime.apply_session_cleanup(session_id);
                                runtime.publish_live_counts();
                                let _ = reply.send(cleaned);
                            }
                            #[cfg(test)]
                            RpcDomainCommand::ApplyWorkerUnsubscribeForTests(
                                worker_addr,
                                session_id,
                                reply,
                            ) => {
                                let removed =
                                    runtime.apply_worker_unsubscribe(&worker_addr, session_id);
                                runtime.publish_live_counts();
                                let _ = reply.send(removed);
                            }
                            RpcDomainCommand::PanicForFailpoint => {
                                panic!("injected RPC family actor panic");
                            }
                            #[cfg(any(test, feature = "test-support"))]
                            RpcDomainCommand::BlockForTests(entered, release) => {
                                let _ = entered.send(());
                                let _ = release.recv();
                            }
                            #[cfg(test)]
                            RpcDomainCommand::InspectForTests(inspect, reply) => {
                                inspect(runtime.core);
                                runtime.publish_live_counts();
                                let _ = reply.send(());
                            }
                            #[cfg(test)]
                            RpcDomainCommand::ForwardQueuedDispatchForTests(dispatch, reply) => {
                                runtime.forward_queued_dispatch(&dispatch);
                                runtime.publish_live_counts();
                                let _ = reply.send(());
                            }
                        }));
                    if let Err(panic) = result {
                        runtime.reclaim_failed_family_state(handled.as_ref());
                        // Ingress counts a call whose reply channel closes
                        // without an answer. This one was handled.
                        if let Some(reply) = handled_reply {
                            let _ = reply.send(Err(DeliveryError::ActorStopped));
                        }
                        std::panic::resume_unwind(panic);
                    }
                    runtime.publish_live_counts();
                },
                crate::domain::metrics::METRIC_FAMILY_FAILED_CLOSED_TOTAL,
            ),
        )
    }

    pub(super) fn new_family_state(
        config: &RpcDomainConfig,
        family: RouteFamily,
    ) -> RpcFamilyState {
        let published_counts = config.published_counts.register(family);
        published_counts.publish(RpcLiveCounts::default());
        RpcFamilyState {
            family,
            state: RpcState::new(),
            cleaned_up_sessions: fitz_core::runtime::CleanedUpSessions::new(
                fitz_core::domains::DOMAIN_ACTOR_MAILBOX_CAPACITY,
            ),
            router: config.router.clone(),
            admin_read_model: config.admin_read_model.clone(),
            request_timeout: config.request_timeout,
            max_message_bytes: config.max_message_bytes,
            cancellation_grace_period: config.cancellation_grace_period,
            route_pending_capacity: config.route_pending_capacity,
            global_pending_capacity: config.global_pending_capacity,
            global_pending_count: config.global_pending_count.clone(),
            snapshot_dirty: AtomicBool::new(false),
            snapshot_syncing: AtomicBool::new(false),
            last_snapshot_elapsed_us: AtomicU64::new(0),
            last_inline_timeout_elapsed_us: AtomicU64::new(0),
            snapshot_epoch: config.snapshot_epoch,
            metrics: config.metrics.clone(),
            published_counts,
            last_published: RpcLiveCounts::default(),
        }
    }

    fn rebuild_actor(&mut self) {
        self.family_runtime.stop();
        self.family_runtime =
            Self::spawn_family_runtime(&self.config, self.active.clone(), &self.family_families)
                .expect("validated RPC family actor pool configuration");
    }

    #[must_use]
    pub fn with_request_timeout(mut self, request_timeout: Duration) -> Self {
        self.family_runtime.stop();
        self.config.request_timeout = if request_timeout.is_zero() {
            RPC_MIN_TIMEOUT_SWEEP_INTERVAL
        } else {
            request_timeout
        };
        self.rebuild_actor();
        self
    }

    /// Refuse calls whose worker delivery would exceed `max_message_bytes`,
    /// counting the message header.
    #[must_use]
    pub fn with_max_message_bytes(mut self, max_message_bytes: usize) -> Self {
        self.family_runtime.stop();
        self.config.max_message_bytes = max_message_bytes;
        self.rebuild_actor();
        self
    }

    #[must_use]
    pub fn with_route_pending_capacity(mut self, route_pending_capacity: usize) -> Self {
        self.family_runtime.stop();
        self.config.route_pending_capacity = route_pending_capacity.max(1);
        self.rebuild_actor();
        self
    }

    #[cfg(test)]
    pub(super) fn with_global_pending_capacity_for_tests(
        mut self,
        global_pending_capacity: usize,
    ) -> Self {
        self.family_runtime.stop();
        self.config.global_pending_capacity = global_pending_capacity.max(1);
        self.rebuild_actor();
        self
    }

    #[must_use]
    pub fn with_metrics(
        mut self,
        metrics: fitz_core::observability::metrics::MetricsCollector,
    ) -> Self {
        self.family_runtime.stop();
        self.config.metrics = Some(crate::domain::RpcMetrics::new(metrics));
        self.rebuild_actor();
        self
    }
}

#[cfg(test)]
mod cancellation_grace_tests;
