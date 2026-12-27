#[cfg(test)]
use super::model::QUEUE_ACTOR_IDLE_TTL;
use super::model::{
    QueueDomain, QueueDomainCommand, QueueDomainConfig, QueueFamilyRuntime, QueueFamilyState,
    QueueLiveCounts, StoredQueues,
};
use super::reservation_book::ReservationBook;
use super::{actor_registry::QueueActorRegistry, maintenance_clock::QueueMaintenanceClock};
use crate::domain::actor::QUEUE_ACTOR_REPLY_TIMEOUT;
use crate::domain::{projection::QueueAdminProjection, QueueMetrics};
use fitz_core::runtime::Router;
use std::collections::{HashMap, HashSet, VecDeque};
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QueueCounts {
    pub pending: usize,
    pub ready: usize,
    pub delayed: usize,
    pub inflight: usize,
    pub dead_letters: usize,
    /// Age of the oldest ready message among queues without an actor in
    /// memory. The admin read model has the ages of the others.
    pub oldest_stored_ready_age_seconds: u64,
    /// The same for messages that are ready or delayed.
    pub oldest_stored_waiting_age_seconds: u64,
}

fn earlier(left: Option<u64>, right: Option<u64>) -> Option<u64> {
    left.into_iter().chain(right).min()
}

impl QueueFamilyState {
    fn new(config: &QueueDomainConfig, family: fitz_core::runtime::routing::RouteFamily) -> Self {
        let stored = config
            .stored_queues
            .iter()
            .flat_map(|queues| queues.iter())
            .filter(|(key, _)| key.family == family)
            .map(|(key, summary)| (key.clone(), *summary));
        let mut state = Self {
            response_payload_limit: config.response_payload_limit,
            route_family: family,
            delivery_service_us: config.delivery_service_us[&family.id()].clone(),
            store: config.family_stores[&family.id()].clone(),

            dedup_store: config.dedup_store.clone(),
            actor_registry: QueueActorRegistry::new(
                config.max_attempts,
                config.retention,
                stored,
                config.projection.read_model.activity.register(family),
            ),
            max_empty_actors: super::model::QUEUE_MAX_EMPTY_ACTORS,
            reservation_book: ReservationBook::new(config.inventory_error.clone()),
            families: HashMap::new(),
            cleaned_up_sessions: fitz_core::runtime::CleanedUpSessions::new(
                fitz_core::domains::DOMAIN_ACTOR_MAILBOX_CAPACITY,
            ),
            next_sub_id: AtomicU64::new(1),
            initial_notifications: VecDeque::new(),
            last_answer: super::responses::last_answer(config.router.clone()),
            router: config.router.clone(),
            projection: config.projection.clone(),
            dead_letter_view: super::observability::DeadLetterView::default(),
            metrics: config.metrics.clone(),
            published_counts: config.published_counts.register(family),
            active: config.active.clone(),
            runtime_sweep_pending: config.runtime_sweep_pending[&family.id()].clone(),
            #[cfg(test)]
            panic_next_runtime_sweep: AtomicBool::new(false),
            maintenance_clock: QueueMaintenanceClock::new(
                Instant::now(),
                config.fast_flush_interval,
            ),
            dirty_fast_flush_families: HashSet::new(),
            fast_flush_client: config.fast_flush_client.clone(),
            in_flight_fast_flushes: HashMap::new(),
        };
        // Stored messages count from the start, not from their first use.
        state.refresh_metrics_gauges();
        state
    }
}

impl QueueDomain {
    /// Constructs a queue sink over a raw Midge engine after preparing persisted queue state.
    ///
    /// # Errors
    ///
    /// Returns an error when persisted queue state is invalid or cannot be reconciled.
    #[allow(private_bounds)]
    #[cfg(test)]
    pub fn try_new(
        store: impl Into<crate::domain::actor::recovery_store::QueueStore>,
        router: Arc<Router>,
        admin_read_model: Arc<crate::control::admin::AdminReadModel>,
        dedup_store: Arc<crate::utils::idempotency::DedupStore>,
    ) -> Result<Self, String> {
        Self::try_new_with_storage(store, router, admin_read_model, dedup_store)
    }

    /// Build the Queue domain on the broker's provisioned storage engine.
    ///
    /// # Errors
    /// Returns a storage initialization error.
    pub fn try_new_with_engine(
        storage: fitz_storage::storage::FitzStorageEngine,
        router: Arc<Router>,
        admin: Arc<crate::control::admin::AdminReadModel>,
        dedup: Arc<crate::utils::idempotency::DedupStore>,
    ) -> Result<Self, String> {
        Self::try_new_with_storage(
            crate::domain::actor::recovery_store::QueueStore::from(storage),
            router,
            admin,
            dedup,
        )
    }

    pub(crate) fn try_new_with_storage(
        store: impl Into<crate::domain::actor::recovery_store::QueueStore>,
        router: Arc<Router>,
        admin_read_model: Arc<crate::control::admin::AdminReadModel>,
        dedup_store: Arc<crate::utils::idempotency::DedupStore>,
    ) -> Result<Self, String> {
        let store = store.into();
        crate::domain::QueueActor::prepare_persisted_state_for_existing_families(store.clone())?;
        let stored_queues = QueueFamilyState::inventory_stored_queues(&store)?;
        Ok(Self::new_with_storage_and_inventory(
            store,
            router,
            admin_read_model,
            dedup_store,
            stored_queues,
            None,
        ))
    }

    #[allow(private_bounds)]
    pub fn new(
        store: impl Into<crate::domain::actor::recovery_store::QueueStore>,
        router: Arc<Router>,
        admin_read_model: Arc<crate::control::admin::AdminReadModel>,
        dedup_store: Arc<crate::utils::idempotency::DedupStore>,
    ) -> Self {
        Self::new_with_storage(store, router, admin_read_model, dedup_store)
    }

    pub(crate) fn new_with_storage(
        store: impl Into<crate::domain::actor::recovery_store::QueueStore>,
        router: Arc<Router>,
        admin_read_model: Arc<crate::control::admin::AdminReadModel>,
        dedup_store: Arc<crate::utils::idempotency::DedupStore>,
    ) -> Self {
        let store = store.into();
        let (stored_queues, inventory_error) = Self::read_stored_queues(&store);
        Self::new_with_storage_and_inventory(
            store,
            router,
            admin_read_model,
            dedup_store,
            stored_queues,
            inventory_error,
        )
    }

    /// The queues with stored messages, or none and why they are not known.
    fn read_stored_queues(
        store: &crate::domain::actor::recovery_store::QueueStore,
    ) -> (StoredQueues, Option<String>) {
        QueueFamilyState::inventory_stored_queues(store).map_or_else(
            |error| {
                tracing::warn!(
                    domain = "queue",
                    error = %error,
                    "Queue inventory unavailable"
                );
                (StoredQueues::new(), Some(error))
            },
            |stored_queues| (stored_queues, None),
        )
    }

    #[allow(clippy::needless_pass_by_value)]
    fn new_with_storage_and_inventory(
        store: crate::domain::actor::recovery_store::QueueStore,
        router: Arc<Router>,
        admin_read_model: Arc<crate::control::admin::AdminReadModel>,
        dedup_store: Arc<crate::utils::idempotency::DedupStore>,
        stored_queues: StoredQueues,
        inventory_error: Option<String>,
    ) -> Self {
        let route_families = store
            .family_ids()
            .expect("Queue column families were inventoried during construction")
            .into_iter()
            .filter(|family| *family != 0)
            .map(fitz_core::runtime::routing::RouteFamily::new)
            .collect::<Vec<_>>();
        let active = Arc::new(AtomicBool::new(true));
        let projection = Arc::new(QueueAdminProjection::new(admin_read_model));
        let delivery_service_us = Arc::new(
            route_families
                .iter()
                .map(|family| {
                    (
                        family.id(),
                        Arc::new(std::sync::atomic::AtomicU64::new(
                            super::model::assumed_service_us(),
                        )),
                    )
                })
                .collect(),
        );
        let runtime_sweep_pending = Arc::new(
            route_families
                .iter()
                .map(|family| (family.id(), Arc::new(AtomicBool::new(false))))
                .collect(),
        );
        let family_stores = route_families
            .iter()
            .map(|family| (family.id(), store.for_family()))
            .collect();
        let inflight_client_deliveries = route_families
            .iter()
            .map(|family| (family.id(), Arc::default()))
            .collect();
        let config = QueueDomainConfig {
            max_attempts: None,
            retention: crate::domain::retention::QueueRetention::default(),
            response_payload_limit: crate::domain::protocol::MAX_QUEUE_RESPONSE_PAYLOAD_BYTES,
            store,
            family_stores: Arc::new(family_stores),

            dedup_store,
            router,
            projection,
            metrics: None,
            active: active.clone(),
            fast_flush_interval: None,
            fast_flush_client: None,
            stored_queues: Some(Arc::new(stored_queues)),
            inventory_error,
            delivery_service_us,
            runtime_sweep_pending,
            published_counts: Arc::default(),
        };
        let family_runtime = Self::spawn_family_runtime(&config, active.clone(), &route_families);
        Self {
            config,
            active,
            family_runtime,
            route_families,
            inflight_client_deliveries,
            fast_flush_worker: None,
        }
    }

    fn spawn_family_runtime(
        config: &QueueDomainConfig,
        active: Arc<AtomicBool>,
        route_families: &[fitz_core::runtime::routing::RouteFamily],
    ) -> fitz_core::runtime::FamilyActorPoolRuntime<QueueDomainCommand> {
        let pool = fitz_core::runtime::FamilyActorPool::new(route_families)
            .expect("validated Queue family actor pool configuration");
        let family_config = config.clone();
        fitz_core::runtime::FamilyActorPoolRuntime::spawn_with_family_failed_metric(
            pool,
            active,
            move |family| QueueFamilyRuntime {
                core: QueueFamilyState::new(&family_config, family),
            },
            |actor, _, _, command| {
                let received = catch_unwind(AssertUnwindSafe(|| actor.receive_command(command)));
                if let Err(panic) = received {
                    if let Some(activity) = &actor.core.actor_registry.activity {
                        activity.stop();
                    }
                    // The pool keeps a failed family's state but never uses it.
                    actor.core.withdraw_failed_family();
                    resume_unwind(panic);
                }
                actor.core.publish_live_counts();
            },
            crate::domain::metrics::METRIC_FAMILY_FAILED_CLOSED_TOTAL,
        )
    }

    fn rebuild_actor(&mut self) {
        self.family_runtime.stop();
        if let Some(worker) = self.fast_flush_worker.as_ref() {
            if let Err(error) = worker.wait_until_idle() {
                tracing::error!(
                    domain = "queue",
                    error,
                    "Queue fast flush worker did not drain before actor rebuild"
                );
            }
        }
        if self.config.stored_queues.is_none() {
            let (stored_queues, inventory_error) = Self::read_stored_queues(&self.config.store);
            self.config.stored_queues = Some(Arc::new(stored_queues));
            self.config.inventory_error = inventory_error;
        }
        self.family_runtime =
            Self::spawn_family_runtime(&self.config, self.active.clone(), &self.route_families);
    }

    /// Forget the list of stored queues, which the families have taken over.
    /// Call this after the last setting: each setting builds the families again,
    /// and without the list it has to read all queues from storage for that.
    #[must_use]
    pub fn without_startup_list(mut self) -> Self {
        self.config.stored_queues = None;
        self
    }

    /// Configure the complete message limit before serving Queue traffic.
    #[must_use]
    pub fn with_max_message_bytes(mut self, max_message_bytes: usize) -> Self {
        self.config.response_payload_limit =
            max_message_bytes.saturating_sub(crate::wire::wire2::header::HEADER_LEN);
        self.rebuild_actor();
        self
    }

    /// Configure the reservation-count dead-letter threshold before serving traffic.
    #[must_use]
    pub fn with_max_attempts(mut self, max_attempts: Option<std::num::NonZeroU32>) -> Self {
        self.config.max_attempts = max_attempts;
        self.rebuild_actor();
        self
    }

    #[must_use]
    pub fn with_retention(mut self, retention: crate::domain::retention::QueueRetention) -> Self {
        self.config.retention = retention;
        self.rebuild_actor();
        self
    }

    /// Adds Queue metrics to every configured family runtime.
    ///
    /// # Panics
    ///
    /// Panics if a family runtime retains its core after the runtime has stopped.
    #[must_use]
    #[allow(clippy::needless_pass_by_value)]
    pub fn with_metrics(
        mut self,
        collector: fitz_core::observability::metrics::MetricsCollector,
    ) -> Self {
        self.family_runtime.stop();
        self.config.metrics = Some(QueueMetrics::new(collector));
        self.rebuild_actor();
        self
    }

    #[must_use]
    /// Configures the fast-policy flush interval for every Queue family.
    ///
    /// # Panics
    ///
    /// Panics if a family runtime retains its core after the runtime has stopped,
    /// or if the Queue flush worker cannot be started.
    pub fn with_fast_flush_interval(mut self, interval: Option<Duration>) -> Self {
        self.family_runtime.stop();
        self.config.fast_flush_client = None;
        drop(self.fast_flush_worker.take());
        self.config.fast_flush_interval = interval;
        if interval.is_some() {
            let (worker, client) =
                super::fast_flush::FastFlushWorker::spawn(self.config.store.clone())
                    .expect("spawn Queue fast flush worker");
            self.fast_flush_worker = Some(worker);
            self.config.fast_flush_client = Some(client);
        }
        self.rebuild_actor();
        self
    }

    #[cfg(test)]
    pub(super) fn with_fast_flush_worker_for_tests(
        mut self,
        interval: Duration,
        flush: impl Fn(u32) -> super::fast_flush::FlushResult + Send + 'static,
    ) -> Self {
        self.family_runtime.stop();
        self.config.fast_flush_client = None;
        drop(self.fast_flush_worker.take());
        self.config.fast_flush_interval = Some(interval);
        let (worker, client) = super::fast_flush::FastFlushWorker::spawn_with(flush)
            .expect("spawn test Queue fast flush worker");
        self.fast_flush_worker = Some(worker);
        self.config.fast_flush_client = Some(client);
        self.rebuild_actor();
        self
    }

    pub fn stop(&self) {
        self.active.store(false, Ordering::Relaxed);
        self.family_runtime.stop();
        if let Some(worker) = self.fast_flush_worker.as_ref() {
            if let Err(error) = worker.wait_until_idle() {
                tracing::error!(
                    domain = "queue",
                    error,
                    "Queue fast flush worker did not drain during shutdown"
                );
            }
        }
    }

    pub fn is_active(&self) -> bool {
        self.active.load(Ordering::Relaxed)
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

    #[cfg(test)]
    pub(super) fn is_actor_running(&self) -> bool {
        self.family_runtime.is_running()
    }

    #[cfg(test)]
    pub(super) fn set_inventory_error_for_tests(&self, error: impl Into<String>) {
        let error = error.into();
        for family in &self.route_families {
            let error = error.clone();
            self.inspect_family_for_tests(*family, move |state| {
                state.reservation_book.set_inventory_error(error);
            });
        }
    }

    pub fn panic_actor_for_failpoint(&self) {
        for family in &self.route_families {
            self.panic_family_actor_for_failpoint(*family);
        }
    }

    /// Stop the worker of one family with a panic, as a bug would.
    #[cfg(test)]
    pub(super) fn fail_family_for_tests(&self, family: fitz_core::runtime::routing::RouteFamily) {
        self.family_runtime
            .try_enqueue(
                family,
                fitz_core::runtime::FamilyActorLane::Control,
                QueueDomainCommand::PanicForFailpoint,
            )
            .expect("enqueue the failure");
        let deadline = Instant::now() + crate::domain::QUEUE_CLIENT_REPLY_TIMEOUT;
        while self.family_runtime.is_family_running(family) {
            assert!(Instant::now() < deadline, "the family is still running");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    pub fn panic_family_actor_for_failpoint(
        &self,
        family: fitz_core::runtime::routing::RouteFamily,
    ) {
        let _ = self.family_runtime.try_enqueue(
            family,
            fitz_core::runtime::FamilyActorLane::Control,
            QueueDomainCommand::PanicForFailpoint,
        );
    }

    /// Occupy a family's thread until `release` ends.
    ///
    /// # Panics
    ///
    /// Panics if the family cannot take the command.
    #[cfg(any(test, feature = "test-support"))]
    pub fn block_family_actor_for_tests(
        &self,
        family: fitz_core::runtime::routing::RouteFamily,
        entered: crossbeam_channel::Sender<()>,
        release: crossbeam_channel::Receiver<()>,
    ) {
        self.family_runtime
            .try_enqueue(
                family,
                fitz_core::runtime::FamilyActorLane::Control,
                QueueDomainCommand::BlockForTests(entered, release),
            )
            .expect("enqueue Queue family actor test block");
    }

    #[cfg(test)]
    pub(super) fn stop_actor_for_tests(&self) {
        self.family_runtime.stop();
    }

    #[cfg(test)]
    pub(super) fn actor_count_for_tests(&self) -> usize {
        self.route_families
            .iter()
            .map(|family| {
                self.inspect_family_for_tests(*family, |state| state.actor_registry.len())
            })
            .sum()
    }

    #[cfg(test)]
    pub(super) fn actors_are_empty_for_tests(&self) -> bool {
        self.route_families.iter().all(|family| {
            self.inspect_family_for_tests(*family, |state| state.actor_registry.is_empty())
        })
    }

    #[cfg(test)]
    pub(super) fn known_queue_count_for_tests(&self) -> usize {
        self.route_families
            .iter()
            .map(|family| {
                self.inspect_family_for_tests(*family, |state| state.actor_registry.known_count())
            })
            .sum()
    }

    #[cfg(test)]
    pub(super) fn known_queue_contains_for_tests(&self, key: &crate::domain::QueueKey) -> bool {
        let key = key.clone();
        self.inspect_family_for_tests(key.family, move |state| state.actor_registry.is_known(&key))
    }

    #[cfg(test)]
    pub(super) fn install_actor_for_tests(
        &self,
        key: crate::domain::QueueKey,
        actor: crate::domain::QueueActor,
    ) {
        self.inspect_family_for_tests(key.family, move |state| {
            state.actor_registry.insert_for_tests(&key, actor);
        });
    }

    #[cfg(test)]
    pub(super) fn queue_snapshot_for_tests(
        &self,
        family: fitz_core::runtime::routing::RouteFamily,
        queue_route: &str,
    ) -> crate::domain::QueueAdminSnapshot {
        let key = crate::domain::QueueKey::from_route(
            family,
            &fitz_core::runtime::routing::Route::new(queue_route),
        )
        .expect("queue key");
        self.inspect_family_for_tests(family, move |state| {
            state
                .actor_registry
                .get_mut(&key)
                .expect("warm queue actor")
                .actor
                .admin_snapshot()
        })
    }

    #[cfg(test)]
    pub(super) fn force_actor_idle_for_tests(
        &self,
        family: fitz_core::runtime::routing::RouteFamily,
        queue_route: &str,
    ) {
        let key = crate::domain::QueueKey::from_route(
            family,
            &fitz_core::runtime::routing::Route::new(queue_route),
        )
        .expect("queue key");
        self.inspect_family_for_tests(family, move |state| {
            let mut warm_actor = state
                .actor_registry
                .get_mut(&key)
                .expect("warm queue actor");
            warm_actor.last_used = Instant::now()
                .checked_sub(QUEUE_ACTOR_IDLE_TTL + Duration::from_secs(1))
                .expect("idle deadline should remain representable");
        });
    }

    #[cfg(test)]
    pub(super) fn dirty_fast_flush_contains_family_for_tests(&self, family_id: u32) -> bool {
        self.route_families.iter().any(|family| {
            self.inspect_family_for_tests(*family, move |state| {
                state.dirty_fast_flush_families.contains(&family_id)
            })
        })
    }

    #[cfg(test)]
    pub(super) fn dirty_fast_flush_is_empty_for_tests(&self) -> bool {
        self.route_families.iter().all(|family| {
            self.inspect_family_for_tests(*family, |state| {
                state.dirty_fast_flush_families.is_empty()
            })
        })
    }

    #[cfg(test)]
    pub(super) fn clear_dirty_fast_flush_for_tests(&self) {
        for family in &self.route_families {
            self.inspect_family_for_tests(*family, |state| {
                state.dirty_fast_flush_families.clear();
            });
        }
    }

    #[cfg(test)]
    pub(super) fn insert_dirty_fast_flush_family_for_tests(&self, family_id: u32) {
        self.inspect_family_for_tests(self.route_families[0], move |state| {
            state.dirty_fast_flush_families.insert(family_id);
        });
    }

    #[cfg(test)]
    pub(super) fn watch_families_are_empty_for_tests(&self) -> bool {
        self.route_families
            .iter()
            .all(|family| self.inspect_family_for_tests(*family, |state| state.families.is_empty()))
    }

    #[cfg(test)]
    pub(super) fn set_next_dedup_sweep_at_for_tests(&self, now: Instant) {
        for family in &self.route_families {
            self.inspect_family_for_tests(*family, move |state| {
                state.maintenance_clock.set_next_dedup_sweep_at(now);
            });
        }
    }

    #[cfg(test)]
    pub(super) fn panic_next_runtime_sweep_for_tests(&self) {
        self.inspect_family_for_tests(self.route_families[0], |state| {
            state
                .panic_next_runtime_sweep
                .store(true, Ordering::Release);
        });
    }

    #[cfg(test)]
    pub(super) fn runtime_sweep_pending_for_tests(&self) -> bool {
        self.config
            .runtime_sweep_pending
            .values()
            .any(|pending| pending.load(Ordering::Acquire))
    }

    #[cfg(test)]
    pub(super) fn inspect_family_for_tests<T: Send + 'static>(
        &self,
        family: fitz_core::runtime::routing::RouteFamily,
        inspect: impl FnOnce(&mut QueueFamilyState) -> T + Send + 'static,
    ) -> T {
        let (result_tx, result_rx) = crossbeam_channel::bounded(1);
        let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
        self.family_runtime
            .try_enqueue(
                family,
                fitz_core::runtime::FamilyActorLane::Control,
                QueueDomainCommand::InspectForTests(
                    Box::new(move |state| {
                        let _ = result_tx.send(inspect(state));
                    }),
                    reply_tx,
                ),
            )
            .expect("enqueue Queue family inspection");
        reply_rx
            .recv_timeout(crate::domain::QUEUE_CLIENT_REPLY_TIMEOUT)
            .expect("complete Queue family inspection");
        result_rx
            .recv_timeout(crate::domain::QUEUE_CLIENT_REPLY_TIMEOUT)
            .expect("receive Queue family inspection")
    }

    /// The families that periodic work still has to reach. A failed family is
    /// logged once when it fails and serves nothing after that.
    fn serving_families(&self) -> impl Iterator<Item = &fitz_core::runtime::routing::RouteFamily> {
        self.route_families
            .iter()
            .filter(|family| !self.family_runtime.is_family_failed(**family))
    }

    #[cfg(test)]
    fn send_unit_actor_command(
        &self,
        family: fitz_core::runtime::routing::RouteFamily,
        operation: &'static str,
        build_command: impl FnOnce(crossbeam_channel::Sender<()>) -> QueueDomainCommand,
    ) -> Result<(), fitz_core::runtime::DeliveryError> {
        let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
        if let Err(error) = self.family_runtime.try_enqueue(
            family,
            fitz_core::runtime::FamilyActorLane::Control,
            build_command(reply_tx),
        ) {
            let error = fitz_core::runtime::family_actor_enqueue_error_to_delivery_error(error);
            tracing::warn!(domain = "queue", operation, error = %error, "Queue actor command enqueue failed");
            return Err(error);
        }

        // Returning the outcome rather than swallowing it: callers previously
        // could not tell a completed command from one that timed out, so a
        // silently dropped session cleanup looked identical to a successful
        // one.
        reply_rx
            .recv_timeout(QUEUE_ACTOR_REPLY_TIMEOUT)
            .map_err(|error| {
                tracing::warn!(domain = "queue", operation, error = %error, "Queue actor command reply failed");
                fitz_core::runtime::reply_wait::map_reply_wait_error(error)
            })
    }

    /// Ask each of `families` that serves, or every one that serves without a
    /// list, to publish its admin rows if they changed, and wait for none. A
    /// family that could not be asked has no reply.
    pub fn request_admin_snapshot_refresh(
        &self,
        families: Option<&[fitz_core::runtime::routing::RouteFamily]>,
    ) -> Vec<(
        fitz_core::runtime::routing::RouteFamily,
        Option<fitz_core::runtime::RefreshReply>,
    )> {
        self.serving_families()
            .filter(|family| families.is_none_or(|wanted| wanted.contains(family)))
            .map(|&family| {
                let reply = self
                    .family_runtime
                    .request_refresh(family, QueueDomainCommand::RefreshAdminSnapshotIfDirty);
                (family, reply.ok())
            })
            .collect()
    }

    pub fn refresh_admin_snapshot_if_dirty(&self) {
        // All families share the wait. A busy one keeps its older rows.
        let deadline = Instant::now() + QUEUE_ACTOR_REPLY_TIMEOUT;
        for (_, reply) in self.request_admin_snapshot_refresh(None) {
            let _ = reply.map(|reply| reply.wait_until(deadline));
        }
    }

    /// What the families last published. Asks none of them.
    fn live_counts(&self) -> QueueLiveCounts {
        if self.family_runtime.is_stopped() {
            return QueueLiveCounts::default();
        }
        self.config
            .published_counts
            .fold(QueueLiveCounts::default(), |mut total, counts| {
                total.pending = total.pending.saturating_add(counts.pending);
                total.ready = total.ready.saturating_add(counts.ready);
                total.delayed = total.delayed.saturating_add(counts.delayed);
                total.inflight = total.inflight.saturating_add(counts.inflight);
                total.dead_letters = total.dead_letters.saturating_add(counts.dead_letters);
                total.oldest_stored_ready_at_ms = earlier(
                    total.oldest_stored_ready_at_ms,
                    counts.oldest_stored_ready_at_ms,
                );
                total.oldest_stored_waiting_at_ms = earlier(
                    total.oldest_stored_waiting_at_ms,
                    counts.oldest_stored_waiting_at_ms,
                );
                total
            })
            .0
    }

    pub fn counts(&self) -> QueueCounts {
        Self::counts_from(&self.live_counts())
    }

    /// The counts of one family, if it has published any. Asks it nothing.
    pub fn family_counts(
        &self,
        family: fitz_core::runtime::routing::RouteFamily,
    ) -> Option<QueueCounts> {
        let counts = self.config.published_counts.get(family)?;
        Some(Self::counts_from(&counts))
    }

    fn counts_from(counts: &QueueLiveCounts) -> QueueCounts {
        let now_ms =
            fitz_core::runtime::clock::Clock::now_epoch_ms(&fitz_core::runtime::clock::SystemClock);
        let age_seconds =
            |at_ms: Option<u64>| at_ms.map_or(0, |at_ms| now_ms.saturating_sub(at_ms) / 1_000);
        QueueCounts {
            pending: counts.pending,
            ready: counts.ready,
            delayed: counts.delayed,
            inflight: counts.inflight,
            dead_letters: counts.dead_letters,
            oldest_stored_ready_age_seconds: age_seconds(counts.oldest_stored_ready_at_ms),
            oldest_stored_waiting_age_seconds: age_seconds(counts.oldest_stored_waiting_at_ms),
        }
    }

    pub fn sweep_runtime_state(&self) {
        self.request_runtime_sweep_at(Instant::now());
    }

    /// Wait until storage has applied or rejected the writes that it did not
    /// confirm. The next sweep opens their queues again.
    ///
    /// This blocks while storage is stuck, so it must not run together with
    /// other maintenance.
    pub fn settle_unknown_writes(&self) {
        for (family, store) in self.config.family_stores.iter() {
            match store.settle_unknown_writes(*family) {
                Ok(false) => {}
                Ok(true) => tracing::info!(
                    domain = "queue",
                    family,
                    "Queue writes with an unknown outcome are settled; their queues open again"
                ),
                Err(error) => tracing::debug!(
                    domain = "queue",
                    family,
                    error = %error,
                    "Queue storage has not settled earlier writes yet"
                ),
            }
        }
    }

    /// Act as if storage did not confirm a write of `family`.
    #[cfg(any(test, feature = "test-support"))]
    pub fn add_unsettled_write_for_tests(&self, family: fitz_core::runtime::routing::RouteFamily) {
        self.config.family_stores[&family.id()].add_unsettled_write_for_tests();
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn has_unsettled_writes_for_tests(&self) -> bool {
        let mut stores = self.config.family_stores.values();
        stores.any(|store| store.settled_writes() < store.last_unsettled_write())
    }

    #[cfg(test)]
    pub(super) fn sweep_runtime_state_at(&self, now: Instant) {
        for family in &self.route_families {
            let _ = self.send_unit_actor_command(*family, "sweep_runtime_state", |reply| {
                QueueDomainCommand::SweepRuntimeStateAt(now, Some(reply))
            });
        }
    }

    pub(super) fn request_runtime_sweep_at(&self, now: Instant) -> bool {
        let mut enqueued = false;
        for family in self.serving_families() {
            let pending = &self.config.runtime_sweep_pending[&family.id()];
            if pending.swap(true, Ordering::AcqRel) {
                continue;
            }
            if let Err(error) = self.family_runtime.try_enqueue(
                *family,
                fitz_core::runtime::FamilyActorLane::Control,
                QueueDomainCommand::SweepRuntimeStateAt(now, None),
            ) {
                pending.store(false, Ordering::Release);
                tracing::warn!(domain = "queue", family = family.id(), operation = "sweep_runtime_state", error = %error, "Queue actor command enqueue failed");
            } else {
                enqueued = true;
            }
        }
        enqueued
    }

    ///
    /// # Errors
    /// Returns an error if the family command or its storage read fails.
    pub fn inspect_dead_letter(
        &self,
        key: &crate::domain::QueueKey,
        id: crate::domain::MessageId,
    ) -> Result<Option<crate::domain::projection::QueueDeadLetterSnapshot>, String> {
        self.family_runtime
            .request_read(key.family, |reply| {
                QueueDomainCommand::InspectDeadLetter(key.clone(), id, reply)
            })
            .map_err(|error| format!("Queue point inspection could not be admitted: {error}"))?
            .recv_timeout(QUEUE_ACTOR_REPLY_TIMEOUT)
            .map_err(|error| format!("Queue point inspection did not complete: {error}"))?
    }
}
