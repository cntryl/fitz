use super::budget::Budget;
use super::delivery::DeliveryQueue;
#[cfg(test)]
use super::model::StreamReadExecution;
use super::model::{
    AdminStreamReadRequest, StreamDomain, StreamDomainCommand, StreamDomainConfig,
    StreamFamilyRuntime, StreamFamilyState, StreamLiveCounts, StreamRuntimeLimits,
};
use super::storage_workers::{StorageThreads, StorageWorkers};
use super::subscriptions::SubscriptionRegistry;
use crate::domain::metrics::StreamDurableMetrics;
use crate::domain::{StreamMetrics, StreamReadItem, StreamStorageLayout};
#[cfg(test)]
use fitz_core::runtime::routing::Route;
use fitz_core::runtime::routing::RouteFamily;
use fitz_core::runtime::{
    CleanedUpSessions, FamilyActorPool, FamilyActorPoolRuntime, RefreshReply, Router,
};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

impl StreamFamilyState {
    fn new(config: &StreamDomainConfig, family: RouteFamily) -> Self {
        let dirty = Arc::clone(
            config
                .admin_dirty_flags
                .get(&family)
                .expect("provisioned Stream family has admin dirty flag"),
        );
        dirty.store(true, Ordering::Release);
        Self {
            activity: config.admin_projection.read_model.activity.register(family),
            family,
            admin_provisioned_families: config.admin_provisioned_families.clone(),
            admin_unprovisioned_owner: config.admin_unprovisioned_owner,
            stream_store: config.stream_store.clone(),
            actors: HashMap::new(),
            read_filters: super::read_filters::ReadFilterRegistry::new(
                config.read_filter_budget.clone(),
            ),
            session_owners: super::session_owners::StreamSessionOwners::default(),
            cleaned_up_sessions: CleanedUpSessions::new(
                fitz_core::domains::DOMAIN_ACTOR_MAILBOX_CAPACITY,
            ),
            subscriptions: SubscriptionRegistry::new(
                config.next_subscription_id.clone(),
                config.subscription_bytes.clone(),
                config.subscriptions_per_session,
            ),
            delivery: DeliveryQueue::new(&config.delivery_budgets),
            next_session_id: config.next_session_id.clone(),
            cursor_integrity_key: config.cursor_integrity_key.clone(),
            router: config.router.clone(),
            observability: super::observability_state::StreamObservability::new(
                config.admin_projection.clone(),
                dirty,
                config.live_gauges.clone(),
                config.durable_metrics.clone(),
            ),
            event_count: super::event_count::EventCount::default(),
            tick_recovery: super::tick_recovery::TickRecovery::default(),
            sync_write_mode: config.sync_write_mode,
            metrics: config.metrics.clone(),
            active: config.active.clone(),
        }
    }
}

/// How long to wait for the families to publish their admin rows. A test waits
/// longer, because it reads them next and the machine can be busy.
const ADMIN_SNAPSHOT_WAIT: Duration = Duration::from_secs(if cfg!(test) { 30 } else { 1 });

impl StreamDomain {
    #[cfg(feature = "benchkit")]
    pub fn subscription_charged_bytes(&self) -> usize {
        self.config.subscription_bytes.used()
    }
    /// Scrub every retained Stream row from read-only storage snapshots.
    ///
    /// # Errors
    /// Returns an error for the first invalid persisted row or storage failure.
    pub fn scrub_persisted_state(&self) -> Result<(), String> {
        self.config
            .stream_store
            .validate_persisted_state_for_existing_families()
    }

    /// Construct a Stream sink using the default storage layout.
    ///
    /// # Errors
    ///
    /// Returns an initialization error when storage activation, persisted
    /// state validation, or cursor-key generation fails.
    #[allow(private_bounds)]
    pub fn try_new(
        store: impl Into<crate::domain::store::StreamDomainStorage>,
        router: Arc<Router>,
        admin_read_model: Arc<crate::control::admin::AdminReadModel>,
        write_options: super::StreamStorageWriteOptions,
    ) -> Result<Self, super::StreamSinkInitError> {
        Self::new_with_storage_layout(
            store,
            router,
            admin_read_model,
            StreamStorageLayout::default(),
            write_options,
        )
        .map_err(super::StreamSinkInitError::new)
    }

    /// # Errors
    ///
    /// Returns an error if the configured stream storage layout cannot be
    /// initialized or if existing families fail persisted-state validation.
    #[allow(private_bounds)]
    pub fn new_with_layout(
        store: impl Into<crate::domain::store::StreamDomainStorage>,
        router: Arc<Router>,
        admin_read_model: Arc<crate::control::admin::AdminReadModel>,
        stream_storage_layout: StreamStorageLayout,
        write_options: super::StreamStorageWriteOptions,
    ) -> Result<Self, String> {
        Self::new_with_storage_layout(
            store,
            router,
            admin_read_model,
            stream_storage_layout,
            write_options,
        )
    }

    ///
    /// # Errors
    /// Returns an error if the selected layout or its persisted state cannot be initialized.
    pub fn new_with_storage_layout(
        store: impl Into<crate::domain::store::StreamDomainStorage>,
        router: Arc<Router>,
        admin_read_model: Arc<crate::control::admin::AdminReadModel>,
        stream_storage_layout: StreamStorageLayout,
        write_options: super::StreamStorageWriteOptions,
    ) -> Result<Self, String> {
        Self::new_with_storage_layout_and_families(
            store,
            router,
            admin_read_model,
            stream_storage_layout,
            None,
            write_options,
            (fitz_core::protocol::wire2::DEFAULT_MAX_MESSAGE_BYTES as usize).into(),
        )
    }

    ///
    /// # Errors
    /// Returns an error if storage or any provisioned route family cannot be initialized.
    pub fn new_with_storage_layout_and_families(
        store: impl Into<crate::domain::store::StreamDomainStorage>,
        router: Arc<Router>,
        admin_read_model: Arc<crate::control::admin::AdminReadModel>,
        stream_storage_layout: StreamStorageLayout,
        provisioned_families: Option<&[RouteFamily]>,
        write_options: super::StreamStorageWriteOptions,
        limits: StreamRuntimeLimits,
    ) -> Result<Self, String> {
        let stream_store = store.into().into_store(
            stream_storage_layout,
            write_options.sync_intent(),
            write_options.buffered_intent(),
            limits.max_message_bytes,
        );
        stream_store.ensure_layout_activation_for_existing_families()?;
        stream_store.validate_state_on_startup()?;
        let mut cursor_integrity_key = [0u8; 32];
        getrandom::fill(&mut cursor_integrity_key)
            .map_err(|error| format!("generate Stream cursor integrity key failed: {error}"))?;

        let family_families =
            provisioned_families.map_or_else(|| vec![RouteFamily::new(1)], <[RouteFamily]>::to_vec);
        let admin_unprovisioned_owner = family_families
            .first()
            .copied()
            .ok_or_else(|| "no Stream route family is provisioned".to_string())?;
        let active = Arc::new(AtomicBool::new(true));
        let durable_metrics = Arc::new(StreamDurableMetrics::default());
        let admin_dirty_flags = Arc::new(
            family_families
                .iter()
                .copied()
                .map(|family| (family, Arc::new(AtomicBool::new(true))))
                .collect(),
        );
        let config = StreamDomainConfig {
            stream_store,
            next_session_id: Arc::new(AtomicU64::new(1)),
            next_subscription_id: Arc::new(AtomicU64::new(1)),
            subscription_bytes: Budget::new(limits.subscriptions.bytes.get()),
            read_filter_budget: super::read_filters::SharedReadFilterBudget::new(
                limits.read_filters,
            )?,
            subscriptions_per_session: limits.subscriptions.per_session.get(),
            delivery_budgets: super::delivery::SharedDeliveryBudgets::default(),
            cursor_integrity_key: Arc::new(cursor_integrity_key),
            router,
            admin_projection: Arc::new(super::projection::StreamAdminProjection::new(
                admin_read_model,
                durable_metrics.clone(),
            )),
            snapshot_restores: Arc::new(
                family_families
                    .iter()
                    .copied()
                    .map(|family| (family, parking_lot::Mutex::new(())))
                    .collect(),
            ),
            admin_dirty_flags,
            admin_provisioned_families: family_families.iter().map(RouteFamily::as_u64).collect(),
            admin_unprovisioned_owner,
            sync_write_mode: crate::domain::protocol::StreamWriteMode::Sync,
            metrics: None,
            live_gauges: Arc::new(super::live_gauges::StreamLiveGaugeCoordinator::new(None)),
            durable_metrics,
            active: active.clone(),
        };
        let (family_runtime, storage_threads) =
            Self::spawn_family_runtime(&config, &family_families)?;
        Ok(Self {
            config,
            active,
            family_runtime,
            storage_threads,
            maintenance_taken: family_families.iter().map(|_| Arc::default()).collect(),
            family_families,
        })
    }

    fn spawn_family_runtime(
        config: &StreamDomainConfig,
        families: &[RouteFamily],
    ) -> Result<(FamilyActorPoolRuntime<StreamDomainCommand>, StorageThreads), String> {
        let pool = FamilyActorPool::new(families)
            .map_err(|error| format!("create Stream family actor pool: {error}"))?;
        Ok(Self::spawn_family_runtime_from_pool(config, pool))
    }

    fn spawn_family_runtime_from_pool(
        config: &StreamDomainConfig,
        pool: FamilyActorPool<StreamDomainCommand>,
    ) -> (FamilyActorPoolRuntime<StreamDomainCommand>, StorageThreads) {
        let family_config = config.clone();
        let ingress = pool.ingress();
        let idle_ingress = ingress.clone();
        let commit_ingress = ingress.clone();
        let (workers, threads) =
            StorageWorkers::spawn(ingress.shard_count(), ingress.family_count());
        let runtime = FamilyActorPoolRuntime::spawn_with_family_failed_metric_and_idle(
            pool,
            config.active.clone(),
            move |family| {
                let mut runtime =
                    StreamFamilyRuntime::new(StreamFamilyState::new(&family_config, family));
                runtime.commit_group = super::commit_group::CommitGroup::with_ingress(
                    commit_ingress.clone(),
                    workers.clone(),
                );
                runtime.core.refresh_metrics_gauges();
                Some(Box::new(runtime))
            },
            move |slot, family, _lane, command| {
                // The pool retains failed slots. Owning the state across the callback
                // releases broker credits before the pool records an unwind.
                let mut state = slot.take().expect("running Stream family has state");
                state.core.delivery.begin_turn();
                state.run_command(family, command);
                state.after_command();
                state.core.refresh_metrics_gauges();
                state.offer_continuation(&ingress);
                *slot = Some(state);
            },
            move |slot, _family| {
                let mut state = slot.take().expect("running Stream family has state");
                state.core.delivery.begin_turn();
                state.flush_staged_commits();
                state.core.dispatch_ready_notifications();
                state.service_watermark_timers();
                state.offer_continuation(&idle_ingress);
                *slot = Some(state);
            },
            crate::domain::metrics::METRIC_FAMILY_FAILED_CLOSED_TOTAL,
        );
        (runtime, threads)
    }

    /// Stop the family actors, then wait for the storage jobs they started.
    fn stop_actors(&self) {
        self.family_runtime.stop();
        self.storage_threads.join();
    }

    fn rebuild_actor(&mut self) {
        self.stop_actors();
        (self.family_runtime, self.storage_threads) =
            Self::spawn_family_runtime(&self.config, &self.family_families)
                .expect("validated Stream family actor pool configuration");
    }

    #[must_use]
    pub fn with_metrics(
        mut self,
        collector: fitz_core::observability::metrics::MetricsCollector,
    ) -> Self {
        self.stop_actors();
        self.config.metrics = Some(StreamMetrics::new(collector));
        self.config.live_gauges = Arc::new(super::live_gauges::StreamLiveGaugeCoordinator::new(
            self.config.metrics.clone(),
        ));
        self.rebuild_actor();
        self
    }

    pub fn stop(&self) {
        self.active.store(false, Ordering::Relaxed);
        self.stop_actors();
    }

    pub fn is_active(&self) -> bool {
        self.active.load(Ordering::Relaxed)
    }

    /// Ask every family to run its maintenance. A family still busy with the
    /// previous request is skipped, so ticks cannot fill its control lane.
    pub fn run_maintenance_slice(&self) {
        for (family, taken) in self.family_families.iter().zip(&self.maintenance_taken) {
            // A failed family is logged once when it fails and serves nothing.
            if self.family_runtime.is_family_failed(*family) {
                continue;
            }
            let Some(permit) = fitz_core::runtime::PeriodicPermit::try_acquire(taken) else {
                continue;
            };
            // A late DROP can reset metadata without queuing payload cleanup.
            // The family polls its durable revision even when otherwise idle.
            let command = StreamDomainCommand::RunMaintenance {
                family: family.as_u64(),
                permit,
                reply: None,
            };
            if let Err(error) = self.dispatch_family_control(Some(*family), command) {
                tracing::warn!(
                    domain = "stream",
                    family = family.as_u64(),
                    error,
                    "Stream maintenance enqueue failed"
                );
            }
        }
    }

    #[must_use]
    #[cfg(test)]
    pub fn storage_layout(&self) -> StreamStorageLayout {
        self.config.stream_store.storage_layout()
    }

    /// # Errors
    ///
    /// Returns an error if the requested route cannot be read or if the stream
    /// store rejects the read parameters.
    pub fn admin_read_resource_records(
        &self,
        request: &AdminStreamReadRequest<'_>,
    ) -> Result<(Vec<StreamReadItem>, crate::domain::protocol::ReadCursor), String> {
        if !self.family_families.contains(&request.family) {
            return Err("route family is not provisioned".to_string());
        }
        let filter =
            request
                .discriminator
                .clone()
                .map(|value| crate::domain::protocol::StreamFilterSet {
                    clauses: vec![crate::domain::protocol::StreamFilterClause::Equals(value)],
                });
        let params = crate::domain::store::ReadResourceParams {
            family: request.family.as_u64(),
            realm: request.realm,
            area: request.area,
            resource: request.resource,
            from_offset: request.from_offset,
            limit: request.limit,
            max_bytes: Some(2 * 1024 * 1024),
        };

        self.config
            .stream_store
            .read_resource_with_filter(&params, filter.as_ref())
    }

    #[cfg(test)]
    pub(super) fn is_actor_running(&self) -> bool {
        self.family_runtime.is_running()
    }

    #[cfg(test)]
    pub(super) fn run_maintenance_slice_for_tests(&self, family: RouteFamily) {
        let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
        let command = StreamDomainCommand::RunMaintenance {
            family: family.as_u64(),
            permit: fitz_core::runtime::PeriodicPermit::try_acquire(&Arc::default())
                .expect("a permit of its own"),
            reply: Some(reply_tx),
        };
        self.family_runtime
            .try_enqueue(
                family,
                fitz_core::runtime::FamilyActorLane::Control,
                command,
            )
            .expect("enqueue test Stream maintenance command");
        reply_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("receive test Stream maintenance reply");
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
    pub(super) fn fail_next_promotion_frontier_commit_for_tests(&self) {
        self.config
            .stream_store
            .fail_next_promotion_frontier_commit_for_tests();
    }

    /// Panic every provisioned family's handler. Used by the opt-in failpoint and tests to
    /// drive the pool to full exhaustion; a single family's panic must never
    /// be conflated with domain-wide health, so covering every family here
    /// is required to actually observe pool-wide fail-closed behavior.
    pub fn panic_actor_for_failpoint(&self) {
        for family in &self.family_families {
            let _ =
                self.dispatch_family_control(Some(*family), StreamDomainCommand::PanicForFailpoint);
        }
    }

    pub fn panic_family_actor_for_failpoint(&self, family: RouteFamily) {
        let _ = self.dispatch_family_control(Some(family), StreamDomainCommand::PanicForFailpoint);
    }

    #[cfg(test)]
    pub(super) fn with_shard_count_for_tests(
        mut self,
        shard_count: std::num::NonZeroUsize,
    ) -> Self {
        self.stop_actors();
        let pool = FamilyActorPool::with_shard_count_for_tests(&self.family_families, shard_count)
            .expect("create fixed topology Stream test pool");
        (self.family_runtime, self.storage_threads) =
            Self::spawn_family_runtime_from_pool(&self.config, pool);
        self
    }

    #[cfg(test)]
    pub(super) fn stop_actor_for_tests(&self) {
        self.stop_actors();
    }

    #[cfg(test)]
    pub(super) fn block_family_actor_for_tests(
        &self,
        family: RouteFamily,
        entered: crossbeam_channel::Sender<()>,
        release: crossbeam_channel::Receiver<()>,
    ) {
        self.dispatch_family_control(
            Some(family),
            StreamDomainCommand::BlockForTests(entered, release),
        )
        .expect("enqueue Stream family actor test block");
    }

    #[cfg(test)]
    pub(super) fn queued_for_tests(&self, family: RouteFamily) -> usize {
        self.family_runtime.ingress().queued_len(family)
    }

    #[cfg(test)]
    pub(super) fn sync_write_mode_for_tests(&self) -> crate::domain::protocol::StreamWriteMode {
        self.config.sync_write_mode
    }

    #[cfg(test)]
    pub(super) fn read_area_records_for_tests(
        &self,
        family: RouteFamily,
        realm: &str,
        area: &str,
        from_offset: u64,
        limit: u64,
    ) -> Result<Vec<StreamReadItem>, String> {
        self.config
            .stream_store
            .read_area(family.as_u64(), realm, area, from_offset, limit, None)
            .map(|(records, _cursor)| records)
    }

    #[cfg(test)]
    pub(super) fn read_realm_records_for_tests(
        &self,
        family: RouteFamily,
        realm: &str,
        from_offset: u64,
        limit: u64,
    ) -> Result<Vec<StreamReadItem>, String> {
        self.config
            .stream_store
            .read_realm(family.as_u64(), realm, from_offset, limit, None)
            .map(|(records, _cursor)| records)
    }

    #[cfg(test)]
    pub(super) fn get_watermark_for_tests(
        &self,
        family: RouteFamily,
        realm: &str,
        area: &str,
    ) -> Result<u64, String> {
        self.config
            .stream_store
            .get_watermark(family.as_u64(), realm, area)
    }

    #[cfg(test)]
    pub(super) fn get_realm_watermark_for_tests(
        &self,
        family: RouteFamily,
        realm: &str,
    ) -> Result<u64, String> {
        self.config
            .stream_store
            .get_realm_watermark(family.as_u64(), realm)
    }

    #[cfg(test)]
    pub(super) fn delete_compact_resource_page_for_tests(
        &self,
        family: RouteFamily,
        realm: &str,
        area: &str,
        resource: &str,
        page_start_offset: u64,
    ) -> Result<(), String> {
        self.config
            .stream_store
            .delete_compact_resource_page_for_tests(
                family.as_u64(),
                realm,
                area,
                resource,
                page_start_offset,
            )
    }

    #[cfg(test)]
    pub(super) fn encode_metadata_response_data_for_tests(
        &self,
        family: RouteFamily,
        route: &Route,
    ) -> Result<Vec<u8>, String> {
        let route = route.clone();
        self.inspect_family_for_tests(family, move |state| {
            state.core.encode_metadata_response_data(family, &route)
        })
    }

    #[cfg(test)]
    pub(super) fn encode_read_response_data_for_tests(
        &self,
        family: RouteFamily,
        route: &Route,
        from_offset: u64,
        limit: u64,
        max_bytes: Option<usize>,
        filter: Option<&crate::domain::protocol::StreamFilterSet>,
    ) -> Result<Vec<u8>, String> {
        let route = route.clone();
        let filter = filter.cloned();
        self.inspect_family_for_tests(family, move |state| {
            let read = state.core.encode_read_response_data(StreamReadExecution {
                family_id: family,
                route: &route,
                from_offset,
                limit,
                max_bytes,
                filter: filter
                    .as_ref()
                    .map(crate::domain::prepared_filter::ReadPredicate::Inline),
                selector_fingerprint: None,
                cursor_fingerprint: None,
                captured_watermark: None,
            });
            read.map(|read| read.data)
        })
    }

    #[cfg(test)]
    pub(super) fn inspect_family_for_tests<T: Send + 'static>(
        &self,
        family: RouteFamily,
        inspect: impl FnOnce(&mut StreamFamilyRuntime) -> T + Send + 'static,
    ) -> T {
        let (result_tx, result_rx) = crossbeam_channel::bounded(1);
        let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
        self.dispatch_family_control(
            Some(family),
            StreamDomainCommand::InspectForTests(
                Box::new(move |state| {
                    let _ = result_tx.send(inspect(state));
                }),
                reply_tx,
            ),
        )
        .expect("enqueue Stream family inspection");
        let timeout = fitz_storage::testkit::scaled_test_timeout(Duration::from_secs(5));
        reply_rx
            .recv_timeout(timeout)
            .expect("complete Stream family inspection");
        result_rx
            .recv_timeout(timeout)
            .expect("receive Stream family inspection")
    }

    pub fn refresh_admin_snapshot_if_dirty(&self) {
        let asked = self.request_admin_snapshot_refresh();
        let deadline = Instant::now() + ADMIN_SNAPSHOT_WAIT;
        for (family, reply) in asked {
            if !reply.wait_until(deadline) {
                self.report_admin_snapshot_failure(family, "refresh_if_dirty", "no answer");
            }
        }
    }

    /// Ask the families whose rows changed to publish them. One that has stopped
    /// is reported, also without changes.
    pub(super) fn request_admin_snapshot_refresh(&self) -> Vec<(RouteFamily, RefreshReply)> {
        let mut asked = Vec::new();
        for family in self.family_families.iter().copied() {
            let dirty = self.config.admin_dirty_flags[&family].load(Ordering::Acquire);
            if !dirty && self.family_runtime.is_family_running(family) {
                continue;
            }
            match self
                .family_runtime
                .request_refresh(family, StreamDomainCommand::RefreshAdminSnapshotIfDirty)
            {
                Ok(reply) => asked.push((family, reply)),
                Err(error) => self.report_admin_snapshot_failure(
                    family,
                    "refresh_if_dirty",
                    &error.to_string(),
                ),
            }
        }
        asked
    }

    pub fn durable_metrics_snapshot(
        &self,
        limit: usize,
    ) -> crate::domain::metrics::StreamDurableMetricsSnapshot {
        self.config.durable_metrics.snapshot_bounded(limit)
    }

    /// Seed bounded resource, event and watermark observations for passive readers.
    pub fn initialize_admin_snapshot(&self) {
        self.send_admin_snapshot_commands(
            StreamDomainCommand::CountStoredEvents,
            "count_stored_events",
        );
        let (streams, partial_families) = self.admin_summary_sample(None, 100, false);
        self.config
            .admin_projection
            .seed_stream_sample(streams, partial_families);
        let seed = self.admin_watermarks(None, 100);
        for metric in seed.realm_watermarks {
            self.config.durable_metrics.set_realm_watermark(
                metric.family,
                &metric.realm,
                metric.watermark,
            );
        }
        for metric in seed.area_watermarks {
            self.config.durable_metrics.set_area_watermark(
                metric.family,
                &metric.realm,
                &metric.area,
                metric.watermark,
            );
        }
    }

    #[cfg(test)]
    pub(super) fn sync_admin_snapshot(&self) {
        self.send_admin_snapshot_commands(StreamDomainCommand::SyncAdminSnapshot, "sync");
    }

    fn send_admin_snapshot_commands(
        &self,
        build_command: fn(crossbeam_channel::Sender<()>) -> StreamDomainCommand,
        operation: &'static str,
    ) {
        let mut pending = Vec::new();
        for family in self.family_families.iter().copied() {
            let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
            match self.dispatch_family_control(Some(family), build_command(reply_tx)) {
                Ok(()) => {
                    if pending.is_empty() {
                        pending.reserve_exact(self.family_families.len());
                    }
                    pending.push((family, reply_rx));
                }
                Err(error) => self.report_admin_snapshot_failure(family, operation, &error),
            }
        }

        let deadline = Instant::now() + ADMIN_SNAPSHOT_WAIT;
        for (family, reply_rx) in pending {
            if let Err(error) = reply_rx.recv_deadline(deadline) {
                self.report_admin_snapshot_failure(family, operation, &error.to_string());
            }
        }
    }

    fn report_admin_snapshot_failure(
        &self,
        family: RouteFamily,
        operation: &'static str,
        error: &str,
    ) {
        if !self.family_runtime.is_family_running(family) {
            self.config
                .admin_projection
                .clear_failed_family_live_sessions(family.as_u64());
            self.config.live_gauges.clear_family(family);
        }
        tracing::warn!(
            domain = "stream",
            family = family.id(),
            error,
            operation,
            "Stream admin snapshot command failed"
        );
    }

    pub fn append_session_count(&self) -> usize {
        self.live_counts().append_sessions
    }

    pub fn subscription_count(&self) -> usize {
        self.live_counts().subscriptions
    }

    /// The live subscriptions of one family. Asks it nothing.
    pub fn family_subscription_count(&self, family: RouteFamily) -> Option<usize> {
        let counts = self.config.live_gauges.family(family)?;
        Some(counts.subscriptions)
    }

    pub fn stream_count(&self) -> usize {
        self.live_counts().streams
    }

    /// What the families last published. Asks none of them.
    fn live_counts(&self) -> StreamLiveCounts {
        self.config.live_gauges.total()
    }

    pub(super) fn dispatch_family_snapshot_command<T>(
        &self,
        family: Option<RouteFamily>,
        operation: &'static str,
        build_command: impl FnOnce(crossbeam_channel::Sender<T>) -> StreamDomainCommand,
    ) -> Result<T, String> {
        let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
        self.dispatch_family_control(family, build_command(reply_tx))
            .map_err(|error| format!("enqueue Stream {operation}: {error}"))?;
        reply_rx
            .recv()
            .map_err(|error| format!("receive Stream {operation}: {error}"))
    }

    pub(super) fn dispatch_family_control(
        &self,
        family: Option<RouteFamily>,
        command: StreamDomainCommand,
    ) -> Result<(), String> {
        let family = family
            .or_else(|| self.family_families.first().copied())
            .ok_or_else(|| "no Stream route family is provisioned".to_string())?;
        if !self.family_families.contains(&family) {
            return Err("route family is not provisioned".to_string());
        }
        self.family_runtime
            .try_enqueue(
                family,
                fitz_core::runtime::FamilyActorLane::Control,
                command,
            )
            .map_err(|error| error.to_string())
    }
}
