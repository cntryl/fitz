//! Domain actor setup and registration

use crate::boot::runtime::BootResult;
use crate::runtime::{DomainKind, MailboxSink, Router};
use std::sync::Arc;
use std::sync::Arc as StdArc;

use crate::domains::kv::KvDomain;
use crate::domains::lease::LeaseDomain;
use crate::domains::notice::NoticeDomain;
use crate::domains::queue::QueueDomain;
use crate::domains::rpc::RpcDomain;
use crate::domains::schedule::ScheduleDomain;
use crate::domains::stream::StreamDomain;
use crate::runtime::routing::RouteFamily;

mod admin_refresh;
mod admin_store;
pub(crate) use admin_refresh::{ADMIN_REFRESH_BUDGET, PUBLISHED_DOMAINS};

#[derive(Clone)]
pub(crate) struct BrokerDomains {
    kv: Arc<KvDomain>,
    queue: Arc<QueueDomain>,
    notice: Arc<NoticeDomain>,
    stream: Arc<StreamDomain>,
    rpc: Arc<RpcDomain>,
    lease: Arc<LeaseDomain>,
    schedule: Arc<ScheduleDomain>,
    admin_store: Option<crate::storage::FitzStorageEngine>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg(test)]
pub(crate) struct DomainHealthSnapshot {
    pub(crate) domain: &'static str,
    pub(crate) panic_count: u64,
    pub(crate) healthy_families: Vec<RouteFamily>,
    pub(crate) degraded_families: Vec<RouteFamily>,
    pub(crate) failed_families: Vec<RouteFamily>,
}

#[cfg(test)]
impl DomainHealthSnapshot {
    fn new(
        domain: DomainKind,
        health: crate::runtime::family_actor_pool::FamilyActorPoolHealthSnapshot,
    ) -> Self {
        Self {
            domain: domain.as_str(),
            panic_count: health.panic_count,
            healthy_families: health.healthy_families,
            degraded_families: health.degraded_families,
            failed_families: health.failed_families,
        }
    }

    #[must_use]
    pub(crate) fn has_usable_family(&self) -> bool {
        !self.healthy_families.is_empty()
    }
}

impl BrokerDomains {
    #[cfg(feature = "benchkit")]
    pub(crate) fn stream_subscription_charged_bytes(&self) -> usize {
        self.stream.subscription_charged_bytes()
    }
    pub(crate) fn maintenance_jobs(&self) -> Vec<super::domain_interfaces::MaintenanceJob> {
        let kv_active = self.kv.clone();
        let kv_run = self.kv.clone();
        let kv_settle_active = self.kv.clone();
        let kv_settle_run = self.kv.clone();
        let queue_active = self.queue.clone();
        let queue_run = self.queue.clone();
        let queue_settle_active = self.queue.clone();
        let queue_settle_run = self.queue.clone();
        let rpc_interval = self.rpc.clone();
        let rpc_active = self.rpc.clone();
        let rpc_run = self.rpc.clone();
        let lease_active = self.lease.clone();
        let lease_run = self.lease.clone();
        let schedule_active = self.schedule.clone();
        let schedule_run = self.schedule.clone();
        let stream_active = self.stream.clone();
        let stream_run = self.stream.clone();
        vec![
            super::domain_interfaces::MaintenanceJob::new(
                "kv",
                true,
                || std::time::Duration::from_millis(250),
                move || kv_active.is_active(),
                move || kv_run.run_maintenance(),
            ),
            // Waits for storage, which may be stuck, so it must not share a job
            // with the maintenance that frees storage memory.
            super::domain_interfaces::MaintenanceJob::new(
                "kv-settle",
                true,
                || std::time::Duration::from_millis(250),
                move || kv_settle_active.is_active(),
                move || kv_settle_run.settle_unknown_writes(),
            ),
            super::domain_interfaces::MaintenanceJob::new(
                "queue",
                true,
                || std::time::Duration::from_millis(50),
                move || queue_active.is_active(),
                move || queue_run.sweep_runtime_state(),
            ),
            // Waits for storage too.
            super::domain_interfaces::MaintenanceJob::new(
                "queue-settle",
                true,
                || std::time::Duration::from_millis(250),
                move || queue_settle_active.is_active(),
                move || queue_settle_run.settle_unknown_writes(),
            ),
            super::domain_interfaces::MaintenanceJob::new(
                "rpc",
                false,
                move || rpc_interval.timeout_sweep_interval(),
                move || rpc_active.is_active(),
                move || rpc_run.expire_timed_out_requests(),
            ),
            super::domain_interfaces::MaintenanceJob::new(
                "lease",
                true,
                || std::time::Duration::from_millis(50),
                move || lease_active.is_active(),
                move || lease_run.sweep_expired_state(),
            ),
            super::domain_interfaces::MaintenanceJob::new(
                "schedule",
                true,
                || std::time::Duration::from_millis(250),
                move || schedule_active.is_active(),
                move || schedule_run.scan_due_schedules(),
            ),
            super::domain_interfaces::MaintenanceJob::new(
                "stream",
                true,
                || std::time::Duration::from_secs(1),
                move || stream_active.is_active(),
                move || stream_run.run_maintenance_slice(),
            ),
        ]
    }

    #[must_use]
    pub(crate) fn new(
        kv: Arc<KvDomain>,
        queue: Arc<QueueDomain>,
        notice: Arc<NoticeDomain>,
        stream: Arc<StreamDomain>,
        rpc: Arc<RpcDomain>,
        lease: Arc<LeaseDomain>,
        schedule: Arc<ScheduleDomain>,
    ) -> Self {
        Self {
            kv,
            queue,
            notice,
            stream,
            rpc,
            lease,
            schedule,
            admin_store: None,
        }
    }

    pub(crate) fn stop(&self) {
        self.kv.stop();
        self.queue.stop();
        self.notice.stop();
        self.stream.stop();
        self.rpc.stop();
        self.lease.stop();
        self.schedule.stop();
    }

    #[must_use]
    #[cfg(test)]
    pub(crate) fn health_snapshots(&self) -> Vec<DomainHealthSnapshot> {
        vec![
            DomainHealthSnapshot::new(DomainKind::Kv, self.kv.family_health_snapshot()),
            DomainHealthSnapshot::new(DomainKind::Queue, self.queue.family_health_snapshot()),
            DomainHealthSnapshot::new(DomainKind::Notice, self.notice.family_health_snapshot()),
            DomainHealthSnapshot::new(DomainKind::Stream, self.stream.family_health_snapshot()),
            DomainHealthSnapshot::new(DomainKind::Rpc, self.rpc.family_health_snapshot()),
            DomainHealthSnapshot::new(DomainKind::Lease, self.lease.family_health_snapshot()),
            DomainHealthSnapshot::new(DomainKind::Schedule, self.schedule.family_health_snapshot()),
        ]
    }

    #[must_use]
    pub(crate) fn has_permanently_failed_domain(&self) -> bool {
        !self.kv.has_usable_family()
            || !self.queue.has_usable_family()
            || !self.notice.has_usable_family()
            || !self.stream.has_usable_family()
            || !self.rpc.has_usable_family()
            || !self.lease.has_usable_family()
            || !self.schedule.has_usable_family()
    }

    #[cfg(test)]
    pub(crate) fn mark_kv_permanently_failed_for_tests(&self) {
        self.kv.mark_actor_permanently_failed_for_tests();
    }

    pub(crate) fn panic_all_domain_actors_for_failpoint(&self) {
        self.kv.panic_actor_for_failpoint();
        self.queue.panic_actor_for_failpoint();
        self.notice.panic_actor_for_failpoint();
        self.stream.panic_actor_for_failpoint();
        self.rpc.panic_actor_for_failpoint();
        self.lease.panic_actor_for_failpoint();
        self.schedule.panic_actor_for_failpoint();
    }

    pub(crate) fn panic_notice_actor_for_failpoint(&self) {
        self.notice.panic_actor_for_failpoint();
    }

    pub(crate) fn panic_queue_actor_for_failpoint(&self) {
        self.queue.panic_actor_for_failpoint();
    }

    pub(crate) fn panic_kv_actor_for_failpoint(&self) {
        self.kv.panic_actor_for_failpoint();
    }

    pub(crate) fn panic_lease_actor_for_failpoint(&self) {
        self.lease.panic_actor_for_failpoint();
    }

    pub(crate) fn panic_schedule_actor_for_failpoint(&self) {
        self.schedule.panic_actor_for_failpoint();
    }

    #[cfg(test)]
    pub(crate) fn panic_schedule_family_for_tests(&self, family: RouteFamily) {
        self.schedule.panic_family_actor_for_failpoint(family);
    }

    #[cfg(test)]
    pub(crate) fn block_queue_family_for_tests(
        &self,
        family: RouteFamily,
        entered: crossbeam_channel::Sender<()>,
        release: crossbeam_channel::Receiver<()>,
    ) {
        self.queue
            .block_family_actor_for_tests(family, entered, release);
    }

    #[cfg(test)]
    pub(crate) fn block_rpc_family_for_tests(
        &self,
        family: RouteFamily,
        entered: crossbeam_channel::Sender<()>,
        release: crossbeam_channel::Receiver<()>,
    ) {
        self.rpc
            .block_family_actor_for_tests(family, entered, release);
    }

    #[cfg(test)]
    pub(crate) fn block_schedule_family_for_tests(
        &self,
        family: RouteFamily,
        entered: crossbeam_channel::Sender<()>,
        release: crossbeam_channel::Receiver<()>,
    ) {
        self.schedule
            .block_family_for_tests(family, entered, release);
    }

    pub(crate) fn panic_stream_actor_for_failpoint(&self) {
        self.stream.panic_actor_for_failpoint();
    }

    pub(crate) fn panic_rpc_actor_for_failpoint(&self) {
        self.rpc.panic_actor_for_failpoint();
    }

    pub(crate) fn panic_stream_family_actor_for_failpoint(&self, family: RouteFamily) {
        self.stream.panic_family_actor_for_failpoint(family);
    }

    pub(crate) fn panic_rpc_family_actor_for_failpoint(&self, family: RouteFamily) {
        self.rpc.panic_family_actor_for_failpoint(family);
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn schedule_force_due_scan_for_tests(&self, ready_count: usize) {
        self.schedule.force_due_scan_for_tests(ready_count);
    }

    pub(crate) fn admin_ports(&self) -> DomainAdminPorts {
        DomainAdminPorts {
            kv: self.kv.clone(),
            queue: self.queue.clone(),
            stream: self.stream.clone(),
            rpc: self.rpc.clone(),
            lease: self.lease.clone(),
            schedule: self.schedule.clone(),
            store: self.admin_store.clone(),
        }
    }
}

pub(crate) type KvAdmin = Arc<KvDomain>;
pub(crate) type QueueAdmin = Arc<QueueDomain>;
pub(crate) type StreamAdmin = Arc<StreamDomain>;
pub(crate) type RpcAdmin = Arc<RpcDomain>;
pub(crate) type LeaseAdmin = Arc<LeaseDomain>;
pub(crate) type ScheduleAdmin = Arc<ScheduleDomain>;

#[derive(Clone)]
pub(crate) struct DomainAdminPorts {
    kv: KvAdmin,
    queue: QueueAdmin,
    stream: StreamAdmin,
    rpc: RpcAdmin,
    lease: LeaseAdmin,
    schedule: ScheduleAdmin,
    store: Option<crate::storage::FitzStorageEngine>,
}

impl DomainAdminPorts {
    pub(crate) fn stream_inspection(&self) -> Arc<StreamDomain> {
        self.stream.clone()
    }

    pub(crate) fn refresh_stream_admin_snapshot(&self) {
        self.stream.refresh_admin_snapshot_if_dirty();
    }

    pub(crate) fn stream_durable_metrics_snapshot(
        &self,
        limit: usize,
    ) -> crate::domains::stream::metrics::StreamDurableMetricsSnapshot {
        self.stream.durable_metrics_snapshot(limit)
    }

    pub(crate) fn kv_active_transaction_count(&self) -> usize {
        self.kv.active_transaction_count()
    }

    pub(crate) fn kv_admin_inventory(
        &self,
        family: Option<crate::runtime::routing::RouteFamily>,
    ) -> Result<Vec<crate::control::admin::KvResourceInventoryEntry>, String> {
        self.kv.admin_inventory(family)
    }

    pub(crate) fn kv_admin_inventory_resource(
        &self,
        family: crate::runtime::routing::RouteFamily,
        realm: &str,
        area: &str,
        resource: &str,
    ) -> Result<Option<crate::control::admin::KvResourceInventoryEntry>, String> {
        self.kv
            .admin_inventory_resource(family, realm, area, resource)
    }

    pub(crate) fn kv_admin_inventory_metadata_resource(
        &self,
        family: RouteFamily,
        realm: &str,
        area: &str,
        resource: &str,
    ) -> Result<Option<crate::control::admin::KvResourceInventoryEntry>, String> {
        self.kv
            .admin_inventory_metadata_resource(family, realm, area, resource)
    }

    pub(crate) fn kv_admin_inventory_group_page(
        &self,
        family: RouteFamily,
        realm: Option<&str>,
        after: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<String>, Option<String>), String> {
        self.kv
            .admin_inventory_group_page(family, realm, after, limit)
    }

    pub(crate) fn kv_admin_inventory_area(
        &self,
        family: Option<RouteFamily>,
        realm: &str,
        area: &str,
    ) -> Result<Vec<crate::control::admin::KvResourceInventoryEntry>, String> {
        self.kv.admin_inventory_area(family, realm, area)
    }

    pub(crate) fn kv_admin_inventory_page(
        &self,
        family: crate::runtime::routing::RouteFamily,
        realm: &str,
        area: Option<&str>,
        after: Option<(&str, &str)>,
        limit: usize,
    ) -> Result<(Vec<crate::control::admin::KvResourceInventoryEntry>, bool), String> {
        self.kv
            .admin_inventory_page(family, realm, area, after, limit)
    }

    pub(crate) fn kv_admin_get_committed_value(
        &self,
        family: crate::runtime::routing::RouteFamily,
        realm: &str,
        area: &str,
        resource: &str,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, String> {
        self.kv
            .admin_get_committed_value(family, realm, area, resource, key)
    }

    pub(crate) fn kv_admin_scan_committed_prefix(
        &self,
        family: crate::runtime::routing::RouteFamily,
        realm: &str,
        area: &str,
        resource: &str,
        key_prefix: &[u8],
        limit: usize,
    ) -> Result<crate::domains::kv::admin::AdminKvPrefixScanResult, String> {
        self.kv
            .admin_scan_committed_prefix(family, realm, area, resource, key_prefix, limit)
    }

    pub(crate) fn kv_admin_scan_committed_rows(
        &self,
        request: &crate::domains::kv::admin::AdminKvRowsRequest<'_>,
    ) -> Result<
        crate::domains::kv::admin::AdminKvRowsResult,
        crate::domains::kv::admin::AdminKvRowsError,
    > {
        self.kv.admin_scan_committed_rows(request)
    }

    pub(crate) fn kv_admin_capture_snapshot(
        &self,
        selector: &crate::snapshot::SnapshotSelector,
    ) -> Result<crate::snapshot::SnapshotArtifact, String> {
        let captured = self.kv.capture_kv_snapshot(selector.domain_selector())?;
        crate::snapshot::SnapshotArtifact::from_kv_resources(selector, captured.into_resources())
    }

    pub(crate) fn kv_admin_restore_snapshot(&self, bytes: &[u8]) -> Result<Vec<String>, String> {
        let artifact = crate::snapshot::SnapshotArtifact::from_bytes(bytes)?;
        if artifact.domain() != crate::snapshot::SnapshotDomain::Kv {
            return Err("Kv snapshot restore requires a Kv artifact".to_string());
        }
        let family = RouteFamily::try_from(artifact.route_family())
            .map_err(|_| "snapshot route family is invalid".to_string())?;
        let selector =
            crate::snapshot::SnapshotSelector::new(artifact.domain(), family, artifact.selector())?;
        self.kv
            .restore_kv_snapshot(fitz_kv::snapshot::SnapshotArtifact::from_kv_resources(
                selector.domain_selector(),
                artifact.kv_resources().to_vec(),
            )?)
    }

    pub(crate) fn visit_stream_snapshot(
        &self,
        selector: &crate::snapshot::SnapshotSelector,
        visit: impl FnMut(crate::snapshot::SnapshotStreamResource) -> Result<(), String>,
    ) -> Result<(), String> {
        self.stream
            .visit_stream_snapshot(selector.domain_selector(), visit)
    }

    pub(crate) fn scrub_stream_persisted_state(&self) -> Result<(), String> {
        self.stream.scrub_persisted_state()
    }

    pub(crate) fn stream_admin_capture_snapshot(
        &self,
        selector: &crate::snapshot::SnapshotSelector,
    ) -> Result<crate::snapshot::SnapshotArtifact, String> {
        let captured = self
            .stream
            .capture_stream_snapshot(selector.domain_selector())?;
        crate::snapshot::SnapshotArtifact::from_stream_resources(
            selector,
            captured.into_resources(),
        )
    }

    pub(crate) fn stream_admin_restore_snapshot(
        &self,
        bytes: &[u8],
    ) -> Result<Vec<String>, String> {
        let artifact = crate::snapshot::SnapshotArtifact::from_bytes(bytes)?;
        if artifact.domain() != crate::snapshot::SnapshotDomain::Stream {
            return Err("Stream snapshot restore requires a Stream artifact".to_string());
        }
        let family = RouteFamily::try_from(artifact.route_family())
            .map_err(|_| "snapshot route family is invalid".to_string())?;
        let selector =
            crate::snapshot::SnapshotSelector::new(artifact.domain(), family, artifact.selector())?;
        self.stream.restore_stream_snapshot(
            fitz_stream::snapshot::SnapshotArtifact::from_stream_resources(
                selector.domain_selector(),
                artifact.stream_resources().to_vec(),
            )?,
        )
    }

    pub(crate) fn queue_ready_message_count(&self) -> usize {
        self.queue.counts().ready
    }

    pub(crate) fn queue_delayed_message_count(&self) -> usize {
        self.queue.counts().delayed
    }

    pub(crate) fn queue_pending_message_count(&self) -> usize {
        self.queue.counts().pending
    }

    pub(crate) fn queue_oldest_stored_ready_age_seconds(&self) -> u64 {
        self.queue.counts().oldest_stored_ready_age_seconds
    }

    pub(crate) fn queue_oldest_stored_waiting_age_seconds(&self) -> u64 {
        self.queue.counts().oldest_stored_waiting_age_seconds
    }

    pub(crate) fn queue_dead_letter_count(&self) -> usize {
        self.queue.counts().dead_letters
    }

    pub(crate) fn queue_active_inflight_count(&self) -> usize {
        self.queue.counts().inflight
    }

    pub(crate) fn queue_inspect_dead_letter(
        &self,
        key: &crate::domains::queue::QueueKey,
        id: crate::domains::queue::MessageId,
    ) -> Result<Option<crate::domains::queue::projection::QueueDeadLetterSnapshot>, String> {
        self.queue.inspect_dead_letter(key, id)
    }

    pub(crate) fn queue_replay_dead_letter(
        &self,
        key: &crate::domains::queue::QueueKey,
        message_id: crate::domains::queue::MessageId,
    ) -> Result<bool, crate::domains::queue::QueueDeadLetterError> {
        self.queue.replay_dead_letter(key, message_id)
    }

    pub(crate) fn queue_purge_dead_letter(
        &self,
        key: &crate::domains::queue::QueueKey,
        message_id: crate::domains::queue::MessageId,
    ) -> Result<bool, crate::domains::queue::QueueDeadLetterError> {
        self.queue.purge_dead_letter(key, message_id)
    }

    pub(crate) fn stream_admin_read_resource_records(
        &self,
        request: &crate::domains::stream::admin::AdminStreamReadRequest<'_>,
    ) -> Result<
        (
            Vec<crate::domains::stream::protocol::StreamReadItem>,
            crate::domains::stream::protocol::ReadCursor,
        ),
        String,
    > {
        self.stream.admin_read_resource_records(request)
    }

    pub(crate) fn stream_admin_watermarks(
        &self,
        family: Option<RouteFamily>,
        limit: usize,
    ) -> crate::domains::stream::metrics::StreamDurableMetricsSnapshot {
        self.stream.admin_watermarks(family, limit)
    }

    pub(crate) fn stream_admin_summary(
        &self,
        family: Option<RouteFamily>,
        limit: usize,
    ) -> (Vec<crate::control::admin::StreamInfo>, bool) {
        self.stream.admin_summary(family, limit)
    }

    pub(crate) fn stream_catalog_page(
        &self,
        family: RouteFamily,
        realm: Option<&str>,
        area: Option<&str>,
        after: Option<crate::domains::stream::admin::StreamCatalogPosition>,
        budget: usize,
    ) -> Result<crate::domains::stream::admin::StreamCatalogPage, String> {
        self.stream
            .admin_catalog_page(family, realm, area, after, budget)
    }

    pub(crate) fn stream_inventory_page(
        &self,
        family: RouteFamily,
        scope: crate::domains::stream::admin::StreamInventoryScope<'_>,
        after: Option<&str>,
        limit: usize,
    ) -> Result<crate::domains::stream::admin::StreamInventoryPage, String> {
        self.stream
            .admin_inventory_page(family, scope, after, limit)
    }

    pub(crate) fn stream_count(&self) -> usize {
        self.stream.stream_count()
    }

    pub(crate) fn stream_append_session_count(&self) -> usize {
        self.stream.append_session_count()
    }

    pub(crate) fn stream_subscription_count(&self) -> usize {
        self.stream.subscription_count()
    }

    pub(crate) fn rpc_worker_count(&self) -> usize {
        self.rpc.worker_count()
    }

    pub(crate) fn rpc_pending_request_count(&self) -> usize {
        self.rpc.pending_request_count()
    }

    pub(crate) fn lease_count(&self) -> usize {
        self.lease.lease_count()
    }

    pub(crate) fn lease_admin_waiters(
        &self,
        family: Option<RouteFamily>,
    ) -> (
        Vec<crate::control::admin::LeaseWaiterInfo>,
        Vec<RouteFamily>,
    ) {
        self.lease.read_waiters(family)
    }

    pub(crate) fn schedule_count(&self) -> usize {
        self.schedule.schedule_count()
    }

    pub(crate) fn schedule_executions_per_minute(&self) -> f64 {
        self.schedule.executions_per_minute()
    }

    pub(crate) fn schedule_subscription_count(&self) -> usize {
        self.schedule.subscription_count()
    }

    pub(crate) fn schedule_pending_fire_count(&self) -> usize {
        self.schedule.pending_fire_count()
    }

    pub(crate) fn schedule_pending_ack_retry_count(&self) -> usize {
        self.schedule.pending_ack_retry_count()
    }

    pub(crate) fn schedule_oldest_pending_claim_age_seconds(&self) -> u64 {
        self.schedule.oldest_pending_claim_age_seconds()
    }

    pub(crate) fn schedule_notify_failure_count(&self) -> u64 {
        self.schedule.notify_failure_count()
    }

    pub(crate) fn schedule_ack_failure_count(&self) -> u64 {
        self.schedule.ack_failure_count()
    }

    pub(crate) fn schedule_overdue_normalization_count(&self) -> u64 {
        self.schedule.overdue_normalization_count()
    }

    pub(crate) fn schedule_admin_pending_claims(
        &self,
        families: &[crate::runtime::routing::RouteFamily],
    ) -> Result<Vec<crate::control::admin::SchedulePendingClaimInfo>, String> {
        self.schedule.read_pending_claims(families)
    }

    pub(crate) fn schedule_family_counts(
        &self,
        family: RouteFamily,
    ) -> Option<crate::control::admin::ScheduleFamilyCounts> {
        self.schedule.family_counts(family)
    }

    pub(crate) fn schedule_failure_counts_by_family(&self) -> Vec<(RouteFamily, u64, u64)> {
        self.schedule.failure_counts_by_family()
    }

    /// What the Queue family of `family` last published, if anything.
    pub(crate) fn queue_family_counts(
        &self,
        family: RouteFamily,
    ) -> Option<crate::domains::queue::QueueCounts> {
        self.queue.family_counts(family)
    }

    /// The failed families of a domain. Notice keeps its record in the read
    /// model.
    pub(crate) fn failed_families(&self, domain: DomainKind) -> Vec<RouteFamily> {
        match domain {
            DomainKind::Kv => self.kv.failed_families(),
            DomainKind::Queue => self.queue.failed_families(),
            DomainKind::Notice => Vec::new(),
            DomainKind::Stream => self.stream.failed_families(),
            DomainKind::Rpc => self.rpc.failed_families(),
            DomainKind::Lease => self.lease.failed_families(),
            DomainKind::Schedule => self.schedule.failed_families(),
        }
    }

    pub(crate) fn stream_family_subscription_count(&self, family: RouteFamily) -> Option<usize> {
        self.stream.family_subscription_count(family)
    }

    pub(crate) fn schedule_families_without_counts(&self) -> Vec<RouteFamily> {
        self.schedule.families_without_counts()
    }

    pub(crate) fn schedule_family_failed(&self, family: RouteFamily) -> bool {
        self.schedule.is_family_failed(family)
    }

    pub(crate) fn schedule_run_now(
        &self,
        family: crate::runtime::routing::RouteFamily,
        route: String,
        timeout: std::time::Duration,
    ) -> Result<
        Option<crate::domains::schedule::ScheduleRunNowResult>,
        crate::domains::schedule::ScheduleRunNowError,
    > {
        self.schedule.run_now(family, route, timeout)
    }

    #[cfg(test)]
    pub(crate) fn preload_schedule_families(&self) -> Result<(), String> {
        self.schedule.preload_persisted_families()
    }
}

pub(crate) struct DomainSetupOptions {
    pub(crate) max_message_bytes: usize,
    pub(crate) route_families: Vec<u32>,
    pub(crate) schedule_write_policy: crate::domains::WritePolicy,

    pub(crate) queue_fast_flush_interval: Option<std::time::Duration>,
    pub(crate) queue_max_attempts: Option<std::num::NonZeroU32>,
    pub(crate) queue_retention: crate::domains::queue::retention::QueueRetention,
    pub(crate) request_sync_write_policy: crate::domains::WritePolicy,
    pub(crate) request_buffered_write_policy: crate::domains::WritePolicy,
    pub(crate) rpc_request_timeout: Option<std::time::Duration>,
    pub(crate) stream_storage_layout: crate::domains::stream::StreamStorageLayout,
    pub(crate) stream_read_filter_limits: crate::domains::stream::StreamReadFilterLimits,
    pub(crate) stream_subscription_limits: crate::domains::stream::StreamSubscriptionLimits,
    pub(crate) kv_idle_transaction_ttl: std::time::Duration,
    pub(crate) schedule_preload_timeout: std::time::Duration,
}

fn provisioned_route_families(options: &DomainSetupOptions) -> Vec<RouteFamily> {
    options
        .route_families
        .iter()
        .copied()
        .map(RouteFamily::new)
        .collect()
}

fn create_stream_sink(
    storage: crate::storage::FitzStorageEngine,
    router: &StdArc<Router>,
    admin_read_model: &Arc<crate::control::admin::read_model::AdminReadModel>,
    options: &DomainSetupOptions,
    route_families: &[RouteFamily],
    metrics: &crate::observability::metrics::MetricsCollector,
) -> BootResult<Arc<StreamDomain>> {
    Ok(Arc::new(
        StreamDomain::new_with_storage_layout_and_families(
            storage,
            router.clone(),
            admin_read_model.stream.clone(),
            options.stream_storage_layout,
            Some(route_families),
            crate::domains::stream::StreamStorageWriteOptions::new(
                options.request_sync_write_policy,
                options.request_buffered_write_policy,
            ),
            crate::domains::stream::StreamRuntimeLimits {
                max_message_bytes: options.max_message_bytes,
                subscriptions: options.stream_subscription_limits,
                read_filters: options.stream_read_filter_limits,
            },
        )?
        .with_metrics(metrics.clone()),
    ))
}

fn create_kv_sink(
    store: &StdArc<cntryl_midge::Engine>,
    router: &StdArc<Router>,
    admin_read_model: &Arc<crate::control::admin::read_model::AdminReadModel>,
    options: &DomainSetupOptions,
    metrics: &crate::observability::metrics::MetricsCollector,
) -> Arc<KvDomain> {
    Arc::new(
        KvDomain::new_with_families(
            store.clone(),
            router.clone(),
            admin_read_model.kv.clone(),
            &options
                .route_families
                .iter()
                .copied()
                .map(RouteFamily::new)
                .collect::<Vec<_>>(),
        )
        .with_idle_transaction_ttl(options.kv_idle_transaction_ttl)
        .with_max_message_bytes(options.max_message_bytes)
        .with_write_policies(
            options.request_sync_write_policy,
            options.request_buffered_write_policy,
        )
        .with_metrics(metrics.clone()),
    )
}

/// Set up all 7 domain actors and register them with the router.
///
/// # Errors
///
/// Returns an error when any domain sink initialization fails or when schedule
/// preload cannot restore persisted schedule families.
pub(crate) fn setup(
    router: &StdArc<Router>,
    store: &StdArc<cntryl_midge::Engine>,
    admin_read_model: &Arc<crate::control::admin::read_model::AdminReadModel>,
    options: &DomainSetupOptions,
) -> BootResult<Arc<BrokerDomains>> {
    let metrics = (*crate::observability::metrics()).clone();
    let storage = crate::storage::FitzStorageEngine::new(store.clone());
    let route_families = provisioned_route_families(options);
    let rpc_request_timeout = options
        .rpc_request_timeout
        .unwrap_or(std::time::Duration::from_secs(30));

    let kv_sink = create_kv_sink(store, router, admin_read_model, options, &metrics);
    register_domain_sink(DomainKind::Kv, router, kv_sink.clone());

    let queue_sink = Arc::new(
        QueueDomain::try_new_with_engine(
            storage.clone(),
            router.clone(),
            admin_read_model.queue.clone(),
            crate::utils::idempotency::default_dedup_store(),
        )?
        .with_max_message_bytes(options.max_message_bytes)
        .with_max_attempts(options.queue_max_attempts)
        .with_retention(options.queue_retention)
        .with_fast_flush_interval(options.queue_fast_flush_interval)
        .with_metrics(metrics.clone())
        .without_startup_list(),
    );
    register_domain_sink(DomainKind::Queue, router, queue_sink.clone());

    let notice_sink = Arc::new(
        NoticeDomain::new_with_families(
            router.clone(),
            admin_read_model.notice.clone(),
            &route_families,
        )
        .with_metrics(metrics.clone()),
    );
    register_domain_sink(DomainKind::Notice, router, notice_sink.clone());

    let stream_sink = create_stream_sink(
        storage.clone(),
        router,
        admin_read_model,
        options,
        &route_families,
        &metrics,
    )?;
    stream_sink.initialize_admin_snapshot();
    register_domain_sink(DomainKind::Stream, router, stream_sink.clone());

    let rpc_sink = Arc::new(
        RpcDomain::new_with_families(
            router.clone(),
            admin_read_model.rpc.clone(),
            &route_families,
        )
        .with_request_timeout(rpc_request_timeout)
        .with_max_message_bytes(options.max_message_bytes)
        .with_metrics(metrics.clone()),
    );
    register_domain_sink(DomainKind::Rpc, router, rpc_sink.clone());

    let lease_sink = Arc::new(
        LeaseDomain::new_with_families(
            router.clone(),
            admin_read_model.lease.clone(),
            &route_families,
        )
        .with_metrics(metrics.clone()),
    );
    register_domain_sink(DomainKind::Lease, router, lease_sink.clone());

    let schedule_sink = Arc::new(
        ScheduleDomain::new_with_engine_and_families(
            storage.clone(),
            router.clone(),
            admin_read_model.schedule.clone(),
            &route_families,
        )
        .with_write_policy(options.schedule_write_policy)
        .with_metrics(metrics.clone()),
    );
    register_domain_sink(DomainKind::Schedule, router, schedule_sink.clone());
    schedule_sink
        .preload_persisted_families_with_timeout(options.schedule_preload_timeout)
        .map_err(|error| format!("schedule preload failed: {error}"))?;
    tracing::info!(
        "All {} domain sinks registered with router",
        DomainKind::ALL.len()
    );

    let handles = Arc::new(
        BrokerDomains::new(
            kv_sink,
            queue_sink,
            notice_sink,
            stream_sink,
            rpc_sink,
            lease_sink,
            schedule_sink,
        )
        .with_admin_store(storage),
    );
    crate::api::background::start_domain_background_tasks(&handles);
    Ok(handles)
}

fn register_domain_sink<T>(kind: DomainKind, router: &Arc<Router>, sink: Arc<T>)
where
    T: MailboxSink + 'static,
{
    kind.descriptor().register_sink(router, sink);
    tracing::info!(domain = kind.as_str(), "Registered domain sink");
}

#[cfg(test)]
mod tests;
