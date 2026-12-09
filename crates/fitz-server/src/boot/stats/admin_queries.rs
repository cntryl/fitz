use super::Runtime;
use crate::boot::domains::DomainAdminPorts;
use crate::domains::kv::admin::{AdminKvRowsError, AdminKvRowsRequest, AdminKvRowsResult};
use crate::domains::queue::{MessageId, QueueKey};
use crate::domains::stream::admin::AdminStreamReadRequest;
use crate::domains::stream::admin::{StreamInventoryPage, StreamInventoryScope};
use crate::runtime::routing::RouteFamily;
use chrono::{DateTime, Utc};
use std::sync::atomic::{AtomicBool, Ordering};

struct RefreshGuard<'a>(&'a AtomicBool);

impl Drop for RefreshGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

fn try_run_admin_snapshot_refresh(refreshing: &AtomicBool, refresh: impl FnOnce()) -> bool {
    if refreshing
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return false;
    }
    let _guard = RefreshGuard(refreshing);
    refresh();
    true
}

impl Runtime {
    fn refresh_queue_admin_snapshot(&self) {
        let domains = self.domain_admins.read().clone();
        if let Some(domains) = domains {
            domains.refresh_queue_admin_snapshot();
        }
    }

    fn refresh_rpc_admin_snapshot(&self) {
        let domains = self.domain_admins.read().clone();
        if let Some(domains) = domains {
            domains.refresh_rpc_admin_snapshot();
        }
    }

    fn refresh_notice_admin_snapshot(&self) {
        let domains = self.domain_admins.read().clone();
        if let Some(domains) = domains {
            domains.refresh_notice_admin_snapshot();
        }
    }

    fn refresh_schedule_admin_snapshot(&self) {
        let domains = self.domain_admins.read().clone();
        if let Some(domains) = domains {
            domains.refresh_schedule_admin_snapshot();
        }
    }

    pub(crate) fn refresh_stream_admin_snapshot(&self) {
        let domains = self.domain_admins.read().clone();
        if let Some(domains) = domains {
            domains.refresh_stream_admin_snapshot();
        }
    }

    pub(crate) fn refresh_admin_snapshots(&self) {
        let domains = self.domain_admins.read().clone();
        if let Some(domains) = domains {
            try_run_admin_snapshot_refresh(&self.admin_snapshot_refreshing, || {
                domains.refresh_admin_snapshots();
            });
        }
    }

    pub(crate) fn refreshed_admin_snapshot(
        &self,
        family: Option<u64>,
        limit: usize,
    ) -> crate::control::admin::read_model::AdminSnapshot {
        self.refresh_admin_snapshots();
        self.admin_summary_snapshot(family, limit)
    }

    pub(crate) fn admin_summary_snapshot(
        &self,
        family: Option<u64>,
        limit: usize,
    ) -> crate::control::admin::read_model::AdminSnapshot {
        let mut snapshot = self.admin_read_model.bounded_snapshot(family, limit);
        if let Some(domains) = self.domain_admins.read().clone() {
            let family = family.map(|family| {
                RouteFamily::try_from(family)
                    .expect("admin route family is validated at the HTTP boundary")
            });
            let (streams, partial) = domains.stream_admin_summary(family, limit);
            snapshot.streams = streams;
            snapshot.truncated |= partial;
        }
        snapshot
    }

    pub(crate) fn stream_admin_watermarks(
        &self,
        family: Option<u64>,
        limit: usize,
    ) -> Option<crate::domains::stream::metrics::StreamDurableMetricsSnapshot> {
        let domains = self.domain_admins.read().clone()?;
        let family = family
            .map(|family| RouteFamily::try_from(family).expect("admin route family is validated"));
        Some(domains.stream_admin_watermarks(family, limit))
    }

    pub(crate) fn stream_durable_metrics_snapshot(
        &self,
        limit: usize,
    ) -> Option<crate::domains::stream::metrics::StreamDurableMetricsSnapshot> {
        self.domain_admins
            .read()
            .as_ref()
            .map(|domains| domains.stream_durable_metrics_snapshot(limit))
    }

    #[must_use]
    pub fn kv_list_transactions(
        &self,
        realm: Option<&str>,
    ) -> Vec<crate::control::admin::KvTransaction> {
        self.admin_read_model.kv_transactions(realm)
    }

    /// List KV inventory entries, optionally filtered to one route family.
    ///
    /// # Errors
    ///
    /// Returns an error when the KV domain is not initialized or the admin
    /// inventory query fails.
    ///
    /// # Panics
    ///
    /// Panics if called without prior HTTP-boundary validation of `family`.
    pub fn kv_inventory_entries(
        &self,
        family: Option<u64>,
    ) -> Result<Vec<crate::control::admin::KvResourceInventoryEntry>, String> {
        let domains = self
            .domain_admins
            .read()
            .clone()
            .ok_or_else(|| "KV domain is not initialized".to_string())?;
        domains.kv_admin_inventory(family.map(|family| {
            crate::runtime::routing::RouteFamily::try_from(family)
                .expect("admin route family is validated at the HTTP boundary")
        }))
    }

    /// Read the KV inventory entry for one resource.
    ///
    /// # Errors
    ///
    /// Returns an error when the KV domain is not initialized or the admin
    /// inventory query fails.
    ///
    /// # Panics
    ///
    /// Panics if called without prior HTTP-boundary validation of `family`.
    pub fn kv_inventory_resource(
        &self,
        family: u64,
        realm: &str,
        area: &str,
        resource: &str,
    ) -> Result<Option<crate::control::admin::KvResourceInventoryEntry>, String> {
        let domains = self
            .domain_admins
            .read()
            .clone()
            .ok_or_else(|| "KV domain is not initialized".to_string())?;
        domains.kv_admin_inventory_resource(
            crate::runtime::routing::RouteFamily::try_from(family)
                .expect("admin route family is validated at the HTTP boundary"),
            realm,
            area,
            resource,
        )
    }

    pub(crate) fn kv_inventory_group_page(
        &self,
        family: u64,
        realm: Option<&str>,
        after: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<String>, Option<String>), String> {
        let domains = self
            .domain_admins
            .read()
            .clone()
            .ok_or_else(|| "KV domain is not initialized".to_string())?;
        let family = RouteFamily::try_from(family).expect("admin route family is validated");
        domains.kv_admin_inventory_group_page(family, realm, after, limit)
    }

    pub(crate) fn kv_inventory_area(
        &self,
        family: Option<u64>,
        realm: &str,
        area: &str,
    ) -> Result<Vec<crate::control::admin::KvResourceInventoryEntry>, String> {
        let domains = self
            .domain_admins
            .read()
            .clone()
            .ok_or_else(|| "KV domain is not initialized".to_string())?;
        domains.kv_admin_inventory_area(
            family.map(|family| {
                RouteFamily::try_from(family)
                    .expect("admin route family is validated at the HTTP boundary")
            }),
            realm,
            area,
        )
    }

    pub(crate) fn kv_inventory_metadata_resource(
        &self,
        family: u64,
        realm: &str,
        area: &str,
        resource: &str,
    ) -> Result<Option<crate::control::admin::KvResourceInventoryEntry>, String> {
        let domains = self
            .domain_admins
            .read()
            .clone()
            .ok_or_else(|| "KV domain is not initialized".to_string())?;
        domains.kv_admin_inventory_metadata_resource(
            RouteFamily::try_from(family).map_err(|_| "invalid route family".to_string())?,
            realm,
            area,
            resource,
        )
    }

    pub(crate) fn kv_inventory_metadata_page(
        &self,
        family: u64,
        realm: &str,
        area: Option<&str>,
        after: Option<(&str, &str)>,
        limit: usize,
    ) -> Result<(Vec<crate::control::admin::KvResourceInventoryEntry>, bool), String> {
        let domains = self
            .domain_admins
            .read()
            .clone()
            .ok_or_else(|| "KV domain is not initialized".to_string())?;
        domains.kv_admin_inventory_page(
            RouteFamily::try_from(family).map_err(|_| "invalid route family".to_string())?,
            realm,
            area,
            after,
            limit.min(256),
        )
    }

    /// Read the committed value for a KV key.
    ///
    /// # Errors
    ///
    /// Returns an error when the KV domain is not initialized or the admin
    /// read fails.
    pub fn kv_get_committed_value(
        &self,
        family: RouteFamily,
        realm: &str,
        area: &str,
        resource: &str,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, String> {
        let domains = self
            .domain_admins
            .read()
            .clone()
            .ok_or_else(|| "KV domain is not initialized".to_string())?;
        domains.kv_admin_get_committed_value(family, realm, area, resource, key)
    }

    /// Scan committed KV rows for a key prefix.
    ///
    /// # Errors
    ///
    /// Returns an error when the KV domain is not initialized or the admin
    /// prefix scan fails.
    pub fn kv_scan_committed_prefix(
        &self,
        family: RouteFamily,
        realm: &str,
        area: &str,
        resource: &str,
        key_prefix: &[u8],
        limit: usize,
    ) -> Result<crate::domains::kv::admin::AdminKvPrefixScanResult, String> {
        let domains = self
            .domain_admins
            .read()
            .clone()
            .ok_or_else(|| "KV domain is not initialized".to_string())?;
        domains.kv_admin_scan_committed_prefix(family, realm, area, resource, key_prefix, limit)
    }

    /// Scan committed KV rows using an admin rows request.
    ///
    /// # Errors
    ///
    /// Returns an error when the KV domain is not initialized or the admin row
    /// scan fails.
    pub fn kv_scan_committed_rows(
        &self,
        request: &AdminKvRowsRequest<'_>,
    ) -> Result<AdminKvRowsResult, AdminKvRowsError> {
        let domains =
            self.domain_admins.read().clone().ok_or_else(|| {
                AdminKvRowsError::Backend("KV domain is not initialized".to_string())
            })?;
        domains.kv_admin_scan_committed_rows(request)
    }

    /// Capture selected KV resources into a complete checksummed artifact.
    ///
    /// The selector binds capture to an explicit route family.
    ///
    /// # Errors
    ///
    /// Returns an error when the selector is not a KV selector or the
    /// committed row scan fails.
    pub fn capture_kv_snapshot(
        &self,
        selector: &crate::snapshot::SnapshotSelector,
    ) -> Result<crate::snapshot::SnapshotArtifact, String> {
        let domains = self
            .domain_admins
            .read()
            .clone()
            .ok_or_else(|| "KV domain is not initialized".to_string())?;
        domains.kv_admin_capture_snapshot(selector)
    }

    /// Restore a validated KV snapshot through its selected family actor.
    ///
    /// # Errors
    /// Returns an error when validation, family dispatch, or storage fails.
    pub fn restore_kv_snapshot(&self, bytes: &[u8]) -> Result<Vec<String>, String> {
        let domains = self
            .domain_admins
            .read()
            .clone()
            .ok_or_else(|| "KV domain is not initialized".to_string())?;
        domains.kv_admin_restore_snapshot(bytes)
    }

    /// Visit bounded chunks of a consistent committed Stream snapshot.
    ///
    /// # Errors
    /// Returns an error for invalid selectors, unavailable storage, unreadable
    /// history, or if the visitor cancels by returning an error.
    pub fn visit_stream_snapshot(
        &self,
        selector: &crate::snapshot::SnapshotSelector,
        visit: impl FnMut(crate::snapshot::SnapshotStreamResource) -> Result<(), String>,
    ) -> Result<(), String> {
        let domains = self
            .domain_admins
            .read()
            .clone()
            .ok_or_else(|| "Stream domain is not initialized".to_string())?;
        domains.visit_stream_snapshot(selector, visit)
    }

    /// Check every retained Stream row against its codec from read-only snapshots.
    ///
    /// # Errors
    /// Reports the first invalid row, unavailable domain, or storage failure.
    pub fn scrub_stream_persisted_state(&self) -> Result<(), String> {
        let domains = self
            .domain_admins
            .read()
            .clone()
            .ok_or_else(|| "Stream domain is not initialized".to_string())?;
        domains.scrub_stream_persisted_state()
    }

    /// Capture committed readable Stream history into a size-bounded artifact.
    ///
    /// # Errors
    /// Returns an error when the selector is invalid, the family is
    /// unavailable, or history cannot be read completely.
    pub fn capture_stream_snapshot(
        &self,
        selector: &crate::snapshot::SnapshotSelector,
    ) -> Result<crate::snapshot::SnapshotArtifact, String> {
        let domains = self
            .domain_admins
            .read()
            .clone()
            .ok_or_else(|| "Stream domain is not initialized".to_string())?;
        domains.stream_admin_capture_snapshot(selector)
    }

    /// Restore a Stream artifact into an empty matching destination.
    ///
    /// # Errors
    /// Returns an error when validation fails, matching history exists, or
    /// replay cannot complete.
    pub fn restore_stream_snapshot(&self, bytes: &[u8]) -> Result<Vec<String>, String> {
        let domains = self
            .domain_admins
            .read()
            .clone()
            .ok_or_else(|| "Stream domain is not initialized".to_string())?;
        domains.stream_admin_restore_snapshot(bytes)
    }

    #[must_use]
    pub fn stream_list_streams(
        &self,
        realm: Option<&str>,
    ) -> Vec<crate::control::admin::StreamInfo> {
        self.refresh_stream_admin_snapshot();
        self.admin_read_model.streams(realm)
    }

    pub(crate) fn stream_catalog_page(
        &self,
        family: RouteFamily,
        realm: Option<&str>,
        area: Option<&str>,
        after: Option<crate::domains::stream::admin::StreamCatalogPosition>,
        budget: usize,
    ) -> Result<crate::domains::stream::admin::StreamCatalogPage, String> {
        let domains = self
            .domain_admins
            .read()
            .clone()
            .ok_or_else(|| "Stream domain is not initialized".to_string())?;
        domains.stream_catalog_page(family, realm, area, after, budget)
    }

    pub(crate) fn stream_inventory_page(
        &self,
        family: RouteFamily,
        scope: StreamInventoryScope<'_>,
        after: Option<&str>,
        limit: usize,
    ) -> Result<StreamInventoryPage, String> {
        let domains = self
            .domain_admins
            .read()
            .clone()
            .ok_or_else(|| "Stream domain is not initialized".to_string())?;
        domains.stream_inventory_page(family, scope, after, limit)
    }

    pub(crate) fn stream_inventory_resource(
        &self,
        family: RouteFamily,
        realm: &str,
        area: &str,
        resource: &str,
    ) -> Option<Result<crate::control::admin::StreamInfo, String>> {
        let domains = self.domain_admins.read().clone()?;
        Some(domains.stream_inventory_resource(family, realm, area, resource))
    }

    /// Read committed stream records for one resource.
    ///
    /// # Errors
    ///
    /// Returns an error when the stream domain is not initialized or the admin
    /// read fails.
    pub fn stream_read_resource_records(
        &self,
        request: &AdminStreamReadRequest<'_>,
    ) -> Result<
        (
            Vec<crate::domains::stream::protocol::StreamReadItem>,
            crate::domains::stream::protocol::ReadCursor,
        ),
        String,
    > {
        let domains = self
            .domain_admins
            .read()
            .clone()
            .ok_or_else(|| "Stream domain is not initialized".to_string())?;
        domains.stream_admin_read_resource_records(request)
    }

    pub(crate) fn stream_realm_watermark_detail(
        &self,
        realm: &str,
    ) -> Option<crate::control::admin::StreamRealmWatermarkDetail> {
        self.refresh_stream_admin_snapshot();
        self.admin_read_model.stream_realm_watermark(realm)
    }

    #[must_use]
    pub fn stream_list_realm_watermarks(
        &self,
        realm: &str,
    ) -> Vec<crate::control::admin::StreamRealmWatermark> {
        self.stream_realm_watermark_detail(realm)
            .map_or_default(|detail| detail.family_watermarks)
    }

    pub(crate) fn stream_area_watermark_detail(
        &self,
        realm: &str,
        area: &str,
    ) -> Option<crate::control::admin::StreamAreaWatermarkDetail> {
        self.refresh_stream_admin_snapshot();
        self.admin_read_model.stream_area_watermark(realm, area)
    }

    #[must_use]
    pub fn stream_list_area_watermarks(
        &self,
        realm: &str,
        area: &str,
    ) -> Vec<crate::control::admin::StreamAreaWatermark> {
        self.stream_area_watermark_detail(realm, area)
            .map_or_default(|detail| detail.family_watermarks)
    }

    #[must_use]
    pub fn notice_list_subscriptions(
        &self,
        realm: Option<&str>,
        route_pattern: Option<&str>,
    ) -> Vec<crate::control::admin::NoticeSubscription> {
        self.refresh_notice_admin_snapshot();
        self.admin_read_model
            .notice_subscriptions(realm, route_pattern)
    }

    #[must_use]
    pub fn notice_list_routes(
        &self,
        realm: Option<&str>,
    ) -> Vec<crate::control::admin::NoticeRouteInfo> {
        self.refresh_notice_admin_snapshot();
        self.admin_read_model.notice_routes(realm)
    }

    #[must_use]
    pub fn queue_list_queues(&self, realm: Option<&str>) -> Vec<crate::control::admin::QueueInfo> {
        self.refresh_queue_admin_snapshot();
        self.admin_read_model.queues(realm)
    }

    #[must_use]
    pub fn queue_list_inflight(
        &self,
        realm: Option<&str>,
    ) -> Vec<crate::control::admin::QueueInflight> {
        self.refresh_queue_admin_snapshot();
        self.admin_read_model.queue_inflight(realm)
    }

    #[must_use]
    pub fn queue_list_dead_letters(
        &self,
        realm: Option<&str>,
    ) -> Vec<crate::control::admin::QueueDeadLetter> {
        self.refresh_queue_admin_snapshot();
        self.admin_read_model.queue_dead_letters(realm)
    }

    pub(crate) fn queue_dead_letter(
        &self,
        family: u64,
        realm: &str,
        area: &str,
        resource: &str,
        message_id: u64,
    ) -> Option<crate::control::admin::QueueDeadLetter> {
        self.refresh_queue_admin_snapshot();
        self.admin_read_model
            .queue_dead_letter(family, realm, area, resource, message_id)
    }

    pub(crate) fn queue_inspect_dead_letter(
        &self,
        family: u64,
        realm: &str,
        area: &str,
        resource: &str,
        message_id: u64,
    ) -> Result<Option<crate::control::admin::QueueDeadLetter>, String> {
        use chrono::TimeZone as _;
        let domains = self
            .domain_admins
            .read()
            .clone()
            .ok_or_else(|| "Queue domain is not initialized".to_string())?;
        let key = QueueKey {
            family: RouteFamily::try_from(family)
                .map_err(|_| "invalid route family".to_string())?,
            realm: realm.into(),
            area: area.into(),
            resource: resource.into(),
        };
        let result = domains.queue_inspect_dead_letter(&key, MessageId::new(message_id))?;
        Ok(result.map(|snapshot| {
            let timestamp = chrono::Utc
                .timestamp_millis_opt(snapshot.dead_lettered_at_epoch_ms.cast_signed())
                .single()
                .map_or_default(|value| value.to_rfc3339());
            crate::control::admin::QueueDeadLetter::snapshot(
                &crate::control::admin::QueueDeadLetterSnapshot {
                    message_id: snapshot.message_id,
                    family,
                    realm,
                    area,
                    resource,
                    dead_lettered_at: &timestamp,
                    attempts: snapshot.attempts,
                    reason: snapshot.reason,
                },
            )
        }))
    }

    /// Replay a dead-lettered queue message back into live delivery.
    ///
    /// # Errors
    ///
    /// Returns an error when the queue domain is not initialized or the replay
    /// request fails.
    pub fn queue_replay_dead_letter(
        &self,
        family: RouteFamily,
        realm: &str,
        area: &str,
        resource: &str,
        message_id: u64,
    ) -> Result<bool, String> {
        let domains = self
            .domain_admins
            .read()
            .clone()
            .ok_or_else(|| "Queue domain is not initialized".to_string())?;
        let key = QueueKey {
            family,
            realm: realm.to_string(),
            area: area.to_string(),
            resource: resource.to_string(),
        };
        domains.queue_replay_dead_letter(&key, MessageId::new(message_id))
    }

    /// Permanently purge a dead-lettered queue message.
    ///
    /// # Errors
    ///
    /// Returns an error when the queue domain is not initialized or the purge
    /// request fails.
    pub fn queue_purge_dead_letter(
        &self,
        family: RouteFamily,
        realm: &str,
        area: &str,
        resource: &str,
        message_id: u64,
    ) -> Result<bool, String> {
        let domains = self
            .domain_admins
            .read()
            .clone()
            .ok_or_else(|| "Queue domain is not initialized".to_string())?;
        let key = QueueKey {
            family,
            realm: realm.to_string(),
            area: area.to_string(),
            resource: resource.to_string(),
        };
        domains.queue_purge_dead_letter(&key, MessageId::new(message_id))
    }

    #[must_use]
    pub fn rpc_list_workers(&self, realm: Option<&str>) -> Vec<crate::control::admin::RpcWorker> {
        self.refresh_rpc_admin_snapshot();
        self.admin_read_model.rpc_workers(realm)
    }

    #[must_use]
    pub fn rpc_list_pending(
        &self,
        realm: Option<&str>,
    ) -> Vec<crate::control::admin::RpcPendingRequest> {
        self.refresh_rpc_admin_snapshot();
        self.admin_read_model.rpc_pending(realm)
    }

    pub(crate) fn rpc_pending_snapshot(&self) -> Vec<crate::control::admin::RpcPendingRequest> {
        self.rpc_list_pending(None)
    }

    #[must_use]
    pub fn lease_list_leases(&self, realm: Option<&str>) -> Vec<crate::control::admin::LeaseInfo> {
        self.admin_read_model.leases(realm)
    }

    #[must_use]
    pub fn lease_list_waiters(&self) -> Vec<crate::control::admin::LeaseWaiterInfo> {
        self.domain_admins
            .read()
            .as_ref()
            .map_or_default(DomainAdminPorts::lease_admin_waiters)
    }

    #[must_use]
    pub fn schedule_list_schedules(
        &self,
        realm: Option<&str>,
    ) -> Vec<crate::control::admin::ScheduleInfo> {
        self.refresh_schedule_admin_snapshot();
        self.admin_read_model.schedules(realm)
    }

    #[must_use]
    pub fn schedule_list_pending_claims(
        &self,
        family: RouteFamily,
    ) -> Vec<crate::control::admin::SchedulePendingClaimInfo> {
        self.domain_admins
            .read()
            .as_ref()
            .map_or_default(|domains| domains.schedule_admin_pending_claims(family))
    }

    pub(crate) fn schedule_run_now(
        &self,
        family: RouteFamily,
        route: String,
        timeout: std::time::Duration,
    ) -> Result<
        Option<crate::domains::schedule::ScheduleRunNowResult>,
        crate::domains::schedule::ScheduleRunNowError,
    > {
        // Validate before the availability check so an invalid route is
        // reported as such even while the domain is still starting.
        crate::domains::schedule::validate_run_now_route(&route)?;
        self.domain_admins
            .read()
            .as_ref()
            .ok_or(crate::domains::schedule::ScheduleRunNowError::DomainUnavailable)?
            .schedule_run_now(family, route, timeout)
    }

    #[must_use]
    pub fn list_sessions(&self) -> Vec<crate::control::admin::SessionInfo> {
        let Some(ingress) = self.ingress.read().clone() else {
            return self.admin_read_model.sessions();
        };

        ingress
            .active_sessions()
            .into_iter()
            .map(|session| session_info(&session))
            .collect()
    }

    pub(crate) fn list_sessions_bounded(
        &self,
        limit: usize,
    ) -> (Vec<crate::control::admin::SessionInfo>, bool) {
        let Some(ingress) = self.ingress.read().clone() else {
            let snapshot = self.admin_read_model.bounded_snapshot(None, limit);
            return (snapshot.sessions, snapshot.truncated);
        };
        let (sessions, truncated) = ingress.active_sessions_bounded(limit);
        (
            sessions
                .into_iter()
                .map(|session| session_info(&session))
                .collect(),
            truncated,
        )
    }

    pub(crate) fn list_sessions_for_family_bounded(
        &self,
        family: u64,
        limit: usize,
        max_examined: usize,
    ) -> (Vec<crate::control::admin::SessionInfo>, bool) {
        let Some(ingress) = self.ingress.read().clone() else {
            return self.admin_read_model.bounded_sessions(Some(family), limit);
        };
        let (sessions, truncated) =
            ingress.active_sessions_bounded_for_family(family, limit, max_examined);
        (
            sessions
                .into_iter()
                .map(|session| session_info(&session))
                .collect(),
            truncated,
        )
    }
}

fn session_info(session: &crate::session::SessionInfo) -> crate::control::admin::SessionInfo {
    let claims = session.claims.as_ref();
    crate::control::admin::SessionInfo {
        session_id: session.session_id.to_string(),
        service_name: session.metadata.service_name(),
        route_family: session.route_family.as_u64(),
        subject: claims.map_or_default(|claims| claims.sub.clone()),
        identity_claim: claims
            .and_then(|claims| claims.identity_claim.clone())
            .unwrap_or_default(),
        identity_value: claims
            .and_then(|claims| claims.identity_value.clone())
            .unwrap_or_default(),
        connected_at: DateTime::<Utc>::from(session.connected_at()).to_rfc3339(),
        idle_seconds: session.idle_seconds(),
        messages_received: session.messages_received(),
        messages_sent: session.messages_sent(),
        transport: session.transport_kind.to_string(),
        remote_addr: session.peer_addr.map_or_default(|addr| addr.to_string()),
    }
}

#[cfg(test)]
mod refresh_tests {
    use super::try_run_admin_snapshot_refresh;
    use std::sync::{atomic::AtomicBool, mpsc, Arc};

    #[test]
    fn should_skip_projection_refresh_while_another_refresh_is_running() {
        // Arrange
        let refreshing = Arc::new(AtomicBool::new(false));
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let worker_refreshing = refreshing.clone();
        let worker = std::thread::spawn(move || {
            try_run_admin_snapshot_refresh(&worker_refreshing, || {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            })
        });
        entered_rx.recv().unwrap();
        let second_refresh_ran = Arc::new(AtomicBool::new(false));
        let observed = second_refresh_ran.clone();

        // Act
        let second_started = try_run_admin_snapshot_refresh(&refreshing, move || {
            observed.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        release_tx.send(()).unwrap();
        let first_started = worker.join().unwrap();

        // Assert
        assert!(first_started);
        assert!(!second_started);
        assert!(!second_refresh_ran.load(std::sync::atomic::Ordering::SeqCst));
        assert!(!refreshing.load(std::sync::atomic::Ordering::Acquire));
    }
}
