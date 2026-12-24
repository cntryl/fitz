use super::Runtime;
use crate::boot::domains::{DomainAdminPorts, ADMIN_REFRESH_BUDGET, PUBLISHED_DOMAINS};
use crate::domains::kv::admin::{AdminKvRowsError, AdminKvRowsRequest, AdminKvRowsResult};
use crate::domains::queue::{MessageId, QueueKey};
use crate::domains::stream::admin::AdminStreamReadRequest;
use crate::domains::stream::admin::{StreamInventoryPage, StreamInventoryScope};
use crate::runtime::routing::RouteFamily;
use crate::runtime::DomainKind;
use chrono::{DateTime, Utc};
use std::time::Instant;

impl Runtime {
    /// Have the families of `kind` in the requested route family, or all of
    /// them, publish their rows, waiting a bounded time for all of them
    /// together. Returns those that did not answer.
    pub(crate) fn refresh_domain_rows(
        &self,
        kind: DomainKind,
        family: Option<u64>,
    ) -> Vec<(DomainKind, RouteFamily)> {
        let domains = self.domain_admins.read().clone();
        domains.map_or_else(Vec::new, |domains| {
            let family = family.and_then(|family| RouteFamily::try_from(family).ok());
            let families = family.as_ref().map(std::slice::from_ref);
            let deadline = Instant::now() + ADMIN_REFRESH_BUDGET;
            domains.refresh_admin_rows(&[kind], families, deadline)
        })
    }

    pub(crate) fn stream_inspection(
        &self,
    ) -> Option<std::sync::Arc<crate::domains::stream::StreamDomain>> {
        self.domain_admins
            .read()
            .as_ref()
            .map(DomainAdminPorts::stream_inspection)
    }

    pub(crate) fn refresh_stream_admin_snapshot(&self) {
        let domains = self.domain_admins.read().clone();
        if let Some(domains) = domains {
            domains.refresh_stream_admin_snapshot();
        }
    }

    /// Have the families of the requested route family, or all of them,
    /// publish their rows. One that does not answer in time keeps its older
    /// ones. Does nothing while a running refresh asks as much.
    pub(crate) fn refresh_admin_snapshots(&self, family: Option<u64>) {
        let domains = self.domain_admins.read().clone();
        if let Some(domains) = domains {
            let family = family.and_then(|family| RouteFamily::try_from(family).ok());
            let Some(_running) = self.view_refreshes.begin(family) else {
                return;
            };
            let families = family.as_ref().map(std::slice::from_ref);
            let deadline = Instant::now() + ADMIN_REFRESH_BUDGET;
            domains.refresh_admin_rows(&PUBLISHED_DOMAINS, families, deadline);
        }
    }

    pub(crate) fn refreshed_admin_snapshot(
        &self,
        family: Option<u64>,
        limit: usize,
    ) -> crate::control::admin::read_model::AdminSnapshot {
        self.refresh_admin_snapshots(family);
        self.admin_summary_snapshot(family, limit)
    }

    pub(crate) fn admin_summary_snapshot(
        &self,
        family: Option<u64>,
        limit: usize,
    ) -> crate::control::admin::read_model::AdminSnapshot {
        let domains = self.domain_admins.read().clone();
        let mut snapshot = if domains.is_some() {
            self.admin_read_model
                .bounded_snapshot_of_rows(family, limit)
        } else {
            self.admin_read_model.bounded_snapshot(family, limit)
        };
        if let Some(domains) = domains {
            let family = family.map(|family| {
                RouteFamily::try_from(family)
                    .expect("admin route family is validated at the HTTP boundary")
            });
            let (streams, partial) = domains.stream_admin_summary(family, limit);
            snapshot.replace_streams(streams, partial);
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
        self.admin_read_model
            .notice_subscriptions(realm, route_pattern)
    }

    #[must_use]
    pub fn notice_list_routes(
        &self,
        realm: Option<&str>,
    ) -> Vec<crate::control::admin::NoticeRouteInfo> {
        self.admin_read_model.notice_routes(realm)
    }

    #[must_use]
    pub fn queue_list_queues(&self, realm: Option<&str>) -> Vec<crate::control::admin::QueueInfo> {
        self.queue_list_queues_for(None, realm)
    }

    /// As [`Self::queue_list_queues`], for a page of `family`, which alone is asked for
    /// current rows. The caller still filters by it.
    #[must_use]
    pub(crate) fn queue_list_queues_for(
        &self,
        family: Option<u64>,
        realm: Option<&str>,
    ) -> Vec<crate::control::admin::QueueInfo> {
        self.refresh_domain_rows(DomainKind::Queue, family);
        self.admin_read_model.queues(realm)
    }

    #[must_use]
    pub fn queue_list_inflight(
        &self,
        realm: Option<&str>,
    ) -> Vec<crate::control::admin::QueueInflight> {
        self.queue_list_inflight_for(None, realm)
    }

    /// As [`Self::queue_list_inflight`], for a page of `family`, which alone is asked for
    /// current rows. The caller still filters by it.
    #[must_use]
    pub(crate) fn queue_list_inflight_for(
        &self,
        family: Option<u64>,
        realm: Option<&str>,
    ) -> Vec<crate::control::admin::QueueInflight> {
        self.refresh_domain_rows(DomainKind::Queue, family);
        self.admin_read_model.queue_inflight(realm)
    }

    #[must_use]
    pub fn queue_list_dead_letters(
        &self,
        realm: Option<&str>,
    ) -> Vec<crate::control::admin::QueueDeadLetter> {
        self.queue_list_dead_letters_for(None, realm)
    }

    /// As [`Self::queue_list_dead_letters`], for a page of `family`, which alone is asked for
    /// current rows. The caller still filters by it.
    #[must_use]
    pub(crate) fn queue_list_dead_letters_for(
        &self,
        family: Option<u64>,
        realm: Option<&str>,
    ) -> Vec<crate::control::admin::QueueDeadLetter> {
        self.refresh_domain_rows(DomainKind::Queue, family);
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
        self.refresh_domain_rows(DomainKind::Queue, Some(family));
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
    ) -> Result<bool, crate::domains::queue::QueueDeadLetterError> {
        let domains = self
            .domain_admins
            .read()
            .clone()
            .ok_or(crate::domains::queue::QueueDeadLetterError::DomainUnavailable)?;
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
    ) -> Result<bool, crate::domains::queue::QueueDeadLetterError> {
        let domains = self
            .domain_admins
            .read()
            .clone()
            .ok_or(crate::domains::queue::QueueDeadLetterError::DomainUnavailable)?;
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
        self.rpc_list_workers_for(None, realm)
    }

    /// As [`Self::rpc_list_workers`], for a page of `family`, which alone is asked for
    /// current rows. The caller still filters by it.
    #[must_use]
    pub(crate) fn rpc_list_workers_for(
        &self,
        family: Option<u64>,
        realm: Option<&str>,
    ) -> Vec<crate::control::admin::RpcWorker> {
        self.refresh_domain_rows(DomainKind::Rpc, family);
        self.admin_read_model.rpc_workers(realm)
    }

    #[must_use]
    pub fn rpc_list_pending(
        &self,
        realm: Option<&str>,
    ) -> Vec<crate::control::admin::RpcPendingRequest> {
        self.rpc_list_pending_for(None, realm)
    }

    /// As [`Self::rpc_list_pending`], for a page of `family`, which alone is asked for
    /// current rows. The caller still filters by it.
    #[must_use]
    pub(crate) fn rpc_list_pending_for(
        &self,
        family: Option<u64>,
        realm: Option<&str>,
    ) -> Vec<crate::control::admin::RpcPendingRequest> {
        self.refresh_domain_rows(DomainKind::Rpc, family);
        self.admin_read_model.rpc_pending(realm)
    }

    pub(crate) fn rpc_pending_snapshot(
        &self,
        family: Option<u64>,
    ) -> Vec<crate::control::admin::RpcPendingRequest> {
        self.rpc_list_pending_for(family, None)
    }

    #[must_use]
    pub fn lease_list_leases(&self, realm: Option<&str>) -> Vec<crate::control::admin::LeaseInfo> {
        self.admin_read_model.leases(realm)
    }

    /// The acquires waiting in `family`, or in every family.
    ///
    /// # Errors
    ///
    /// Returns an error when a family does not answer, so that its waiters are
    /// not reported as absent.
    pub fn lease_list_waiters(
        &self,
        family: Option<u64>,
    ) -> Result<Vec<crate::control::admin::LeaseWaiterInfo>, String> {
        let family = family
            .map(RouteFamily::try_from)
            .transpose()
            .map_err(|_| "Invalid Lease route family".to_string())?;
        let domains = self.domain_admins.read().clone();
        let Some(domains) = domains else {
            return Ok(Vec::new());
        };
        let (waiters, unanswered) = domains.lease_admin_waiters(family);
        match unanswered.first() {
            None => Ok(waiters),
            Some(silent) => Err(format!(
                "Lease route family {} did not answer the waiter read",
                silent.id()
            )),
        }
    }

    #[must_use]
    pub fn schedule_list_schedules(
        &self,
        realm: Option<&str>,
    ) -> Vec<crate::control::admin::ScheduleInfo> {
        self.admin_read_model.schedules(realm)
    }

    /// # Errors
    ///
    /// Returns an error when the family does not answer, so that its claims are
    /// not reported as absent.
    pub fn schedule_list_pending_claims(
        &self,
        family: RouteFamily,
    ) -> Result<Vec<crate::control::admin::SchedulePendingClaimInfo>, String> {
        self.schedule_list_pending_claims_of(&[family])
    }

    /// # Errors
    ///
    /// As [`Self::schedule_list_pending_claims`], for any of `families`.
    pub(crate) fn schedule_list_pending_claims_of(
        &self,
        families: &[RouteFamily],
    ) -> Result<Vec<crate::control::admin::SchedulePendingClaimInfo>, String> {
        let domains = self.domain_admins.read().clone();
        domains.map_or_else(
            || Ok(Vec::new()),
            |domains| domains.schedule_admin_pending_claims(families),
        )
    }

    pub(crate) fn schedule_family_counts(
        &self,
        family: u64,
    ) -> Option<crate::control::admin::ScheduleFamilyCounts> {
        let domains = self.domain_admins.read();
        let family = RouteFamily::try_from(family).ok()?;
        domains.as_ref()?.schedule_family_counts(family)
    }

    /// Notify and ack failures of each Schedule family that has any.
    pub(crate) fn schedule_failures_by_family(
        &self,
    ) -> std::collections::BTreeMap<u64, (u64, u64)> {
        let domains = self.domain_admins.read();
        domains.as_ref().map_or_else(Default::default, |domains| {
            domains
                .schedule_failure_counts_by_family()
                .into_iter()
                .map(|(family, notify, ack)| (family.as_u64(), (notify, ack)))
                .collect()
        })
    }

    pub(crate) fn queue_family_counts(
        &self,
        family: u64,
    ) -> Option<crate::domains::queue::QueueCounts> {
        let domains = self.domain_admins.read();
        let family = RouteFamily::try_from(family).ok()?;
        domains.as_ref()?.queue_family_counts(family)
    }

    pub(crate) fn stream_family_subscription_count(&self, family: u64) -> Option<usize> {
        let domains = self.domain_admins.read();
        let family = RouteFamily::try_from(family).ok()?;
        domains.as_ref()?.stream_family_subscription_count(family)
    }

    /// The failed families of `domain` that a view of `family`, or of all
    /// families, covers.
    pub(crate) fn failed_families(
        &self,
        domain: crate::runtime::DomainKind,
        family: Option<u64>,
    ) -> Vec<u64> {
        if domain == crate::runtime::DomainKind::Notice {
            return self.admin_read_model().failed_notice_families(family);
        }
        let domains = self.domain_admins.read();
        let mut failed = domains
            .as_ref()
            .map_or_else(Vec::new, |domains| domains.failed_families(domain));
        failed.retain(|failed| family.is_none_or(|family| family == failed.as_u64()));
        failed.iter().map(RouteFamily::as_u64).collect()
    }

    /// Running Schedule families that broker totals leave out for now.
    pub(crate) fn schedule_families_without_counts(&self) -> Vec<u64> {
        let domains = self.domain_admins.read();
        domains.as_ref().map_or_else(Vec::new, |domains| {
            domains
                .schedule_families_without_counts()
                .iter()
                .map(RouteFamily::as_u64)
                .collect()
        })
    }

    pub(crate) fn schedule_family_failed(&self, family: RouteFamily) -> bool {
        let domains = self.domain_admins.read();
        domains
            .as_ref()
            .is_some_and(|domains| domains.schedule_family_failed(family))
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

pub(super) fn session_info(
    session: &crate::session::SessionInfo,
) -> crate::control::admin::SessionInfo {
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
