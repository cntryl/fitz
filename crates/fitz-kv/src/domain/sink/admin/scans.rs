//! Storage-backed admin prefix and paginated row scans.

use super::super::locks::KvResourceLockKey;
use super::super::state::KvFamilyRuntime;
use super::{
    AdminKvCommittedPair, AdminKvPrefixScanResult, AdminKvRowsError, AdminKvRowsRequest,
    AdminKvRowsResult,
};
use crate::domain::key_layout;
use crate::domain::{KvActor, KvDropScope, KvResourceScope};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

/// Longest a restore waits for storage memory before each resource. It writes
/// whole resources, so unlike a client request it must give storage time to
/// flush between them.
const RESTORE_ADMISSION_LIMIT: Duration = Duration::from_secs(5);

#[derive(Default)]
struct RestoreResource {
    existing_keys: Vec<Vec<u8>>,
    entries: Vec<crate::snapshot::SnapshotKvEntry>,
}

fn parse_kv_resource_route(route: &str) -> Option<(&str, &str, &str)> {
    let rest = route.strip_prefix("kv://")?;
    let (realm, rest) = rest.split_once('/')?;
    let (area, resource) = rest.split_once('/')?;
    if realm.is_empty() || area.is_empty() || resource.is_empty() || resource.contains('/') {
        return None;
    }
    Some((realm, area, resource))
}

impl KvFamilyRuntime<'_> {
    pub(in crate::domain::sink) fn capture_kv_snapshot(
        &self,
        selector: &crate::snapshot::SnapshotSelector,
    ) -> Result<crate::snapshot::SnapshotArtifact, String> {
        if selector.domain() != crate::snapshot::SnapshotDomain::Kv {
            return Err("KV snapshot capture requires a KV selector".to_string());
        }
        let mut resources = self.admin_snapshot_committed_resources(selector)?;
        if selector.is_exact_resource() && resources.is_empty() {
            let route = selector.route_pattern();
            let parts =
                fitz_core::runtime::routing::route_exact_triplet(route).ok_or_else(|| {
                    "KV snapshot selector must name one concrete resource".to_string()
                })?;
            if [parts.realm, parts.area, parts.resource]
                .iter()
                .any(|part| part.is_empty() || part.contains('*'))
            {
                return Err("KV snapshot selector must name one concrete resource".to_string());
            }
            resources.push(crate::snapshot::SnapshotKvResource {
                route: route.to_string(),
                entries: Vec::new(),
            });
        }
        crate::snapshot::SnapshotArtifact::from_kv_resources(selector, resources)
    }

    pub(crate) fn restore_kv_snapshot(
        &mut self,
        artifact: crate::snapshot::SnapshotArtifact,
    ) -> Result<Vec<String>, String> {
        if artifact.domain() != crate::snapshot::SnapshotDomain::Kv {
            return Err("KV snapshot restore requires a KV artifact".to_string());
        }
        let family = fitz_core::runtime::routing::RouteFamily::try_from(artifact.route_family())
            .map_err(|_| "snapshot route family is invalid".to_string())?;
        let selector = crate::snapshot::SnapshotSelector::new(
            crate::snapshot::SnapshotDomain::Kv,
            family,
            artifact.selector(),
        )?;
        let mut resources = BTreeMap::<String, RestoreResource>::new();
        KvActor::visit_snapshot_rows(&self.core.store, &selector, |route, key, _| {
            resources
                .entry(route)
                .or_default()
                .existing_keys
                .push(key.to_vec());
        })?;
        for resource in artifact.into_resources() {
            resources.entry(resource.route).or_default().entries = resource.entries;
        }

        self.reject_restore_of_locked_resources(family, resources.keys())?;

        let column_family = key_layout::resolve_column_family(family)?;
        let mut completed = Vec::new();
        for (
            route,
            RestoreResource {
                existing_keys,
                entries,
            },
        ) in resources
        {
            let Some((realm, area, name)) = parse_kv_resource_route(&route) else {
                return Err(format!("invalid KV resource route in snapshot: {route}"));
            };
            let prefix = key_layout::realm_resource_prefix(realm, area, name);
            let record_count = u64::try_from(entries.len()).unwrap_or(u64::MAX);
            let mutation_count = u64::try_from(existing_keys.len())
                .unwrap_or(u64::MAX)
                .saturating_add(record_count);
            let mut tx = self
                .core
                .store
                .begin(column_family, crate::domain::TxMode::ReadWrite)
                .map_err(|error| {
                    format!("restore failed after resources {completed:?}: {error}")
                })?;
            for key in existing_keys {
                let scoped_key = key_layout::encode_scoped_key(&prefix, &key);
                tx.delete(scoped_key).map_err(|error| {
                    format!("restore failed after resources {completed:?}: {error}")
                })?;
            }
            let mut storage_bytes = 0_u64;
            for entry in entries {
                storage_bytes = storage_bytes.saturating_add(
                    u64::try_from(entry.key.len().saturating_add(entry.value.len()))
                        .unwrap_or(u64::MAX),
                );
                tx.put(
                    key_layout::encode_scoped_key(&prefix, &entry.key),
                    entry.value,
                )
                .map_err(|error| {
                    format!("restore failed after resources {completed:?}: {error}")
                })?;
            }
            let estimate = crate::domain::inventory::KvInventoryEstimate {
                estimated_record_count: record_count,
                estimated_storage_bytes: storage_bytes,
                coverage: crate::domain::inventory::KvEstimateCoverage::Complete,
            };
            tx.put(
                key_layout::inventory_metadata_key(realm, area, name),
                crate::domain::inventory::encode_estimate(estimate),
            )
            .map_err(|error| format!("restore failed after resources {completed:?}: {error}"))?;
            tx.commit_within(self.core.sync_write_policy, RESTORE_ADMISSION_LIMIT)
                .map_err(|error| {
                    let scope = KvResourceScope::new(family, realm, area, name);
                    self.close_scope_if_unsettled(&error, KvDropScope::of_resource(&scope));
                    format!("restore failed after resources {completed:?}: {error}")
                })?;
            if mutation_count > 0 {
                self.route_kv_notification(
                    &KvResourceLockKey::new(family.as_u64(), realm, area, name),
                    mutation_count,
                );
            }
            completed.push(route);
        }
        Ok(completed)
    }

    /// Rejects a restore before any mutation while an open read-write
    /// transaction holds the lock on one of the target resources.
    ///
    /// Every target is checked before any idle lock is expired. A restore that
    /// is rejected on a later resource therefore leaves earlier idle
    /// transactions alive. Once no target is actively locked, idle locks are
    /// expired like a read-write `BEGIN`. The family actor runs the restore to
    /// completion, so no lock can be taken mid-restore.
    fn reject_restore_of_locked_resources<'a>(
        &mut self,
        family: fitz_core::runtime::routing::RouteFamily,
        routes: impl Iterator<Item = &'a String>,
    ) -> Result<(), String> {
        // Restores overtake client requests, and a transaction whose next
        // request still waits in line is not idle.
        let now = self.core.served_until.unwrap_or_else(Instant::now);
        let mut lock_keys = Vec::new();
        for route in routes {
            let Some((realm, area, name)) = parse_kv_resource_route(route) else {
                return Err(format!("invalid KV resource route in snapshot: {route}"));
            };
            let scope = KvResourceScope::new(family, realm, area, name);
            self.ensure_scope_settled(&KvDropScope::of_resource(&scope))
                .map_err(|error| format!("restore rejected for KV resource {route}: {error}"))?;
            let lock_key = KvResourceLockKey::from_scope(&scope);
            let locked = self.core.resource_locks.contains_key(&lock_key);
            if locked && self.idle_lock_owner(&lock_key, now).is_none() {
                return Err(format!(
                    "restore rejected: KV resource {route} is locked by an open transaction"
                ));
            }
            lock_keys.push(lock_key);
        }
        for lock_key in &lock_keys {
            self.expire_resource_lock_if_idle(lock_key, now);
        }
        Ok(())
    }

    pub(super) fn admin_snapshot_committed_resources(
        &self,
        selector: &crate::snapshot::SnapshotSelector,
    ) -> Result<Vec<crate::snapshot::SnapshotKvResource>, String> {
        KvActor::snapshot_committed_resources(&self.core.store, selector)
    }

    pub(super) fn admin_scan_committed_prefix(
        &self,
        route_family: fitz_core::runtime::routing::RouteFamily,
        realm: &str,
        area: &str,
        resource: &str,
        key_prefix: &[u8],
        limit: usize,
    ) -> Result<AdminKvPrefixScanResult, String> {
        let started_at = std::time::Instant::now();
        let column_family = key_layout::resolve_column_family(route_family)?;
        let tx = self
            .core
            .store
            .begin(column_family, crate::domain::TxMode::ReadOnly)
            .map_err(|error| error.to_string())?;
        let resource_prefix = key_layout::realm_resource_prefix(realm, area, resource);
        let scoped_prefix = key_layout::encode_scoped_key(&resource_prefix, key_prefix);
        let page = Self::scan_scoped_prefix(&tx, &resource_prefix, scoped_prefix, None, limit)?;
        self.record_read_latency(
            &KvResourceLockKey::new(route_family.as_u64(), realm, area, resource),
            started_at,
        );
        Ok(page)
    }

    pub(super) fn admin_scan_committed_rows(
        &self,
        request: &AdminKvRowsRequest<'_>,
    ) -> Result<AdminKvRowsResult, AdminKvRowsError> {
        let started_at = std::time::Instant::now();
        if let Some(cursor) = request.cursor {
            if !cursor.starts_with(request.starts_with) {
                return Err(AdminKvRowsError::InvalidCursorPrefix);
            }
        }

        let column_family = key_layout::resolve_column_family(request.route_family)
            .map_err(AdminKvRowsError::Backend)?;
        let tx = self
            .core
            .store
            .begin(column_family, crate::domain::TxMode::ReadOnly)
            .map_err(|error| AdminKvRowsError::Backend(error.to_string()))?;
        let resource_prefix =
            key_layout::realm_resource_prefix(request.realm, request.area, request.resource);
        let scoped_prefix = key_layout::encode_scoped_key(&resource_prefix, request.starts_with);
        let AdminKvPrefixScanResult { items, has_more } = Self::scan_scoped_prefix(
            &tx,
            &resource_prefix,
            scoped_prefix,
            request.cursor,
            request.limit,
        )
        .map_err(AdminKvRowsError::Backend)?;
        let next_cursor = if has_more {
            items.last().map(|item| item.key.clone())
        } else {
            None
        };
        self.record_read_latency(
            &KvResourceLockKey::new(
                request.route_family.as_u64(),
                request.realm,
                request.area,
                request.resource,
            ),
            started_at,
        );
        Ok(AdminKvRowsResult {
            items,
            next_cursor,
            has_more,
        })
    }

    fn scan_scoped_prefix(
        tx: &crate::domain::store::KvTransaction,
        resource_prefix: &[u8],
        scoped_prefix: Vec<u8>,
        cursor: Option<&[u8]>,
        limit: usize,
    ) -> Result<AdminKvPrefixScanResult, String> {
        let start = cursor.map(|cursor| {
            // Midge starts inclusively. Seek just past the cursor so the
            // lookahead row survives even when the cursor still exists.
            let mut start = key_layout::encode_scoped_key(resource_prefix, cursor);
            start.push(0);
            start
        });
        let page = AdminKvPrefixScanResult {
            items: Vec::new(),
            has_more: false,
        };
        tx.try_fold_prefix(
            scoped_prefix,
            start,
            Some(limit.saturating_add(1)),
            page,
            |mut page, scoped_key, value| {
                if page.items.len() == limit {
                    page.has_more = true;
                } else if let Some(key) =
                    key_layout::strip_scoped_prefix(resource_prefix, scoped_key)
                {
                    page.items.push(AdminKvCommittedPair {
                        key,
                        value: value.to_vec(),
                    });
                }
                Ok(page)
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::sink::KvDomain;
    use fitz_core::runtime::routing::RouteFamily;

    #[test]
    fn should_keep_a_third_admin_page_reachable_after_a_binary_cursor() {
        // Arrange
        let sink = KvDomain::new(
            crate::testkit::midge::create_in_memory_test_engine_with_cfs(&[1]),
            std::sync::Arc::new(fitz_core::runtime::Router::new()),
            crate::control::admin::AdminReadModel::new(),
        );
        let prefix = key_layout::realm_resource_prefix("acme", "jobs", "orders");
        let mut tx = sink
            .admin_core()
            .store
            .begin(1, crate::domain::TxMode::ReadWrite)
            .unwrap();
        for key in [b"\xff".as_slice(), b"\xff\0", b"\xff\xff"] {
            tx.put(key_layout::encode_scoped_key(&prefix, key), vec![42])
                .unwrap();
        }
        tx.commit(fitz_storage::domains::WritePolicy::Sync).unwrap();
        let mut request = AdminKvRowsRequest {
            route_family: RouteFamily::new(1),
            realm: "acme",
            area: "jobs",
            resource: "orders",
            starts_with: b"",
            cursor: None,
            limit: 1,
        };

        // Act
        let first = sink.admin_scan_committed_rows(&request).unwrap();
        request.cursor = first.next_cursor.as_deref();
        let second = sink.admin_scan_committed_rows(&request).unwrap();
        request.cursor = second.next_cursor.as_deref();
        let third = sink.admin_scan_committed_rows(&request).unwrap();

        // Assert
        assert_eq!(first.next_cursor.as_deref(), Some(b"\xff".as_slice()));
        assert_eq!(second.next_cursor.as_deref(), Some(b"\xff\0".as_slice()));
        assert!(first.has_more && second.has_more);
        assert!(!third.has_more);
        assert_eq!(third.next_cursor, None);
        let keys = [first, second, third]
            .into_iter()
            .flat_map(|page| page.items)
            .map(|item| item.key)
            .collect::<Vec<_>>();
        assert_eq!(keys, [b"\xff".as_slice(), b"\xff\0", b"\xff\xff"]);
    }
}
