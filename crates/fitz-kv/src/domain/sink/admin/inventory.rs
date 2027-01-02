//! Resource inventory enumeration and estimate refresh behavior.
//!
//! Persisted estimates use the shared codec in `domains::kv::inventory`; the
//! actor-side update policy lives in `actor/inventory_delta.rs`.

use super::super::locks::KvResourceLockKey;
use super::super::state::KvFamilyRuntime;
use crate::domain::inventory::{
    decode_estimate, encode_estimate, KvEstimateCoverage, KvInventoryEstimate,
};
use crate::domain::key_layout;
use crate::domain::store::KvTransaction;
use crate::domain::{KvActor, KvError};
use cntryl_midge::Query;
use std::time::{Duration, Instant};

const ADMIN_INVENTORY_REFRESH_LIMIT: usize = 10_000;
/// Longest one refresh waits for another refresh or a DROP in its family.
const REFRESH_GATE_LIMIT: Duration = Duration::from_secs(30);
/// Longest a finished refresh waits for storage memory. DROP waits behind it.
const REFRESH_ADMISSION_LIMIT: Duration = Duration::from_millis(250);

fn estimate_inventory(
    tx: &KvTransaction,
    resource_prefix: Vec<u8>,
    limit: usize,
) -> Result<KvInventoryEstimate, String> {
    let prefix_len = resource_prefix.len();
    tx.try_fold_prefix(
        resource_prefix,
        None,
        Some(limit.saturating_add(1)),
        KvInventoryEstimate::EMPTY,
        |mut estimate, key, value| {
            // The extra row only shows that there are more; it contributes no bytes.
            if estimate.estimated_record_count == limit as u64 {
                estimate.coverage = KvEstimateCoverage::FirstRows;
            } else {
                estimate.estimated_record_count += 1;
                estimate.estimated_storage_bytes = estimate
                    .estimated_storage_bytes
                    .saturating_add((key.len() - prefix_len) as u64)
                    .saturating_add(value.len() as u64);
            }
            Ok(estimate)
        },
    )
}

impl KvFamilyRuntime<'_> {
    /// Read only the persisted metadata estimate for one resource; never refresh user values.
    pub(super) fn admin_inventory_metadata_resource(
        &self,
        family: fitz_core::runtime::routing::RouteFamily,
        realm: &str,
        area: &str,
        resource: &str,
    ) -> Result<Option<crate::control::admin::KvResourceInventoryEntry>, String> {
        let tx = self
            .core
            .store
            .begin(
                key_layout::resolve_column_family(family)?,
                crate::domain::TxMode::ReadOnly,
            )
            .map_err(|error| error.to_string())?;
        let Some(value) = tx
            .get(&key_layout::inventory_metadata_key(realm, area, resource))
            .map_err(|error| error.to_string())?
        else {
            return Ok(None);
        };
        let estimate = decode_estimate(&value);
        Ok(Some(Self::inventory_metadata_entry_from_estimate(
            family.as_u64(),
            realm,
            area,
            resource,
            estimate,
        )))
    }

    pub(super) fn admin_inventory_group_page(
        &self,
        family: fitz_core::runtime::routing::RouteFamily,
        realm: Option<&str>,
        after: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<String>, Option<String>), String> {
        use fitz_storage::utils::storage_key::{application_realm_start_after, prefix_range_end};

        let tx = self
            .core
            .store
            .begin(
                key_layout::resolve_column_family(family)?,
                crate::domain::TxMode::ReadOnly,
            )
            .map_err(|error| error.to_string())?;
        let first = |query| {
            tx.first_inventory_key(query)
                .map_err(|error| error.to_string())
        };
        let exists = |query| {
            tx.has_inventory_row(query)
                .map_err(|error| error.to_string())
        };
        let mut names = Vec::new();
        if let Some(realm) = realm {
            let prefix = bytes::Bytes::from(key_layout::inventory_realm_prefix(realm));
            let mut start = after.map_or_else(
                || prefix.clone(),
                |area| {
                    bytes::Bytes::from(prefix_range_end(&key_layout::inventory_area_prefix(
                        realm, area,
                    )))
                },
            );
            for _ in 0..limit {
                let Some(key) = first(Query::new().prefix(prefix.clone()).start_key(start))? else {
                    return Ok((names, None));
                };
                let (_, area, _) = key_layout::parse_inventory_metadata_key(&key)
                    .ok_or_else(|| "invalid KV inventory key".to_string())?;
                start = bytes::Bytes::from(prefix_range_end(&key_layout::inventory_area_prefix(
                    realm, &area,
                )));
                names.push(area);
            }
            let more = exists(Query::new().prefix(prefix).start_key(start))?;
            let after = more.then(|| names.last().cloned()).flatten();
            return Ok((names, after));
        }
        let mut start = application_realm_start_after(after);
        let mut last = None;
        // A mixed-domain database can have realms with no KV resources.
        // Each page has a fixed realm probe budget even in that case.
        for _ in 0..limit {
            let Some(key) = first(Query::new().start_key(bytes::Bytes::from(start)))? else {
                return Ok((names, None));
            };
            let end = key
                .iter()
                .position(|byte| *byte == lexkey::LexKey::SEPARATOR)
                .ok_or_else(|| "missing KV inventory realm separator".to_string())?;
            let realm = std::str::from_utf8(&key[..end]).map_err(|error| error.to_string())?;
            start = prefix_range_end(&key[..=end]);
            last = Some(realm.to_owned());
            let prefix = bytes::Bytes::from(key_layout::inventory_realm_prefix(realm));
            if exists(Query::new().prefix(prefix))? {
                names.push(realm.to_owned());
            }
        }
        let more = exists(Query::new().start_key(bytes::Bytes::from(start)))?;
        Ok((names, if more { last } else { None }))
    }

    /// Page persisted inventory estimates in one known realm without scanning user values.
    pub(super) fn admin_inventory_page(
        &self,
        route_family: fitz_core::runtime::routing::RouteFamily,
        realm: &str,
        area: Option<&str>,
        after: Option<(&str, &str)>,
        limit: usize,
    ) -> Result<(Vec<crate::control::admin::KvResourceInventoryEntry>, bool), String> {
        let family = route_family.as_u64();
        let prefix = area.map_or_else(
            || key_layout::inventory_realm_prefix(realm),
            |area| key_layout::inventory_area_prefix(realm, area),
        );
        let start = after.map(|(area, resource)| {
            let mut key = key_layout::inventory_metadata_key(realm, area, resource);
            key.push(0);
            key
        });
        let tx = self
            .core
            .store
            .begin(
                key_layout::resolve_column_family(route_family)?,
                crate::domain::TxMode::ReadOnly,
            )
            .map_err(|error| error.to_string())?;
        let mut entries = Vec::new();
        let scanned = tx.try_fold_prefix(
            prefix,
            start,
            Some(limit.saturating_add(1)),
            0_usize,
            |seen, key, value| {
                // Keep the page bound on raw rows and leave the lookahead undecoded.
                if seen == limit {
                    return Ok(seen + 1);
                }
                if let Some((realm, area, resource)) = key_layout::parse_inventory_metadata_key(key)
                {
                    entries.push(Self::inventory_metadata_entry_from_estimate(
                        family,
                        &realm,
                        &area,
                        &resource,
                        decode_estimate(value),
                    ));
                }
                Ok(seen + 1)
            },
        )?;
        Ok((entries, scanned > limit))
    }

    /// The requested route family, or all that have storage.
    fn inventory_families(
        &self,
        family: Option<fitz_core::runtime::routing::RouteFamily>,
    ) -> Result<Vec<u32>, String> {
        if let Some(family) = family {
            return Ok(vec![family.id()]);
        }
        let families = self.core.store.column_families();
        let mut families = families.map_err(|error| error.to_string())?;
        families.retain(|family_id| *family_id != 0);
        Ok(families)
    }

    /// Name the resources that have an inventory entry. This reads no rows, so
    /// it costs the same whether or not their estimates are outdated.
    pub(super) fn admin_inventory_resources(
        &self,
        family: Option<fitz_core::runtime::routing::RouteFamily>,
    ) -> Result<Vec<crate::domain::KvResourceScope>, String> {
        let mut resources = Vec::new();
        for family_id in self.inventory_families(family)? {
            let route_family = fitz_core::runtime::routing::RouteFamily::new(family_id);
            let discovered = self.discover_inventory(route_family, None)?;
            resources.extend(discovered.into_iter().map(|(realm, area, resource, _)| {
                crate::domain::KvResourceScope::new(route_family, realm, area, resource)
            }));
        }
        Ok(resources)
    }

    pub(super) fn admin_inventory_area(
        &self,
        family: Option<fitz_core::runtime::routing::RouteFamily>,
        realm: &str,
        area: &str,
    ) -> Result<Vec<crate::control::admin::KvResourceInventoryEntry>, String> {
        let mut entries = Vec::new();
        for family_id in self.inventory_families(family)? {
            let scope = Some((realm, area));
            entries.extend(self.admin_inventory_for_scope(u64::from(family_id), scope)?);
        }
        entries.sort_by(|left, right| {
            (
                left.route_family,
                left.realm.as_str(),
                left.area.as_str(),
                left.resource.as_str(),
            )
                .cmp(&(
                    right.route_family,
                    right.realm.as_str(),
                    right.area.as_str(),
                    right.resource.as_str(),
                ))
        });
        Ok(entries)
    }

    /// Read one admin inventory entry for a specific KV resource.
    ///
    /// # Errors
    ///
    /// Returns an error when storage reads, estimate refreshes, or estimate
    /// decoding fails.
    pub(super) fn admin_inventory_resource(
        &self,
        route_family: fitz_core::runtime::routing::RouteFamily,
        realm: &str,
        area: &str,
        resource: &str,
    ) -> Result<Option<crate::control::admin::KvResourceInventoryEntry>, String> {
        let family_id = route_family.as_u64();
        let column_family = key_layout::resolve_column_family(route_family)?;
        let key = key_layout::inventory_metadata_key(realm, area, resource);
        let tx = self
            .core
            .store
            .begin(column_family, crate::domain::TxMode::ReadOnly)
            .map_err(|error| error.to_string())?;

        let stored = tx.get(&key).map_err(|error| error.to_string())?;
        let estimate = match stored.map(|value| decode_estimate(&value)) {
            Some(stored) if !stored.is_outdated() => stored,
            _ => match self
                .refresh_inventory_estimate(family_id, realm, area, resource, &mut true)?
            {
                Some(counted) => counted,
                None => return Ok(None),
            },
        };

        Ok(Some(self.inventory_entry_from_estimate(
            family_id, realm, area, resource, estimate,
        )))
    }

    /// The inventory entries of one family as they are stored.
    fn discover_inventory(
        &self,
        route_family: fitz_core::runtime::routing::RouteFamily,
        scope: Option<(&str, &str)>,
    ) -> Result<Vec<(String, String, String, KvInventoryEstimate)>, String> {
        let column_family = key_layout::resolve_column_family(route_family)?;
        let tx = self
            .core
            .store
            .begin(column_family, crate::domain::TxMode::ReadOnly)
            .map_err(|error| error.to_string())?;
        let mut discovered = Vec::new();
        let prefix = scope.map(|(realm, area)| key_layout::inventory_area_prefix(realm, area));
        tx.visit_scope(
            key_layout::KV_INVENTORY_SCOPE_MARKER,
            prefix,
            |key, value| {
                if let Some((realm, area, resource)) = key_layout::parse_inventory_metadata_key(key)
                {
                    discovered.push((realm, area, resource, decode_estimate(value)));
                }
                Ok(())
            },
        )?;
        Ok(discovered)
    }

    pub(super) fn admin_inventory_for_scope(
        &self,
        family_id: u64,
        scope: Option<(&str, &str)>,
    ) -> Result<Vec<crate::control::admin::KvResourceInventoryEntry>, String> {
        let route_family = fitz_core::runtime::routing::RouteFamily::try_from(family_id)
            .map_err(|_| format!("invalid route family ID: {family_id}"))?;
        let discovered = self.discover_inventory(route_family, scope)?;
        let mut can_save = true;
        let mut entries = Vec::with_capacity(discovered.len());
        for (realm, area, resource, stored) in discovered {
            let estimate = if stored.is_outdated() {
                self.refresh_inventory_estimate(family_id, &realm, &area, &resource, &mut can_save)?
            } else {
                Some(stored)
            };
            // A resource without an estimate was dropped after it was discovered.
            entries.extend(estimate.map(|estimate| {
                self.inventory_entry_from_estimate(family_id, &realm, &area, &resource, estimate)
            }));
        }
        Ok(entries)
    }

    /// Count the rows of one resource and save the result. Returns `None` when
    /// storage has neither rows nor an inventory entry for the resource.
    ///
    /// A count that cannot be saved is still returned, marked as outdated: a
    /// busy resource or a full disk must not make a whole list fail. Only a
    /// failure to read is an error.
    ///
    /// `can_save` is cleared when storage does not take the save. A list then
    /// counts its other resources without waiting for storage at each of them.
    pub(super) fn refresh_inventory_estimate(
        &self,
        family_id: u64,
        realm: &str,
        area: &str,
        resource: &str,
        can_save: &mut bool,
    ) -> Result<Option<KvInventoryEstimate>, String> {
        // The admin façade runs outside the family actor. Keep its read/write
        // refresh indivisible with respect to DROP so stale estimates cannot
        // restore inventory entries after a successful deletion.
        let deadline = Instant::now() + REFRESH_GATE_LIMIT;
        let route_family = fitz_core::runtime::routing::RouteFamily::try_from(family_id)
            .map_err(|_| format!("invalid route family ID: {family_id}"))?;
        let column_family = key_layout::resolve_column_family(route_family)?;
        let inventory_gate = self
            .core
            .store
            .inventory_gate_for(column_family, deadline)
            .map_err(|error| error.to_string())?;
        let _inventory_guard = inventory_gate
            .acquire_until(deadline)
            .map_err(|error| error.to_string())?;
        let mut tx = self
            .core
            .store
            .begin(column_family, crate::domain::TxMode::ReadWrite)
            .map_err(|error| error.to_string())?;
        let resource_prefix = key_layout::realm_resource_prefix(realm, area, resource);
        let metadata_key = key_layout::inventory_metadata_key(realm, area, resource);
        let original_metadata = tx.get(&metadata_key).map_err(|error| error.to_string())?;
        let estimate = estimate_inventory(&tx, resource_prefix, ADMIN_INVENTORY_REFRESH_LIMIT)?;

        if estimate == KvInventoryEstimate::EMPTY && original_metadata.is_none() {
            return Ok(None);
        }

        let encoded = encode_estimate(estimate);
        if original_metadata.as_deref() != Some(encoded.as_slice()) {
            if !*can_save {
                return Ok(Some(estimate.outdated()));
            }
            // DROP can return an indeterminate outcome before its tombstones
            // apply. The family mutex cannot fence that delayed application.
            // Keep the scan snapshot through commit and let storage reject a
            // point mutation or covering tombstone newer than this snapshot,
            // including a deletion of an initially absent metadata key.
            //
            // Storage checks this when it applies the save, under any policy. A
            // save that a crash loses is counted again, so it does not wait for
            // the disk or the cloud provider.
            let policy = KvActor::inventory_write_policy(self.core.sync_write_policy);
            let saved = tx
                .assert_value(metadata_key.clone(), original_metadata.as_deref())
                .and_then(|()| tx.put(metadata_key, encoded))
                .and_then(|()| tx.commit_within(policy, REFRESH_ADMISSION_LIMIT));
            if let Err(error) = saved {
                *can_save = matches!(error, KvError::Conflict(_));
                if !matches!(error, KvError::Conflict(_) | KvError::Busy(_)) {
                    tracing::warn!(
                        domain = "kv",
                        route_family = family_id,
                        error = %error,
                        "KV inventory estimate was counted but not saved"
                    );
                }
                return Ok(Some(estimate.outdated()));
            }
        }

        Ok(Some(estimate))
    }

    pub(super) fn inventory_entry_from_estimate(
        &self,
        family_id: u64,
        realm: &str,
        area: &str,
        resource: &str,
        estimate: KvInventoryEstimate,
    ) -> crate::control::admin::KvResourceInventoryEntry {
        let resource_key = KvResourceLockKey::new(family_id, realm, area, resource);
        let (read_latency, write_latency) = self.latency_snapshots(&resource_key);
        let mut entry = Self::inventory_metadata_entry_from_estimate(
            family_id, realm, area, resource, estimate,
        );
        entry.read_latency_avg_ms = read_latency.avg_ms;
        entry.read_latency_p95_ms = read_latency.p95_ms;
        entry.write_latency_avg_ms = write_latency.avg_ms;
        entry.write_latency_p95_ms = write_latency.p95_ms;
        entry.transactions_active = self.active_transactions_for_resource(&resource_key);
        entry
    }

    /// Metadata reads have no live counters or latency samples. Their zero DTO
    /// defaults are unavailable values, not observations of idle resources.
    fn inventory_metadata_entry_from_estimate(
        family_id: u64,
        realm: &str,
        area: &str,
        resource: &str,
        estimate: KvInventoryEstimate,
    ) -> crate::control::admin::KvResourceInventoryEntry {
        crate::control::admin::KvResourceInventoryEntry {
            route_family: family_id,
            realm: realm.to_string(),
            area: area.to_string(),
            resource: resource.to_string(),
            estimated_record_count: estimate.estimated_record_count,
            estimated_storage_bytes: estimate.estimated_storage_bytes,
            estimate_complete: estimate.is_complete(),
            read_latency_avg_ms: 0.0,
            read_latency_p95_ms: 0.0,
            write_latency_avg_ms: 0.0,
            write_latency_p95_ms: 0.0,
            transactions_active: 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::sink::KvDomain;

    #[test]
    fn should_estimate_only_user_bytes_within_the_inventory_limit() {
        // Arrange
        let engine = crate::testkit::midge::create_in_memory_test_engine_with_cfs(&[1]);
        let store = crate::domain::store::KvStore::new(engine);
        let prefix = key_layout::realm_resource_prefix("acme", "jobs", "orders");
        let mut tx = store.begin(1, crate::domain::TxMode::ReadWrite).unwrap();
        tx.put(key_layout::encode_scoped_key(&prefix, b"\xff"), vec![1, 2])
            .unwrap();
        tx.put(
            key_layout::encode_scoped_key(&prefix, b"\xff\0"),
            vec![3; 100],
        )
        .unwrap();
        tx.commit(fitz_storage::domains::WritePolicy::Sync).unwrap();
        let read = store.begin(1, crate::domain::TxMode::ReadWrite).unwrap();

        // Act
        let estimate = estimate_inventory(&read, prefix, 1).unwrap();

        // Assert
        assert_eq!(estimate.estimated_record_count, 1);
        assert_eq!(estimate.estimated_storage_bytes, 3);
        assert_eq!(estimate.coverage, KvEstimateCoverage::FirstRows);
    }

    #[test]
    fn should_keep_dropped_inventory_absent_when_refresh_requests_an_empty_estimate() {
        // Arrange
        let sink = KvDomain::new(
            crate::testkit::midge::create_in_memory_test_engine_with_cfs(&[1, 2]),
            std::sync::Arc::new(fitz_core::runtime::Router::new()),
            crate::control::admin::AdminReadModel::new(),
        );
        let mut core = sink.admin_core();
        let metadata_key = key_layout::inventory_metadata_key("acme", "jobs", "orders");
        let mut tx = core
            .store
            .begin(1, crate::domain::TxMode::ReadWrite)
            .unwrap();
        tx.put(metadata_key.clone(), b"old estimate".to_vec())
            .unwrap();
        tx.commit(fitz_storage::domains::WritePolicy::Sync).unwrap();
        let scope = crate::domain::KvDropScope::parse(
            fitz_core::runtime::routing::RouteFamily::new(1),
            "kv://acme/*",
        )
        .unwrap();
        core.store
            .drop_scope(&scope, fitz_storage::domains::WritePolicy::Sync)
            .unwrap();
        let runtime = KvFamilyRuntime { core: &mut core };

        // Act
        let estimate = runtime
            .refresh_inventory_estimate(1, "acme", "jobs", "orders", &mut true)
            .unwrap();
        let persisted = runtime
            .core
            .store
            .begin(1, crate::domain::TxMode::ReadOnly)
            .unwrap()
            .get(&metadata_key)
            .unwrap();

        // Assert
        assert_eq!(estimate, None);
        assert!(persisted.is_none());
    }
}
