//! Family-scoped committed-row reads for KV snapshot capture and restore.

use super::KvActor;
use crate::domain::key_layout;
use crate::domain::TxMode;
use crate::snapshot::{SnapshotDomain, SnapshotKvEntry, SnapshotKvResource, SnapshotSelector};
use std::collections::BTreeMap;

impl KvActor {
    /// Read selected committed user rows from one family-scoped transaction.
    ///
    /// Inventory metadata is not used for discovery: it is best-effort admin
    /// state and can lag a successful user commit while repair is pending.
    ///
    /// # Errors
    ///
    /// Returns an error when the selector is not KV, the family is invalid, or
    /// the storage scan fails.
    pub(crate) fn snapshot_committed_resources(
        store: &super::super::store::KvStore,
        selector: &SnapshotSelector,
    ) -> Result<Vec<SnapshotKvResource>, String> {
        let mut resources = BTreeMap::<String, Vec<SnapshotKvEntry>>::new();
        Self::visit_snapshot_rows(store, selector, |route, key, value| {
            resources.entry(route).or_default().push(SnapshotKvEntry {
                key: key.to_vec(),
                value: value.to_vec(),
            });
        })?;
        Ok(resources
            .into_iter()
            .map(|(route, entries)| SnapshotKvResource { route, entries })
            .collect())
    }

    pub(in crate::domain) fn visit_snapshot_rows(
        store: &super::super::store::KvStore,
        selector: &SnapshotSelector,
        mut visit: impl FnMut(String, &[u8], &[u8]),
    ) -> Result<(), String> {
        if selector.domain() != SnapshotDomain::Kv {
            return Err("KV snapshot requires a KV selector".to_string());
        }
        let column_family = key_layout::resolve_column_family(selector.route_family())?;
        let read = store
            .begin(column_family, TxMode::ReadOnly)
            .map_err(|error| error.to_string())?;
        let prefix = key_layout::snapshot_prefix(selector.route_pattern());
        read.visit_scope(key_layout::KV_KEY_SCOPE_MARKER, prefix, |key, value| {
            let Some(scope) = key_layout::parse_user_scope_key(key) else {
                return Ok(());
            };
            let route = format!("kv://{}/{}/{}", scope.realm, scope.area, scope.resource);
            if selector.matches(SnapshotDomain::Kv, selector.route_family(), &route) {
                visit(route, scope.suffix, value);
            }
            Ok(())
        })
    }
}
