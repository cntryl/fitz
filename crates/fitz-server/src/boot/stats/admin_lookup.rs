//! Reads that admin search makes outside the family threads.

use super::Runtime;
use crate::runtime::routing::RouteFamily;
use crate::runtime::DomainKind;
use std::time::Instant;

impl Runtime {
    /// Ask `families` of `kinds` for current admin rows, and return those that
    /// did not answer by `deadline`. It always asks: rows from a refresh that
    /// began earlier could miss what exists now.
    pub(crate) fn refresh_admin_rows(
        &self,
        kinds: &[DomainKind],
        families: &[RouteFamily],
        deadline: Instant,
    ) -> Vec<(DomainKind, RouteFamily)> {
        let domains = self.domain_admins.read().clone();
        domains.map_or_else(Vec::new, |domains| {
            domains.refresh_admin_rows(kinds, Some(families), deadline)
        })
    }

    #[cfg(test)]
    pub(crate) fn hold_view_refresh_for_tests(&self) -> Option<impl Drop + '_> {
        self.view_refreshes.begin(None)
    }

    pub(crate) fn admin_store(&self) -> Option<crate::storage::FitzStorageEngine> {
        self.domain_admins.read().as_ref()?.store()
    }

    /// The live session with exactly this id, by the session index.
    pub(crate) fn find_session(&self, id: &str) -> Option<crate::control::admin::SessionInfo> {
        let Some(ingress) = self.ingress.read().clone() else {
            let mut sessions = self.admin_read_model.sessions().into_iter();
            return sessions.find(|session| session.session_id == id);
        };
        let session = ingress.get_session(id.parse().ok()?)?;
        Some(super::admin_queries::session_info(&session))
    }

    /// Up to `limit` sessions of `families`, which are sorted, and whether
    /// those families have more.
    pub(crate) fn sessions_of_families(
        &self,
        families: &[u64],
        limit: usize,
    ) -> (Vec<crate::control::admin::SessionInfo>, bool) {
        let Some(ingress) = self.ingress.read().clone() else {
            let mut sessions = self.admin_read_model.sessions();
            sessions.retain(|session| families.binary_search(&session.route_family).is_ok());
            let more = sessions.len() > limit;
            sessions.truncate(limit);
            return (sessions, more);
        };
        let (sessions, more) = ingress.sessions_of_families(families, limit);
        let sessions = sessions
            .iter()
            .map(super::admin_queries::session_info)
            .collect();
        (sessions, more)
    }
}
