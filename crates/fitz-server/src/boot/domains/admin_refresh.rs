//! Admin rows that the Queue and RPC families publish on request. Schedule
//! families are not asked: each publishes before it answers a change and after
//! every due scan.

use super::DomainAdminPorts;
use crate::runtime::routing::RouteFamily;
use crate::runtime::DomainKind;
use std::time::{Duration, Instant};

/// The domains whose families publish rows on request. The others keep theirs
/// current.
pub(crate) const PUBLISHED_DOMAINS: [DomainKind; 2] = [DomainKind::Queue, DomainKind::Rpc];

/// The wait for all asked families together.
pub(crate) const ADMIN_REFRESH_BUDGET: Duration = Duration::from_secs(1);

impl DomainAdminPorts {
    /// Ask `families` of `kinds`, or all their families without a list, to
    /// publish their rows, all at the same time, and return those that did not
    /// answer by `deadline`. A failed family is not asked. One that hangs holds
    /// one refresh for all that ask, so that session cleanup finds room.
    pub(crate) fn refresh_admin_rows(
        &self,
        kinds: &[DomainKind],
        families: Option<&[RouteFamily]>,
        deadline: Instant,
    ) -> Vec<(DomainKind, RouteFamily)> {
        let mut asked = Vec::new();
        for &kind in kinds {
            let replies = match kind {
                DomainKind::Queue => self.queue.request_admin_snapshot_refresh(families),
                DomainKind::Rpc => self.rpc.request_admin_snapshot_refresh(families),
                DomainKind::Kv
                | DomainKind::Notice
                | DomainKind::Stream
                | DomainKind::Lease
                | DomainKind::Schedule => continue,
            };
            asked.extend(
                replies
                    .into_iter()
                    .map(|(family, reply)| (kind, family, reply)),
            );
        }
        asked
            .into_iter()
            .filter(|(_, _, reply)| {
                reply
                    .as_ref()
                    .is_none_or(|reply| !reply.wait_until(deadline))
            })
            .map(|(kind, family, _)| {
                tracing::warn!(
                    domain = kind.as_str(),
                    route_family = family.as_u64(),
                    "admin rows were not refreshed in time"
                );
                (kind, family)
            })
            .collect()
    }
}
