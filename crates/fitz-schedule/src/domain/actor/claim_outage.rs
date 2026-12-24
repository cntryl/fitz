//! Tells the operator that nothing fires because storage refuses the claims.

use fitz_core::runtime::routing::RouteFamily;
use std::time::{Duration, Instant};
use tracing::{debug, error, warn};

/// Storage that only has to finish a flush accepts claims again well before this.
const FIRST_REPORT_AFTER: Duration = Duration::from_secs(30);
const REPORT_EVERY: Duration = Duration::from_mins(5);

/// Whether the last claim failed. The timer tries again four times per second, so
/// the log gets the first failure, a report from time to time, and the end.
#[derive(Clone, Copy, Default)]
pub(super) struct ClaimOutage(Option<Outage>);

#[derive(Clone, Copy)]
struct Outage {
    since: Instant,
    next_report: Instant,
    reported: bool,
}

impl ClaimOutage {
    pub(super) fn claim_failed(&mut self, family: RouteFamily, now: Instant, error: &str) {
        let Some(outage) = &mut self.0 else {
            warn!(route_family = family.id(), %error, "Due schedules cannot be claimed; the next scan tries again");
            self.0 = Some(Outage {
                since: now,
                next_report: now + FIRST_REPORT_AFTER,
                reported: false,
            });
            return;
        };
        if now < outage.next_report {
            debug!(route_family = family.id(), %error, "Due schedules still cannot be claimed");
            return;
        }
        error!(
            route_family = family.id(),
            seconds = now.duration_since(outage.since).as_secs(),
            %error,
            "Storage keeps refusing schedule claims, so nothing in this family fires. If this does not end, storage may need a larger FITZ_STORAGE_MEMORY_BUDGET_BYTES and a restart"
        );
        outage.next_report = now + REPORT_EVERY;
        outage.reported = true;
    }

    pub(super) fn claim_stored(&mut self, family: RouteFamily, now: Instant) {
        if let Some(outage) = self.0.take().filter(|outage| outage.reported) {
            warn!(
                route_family = family.id(),
                seconds = now.duration_since(outage.since).as_secs(),
                "Storage accepts schedule claims again; this family fires again"
            );
        }
    }

    /// Nothing is due any more, so nothing waits for storage.
    pub(super) fn clear(&mut self) {
        self.0 = None;
    }
}
