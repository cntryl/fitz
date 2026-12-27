//! Publish fan-out: matching subscribers to a published route and handing the
//! publish to the family's delivery worker.

use super::delivery_worker::{record_delivery_drops, NoticeDeliveryJob, NoticeDeliveryWorker};
use super::{NoticeFamilyState, NoticeMatchedRoutePatterns};
use std::sync::Arc;
use std::time::Instant;

/// What happened to a publish when it was handed over for delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PublishOutcome {
    NoSubscribers,
    /// Every matching subscriber gets a delivery attempt.
    Accepted,
    /// No subscriber gets it, because too much is waiting for delivery.
    Refused,
}

impl NoticeFamilyState {
    pub(super) fn publish_route_payload(
        &mut self,
        family_id: fitz_core::runtime::routing::RouteFamily,
        route: &fitz_core::runtime::routing::Route,
        payload: &bytes::Bytes,
        trace_context: Option<&bytes::Bytes>,
    ) -> PublishOutcome {
        let Some(state) = self.families.get(&family_id) else {
            self.record_publish(family_id, Instant::now());
            return PublishOutcome::NoSubscribers;
        };

        let mut targets = Vec::new();
        let mut matching_routes =
            NoticeMatchedRoutePatterns::with_capacity_and_hasher(8, rustc_hash::FxBuildHasher);
        state.for_each_matching_route(family_id, route.as_str(), |subscription| {
            targets.push(subscription.target.clone());
            if !matching_routes.contains(&subscription.pattern_route) {
                matching_routes.insert(Arc::clone(&subscription.pattern_route));
            }
        });
        if targets.is_empty() {
            self.record_publish(family_id, Instant::now());
            return PublishOutcome::NoSubscribers;
        }

        let now = Instant::now();
        let target_count = targets.len();
        let job = NoticeDeliveryJob::new(targets, route.clone(), payload.clone())
            .with_activity(self.activity.clone())
            .with_trace_context(trace_context);
        if self
            .delivery_worker()
            .is_some_and(|worker| worker.accept(job))
        {
            for pattern in &matching_routes {
                if let Some(route) = self.routes.get(pattern) {
                    route.record_publish(now);
                }
            }
            self.record_publish(family_id, now);
            PublishOutcome::Accepted
        } else {
            record_delivery_drops(self.metrics.as_ref(), target_count);
            PublishOutcome::Refused
        }
    }

    fn record_publish(&self, family: fitz_core::runtime::routing::RouteFamily, now: Instant) {
        self.activity.record(1, 0);
        self.admin_read_model.record_publish(family.as_u64(), now);
    }

    fn delivery_worker(&mut self) -> Option<&NoticeDeliveryWorker> {
        if self.delivery_worker.is_none() {
            let spawned = NoticeDeliveryWorker::spawn(
                self.router.clone(),
                self.family,
                self.backlog.clone(),
                self.metrics.clone(),
            );
            match spawned {
                Ok(worker) => self.delivery_worker = Some(worker),
                Err(error) => tracing::error!(
                    domain = "notice",
                    route_family = self.family.as_u64(),
                    error = %error,
                    "Notice delivery worker spawn failed"
                ),
            }
        }
        self.delivery_worker.as_ref()
    }

    pub(super) fn handle_domain_publish(&mut self, event: &fitz_core::runtime::DomainPublishEvent) {
        self.publish_route_payload(event.family_id, &event.route, &event.payload, None);
    }
}
