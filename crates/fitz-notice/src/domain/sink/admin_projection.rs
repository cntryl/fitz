//! Starts and ends subscriptions, and keeps their rows in the admin read model.
//!
//! Every way a subscription starts or ends goes through here, so a change costs
//! its own row and a publish costs none.

use super::{NoticeFamilyState, NoticeSubscription};
use crate::control::admin::RouteRecord;
use fitz_core::runtime::routing::RouteFamily;
use std::sync::Arc;

impl NoticeFamilyState {
    pub(super) fn insert_subscription(
        &mut self,
        family_id: RouteFamily,
        subscription: NoticeSubscription,
    ) {
        let pattern = &subscription.pattern_route;
        let route = self.routes.entry(pattern.clone()).or_insert_with(|| {
            let route = Arc::new(RouteRecord::new(family_id.as_u64(), pattern));
            self.admin_read_model.publish_route(route.clone());
            route
        });
        route.add_subscriber();
        self.admin_read_model
            .publish_subscription(subscription.target.record.clone());
        let state = self.families.entry(family_id).or_default();
        state.insert(family_id, subscription);
        self.refresh_subscription_gauge();
    }

    /// Ends one subscription, if the session owns it. Returns whether it did.
    pub(super) fn remove_subscription(&mut self, session_id: u64, subscription_id: u64) -> bool {
        self.remove_subscriptions(session_id, |subscription| {
            subscription.target.subscription_id == subscription_id
        }) > 0
    }

    /// Ends the session's subscriptions that `ends` selects. Returns how many.
    /// Publishes that wait for them are not delivered any more.
    pub(super) fn remove_subscriptions(
        &mut self,
        session_id: u64,
        ends: impl Fn(&NoticeSubscription) -> bool,
    ) -> usize {
        let mut ended = Vec::new();
        for (family_id, state) in &mut self.families {
            let first = ended.len();
            ended.extend(
                state
                    .values_for_session(session_id)
                    .filter(|subscription| ends(subscription))
                    .map(|subscription| {
                        (
                            subscription.pattern_route.clone(),
                            subscription.target.clone(),
                        )
                    }),
            );
            for (_, target) in &ended[first..] {
                let id = target.subscription_id;
                state.remove_subscription_for_session(*family_id, session_id, id);
            }
        }
        if ended.is_empty() {
            return 0;
        }
        self.families.retain(|_, state| !state.is_empty());
        for (pattern, target) in &ended {
            target.end();
            self.admin_read_model.withdraw_subscription(&target.record);
            self.release_route(pattern);
        }
        self.refresh_subscription_gauge();
        ended.len()
    }

    /// Forgets a pattern and its publish counts when its last subscriber left.
    fn release_route(&mut self, pattern: &Arc<str>) {
        let is_last = self
            .routes
            .get(pattern)
            .is_some_and(|route| route.remove_subscriber());
        if is_last {
            if let Some(route) = self.routes.remove(pattern) {
                self.admin_read_model.withdraw_route(&route);
            }
        }
    }

    /// Withdraws the family's rows after it failed. Nothing else would, because
    /// a failed family no longer handles the disconnects of its sessions.
    pub(super) fn withdraw_failed_family(&mut self) {
        self.admin_read_model.fail_family(self.family.as_u64());
        self.refresh_subscription_gauge();
    }

    fn refresh_subscription_gauge(&self) {
        if let Some(metrics) = &self.metrics {
            self.admin_read_model
                .with_subscription_count(|count| metrics.set_subscription_count(count));
        }
    }
}
