use crate::control::admin::SubscriptionRecord;
use fitz_core::domains::subscription_state::RoutedSubscription;
use fitz_core::runtime::routing::RouteAddress;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// How long synchronous callers wait for a family actor's reply.
pub(super) const NOTICE_ACTOR_REPLY_TIMEOUT: Duration = Duration::from_secs(1);

pub(super) type NoticeMatchedRoutePatterns = HashSet<Arc<str>, rustc_hash::FxBuildHasher>;

/// The session behind a subscription, shared by all its subscriptions.
pub(super) struct NoticeSubscriber {
    pub(super) session_id: u64,
    pub(super) address: RouteAddress,
    stalled: AtomicBool,
}

impl NoticeSubscriber {
    pub(super) fn new(session_id: u64, address: RouteAddress) -> Self {
        Self {
            session_id,
            address,
            stalled: AtomicBool::new(false),
        }
    }

    /// Whether the session was still full after the last wait for it, and has
    /// accepted nothing since.
    pub(super) fn is_stalled(&self) -> bool {
        self.stalled.load(Ordering::Relaxed)
    }

    pub(super) fn set_stalled(&self, stalled: bool) {
        self.stalled.store(stalled, Ordering::Relaxed);
    }
}

/// Delivery-only projection of `NoticeSubscription`; matching state stays in the index.
#[derive(Clone)]
pub(super) struct NoticeDeliveryTarget {
    pub(super) subscription_id: u64,
    pub(super) subscriber: Arc<NoticeSubscriber>,
    pub(super) record: Arc<SubscriptionRecord>,
}

pub(super) struct NoticeSubscription {
    pub(super) pattern: fitz_core::runtime::matcher::Pattern,
    pub(super) pattern_route: Arc<str>,
    pub(super) subscription_id: u64,
    pub(super) subscriber: Arc<NoticeSubscriber>,
    pub(super) record: Arc<SubscriptionRecord>,
}

impl RoutedSubscription for NoticeSubscription {
    fn metric_domain() -> &'static str {
        "notice"
    }

    fn pattern(&self) -> &fitz_core::runtime::matcher::Pattern {
        &self.pattern
    }

    fn session_id(&self) -> u64 {
        self.subscriber.session_id
    }

    fn subscription_id(&self) -> u64 {
        self.subscription_id
    }
}

impl From<&NoticeSubscription> for NoticeDeliveryTarget {
    fn from(subscription: &NoticeSubscription) -> Self {
        Self {
            subscription_id: subscription.subscription_id,
            subscriber: subscription.subscriber.clone(),
            record: subscription.record.clone(),
        }
    }
}

pub(super) fn usize_to_u64(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}
