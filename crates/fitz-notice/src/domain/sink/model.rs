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
    accepted_this_publish: AtomicBool,
}

impl NoticeSubscriber {
    pub(super) fn new(session_id: u64, address: RouteAddress) -> Self {
        Self {
            session_id,
            address,
            stalled: AtomicBool::new(false),
            accepted_this_publish: AtomicBool::new(false),
        }
    }

    /// Whether the session was still full after the last wait for it, and has
    /// accepted nothing since.
    pub(super) fn is_stalled(&self) -> bool {
        self.stalled.load(Ordering::Relaxed)
    }

    pub(super) fn begin_publish(&self) {
        self.accepted_this_publish.store(false, Ordering::Relaxed);
    }

    pub(super) fn accepted(&self) {
        self.accepted_this_publish.store(true, Ordering::Relaxed);
        self.stalled.store(false, Ordering::Relaxed);
    }

    pub(super) fn still_full(&self) {
        // A sibling registration can have accepted this publish while this
        // target was waiting for a retry.
        if !self.accepted_this_publish.load(Ordering::Relaxed) {
            self.stalled.store(true, Ordering::Relaxed);
        }
    }
}

/// What delivery needs of a subscription. Waiting publishes share it, so each
/// delivery that waits costs one pointer.
pub(super) struct NoticeDeliveryTarget {
    pub(super) subscription_id: u64,
    pub(super) subscriber: Arc<NoticeSubscriber>,
    pub(super) record: Arc<SubscriptionRecord>,
    has_ended: AtomicBool,
}

impl NoticeDeliveryTarget {
    pub(super) fn new(
        subscription_id: u64,
        subscriber: Arc<NoticeSubscriber>,
        record: Arc<SubscriptionRecord>,
    ) -> Self {
        Self {
            subscription_id,
            subscriber,
            record,
            has_ended: AtomicBool::new(false),
        }
    }

    /// Whether the subscription ended, so publishes that still wait for it must
    /// not be delivered.
    pub(super) fn has_ended(&self) -> bool {
        self.has_ended.load(Ordering::Relaxed)
    }

    pub(super) fn end(&self) {
        self.has_ended.store(true, Ordering::Relaxed);
    }
}

pub(super) struct NoticeSubscription {
    pub(super) pattern: fitz_core::runtime::matcher::Pattern,
    pub(super) pattern_route: Arc<str>,
    pub(super) target: Arc<NoticeDeliveryTarget>,
}

impl RoutedSubscription for NoticeSubscription {
    fn metric_domain() -> &'static str {
        "notice"
    }

    fn pattern(&self) -> &fitz_core::runtime::matcher::Pattern {
        &self.pattern
    }

    fn session_id(&self) -> u64 {
        self.target.subscriber.session_id
    }

    fn subscription_id(&self) -> u64 {
        self.target.subscription_id
    }
}

pub(super) fn usize_to_u64(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}
