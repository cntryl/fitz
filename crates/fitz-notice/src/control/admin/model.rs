use super::activity::PublishActivity;
use super::rows::Row;
use fitz_core::runtime::utc::rfc3339;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Instant;
use time::UtcDateTime;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NoticeSubscription {
    pub route_family: u64,
    pub subscription_id: u64,
    pub session_id: String,
    pub realm: String,
    pub pattern: String,
    pub created_at: String,
    pub notifications_received: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NoticeRouteInfo {
    pub route_family: u64,
    pub route: String,
    pub subscribers: usize,
    pub publishes_total: u64,
    pub publishes_per_minute: f64,
}

impl NoticeSubscription {
    #[must_use]
    pub fn snapshot(
        route_family: u64,
        subscription_id: u64,
        session_id: u64,
        realm: &str,
        pattern: String,
        created_at: &str,
    ) -> Self {
        Self {
            route_family,
            subscription_id,
            session_id: session_id.to_string(),
            realm: realm.to_string(),
            pattern,
            created_at: created_at.to_string(),
            notifications_received: 0,
        }
    }
}

impl NoticeRouteInfo {
    #[must_use]
    pub fn snapshot(route_family: u64, route: String, subscribers: usize) -> Self {
        Self {
            route_family,
            route,
            subscribers,
            publishes_total: 0,
            publishes_per_minute: 0.0,
        }
    }
}

/// One live subscription, shared by its family, the delivery worker and the
/// admin views.
pub(crate) struct SubscriptionRecord {
    /// As it was created.
    info: NoticeSubscription,
    received: AtomicU64,
}

impl SubscriptionRecord {
    /// Records a subscription created now.
    pub(crate) fn new(
        route_family: u64,
        subscription_id: u64,
        session_id: u64,
        pattern: &str,
    ) -> Self {
        Self::from(NoticeSubscription::snapshot(
            route_family,
            subscription_id,
            session_id,
            realm_of(pattern),
            pattern.to_owned(),
            &rfc3339(UtcDateTime::now()),
        ))
    }

    /// Counts a notification that the subscriber's session accepted.
    pub(crate) fn count_received(&self) {
        self.received.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn realm(&self) -> &str {
        &self.info.realm
    }

    pub(super) fn to_info(&self) -> NoticeSubscription {
        let mut info = self.info.clone();
        info.notifications_received += self.received.load(Ordering::Relaxed);
        info
    }
}

impl From<NoticeSubscription> for SubscriptionRecord {
    fn from(info: NoticeSubscription) -> Self {
        Self {
            info,
            received: AtomicU64::new(0),
        }
    }
}

impl Row for SubscriptionRecord {
    type Key = u64;

    fn family(&self) -> u64 {
        self.info.route_family
    }

    fn key(&self) -> u64 {
        self.info.subscription_id
    }

    fn pattern(&self) -> &str {
        &self.info.pattern
    }
}

/// One pattern with live subscribers, shared by its family and the admin views.
pub(crate) struct RouteRecord {
    /// As it was created.
    info: NoticeRouteInfo,
    subscribers: AtomicUsize,
    activity: Mutex<PublishActivity>,
}

impl RouteRecord {
    pub(crate) fn new(route_family: u64, pattern: &str) -> Self {
        Self::from(NoticeRouteInfo::snapshot(
            route_family,
            pattern.to_owned(),
            0,
        ))
    }

    pub(crate) fn add_subscriber(&self) {
        self.subscribers.fetch_add(1, Ordering::Relaxed);
    }

    /// Returns whether that was the last one.
    pub(crate) fn remove_subscriber(&self) -> bool {
        self.subscribers.fetch_sub(1, Ordering::Relaxed) == 1
    }

    pub(crate) fn record_publish(&self, now: Instant) {
        self.activity.lock().record_publish(now);
    }

    pub(super) fn to_info(&self) -> NoticeRouteInfo {
        let mut info = self.info.clone();
        info.subscribers = self.subscribers.load(Ordering::Relaxed);
        let mut activity = self.activity.lock();
        info.publishes_total += activity.publishes_total();
        info.publishes_per_minute += activity.publishes_per_minute(Instant::now());
        info
    }
}

impl From<NoticeRouteInfo> for RouteRecord {
    fn from(info: NoticeRouteInfo) -> Self {
        Self {
            subscribers: AtomicUsize::new(info.subscribers),
            activity: Mutex::new(PublishActivity::new()),
            info,
        }
    }
}

impl Row for RouteRecord {
    type Key = String;

    fn family(&self) -> u64 {
        self.info.route_family
    }

    fn key(&self) -> String {
        self.info.route.clone()
    }

    fn pattern(&self) -> &str {
        &self.info.route
    }
}

pub(super) fn realm_of(pattern: &str) -> &str {
    let path = pattern.split_once("://").map_or(pattern, |(_, path)| path);
    path.split('/')
        .find(|segment| !segment.is_empty())
        .unwrap_or_default()
}
