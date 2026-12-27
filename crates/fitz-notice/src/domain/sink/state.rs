//! Family-owned Notice state.

use super::backlog::NoticeBacklog;
use super::delivery_worker::NoticeDeliveryWorker;
use super::{NoticeDomainCommand, NoticeMetrics, NoticeSubscription, RoutedSubscriptionSet};
use crate::control::admin::RouteRecord;
use fitz_core::runtime::routing::RouteFamily;
use fitz_core::runtime::{CleanedUpSessions, Router};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize};
use std::sync::Arc;

#[derive(Clone)]
pub(super) struct NoticeDomainConfig {
    pub(super) next_sub_id: Arc<AtomicU64>,
    pub(super) router: Arc<Router>,
    pub(super) admin_read_model: Arc<crate::control::admin::AdminReadModel>,
    pub(super) metrics: Option<NoticeMetrics>,
    pub(super) active: Arc<AtomicBool>,
    /// What the publishes of all families that wait for delivery hold.
    pub(super) waiting_bytes: Arc<AtomicUsize>,
}

/// Mutable Notice state owned exclusively by one family worker.
pub(super) struct NoticeFamilyState {
    pub(super) activity: fitz_core::observability::activity::Writer,
    pub(super) family: RouteFamily,
    pub(super) families: HashMap<RouteFamily, RoutedSubscriptionSet<NoticeSubscription>>,
    /// Every pattern with a live subscriber.
    pub(super) routes: HashMap<Arc<str>, Arc<RouteRecord>>,
    pub(super) next_sub_id: Arc<AtomicU64>,
    pub(super) router: Arc<Router>,
    pub(super) admin_read_model: Arc<crate::control::admin::AdminReadModel>,
    pub(super) metrics: Option<NoticeMetrics>,
    pub(super) active: Arc<AtomicBool>,
    pub(super) cleaned_up_sessions: CleanedUpSessions,
    pub(super) backlog: Arc<NoticeBacklog>,
    /// Started by the first publish that matches a subscriber.
    pub(super) delivery_worker: Option<NoticeDeliveryWorker>,
}

impl NoticeFamilyState {
    pub(super) fn new(family: RouteFamily, config: &NoticeDomainConfig) -> Self {
        Self {
            activity: config.admin_read_model.activity.register(family),
            family,
            families: HashMap::new(),
            routes: HashMap::with_capacity(64),
            next_sub_id: config.next_sub_id.clone(),
            router: config.router.clone(),
            admin_read_model: config.admin_read_model.clone(),
            metrics: config.metrics.clone(),
            active: config.active.clone(),
            cleaned_up_sessions: CleanedUpSessions::new(
                fitz_core::domains::DOMAIN_ACTOR_MAILBOX_CAPACITY,
            ),
            backlog: NoticeBacklog::new(config.waiting_bytes.clone()),
            delivery_worker: None,
        }
    }
}

pub struct NoticeDomain {
    pub(super) config: NoticeDomainConfig,
    pub(super) family_runtime: fitz_core::runtime::FamilyActorPoolRuntime<NoticeDomainCommand>,
    pub(super) family_families: Vec<RouteFamily>,
}
