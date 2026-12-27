//! Public `NoticeDomain` API and family-runtime lifecycle management.

use super::{
    DeliveryError, Envelope, NoticeDomain, NoticeDomainCommand, NoticeDomainConfig,
    NoticeFamilyRuntime, NoticeFamilyState, NoticeMetrics, NOTICE_ACTOR_REPLY_TIMEOUT,
};
use fitz_core::runtime::routing::RouteFamily;
use std::sync::atomic::Ordering;
use std::sync::Arc;

impl NoticeDomain {
    pub fn new(
        router: Arc<fitz_core::runtime::Router>,
        admin_read_model: Arc<crate::control::admin::AdminReadModel>,
    ) -> Self {
        Self::new_with_families(
            router,
            admin_read_model,
            &[RouteFamily::new(1), RouteFamily::new(2)],
        )
    }

    pub fn new_with_families(
        router: Arc<fitz_core::runtime::Router>,
        admin_read_model: Arc<crate::control::admin::AdminReadModel>,
        families: &[RouteFamily],
    ) -> Self {
        let config = NoticeDomainConfig {
            next_sub_id: Arc::new(std::sync::atomic::AtomicU64::new(1)),
            router,
            admin_read_model,
            metrics: None,
            active: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            waiting_bytes: Arc::default(),
        };
        let family_families = families.to_vec();
        let family_runtime = Self::spawn_family_runtime(&config, &family_families);
        Self {
            config,
            family_runtime,
            family_families,
        }
    }

    fn spawn_family_runtime(
        config: &NoticeDomainConfig,
        families: &[RouteFamily],
    ) -> fitz_core::runtime::FamilyActorPoolRuntime<NoticeDomainCommand> {
        let pool = fitz_core::runtime::FamilyActorPool::new(families)
            .expect("validated Notice family actor pool configuration");
        let factory_config = config.clone();
        fitz_core::runtime::FamilyActorPoolRuntime::spawn_with_family_failed_metric(
            pool,
            config.active.clone(),
            move |family| NoticeFamilyState::new(family, &factory_config),
            |state, _family, _lane, command| {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    NoticeFamilyRuntime { core: state }.receive(command);
                }));
                if let Err(panic) = result {
                    state.activity.stop();
                    state.withdraw_failed_family();
                    // The pool keeps this state, so drop the subscriptions to
                    // stop counting them.
                    state.families.clear();
                    std::panic::resume_unwind(panic);
                }
            },
            crate::domain::metrics::METRIC_FAMILY_FAILED_CLOSED_TOTAL,
        )
    }

    fn try_send(
        &self,
        family: RouteFamily,
        lane: fitz_core::runtime::FamilyActorLane,
        command: NoticeDomainCommand,
    ) -> Result<(), DeliveryError> {
        self.family_runtime
            .try_enqueue(family, lane, command)
            .map_err(fitz_core::runtime::family_actor_enqueue_error_to_delivery_error)
    }

    fn rebuild_family_runtime(&mut self) {
        self.family_runtime.stop();
        self.family_runtime = Self::spawn_family_runtime(&self.config, &self.family_families);
    }

    #[must_use]
    pub fn with_metrics(
        mut self,
        collector: fitz_core::observability::metrics::MetricsCollector,
    ) -> Self {
        self.family_runtime.stop();
        self.config.metrics = Some(NoticeMetrics::new(collector));
        self.rebuild_family_runtime();
        self
    }

    pub fn stop(&self) {
        self.config.active.store(false, Ordering::Relaxed);
        self.family_runtime.stop();
    }

    #[cfg(test)]
    #[must_use]
    pub(super) fn is_active(&self) -> bool {
        self.config.active.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    #[must_use]
    pub(super) fn subscription_family_count(&self) -> usize {
        self.state_counts().0
    }

    #[cfg(test)]
    #[must_use]
    pub(super) fn route_stats_count(&self) -> usize {
        self.state_counts().1
    }

    #[cfg(test)]
    pub(super) fn is_actor_running(&self) -> bool {
        self.family_runtime.is_running()
    }

    #[cfg(test)]
    pub(super) fn is_family_running(&self, family: RouteFamily) -> bool {
        self.family_runtime.is_family_running(family)
    }

    /// Pool availability uses the existing aggregate flags without copying family health rows.
    pub fn has_usable_family(&self) -> bool {
        self.family_runtime.is_running()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn family_health_snapshot(
        &self,
    ) -> fitz_core::runtime::family_actor_pool::FamilyActorPoolHealthSnapshot {
        self.family_runtime.health_snapshot()
    }

    pub fn panic_actor_for_failpoint(&self) {
        for family in &self.family_families {
            self.panic_family_actor_for_failpoint(*family);
        }
    }

    pub fn panic_family_actor_for_failpoint(&self, family: RouteFamily) {
        let _ = self.try_send(
            family,
            fitz_core::runtime::FamilyActorLane::Control,
            NoticeDomainCommand::PanicForFailpoint,
        );
    }

    #[cfg(test)]
    pub(super) fn panic_family_for_tests(&self, family: RouteFamily) {
        self.try_send(
            family,
            fitz_core::runtime::FamilyActorLane::Control,
            NoticeDomainCommand::PanicForFailpoint,
        )
        .expect("enqueue Notice family panic");
    }

    #[cfg(test)]
    pub(super) fn stop_actor_for_tests(&self) {
        self.family_runtime.stop();
    }

    #[cfg(test)]
    pub(super) fn block_actor_for_tests(
        &self,
        entered: crossbeam_channel::Sender<()>,
        release: crossbeam_channel::Receiver<()>,
    ) {
        self.try_send(
            self.family_families[0],
            fitz_core::runtime::FamilyActorLane::Control,
            NoticeDomainCommand::BlockForTests(entered, release),
        )
        .expect("enqueue Notice family test block");
    }

    #[cfg(test)]
    fn state_counts(&self) -> (usize, usize) {
        let mut replies = Vec::with_capacity(self.family_families.len());
        for family in &self.family_families {
            let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
            self.try_send(
                *family,
                fitz_core::runtime::FamilyActorLane::Control,
                NoticeDomainCommand::ReadStateCounts(reply_tx),
            )
            .expect("enqueue Notice state-count query");
            replies.push(reply_rx);
        }
        replies.into_iter().fold((0, 0), |totals, reply| {
            let counts = reply
                .recv_timeout(NOTICE_ACTOR_REPLY_TIMEOUT)
                .expect("receive Notice state-count query");
            (totals.0 + counts.0, totals.1 + counts.1)
        })
    }

    /// Return the family-actor-owned live Notice subscription count.
    ///
    /// # Errors
    ///
    /// Returns the enqueue failure or `DeliveryError::Timeout` when the live
    /// family runtime does not reply before the bounded query deadline.
    #[cfg(any(test, feature = "test-support"))]
    pub fn subscription_count(&self) -> Result<usize, DeliveryError> {
        let mut replies = Vec::with_capacity(self.family_families.len());
        for family in &self.family_families {
            let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
            if let Err(error) = self.try_send(
                *family,
                fitz_core::runtime::FamilyActorLane::Control,
                NoticeDomainCommand::ReadSubscriptionCount(reply_tx),
            ) {
                tracing::warn!(domain = "notice", error = %error, "Notice subscription-count query enqueue failed");
                return Err(error);
            }
            replies.push(reply_rx);
        }

        replies.into_iter().try_fold(0_usize, |total, reply| {
            reply
                .recv_timeout(NOTICE_ACTOR_REPLY_TIMEOUT)
                .map(|count| total.saturating_add(count))
                .map_err(|_| DeliveryError::Timeout)
        })
    }

    /// Remove every Notice registration owned by one ephemeral session.
    ///
    /// # Errors
    ///
    /// Returns the enqueue failure or `DeliveryError::Timeout` when the live
    /// family runtime does not reply before the bounded cleanup deadline.
    #[cfg(test)]
    pub fn unsubscribe_all_for_session(&self, session_id: u64) -> Result<usize, DeliveryError> {
        let mut replies = Vec::with_capacity(self.family_families.len());
        for family in &self.family_families {
            let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
            if let Err(error) = self.try_send(
                *family,
                fitz_core::runtime::FamilyActorLane::Control,
                NoticeDomainCommand::UnsubscribeAllForSession(session_id, reply_tx),
            ) {
                tracing::warn!(
                    domain = "notice",
                    error = %error,
                    "Notice session cleanup command enqueue failed"
                );
                return Err(error);
            }
            replies.push(reply_rx);
        }

        replies.into_iter().try_fold(0_usize, |total, reply| {
            reply
                .recv_timeout(NOTICE_ACTOR_REPLY_TIMEOUT)
                .map(|count| total.saturating_add(count))
                .map_err(|_| DeliveryError::Timeout)
        })
    }

    pub(super) fn deliver_to_family(
        &self,
        envelope: Envelope,
        high_priority: bool,
    ) -> Result<(), DeliveryError> {
        let envelope = self.config.router.retain_session_work(envelope);
        let family = *envelope.destination().family();
        let lane = if high_priority {
            fitz_core::runtime::FamilyActorLane::Control
        } else {
            fitz_core::runtime::FamilyActorLane::Normal
        };
        if Self::can_accept_without_reply(&envelope) {
            let command = NoticeDomainCommand::DeliverAccepted(envelope);
            return self.try_send(family, lane, command);
        }

        let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
        let command = NoticeDomainCommand::Deliver(envelope, reply_tx);
        self.try_send(family, lane, command)?;

        reply_rx
            .recv_timeout(NOTICE_ACTOR_REPLY_TIMEOUT)
            .unwrap_or_else(|error| {
                Err(fitz_core::runtime::reply_wait::map_reply_wait_error(error))
            })
    }

    #[cfg(test)]
    pub(super) fn enqueue_cleanup_for_tests(
        &self,
        envelope: Envelope,
    ) -> Result<(), DeliveryError> {
        let family = *envelope.destination().family();
        self.try_send(
            family,
            fitz_core::runtime::FamilyActorLane::Control,
            NoticeDomainCommand::Deliver(envelope, crossbeam_channel::bounded(1).0),
        )
    }

    /// True when the sink accepts this envelope without waiting for an actor
    /// reply (PUBLISH without `ACK_REQUESTED`, and internal domain events);
    /// ingress uses it to decide whether delivery must be moved off the async
    /// worker.
    #[must_use]
    pub fn can_accept_without_reply(envelope: &Envelope) -> bool {
        if envelope
            .payload::<fitz_core::runtime::DomainPublishEvent>()
            .is_some()
        {
            return true;
        }

        envelope
            .payload::<crate::domain::NoticeClientRequest>()
            .is_some_and(|request| {
                let Ok(crate::domain::protocol::NotificationMessage::Publish(publish)) =
                    &request.message
                else {
                    return false;
                };
                !request.meta.ack_requested
                    && request.meta.route_family == *envelope.destination().family()
                    && envelope
                        .source()
                        .is_none_or(|source| *source.family() == request.meta.route_family)
                    && publish.family_id == request.meta.route_family
            })
    }
}
