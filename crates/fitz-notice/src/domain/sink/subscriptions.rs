//! Subscribe/unsubscribe message handling: mutation of the live subscription
//! index in response to a client request.

use super::{
    subscription_limit_error, Arc, NoticeDeliveryTarget, NoticeFamilyState, NoticeSubscriber,
    NoticeSubscription, Ordering, PublishOutcome,
};
use crate::control::admin::SubscriptionRecord;
use crate::domain::NoticeClientError;

impl NoticeFamilyState {
    /// Ends a subscription whose id never reached the client.
    pub(super) fn rollback_undeliverable_subscribe(
        &mut self,
        session_id: u64,
        response: &crate::domain::NoticeResponse,
    ) {
        if let crate::domain::NoticeResponse::SubscribeOk { subscription_id } = response {
            self.remove_subscription(session_id, *subscription_id);
        }
    }

    /// Returns the answer, and whether it announces a new subscription.
    pub(super) fn dispatch_notice_message(
        &mut self,
        notice_msg: crate::domain::protocol::NotificationMessage,
        trace_context: Option<&bytes::Bytes>,
    ) -> (crate::domain::NoticeResponse, bool) {
        use crate::domain::protocol::NotificationMessage;
        use crate::domain::NoticeResponse;

        match notice_msg {
            NotificationMessage::Publish(pub_msg) => {
                let outcome = self.publish_route_payload(
                    pub_msg.family_id,
                    &pub_msg.route,
                    &pub_msg.payload,
                    trace_context,
                );
                let response = match outcome {
                    PublishOutcome::NoSubscribers | PublishOutcome::Accepted => NoticeResponse::Ok,
                    PublishOutcome::Refused => NoticeResponse::Error(NoticeClientError::busy(
                        "too many notifications are waiting for delivery",
                    )),
                };
                (response, false)
            }
            NotificationMessage::Subscribe(sub_msg) => self.handle_subscribe_message(&sub_msg),
            NotificationMessage::Unsubscribe(unsub_msg) => {
                if self.remove_subscription(unsub_msg.session_id.0, unsub_msg.subscription_id) {
                    self.counter_add("fitz_notice_unsubscribes_total", 1);
                }
                (NoticeResponse::Ok, false)
            }
            NotificationMessage::UnsubscribeAll(unsub_all) => {
                let session_id = unsub_all.session_id.0;
                self.unsubscribe_all_for_session(session_id);
                tracing::debug!(
                    domain = "notice",
                    session = session_id,
                    "All subscriptions removed for session"
                );
                (NoticeResponse::Ok, false)
            }
            NotificationMessage::Deliver(_) => (NoticeResponse::Ok, false),
        }
    }

    fn handle_subscribe_message(
        &mut self,
        sub_msg: &crate::domain::protocol::SubscribeMessage,
    ) -> (crate::domain::NoticeResponse, bool) {
        if let Some(response) = self.try_reuse_existing(sub_msg) {
            return (response, false);
        }
        match Self::compile_pattern(sub_msg) {
            Ok(compiled) => self.allocate_and_insert(sub_msg, compiled),
            Err(response) => (response, false),
        }
    }

    fn compile_pattern(
        sub_msg: &crate::domain::protocol::SubscribeMessage,
    ) -> Result<fitz_core::runtime::matcher::Pattern, crate::domain::NoticeResponse> {
        fitz_core::runtime::DomainKind::Notice
            .descriptor()
            .compile_registration_pattern(sub_msg.pattern.as_str())
            .map_err(|error| {
                tracing::warn!(
                    domain = "notice",
                    session = sub_msg.session_id.0,
                    "Rejected invalid subscription pattern"
                );
                crate::domain::NoticeResponse::Error(
                    crate::domain::NoticeClientError::invalid_pattern(error),
                )
            })
    }

    fn try_reuse_existing(
        &mut self,
        sub_msg: &crate::domain::protocol::SubscribeMessage,
    ) -> Option<crate::domain::NoticeResponse> {
        let families = &self.families;
        let id = families.get(&sub_msg.family_id).and_then(|state| {
            state.find_existing_id(sub_msg.session_id.0, sub_msg.pattern.as_str())
        })?;
        tracing::debug!(
            domain = "notice",
            session = sub_msg.session_id.0,
            subscription_id = id,
            pattern = sub_msg.pattern.as_str(),
            "Notice subscription already exists (idempotent)"
        );
        Some(crate::domain::NoticeResponse::SubscribeOk {
            subscription_id: id,
        })
    }

    fn allocate_and_insert(
        &mut self,
        sub_msg: &crate::domain::protocol::SubscribeMessage,
        compiled: fitz_core::runtime::matcher::Pattern,
    ) -> (crate::domain::NoticeResponse, bool) {
        use crate::domain::NoticeResponse;

        let session_id = sub_msg.session_id.0;
        let session_subscription_count = self
            .families
            .values()
            .map(|state| state.subscription_count_for_session(session_id))
            .sum::<usize>();
        if let Some(error) = self.families.get(&sub_msg.family_id).and_then(|state| {
            subscription_limit_error(state, session_subscription_count, sub_msg, &compiled)
        }) {
            return (error, false);
        }
        let Ok(new_id) =
            self.next_sub_id
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                    current.checked_add(1)
                })
        else {
            return (
                NoticeResponse::Error(NoticeClientError::backend(
                    "subscription ID space exhausted",
                )),
                false,
            );
        };
        let pattern = sub_msg.pattern.as_str();
        let record =
            SubscriptionRecord::new(sub_msg.family_id.as_u64(), new_id, session_id, pattern);
        let subscription = NoticeSubscription {
            pattern: compiled,
            pattern_route: Arc::from(pattern),
            target: Arc::new(NoticeDeliveryTarget {
                subscription_id: new_id,
                subscriber: self.subscriber(sub_msg),
                record: Arc::new(record),
            }),
        };
        self.insert_subscription(sub_msg.family_id, subscription);

        tracing::debug!(
            domain = "notice",
            session = session_id,
            subscription_id = new_id,
            pattern,
            "Notice subscription added"
        );
        (
            NoticeResponse::SubscribeOk {
                subscription_id: new_id,
            },
            true,
        )
    }

    /// The session's shared delivery state, taken from its other subscriptions.
    fn subscriber(
        &self,
        sub_msg: &crate::domain::protocol::SubscribeMessage,
    ) -> Arc<NoticeSubscriber> {
        let session_id = sub_msg.session_id.0;
        self.families
            .values()
            .flat_map(|state| state.values_for_session(session_id))
            .map(|subscription| &subscription.target.subscriber)
            .find(|subscriber| subscriber.address == sub_msg.subscriber)
            .cloned()
            .unwrap_or_else(|| {
                Arc::new(NoticeSubscriber::new(
                    session_id,
                    sub_msg.subscriber.clone(),
                ))
            })
    }
}
