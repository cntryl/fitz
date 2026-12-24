//! Telling subscribers and waiting workers about ready messages.
//!
//! `availability.rs` records where messages arrived. A request first sends the
//! NOTIFY frames, then its own reply, and then serves the workers that wait.
//! Arrivals caused by serving them stay for the next request or sweep, so one
//! request never loops here.

use super::availability::Arrival;
use super::model::QueueFamilyState;
use crate::domain::{QueueActorLiveCounts, QueueKey, QueueNotification};
#[cfg(test)]
use crate::wire::frame_context::FrameContext;
use fitz_core::runtime::routing::{Route, RouteAddress};
use fitz_core::runtime::Envelope;
use std::sync::Arc;
use std::time::Instant;

/// Limits for one step of the first notifications of a subscription, so that a
/// broad pattern neither holds up the family nor fills the client's inbox.
const INITIAL_SCAN_PER_STEP: usize = 1_024;
const INITIAL_NOTIFICATIONS_PER_STEP: usize = 64;
const INITIAL_STEPS_PER_SWEEP: usize = 8;

/// Progress of telling a new subscription about queues that are ready already.
pub(super) struct InitialNotifications {
    subscription_id: u64,
    after: Option<Arc<QueueKey>>,
}

/// Canonical route of a queue, written into a buffer that scans reuse.
pub(super) fn write_queue_route<'a>(buffer: &'a mut String, key: &QueueKey) -> &'a str {
    buffer.clear();
    for part in ["queue://", &key.realm, "/", &key.area, "/", &key.resource] {
        buffer.push_str(part);
    }
    buffer
}

pub(super) fn queue_route(key: &QueueKey) -> Route {
    let mut route = String::new();
    write_queue_route(&mut route, key);
    Route::new(route)
}

struct Subscriber {
    session_id: u64,
    subscription_id: u64,
    address: RouteAddress,
}

impl QueueFamilyState {
    /// Send NOTIFY for queues that had nothing ready before.
    pub(super) fn announce_arrivals(&mut self) {
        let mut arrivals = self.actor_registry.availability.take_arrivals();
        for arrival in &mut arrivals {
            if std::mem::take(&mut arrival.announce) {
                self.notify_subscribers(arrival);
            }
        }
        self.actor_registry.availability.keep_arrivals(arrivals);
    }

    /// Hand arrived messages to the workers that wait for them.
    pub(super) fn settle_arrivals(&mut self, now: Instant) {
        self.announce_arrivals();
        for arrival in self.actor_registry.availability.take_arrivals() {
            self.serve_waiting_reserves(&arrival.key, now);
        }
    }

    fn notify_subscribers(&self, arrival: &Arrival) {
        let route = queue_route(&arrival.key);
        let family = arrival.key.family;
        let mut subscribers = Vec::new();
        if let Some(state) = self.families.get(&family.as_u64()) {
            state.for_each_matching_route(family, route.as_str(), |subscription| {
                subscribers.push(Subscriber {
                    session_id: subscription.session_id,
                    subscription_id: subscription.subscription_id,
                    address: subscription.subscriber.clone(),
                });
            });
        }
        for subscriber in subscribers {
            if !self.send_notify(&subscriber, &route, arrival.counts) {
                fitz_core::observability::counter_inc(
                    crate::domain::metrics::METRIC_NOTIFY_DROPS_TOTAL,
                );
            }
        }
    }

    /// Returns whether the subscriber's inbox took the frame.
    fn send_notify(
        &self,
        subscriber: &Subscriber,
        route: &Route,
        counts: QueueActorLiveCounts,
    ) -> bool {
        let notification = QueueNotification {
            ready_messages: counts.ready as u64,
            delayed_messages: counts.delayed as u64,
            inflight_messages: counts.inflight as u64,
        };
        #[cfg(test)]
        let payload = FrameContext::new(
            subscriber.session_id,
            crate::wire::frame::ChannelId::Sub,
            crate::wire::message::MessageType::new(crate::wire::queue_codec::msg_type::NOTIFY),
            bytes::Bytes::from(crate::wire::queue_codec::encode_notify(
                subscriber.subscription_id,
                route,
                notification,
            )),
            *subscriber.address.family(),
        );
        #[cfg(not(test))]
        let payload = crate::domain::QueueClientNotification::new(
            subscriber.session_id,
            *subscriber.address.family(),
            subscriber.subscription_id,
            route.clone(),
            notification,
        );
        self.router
            .route(Envelope::new(subscriber.address.clone(), payload))
            .is_ok()
    }

    /// Tell a new subscription about the matching queues that are ready now,
    /// including those that are only stored.
    pub(super) fn begin_initial_notifications(&mut self, subscription_id: u64) {
        // Also drop those of removed subscriptions. Otherwise a client could
        // pile them up by subscribing and unsubscribing.
        let family = self.route_family.as_u64();
        let subscriptions = self.families.get(&family);
        self.initial_notifications.retain(|pending| {
            pending.subscription_id != subscription_id
                && subscriptions.is_some_and(|state| state.get(pending.subscription_id).is_some())
        });
        self.continue_initial_notifications(InitialNotifications {
            subscription_id,
            after: None,
        });
    }

    pub(super) fn continue_all_initial_notifications(&mut self) {
        for _ in 0..self
            .initial_notifications
            .len()
            .min(INITIAL_STEPS_PER_SWEEP)
        {
            if let Some(pending) = self.initial_notifications.pop_front() {
                self.continue_initial_notifications(pending);
            }
        }
    }

    fn continue_initial_notifications(&mut self, mut pending: InitialNotifications) {
        if !self.run_initial_notifications_step(&mut pending) {
            self.initial_notifications.push_back(pending);
        }
    }

    /// Returns whether the subscription has heard about every queue.
    fn run_initial_notifications_step(&self, pending: &mut InitialNotifications) -> bool {
        // UNSUBSCRIBE and disconnect end the scan by removing the subscription.
        let Some(subscription) = self
            .families
            .get(&self.route_family.as_u64())
            .and_then(|state| state.get(pending.subscription_id))
        else {
            return true;
        };
        let subscriber = Subscriber {
            session_id: subscription.session_id,
            subscription_id: subscription.subscription_id,
            address: subscription.subscriber.clone(),
        };
        let mut name = String::new();
        let mut last_scanned = None;
        let mut sent = 0;
        let ready = self
            .actor_registry
            .availability
            .ready_by_name(pending.after.as_deref());
        let mut finished = true;
        for (scanned, key) in ready.enumerate() {
            if scanned == INITIAL_SCAN_PER_STEP || sent == INITIAL_NOTIFICATIONS_PER_STEP {
                finished = false;
                break;
            }
            if subscription
                .pattern
                .matches_str(write_queue_route(&mut name, key))
            {
                let counts = self.actor_registry.counts_of(key);
                if !self.send_notify(&subscriber, &Route::new(name.as_str()), counts) {
                    // The inbox is full. Go on from here in the next sweep.
                    finished = false;
                    break;
                }
                sent += 1;
            }
            last_scanned = Some(key.clone());
        }
        if last_scanned.is_some() {
            pending.after = last_scanned;
        }
        finished
    }
}
