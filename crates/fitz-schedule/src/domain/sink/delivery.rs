//! Due-schedule fan-out: claiming due fires, delivering them to live
//! subscribers or the durable pending-fire path, and acknowledging delivery.

use super::delivery_strategy::RoundRobinCursor;
use super::model::{
    PendingFireKey, PendingFireState, PendingFireStates, ScheduleDomainCommand,
    ScheduleDomainRuntime, ScheduleRunNowError, ScheduleRunNowOutcome, ScheduleRunNowResult,
    EXECUTIONS_WINDOW_MS, FULL_RECIPIENT_PACED_SCANS,
};
#[cfg(test)]
use crate::wire::frame_context::FrameContext;
use fitz_core::runtime::{DeliveryError, Envelope, FamilyActorLane, RouteError};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

type PendingAckRetryMap = HashMap<fitz_core::runtime::routing::RouteFamily, Vec<PendingFireKey>>;

type LivePublishCandidate = (
    fitz_core::runtime::routing::RouteFamily,
    u64,
    Arc<str>,
    crate::domain::ScheduleDeliveryMode,
    bytes::Bytes,
);

#[derive(Default)]
struct DueScanPlan {
    live_publish_candidates: Vec<LivePublishCandidate>,
    ack_retry_candidates: PendingAckRetryMap,
    /// The scan claimed as much as it may, so more occurrences may be due.
    due_backlog: bool,
    /// Nothing is due any more. Not so after a failed claim.
    burst_ended: bool,
}

impl ScheduleDomainRuntime<'_> {
    pub(super) fn scan_due_schedules(&mut self) {
        let DueScanPlan {
            live_publish_candidates,
            mut ack_retry_candidates,
            due_backlog,
            burst_ended,
        } = self.claim_due();
        self.deliver_claims(live_publish_candidates, &mut ack_retry_candidates);
        let acknowledged = self.acknowledge_delivered(ack_retry_candidates);
        self.schedule_admin_snapshot(false);
        // After a failed commit, or for a while after a recipient was full, leave
        // the burst to the timer so a struggling store or subscriber is not
        // hammered.
        let recipient_was_full = std::mem::take(&mut self.core.recipient_full);
        self.core.timer_paced_scans = if burst_ended {
            0
        } else if recipient_was_full {
            FULL_RECIPIENT_PACED_SCANS
        } else {
            self.core.timer_paced_scans.saturating_sub(1)
        };
        if due_backlog && acknowledged && self.core.timer_paced_scans == 0 {
            self.queue_follow_up_scan();
        }
    }

    /// Continue a due burst without waiting for the next timer tick. The normal
    /// lane gives every client request already waiting its turn first.
    fn queue_follow_up_scan(&mut self) {
        if !self.core.follow_up_scan_queued {
            // If the lane is full, the next timer tick continues the burst.
            self.core.follow_up_scan_queued = self
                .core
                .ingress
                .try_enqueue(
                    self.core.route_family,
                    FamilyActorLane::Normal,
                    ScheduleDomainCommand::ContinueDueScan,
                )
                .is_ok();
        }
    }

    pub(super) fn force_due_scan_for_tests(&mut self, ready_count: usize) {
        {
            let actor = &mut self.core.actor;
            if let Some(actor) = actor.as_mut() {
                actor.bench_prepare_scan(ready_count);
            }
        }

        self.scan_due_schedules();
        self.schedule_admin_snapshot(true);
    }

    fn claim_due(&mut self) -> DueScanPlan {
        let mut plan = DueScanPlan::default();
        let actor = &mut self.core.actor;
        let pending_ack_retries = &mut self.core.pending_ack_retries;

        if let Some(actor) = actor.as_mut() {
            if actor.reconcile_unknown_commit().is_err() {
                return plan;
            }
            let before = actor.unknown_commit_generation();
            let claimed = actor.claim_due_fires().len();
            if actor.unknown_commit_generation() != before {
                self.core.activity.interrupt();
            }
            if claimed > 0 {
                self.core.activity.record(claimed as u64, 0);
            }
            if actor.reload_failed() {
                return plan;
            }
            plan.due_backlog = actor.has_due_backlog();
            plan.burst_ended = !actor.has_due_schedule();

            Self::collect_family_pending_fires(
                self.core.route_family,
                actor,
                pending_ack_retries,
                &mut plan.live_publish_candidates,
                &mut plan.ack_retry_candidates,
            );
        }

        plan
    }

    fn collect_family_pending_fires(
        family: fitz_core::runtime::routing::RouteFamily,
        actor: &crate::domain::ScheduleActor,
        pending_ack_retries: &mut HashMap<u64, PendingFireStates>,
        live_publish_candidates: &mut Vec<LivePublishCandidate>,
        ack_retry_candidates: &mut PendingAckRetryMap,
    ) {
        let family_id = family.as_u64();
        let pending_fires = actor.pending_claimed_occurrences_for_publish();
        let mut pending_keys = HashSet::with_capacity(pending_fires.len());
        let remove_retry_entry = {
            let tracked_retries = pending_ack_retries.entry(family_id).or_default();
            for pending_fire in pending_fires {
                let pending_key = (pending_fire.fire_ms, pending_fire.route.clone());
                pending_keys.insert(pending_key.clone());

                match tracked_retries
                    .entry(pending_key.clone())
                    .or_insert(PendingFireState::Claimed)
                {
                    PendingFireState::HandedOff => {
                        ack_retry_candidates
                            .entry(family)
                            .or_default()
                            .push(pending_key);
                        continue;
                    }
                    PendingFireState::Acknowledged => continue,
                    PendingFireState::Claimed => {}
                }

                live_publish_candidates.push((
                    family,
                    pending_fire.fire_ms,
                    pending_fire.route,
                    pending_fire.delivery_mode,
                    pending_fire.payload,
                ));
            }

            tracked_retries.retain(|pending_key, _| pending_keys.contains(pending_key));
            tracked_retries.is_empty()
        };

        if remove_retry_entry {
            pending_ack_retries.remove(&family_id);
        }
    }

    fn deliver_claims(
        &mut self,
        live_publish_candidates: Vec<LivePublishCandidate>,
        ack_retry_candidates: &mut PendingAckRetryMap,
    ) -> bool {
        let mut had_live_handoffs = false;

        for (family, fire_ms, route, delivery_mode, payload) in live_publish_candidates {
            let handoffs =
                self.handle_schedule_publish_with_counts(family, &route, delivery_mode, &payload);
            had_live_handoffs |= handoffs.accepted_handoffs > 0;
            ack_retry_candidates
                .entry(family)
                .or_default()
                .push((fire_ms, route));
        }

        had_live_handoffs
    }

    fn acknowledge_delivered(&mut self, ack_retry_candidates: PendingAckRetryMap) -> bool {
        let mut acknowledged_handoffs = false;

        if ack_retry_candidates.is_empty() {
            return false;
        }

        let mut actor = self.core.actor.take();
        let mut pending_ack_retries = std::mem::take(&mut self.core.pending_ack_retries);
        for (family, ack_candidates) in ack_retry_candidates {
            if family == self.core.route_family {
                let Some(actor) = actor.as_mut() else {
                    continue;
                };
                acknowledged_handoffs |= self.acknowledge_family_pending_fire_claims(
                    family,
                    actor,
                    &ack_candidates,
                    &mut pending_ack_retries,
                );
            }
        }
        self.core.actor = actor;
        self.core.pending_ack_retries = pending_ack_retries;

        acknowledged_handoffs
    }

    fn acknowledge_family_pending_fire_claims(
        &mut self,
        family: fitz_core::runtime::routing::RouteFamily,
        actor: &mut crate::domain::ScheduleActor,
        ack_candidates: &[PendingFireKey],
        pending_ack_retries: &mut HashMap<u64, PendingFireStates>,
    ) -> bool {
        let family_id = family.as_u64();
        let tracked = pending_ack_retries.entry(family_id).or_default();
        for pending_key in ack_candidates {
            tracked.insert(pending_key.clone(), PendingFireState::HandedOff);
        }
        let ack_batch = &ack_candidates[..ack_candidates
            .len()
            .min(crate::domain::actor::MAX_PENDING_FIRE_ACKS_PER_SCAN)];
        let before = actor.unknown_commit_generation();
        match actor.ack_pending_fire_claims(ack_batch) {
            Ok((acked, acknowledged_at_ms)) if acked > 0 => {
                self.core.activity.record(0, acked as u64);
                for pending_key in ack_batch {
                    tracked.insert(pending_key.clone(), PendingFireState::Acknowledged);
                }
                Self::clear_ack_retry_candidates(family_id, ack_batch, pending_ack_retries);
                self.record_recent_acknowledgements(acked, acknowledged_at_ms);
                true
            }
            Ok(_) => {
                Self::clear_ack_retry_candidates(family_id, ack_candidates, pending_ack_retries);
                false
            }
            Err(error) => {
                if actor.unknown_commit_generation() != before {
                    self.core.activity.interrupt();
                }
                self.core.ack_failures = self.core.ack_failures.saturating_add(1);
                tracing::warn!(
                    route_family = family.as_u64(),
                    error = %error,
                    "Failed to acknowledge pending schedule fires"
                );
                false
            }
        }
    }

    fn clear_ack_retry_candidates(
        family_id: u64,
        ack_candidates: &[PendingFireKey],
        pending_ack_retries: &mut HashMap<u64, PendingFireStates>,
    ) {
        let remove_retry_entry =
            if let Some(tracked_retries) = pending_ack_retries.get_mut(&family_id) {
                for pending_key in ack_candidates {
                    tracked_retries.remove(pending_key);
                }
                tracked_retries.is_empty()
            } else {
                false
            };
        if remove_retry_entry {
            pending_ack_retries.remove(&family_id);
        }
    }

    fn record_recent_acknowledgements(&mut self, acked: usize, acknowledged_at_ms: u64) {
        let deque = &mut self.core.recent_acknowledgement_ms;
        let cutoff = acknowledged_at_ms.saturating_sub(EXECUTIONS_WINDOW_MS);
        while deque.front().copied().is_some_and(|t| t < cutoff) {
            deque.pop_front();
        }
        for _ in 0..acked {
            deque.push_back(acknowledged_at_ms);
        }
    }

    pub(super) fn route_live_notify(
        router: &fitz_core::runtime::Router,
        session_id: u64,
        subscription_id: u64,
        subscriber: &fitz_core::runtime::routing::RouteAddress,
        route: &str,
        payload: &bytes::Bytes,
    ) -> Result<(), RouteError> {
        #[cfg(test)]
        let notify_payload =
            crate::wire::schedule_codec::encode_notify(subscription_id, route, payload.as_ref());

        #[cfg(test)]
        let notify_ctx = FrameContext::new(
            session_id,
            crate::wire::frame::ChannelId::Sub,
            crate::wire::message::MessageType::new(705),
            bytes::Bytes::from(notify_payload),
            *subscriber.family(),
        );

        #[cfg(test)]
        let notify_envelope = Envelope::new(subscriber.clone(), notify_ctx);

        #[cfg(not(test))]
        let notify_envelope = Envelope::new(
            subscriber.clone(),
            crate::domain::ScheduleClientNotification::new(
                session_id,
                *subscriber.family(),
                subscription_id,
                route.to_string(),
                payload.clone(),
            ),
        );

        // Subscriber notify routing is best-effort and must not redefine the
        // schedule domain's durable acknowledgement boundary.
        router.route(notify_envelope)
    }

    pub(super) fn handle_schedule_publish(
        &mut self,
        family: fitz_core::runtime::routing::RouteFamily,
        route: &str,
        delivery_mode: crate::domain::ScheduleDeliveryMode,
        payload: &bytes::Bytes,
    ) -> bool {
        self.handle_schedule_publish_with_counts(family, route, delivery_mode, payload)
            .accepted_handoffs
            > 0
    }

    fn handle_schedule_publish_with_counts(
        &mut self,
        family: fitz_core::runtime::routing::RouteFamily,
        route: &str,
        delivery_mode: crate::domain::ScheduleDeliveryMode,
        payload: &bytes::Bytes,
    ) -> ScheduleRunNowResult {
        debug_assert_eq!(family, self.core.route_family);
        let router = self.core.router.clone();
        let state = &mut self.core.subscriptions;
        if state.is_empty() {
            return ScheduleRunNowResult {
                delivery_mode,
                matched_subscriptions: 0,
                attempted_handoffs: 0,
                accepted_handoffs: 0,
                outcome: ScheduleRunNowOutcome::NoLiveSubscriptions,
            };
        }
        let mut subscription_ids = state.matching_ids(family, route);
        subscription_ids.sort_unstable();
        if subscription_ids.is_empty() {
            return ScheduleRunNowResult {
                delivery_mode,
                matched_subscriptions: 0,
                attempted_handoffs: 0,
                accepted_handoffs: 0,
                outcome: ScheduleRunNowOutcome::NoLiveSubscriptions,
            };
        }

        let mut cursor = match delivery_mode {
            crate::domain::ScheduleDeliveryMode::Broadcast => None,
            crate::domain::ScheduleDeliveryMode::Single => Some(
                state
                    .round_robin_cursors
                    .entry(route.to_string())
                    .or_insert_with(|| RoundRobinCursor::for_new_route(route, &subscription_ids)),
            ),
        };
        let recipients = match cursor.as_mut() {
            Some(cursor) => cursor.next_turns(&subscription_ids),
            None => subscription_ids,
        };
        let mut accepted_handoffs = 0;
        let mut attempted_handoffs = 0;
        for (index, subscription_id) in recipients.iter().enumerate() {
            let Some(subscription) = state.subscriptions.get(*subscription_id) else {
                continue;
            };
            attempted_handoffs += 1;
            let handoff = Self::route_live_notify(
                &router,
                subscription.session_id,
                subscription.subscription_id,
                &subscription.subscriber,
                route,
                payload,
            );
            // A recipient that is gone reports another error and slows nothing.
            self.core.recipient_full |= matches!(
                handoff,
                Err(RouteError::DeliveryFailed(
                    _,
                    DeliveryError::MailboxFull { .. }
                ))
            );
            let accepted = handoff.is_ok();
            accepted_handoffs += usize::from(accepted);
            if let Some(cursor) = cursor.as_mut().filter(|_| accepted) {
                cursor.move_to_back(&recipients[..=index]);
                return ScheduleRunNowResult {
                    delivery_mode,
                    matched_subscriptions: recipients.len(),
                    attempted_handoffs,
                    accepted_handoffs,
                    outcome: ScheduleRunNowOutcome::HandoffAccepted,
                };
            }
        }
        if let Some(cursor) = cursor {
            cursor.move_to_back(&recipients[..1]);
        }
        if attempted_handoffs > 0 && accepted_handoffs == 0 {
            self.core.live_publish_failures = self.core.live_publish_failures.saturating_add(1);
        }
        ScheduleRunNowResult {
            delivery_mode,
            matched_subscriptions: recipients.len(),
            attempted_handoffs,
            accepted_handoffs,
            outcome: if accepted_handoffs > 0 {
                ScheduleRunNowOutcome::HandoffAccepted
            } else {
                ScheduleRunNowOutcome::NoHandoffAccepted
            },
        }
    }

    pub(super) fn handle_domain_publish(&mut self, event: &fitz_core::runtime::DomainPublishEvent) {
        self.handle_schedule_publish(
            event.family_id,
            event.route.as_str(),
            crate::domain::ScheduleDeliveryMode::Broadcast,
            &event.payload,
        );
    }

    /// `Ok(None)` means the family has no such definition. A family that cannot
    /// reload after an unknown commit outcome cannot tell, so it is an error.
    pub(super) fn run_now(
        &mut self,
        route: &str,
    ) -> Result<Option<ScheduleRunNowResult>, ScheduleRunNowError> {
        let Some(actor) = self.core.actor.as_mut() else {
            return Ok(None);
        };
        actor
            .reconcile_unknown_commit()
            .map_err(ScheduleRunNowError::StorageUnavailable)?;
        let Some((delivery_mode, payload)) = self
            .core
            .actor
            .as_ref()
            .and_then(|actor| actor.run_now_definition(route))
        else {
            return Ok(None);
        };
        let result = self.handle_schedule_publish_with_counts(
            self.core.route_family,
            route,
            delivery_mode,
            &payload,
        );
        fitz_core::observability::counter_inc(
            crate::domain::metrics::METRIC_RUN_NOW_PROCESSED_TOTAL,
        );
        if result.accepted_handoffs > 0 {
            fitz_core::observability::counter_add(
                crate::domain::metrics::METRIC_RUN_NOW_ACCEPTED_HANDOFFS_TOTAL,
                u64::try_from(result.accepted_handoffs).unwrap_or(u64::MAX),
            );
        } else {
            fitz_core::observability::counter_inc(
                crate::domain::metrics::METRIC_RUN_NOW_ZERO_ACCEPT_TOTAL,
            );
        }
        Ok(Some(result))
    }
}
