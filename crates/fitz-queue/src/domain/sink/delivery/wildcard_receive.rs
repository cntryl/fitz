//! RESERVE with a wildcard route.

use super::reserve::ReserveOutcome;
use super::QueueFamilyState;
use crate::domain::protocol::{
    RECEIVED_RESPONSE_HEADER_BYTES, RESERVED_MESSAGE_WIRE_OVERHEAD_BYTES,
    ROUTED_MESSAGE_WIRE_OVERHEAD_BYTES,
};
use crate::domain::sink::model::ReserveRequest;
use crate::domain::sink::wakeups::{queue_route, write_queue_route};
use crate::domain::{QueueKey, QueueResponse, RoutedReservedMessage};
use fitz_core::runtime::matcher::Pattern;

/// Queues one request may visit without getting a message from them. A queue
/// that only looks ready, because its messages expired, may have to be loaded,
/// and the whole family waits for that.
const MAX_FRUITLESS_VISITS: usize = 64;

struct RoutedBatch {
    messages: Vec<RoutedReservedMessage>,
    response_bytes_remaining: usize,
}

enum Visit {
    Continue,
    /// The answer has no more room, or storage refused a write after this queue
    /// gave messages.
    BatchIsFull,
    Failed(QueueResponse),
}

impl QueueFamilyState {
    /// Take messages from the ready queues that match, starting with the one
    /// that was served longest ago. Queues without ready messages cost nothing.
    pub(super) fn reserve_from_pattern(
        &mut self,
        pattern: &Pattern,
        request: &ReserveRequest,
    ) -> ReserveOutcome {
        if let Some(error) = self.reservation_book.inventory_error() {
            return QueueResponse::Error {
                message: format!("Queue inventory unavailable: {error}"),
            }
            .into();
        }
        if self.actor_registry.is_family_closed() {
            return QueueResponse::Unsettled.into();
        }

        let mut batch = self.new_routed_batch();
        let mut fruitless_visits = 0;
        let mut route = String::new();
        let mut turn = 0;
        let last_turn = self.actor_registry.availability.last_turn();
        while batch.messages.len() < request.batch_size {
            if fruitless_visits == MAX_FRUITLESS_VISITS {
                return ReserveOutcome {
                    scan_unfinished: batch.messages.is_empty(),
                    state_changed: true,
                    response: self.answer_with(batch),
                };
            }
            let next = self
                .actor_registry
                .availability
                .ready_in_turn(turn, last_turn)
                .find(|(_, key)| pattern.matches_str(write_queue_route(&mut route, key)))
                .map(|(turn, key)| (turn, key.clone()));
            let Some((next_turn, key)) = next else {
                break;
            };
            turn = next_turn;
            let taken_before = batch.messages.len();
            let visit = self.visit_queue(&key, request, &mut batch);
            let took_nothing = batch.messages.len() == taken_before;
            if matches!(visit, Visit::BatchIsFull) && took_nothing && !batch.messages.is_empty() {
                // The messages of other queues left no room, so this queue
                // keeps its turn and comes first next time.
                break;
            }
            self.actor_registry.availability.end_turn(&key);
            if took_nothing {
                self.actor_registry.announce_next_arrival(&key);
            }
            match visit {
                Visit::Continue => {}
                // Its next message only fits the answer to an exact route.
                Visit::BatchIsFull if batch.messages.is_empty() => continue,
                Visit::BatchIsFull => break,
                Visit::Failed(error) if batch.messages.is_empty() => {
                    let outcome = ReserveOutcome::from(error);
                    return ReserveOutcome {
                        scan_unfinished: outcome.was_refused()
                            && self.has_untried_queue(pattern, turn, last_turn),
                        ..outcome
                    };
                }
                Visit::Failed(error) => {
                    tracing::warn!(
                        domain = "queue",
                        queue = ?key,
                        error = ?error,
                        "Wildcard reserve returned a partial batch after a queue error"
                    );
                    break;
                }
            }
            if took_nothing {
                fruitless_visits += 1;
            }
        }
        let state_changed = fruitless_visits > 0 || !batch.messages.is_empty();
        let response = if batch.messages.is_empty() {
            self.empty_reserve_response(&request.selector)
        } else {
            self.answer_with(batch)
        };
        ReserveOutcome {
            scan_unfinished: false,
            state_changed,
            response,
        }
    }

    /// Whether a queue that matches comes after `turn`. One that storage has
    /// refused just now does not count: it reports its messages again by itself.
    fn has_untried_queue(&self, pattern: &Pattern, turn: u64, last_turn: u64) -> bool {
        let mut route = String::new();
        self.actor_registry
            .availability
            .ready_in_turn(turn, last_turn)
            .any(|(_, key)| {
                pattern.matches_str(write_queue_route(&mut route, key))
                    && !self.actor_registry.is_rechecking(key)
            })
    }

    /// Storage can have held up the queues that came last, while the leases from
    /// the first ones went on, so those start again.
    fn answer_with(&mut self, batch: RoutedBatch) -> QueueResponse {
        let queues = batch
            .messages
            .chunk_by(|left, right| left.route == right.route);
        for taken in queues {
            let key = QueueKey::from_route(self.route_family, &taken[0].route);
            if let Some(mut warm) = key.and_then(|key| self.actor_registry.get_mut(&key)) {
                let messages = taken.iter().map(|routed| &routed.message);
                warm.actor.restart_late_leases(messages);
            }
        }
        batch.into_response()
    }

    /// Answer a waiting wildcard RESERVE from the queue that got a message.
    pub(super) fn reserve_routed_from_queue(
        &mut self,
        key: &QueueKey,
        request: &ReserveRequest,
    ) -> QueueResponse {
        let mut batch = self.new_routed_batch();
        match self.visit_queue(key, request, &mut batch) {
            Visit::Continue | Visit::BatchIsFull => batch.into_response(),
            Visit::Failed(error) => error,
        }
    }

    fn new_routed_batch(&self) -> RoutedBatch {
        RoutedBatch {
            messages: Vec::new(),
            response_bytes_remaining: self.response_payload_limit - RECEIVED_RESPONSE_HEADER_BYTES,
        }
    }

    fn visit_queue(
        &mut self,
        key: &QueueKey,
        request: &ReserveRequest,
        batch: &mut RoutedBatch,
    ) -> Visit {
        let route = queue_route(key);
        let message_wire_overhead_bytes = RESERVED_MESSAGE_WIRE_OVERHEAD_BYTES
            .saturating_add(ROUTED_MESSAGE_WIRE_OVERHEAD_BYTES)
            .saturating_add(route.as_str().len());
        let wanted = request.batch_size - batch.messages.len();
        let mut must_stop = false;
        let response = self.with_actor_for_operation(key, |actor| {
            let (response, stop) = actor.handle_receive_for_session_with_wire_budget(
                request.session_id,
                request.inflight_seconds,
                Some(wanted),
                &mut batch.response_bytes_remaining,
                message_wire_overhead_bytes,
            );
            must_stop = stop;
            response
        });
        let messages = match response {
            QueueResponse::Received { messages } => messages,
            // Storage may be stuck, and then each further queue would hold up
            // the family for as long as this one.
            error => return Visit::Failed(error),
        };
        batch
            .messages
            .extend(messages.into_iter().map(|message| RoutedReservedMessage {
                route: route.clone(),
                message,
            }));
        if must_stop {
            Visit::BatchIsFull
        } else {
            Visit::Continue
        }
    }
}

impl RoutedBatch {
    fn into_response(self) -> QueueResponse {
        QueueResponse::ReceivedRouted {
            messages: self.messages,
        }
    }
}
