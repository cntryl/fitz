//! One RESERVE request: which queues it names, its answer, and its parking.

use super::{QueueFamilyState, QueueOpKind};
use crate::domain::protocol::{
    RECEIVED_RESPONSE_HEADER_BYTES, RESERVED_MESSAGE_WIRE_OVERHEAD_BYTES,
};
use crate::domain::sink::model::{
    PendingQueueReserve, ReserveRequest, ReserveRetry, ReserveSelector, QUEUE_DUE_BATCH_SIZE,
};
use crate::domain::sink::wakeups::queue_route;
use crate::domain::{QueueActor, QueueKey, QueueResponse};
use fitz_core::runtime::routing::{Route, RouteFamily};
use fitz_core::runtime::{ClientFrameMeta, Envelope};
use std::time::{Duration, Instant};

/// How long a RESERVE without a wait may take to look through its queues.
const SCAN_TIME_LIMIT: Duration = Duration::from_secs(5);

pub(in crate::domain::sink) struct ReserveOutcome {
    pub(in crate::domain::sink) response: QueueResponse,
    /// The wildcard scan stopped without a message before it had looked at all
    /// of its queues.
    pub(super) scan_unfinished: bool,
    pub(super) state_changed: bool,
}

impl ReserveOutcome {
    pub(super) fn is_empty(&self) -> bool {
        match &self.response {
            QueueResponse::Received { messages } => messages.is_empty(),
            QueueResponse::ReceivedRouted { messages } => messages.is_empty(),
            _ => self.was_refused(),
        }
    }

    /// Storage did not let the request look for messages, so there may be some:
    /// it has not settled an earlier write, or refused to move the first one to
    /// the dead letters.
    pub(super) fn was_refused(&self) -> bool {
        matches!(
            self.response,
            QueueResponse::Unsettled | QueueResponse::Busy
        )
    }

    pub(super) fn retry_state(&self) -> ReserveRetry {
        if self.was_refused() {
            ReserveRetry::Paused
        } else {
            ReserveRetry::Ready
        }
    }

    /// Whether a request without a wait has to go on in the next sweep. It does
    /// not after a refusal, because each one can take 30 seconds.
    pub(super) fn continues_without_wait(&self) -> bool {
        self.scan_unfinished && self.is_empty() && !self.was_refused()
    }
}

impl From<QueueResponse> for ReserveOutcome {
    fn from(response: QueueResponse) -> Self {
        Self {
            response,
            scan_unfinished: false,
            state_changed: true,
        }
    }
}

impl ReserveSelector {
    pub(in crate::domain::sink) fn from_route(
        family: RouteFamily,
        route: &Route,
    ) -> Result<Self, QueueResponse> {
        if let Some(key) = QueueKey::from_route(family, route) {
            return Ok(Self::Queue(key));
        }
        let invalid_route = || QueueResponse::BadRequest {
            reason: format!("invalid queue route: {}", route.as_str()),
        };
        if !route.as_str().contains('*') {
            return Err(invalid_route());
        }
        let pattern = fitz_core::runtime::DomainKind::Queue
            .descriptor()
            .compile_registration_pattern(route.as_str())
            .map_err(|reason| QueueResponse::BadRequest { reason })?;
        if !pattern.is_wildcard() {
            return Err(invalid_route());
        }
        Ok(Self::Pattern(pattern))
    }

    pub(super) fn matches(&self, key: &QueueKey, route: &Route) -> bool {
        match self {
            Self::Queue(selected) => selected == key,
            Self::Pattern(pattern) => pattern.matches(route),
        }
    }

    pub(super) fn empty_response(&self) -> QueueResponse {
        match self {
            Self::Queue(_) => QueueResponse::Received {
                messages: Vec::new(),
            },
            Self::Pattern(_) => QueueResponse::ReceivedRouted {
                messages: Vec::new(),
            },
        }
    }
}

impl QueueFamilyState {
    /// Answer a RESERVE, or keep it until messages arrive when it may wait.
    ///
    /// A wildcard scan that stopped at its limit is kept in any case: workers
    /// stop at an empty answer, and nothing would tell them about a message
    /// that the scan has not reached.
    pub(in crate::domain::sink) fn handle_reserve(
        &mut self,
        envelope: &Envelope,
        meta: ClientFrameMeta,
        request_started: Option<Instant>,
        request: Result<ReserveRequest, QueueResponse>,
        wait: Option<Duration>,
    ) {
        let request = match request {
            Ok(request) => request,
            Err(response) => {
                self.route_queue_response(envelope, meta, &response);
                self.record_operation_metrics(request_started, &response, QueueOpKind::Receive);
                return;
            }
        };
        if matches!(request.selector, ReserveSelector::Pattern(_)) {
            // A delayed message or a lease can have come due since the last
            // sweep. Requests that wait leave this to the sweeps.
            self.run_due_queues(Instant::now(), QUEUE_DUE_BATCH_SIZE);
        }
        let outcome = self.reserve(&request);
        if let (true, ReserveSelector::Queue(key)) = (outcome.is_empty(), &request.selector) {
            self.actor_registry.announce_next_arrival(key);
        }
        if outcome.state_changed {
            self.mark_admin_snapshot_dirty();
        }
        self.announce_arrivals();

        let wait = wait.filter(|wait| !wait.is_zero());
        let time_limit = wait.or(outcome.continues_without_wait().then_some(SCAN_TIME_LIMIT));
        let time_limit = time_limit.filter(|_| outcome.is_empty() && envelope.source().is_some());
        let Some(time_limit) = time_limit else {
            self.finish_reserve(envelope, meta, request_started, &request, &outcome.response);
            return;
        };
        if !self.reservation_book.can_enqueue(meta.session_id) {
            self.finish_reserve(
                envelope,
                meta,
                request_started,
                &request,
                &QueueResponse::Busy,
            );
            return;
        }
        let now = Instant::now();
        let number = self.reservation_book.next_number();
        self.reservation_book.enqueue(PendingQueueReserve {
            number,
            envelope: self.last_answer.hold(envelope, meta),
            meta,
            request_started,
            request,
            deadline: now.checked_add(time_limit).unwrap_or(now),
            scan_unfinished: outcome.scan_unfinished,
            retry: outcome.retry_state(),
            waits: wait.is_some(),
        });
    }

    /// Take messages for a request from any queue it names.
    pub(in crate::domain::sink) fn reserve(&mut self, request: &ReserveRequest) -> ReserveOutcome {
        match &request.selector {
            ReserveSelector::Queue(key) if self.is_certainly_empty(key) => ReserveOutcome {
                state_changed: false,
                ..QueueActor::reserve_from_empty_queue(request.inflight_seconds).into()
            },
            ReserveSelector::Queue(key) => self.reserve_from_queue(key, request).into(),
            ReserveSelector::Pattern(pattern) => self.reserve_from_pattern(pattern, request),
        }
    }

    /// Answer when no message was found. A closed queue may still have one, and
    /// workers stop at an empty answer.
    pub(super) fn empty_reserve_response(&self, selector: &ReserveSelector) -> QueueResponse {
        let mut closed = self.actor_registry.availability.closed.keys();
        if self.actor_registry.is_family_closed()
            || closed.any(|key| selector.matches(key, &queue_route(key)))
        {
            return QueueResponse::Unsettled;
        }
        selector.empty_response()
    }

    pub(super) fn reserve_from_queue(
        &mut self,
        key: &QueueKey,
        request: &ReserveRequest,
    ) -> QueueResponse {
        let mut response_bytes_remaining =
            self.response_payload_limit - RECEIVED_RESPONSE_HEADER_BYTES;
        self.with_actor_for_operation(key, |actor| {
            actor
                .handle_receive_for_session_with_wire_budget(
                    request.session_id,
                    request.inflight_seconds,
                    Some(request.batch_size),
                    &mut response_bytes_remaining,
                    RESERVED_MESSAGE_WIRE_OVERHEAD_BYTES,
                )
                .0
        })
    }

    pub(super) fn finish_reserve(
        &mut self,
        envelope: &Envelope,
        meta: ClientFrameMeta,
        request_started: Option<Instant>,
        request: &ReserveRequest,
        response: &QueueResponse,
    ) {
        let trace_contexts = if envelope.accepts_trace_contexts() {
            self.reserved_trace_contexts(request, response)
        } else {
            None
        };
        if !self.route_queue_answer(envelope, meta, response, trace_contexts.as_ref()) {
            self.rollback_undeliverable_receive(request, response);
        }
        self.record_operation_metrics(request_started, response, QueueOpKind::Receive);
    }

    fn rollback_undeliverable_receive(
        &mut self,
        request: &ReserveRequest,
        response: &QueueResponse,
    ) {
        let reservations: Vec<_> = match (&request.selector, response) {
            (ReserveSelector::Queue(key), QueueResponse::Received { messages }) => messages
                .iter()
                .map(|message| (key.clone(), message.id, message.token))
                .collect(),
            (ReserveSelector::Pattern(_), QueueResponse::ReceivedRouted { messages }) => messages
                .iter()
                .filter_map(|routed| {
                    let key = QueueKey::from_route(self.route_family, &routed.route)?;
                    Some((key, routed.message.id, routed.message.token))
                })
                .collect(),
            _ => return,
        };
        let mut released = false;
        for (key, id, token) in reservations {
            if let Some(mut warm_actor) = self.actor_registry.get_mut(&key) {
                released |=
                    warm_actor
                        .actor
                        .release_undelivered_reservation(request.session_id, id, token);
            }
        }
        if released {
            self.mark_admin_snapshot_dirty();
        }
    }
}
