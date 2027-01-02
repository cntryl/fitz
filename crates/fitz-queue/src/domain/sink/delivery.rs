//! Dispatch of client operations to queue actors.

use super::actor_registry::QueueAccessError;
use super::model::QueueFamilyState;
use crate::domain::{QueueActor, QueueKey, QueueResponse};
use crate::observability as obs;
use bytes::Bytes;
use fitz_core::runtime::routing::{Route, RouteFamily};
use std::time::Instant;

mod pending_reserves;
mod reserve;
mod trace_contexts;
mod wildcard_receive;

#[derive(Clone, Copy)]
pub(in crate::domain::sink) enum QueueOpKind {
    Send,
    Receive,
    Extend,
    Ack,
    Nack,
    InflightExpired,
}

impl QueueFamilyState {
    /// Run every operation except RESERVE, which can take messages from
    /// several queues and can wait. `trace_context` is that of the request.
    pub(super) fn dispatch_queue_operation(
        &mut self,
        session_id: u64,
        queue_msg: crate::domain::protocol::QueueMessage,
        trace_context: Option<Bytes>,
    ) -> QueueResponse {
        use crate::domain::protocol::QueueMessage;

        match queue_msg {
            QueueMessage::Send {
                family_id,
                route,
                body,
                delay_seconds,
                ttl_hours,
            } => match Self::queue_key_for_route(family_id, &route) {
                Ok(key) => self.with_actor_for_operation(&key, |actor| {
                    actor.handle_send_with_trace_context(
                        body,
                        delay_seconds,
                        ttl_hours,
                        trace_context,
                    )
                }),
                Err(response) => response,
            },
            QueueMessage::Extend {
                family_id,
                route,
                id,
                token,
                inflight_seconds,
            } => self.handle_token_operation(family_id, &route, |actor| {
                actor.handle_extend_for_session(session_id, id, token, inflight_seconds)
            }),
            QueueMessage::Ack {
                family_id,
                route,
                id,
                token,
            } => self.handle_token_operation(family_id, &route, |actor| {
                actor.handle_ack_for_session(session_id, id, token)
            }),
            QueueMessage::Nack {
                family_id,
                route,
                id,
                token,
                visibility_seconds,
            } => self.handle_token_operation(family_id, &route, |actor| {
                actor.handle_nack_for_session(session_id, id, token, visibility_seconds)
            }),
            QueueMessage::Receive { .. } | QueueMessage::InflightExpired { .. } => {
                QueueResponse::Error {
                    message: "not a client operation on one queue".to_string(),
                }
            }
        }
    }

    /// COMPLETE, EXTEND and NACK need a lease that an earlier RESERVE made.
    fn handle_token_operation(
        &mut self,
        family_id: RouteFamily,
        route: &Route,
        operation: impl FnOnce(&mut QueueActor) -> QueueResponse,
    ) -> QueueResponse {
        let key = match Self::queue_key_for_route(family_id, route) {
            Ok(key) => key,
            Err(response) => return response,
        };
        self.with_actor_for_operation(&key, operation)
    }

    fn with_actor_for_operation(
        &mut self,
        key: &QueueKey,
        operation: impl FnOnce(&mut QueueActor) -> QueueResponse,
    ) -> QueueResponse {
        self.try_with_actor(key, operation)
            .unwrap_or_else(|response| response)
    }

    /// Returns the answer for the client if the queue cannot be used.
    pub(super) fn try_with_actor<R>(
        &mut self,
        key: &QueueKey,
        operation: impl FnOnce(&mut QueueActor) -> R,
    ) -> Result<R, QueueResponse> {
        let actor_lock_start = Instant::now();
        let outcome = self.with_actor(key, |actor| {
            let actor_lock_us =
                Self::u128_to_u64_saturating(actor_lock_start.elapsed().as_micros());
            let actor_exec_start = Instant::now();
            actor.process_due_work();
            let response = operation(actor);
            let actor_exec_us =
                Self::u128_to_u64_saturating(actor_exec_start.elapsed().as_micros());
            (response, actor_lock_us, actor_exec_us)
        });
        match outcome {
            Ok((response, actor_lock_us, actor_exec_us)) => {
                self.observe_histogram_us(obs::METRIC_QUEUE_ACTOR_LOCK_HOLD_LATENCY, actor_lock_us);
                self.observe_histogram_us(obs::METRIC_QUEUE_ACTOR_EXECUTION_LATENCY, actor_exec_us);
                Ok(response)
            }
            Err(QueueAccessError::Unsettled) => Err(QueueResponse::Unsettled),
            Err(QueueAccessError::NotLoaded(message)) => {
                Err(Self::queue_recovery_error(key, message))
            }
        }
    }

    pub(super) fn classify_operation(
        queue_msg: &crate::domain::protocol::QueueMessage,
    ) -> QueueOpKind {
        match queue_msg {
            crate::domain::protocol::QueueMessage::Send { .. } => QueueOpKind::Send,
            crate::domain::protocol::QueueMessage::Receive { .. } => QueueOpKind::Receive,
            crate::domain::protocol::QueueMessage::Extend { .. } => QueueOpKind::Extend,
            crate::domain::protocol::QueueMessage::Ack { .. } => QueueOpKind::Ack,
            crate::domain::protocol::QueueMessage::Nack { .. } => QueueOpKind::Nack,
            crate::domain::protocol::QueueMessage::InflightExpired { .. } => {
                QueueOpKind::InflightExpired
            }
        }
    }

    pub(super) fn record_operation_metrics(
        &mut self,
        request_started: Option<Instant>,
        response: &crate::domain::QueueResponse,
        op_kind: QueueOpKind,
    ) {
        if let (Some(metrics), Some(started_at)) = (self.metrics.as_ref(), request_started) {
            if Self::queue_response_is_failure(response) {
                metrics.record_failure(started_at);
                return;
            }

            metrics.record_success(started_at);
            match op_kind {
                QueueOpKind::Send => metrics.record_enqueue(started_at),
                QueueOpKind::Receive => metrics.record_reserve(started_at),
                QueueOpKind::Ack => metrics.record_complete(),
                QueueOpKind::Nack => metrics.record_nack(),
                QueueOpKind::Extend => metrics.record_extend(),
                QueueOpKind::InflightExpired => {}
            }
        }
    }

    fn u128_to_u64_saturating(value: u128) -> u64 {
        value.try_into().unwrap_or(u64::MAX)
    }
}
