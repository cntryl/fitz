//! Request admission decisions and delivery to workers.
//!
//! Covers the path from "a parsed `Request` message" through admission
//! (accept/queue/reject), forwarding to a worker, and draining the
//! route-local queue once a worker becomes available again.

#[cfg(test)]
use super::state_model::RPC_MSG_TYPE_REQUEST;
use super::state_model::{
    RpcDeliveryOutcome as DeliveryOutcome, RpcFamilyRuntime, RpcPendingErrorDelivery,
    RpcPendingRequest, RpcQueuedDispatch, RpcReassignment, RpcRequestRejection, RpcWorkerDispatch,
    RPC_BACKPRESSURE_ERROR, RPC_DUPLICATE_CORRELATION_ERROR, RPC_NO_WORKERS_ERROR,
    RPC_REQUEST_TOO_LARGE_ERROR, RPC_WORKER_NOT_FOUND_ERROR,
};
use crate::domain::protocol::RpcRequest;
#[cfg(not(test))]
use crate::domain::RpcWorkerRequestDelivery;
#[cfg(test)]
use crate::wire::frame_context::FrameContext;
use fitz_core::runtime::routing::session_inbox_address;
use fitz_core::runtime::{DeliveryError, Envelope, RouteError};
use std::time::Instant;

/// What became of a call that was offered to the workers of its route.
enum CallOffer {
    /// `worker` took the call, or is the last one it could be offered to.
    Settled {
        worker: RpcWorkerDispatch,
        result: Result<(), RouteError>,
        /// Waiting calls may be offered to `worker` again.
        recovered: bool,
    },
    /// The call waits for a worker that is out of credit.
    Waiting,
}

struct RejectionSpec {
    metric: &'static str,
    error_code: u16,
    message: &'static str,
    reason: &'static str,
}

const REJECTION_SPECS: [RejectionSpec; 6] = [
    RejectionSpec {
        metric: "rpc_requests_rejected_duplicate_correlation_total",
        error_code: crate::wire::error_codes::rpc::ERR_RPC_DUPLICATE_CORRELATION,
        message: RPC_DUPLICATE_CORRELATION_ERROR,
        reason: "duplicate live correlation",
    },
    RejectionSpec {
        metric: "rpc_requests_rejected_no_worker_total",
        error_code: crate::wire::error_codes::rpc::ERR_ROUTE_NOT_REGISTERED,
        message: RPC_NO_WORKERS_ERROR,
        reason: "no matching worker registration",
    },
    RejectionSpec {
        metric: "rpc_requests_rejected_backpressure_total",
        error_code: crate::wire::error_codes::rpc::ERR_BUSY,
        message: RPC_BACKPRESSURE_ERROR,
        reason: "global pending capacity",
    },
    RejectionSpec {
        metric: "rpc_requests_rejected_backpressure_total",
        error_code: crate::wire::error_codes::rpc::ERR_BUSY,
        message: RPC_BACKPRESSURE_ERROR,
        reason: "route pending capacity",
    },
    RejectionSpec {
        metric: "rpc_requests_rejected_expired_budget_total",
        error_code: crate::wire::error_codes::rpc::ERR_TIMEOUT,
        message: super::state_model::RPC_BUDGET_EXPIRED_ERROR,
        reason: "request budget expired before dispatch",
    },
    RejectionSpec {
        metric: "rpc_requests_rejected_too_large_total",
        error_code: crate::wire::error_codes::rpc::ERR_BAD_REQUEST,
        message: RPC_REQUEST_TOO_LARGE_ERROR,
        reason: "worker delivery exceeds the message size limit",
    },
];

/// Aggregate name the admin `backpressure_rejects_total` field reads.
pub(in crate::domain::sink) const RPC_BACKPRESSURE_REJECTS_METRIC: &str =
    "rpc_backpressure_rejects_total";

impl RpcFamilyRuntime<'_> {
    pub(super) fn handle_request_message(
        &mut self,
        envelope: &Envelope,
        meta: &fitz_core::runtime::ClientFrameMeta,
        req: RpcRequest,
        remaining_budget_ms: Option<u32>,
        received_at: Instant,
    ) -> DeliveryOutcome {
        self.expire_timed_out_requests_inline_if_due();
        self.counter_inc("rpc_requests_total");
        if crate::wire::rpc_codec::worker_request_payload_len(&req)
            + crate::wire::wire2::header::HEADER_LEN
            > self.core.max_message_bytes
        {
            return self.reject_with_spec(envelope, meta, &req, RpcRequestRejection::TooLarge);
        }
        let trace_context = envelope.trace_context().map(|value| {
            let key = super::state_model::RpcCorrelationKey {
                family: meta.route_family,
                correlation_id: req.correlation_id,
            };
            (key, value.clone())
        });
        let caller_inbox_addr = envelope
            .source()
            .cloned()
            .unwrap_or_else(|| session_inbox_address(meta.route_family, meta.session_id));

        let metrics_enabled = self.core.metrics.is_some();
        let state_wait_start = metrics_enabled.then(Instant::now);
        let request_timeout = self.core.request_timeout;
        let route_pending_capacity = self.core.route_pending_capacity;
        let global_pending_count = self.core.global_pending_count.clone();
        let state = &mut self.core.state;
        let state_wait_us = state_wait_start.map_or(0, Self::elapsed_micros_u64);
        let state_hold_start = metrics_enabled.then(Instant::now);
        let broker_budget_ms = u32::try_from(
            request_timeout
                .as_millis()
                .min(u128::from(crate::wire::rpc_codec::MAX_RPC_BUDGET_MILLIS)),
        )
        .unwrap_or(u32::MAX);
        let budget_ms =
            remaining_budget_ms.map_or(broker_budget_ms, |budget| budget.min(broker_budget_ms));
        let deadline = received_at + std::time::Duration::from_millis(u64::from(budget_ms));
        let dispatch = state.dispatch_or_queue_request_with_deadline(
            req,
            Some(deadline),
            meta.session_id,
            caller_inbox_addr,
            request_timeout,
            route_pending_capacity,
            self.core.global_pending_capacity,
            Some(global_pending_count.as_ref()),
        );
        let state_hold_us = state_hold_start.map_or(0, Self::elapsed_micros_u64);
        // A rejected duplicate must not replace the live request's context.
        if let (Some((key, value)), false) = (
            trace_context,
            matches!(
                dispatch,
                super::state_model::RpcRequestDispatch::Rejected { .. }
            ),
        ) {
            state.pending.set_trace_context(&key, &value);
        }

        self.observe_request_state_metrics(0, state_wait_us, state_hold_us, 0);

        match dispatch {
            super::state_model::RpcRequestDispatch::Rejected { request, reason } => {
                self.reject_with_spec(envelope, meta, &request, reason)
            }
            super::state_model::RpcRequestDispatch::Queued {
                route,
                correlation_id,
                live_request_count,
            } => self.accept_queued_request(
                &route,
                meta.route_family,
                correlation_id,
                live_request_count,
            ),
            super::state_model::RpcRequestDispatch::Immediate {
                request,
                registration,
                live_request_count,
                expires_at,
            } => self.forward_immediate_request(
                envelope,
                meta,
                request,
                registration,
                live_request_count,
                expires_at,
            ),
        }
    }

    fn observe_request_state_metrics(
        &mut self,
        route_registry_lookup_us: u64,
        state_wait_us: u64,
        state_hold_us: u64,
        worker_selection_us: u64,
    ) {
        self.histogram_observe_us("rpc_route_registry_lookup_us", route_registry_lookup_us);
        self.histogram_observe_us("rpc_dispatch_state_lock_us", state_wait_us);
        self.histogram_observe_us("rpc_dispatch_state_wait_us", state_wait_us);
        self.histogram_observe_us("rpc_dispatch_state_hold_us", state_hold_us);
        self.histogram_observe_us("rpc_worker_selection_us", worker_selection_us);
    }

    fn reject_with_spec(
        &mut self,
        envelope: &Envelope,
        meta: &fitz_core::runtime::ClientFrameMeta,
        req: &RpcRequest,
        reason: RpcRequestRejection,
    ) -> DeliveryOutcome {
        let spec = &REJECTION_SPECS[reason as usize];
        self.counter_inc(spec.metric);
        // The admin surface reads one aggregate name. Without this, admission
        // control rejections were invisible in `backpressure_rejects_total`
        // even though they are exactly what it is meant to report.
        if spec.error_code == crate::wire::error_codes::rpc::ERR_BUSY {
            self.counter_inc(RPC_BACKPRESSURE_REJECTS_METRIC);
        }
        tracing::warn!(
            domain = "rpc",
            correlation_id = %req.correlation_id,
            route = req.route.as_str(),
            reason = spec.reason,
            "Rejected RPC request"
        );
        self.reject_request_with_terminal_error(envelope, *meta, req, spec.error_code, spec.message)
    }

    fn accept_queued_request(
        &mut self,
        route: &fitz_core::runtime::routing::Route,
        family: fitz_core::runtime::routing::RouteFamily,
        correlation_id: uuid::Uuid,
        live_request_count: usize,
    ) -> DeliveryOutcome {
        self.histogram_observe_us("rpc_pending_track_us", 0);
        self.histogram_observe_us("rpc_pending_route_index_us", 0);
        self.gauge_set("rpc_pending_requests", live_request_count as u64);
        self.schedule_admin_snapshot(false);
        self.dispatch_queued_requests_for_family(family);

        tracing::debug!(
            domain = "rpc",
            correlation_id = %correlation_id,
            route = route.as_str(),
            live_request_count,
            "Request queued on route-local RPC pending queue"
        );

        (None, None, false)
    }

    fn forward_immediate_request(
        &mut self,
        envelope: &Envelope,
        meta: &fitz_core::runtime::ClientFrameMeta,
        req: RpcRequest,
        worker: RpcWorkerDispatch,
        live_request_count: usize,
        expires_at: Instant,
    ) -> DeliveryOutcome {
        if self.finish_expired_undispatched_request(&req, expires_at) {
            self.dispatch_queued_requests_for_family(req.family_id);
            return (None, Some(false), true);
        }
        self.histogram_observe_us("rpc_pending_track_us", 0);
        self.histogram_observe_us("rpc_pending_route_index_us", 0);
        self.gauge_set("rpc_pending_requests", live_request_count as u64);
        self.schedule_admin_snapshot(false);

        let metrics_enabled = self.core.metrics.is_some();
        let request_forward_start = metrics_enabled.then(Instant::now);
        let offer = self.offer_call(&req, worker, expires_at);
        if let Some(request_forward_start) = request_forward_start {
            self.histogram_observe_elapsed_us("rpc_request_forward_us", request_forward_start);
        }
        let CallOffer::Settled {
            worker,
            result,
            recovered,
        } = offer
        else {
            return (None, None, false);
        };

        match result {
            Ok(()) => {
                self.counter_inc("rpc_requests_dispatched_total");
                tracing::debug!(
                    domain = "rpc",
                    correlation_id = %req.correlation_id,
                    route = req.route.as_str(),
                    "Request forwarded to worker"
                );
                if recovered {
                    self.dispatch_queued_requests_for_family(meta.route_family);
                }
                (None, Some(false), false)
            }
            Err(
                RouteError::RouteNotFound(_)
                | RouteError::DeliveryFailed(
                    _,
                    DeliveryError::ActorStopped
                    | DeliveryError::Timeout
                    | DeliveryError::SinkPanicked,
                ),
            ) => self.handle_disconnected_worker_dispatch(envelope, meta, req, worker.session_id),
            Err(RouteError::DeliveryFailed(_, DeliveryError::InvalidPayload { .. })) => {
                // The worker is healthy; only this call does not fit its session.
                self.counter_inc("rpc_request_forward_errors_total");
                self.remove_pending_request_for_family(meta.route_family, &req.correlation_id);
                self.reject_with_spec(envelope, meta, &req, RpcRequestRejection::TooLarge)
            }
            Err(RouteError::DeliveryFailed(_, DeliveryError::UnsupportedPayload)) => {
                self.handle_worker_contract_dispatch_failure(envelope, meta, req)
            }
            Err(RouteError::DeliveryFailed(
                _,
                DeliveryError::MailboxFull { .. } | DeliveryError::HighLaneFull { .. },
            )) => self.handle_backpressured_worker_dispatch(envelope, meta, req),
        }
    }

    #[allow(clippy::needless_pass_by_value)]
    fn handle_disconnected_worker_dispatch(
        &mut self,
        envelope: &Envelope,
        meta: &fitz_core::runtime::ClientFrameMeta,
        req: RpcRequest,
        worker_session_id: u64,
    ) -> DeliveryOutcome {
        self.counter_inc("rpc_request_forward_errors_total");
        let cleanup_result = self.apply_session_cleanup(worker_session_id);
        let disconnect_deliveries = cleanup_result
            .disconnect_deliveries
            .into_iter()
            .filter(|delivery| {
                delivery.correlation_id != req.correlation_id
                    || *delivery.caller_inbox_addr.family() != meta.route_family
            })
            .collect();
        self.forward_worker_disconnect_errors(disconnect_deliveries);
        self.dispatch_queued_requests_for_family(meta.route_family);
        tracing::warn!(
            domain = "rpc",
            correlation_id = %req.correlation_id,
            route = req.route.as_str(),
            worker_session_id,
            "Worker disconnected before request dispatch completed"
        );
        self.reject_request_with_terminal_error(
            envelope,
            *meta,
            &req,
            crate::wire::error_codes::rpc::ERR_WORKER_NOT_FOUND,
            RPC_WORKER_NOT_FOUND_ERROR,
        )
    }

    #[allow(clippy::needless_pass_by_value)]
    fn handle_backpressured_worker_dispatch(
        &mut self,
        envelope: &Envelope,
        meta: &fitz_core::runtime::ClientFrameMeta,
        req: RpcRequest,
    ) -> DeliveryOutcome {
        self.counter_inc("rpc_request_forward_errors_total");
        // Inline dispatch backpressure counts toward the same aggregate as the
        // deferred path; previously only the deferred path was visible.
        self.counter_inc(RPC_BACKPRESSURE_REJECTS_METRIC);
        let pending_len = self
            .remove_pending_request_for_family(meta.route_family, &req.correlation_id)
            .map_or_else(Default::default, |(_, pending_len)| pending_len);
        tracing::warn!(
            domain = "rpc",
            correlation_id = %req.correlation_id,
            route = req.route.as_str(),
            pending_len,
            "Failed to forward request to worker due to backpressure"
        );
        self.reject_request_with_terminal_error(
            envelope,
            *meta,
            &req,
            crate::wire::error_codes::rpc::ERR_BUSY,
            RPC_BACKPRESSURE_ERROR,
        )
    }

    #[allow(clippy::needless_pass_by_value)]
    fn handle_worker_contract_dispatch_failure(
        &mut self,
        envelope: &Envelope,
        meta: &fitz_core::runtime::ClientFrameMeta,
        req: RpcRequest,
    ) -> DeliveryOutcome {
        self.counter_inc("rpc_request_forward_errors_total");
        let pending_len = self
            .remove_pending_request_for_family(meta.route_family, &req.correlation_id)
            .map_or_else(Default::default, |(_, pending_len)| pending_len);
        tracing::error!(
            domain = "rpc",
            correlation_id = %req.correlation_id,
            route = req.route.as_str(),
            pending_len,
            "Worker dispatch payload was unsupported by the outbound sink"
        );
        self.reject_request_with_terminal_error(
            envelope,
            *meta,
            &req,
            crate::wire::error_codes::rpc::ERR_BACKEND_ERROR,
            "worker dispatch contract failure",
        )
    }

    pub(super) fn reject_request_with_terminal_error(
        &mut self,
        envelope: &Envelope,
        meta: fitz_core::runtime::ClientFrameMeta,
        req: &RpcRequest,
        code: u16,
        message: &'static str,
    ) -> DeliveryOutcome {
        self.route_rpc_terminal_error_response(envelope, meta, req.correlation_id, code, message);
        (None, None, true)
    }

    pub(super) fn elapsed_micros_u64(start: Instant) -> u64 {
        start.elapsed().as_micros().try_into().unwrap_or(u64::MAX)
    }

    /// Offers a call to `worker`, and to the next one as long as sessions
    /// refuse it because their outbound queue is full.
    fn offer_call(
        &mut self,
        req: &RpcRequest,
        mut worker: RpcWorkerDispatch,
        expires_at: Instant,
    ) -> CallOffer {
        let family = *worker.addr.family();
        let mut refused_by = Vec::new();
        loop {
            let result = self.forward_request_to_worker(req, &worker, expires_at);
            if !matches!(
                result,
                Err(RouteError::DeliveryFailed(
                    _,
                    DeliveryError::MailboxFull { .. } | DeliveryError::HighLaneFull { .. },
                ))
            ) {
                let recovered =
                    result.is_ok() && self.core.state.clear_refusals(family, worker.session_id);
                return CallOffer::Settled {
                    worker,
                    result,
                    recovered,
                };
            }
            refused_by.push(worker.session_id);
            self.note_refusal(family, worker.session_id);
            match self
                .core
                .state
                .reassign_refused_call(family, req, &refused_by)
            {
                Some(RpcReassignment::Worker(next)) => worker = next,
                Some(RpcReassignment::Waiting) => return CallOffer::Waiting,
                None => {
                    return CallOffer::Settled {
                        worker,
                        result,
                        recovered: false,
                    }
                }
            }
        }
    }

    /// Passes over a session whose outbound queue is full. One that takes and
    /// answers no call for a whole call timeout has stopped reading. It is
    /// closed, because it would otherwise hold its queued bytes forever.
    fn note_refusal(
        &mut self,
        family: fitz_core::runtime::routing::RouteFamily,
        worker_session_id: u64,
    ) {
        let limit = self.core.request_timeout;
        if self
            .core
            .state
            .record_refusal(worker_session_id, Instant::now(), limit)
        {
            self.request_worker_session_close(
                family,
                worker_session_id,
                "RPC worker took no call for a whole call timeout",
            );
        }
    }

    pub(super) fn forward_request_to_worker(
        &mut self,
        req: &crate::domain::protocol::RpcRequest,
        worker: &RpcWorkerDispatch,
        expires_at: Instant,
    ) -> Result<(), RouteError> {
        #[cfg(not(test))]
        let original_correlation_id = req.correlation_id;
        let mut worker_request = req.clone();
        if worker.supports_cancellation {
            worker_request.correlation_id = self
                .core
                .state
                .pending
                .pending_for_key(&super::state_model::RpcCorrelationKey {
                    family: *worker.addr.family(),
                    correlation_id: req.correlation_id,
                })
                .expect("dispatched request remains tracked")
                .dispatch_info
                .worker_correlation_id;
        }
        let req = &worker_request;
        #[cfg(not(test))]
        let trace_context = self
            .core
            .state
            .pending
            .pending_for_key(&super::state_model::RpcCorrelationKey {
                family: *worker.addr.family(),
                correlation_id: original_correlation_id,
            })
            .and_then(|pending| pending.dispatch_info.trace_context.clone());
        let remaining_budget_ms = Self::remaining_budget_millis(expires_at);
        #[cfg(test)]
        let request_envelope = {
            let request_ctx = FrameContext::new(
                worker.session_id,
                crate::wire::frame::ChannelId::Rpc,
                crate::wire::message::MessageType::new(RPC_MSG_TYPE_REQUEST),
                crate::wire::rpc_codec::encode_worker_request_payload(req, remaining_budget_ms),
                *worker.addr.family(),
            );
            Envelope::new(worker.inbox_addr.clone(), request_ctx)
        };

        #[cfg(not(test))]
        let request_envelope = Envelope::new(
            worker.inbox_addr.clone(),
            RpcWorkerRequestDelivery::new(
                worker.session_id,
                *worker.addr.family(),
                req.clone(),
                remaining_budget_ms,
            )
            .with_trace_context(trace_context),
        );

        self.core.router.route(request_envelope)
    }

    fn remaining_budget_millis(expires_at: Instant) -> u32 {
        let remaining = expires_at.saturating_duration_since(Instant::now());
        u32::try_from(
            remaining
                .as_millis()
                .min(u128::from(crate::wire::rpc_codec::MAX_RPC_BUDGET_MILLIS)),
        )
        .unwrap_or(crate::wire::rpc_codec::MAX_RPC_BUDGET_MILLIS)
    }

    pub(super) fn dispatch_queued_requests_for_family(
        &mut self,
        family: fitz_core::runtime::routing::RouteFamily,
    ) {
        let mut snapshot_dirty = false;
        loop {
            let next_dispatch = self.core.state.next_ready_dispatch_for_family(family);
            let Some(dispatch) = next_dispatch else {
                break;
            };
            self.forward_queued_dispatch(dispatch);
            snapshot_dirty = true;
        }
        if snapshot_dirty {
            self.schedule_admin_snapshot(false);
        }
    }

    pub(super) fn forward_queued_dispatch(&mut self, dispatch: RpcQueuedDispatch) {
        let RpcQueuedDispatch {
            request,
            registration,
            live_request_count,
            expires_at,
        } = dispatch;
        if self.finish_expired_undispatched_request(&request, expires_at) {
            return;
        }
        self.gauge_set("rpc_pending_requests", live_request_count as u64);
        let family = *registration.addr.family();

        let CallOffer::Settled { worker, result, .. } =
            self.offer_call(&request, registration, expires_at)
        else {
            return;
        };
        match result {
            Ok(()) => {
                self.counter_inc("rpc_requests_dispatched_total");
            }
            Err(
                RouteError::RouteNotFound(_)
                | RouteError::DeliveryFailed(
                    _,
                    DeliveryError::ActorStopped
                    | DeliveryError::Timeout
                    | DeliveryError::SinkPanicked,
                ),
            ) => {
                self.counter_inc("rpc_request_forward_errors_total");
                let cleanup_result = self.apply_session_cleanup(worker.session_id);
                self.forward_worker_disconnect_errors(cleanup_result.disconnect_deliveries);
            }
            Err(RouteError::DeliveryFailed(_, DeliveryError::UnsupportedPayload)) => self
                .fail_queued_dispatch(
                    family,
                    request.correlation_id,
                    crate::wire::error_codes::rpc::ERR_BACKEND_ERROR,
                    "worker dispatch contract failure",
                    "rpc_backend_errors_forwarded_total",
                    "rpc_backend_errors_dropped_total",
                ),
            Err(RouteError::DeliveryFailed(_, DeliveryError::InvalidPayload { .. })) => {
                let spec = &REJECTION_SPECS[RpcRequestRejection::TooLarge as usize];
                self.counter_inc(spec.metric);
                self.fail_queued_dispatch(
                    family,
                    request.correlation_id,
                    spec.error_code,
                    spec.message,
                    "rpc_too_large_errors_forwarded_total",
                    "rpc_too_large_errors_dropped_total",
                );
            }
            Err(RouteError::DeliveryFailed(
                _,
                DeliveryError::MailboxFull { .. } | DeliveryError::HighLaneFull { .. },
            )) => {
                self.counter_inc(RPC_BACKPRESSURE_REJECTS_METRIC);
                self.fail_queued_dispatch(
                    family,
                    request.correlation_id,
                    crate::wire::error_codes::rpc::ERR_BUSY,
                    RPC_BACKPRESSURE_ERROR,
                    "rpc_backpressure_errors_forwarded_total",
                    "rpc_backpressure_errors_dropped_total",
                );
            }
        }
    }

    /// Fail one queued call whose worker did not take it. The worker keeps its
    /// registration and gets the slot back.
    fn fail_queued_dispatch(
        &mut self,
        family: fitz_core::runtime::routing::RouteFamily,
        correlation_id: uuid::Uuid,
        error_code: u16,
        error_message: &'static str,
        forwarded_counter: &str,
        dropped_counter: &str,
    ) {
        self.counter_inc("rpc_request_forward_errors_total");
        let Some((pending, _)) = self.remove_pending_request_for_family(family, &correlation_id)
        else {
            return;
        };
        let Some(caller_inbox_addr) = pending.dispatch_info.caller_inbox_addr else {
            self.counter_inc(dropped_counter);
            self.counter_inc("rpc_responses_dropped_closed_caller_total");
            tracing::warn!(
                domain = "rpc",
                correlation_id = %correlation_id,
                error_code,
                "Dropped RPC dispatch error because caller session was already closed"
            );
            return;
        };
        self.forward_pending_error_deliveries(
            vec![RpcPendingErrorDelivery {
                correlation_id,
                caller_session_id: pending.dispatch_info.caller_session_id,
                caller_inbox_addr,
            }],
            error_code,
            error_message,
            forwarded_counter,
            dropped_counter,
        );
    }

    pub(super) fn dispatch_all_queued_requests(&mut self) {
        let mut families: Vec<fitz_core::runtime::routing::RouteFamily> = {
            let state = &self.core.state;
            state.routes.keys().map(|(family, _)| *family).collect()
        };
        families.sort_by_key(fitz_core::runtime::routing::RouteFamily::id);
        families.dedup();
        for family in families {
            self.dispatch_queued_requests_for_family(family);
        }
    }

    pub(super) fn remove_pending_request_for_family(
        &mut self,
        family: fitz_core::runtime::routing::RouteFamily,
        correlation_id: &uuid::Uuid,
    ) -> Option<(RpcPendingRequest, usize)> {
        let removed = {
            let state = &mut self.core.state;
            state.remove_pending_request_for_family(family, correlation_id)
        };

        let pending_count = removed.as_ref().map_or_else(
            || self.core.state.live_request_count(),
            |(_, pending_len)| *pending_len,
        );
        self.gauge_set("rpc_pending_requests", pending_count as u64);
        if removed.is_some() {
            self.release_global_pending(1);
            self.schedule_admin_snapshot(false);
        }
        removed
    }
}
