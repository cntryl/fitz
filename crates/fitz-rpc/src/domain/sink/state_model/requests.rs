use super::{DateTime, Instant, Route, RouteAddress, RpcRegistrationId, RpcWorkerDispatch, Utc};
use crate::wire::rpc_codec::RpcCancellationReason;

/// What a dispatched call is waiting for.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::domain::sink) enum RpcCallPhase {
    /// A terminal response completes the call.
    Live,
    /// As `Live`, but the worker already confirmed cleanup.
    CleanupConfirmed,
    /// The broker ended the call; the worker has yet to confirm cleanup.
    AwaitingCleanup,
    /// As `AwaitingCleanup`, and the worker's session was asked to close.
    CloseRequested,
}

impl RpcCallPhase {
    pub(in crate::domain::sink) fn awaits_cleanup(self) -> bool {
        matches!(self, Self::AwaitingCleanup | Self::CloseRequested)
    }
}

#[cfg_attr(feature = "bench-no-snapshot", allow(dead_code))]
#[derive(Debug, Clone)]
pub(in crate::domain::sink) struct RpcPendingRequest {
    pub(in crate::domain::sink) dispatch_info: RpcPendingDispatchInfo,
    pub(in crate::domain::sink) worker_addr: RouteAddress,
    pub(in crate::domain::sink) worker_session_id: u64,
    pub(in crate::domain::sink) next_expected_seq: u64,
    /// Consecutive failures delivering the current chunk to the caller.
    pub(in crate::domain::sink) delivery_retries: u32,
    pub(in crate::domain::sink) submitted_at: DateTime<Utc>,
    pub(in crate::domain::sink) expires_at: Instant,
    pub(in crate::domain::sink) supports_cancellation: bool,
    pub(in crate::domain::sink) phase: RpcCallPhase,
    /// Worker frame-loop busy time already credited to the cancellation grace.
    pub(in crate::domain::sink) grace_busy_baseline: Option<std::time::Duration>,
    /// Total busy time credited to the cancellation grace, capped by
    /// `RPC_MAX_CANCELLATION_GRACE_DEFERRAL` for this cancellation.
    pub(in crate::domain::sink) grace_deferred: std::time::Duration,
}

#[derive(Clone, Debug)]
pub(in crate::domain::sink) struct RpcPendingDispatchInfo {
    /// Opaque per-dispatch identity echoed by negotiated workers.
    pub(in crate::domain::sink) worker_correlation_id: uuid::Uuid,
    pub(in crate::domain::sink) family: fitz_core::runtime::routing::RouteFamily,
    #[cfg_attr(not(test), allow(dead_code))]
    pub(in crate::domain::sink) route: Route,
    pub(in crate::domain::sink) caller_session_id: u64,
    pub(in crate::domain::sink) caller_inbox_addr: Option<RouteAddress>,
    pub(in crate::domain::sink) registration_id: RpcRegistrationId,
    /// When the broker received the request.
    pub(in crate::domain::sink) submitted_at_instant: Instant,
    /// Ingress told the caller that the call timed out, and counted it. The
    /// call still runs, but its end counts nothing.
    pub(in crate::domain::sink) answered_by_ingress: bool,
    /// The caller's `trace_context`, held until the request reaches a worker.
    pub(in crate::domain::sink) trace_context: Option<bytes::Bytes>,
}

impl RpcPendingDispatchInfo {
    /// Arrival of the call, unless ingress has already counted its end.
    pub(in crate::domain::sink) fn uncounted_since(&self) -> Option<Instant> {
        (!self.answered_by_ingress).then_some(self.submitted_at_instant)
    }
}

pub(in crate::domain::sink) struct RpcPendingRequestInit {
    pub(in crate::domain::sink) route: Route,
    pub(in crate::domain::sink) caller_session_id: u64,
    pub(in crate::domain::sink) caller_inbox_addr: RouteAddress,
    pub(in crate::domain::sink) registration_addr: RouteAddress,
    pub(in crate::domain::sink) registration_session_id: u64,
    pub(in crate::domain::sink) registration_id: RpcRegistrationId,
    pub(in crate::domain::sink) submitted_at: DateTime<Utc>,
    pub(in crate::domain::sink) submitted_at_instant: Instant,
    pub(in crate::domain::sink) expires_at: Instant,
}

impl RpcPendingRequest {
    pub(in crate::domain::sink) fn new(init: RpcPendingRequestInit) -> Self {
        let RpcPendingRequestInit {
            route,
            caller_session_id,
            caller_inbox_addr,
            registration_addr,
            registration_session_id,
            registration_id,
            submitted_at,
            submitted_at_instant,
            expires_at,
        } = init;

        Self {
            dispatch_info: RpcPendingDispatchInfo {
                worker_correlation_id: uuid::Uuid::nil(),
                family: *registration_addr.family(),
                route,
                caller_session_id,
                caller_inbox_addr: Some(caller_inbox_addr),
                registration_id,
                submitted_at_instant,
                answered_by_ingress: false,
                trace_context: None,
            },
            worker_addr: registration_addr,
            worker_session_id: registration_session_id,
            next_expected_seq: 0,
            delivery_retries: 0,
            submitted_at,
            expires_at,
            supports_cancellation: false,
            phase: RpcCallPhase::Live,
            grace_busy_baseline: None,
            grace_deferred: std::time::Duration::ZERO,
        }
    }

    pub(in crate::domain::sink) fn from_dispatch(
        req: &crate::domain::protocol::RpcRequest,
        caller_session_id: u64,
        caller_inbox_addr: RouteAddress,
        registration: &RpcWorkerDispatch,
        expires_at: Instant,
    ) -> Self {
        let submitted_at_instant = Instant::now();
        let mut pending = Self::new(RpcPendingRequestInit {
            route: req.route.clone(),
            caller_session_id,
            caller_inbox_addr,
            registration_addr: registration.addr.clone(),
            registration_session_id: registration.session_id,
            registration_id: registration.registration_id,
            submitted_at: Utc::now(),
            submitted_at_instant,
            expires_at,
        });
        pending.supports_cancellation = registration.supports_cancellation;
        pending
    }

    pub(in crate::domain::sink) fn dispatch_info(&self) -> RpcPendingDispatchInfo {
        self.dispatch_info.clone()
    }

    #[cfg_attr(feature = "bench-no-snapshot", allow(dead_code))]
    pub(in crate::domain::sink) fn submitted_at_rfc3339(&self) -> String {
        self.submitted_at
            .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
    }

    #[cfg_attr(feature = "bench-no-snapshot", allow(dead_code))]
    pub(in crate::domain::sink) fn age_seconds(&self, now: Instant) -> u64 {
        now.saturating_duration_since(self.dispatch_info.submitted_at_instant)
            .as_secs()
    }
}

#[cfg_attr(feature = "bench-no-snapshot", allow(dead_code))]
#[derive(Debug, Clone)]
pub(in crate::domain::sink) struct RpcQueuedRequest {
    pub(in crate::domain::sink) request: crate::domain::protocol::RpcRequest,
    pub(in crate::domain::sink) caller_session_id: u64,
    pub(in crate::domain::sink) caller_inbox_addr: RouteAddress,
    pub(in crate::domain::sink) submitted_at: DateTime<Utc>,
    pub(in crate::domain::sink) submitted_at_instant: Instant,
    /// See [`RpcPendingDispatchInfo::answered_by_ingress`].
    pub(in crate::domain::sink) answered_by_ingress: bool,
    pub(in crate::domain::sink) expires_at: Instant,
    pub(in crate::domain::sink) trace_context: Option<bytes::Bytes>,
}

impl RpcQueuedRequest {
    /// Variable-length data kept until the call goes to a worker or ends.
    pub(super) fn retained_bytes(
        request: &crate::domain::RpcRequest,
        trace_context: Option<&bytes::Bytes>,
    ) -> usize {
        request
            .body
            .len()
            .saturating_add(request.route.as_str().len())
            .saturating_add(trace_context.map_or(0, bytes::Bytes::len))
    }

    pub(super) fn bytes(&self) -> usize {
        Self::retained_bytes(&self.request, self.trace_context.as_ref())
    }

    /// Arrival of the call, unless ingress has already counted its end.
    pub(in crate::domain::sink) fn uncounted_since(&self) -> Option<Instant> {
        (!self.answered_by_ingress).then_some(self.submitted_at_instant)
    }

    pub(in crate::domain::sink) fn from_request(
        request: crate::domain::protocol::RpcRequest,
        caller_session_id: u64,
        caller_inbox_addr: RouteAddress,
        expires_at: Instant,
    ) -> Self {
        Self {
            request,
            caller_session_id,
            caller_inbox_addr,
            submitted_at: Utc::now(),
            submitted_at_instant: Instant::now(),
            answered_by_ingress: false,
            expires_at,
            trace_context: None,
        }
    }

    #[cfg_attr(feature = "bench-no-snapshot", allow(dead_code))]
    pub(in crate::domain::sink) fn submitted_at_rfc3339(&self) -> String {
        self.submitted_at
            .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
    }

    #[cfg_attr(feature = "bench-no-snapshot", allow(dead_code))]
    pub(in crate::domain::sink) fn age_seconds(&self, now: Instant) -> u64 {
        now.saturating_duration_since(self.submitted_at_instant)
            .as_secs()
    }
}

pub(in crate::domain::sink) struct RpcPendingErrorDelivery {
    pub(in crate::domain::sink) correlation_id: uuid::Uuid,
    pub(in crate::domain::sink) caller_session_id: u64,
    pub(in crate::domain::sink) caller_inbox_addr: RouteAddress,
    /// Arrival of the call whose end this error counts. `None` for an error
    /// sent to a worker, and for a call that ingress has already counted.
    pub(in crate::domain::sink) ends_call_from: Option<Instant>,
}

/// How a call ended for its caller.
#[derive(Clone, Copy)]
pub(in crate::domain::sink) enum RpcCallEnd {
    /// The worker's final response was handed to the caller.
    Answered { received_at: Instant },
    /// The broker ended the call with an error.
    Failed { received_at: Instant },
    /// The caller cancelled the call or disconnected.
    Cancelled,
}

pub(in crate::domain::sink) struct RpcPendingCleanupResult {
    /// Routes of the removed calls.
    pub(in crate::domain::sink) routes: Vec<(fitz_core::runtime::routing::RouteFamily, Route)>,
    pub(in crate::domain::sink) removed_pending: usize,
    pub(in crate::domain::sink) disconnect_deliveries: Vec<RpcPendingErrorDelivery>,
    /// Calls that the disconnected worker had made to itself.
    pub(in crate::domain::sink) own_calls: usize,
}

#[derive(Default)]
pub(in crate::domain::sink) struct RpcSessionCleanupResult {
    pub(in crate::domain::sink) removed_registrations: usize,
    pub(in crate::domain::sink) detached_callers: usize,
    /// Calls that ended because the session was their caller.
    pub(in crate::domain::sink) cancelled_calls: usize,
    pub(in crate::domain::sink) removed_pending: usize,
    pub(in crate::domain::sink) pending_len: usize,
    pub(in crate::domain::sink) disconnect_deliveries: Vec<RpcPendingErrorDelivery>,
    pub(in crate::domain::sink) cancellations: Vec<RpcWorkerCancellation>,
}

#[derive(Default)]
pub(in crate::domain::sink) struct RpcWorkerCleanupResult {
    pub(in crate::domain::sink) removed_registrations: usize,
    pub(in crate::domain::sink) removed_pending: usize,
    pub(in crate::domain::sink) pending_len: usize,
    pub(in crate::domain::sink) disconnect_deliveries: Vec<RpcPendingErrorDelivery>,
}

pub(in crate::domain::sink) struct RpcPendingTimeoutResult {
    pub(in crate::domain::sink) removed_pending: usize,
    pub(in crate::domain::sink) pending_len: usize,
    pub(in crate::domain::sink) closed_caller_drops: usize,
    pub(in crate::domain::sink) timeout_deliveries: Vec<RpcPendingErrorDelivery>,
    /// Calls that timed out here. Ingress counts the timeouts that it answers.
    pub(in crate::domain::sink) timed_out_requests: usize,
    pub(in crate::domain::sink) cancellations: Vec<RpcWorkerCancellation>,
    pub(in crate::domain::sink) close_worker_sessions:
        Vec<(fitz_core::runtime::routing::RouteFamily, u64)>,
}

pub(in crate::domain::sink) struct RpcWorkerCancellation {
    pub(in crate::domain::sink) family: fitz_core::runtime::routing::RouteFamily,
    pub(in crate::domain::sink) correlation_id: uuid::Uuid,
    pub(in crate::domain::sink) worker_session_id: u64,
    pub(in crate::domain::sink) reason: RpcCancellationReason,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::domain::sink) enum RpcCancellationDisposition {
    QueuedRemoved,
    Dispatched {
        worker_session_id: u64,
        supports_cancellation: bool,
    },
    /// The worker already confirmed cleanup, so there is nothing left to stop.
    WorkerFinished,
    AlreadyCancelled,
    UnauthorizedOrUnknown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::domain::sink) enum RpcCancellationAckDisposition {
    /// The call had ended for its caller; it left the table and freed its slot.
    Released,
    /// The call is still live; its slot is freed as soon as it ends.
    Recorded,
    Rejected,
}

/// What ending a dispatched call for its caller did to the worker's slot.
pub(in crate::domain::sink) enum RpcEndedCall {
    /// The call left the table and its slot is free.
    Released,
    /// The worker may still run the call, so it keeps the slot until it confirms
    /// cleanup. It must be sent this cancellation.
    Stopping(RpcWorkerCancellation),
}

pub(in crate::domain::sink) struct RpcQueuedDispatch {
    pub(in crate::domain::sink) request: crate::domain::protocol::RpcRequest,
    pub(in crate::domain::sink) registration: RpcWorkerDispatch,
    pub(in crate::domain::sink) expires_at: Instant,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(usize)]
pub(in crate::domain::sink) enum RpcRequestRejection {
    Duplicate,
    NoWorkers,
    GlobalCapacityFull,
    RouteCapacityFull,
    Expired,
    TooLarge,
    QueueBytesFull,
}

pub(in crate::domain::sink) enum RpcRequestDispatch {
    Rejected {
        request: crate::domain::protocol::RpcRequest,
        reason: RpcRequestRejection,
    },
    Queued {
        route: Route,
        correlation_id: uuid::Uuid,
        live_request_count: usize,
    },
    Immediate {
        request: crate::domain::protocol::RpcRequest,
        registration: RpcWorkerDispatch,
        expires_at: Instant,
    },
}
