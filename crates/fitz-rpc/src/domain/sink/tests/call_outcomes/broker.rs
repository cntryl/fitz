//! The broker, caller and worker that the outcome tests drive.

use super::*;
use crate::domain::metrics::{
    METRIC_CANCELLED_TOTAL, METRIC_FAILURE_TOTAL, METRIC_REQUESTS_TOTAL, METRIC_SUCCESS_TOTAL,
};
use crate::domain::protocol::RpcClientRequestIngress;
use crate::domain::{RpcClientRequest, RpcResponse};
use fitz_core::observability::metrics::MetricsCollector;

pub(super) fn family() -> RouteFamily {
    RouteFamily::new(1)
}

/// Takes what it is given until it is told which error to return instead.
#[derive(Default)]
pub(super) struct Inbox {
    pub(super) error: parking_lot::Mutex<Option<DeliveryError>>,
}

impl MailboxSink for Inbox {
    fn deliver(&self, _envelope: Envelope) -> Result<(), DeliveryError> {
        self.error.lock().clone().map_or(Ok(()), Err)
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.deliver(envelope)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Totals {
    pub(super) requests: u64,
    pub(super) successes: u64,
    pub(super) failures: u64,
    pub(super) cancelled: u64,
    pub(super) open: u64,
}

/// One route with at most one worker, and one caller.
pub(super) struct Broker {
    pub(super) admin: Arc<crate::control::admin::AdminReadModel>,
    pub(super) sink: RpcDomain,
    pub(super) metrics: MetricsCollector,
    pub(super) route: Route,
    pub(super) caller: Arc<Inbox>,
    pub(super) worker: Arc<Inbox>,
}

impl Broker {
    /// Start a broker whose route has room for one waiting call.
    pub(super) fn start() -> Self {
        Self::with_queue(1)
    }

    pub(super) fn with_queue(waiting_calls: usize) -> Self {
        let router = Arc::new(Router::new());
        let metrics = MetricsCollector::new();
        // The other family keeps the broker running when this one fails.
        let families = [family(), RouteFamily::new(2)];
        let admin = crate::control::admin::AdminReadModel::new();
        let sink = RpcDomain::new_with_families(router.clone(), admin.clone(), &families)
            .with_route_pending_capacity(waiting_calls)
            .with_metrics(metrics.clone());
        let caller = Arc::new(Inbox::default());
        let worker = Arc::new(Inbox::default());
        router.register(session_inbox_address(family(), CALLER), caller.clone());
        router.register(session_inbox_address(family(), WORKER), worker.clone());
        Self {
            admin,
            sink,
            metrics,
            route: Route::new("rpc://acme/work/jobs/run"),
            caller,
            worker,
        }
    }

    /// Register a worker that takes one call at a time.
    pub(super) fn worker(&self, supports_cancellation: bool) {
        self.sink.register_registration_for_tests(
            test_rpc_worker(family(), &self.route, WORKER)
                .with_cancellation_support(supports_cancellation),
        );
    }

    pub(super) fn envelope(
        session_id: u64,
        message_type: u16,
        message: Result<RpcMessage, RpcDecodeError>,
        payload: Vec<u8>,
        received_at: Instant,
    ) -> Envelope {
        let meta = fitz_core::runtime::ClientFrameMeta::new(
            session_id,
            fitz_core::runtime::ClientChannel::Rpc,
            message_type,
            family(),
        );
        Envelope::from_route(
            session_inbox_address(family(), session_id),
            RouteAddress::new(family(), Route::new("rpc://inbound")),
            RpcClientRequestIngress {
                request: RpcClientRequest::new_with_payload(meta, message, payload.into()),
                received_at,
            },
        )
    }

    pub(super) fn deliver(&self, session_id: u64, message_type: u16, message: RpcMessage) {
        let envelope = Self::envelope(
            session_id,
            message_type,
            Ok(message),
            Vec::new(),
            Instant::now(),
        );
        // A family that failed or stopped returns an error.
        let _ = self.sink.deliver(envelope);
    }

    pub(super) fn request(&self, id: Uuid) -> RpcMessage {
        let body = Bytes::from_static(b"run");
        RpcMessage::Request(RpcRequest::new(family(), id, self.route.clone(), body))
    }

    pub(super) fn call(&self, id: Uuid) {
        self.deliver(CALLER, 302, self.request(id));
    }

    pub(super) fn call_envelope(&self, id: Uuid, received_at: Instant) -> Envelope {
        Self::envelope(CALLER, 302, Ok(self.request(id)), Vec::new(), received_at)
    }

    pub(super) fn call_received_at(&self, id: Uuid, received_at: Instant) {
        let call = self.call_envelope(id, received_at);
        self.sink.deliver(call).expect("deliver call");
    }

    /// Handle a call whose caller ingress has already told that it timed out.
    pub(super) fn call_answered_by_ingress(&self, id: Uuid) {
        self.late_call_answered_by_ingress(id, Instant::now());
    }

    pub(super) fn late_call_answered_by_ingress(&self, id: Uuid, received_at: Instant) {
        let call = self.call_envelope(id, received_at);
        assert!(call.try_claim_reply());
        self.sink.deliver(call).expect("deliver call");
    }

    pub(super) fn respond(&self, id: Uuid, seq: u64, body: Vec<u8>, stream_end: bool) {
        let id = self.sink.worker_correlation_for_tests(family(), id);
        let response = RpcResponse::chunk(id, seq, body.into(), stream_end);
        self.deliver(WORKER, 303, RpcMessage::Response(response));
    }

    pub(super) fn answer(&self, id: Uuid) {
        self.respond(id, 0, b"done".to_vec(), true);
    }

    pub(super) fn control(&self, session_id: u64, payload: Vec<u8>) {
        let message = Err(RpcDecodeError::StructurallyUndecodable(String::new()));
        let envelope = Self::envelope(session_id, 304, message, payload, Instant::now());
        self.sink.deliver(envelope).expect("deliver control");
    }

    pub(super) fn cancel(&self, id: Uuid) {
        self.control(CALLER, [[1].as_slice(), id.as_bytes(), &[1]].concat());
    }

    pub(super) fn confirm_cleanup(&self, id: Uuid) {
        let id = self.sink.worker_correlation_for_tests(family(), id);
        self.control(WORKER, [[3].as_slice(), id.as_bytes()].concat());
    }

    pub(super) fn disconnect(&self, session_id: u64) {
        self.sink
            .deliver_high_priority(Envelope::new(
                RouteAddress::new(family(), Route::new("rpc://cleanup")),
                fitz_core::runtime::SessionCleanup { session_id },
            ))
            .expect("clean up session");
    }

    pub(super) fn unregister(&self) {
        let worker_addr = RouteAddress::new(family(), self.route.clone());
        self.deliver(WORKER, 301, RpcMessage::UnregisterWorker { worker_addr });
    }

    pub(super) fn expire_calls(&self) {
        self.sink
            .expire_timed_out_requests_at(Instant::now() + TOO_LONG);
    }

    /// Call a worker that cannot take the call.
    pub(super) fn call_refused_by(&self, error: DeliveryError) {
        self.worker(true);
        *self.worker.error.lock() = Some(error);
        self.call(FIRST);
    }

    /// Let a waiting call reach a worker that cannot take it.
    pub(super) fn queued_call_refused_by(&self, error: DeliveryError) {
        self.worker(true);
        self.call(FIRST);
        self.call(SECOND);
        *self.worker.error.lock() = Some(error);
        self.answer(FIRST);
    }

    pub(super) fn fail_family(&self) {
        self.sink.panic_family_actor_for_failpoint(family());
        self.wait_until_failed();
    }

    pub(super) fn wait_until_failed(&self) {
        self.wait_until(Self::has_failed);
    }

    pub(super) fn wait_until(&self, reached: impl Fn(&Self) -> bool) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while !reached(self) {
            assert!(Instant::now() < deadline, "waited too long");
            std::thread::yield_now();
        }
    }

    pub(super) fn has_failed(&self) -> bool {
        !self
            .sink
            .family_health_snapshot()
            .failed_families
            .is_empty()
    }

    pub(super) fn totals(&self) -> Totals {
        let open = if self.has_failed() || !self.sink.is_actor_running() {
            0
        } else {
            self.sink
                .inspect_primary_state_for_tests(|state| state.waiting_callers().len())
        };
        Totals {
            requests: self.metrics.counter_get(METRIC_REQUESTS_TOTAL),
            successes: self.metrics.counter_get(METRIC_SUCCESS_TOTAL),
            failures: self.metrics.counter_get(METRIC_FAILURE_TOTAL),
            cancelled: self.metrics.counter_get(METRIC_CANCELLED_TOTAL),
            open: open as u64,
        }
    }
}
