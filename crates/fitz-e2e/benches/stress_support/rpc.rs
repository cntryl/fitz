//! One live RPC exchange per lane. The worker echoes its dispatch UUID and
//! receives a remaining budget even though it declines cancellation controls.

use super::{body_for, finish, payload};
use crate::stress_support::rpc_exchange::{
    frame_uuid, require_rpc_busy, send_reply, validate_rpc_worker_request,
};
use crate::stress_support::types::{BenchFailure, StepOutcome};
use bytes::Bytes;
use fitz::benchkit::{build_rpc_request, build_rpc_response_frame_bytes, build_rpc_subscribe};
use fitz::protocol::error_codes::{decode_error_body, rpc};
use fitz::protocol::payload_codec::{PayloadDecoder, PayloadEncoder};
use fitz_e2e::testkit::transport::FrameBuilder;
use fitz_e2e::testkit::TestClient;
use std::net::SocketAddr;
use std::time::Duration;
use uuid::Uuid;

const SETUP_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) struct RpcDriver {
    pub(in crate::stress_support) replaced: bool,
    worker: TestClient,
    caller: TestClient,
    route: String,
    lane: usize,
    serial: u64,
}

struct Response {
    body: Bytes,
}

enum FirstFrame {
    Worker(Bytes),
    Caller(Bytes),
}

impl RpcDriver {
    pub(super) async fn connect(addr: SocketAddr, lane: usize) -> Result<Self, BenchFailure> {
        match tokio::time::timeout(SETUP_TIMEOUT, Self::open(addr, lane, false)).await {
            Ok(result) => result,
            // Abandon the original sockets and route. A late registration or
            // reply from the setup probe must never reach the replacement.
            Err(_) => Self::open(addr, lane, true).await,
        }
    }

    async fn open(addr: SocketAddr, lane: usize, replaced: bool) -> Result<Self, BenchFailure> {
        let suffix = if replaced { "-replacement" } else { "" };
        let route = format!("rpc://stress-bench/load/lane-{lane}{suffix}");
        let mut worker = TestClient::new(addr)
            .await
            .map_err(BenchFailure::transport)?;
        let caller = TestClient::new(addr)
            .await
            .map_err(BenchFailure::transport)?;
        worker
            .send_frame(&build_rpc_subscribe(&route))
            .await
            .map_err(BenchFailure::transport)?;
        let frame = worker
            .recv_frame_bytes_without_timeout()
            .await
            .map_err(BenchFailure::transport)?;
        require_registration_success(&frame, 300)?;
        let mut driver = Self {
            replaced,
            worker,
            caller,
            route,
            lane,
            serial: 0,
        };
        driver.verify().await?;
        Ok(driver)
    }

    pub(super) async fn step(&mut self, sequence: u64) -> Result<StepOutcome, BenchFailure> {
        let expected = payload(*b"stress-bench", self.lane, sequence, &mut self.serial)?;
        let request_frame = build_rpc_request(&self.route, &expected);
        let caller_uuid = frame_uuid(body_for(&request_frame, 302)?)?;
        self.caller
            .send_frame(&request_frame)
            .await
            .map_err(BenchFailure::transport)?;
        // A rejection answers the caller without dispatching a worker request.
        // Neither connection has another outstanding operation at this boundary.
        let first = tokio::select! {
            frame = self.worker.recv_frame_bytes_without_timeout() => {
                FirstFrame::Worker(frame.map_err(BenchFailure::transport)?)
            }
            frame = self.caller.recv_frame_bytes_without_timeout() => {
                FirstFrame::Caller(frame.map_err(BenchFailure::transport)?)
            }
        };
        let worker_frame = match first {
            FirstFrame::Caller(frame) => {
                let response = parse_response(&frame, caller_uuid)?;
                require_rpc_busy(&response.body, "RPC request")?;
                return Ok(StepOutcome::CapacityRejected(u32::from(rpc::ERR_BUSY)));
            }
            FirstFrame::Worker(frame) => frame,
        };
        let worker_uuid =
            validate_rpc_worker_request(body_for(&worker_frame, 302)?, &self.route, &expected)?;
        let reply = build_rpc_response_frame_bytes(worker_uuid, expected.clone());
        let (frame, rejections) = send_reply(&mut self.worker, &mut self.caller, reply).await?;
        let response = parse_response(&frame, caller_uuid)?;
        if response.body != expected {
            if let Ok((code, message)) = decode_error_body(&response.body) {
                return Err(BenchFailure::domain_error(format!(
                    "RPC failed after dispatch with {code}: {message}"
                )));
            }
            return Err(BenchFailure::verification(
                "RPC response body did not match the dispatched lane/sequence/payload",
            ));
        }
        Ok(if rejections == 0 {
            StepOutcome::Completed
        } else {
            StepOutcome::CompletedWithCapacityRejections {
                code: u32::from(rpc::ERR_BUSY),
                count: rejections,
            }
        })
    }

    pub(super) async fn verify(&mut self) -> Result<u64, BenchFailure> {
        if !self.step(u64::MAX).await?.is_completed() {
            return Err(BenchFailure::verification(
                "RPC readiness/recovery probe did not complete",
            ));
        }
        // A real dispatched request and terminal reply were decoded and compared.
        Ok(2)
    }

    pub(super) async fn close(mut self) -> Result<(), BenchFailure> {
        let unregister = async {
            let mut payload = PayloadEncoder::new();
            payload.put_string(&self.route);
            let mut frame = FrameBuilder::new();
            frame.encode_field(301, &payload.finish());
            self.worker
                .send_frame(&frame.build())
                .await
                .map_err(BenchFailure::transport)?;
            let response = self
                .worker
                .recv_frame_bytes_without_timeout()
                .await
                .map_err(BenchFailure::transport)?;
            require_registration_success(&response, 301)
        }
        .await;
        let (worker, caller) = tokio::join!(self.worker.close(), self.caller.close());
        unregister?;
        worker.map_err(BenchFailure::transport)?;
        caller.map_err(BenchFailure::transport)
    }
}

fn require_registration_success(frame: &[u8], expected_type: u16) -> Result<(), BenchFailure> {
    let mut decoder = PayloadDecoder::new(body_for(frame, expected_type)?);
    if decoder.get_u8().map_err(BenchFailure::validation)? != 0 {
        return Err(BenchFailure::verification("RPC registration was rejected"));
    }
    if !decoder
        .get_bytes()
        .map_err(BenchFailure::validation)?
        .is_empty()
    {
        return Err(BenchFailure::validation("unexpected RPC registration data"));
    }
    finish(&decoder)
}

fn parse_response(frame: &[u8], expected_uuid: Uuid) -> Result<Response, BenchFailure> {
    let body = body_for(frame, 303)?;
    let correlation = frame_uuid(body)?;
    let mut decoder = PayloadDecoder::new(&body[16..]);
    let seq = decoder.get_u64().map_err(BenchFailure::validation)?;
    let flags = decoder.get_u8().map_err(BenchFailure::validation)?;
    let response_body = decoder.get_bytes().map_err(BenchFailure::validation)?;
    finish(&decoder)?;
    if correlation != expected_uuid || seq != 0 || flags != 1 {
        return Err(BenchFailure::verification(
            "RPC response UUID, sequence, or terminal flag was invalid",
        ));
    }
    Ok(Response {
        body: response_body,
    })
}
