//! Wire validation and the single outstanding worker reply for an RPC lane.

use super::response::{body_for, complete};
use super::types::BenchFailure;
use bytes::Bytes;
use fitz::protocol::error_codes::{decode_wire_error, rpc};
use fitz::protocol::payload_codec::PayloadDecoder;
use fitz::protocol::wire2::envelope::{Effect, ErrorClass};
use fitz_e2e::testkit::TestClient;
use std::time::Duration;
use uuid::Uuid;

pub(super) fn frame_uuid(body: &[u8]) -> Result<Uuid, BenchFailure> {
    Uuid::from_slice(
        body.get(..16)
            .ok_or_else(|| BenchFailure::validation("missing RPC correlation UUID"))?,
    )
    .map_err(|error| BenchFailure::validation(error.to_string()))
}

pub(super) fn validate_rpc_worker_request(
    body: &[u8],
    route: &str,
    expected: &[u8],
) -> Result<Uuid, BenchFailure> {
    let correlation = frame_uuid(body)?;
    let fields = &body[16..];
    let mut decoder = PayloadDecoder::new(fields);
    let delivered_route = decoder.get_string_ref().map_err(BenchFailure::validation)?;
    let delivered_body = decoder
        .get_bytes_range()
        .map_err(BenchFailure::validation)?;
    // The broker always sends a budget on worker deliveries, including zero.
    if decoder.get_u8().map_err(BenchFailure::validation)? != 1 {
        return Err(BenchFailure::validation(
            "expected RPC worker budget presence byte 1",
        ));
    }
    if decoder.get_u32().map_err(BenchFailure::validation)? > 86_400_000 {
        return Err(BenchFailure::validation(
            "RPC worker budget exceeds 24 hours",
        ));
    }
    complete(&decoder)?;
    if delivered_route != route || &fields[delivered_body] != expected {
        return Err(BenchFailure::verification(
            "RPC worker received a different route or lane/sequence/payload",
        ));
    }
    Ok(correlation)
}

pub(super) fn require_rpc_busy(body: &[u8], operation: &str) -> Result<(), BenchFailure> {
    let error = decode_wire_error(body).map_err(BenchFailure::validation)?;
    if error.code == rpc::ERR_BUSY
        && error.class == ErrorClass::Busy
        && error.effect == Effect::NotApplied
    {
        return Ok(());
    }
    Err(BenchFailure::domain_error(format!(
        "{operation} failed with {} ({:?}): {}",
        error.code, error.effect, error.message
    )))
}

pub(super) async fn send_reply(
    worker: &mut TestClient,
    caller: &mut TestClient,
    reply: Bytes,
) -> Result<(Bytes, u64), BenchFailure> {
    // A rejected 303 goes to the worker. The original call stays pending.
    // Keep the same caller read alive across retries, including during backoff.
    let terminal = caller.recv_frame_bytes_without_timeout();
    tokio::pin!(terminal);
    let mut rejections = 0_u64;
    loop {
        worker
            .send_frame_bytes(reply.clone())
            .await
            .map_err(BenchFailure::transport)?;
        tokio::select! {
            biased;
            frame = &mut terminal => {
                return Ok((frame.map_err(BenchFailure::transport)?, rejections));
            }
            frame = worker.recv_frame_bytes_without_timeout() => {
                let frame = frame.map_err(BenchFailure::transport)?;
                require_rpc_busy(body_for(&frame, 303)?, "RPC worker reply")?;
                rejections += 1;
            }
        }
        if let Ok(frame) = tokio::time::timeout(Duration::from_millis(5), &mut terminal).await {
            return Ok((frame.map_err(BenchFailure::transport)?, rejections));
        }
    }
}
