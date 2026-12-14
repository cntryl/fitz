//! Common response envelope handling for domain benchmark drivers.

use super::types::BenchFailure;
use fitz::protocol::payload_codec::PayloadDecoder;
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

pub(super) fn require_ok(body: &[u8], operation: &str) -> Result<(), BenchFailure> {
    if body.first() == Some(&0) {
        return Ok(());
    }
    let (code, message) = fitz::protocol::error_codes::decode_error_body(body)
        .map_err(|error| malformed_error(body, operation, &error))?;
    Err(BenchFailure::domain_error(format!(
        "{operation} failed: code {code}: {message}"
    )))
}

pub(super) fn error_code(body: &[u8], operation: &str) -> Result<u32, BenchFailure> {
    fitz::protocol::error_codes::decode_error_body(body)
        .map(|(code, _)| u32::from(code))
        .map_err(|error| malformed_error(body, operation, &error))
}

fn malformed_error(body: &[u8], operation: &str, error: &str) -> BenchFailure {
    BenchFailure::validation(format!(
        "malformed {operation} error response ({} bytes, prefix {:02X?}): {error}",
        body.len(),
        &body[..body.len().min(128)]
    ))
}

pub(super) fn complete(decoder: &PayloadDecoder<'_>) -> Result<(), BenchFailure> {
    if decoder.is_complete() {
        Ok(())
    } else {
        Err(BenchFailure::validation("trailing response payload bytes"))
    }
}

pub(super) fn empty_success(body: &[u8], operation: &str) -> Result<(), BenchFailure> {
    require_ok(body, operation)?;
    if body == [0] {
        Ok(())
    } else {
        Err(BenchFailure::validation("expected only the success status"))
    }
}
