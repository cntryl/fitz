//! RPC domain codec - request/response operations
//!
//! Encodes and decodes RPC payloads.
//! Supports Subscribe, Unsubscribe, Request, Response operations.
//!
//! `route_family` is a server-internal concept supplied by the session layer
//! — it never appears on the wire.

use crate::domain::protocol::{
    RpcClientResponseBody, RpcDecodeError, RpcMessage, RpcRequest, RpcResponse,
};
use crate::wire::frame_context::FrameContext;
use crate::wire::payload_codec::{PayloadDecoder, PayloadEncoder};
use bytes::{BufMut, Bytes, BytesMut};
use fitz_core::runtime::routing::{Route, RouteAddress, RouteFamily};
use uuid::Uuid;

const UUID_BYTES_LEN: usize = 16;
const U8_LEN: usize = 1;
const U32_LEN: usize = 4;
const U64_LEN: usize = 8;
const MAX_WORKER_CONCURRENCY: u32 = 1024;
const RPC_RESPONSE_FLAG_STREAM_END: u8 = 0x01;
const RPC_RESPONSE_FLAGS_SUPPORTED: u8 = RPC_RESPONSE_FLAG_STREAM_END;
const RPC_WORKER_CANCELLATION_SUPPORTED: u8 = 0x01;
pub(crate) const MAX_RPC_BUDGET_MILLIS: u32 = 86_400_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RpcCancellationReason {
    Explicit = 1,
    CallerDeadline = 2,
    CallerDisconnected = 3,
    BrokerDeadline = 4,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RpcCancellationMessage {
    CallerCancel {
        correlation_id: Uuid,
        reason: RpcCancellationReason,
    },
    WorkerCleanupAck {
        correlation_id: Uuid,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RpcCancellationResult {
    QueuedRemoved = 1,
    Forwarded = 2,
    WorkerUnsupported = 3,
    AlreadyTerminal = 4,
    UnauthorizedOrUnknown = 5,
    ForwardingFailed = 6,
}

fn encoded_bytes_len(len: usize) -> usize {
    U32_LEN + len
}

fn encoded_string_len(value: &str) -> usize {
    encoded_bytes_len(value.len())
}

fn put_u32_len(buf: &mut BytesMut, len: usize) {
    buf.put_u32(u32::try_from(len).unwrap_or(u32::MAX));
}

fn put_payload_bytes(buf: &mut BytesMut, value: &[u8]) {
    put_u32_len(buf, value.len());
    buf.put_slice(value);
}

fn put_payload_string(buf: &mut BytesMut, value: &str) {
    put_u32_len(buf, value.len());
    buf.put_slice(value.as_bytes());
}

fn put_uuid(buf: &mut BytesMut, correlation_id: &Uuid) {
    buf.put_slice(correlation_id.as_bytes());
}

fn put_uuid_encoder(enc: &mut PayloadEncoder, correlation_id: &Uuid) {
    let bytes = correlation_id.as_bytes();
    let mut high = [0u8; 8];
    let mut low = [0u8; 8];
    high.copy_from_slice(&bytes[..8]);
    low.copy_from_slice(&bytes[8..]);
    enc.put_u64(u64::from_be_bytes(high));
    enc.put_u64(u64::from_be_bytes(low));
}

fn get_uuid(dec: &mut PayloadDecoder<'_>) -> Result<Uuid, String> {
    let high = dec.get_u64()?.to_be_bytes();
    let low = dec.get_u64()?.to_be_bytes();
    let mut uuid_bytes = [0u8; UUID_BYTES_LEN];
    uuid_bytes[..8].copy_from_slice(&high);
    uuid_bytes[8..].copy_from_slice(&low);
    Ok(Uuid::from_bytes(uuid_bytes))
}

fn skip_uuid(dec: &mut PayloadDecoder<'_>) -> Result<(), String> {
    dec.get_u64()?;
    dec.get_u64()?;
    Ok(())
}

fn put_error_body(buf: &mut BytesMut, code: u16, message: &str) {
    buf.put_slice(&crate::wire::error_codes::encode_error_body(code, message));
}

fn payload_buffer(payload_len: usize) -> BytesMut {
    BytesMut::with_capacity(payload_len)
}

/// Return the exact payload size for a standard RPC client response body.
#[must_use]
pub fn response_body_capacity(response: &RpcClientResponseBody) -> usize {
    match response {
        RpcClientResponseBody::Ok { data } => U8_LEN + encoded_bytes_len(data.len()),
        RpcClientResponseBody::CodeError { message, .. }
        | RpcClientResponseBody::Error(message) => error_body_capacity(message),
    }
}

/// Return the exact payload size for a standard Fitz error body.
#[must_use]
pub fn error_body_capacity(message: &str) -> usize {
    // status, u16 code, class, effect, u32 length, message
    1 + 2 + 1 + 1 + 4 + message.len()
}

/// Return the exact payload size for an RPC request delivery payload.
#[must_use]
pub fn request_payload_capacity(request: &RpcRequest) -> usize {
    // uuid, route, body, and the budget presence byte
    UUID_BYTES_LEN
        + encoded_string_len(request.route.as_str())
        + encoded_bytes_len(request.body.len())
        + U8_LEN
}

/// Return the exact payload size of `request` as a worker receives it.
///
/// Every delivery carries a remaining budget, so it is four bytes longer than
/// a caller's request without one.
#[must_use]
pub fn worker_request_payload_len(request: &RpcRequest) -> usize {
    request_payload_capacity(request) + U32_LEN
}

/// Return the exact payload size for an RPC response message payload.
#[must_use]
pub fn response_message_capacity(response: &RpcResponse) -> usize {
    UUID_BYTES_LEN + U64_LEN + U8_LEN + encoded_bytes_len(response.body.len())
}

/// Return the exact payload size for an RPC terminal error response payload.
#[must_use]
pub fn terminal_error_response_message_capacity(message: &str) -> usize {
    UUID_BYTES_LEN + U64_LEN + U8_LEN + encoded_bytes_len(error_body_capacity(message))
}

/// Parse an incoming RPC payload.
///
/// `route_family` is injected by the session layer — it is never read
/// from the wire payload.
///
/// # Errors
///
/// Returns an error when the RPC message type is unsupported or the payload
/// cannot be decoded as the requested RPC operation.
pub fn parse_request(
    ctx: &FrameContext,
    payload: &[u8],
    route_family: RouteFamily,
) -> Result<RpcMessage, RpcDecodeError> {
    let mut dec = PayloadDecoder::new(payload);

    match ctx.msg_type.0 {
        300 => parse_subscribe(&mut dec, route_family),
        301 => parse_unsubscribe(&mut dec, route_family),
        302 => parse_rpc_request(&mut dec, route_family),
        303 => parse_rpc_response(&mut dec),
        304 => Err(RpcDecodeError::from(
            "Unsupported RPC operation: 304".to_string(),
        )),
        _ => Err(RpcDecodeError::from(format!(
            "Unknown operation: {}",
            ctx.msg_type.0
        ))),
    }
}

/// Extract the request route or worker address needed for authorization.
///
/// # Errors
///
/// Returns an error when the payload is malformed, has trailing data, or the
/// message type is unsupported for RPC authorization extraction.
pub fn extract_auth_route(
    msg_type: u16,
    payload: &[u8],
) -> Result<Option<std::borrow::Cow<'_, str>>, String> {
    let mut dec = PayloadDecoder::new(payload);

    let route = match msg_type {
        300 => {
            let route = dec.get_string_ref()?;
            let max_concurrent = dec.get_u32()?;
            validate_max_concurrent(max_concurrent)?;
            parse_registration_flags(&mut dec)?;
            Ok(Some(route))
        }
        301 => {
            let route = dec.get_string_ref()?;
            if !dec.is_complete() {
                return Err("Trailing data in message".to_string());
            }
            Ok(Some(route))
        }
        302 => {
            skip_uuid(&mut dec)?;
            let route = dec.get_string_ref()?;
            dec.skip_bytes()?;
            parse_optional_budget(&mut dec)?;
            Ok(Some(route))
        }
        303 | 304 => Ok(None),
        _ => Err(format!("Unknown operation: {msg_type}")),
    }?;
    route
        .map(|route| {
            crate::wire::auth_route::canonicalize("rpc", route, crate::domain::canonical_auth_route)
        })
        .transpose()
}

/// Encode a domain response payload.
#[must_use]
pub fn encode_response(response: &RpcClientResponseBody) -> Vec<u8> {
    let mut enc = PayloadEncoder::with_capacity(response_body_capacity(response));
    encode_response_into(response, &mut enc)
}

/// Encode domain response into a reusable payload encoder.
pub fn encode_response_into(response: &RpcClientResponseBody, enc: &mut PayloadEncoder) -> Vec<u8> {
    enc.clear();

    match response {
        RpcClientResponseBody::Ok { data } => {
            enc.put_u8(0); // success flag
            enc.put_bytes(data);
        }
        RpcClientResponseBody::CodeError { code, message } => {
            return encode_error_body_into(*code, message, enc);
        }
        RpcClientResponseBody::Error(e) => {
            return encode_error_body_into(
                crate::wire::error_codes::rpc::ERR_BACKEND_ERROR,
                e,
                enc,
            );
        }
    }

    enc.finish()
}

/// Encode a standard RPC error body with numeric code and message.
#[must_use]
pub fn encode_error_body(code: u16, message: &str) -> Vec<u8> {
    let mut enc = PayloadEncoder::with_capacity(error_body_capacity(message));
    encode_error_body_into(code, message, &mut enc)
}

/// Encode a standard RPC error body into a reusable payload encoder.
pub fn encode_error_body_into(code: u16, message: &str, enc: &mut PayloadEncoder) -> Vec<u8> {
    crate::wire::error_codes::encode_error_body_into(code, message, enc)
}

/// Decode a standard RPC error body with numeric code and message.
///
/// # Errors
///
/// Returns an error when the error payload is truncated or malformed.
pub fn decode_error_body(payload: &[u8]) -> Result<(u16, String), String> {
    crate::wire::error_codes::decode_error_body(payload)
}

/// Extract only the fixed-width request correlation ID from an RPC REQUEST
/// payload.
///
/// This is intentionally narrower than full request parsing so submit-time
/// failures can still be correlated when later fields are malformed.
///
/// # Errors
///
/// Returns an error when the payload is too short to contain the UUID.
pub fn extract_request_correlation_id(payload: &[u8]) -> Result<Uuid, String> {
    if payload.len() < UUID_BYTES_LEN {
        return Err("RPC request payload too short for correlation_id".to_string());
    }

    let mut uuid_bytes = [0u8; UUID_BYTES_LEN];
    uuid_bytes.copy_from_slice(&payload[..UUID_BYTES_LEN]);
    Ok(Uuid::from_bytes(uuid_bytes))
}

// ===== Helper Parsers =====

fn validate_max_concurrent(max_concurrent: u32) -> Result<usize, String> {
    if max_concurrent == 0 {
        return Err("RPC worker max_concurrent must be greater than zero".to_string());
    }
    if max_concurrent > MAX_WORKER_CONCURRENCY {
        return Err(format!(
            "RPC worker max_concurrent must be <= {MAX_WORKER_CONCURRENCY}"
        ));
    }

    Ok(max_concurrent as usize)
}

/// Wire format: `[string worker_addr][u32 max_concurrent]`
fn parse_subscribe(
    dec: &mut PayloadDecoder,
    route_family: RouteFamily,
) -> Result<RpcMessage, RpcDecodeError> {
    let pattern = dec.get_string_ref()?;
    fitz_core::runtime::DomainKind::Rpc
        .descriptor()
        .compile_registration_pattern(pattern)
        .map_err(RpcDecodeError::invalid_registration_pattern)?;
    let worker_addr = RouteAddress::new(route_family, Route::new(pattern));
    let max_concurrent = validate_max_concurrent(dec.get_u32()?)?;

    parse_registration_flags(dec)?;

    Ok(RpcMessage::RegisterWorker {
        worker_addr,
        max_concurrent,
    })
}

/// Wire format: `[string worker_addr]`
fn parse_unsubscribe(
    dec: &mut PayloadDecoder,
    route_family: RouteFamily,
) -> Result<RpcMessage, RpcDecodeError> {
    let pattern = dec.get_string_ref()?;
    fitz_core::runtime::DomainKind::Rpc
        .descriptor()
        .compile_registration_pattern(pattern)
        .map_err(RpcDecodeError::invalid_registration_pattern)?;
    let worker_addr = RouteAddress::new(route_family, Route::new(pattern));

    if !dec.is_complete() {
        return Err("Trailing data in message".to_string().into());
    }

    Ok(RpcMessage::UnregisterWorker { worker_addr })
}

/// Wire format: `[uuid16 correlation_id][string route][bytes body]`
fn parse_rpc_request(
    dec: &mut PayloadDecoder,
    route_family: RouteFamily,
) -> Result<RpcMessage, RpcDecodeError> {
    let correlation_id = get_uuid(dec)?;
    let route_value = dec.get_string_ref()?;
    let compiled = fitz_core::runtime::DomainKind::Rpc
        .descriptor()
        .compile_registration_pattern(route_value)
        .map_err(RpcDecodeError::invalid_call_route)?;
    if compiled.is_wildcard() {
        return Err(RpcDecodeError::invalid_call_route(
            "RPC call route must be concrete",
        ));
    }
    let route = Route::new(route_value);
    let body = dec.get_bytes()?;

    parse_optional_budget(dec)?;

    Ok(RpcMessage::Request(RpcRequest::new(
        route_family,
        correlation_id,
        route,
        body,
    )))
}

fn parse_registration_flags(dec: &mut PayloadDecoder<'_>) -> Result<bool, String> {
    // `[u8 flags]` closes every worker registration. Bit 0 says the worker
    // accepts cancellation controls and remaining budgets; the other bits
    // are reserved and rejected.
    let flags = dec.get_u8()?;
    if flags & !RPC_WORKER_CANCELLATION_SUPPORTED != 0 {
        return Err(format!("Unsupported RPC registration flags: {flags:#04x}"));
    }
    if !dec.is_complete() {
        return Err("Trailing data in RPC registration".to_string());
    }
    Ok(flags & RPC_WORKER_CANCELLATION_SUPPORTED != 0)
}

fn parse_optional_budget(dec: &mut PayloadDecoder<'_>) -> Result<Option<u32>, String> {
    // `[u8 present][u32 remaining_budget_ms]?` closes every request.
    let remaining_budget_ms = match dec.get_u8()? {
        0 => None,
        1 => {
            let budget = dec.get_u32()?;
            if budget > MAX_RPC_BUDGET_MILLIS {
                return Err(format!(
                    "RPC remaining budget exceeds {MAX_RPC_BUDGET_MILLIS} milliseconds"
                ));
            }
            Some(budget)
        }
        other => return Err(format!("Invalid RPC budget presence byte: {other}")),
    };
    if !dec.is_complete() {
        return Err("Trailing data in RPC request".to_string());
    }
    Ok(remaining_budget_ms)
}

pub(crate) fn extract_registration_cancellation_support(
    payload: &[u8],
) -> Result<bool, RpcDecodeError> {
    let mut dec = PayloadDecoder::new(payload);
    dec.get_string_ref()?;
    dec.get_u32()?;
    parse_registration_flags(&mut dec).map_err(RpcDecodeError::from)
}

pub(crate) fn extract_request_remaining_budget_ms(
    payload: &[u8],
) -> Result<Option<u32>, RpcDecodeError> {
    let mut dec = PayloadDecoder::new(payload);
    skip_uuid(&mut dec)?;
    dec.get_string_ref()?;
    dec.skip_bytes()?;
    parse_optional_budget(&mut dec).map_err(RpcDecodeError::from)
}

///
/// # Errors
/// Returns an error if the cancellation payload is invalid.
pub fn parse_cancellation_message(
    payload: &[u8],
) -> Result<RpcCancellationMessage, RpcDecodeError> {
    let mut dec = PayloadDecoder::new(payload);
    let kind = dec.get_u8()?;
    let correlation_id = get_uuid(&mut dec)?;
    let message = match kind {
        1 => {
            let reason = match dec.get_u8()? {
                1 => RpcCancellationReason::Explicit,
                2 => RpcCancellationReason::CallerDeadline,
                value => return Err(format!("Unknown RPC cancellation reason: {value}").into()),
            };
            RpcCancellationMessage::CallerCancel {
                correlation_id,
                reason,
            }
        }
        3 => RpcCancellationMessage::WorkerCleanupAck { correlation_id },
        value => return Err(format!("Unknown RPC cancellation message kind: {value}").into()),
    };
    if !dec.is_complete() {
        return Err("Trailing data in RPC cancellation message"
            .to_string()
            .into());
    }
    Ok(message)
}

fn cancellation_control_frame(
    message_type: u16,
    kind: u8,
    correlation_id: &Uuid,
    trailing: Option<u8>,
) -> Bytes {
    let payload_len = UUID_BYTES_LEN + 1 + usize::from(trailing.is_some());
    let mut buf = payload_buffer(payload_len);
    buf.put_u8(kind);
    put_uuid(&mut buf, correlation_id);
    if let Some(value) = trailing {
        buf.put_u8(value);
    }
    Bytes::from(crate::wire::wire2::header::encode_message(
        message_type,
        crate::wire::wire2::header::HeaderFlags::none(),
        None,
        &buf,
    ))
}

pub(crate) fn encode_worker_cancel_frame(
    correlation_id: &Uuid,
    reason: RpcCancellationReason,
) -> Bytes {
    cancellation_control_frame(305, 2, correlation_id, Some(reason as u8))
}

#[cfg(test)]
pub(crate) fn encode_cancel_ack_frame(correlation_id: &Uuid) -> Bytes {
    cancellation_control_frame(304, 3, correlation_id, None)
}

#[must_use]
pub fn encode_cancel_result_frame(correlation_id: &Uuid, result: RpcCancellationResult) -> Bytes {
    cancellation_control_frame(305, 4, correlation_id, Some(result as u8))
}

fn parse_rpc_response(dec: &mut PayloadDecoder) -> Result<RpcMessage, RpcDecodeError> {
    let correlation_id = get_uuid(dec)?;
    let seq = dec.get_u64()?;
    let flags = dec.get_u8()?;
    if flags & !RPC_RESPONSE_FLAGS_SUPPORTED != 0 {
        return Err(format!("Unsupported RPC response flags: {flags:#04x}").into());
    }
    let body = dec.get_bytes()?;
    let stream_end = flags & RPC_RESPONSE_FLAG_STREAM_END != 0;

    if !dec.is_complete() {
        return Err("Trailing data in message".to_string().into());
    }

    Ok(RpcMessage::Response(RpcResponse {
        correlation_id,
        seq,
        body,
        stream_end,
    }))
}

// ===== Encoders for Outbound Messages =====

/// Encode an RPC request payload directly from `RpcRequest` for dispatch to a worker.
pub fn encode_request_into(request: &RpcRequest, enc: &mut PayloadEncoder) -> Vec<u8> {
    encode_request_fields_into(
        &request.correlation_id,
        &request.route,
        &request.body,
        None,
        enc,
    )
}

/// Encode a caller request that states its remaining budget.
pub fn encode_request_with_budget_into(
    request: &RpcRequest,
    remaining_budget_ms: u32,
    enc: &mut PayloadEncoder,
) -> Vec<u8> {
    encode_request_fields_into(
        &request.correlation_id,
        &request.route,
        &request.body,
        Some(remaining_budget_ms),
        enc,
    )
}

fn encode_request_fields_into(
    correlation_id: &Uuid,
    route: &Route,
    body: &[u8],
    remaining_budget_ms: Option<u32>,
    enc: &mut PayloadEncoder,
) -> Vec<u8> {
    enc.clear();
    put_uuid_encoder(enc, correlation_id);
    enc.put_string(route.as_str());
    enc.put_bytes(body);
    match remaining_budget_ms {
        Some(budget) => {
            enc.put_u8(1);
            enc.put_u32(budget);
        }
        None => enc.put_u8(0),
    }
    enc.finish()
}

/// Encode RPC RESPONSE from worker to route (message type 303)
///
/// Wire format: `[uuid16 correlation_id][u64 seq][u8 flags][bytes body]`
pub fn encode_response_message(response: &RpcResponse) -> Vec<u8> {
    let mut enc = PayloadEncoder::with_capacity(response_message_capacity(response));
    encode_response_message_into(response, &mut enc)
}

/// Encode RPC RESPONSE from worker to route using a reusable payload encoder.
pub fn encode_response_message_into(response: &RpcResponse, enc: &mut PayloadEncoder) -> Vec<u8> {
    enc.clear();
    put_uuid_encoder(enc, &response.correlation_id);
    enc.put_u64(response.seq);
    enc.put_u8(u8::from(response.stream_end) & RPC_RESPONSE_FLAG_STREAM_END);
    enc.put_bytes(&response.body);
    enc.finish()
}

/// Encode an RPC terminal error response message using reusable encoders.
pub fn encode_terminal_error_response_message_into(
    correlation_id: &Uuid,
    code: u16,
    message: &str,
    response_enc: &mut PayloadEncoder,
    error_enc: &mut PayloadEncoder,
) -> Vec<u8> {
    let error_body = encode_error_body_into(code, message, error_enc);
    response_enc.clear();
    put_uuid_encoder(response_enc, correlation_id);
    response_enc.put_u64(0);
    response_enc.put_u8(RPC_RESPONSE_FLAG_STREAM_END);
    response_enc.put_bytes(&error_body);
    response_enc.finish()
}

/// Encode an RPC client response payload. The transport adds the Wire 3 header.
#[must_use]
pub fn encode_client_response_payload(response: &RpcClientResponseBody) -> Bytes {
    let payload_len = response_body_capacity(response);
    let mut buf = payload_buffer(payload_len);

    match response {
        RpcClientResponseBody::Ok { data } => {
            buf.put_u8(0);
            put_payload_bytes(&mut buf, data);
        }
        RpcClientResponseBody::CodeError { code, message } => {
            put_error_body(&mut buf, *code, message);
        }
        RpcClientResponseBody::Error(message) => {
            put_error_body(
                &mut buf,
                crate::wire::error_codes::rpc::ERR_BACKEND_ERROR,
                message,
            );
        }
    }

    debug_assert_eq!(buf.len(), response_body_capacity(response));
    buf.freeze()
}

/// Encode a complete RPC worker request delivery (`302`) payload. Every
/// delivery carries the broker's remaining budget for the call.
///
/// # Panics
///
/// Panics if `remaining_budget_ms` exceeds the protocol maximum.
#[must_use]
pub fn encode_worker_request_payload(request: &RpcRequest, remaining_budget_ms: u32) -> Bytes {
    assert!(remaining_budget_ms <= MAX_RPC_BUDGET_MILLIS);
    let payload_len = worker_request_payload_len(request);
    let mut buf = payload_buffer(payload_len);

    put_uuid(&mut buf, &request.correlation_id);
    put_payload_string(&mut buf, request.route.as_str());
    put_payload_bytes(&mut buf, &request.body);
    buf.put_u8(1);
    buf.put_u32(remaining_budget_ms);

    debug_assert_eq!(buf.len(), payload_len);
    buf.freeze()
}

/// Encode an RPC response payload (`303`). The transport adds the Wire 3 header.
#[must_use]
pub fn encode_response_message_payload(response: &RpcResponse) -> Bytes {
    let payload_len = response_message_capacity(response);
    let mut buf = payload_buffer(payload_len);

    put_uuid(&mut buf, &response.correlation_id);
    buf.put_u64(response.seq);
    buf.put_u8(u8::from(response.stream_end) & RPC_RESPONSE_FLAG_STREAM_END);
    put_payload_bytes(&mut buf, &response.body);

    debug_assert_eq!(buf.len(), response_message_capacity(response));
    buf.freeze()
}

/// Encode a terminal RPC error response payload (`303`).
#[must_use]
pub fn encode_terminal_error_response_message_payload(
    correlation_id: &Uuid,
    code: u16,
    message: &str,
) -> Bytes {
    let payload_len = terminal_error_response_message_capacity(message);
    let error_body_len = error_body_capacity(message);
    let mut buf = payload_buffer(payload_len);

    put_uuid(&mut buf, correlation_id);
    buf.put_u64(0);
    buf.put_u8(RPC_RESPONSE_FLAG_STREAM_END);
    put_u32_len(&mut buf, error_body_len);
    put_error_body(&mut buf, code, message);

    debug_assert_eq!(buf.len(), terminal_error_response_message_capacity(message));
    buf.freeze()
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod cancellation_validation;

#[path = "rpc_envelope.rs"]
mod envelope_build;

pub use envelope_build::build_envelope;
