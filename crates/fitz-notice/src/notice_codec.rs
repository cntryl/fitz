//! Notice domain codec - pub/sub notifications
//!
//! Encodes and decodes Notice payloads.
//! Supports Publish, Subscribe, Unsubscribe operations.
//!
//! `route_family`, `session_id`, and `subscriber` are server-internal
//! concepts supplied by the session/transport layer — they never appear
//! on the wire.

pub use crate::domain::protocol::NoticeResponse;
use crate::domain::protocol::{
    DeliverMessage, NoticeClientError, NoticeClientErrorKind, NotificationMessage, PublishMessage,
    SubscribeMessage, UnsubscribeAllMessage, UnsubscribeMessage,
};
use crate::wire::frame_context::FrameContext;
use crate::wire::payload_codec::{PayloadDecoder, PayloadEncoder};
use bytes::{BufMut, Bytes, BytesMut};
use fitz_core::runtime::routing::{Route, RouteAddress, RouteFamily};
use fitz_core::session::SessionId;

fn usize_to_u32_saturating(value: usize) -> u32 {
    u32::try_from(value).unwrap_or(u32::MAX)
}

/// Parse an incoming Notice payload.
///
/// `route_family`, `session_id`, and `subscriber` are injected by the
/// session layer — they are never read from the wire payload.
///
/// # Errors
///
/// Returns a bad-request error when the notice message type is unsupported or
/// the payload is malformed for the requested operation, and an invalid-route
/// error when a publish does not name one concrete route.
pub fn parse_request(
    ctx: &FrameContext,
    payload: &[u8],
    route_family: RouteFamily,
    session_id: SessionId,
    subscriber: RouteAddress,
) -> Result<NotificationMessage, NoticeClientError> {
    let message = decode_request(ctx, payload, route_family, session_id, subscriber)
        .map_err(NoticeClientError::bad_request)?;
    if let NotificationMessage::Publish(publish) = &message {
        check_publish_route(&publish.route).map_err(NoticeClientError::invalid_route)?;
    }
    Ok(message)
}

fn decode_request(
    ctx: &FrameContext,
    payload: &[u8],
    route_family: RouteFamily,
    session_id: SessionId,
    subscriber: RouteAddress,
) -> Result<NotificationMessage, String> {
    let mut dec = PayloadDecoder::new(payload);

    match ctx.msg_type.0 {
        500 => parse_publish(ctx, &mut dec, route_family).map(NotificationMessage::Publish),
        501 => parse_subscribe(&mut dec, route_family, session_id, subscriber)
            .map(NotificationMessage::Subscribe),
        502 => parse_unsubscribe(&mut dec, route_family, session_id)
            .map(NotificationMessage::Unsubscribe),
        503 => parse_unsubscribe_all(&mut dec, session_id, subscriber)
            .map(NotificationMessage::UnsubscribeAll),
        504 => parse_deliver(&mut dec).map(NotificationMessage::Deliver),
        _ => Err(format!("Unknown operation: {}", ctx.msg_type.0)),
    }
}

/// Extract the publish route or subscription pattern needed for authorization.
///
/// # Errors
///
/// Returns an error when the payload is malformed, has trailing data, or the
/// message type is unsupported for notice authorization extraction.
pub fn extract_auth_route(
    msg_type: u16,
    payload: &[u8],
) -> Result<Option<std::borrow::Cow<'_, str>>, String> {
    let mut dec = PayloadDecoder::new(payload);

    let route = match msg_type {
        500 => {
            let route = dec.get_string_ref()?;
            dec.skip_bytes()?;
            if !dec.is_complete() {
                return Err("Trailing data in message".to_string());
            }
            Ok(Some(route))
        }
        501 => {
            let pattern = dec.get_string_ref()?;
            if !dec.is_complete() {
                return Err("Trailing data in message".to_string());
            }
            Ok(Some(pattern))
        }
        502 => {
            dec.get_u64()?;
            if !dec.is_complete() {
                return Err("Trailing data in message".to_string());
            }
            Ok(None)
        }
        503 => {
            if !dec.is_complete() {
                return Err("Trailing data in message".to_string());
            }
            Ok(None)
        }
        504 => {
            dec.get_u64()?;
            let route = dec.get_string_ref()?;
            dec.skip_bytes()?;
            if !dec.is_complete() {
                return Err("Trailing data in message".to_string());
            }
            Ok(Some(route))
        }
        _ => Err(format!("Unknown operation: {msg_type}")),
    }?;
    route
        .map(|route| {
            crate::wire::auth_route::canonicalize(
                "notice",
                route,
                crate::domain::canonical_auth_route,
            )
        })
        .transpose()
}

/// Encode a domain response payload.
#[must_use]
pub fn encode_response(response: &NoticeResponse) -> Vec<u8> {
    let mut enc = PayloadEncoder::new();
    encode_response_into(response, &mut enc)
}

/// Encode domain response using a reusable payload encoder.
pub fn encode_response_into(response: &NoticeResponse, enc: &mut PayloadEncoder) -> Vec<u8> {
    enc.clear();

    match response {
        NoticeResponse::Ok => {
            enc.put_u8(0); // success flag
        }
        NoticeResponse::SubscribeOk { subscription_id } => {
            enc.put_u8(0); // success flag
            enc.put_optional_u64(Some(*subscription_id));
        }
        NoticeResponse::Error(e) => {
            return crate::wire::error_codes::encode_error_body_into(
                notice_error_code(e.kind),
                &e.message,
                enc,
            );
        }
    }

    enc.finish()
}

/// The wire code for each client-visible Notice error kind.
const fn notice_error_code(kind: NoticeClientErrorKind) -> u16 {
    use crate::wire::error_codes::notice;

    match kind {
        NoticeClientErrorKind::InvalidRoute => notice::ERR_INVALID_ROUTE,
        NoticeClientErrorKind::InvalidPattern => notice::ERR_INVALID_PATTERN,
        NoticeClientErrorKind::SubscriptionLimit => notice::ERR_SUBSCRIPTION_LIMIT,
        NoticeClientErrorKind::Busy => notice::ERR_BUSY,
        NoticeClientErrorKind::BadRequest => notice::ERR_BAD_REQUEST,
        NoticeClientErrorKind::Backend => notice::ERR_BACKEND_ERROR,
    }
}

// ===== Helper Parsers =====

/// Wire format: `[string route][bytes payload]`
fn parse_publish(
    ctx: &FrameContext,
    dec: &mut PayloadDecoder,
    route_family: RouteFamily,
) -> Result<PublishMessage, String> {
    let route = Route::from_ref(dec.get_string_ref()?);
    let payload = ctx.payload.slice(dec.get_bytes_range()?);

    if !dec.is_complete() {
        return Err("Trailing data in message".to_string());
    }

    Ok(PublishMessage {
        family_id: route_family,
        route,
        payload,
    })
}

/// A publish names one concrete route.
fn check_publish_route(route: &Route) -> Result<(), String> {
    let pattern = fitz_core::runtime::DomainKind::Notice
        .descriptor()
        .compile_registration_pattern(route.as_str())
        .map_err(|error| format!("invalid notice publish route: {error}"))?;
    if pattern.is_wildcard() {
        return Err("notice publish route must not contain wildcards".to_string());
    }
    Ok(())
}

/// Wire format: `[string pattern]`
fn parse_subscribe(
    dec: &mut PayloadDecoder,
    route_family: RouteFamily,
    session_id: SessionId,
    subscriber: RouteAddress,
) -> Result<SubscribeMessage, String> {
    let pattern = Route::from_ref(dec.get_string_ref()?);

    if !dec.is_complete() {
        return Err("Trailing data in message".to_string());
    }

    Ok(SubscribeMessage {
        family_id: route_family,
        pattern,
        session_id,
        subscriber,
    })
}

/// Wire format: `[u64 subscription_id]`
fn parse_unsubscribe(
    dec: &mut PayloadDecoder,
    route_family: RouteFamily,
    session_id: SessionId,
) -> Result<UnsubscribeMessage, String> {
    let subscription_id = dec.get_u64()?;

    if !dec.is_complete() {
        return Err("Trailing data in message".to_string());
    }

    Ok(UnsubscribeMessage {
        family_id: route_family,
        subscription_id,
        session_id,
    })
}

/// Wire format: `(empty)` — all fields are server-supplied
fn parse_unsubscribe_all(
    dec: &mut PayloadDecoder,
    session_id: SessionId,
    subscriber: RouteAddress,
) -> Result<UnsubscribeAllMessage, String> {
    if !dec.is_complete() {
        return Err("Trailing data in message".to_string());
    }

    Ok(UnsubscribeAllMessage {
        session_id,
        subscriber,
    })
}

/// Encode a NOTICE DELIVER (504) payload.
///
/// Wire format: `[u64 subscription_id][string route][bytes payload]`
///
/// The `subscription_id` allows client-side demultiplexing to the correct handler.
/// The route and payload carry the actual delivery content.
#[must_use]
pub fn encode_notify(subscription_id: u64, route: &Route, payload: &[u8]) -> Vec<u8> {
    let mut enc = PayloadEncoder::new();
    encode_notify_route_into(subscription_id, route.as_str(), payload, &mut enc)
}

/// Encode NOTICE DELIVER payload using a reusable payload encoder.
pub fn encode_notify_into(
    subscription_id: u64,
    route: &Route,
    payload: &[u8],
    enc: &mut PayloadEncoder,
) -> Vec<u8> {
    encode_notify_route_into(subscription_id, route.as_str(), payload, enc)
}

/// Encode NOTICE DELIVER payload from a raw route string using a reusable payload encoder.
pub fn encode_notify_route_into(
    subscription_id: u64,
    route: &str,
    payload: &[u8],
    enc: &mut PayloadEncoder,
) -> Vec<u8> {
    enc.clear();
    enc.put_u64(subscription_id);
    enc.put_string(route);
    enc.put_bytes(payload);
    enc.finish()
}

/// Encode the route/payload suffix shared by all NOTIFY deliveries for one publish.
///
/// Wire format: `[string route][bytes payload]`
#[must_use]
pub fn encode_notify_shared_suffix(route: &str, payload: &[u8]) -> Bytes {
    let mut suffix = BytesMut::with_capacity(4 + route.len() + 4 + payload.len());
    suffix.put_u32(usize_to_u32_saturating(route.len()));
    suffix.extend_from_slice(route.as_bytes());
    suffix.put_u32(usize_to_u32_saturating(payload.len()));
    suffix.extend_from_slice(payload);
    suffix.freeze()
}

/// Encode a NOTICE DELIVER payload from a pre-encoded shared route/payload suffix.
///
/// Wire format: `[u64 subscription_id][string route][bytes payload]`
pub fn encode_notify_with_shared_suffix(subscription_id: u64, suffix: &Bytes) -> Bytes {
    let mut payload = BytesMut::with_capacity(8 + suffix.len());
    payload.put_u64(subscription_id);
    payload.extend_from_slice(suffix.as_ref());
    payload.freeze()
}

fn parse_deliver(dec: &mut PayloadDecoder) -> Result<DeliverMessage, String> {
    let _subscription_id = dec.get_u64()?;
    let route_str = dec.get_string()?;
    let route = Route::new(route_str);
    let payload = dec.get_bytes()?;

    if !dec.is_complete() {
        return Err("Trailing data in message".to_string());
    }

    Ok(DeliverMessage { route, payload })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_preserve_notice_wire_golden_vectors() {
        // Arrange
        let route = "notice://r/a/x";
        let request = [
            0, 0, 0, 14, b'n', b'o', b't', b'i', b'c', b'e', b':', b'/', b'/', b'r', b'/', b'a',
            b'/', b'x', 0, 0, 0, 2, b'h', b'i',
        ];

        // Act
        let parsed_route = extract_auth_route(500, &request).expect("parse golden publish");
        let response = encode_response(&NoticeResponse::SubscribeOk { subscription_id: 7 });
        let notification = encode_notify(7, &Route::new(route), b"hi");
        let error = encode_response(&NoticeResponse::Error(
            "backend route cache unavailable".into(),
        ));

        // Assert
        assert_eq!(parsed_route.as_deref(), Some(route));
        assert_eq!(response, [0, 1, 0, 0, 0, 0, 0, 0, 0, 7]);
        assert_eq!(
            notification,
            [
                0, 0, 0, 0, 0, 0, 0, 7, 0, 0, 0, 14, b'n', b'o', b't', b'i', b'c', b'e', b':',
                b'/', b'/', b'r', b'/', b'a', b'/', b'x', 0, 0, 0, 2, b'h', b'i',
            ]
        );
        let decoded = crate::wire::error_codes::decode_wire_error(&error).expect("error");
        assert_eq!(
            (decoded.code, decoded.message.as_str()),
            (
                crate::wire::error_codes::notice::ERR_BACKEND_ERROR,
                "backend route cache unavailable"
            )
        );
    }

    #[test]
    fn should_not_classify_notice_backend_message_from_incidental_route_word() {
        // Arrange
        let response = NoticeResponse::Error("backend route cache unavailable".into());

        // Act
        let encoded = encode_response(&response);
        let (code, _) = crate::wire::error_codes::decode_error_body(&encoded)
            .expect("decode Notice error body");

        // Assert
        assert_eq!(code, crate::wire::error_codes::notice::ERR_BACKEND_ERROR);
    }

    #[test]
    fn should_classify_control_character_subscription_error_as_invalid_pattern() {
        // Arrange
        let response = NoticeResponse::Error("route must not contain control characters".into());

        // Act
        let encoded = encode_response(&response);
        let (code, _) = crate::wire::error_codes::decode_error_body(&encoded)
            .expect("decode Notice error body");

        // Assert
        assert_eq!(code, crate::wire::error_codes::notice::ERR_INVALID_PATTERN);
    }
}

#[path = "notice_envelope.rs"]
mod envelope_build;

pub use envelope_build::build_envelope;
