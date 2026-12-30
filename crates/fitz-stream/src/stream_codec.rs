//! Stream domain codec - append-only streaming
//!
//! Encodes and decodes Stream payloads.
//! Supports Begin, Append, Commit, Rollback, Read, Last, `GetMetadata` operations.
//!
//! `route_family` is a server-internal concept supplied by the session layer
//! — it never appears on the wire.

use crate::domain::protocol::{
    IngestMetadata, StreamClientErrorKind, StreamClientFrame, StreamClientResponseBody,
    StreamDiscriminator, StreamDropRequest, StreamDropScope, StreamFilterSet, StreamMessage,
    StreamReadFilterRequest, StreamSubscriptionFailure, StreamSubscriptionMessage, StreamWriteMode,
    ERR_DROP_ROUTE, ERR_STREAM_FILTER_INVALID_PAYLOAD, ERR_STREAM_FILTER_UNSUPPORTED_VERSION,
};
use fitz_core::protocol::frame_context::FrameContext;
use fitz_core::protocol::payload_codec::{PayloadDecoder, PayloadEncoder};
use fitz_core::runtime::routing::{Route, RouteAddress, RouteFamily};
use fitz_core::session::SessionId;

#[cfg(test)]
mod drop_tests;

fn decode_drop(payload: &[u8]) -> Result<(&str, StreamWriteMode), String> {
    let mut decoder = PayloadDecoder::new(payload);
    let route = decoder.get_string_ref()?;
    let mode = StreamWriteMode::decode(decoder.get_u8()?)?;
    if !decoder.is_complete() {
        return Err("Trailing data in message".to_string());
    }
    Ok((route, mode))
}

fn u64_to_usize_saturating(value: u64) -> usize {
    usize::try_from(value).unwrap_or(usize::MAX)
}

fn map_stream_filter_decode_error(error: &str) -> String {
    if error.contains("missing marker") {
        return format!("{ERR_STREAM_FILTER_UNSUPPORTED_VERSION}: {error}");
    }

    format!("{ERR_STREAM_FILTER_INVALID_PAYLOAD}: {error}")
}

/// Parse an incoming Stream payload.
///
/// `route_family`, `session_id`, and `subscriber` are injected by the
/// session layer — they are never read from the wire payload.
///
/// # Errors
///
/// Returns an error when the stream message type is unsupported or the payload
/// cannot be decoded as the requested stream operation.
pub fn parse_request(
    ctx: &FrameContext,
    payload: &[u8],
    route_family: RouteFamily,
    session_id: SessionId,
    subscriber: RouteAddress,
) -> Result<StreamClientFrame, String> {
    let mut dec = PayloadDecoder::new(payload);

    match ctx.msg_type.0 {
        600 => parse_begin(&mut dec, route_family).map(StreamClientFrame::Op),
        601 => parse_append(&mut dec).map(StreamClientFrame::Op),
        602 => parse_commit(&mut dec).map(StreamClientFrame::Op),
        603 => parse_rollback(&mut dec).map(StreamClientFrame::Op),
        604 => parse_read(&mut dec, route_family).map(StreamClientFrame::Op),
        605 => parse_last(&mut dec, route_family).map(StreamClientFrame::Op),
        606 => parse_get_metadata(&mut dec, route_family).map(StreamClientFrame::Op),
        607 => parse_subscribe(&mut dec, route_family, session_id, subscriber)
            .map(StreamClientFrame::Sub),
        608 => parse_unsubscribe(&mut dec, route_family, session_id, subscriber)
            .map(StreamClientFrame::Sub),
        610 => {
            let (route, mode) = decode_drop(payload)?;
            Ok(StreamClientFrame::Drop(StreamDropRequest {
                scope: StreamDropScope::parse(route_family, route)
                    .map_err(|error| format!("{ERR_DROP_ROUTE}{error}"))?,
                mode,
            }))
        }
        611 => {
            let range = dec.get_bytes_range()?;
            require_complete(&dec)?;
            let filter = if ctx.payload.as_ref().as_ptr() == payload.as_ptr()
                && ctx.payload.len() == payload.len()
            {
                ctx.payload.slice(range)
            } else {
                bytes::Bytes::copy_from_slice(&payload[range])
            };
            Ok(StreamClientFrame::ReadFilter(
                StreamReadFilterRequest::Register(filter),
            ))
        }
        612 => {
            let handle = read_filter_handle(&mut dec)?;
            require_complete(&dec)?;
            Ok(StreamClientFrame::ReadFilter(
                StreamReadFilterRequest::Release(handle),
            ))
        }
        613 => parse_referenced_read(&mut dec),
        _ => Err(format!("Unknown operation: {}", ctx.msg_type.0)),
    }
}

/// Extract the stream route or pattern needed for authorization.
///
/// # Errors
///
/// Returns an error when the payload is malformed, has trailing data, or the
/// message type is unsupported for stream authorization extraction.
pub fn extract_auth_route(
    msg_type: u16,
    payload: &[u8],
) -> Result<Option<std::borrow::Cow<'_, str>>, String> {
    if msg_type == 610 {
        let (route, _) = decode_drop(payload)?;
        return StreamDropScope::canonical_authorization_route(route)
            .map(|route| Some(std::borrow::Cow::Owned(route)));
    }
    let mut dec = PayloadDecoder::new(payload);

    let route = match msg_type {
        600 => {
            let route = dec.get_string_ref()?;
            dec.skip_optional_bytes()?;
            if !dec.is_complete() {
                return Err("Trailing data in message".to_string());
            }
            Ok(Some(route))
        }
        601 => {
            dec.get_u64()?;
            dec.get_u64()?;
            dec.skip_bytes()?;
            dec.skip_optional_bytes()?;
            if dec.remaining() > 0 {
                dec.get_optional_string()?;
            }
            if !dec.is_complete() {
                return Err("Trailing data in message".to_string());
            }
            Ok(None)
        }
        602 | 603 => {
            dec.get_u64()?;
            if msg_type == 602 {
                dec.get_u8()?;
            }
            if !dec.is_complete() {
                return Err("Trailing data in message".to_string());
            }
            Ok(None)
        }
        604 => {
            let route = dec.get_string_ref()?;
            dec.get_u64()?;
            dec.get_u64()?;
            dec.get_optional_u64()?;
            if dec.remaining() > 0 {
                dec.skip_optional_bytes()?;
            }
            read_cursor_fields(&mut dec)?;
            require_complete(&dec)?;
            Ok(Some(route))
        }
        613 => {
            let route = dec.get_string_ref()?;
            dec.get_u64()?;
            dec.get_u64()?;
            dec.get_optional_u64()?;
            read_filter_handle(&mut dec)?;
            read_cursor_fields(&mut dec)?;
            require_complete(&dec)?;
            Ok(Some(route))
        }
        611 => {
            dec.skip_bytes()?;
            require_complete(&dec)?;
            Ok(None)
        }
        612 => {
            read_filter_handle(&mut dec)?;
            require_complete(&dec)?;
            Ok(None)
        }
        605..=608 => {
            let route = dec.get_string_ref()?;
            if !dec.is_complete() {
                return Err("Trailing data in message".to_string());
            }
            Ok(Some(route))
        }
        _ => Err(format!("Unknown operation: {msg_type}")),
    }?;
    route
        .map(|route| {
            fitz_core::protocol::auth_route::canonicalize(
                "stream",
                route,
                crate::domain::canonical_auth_route,
            )
        })
        .transpose()
}

/// Encode a domain response payload.
#[must_use]
pub fn encode_response(message_type: u16, response: &StreamClientResponseBody) -> Vec<u8> {
    let mut enc = PayloadEncoder::new();
    encode_response_into(&mut enc, message_type, response)
}

pub fn encode_response_into(
    enc: &mut PayloadEncoder,
    message_type: u16,
    response: &StreamClientResponseBody,
) -> Vec<u8> {
    enc.clear();

    match response {
        StreamClientResponseBody::Ok { session_id, data } => {
            enc.put_u8(0); // success flag
            match message_type {
                600 => {
                    if let Some(session_id) = session_id {
                        enc.put_u64(*session_id);
                    }
                    enc.put_bytes(data);
                }
                601 | 602 => {
                    enc.put_bytes(data);
                }
                603 | 608 | 610 => {}
                605 | 606 => {
                    enc.put_raw(data);
                }
                607 => {
                    enc.put_optional_u64(*session_id);
                    enc.put_bytes(&[]);
                    enc.put_raw(data);
                }
                _ => {
                    enc.put_optional_u64(*session_id);
                    enc.put_bytes(data);
                }
            }
        }
        StreamClientResponseBody::Error(e) => {
            return encode_error_response_into(
                enc,
                message_type,
                stream_error_code(e.kind),
                &e.message,
            );
        }
        StreamClientResponseBody::SubscriptionError(error) => {
            let code = match error {
                StreamSubscriptionFailure::InvalidPattern(_) => {
                    fitz_core::protocol::error_codes::stream::ERR_INVALID_SUBSCRIPTION_PATTERN
                }
                StreamSubscriptionFailure::Limit => {
                    fitz_core::protocol::error_codes::stream::ERR_SUBSCRIPTION_LIMIT
                }
            };
            return encode_error_response_into(enc, message_type, code, &error.to_string());
        }
    }

    enc.finish()
}

/// Encode a Stream error in the common Wire 2/3 error envelope. Every verb,
/// READ included, uses the same layout; the message type is accepted so
/// callers that key on it keep one signature.
pub fn encode_error_response_into(
    enc: &mut PayloadEncoder,
    _message_type: u16,
    code: u16,
    message: &str,
) -> Vec<u8> {
    fitz_core::protocol::error_codes::encode_error_body_into(code, message, enc)
}

/// The wire code for each client-visible Stream error kind.
fn stream_error_code(kind: StreamClientErrorKind) -> u16 {
    use fitz_core::protocol::error_codes::stream;

    match kind {
        StreamClientErrorKind::InvalidRoute => stream::ERR_INVALID_ROUTE,
        StreamClientErrorKind::ConcurrencyConflict => stream::ERR_CONCURRENCY_CONFLICT,
        StreamClientErrorKind::SessionAlreadyActive => stream::ERR_SESSION_ALREADY_ACTIVE,
        StreamClientErrorKind::SessionNotFound => stream::ERR_SESSION_NOT_FOUND,
        StreamClientErrorKind::InvalidReadBound => stream::ERR_INVALID_READ_BOUND,
        StreamClientErrorKind::ResourceNotFound => stream::ERR_RESOURCE_NOT_FOUND,
        StreamClientErrorKind::FilterUnsupportedVersion => {
            stream::ERR_STREAM_FILTER_UNSUPPORTED_VERSION
        }
        StreamClientErrorKind::FilterInvalidPayload => stream::ERR_STREAM_FILTER_INVALID_PAYLOAD,
        StreamClientErrorKind::FilterReferenceInvalid => stream::ERR_FILTER_REFERENCE_INVALID,
        StreamClientErrorKind::FilterRegistrationLimit => stream::ERR_FILTER_REGISTRATION_LIMIT,
        StreamClientErrorKind::InvalidSubscriptionPattern => {
            stream::ERR_INVALID_SUBSCRIPTION_PATTERN
        }
        StreamClientErrorKind::ReadResponseTooLarge => stream::ERR_READ_RESPONSE_TOO_LARGE,
        StreamClientErrorKind::WriteCountMismatch => stream::ERR_WRITE_COUNT_MISMATCH,
        StreamClientErrorKind::Backend => stream::ERR_BACKEND_ERROR,
        StreamClientErrorKind::Timeout => stream::ERR_TIMEOUT,
        StreamClientErrorKind::BadRequest => stream::ERR_BAD_REQUEST,
    }
}

// ===== Helper Parsers =====

/// Wire format: `[string route][optional bytes ingest_metadata]`
fn parse_begin(
    dec: &mut PayloadDecoder,
    route_family: RouteFamily,
) -> Result<StreamMessage, String> {
    let route_str = dec.get_string()?;
    let route = Route::new(route_str);
    let ingest_metadata = dec.get_optional_bytes()?.map(|b| IngestMetadata {
        opaque: b.to_vec().into(),
    });

    if !dec.is_complete() {
        return Err("Trailing data in message".to_string());
    }

    Ok(StreamMessage::Begin {
        family_id: route_family,
        route,
        ingest_metadata,
    })
}

/// Wire format: `[u64 session_id][u64 expected_offset][bytes body][optional bytes metadata]`
fn parse_append(dec: &mut PayloadDecoder) -> Result<StreamMessage, String> {
    let session_id = dec.get_u64()?;
    let expected_offset = dec.get_u64()?;
    let body = dec.get_bytes()?;
    let metadata = dec.get_optional_bytes()?.map(|b| b.to_vec().into());
    let discriminator = if dec.remaining() > 0 {
        dec.get_optional_string()?.map(StreamDiscriminator)
    } else {
        None
    };

    if !dec.is_complete() {
        return Err("Trailing data in message".to_string());
    }

    Ok(StreamMessage::Append {
        session_id,
        expected_offset,
        body,
        metadata,
        discriminator,
    })
}

/// Wire format: `[u64 session_id][u8 mode]` where mode: 0=Buffered, 1=Sync
fn parse_commit(dec: &mut PayloadDecoder) -> Result<StreamMessage, String> {
    let session_id = dec.get_u64()?;
    let mode = StreamWriteMode::decode(dec.get_u8()?)?;

    if !dec.is_complete() {
        return Err("Trailing data in message".to_string());
    }

    Ok(StreamMessage::Commit { session_id, mode })
}

/// Wire format: `[u64 session_id]`
fn parse_rollback(dec: &mut PayloadDecoder) -> Result<StreamMessage, String> {
    let session_id = dec.get_u64()?;

    if !dec.is_complete() {
        return Err("Trailing data in message".to_string());
    }

    Ok(StreamMessage::Rollback { session_id })
}

/// Wire format: `[string route][u64 from_offset][u64 limit][optional u64 max_bytes][optional bytes filter][optional u64 cursor_token][optional u64 captured_watermark]`
fn parse_read(
    dec: &mut PayloadDecoder,
    route_family: RouteFamily,
) -> Result<StreamMessage, String> {
    let route_str = dec.get_string()?;
    let route = Route::new(route_str);
    let from_offset = dec.get_u64()?;
    let limit = dec.get_u64()?;
    let max_bytes = dec.get_optional_u64()?.map(u64_to_usize_saturating);
    let filter = if dec.remaining() > 0 {
        match dec.get_optional_bytes()? {
            Some(bytes) => Some(
                StreamFilterSet::try_decode(bytes.as_ref())
                    .map_err(|error| map_stream_filter_decode_error(&error))?,
            ),
            None => None,
        }
    } else {
        None
    };
    let (cursor_fingerprint, captured_watermark) = read_cursor_fields(dec)?;
    require_complete(dec)?;

    Ok(StreamMessage::Read {
        family_id: route_family,
        route,
        from_offset,
        limit,
        max_bytes,
        filter,
        cursor_fingerprint,
        captured_watermark,
    })
}

fn require_complete(dec: &PayloadDecoder<'_>) -> Result<(), String> {
    if dec.is_complete() {
        Ok(())
    } else {
        Err("Trailing data in message".to_string())
    }
}

fn read_filter_handle(dec: &mut PayloadDecoder<'_>) -> Result<[u8; 16], String> {
    let mut handle = [0; 16];
    handle[..8].copy_from_slice(&dec.get_u64()?.to_be_bytes());
    handle[8..].copy_from_slice(&dec.get_u64()?.to_be_bytes());
    Ok(handle)
}

fn read_cursor_fields(dec: &mut PayloadDecoder<'_>) -> Result<(Option<u64>, Option<u64>), String> {
    let cursor_fingerprint = if dec.remaining() > 0 {
        dec.get_optional_u64()?
    } else {
        None
    };
    let captured_watermark = if dec.remaining() > 0 {
        dec.get_optional_u64()?
    } else {
        None
    };
    Ok((cursor_fingerprint, captured_watermark))
}

fn parse_referenced_read(dec: &mut PayloadDecoder<'_>) -> Result<StreamClientFrame, String> {
    let route = Route::new(dec.get_string()?);
    let from_offset = dec.get_u64()?;
    let limit = dec.get_u64()?;
    let max_bytes = dec.get_optional_u64()?.map(u64_to_usize_saturating);
    let handle = read_filter_handle(dec)?;
    let (cursor_fingerprint, captured_watermark) = read_cursor_fields(dec)?;
    require_complete(dec)?;
    Ok(StreamClientFrame::ReadFilter(
        StreamReadFilterRequest::Read {
            route,
            from_offset,
            limit,
            max_bytes,
            handle,
            cursor_fingerprint,
            captured_watermark,
        },
    ))
}

/// Wire format: `[string route]`
fn parse_last(
    dec: &mut PayloadDecoder,
    route_family: RouteFamily,
) -> Result<StreamMessage, String> {
    let route_str = dec.get_string()?;
    let route = Route::new(route_str);

    if !dec.is_complete() {
        return Err("Trailing data in message".to_string());
    }

    Ok(StreamMessage::Last {
        family_id: route_family,
        route,
    })
}

/// Wire format: `[string route]`
fn parse_get_metadata(
    dec: &mut PayloadDecoder,
    route_family: RouteFamily,
) -> Result<StreamMessage, String> {
    let route_str = dec.get_string()?;
    let route = Route::new(route_str);

    if !dec.is_complete() {
        return Err("Trailing data in message".to_string());
    }

    Ok(StreamMessage::GetMetadata {
        family_id: route_family,
        route,
    })
}

/// Wire format: `[string pattern]`
fn parse_subscribe(
    dec: &mut PayloadDecoder,
    route_family: RouteFamily,
    session_id: SessionId,
    subscriber: RouteAddress,
) -> Result<StreamSubscriptionMessage, String> {
    let pattern_str = dec.get_string()?;
    let pattern = Route::new(pattern_str);

    if !dec.is_complete() {
        return Err("Trailing data in message".to_string());
    }

    Ok(StreamSubscriptionMessage::Subscribe {
        family_id: route_family,
        pattern,
        session_id: session_id.0,
        subscriber,
    })
}

/// Wire format: `[string pattern]`
fn parse_unsubscribe(
    dec: &mut PayloadDecoder,
    route_family: RouteFamily,
    session_id: SessionId,
    subscriber: RouteAddress,
) -> Result<StreamSubscriptionMessage, String> {
    let pattern_str = dec.get_string()?;
    let pattern = Route::new(pattern_str);

    if !dec.is_complete() {
        return Err("Trailing data in message".to_string());
    }

    Ok(StreamSubscriptionMessage::Unsubscribe {
        family_id: route_family,
        pattern,
        session_id: session_id.0,
        subscriber,
    })
}

/// Encode a `STREAM_NOTIFY` (609) payload.
///
/// Wire format: `[u64 subscription_id][string route][bytes payload]`
#[must_use]
pub fn encode_notify(subscription_id: u64, route: &Route, payload: &[u8]) -> Vec<u8> {
    let mut enc = PayloadEncoder::new();
    encode_notify_into(&mut enc, subscription_id, route, payload)
}

pub fn encode_notify_into(
    enc: &mut PayloadEncoder,
    subscription_id: u64,
    route: &Route,
    payload: &[u8],
) -> Vec<u8> {
    enc.clear();
    enc.put_u64(subscription_id);
    enc.put_string(route.as_str());
    enc.put_bytes(payload);
    enc.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use fitz_core::protocol::frame::ChannelId;
    use fitz_core::protocol::manifest::{self, ManifestDecoder, ManifestDirection};
    use fitz_core::protocol::message::MessageType;

    const ROUTE_BYTES: &[u8] = b"\0\0\0\x0estream://r/a/x";

    #[test]
    fn should_parse_both_explicit_commit_persistence_choices() {
        // Arrange
        let choices = [(0, StreamWriteMode::Buffered), (1, StreamWriteMode::Sync)];

        // Act
        let decoded = choices.map(|(wire, expected)| {
            let mut payload = 7_u64.to_be_bytes().to_vec();
            payload.push(wire);
            (parse_commit(&mut PayloadDecoder::new(&payload)), expected)
        });

        // Assert
        for (result, expected) in decoded {
            assert!(
                matches!(result, Ok(StreamMessage::Commit { session_id: 7, mode }) if mode == expected)
            );
        }
    }

    #[test]
    fn should_reject_commit_without_explicit_persistence() {
        // Arrange
        let payload = 7_u64.to_be_bytes();

        // Act
        let result = parse_commit(&mut PayloadDecoder::new(&payload));

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn should_reject_invalid_commit_persistence() {
        // Arrange
        let mut invalid_choices = 2..=u8::MAX;

        // Act
        let rejected = invalid_choices.all(|wire| {
            let mut payload = 7_u64.to_be_bytes().to_vec();
            payload.push(wire);
            parse_commit(&mut PayloadDecoder::new(&payload)).is_err()
        });

        // Assert
        assert!(rejected);
    }

    #[test]
    fn should_reject_commit_with_trailing_fields() {
        // Arrange
        let mut payload = 7_u64.to_be_bytes().to_vec();
        payload.extend_from_slice(&[1, 0]);

        // Act
        let result = parse_commit(&mut PayloadDecoder::new(&payload));

        // Assert
        assert!(result.is_err());
    }

    fn context(message_type: u16, payload: &[u8]) -> FrameContext {
        FrameContext::new(
            11,
            ChannelId::Sub,
            MessageType::new(message_type),
            Bytes::copy_from_slice(payload),
            RouteFamily::new(7),
        )
    }

    fn subscriber() -> RouteAddress {
        RouteAddress::new(RouteFamily::new(7), Route::new("session://subscriber"))
    }

    #[test]
    fn should_encode_begin_success_without_optional_session_flag() {
        // Arrange
        let response = StreamClientResponseBody::Ok {
            session_id: Some(42),
            data: b"meta".to_vec(),
        };

        // Act
        let encoded = encode_response(600, &response);

        // Assert
        assert_eq!(
            encoded,
            [
                vec![0],
                42u64.to_be_bytes().to_vec(),
                vec![0, 0, 0, 4],
                b"meta".to_vec()
            ]
            .concat()
        );
    }

    #[test]
    fn should_encode_append_success_without_optional_session_flag() {
        // Arrange
        let response = StreamClientResponseBody::Ok {
            session_id: None,
            data: 7u64.to_be_bytes().to_vec(),
        };

        // Act
        let encoded = encode_response(601, &response);

        // Assert
        assert_eq!(
            encoded,
            [vec![0, 0, 0, 0, 8], 7u64.to_be_bytes().to_vec()].concat()
        );
    }

    #[test]
    fn should_append_subscribe_sequence_only_after_legacy_ack_bytes() {
        // Arrange
        let legacy = StreamClientResponseBody::Ok {
            session_id: Some(42),
            data: vec![],
        };
        let negotiated = StreamClientResponseBody::Ok {
            session_id: Some(42),
            data: 7_u64.to_be_bytes().to_vec(),
        };

        // Act
        let legacy_encoded = encode_response(607, &legacy);
        let negotiated_encoded = encode_response(607, &negotiated);

        // Assert
        assert_eq!(
            legacy_encoded,
            [vec![0, 1], 42_u64.to_be_bytes().to_vec(), vec![0; 4]].concat()
        );
        assert_eq!(
            negotiated_encoded,
            [legacy_encoded, 7_u64.to_be_bytes().to_vec()].concat()
        );
    }

    #[test]
    fn should_use_the_common_envelope_for_begin_plus_read_errors() {
        // Arrange
        let response = StreamClientResponseBody::Error("session not found".into());

        // Act
        let begin = encode_response(600, &response);
        let read = encode_response(604, &response);

        // Assert
        for payload in [begin, read] {
            assert_eq!(payload[0], 1);
            assert_eq!(
                fitz_core::protocol::error_codes::decode_error_body(&payload)
                    .expect("error envelope")
                    .0,
                fitz_core::protocol::error_codes::stream::ERR_SESSION_NOT_FOUND
            );
        }
    }

    #[test]
    fn should_encode_read_response_too_large_error_with_its_own_code() {
        // Arrange: store-layer read paths raise this when a single record's
        // wire-encoded size alone exceeds the maximum response frame size.
        let response = StreamClientResponseBody::Error(
            "ERR_READ_RESPONSE_TOO_LARGE: record at offset 0 is 1100000 bytes, exceeding the \
             configured read response limit"
                .into(),
        );

        // Act
        let read = encode_response(604, &response);

        // Assert
        assert_eq!(
            fitz_core::protocol::error_codes::decode_error_body(&read)
                .expect("error envelope")
                .0,
            fitz_core::protocol::error_codes::stream::ERR_READ_RESPONSE_TOO_LARGE
        );
    }

    #[test]
    fn should_not_classify_stream_backend_message_from_incidental_read_word() {
        // Arrange
        let response = StreamClientResponseBody::Error("backend read replica unavailable".into());

        // Act
        let encoded = encode_response(604, &response);
        let (code, _) = fitz_core::protocol::error_codes::decode_error_body(&encoded)
            .expect("decode Stream error body");

        // Assert
        assert_eq!(
            code,
            fitz_core::protocol::error_codes::stream::ERR_BACKEND_ERROR
        );
    }

    #[test]
    fn should_encode_stream_storage_timeout_with_indeterminate_effect() {
        // Arrange
        let response =
            StreamClientResponseBody::Error("ERR_STREAM_TIMEOUT: midge commit timed out".into());

        // Act
        let encoded = encode_response(604, &response);

        // Assert
        let error = fitz_core::protocol::error_codes::decode_wire_error(&encoded)
            .expect("Stream timeout error envelope");
        assert_eq!(
            error.code,
            fitz_core::protocol::error_codes::stream::ERR_TIMEOUT
        );
        assert_eq!(
            error.effect,
            fitz_core::protocol::wire2::envelope::Effect::Indeterminate
        );
    }

    #[test]
    fn should_parse_frozen_stream_request_golden_vectors() {
        // Arrange
        let mut begin = ROUTE_BYTES.to_vec();
        begin.push(0);
        let append = vec![
            0, 0, 0, 0, 0, 0, 0, 1, // session
            0, 0, 0, 0, 0, 0, 0, 2, // expected offset
            0, 0, 0, 1, b'x', // body
            0,    // metadata absent
            1, 0, 0, 0, 1, b'd', // discriminator present
        ];
        let commit = vec![0, 0, 0, 0, 0, 0, 0, 1, 1];
        let rollback = vec![0, 0, 0, 0, 0, 0, 0, 1];
        let mut read = ROUTE_BYTES.to_vec();
        read.extend_from_slice(&[
            0, 0, 0, 0, 0, 0, 0, 2, // from
            0, 0, 0, 0, 0, 0, 0, 3, // limit
            1, 0, 0, 0, 0, 0, 0, 0, 4, // max bytes
            0, // filter absent
            1, 0, 0, 0, 0, 0, 0, 0, 5, // cursor fingerprint
            1, 0, 0, 0, 0, 0, 0, 0, 6, // captured watermark
        ]);
        let route_only = ROUTE_BYTES.to_vec();
        let cases = [
            (600, begin),
            (601, append),
            (602, commit),
            (603, rollback),
            (604, read),
            (605, route_only.clone()),
            (606, route_only.clone()),
            (607, route_only.clone()),
            (608, route_only),
        ];

        // Act
        // Assert
        for (message_type, payload) in cases {
            parse_request(
                &context(message_type, &payload),
                &payload,
                RouteFamily::new(7),
                SessionId(11),
                subscriber(),
            )
            .unwrap_or_else(|error| panic!("golden message {message_type} failed: {error}"));
        }
    }

    #[test]
    fn should_preserve_stream_wire_golden_vectors() {
        // Arrange
        // Act
        let success = encode_response(
            604,
            &StreamClientResponseBody::Ok {
                session_id: Some(9),
                data: b"ok".to_vec(),
            },
        );
        let error = encode_response(
            604,
            &StreamClientResponseBody::Error("session not found".into()),
        );
        let notification = encode_notify(7, &Route::new("stream://r/a/x"), b"ab");

        // Assert
        assert_eq!(
            success,
            vec![0, 1, 0, 0, 0, 0, 0, 0, 0, 9, 0, 0, 0, 2, b'o', b'k']
        );
        let decoded = fitz_core::protocol::error_codes::decode_wire_error(&error).expect("error");
        assert_eq!(
            (decoded.code, decoded.message.as_str()),
            (
                fitz_core::protocol::error_codes::stream::ERR_SESSION_NOT_FOUND,
                "session not found"
            )
        );
        let mut expected_notification = vec![0, 0, 0, 0, 0, 0, 0, 7];
        expected_notification.extend_from_slice(ROUTE_BYTES);
        expected_notification.extend_from_slice(&[0, 0, 0, 2, b'a', b'b']);
        assert_eq!(notification, expected_notification);
    }

    #[test]
    fn should_keep_stream_manifest_ids_plus_directions_frozen() {
        // Arrange
        // Act
        // Assert
        for message_id in 600..=609 {
            let entry = manifest::entry(MessageType::new(message_id))
                .unwrap_or_else(|| panic!("missing Stream manifest entry {message_id}"));
            assert_eq!(entry.message_id, message_id);
            assert_eq!(entry.domain, "stream");
            assert_eq!(entry.decoder, ManifestDecoder::Stream);
            assert_eq!(
                entry.direction,
                if message_id == 609 {
                    ManifestDirection::ServerToClient
                } else {
                    ManifestDirection::ClientToServer
                }
            );
        }
    }
}

#[path = "stream_envelope.rs"]
mod envelope_build;

pub use envelope_build::build_envelope;
