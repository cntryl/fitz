//! Async transport-edge handoff for synchronously decoded session messages.

use crate::api::buffer_budget::Full;
use crate::api::request_telemetry;
use crate::api::runtime_ingress::{count_call_refused_by_transport, Ingress, IngressDecision};
use crate::protocol::mux::ChannelMessage;
use crate::session::{Session, SessionError};
use bytes::Bytes;
use fitz_core::observability::operation::{Operation, Outcome};
use std::time::Instant;
use tracing::{trace, warn};

#[cfg(test)]
#[path = "session_receive_timestamps.rs"]
mod receive_timestamps;
#[cfg(test)]
#[path = "session_unread_replies.rs"]
mod unread_replies;

pub(super) fn is_stale_session_frame_error(error: &SessionError) -> bool {
    matches!(
        error,
        SessionError::IngressClose(reason) if reason.starts_with("unknown session:")
    )
}

/// Decode the one message in a transport frame and hand it to ingress.
///
/// # Errors
///
/// Returns `SessionError` when the frame is not exactly one message, ingress
/// signals backpressure, or ingress requests the session to close.
pub async fn process_session_frame(
    session: &mut Session,
    frame: Bytes,
    ingress: &dyn Ingress,
) -> Result<(), SessionError> {
    process_session_frame_at(session, frame, ingress, Instant::now()).await
}

/// Decode a transport frame with the time its complete bytes were received.
///
/// # Errors
///
/// Returns the same decoding, backpressure, and close errors as
/// [`process_session_frame`].
pub async fn process_session_frame_at(
    session: &mut Session,
    frame: Bytes,
    ingress: &dyn Ingress,
    received_at: Instant,
) -> Result<(), SessionError> {
    process_frame(session, frame, ingress, received_at, None).await
}

pub(crate) async fn process_bounded_session_frame_at(
    session: &mut Session,
    frame: crate::api::buffer_budget::Incoming,
    ingress: &dyn Ingress,
    received_at: Instant,
    outbound: &crate::api::outbound::SessionOutboundSink,
) -> Result<(), SessionError> {
    frame
        .dispatch(|bytes| process_frame(session, bytes, ingress, received_at, Some(outbound)))
        .await
}

fn reject_unsupported_frame(
    outbound: &crate::api::outbound::SessionOutboundSink,
    session_id: u64,
    message_type: u16,
    correlation: Option<std::num::NonZeroU64>,
) -> Result<(), SessionError> {
    outbound
        .connection
        .validate_unsupported_request(message_type, correlation)
        .map_err(|reason| SessionError::IngressClose(reason.to_owned()))?;
    let body = crate::protocol::error_codes::encode_error_body(
        crate::protocol::error_codes::protocol::ERR_UNSUPPORTED,
        "unsupported or server-only message type",
    );
    outbound
        .send_unadmitted_response(session_id, message_type, correlation, &body)
        .map_err(|error| {
            SessionError::IngressClose(format!(
                "cannot deliver unsupported-message response: {error:?}"
            ))
        })
}

/// Why `frame` is a `CONNECT` whose header must be refused, if it is one.
fn malformed_connect_reason(session: &Session, frame: &[u8]) -> Option<&'static str> {
    use crate::protocol::wire3::header::{decode_message, MessageError, FLAG_EXTENSIONS_PRESENT};
    if session.info().authenticated || frame.len() < 3 || frame[..2] != [0, 1] {
        return None;
    }
    match decode_message(frame, u32::MAX) {
        Ok((header, _))
            if header.correlation.is_some()
                || header.flags.bits() & !FLAG_EXTENSIONS_PRESENT != 0 =>
        {
            Some("CONNECT must use zero correlation and flags")
        }
        Err(MessageError::ReservedFlags { .. }) => {
            Some("CONNECT must not set reserved header flags")
        }
        _ => None,
    }
}

fn decode_frame_or_reject(
    session: &mut Session,
    frame: &Bytes,
    outbound: Option<&crate::api::outbound::SessionOutboundSink>,
) -> Result<Option<crate::protocol::mux::ChannelMessage>, SessionError> {
    match session.decode_frame(frame) {
        Ok(message) => Ok(Some(message)),
        Err(SessionError::Unsupported {
            message_type,
            correlation,
            reason,
        }) => {
            if let Some(outbound) = outbound {
                reject_unsupported_frame(
                    outbound,
                    session.info().session_id,
                    message_type,
                    correlation,
                )?;
                return Ok(None);
            }
            Err(SessionError::Unsupported {
                message_type,
                correlation,
                reason,
            })
        }
        Err(error) => Err(error),
    }
}

/// Answer a request that the session may not start now.
fn refuse_busy(
    session: &Session,
    message: &ChannelMessage,
    outbound: &crate::api::outbound::SessionOutboundSink,
    operation: Option<&Operation>,
    full: Full,
    received_at: Instant,
) -> Result<(), SessionError> {
    let code = crate::protocol::error_codes::protocol::ERR_BUSY;
    if let Some(operation) = operation {
        operation.finish(Outcome::Error(code));
    }
    let reason = match full {
        Full::Session => "connection max_in_flight reached; request was not accepted",
        Full::Shared => "unread replies fill the transport buffer; request was not accepted",
    };
    let (kind, correlation, body) = if message.msg_type.as_u16() == 302 {
        count_call_refused_by_transport(received_at, full);
        let id = crate::protocol::rpc_codec::extract_request_correlation_id(&message.payload)
            .map_err(SessionError::IngressClose)?;
        (
            303,
            None,
            crate::protocol::rpc_codec::encode_terminal_error_response_message_payload(
                &id, code, reason,
            ),
        )
    } else {
        (
            message.msg_type.as_u16(),
            message.correlation,
            Bytes::from(crate::protocol::error_codes::encode_error_body(
                code, reason,
            )),
        )
    };
    outbound
        .send_unadmitted_response(session.info().session_id, kind, correlation, &body)
        .map_err(|error| {
            SessionError::IngressClose(format!("cannot deliver connection BUSY: {error:?}"))
        })
}

async fn process_frame(
    session: &mut Session,
    frame: Bytes,
    ingress: &dyn Ingress,
    received_at: Instant,
    outbound: Option<&crate::api::outbound::SessionOutboundSink>,
) -> Result<(), SessionError> {
    match prepare_frame(session, &frame, ingress, received_at, outbound)? {
        Some(prepared) => prepared.dispatch.await,
        None => Ok(()),
    }
}

pub(super) fn rpc_completion(kind: u16, payload: &[u8]) -> bool {
    use crate::protocol::rpc_codec::{parse_cancellation_message, RpcCancellationMessage};
    kind == 303
        || (kind == 304
            && matches!(
                parse_cancellation_message(payload),
                Ok(RpcCancellationMessage::WorkerCleanupAck { .. })
            ))
}

struct Prepared<F> {
    kind: u16,
    completion: bool,
    publish: bool,
    dispatch: F,
}

fn prepare_frame<'a>(
    session: &mut Session,
    frame: &Bytes,
    ingress: &'a dyn Ingress,
    received_at: Instant,
    outbound: Option<&crate::api::outbound::SessionOutboundSink>,
) -> Result<
    Option<Prepared<impl std::future::Future<Output = Result<(), SessionError>> + Send + 'a>>,
    SessionError,
> {
    if outbound.is_some() {
        if let Some(reason) = malformed_connect_reason(session, frame) {
            return match ingress.reject_connect(session.info().session_id, reason) {
                IngressDecision::Close(close) => Err(SessionError::IngressClose(close)),
                _ => Err(SessionError::IngressClose(reason.to_owned())),
            };
        }
    }
    let Some(message) = decode_frame_or_reject(session, frame, outbound)? else {
        return Ok(None);
    };
    let channel = message.channel;
    let mut telemetry = None;
    if let Some(outbound) = outbound {
        if message.msg_type.as_u16() == 1 {
            outbound.connection.set_trace_context(
                session.supports_capability(crate::protocol::wire3::TRACE_CONTEXT_CAPABILITY_ID),
            );
        }
        if let Err(reason) = outbound.connection.validate_request(&message) {
            session.release_channel(channel);
            return Err(SessionError::IngressClose(reason.to_owned()));
        }
        let admitted = outbound.admit(&message);
        telemetry = request_telemetry::begin(&message, outbound.connection.trace_context());
        let operation = telemetry
            .as_ref()
            .and_then(|context| context.operation.as_ref());
        if let Err(full) = admitted {
            session.release_channel(channel);
            return refuse_busy(session, &message, outbound, operation, full, received_at)
                .map(|()| None);
        }
        if let Some(operation) = operation {
            outbound.connection.trace(&message, operation);
        }
    }
    let session_id = session.info().session_id;
    let gap_capable =
        session.supports_capability(crate::protocol::wire3::STREAM_GAP_SEQUENCE_CAPABILITY_ID);
    session.release_channel(channel);
    let kind = message.msg_type.as_u16();
    Ok(Some(Prepared {
        kind,
        completion: rpc_completion(kind, &message.payload),
        publish: kind == 500 && !message.flags.is_ack_requested(),
        dispatch: async move {
            let ingress_start = Instant::now();
            let handoff = ingress.on_frame_received_at(
                session_id,
                channel,
                message.msg_type,
                message.payload,
                crate::protocol::wire2::header::HeaderLabels {
                    correlation: message.correlation,
                    flags: message.flags,
                    extensions: message.extensions,
                    stream_gap_seq: message.msg_type.as_u16() == 607 && gap_capable,
                },
                received_at,
            );
            let decision = request_telemetry::scope(telemetry, handoff).await;
            crate::observability::hot_path_histogram_observe_us(
                crate::observability::METRIC_SESSION_INGRESS_HANDOFF_LATENCY,
                u64::try_from(
                    ingress_start
                        .elapsed()
                        .as_micros()
                        .min(u128::from(u64::MAX)),
                )
                .unwrap_or(u64::MAX),
            );

            match decision {
                IngressDecision::Accept => {
                    trace!(session_id = session_id, "Ingress accepted frame");
                    Ok(())
                }
                IngressDecision::Backpressure => {
                    warn!(session_id = session_id, channel = ?channel, "Ingress backpressure");
                    Err(SessionError::Backpressure(channel))
                }
                IngressDecision::Close(reason) => {
                    warn!(session_id = session_id, reason = %reason, "Ingress requested close");
                    Err(SessionError::IngressClose(reason))
                }
            }
        },
    }))
}

mod multiplex;
pub(super) use multiplex::{admitted, extra_credit, process_frames, FrameContext};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::runtime_ingress::IngressDecision;
    use crate::protocol::message::MessageType;
    use crate::protocol::wire2::header::{encode_message, HeaderFlags};
    use crate::session::{
        CloseReason, NewSessionConfig, SessionInfo, SessionMetadata, SessionPermissions,
        TransportKind,
    };

    struct BackpressureIngress;

    #[derive(Default)]
    struct RecordingIngress {
        message_types: std::sync::Mutex<Vec<MessageType>>,
        correlations: std::sync::Mutex<Vec<Option<std::num::NonZeroU64>>>,
    }

    #[async_trait::async_trait]
    impl Ingress for BackpressureIngress {
        async fn on_open(&self, _session: SessionInfo) -> Result<u64, String> {
            Ok(1)
        }

        async fn on_frame(
            &self,
            _session_id: u64,
            _channel_id: crate::protocol::frame::ChannelId,
            _msg_type: MessageType,
            _message_payload: Bytes,
            _correlation: Option<std::num::NonZeroU64>,
        ) -> IngressDecision {
            IngressDecision::Backpressure
        }

        async fn on_close(&self, _session_id: u64, _reason: CloseReason) {}

        fn get_session_info(&self, _session_id: u64) -> Option<SessionInfo> {
            None
        }

        fn record_frame_received(&self, _session_id: u64) {}

        fn record_frame_sent(&self, _session_id: u64) {}
    }

    #[async_trait::async_trait]
    impl Ingress for RecordingIngress {
        async fn on_open(&self, _session: SessionInfo) -> Result<u64, String> {
            Ok(1)
        }

        async fn on_frame(
            &self,
            _session_id: u64,
            _channel_id: crate::protocol::frame::ChannelId,
            msg_type: MessageType,
            _message_payload: Bytes,
            correlation: Option<std::num::NonZeroU64>,
        ) -> IngressDecision {
            self.message_types.lock().unwrap().push(msg_type);
            self.correlations.lock().unwrap().push(correlation);
            IngressDecision::Accept
        }

        async fn on_close(&self, _session_id: u64, _reason: CloseReason) {}

        fn get_session_info(&self, _session_id: u64) -> Option<SessionInfo> {
            None
        }

        fn record_frame_received(&self, _session_id: u64) {}

        fn record_frame_sent(&self, _session_id: u64) {}
    }

    #[tokio::test]
    async fn should_return_backpressure_error_given_ingress_backpressure() {
        // Arrange
        let config = NewSessionConfig::unauthenticated(
            TransportKind::Tcp,
            None,
            SessionPermissions::empty(),
            SessionMetadata::new(),
            10,
            None,
            crate::runtime::routing::RouteFamily::new(1),
        );
        let mut session = Session::new(42, config);
        let frame = Bytes::from(encode_message(
            1,
            HeaderFlags::none(),
            None,
            b"backpressure",
        ));

        // Act
        let result = process_session_frame(&mut session, frame, &BackpressureIngress).await;

        // Assert
        assert!(matches!(result, Err(SessionError::Backpressure(_))));
    }

    fn test_session() -> Session {
        Session::new(
            42,
            NewSessionConfig::unauthenticated(
                TransportKind::Tcp,
                None,
                SessionPermissions::empty(),
                SessionMetadata::new(),
                10,
                None,
                crate::runtime::routing::RouteFamily::new(1),
            ),
        )
    }

    #[tokio::test]
    async fn should_reject_a_frame_carrying_more_than_one_message() {
        // Arrange
        let mut session = test_session();
        let mut frame = encode_message(1, HeaderFlags::none(), None, b"token");
        frame.extend_from_slice(&encode_message(200, HeaderFlags::none(), None, b"mutation"));
        let ingress = RecordingIngress::default();

        // Act
        let result = process_session_frame(&mut session, Bytes::from(frame), &ingress).await;

        // Assert
        assert!(matches!(result, Err(SessionError::Decode(_))));
        assert!(ingress.message_types.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn should_pass_the_header_correlation_to_ingress() {
        // Arrange
        let mut session = test_session();
        let correlation = std::num::NonZeroU64::new(77);
        let frame = Bytes::from(encode_message(
            200,
            HeaderFlags::none(),
            correlation,
            b"mutation",
        ));
        let ingress = RecordingIngress::default();

        // Act
        let result = process_session_frame(&mut session, frame, &ingress).await;

        // Assert
        assert!(result.is_ok());
        assert_eq!(
            *ingress.message_types.lock().unwrap(),
            vec![MessageType::new(200)]
        );
        assert_eq!(*ingress.correlations.lock().unwrap(), vec![correlation]);
    }

    #[tokio::test]
    async fn should_report_a_reserved_flag_bit_as_unsupported_without_dispatch() {
        // Arrange
        let mut session = test_session();
        let correlation = std::num::NonZeroU64::new(77);
        let mut frame = encode_message(200, HeaderFlags::none(), correlation, b"mutation");
        frame[2] |= 0b1000_0000;
        let ingress = RecordingIngress::default();

        // Act
        let result = process_session_frame(&mut session, Bytes::from(frame), &ingress).await;

        // Assert
        assert!(matches!(
            result,
            Err(SessionError::Unsupported {
                message_type: 200,
                correlation: Some(c),
                ..
            }) if Some(c) == correlation
        ));
        assert!(ingress.message_types.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn should_pass_no_correlation_for_a_zero_header() {
        // Arrange
        let mut session = test_session();
        let frame = Bytes::from(encode_message(202, HeaderFlags::none(), None, b"bare"));
        let ingress = RecordingIngress::default();

        // Act
        let result = process_session_frame(&mut session, frame, &ingress).await;

        // Assert
        assert!(result.is_ok());
        assert_eq!(*ingress.correlations.lock().unwrap(), vec![None]);
    }
}
