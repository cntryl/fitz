//! Connection admission and the `CONNECT_REJECTED` write barrier.

use crate::protocol::mux::ChannelMessage;
use crate::protocol::wire3::extensions::{decode_core_payload, ExtensionDirection};
use crate::protocol::wire3::header::{decode_message, MessageHeader};
use fitz_core::observability::operation::{Operation, Outcome};
use parking_lot::Mutex;
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

pub(crate) const MAX_IN_FLIGHT: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Request {
    Header(u16, Option<NonZeroU64>),
    Rpc([u8; 16]),
    /// A cancellation result names the call. An error answer names only the
    /// correlation, so the slot keeps both.
    Cancel([u8; 16], Option<NonZeroU64>),
}

/// The core of an answer, which may have extension fields.
fn answer_core<'a>(header: &MessageHeader, payload: &'a [u8]) -> &'a [u8] {
    decode_core_payload(
        payload,
        header.message_type,
        ExtensionDirection::BrokerToClient,
        header.flags.is_extensions_present(),
    )
    .ok()
    .and_then(|core| core.get(payload))
    .unwrap_or(payload)
}

/// Read success or the Fitz error code from the core of a terminal response.
fn response_outcome(message_type: u16, payload: &[u8]) -> Outcome {
    let code = |body: &[u8]| {
        crate::protocol::error_codes::decode_error_body(body)
            .ok()
            .map(|(code, _)| code)
    };
    let error = if message_type == 303 {
        // A worker's response body is opaque; only an RPC-block error envelope
        // in the broker's terminal shape counts.
        payload
            .get(29..)
            .and_then(code)
            .filter(|code| (6_000..7_000).contains(code))
    } else if payload.first() == Some(&1) {
        code(payload)
    } else {
        None
    };
    error.map_or(Outcome::Ok, Outcome::Error)
}

#[derive(Default)]
pub(crate) struct ConnectionState {
    requests: Mutex<Vec<(Request, Option<Operation>)>>,
    trace_context: AtomicBool,
    connect_seen: AtomicBool,
    hello_sent: AtomicBool,
    rejection_queued: AtomicBool,
    rejection_flushed: AtomicBool,
    rejection_written: tokio::sync::Notify,
}

fn uuid(bytes: &[u8]) -> Option<[u8; 16]> {
    bytes.get(..16)?.try_into().ok()
}

impl ConnectionState {
    pub(super) fn hello_sent(&self) -> bool {
        self.hello_sent.load(Ordering::Acquire)
    }
    pub(crate) fn validate_request(&self, message: &ChannelMessage) -> Result<(), &'static str> {
        let kind = message.msg_type.as_u16();
        if kind == 1 {
            if message.correlation.is_some()
                || message.flags.bits() & !crate::protocol::wire3::header::FLAG_EXTENSIONS_PRESENT
                    != 0
            {
                return Err("CONNECT must use zero correlation and flags");
            }
            self.connect_seen.store(true, Ordering::Release);
            return Ok(());
        }
        if !self.connect_seen.load(Ordering::Acquire) {
            return Err("CONNECT must be the first message");
        }
        let policy = crate::protocol::manifest::client_entry(
            crate::protocol::message::MessageType::new(kind),
        )
        .map_err(|_| "unsupported client message type")?
        .correlation;
        let correlation_required = match policy {
            crate::protocol::manifest::CorrelationPolicy::Required => true,
            crate::protocol::manifest::CorrelationPolicy::NoResponse
            | crate::protocol::manifest::CorrelationPolicy::Handshake => false,
            crate::protocol::manifest::CorrelationPolicy::AckOptional => {
                message.flags.is_ack_requested()
            }
            crate::protocol::manifest::CorrelationPolicy::RpcCancelOrAck => {
                message.payload.first() == Some(&1)
            }
        };
        if correlation_required && message.correlation.is_none() {
            return Err("request correlation must be non-zero");
        }
        if !correlation_required && message.correlation.is_some() {
            return Err("message must use zero correlation");
        }
        Ok(())
    }

    pub(crate) fn validate_unsupported_request(
        &self,
        message_type: u16,
        correlation: Option<NonZeroU64>,
    ) -> Result<(), &'static str> {
        if message_type == 1 {
            self.connect_seen.store(true, Ordering::Release);
            return Ok(());
        }
        if !self.connect_seen.load(Ordering::Acquire) {
            return Err("CONNECT must be the first message");
        }
        if correlation.is_none() {
            return Err("request correlation must be non-zero");
        }
        Ok(())
    }

    /// The slot a request occupies until its response, if it has one.
    fn slot(message: &ChannelMessage) -> Option<Request> {
        match message.msg_type.as_u16() {
            500 if !message.flags.is_ack_requested() => None,
            302 => uuid(&message.payload).map(Request::Rpc),
            // Malformed controls are discarded by the domain without a reply,
            // so only valid caller cancellations may acquire a response slot.
            304 => match crate::protocol::rpc_codec::parse_cancellation_message(&message.payload) {
                Ok(crate::protocol::rpc_codec::RpcCancellationMessage::CallerCancel {
                    correlation_id,
                    ..
                }) => Some(Request::Cancel(
                    *correlation_id.as_bytes(),
                    message.correlation,
                )),
                _ => None,
            },
            1 | 303 => None,
            kind => Some(Request::Header(kind, message.correlation)),
        }
    }

    /// Whether the message is a request that adds a reply. Cancelling a call
    /// ends one.
    pub(super) fn starts_work(message: &ChannelMessage) -> bool {
        matches!(
            Self::slot(message),
            Some(Request::Header(..) | Request::Rpc(_))
        )
    }

    pub(crate) fn admit(&self, message: &ChannelMessage) -> bool {
        let Some(request) = Self::slot(message) else {
            return true;
        };
        let mut requests = self.requests.lock();
        if requests.len() >= MAX_IN_FLIGHT {
            return false;
        }
        requests.push((request, None));
        true
    }

    /// End `operation` when the response to an admitted `message` is queued.
    pub(crate) fn trace(&self, message: &ChannelMessage, operation: &Operation) {
        let Some(request) = Self::slot(message) else {
            return;
        };
        let mut requests = self.requests.lock();
        if let Some((_, slot)) = requests
            .iter_mut()
            .rev()
            .find(|(pending, slot)| *pending == request && slot.is_none())
        {
            operation.expect_reply();
            *slot = Some(operation.clone());
        }
    }

    /// Whether this session may receive `trace_context` values.
    pub(crate) fn trace_context(&self) -> bool {
        self.trace_context.load(Ordering::Acquire)
    }

    pub(crate) fn set_trace_context(&self, negotiated: bool) {
        self.trace_context.store(negotiated, Ordering::Release);
    }

    /// Release the oldest slot the response answers and end its operation.
    ///
    /// Two cancellations of one call are told apart only by their order, so the
    /// remaining slots keep theirs.
    fn release(&self, answers: impl Fn(Request) -> bool, outcome: Outcome, response_bytes: usize) {
        let operation = {
            let mut requests = self.requests.lock();
            let index = requests.iter().position(|(pending, _)| answers(*pending));
            index.and_then(|index| requests.remove(index).1)
        };
        if let Some(operation) = operation {
            operation.add_response_bytes(response_bytes);
            operation.finish(outcome);
        }
    }

    /// Count a frame that answers `request` without ending it.
    fn partial(&self, request: Request, response_bytes: usize) {
        let requests = self.requests.lock();
        if let Some((_, Some(operation))) = requests.iter().find(|(pending, _)| *pending == request)
        {
            operation.add_response_bytes(response_bytes);
        }
    }

    /// Called only after a response was accepted by the transport queue.
    pub(super) fn sent(&self, frame: &[u8]) {
        let Ok((header, payload)) = decode_message(frame, u32::MAX) else {
            return;
        };
        let request = match header.message_type {
            2 => {
                self.hello_sent.store(true, Ordering::Release);
                return;
            }
            3 => {
                self.rejection_queued.store(true, Ordering::Release);
                return;
            }
            // A queued acquire retains its slot until the later grant/error.
            400 if payload.starts_with(&[0, 2]) => {
                self.partial(Request::Header(400, header.correlation), payload.len());
                return;
            }
            303 if payload.get(24).is_some_and(|flags| flags & 1 != 0) => {
                uuid(payload).map(Request::Rpc)
            }
            303 => {
                if let Some(id) = uuid(payload) {
                    self.partial(Request::Rpc(id), payload.len());
                }
                return;
            }
            305 if payload.first() == Some(&4) => {
                if let Some(id) = uuid(&payload[1..]) {
                    self.cancelled(id, payload.get(17).copied(), payload.len());
                }
                return;
            }
            304 => {
                let refused = header.correlation;
                self.release(
                    |pending| matches!(pending, Request::Cancel(_, id) if id == refused),
                    response_outcome(header.message_type, answer_core(&header, payload)),
                    payload.len(),
                );
                return;
            }
            302 | 305 => return,
            kind => Some(Request::Header(kind, header.correlation)),
        };
        let Some(request) = request else { return };
        self.release(
            |pending| pending == request,
            response_outcome(header.message_type, answer_core(&header, payload)),
            payload.len(),
        );
    }

    /// Release what the cancellation result for `call` settles.
    fn cancelled(&self, call: [u8; 16], result: Option<u8>, response_bytes: usize) {
        use crate::protocol::rpc_codec::RpcCancellationResult as CancelResult;
        self.release(
            |pending| matches!(pending, Request::Cancel(id, _) if id == call),
            Outcome::Ok,
            response_bytes,
        );
        // These results detach the caller, so no response to the call follows.
        let detaches = [
            CancelResult::QueuedRemoved,
            CancelResult::Forwarded,
            CancelResult::ForwardingFailed,
        ];
        if detaches.iter().any(|detach| result == Some(*detach as u8)) {
            self.release(
                |pending| pending == Request::Rpc(call),
                Outcome::Cancelled,
                0,
            );
        }
    }

    pub(crate) fn mark_rejection_flushed(&self) {
        self.rejection_flushed.store(true, Ordering::Release);
        self.rejection_written.notify_one();
    }

    pub(crate) async fn flush_rejection(&self) {
        if !self.rejection_queued.load(Ordering::Acquire) {
            return;
        }
        let written = self.rejection_written.notified();
        if !self.rejection_flushed.load(Ordering::Acquire) {
            let _ = tokio::time::timeout(Duration::from_secs(1), written).await;
        }
    }
}

#[cfg(test)]
mod tests;
