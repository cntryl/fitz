// LAYER: API
//! The answers to requests whose route ingress cannot read.
//!
//! Ingress reads the route of a request before the domain sees it, because the
//! permission check needs it. When that fails the request must stop here, so
//! ingress owes the client the error the domain's contract documents. This
//! table is the only place that says which one.

use super::types_and_helpers::{extract_auth_route_for_domain, ingress_descriptor};
use super::DispatchDomain;
use crate::domains::kv::KvError;
use crate::domains::rpc::protocol::RpcDecodeError;
use crate::protocol::error_codes::{kv, lease, notice, queue, rpc, schedule, stream};
use crate::protocol::payload_codec::{PayloadDecoder, PayloadEncoder};
use std::borrow::Cow;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum UnreadableRequestAnswer {
    /// Answer this error and keep the session.
    Code(u16),
    /// The contract documents a close instead of an error.
    Close,
    /// Answer this error, or close on a broker that requires authentication.
    CodeOrCloseWithAuth(u16),
}

use UnreadableRequestAnswer::{Close, Code, CodeOrCloseWithAuth};

struct UnreadableRequest {
    message_ids: &'static [u16],
    /// The payload decodes, but its route or pattern is not one the domain has.
    route: UnreadableRequestAnswer,
    /// The payload does not decode.
    payload: UnreadableRequestAnswer,
}

const UNREADABLE_REQUESTS: &[UnreadableRequest] = &[
    // KV
    UnreadableRequest {
        message_ids: &[100],
        route: Close,
        payload: Close,
    },
    UnreadableRequest {
        message_ids: &[109, 110],
        route: Code(kv::ERR_INVALID_SUBSCRIPTION_PATTERN),
        payload: Code(kv::ERR_INVALID_SUBSCRIPTION_PATTERN),
    },
    UnreadableRequest {
        message_ids: &[112],
        route: Code(kv::ERR_INVALID_ROUTE),
        payload: Code(kv::ERR_BAD_REQUEST),
    },
    UnreadableRequest {
        message_ids: &[113],
        route: Code(kv::ERR_BAD_REQUEST),
        payload: Code(kv::ERR_BAD_REQUEST),
    },
    // Queue
    UnreadableRequest {
        message_ids: &[200, 202, 203, 204, 210],
        route: Code(queue::ERR_BAD_REQUEST),
        payload: Code(queue::ERR_BAD_REQUEST),
    },
    UnreadableRequest {
        message_ids: &[207, 208],
        route: Code(queue::ERR_INVALID_SUBSCRIPTION_PATTERN),
        payload: Code(queue::ERR_INVALID_SUBSCRIPTION_PATTERN),
    },
    // RPC
    UnreadableRequest {
        message_ids: &[300, 301],
        route: Code(rpc::ERR_INVALID_SUBSCRIPTION_PATTERN),
        payload: Code(rpc::ERR_BAD_REQUEST),
    },
    UnreadableRequest {
        message_ids: &[302],
        route: Code(rpc::ERR_INVALID_ROUTE),
        payload: Code(rpc::ERR_BAD_REQUEST),
    },
    // Lease
    UnreadableRequest {
        message_ids: &[400, 401, 402, 403],
        route: Code(lease::ERR_BAD_REQUEST),
        payload: Code(lease::ERR_BAD_REQUEST),
    },
    UnreadableRequest {
        message_ids: &[407, 408, 410],
        route: Code(lease::ERR_INVALID_PATTERN),
        payload: Code(lease::ERR_BAD_REQUEST),
    },
    // Notice
    UnreadableRequest {
        message_ids: &[500],
        route: Code(notice::ERR_INVALID_ROUTE),
        payload: CodeOrCloseWithAuth(notice::ERR_BAD_REQUEST),
    },
    UnreadableRequest {
        message_ids: &[501],
        route: Code(notice::ERR_INVALID_PATTERN),
        payload: Code(notice::ERR_BAD_REQUEST),
    },
    // Stream
    UnreadableRequest {
        message_ids: &[600, 610],
        route: Code(stream::ERR_INVALID_ROUTE),
        payload: Code(stream::ERR_BAD_REQUEST),
    },
    UnreadableRequest {
        message_ids: &[604, 605, 606, 607, 608, 613],
        route: Code(stream::ERR_INVALID_SUBSCRIPTION_PATTERN),
        payload: Code(stream::ERR_BAD_REQUEST),
    },
    // Schedule
    UnreadableRequest {
        message_ids: &[700, 701, SCHEDULE_CREATE_BATCH],
        route: Code(schedule::ERR_INVALID_TARGET),
        payload: Code(schedule::ERR_BAD_REQUEST),
    },
    UnreadableRequest {
        message_ids: &[703, 704],
        route: Code(schedule::ERR_INVALID_SUBSCRIPTION_PATTERN),
        payload: Code(schedule::ERR_BAD_REQUEST),
    },
];

pub(super) const SCHEDULE_CREATE_BATCH: u16 = 706;

/// How to answer a request whose route could not be read, or `None` for a
/// message that carries no route.
pub(super) fn unreadable_request_answer(
    domain: DispatchDomain,
    msg_type: u16,
    payload: &[u8],
) -> Option<UnreadableRequestAnswer> {
    let request = UNREADABLE_REQUESTS
        .iter()
        .find(|request| request.message_ids.contains(&msg_type))?;
    Some(if only_the_route_is_refused(domain, msg_type, payload) {
        request.route
    } else {
        request.payload
    })
}

/// What to tell the client along with `code`, in the words its domain uses for
/// the same fault. `error` is what the route reader made of the request.
pub(super) fn unreadable_request_message<'a>(
    domain: DispatchDomain,
    msg_type: u16,
    payload: &[u8],
    code: u16,
    error: &'a str,
) -> Cow<'a, str> {
    let is_call = ingress_descriptor(domain).answers_with_terminal_reply(msg_type);
    match code {
        rpc::ERR_INVALID_ROUTE => return RpcDecodeError::CALL_ROUTE_MESSAGE.into(),
        rpc::ERR_INVALID_SUBSCRIPTION_PATTERN => {
            return RpcDecodeError::REGISTRATION_PATTERN_MESSAGE.into()
        }
        rpc::ERR_BAD_REQUEST if is_call => return "RPC request parse failed".into(),
        rpc::ERR_BAD_REQUEST => return RpcDecodeError::UNDECODABLE_MESSAGE.into(),
        _ => {}
    }
    let error = refused_pattern(domain, msg_type, payload).map_or(Cow::Borrowed(error), Cow::Owned);
    if code == kv::ERR_INVALID_SUBSCRIPTION_PATTERN {
        let message = error.into_owned();
        return KvError::InvalidSubscriptionPattern(message)
            .to_string()
            .into();
    }
    error
}

/// Why the domain does not accept the pattern of a subscription, or `None` when
/// the pattern is not what is wrong with the request.
fn refused_pattern(domain: DispatchDomain, msg_type: u16, payload: &[u8]) -> Option<String> {
    // Lease refuses its patterns in the words of the route reader.
    if domain == DispatchDomain::Lease
        || !ingress_descriptor(domain).is_pattern_registration(msg_type)
        || !only_the_route_is_refused(domain, msg_type, payload)
    {
        return None;
    }
    let mut decoder = PayloadDecoder::new(payload);
    let pattern = decoder.get_string_ref().ok()?;
    domain
        .descriptor()
        .compile_registration_pattern(pattern)
        .err()
}

/// Whether the payload decodes and nothing but its route is wrong.
///
/// The codecs report both faults as text. Decoding the request again with a
/// route the domain accepts tells them apart.
fn only_the_route_is_refused(domain: DispatchDomain, msg_type: u16, payload: &[u8]) -> bool {
    if msg_type == SCHEDULE_CREATE_BATCH {
        return crate::protocol::schedule_codec::decode_batch_routes(payload).is_ok();
    }
    with_accepted_route(domain, msg_type, payload)
        .is_some_and(|request| extract_auth_route_for_domain(domain, msg_type, &request).is_ok())
}

/// The payload with its route replaced, or `None` when the route field itself
/// does not decode.
fn with_accepted_route(domain: DispatchDomain, msg_type: u16, payload: &[u8]) -> Option<Vec<u8>> {
    const REQUEST_ID_BYTES: usize = 16;
    let route_at = if ingress_descriptor(domain).answers_with_terminal_reply(msg_type) {
        REQUEST_ID_BYTES
    } else {
        0
    };
    let (before, from_route) = payload.split_at_checked(route_at)?;
    let mut decoder = PayloadDecoder::new(from_route);
    decoder.get_string_ref().ok()?;
    let after = &from_route[decoder.offset()..];

    let resource = match domain {
        DispatchDomain::Schedule => "realm/area/resource/operation",
        _ => "realm/area/resource",
    };
    let mut request = PayloadEncoder::with_capacity(payload.len());
    request.put_raw(before);
    request.put_string(&format!("{}://{resource}", domain.as_str()));
    request.put_raw(after);
    Some(request.finish())
}
