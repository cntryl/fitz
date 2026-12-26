//! Coverage for the review findings on Lease `LIST` and wildcard `SUBSCRIBE`:
//! the wildcard registration cap, exact keyed lookup, eager atomic snapshot
//! materialization with a bounded-candidates ceiling, cursor-offset binding,
//! retained-memory eviction, and session-bound snapshot lifecycle.

use super::*;
use crate::domain::protocol::{LeaseListCursor, LEASE_LIST_MAX_CANDIDATES_PER_SCAN};

struct FullResponseSink {
    calls: Arc<std::sync::atomic::AtomicUsize>,
}

impl fitz_core::runtime::MailboxSink for FullResponseSink {
    fn deliver(&self, _envelope: Envelope) -> Result<(), fitz_core::runtime::DeliveryError> {
        self.calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Err(fitz_core::runtime::DeliveryError::MailboxFull {
            capacity: 1,
            current_len: 1,
        })
    }

    fn deliver_high_priority(
        &self,
        envelope: Envelope,
    ) -> Result<(), fitz_core::runtime::DeliveryError> {
        self.deliver(envelope)
    }
}

fn continuation_payload(pattern: &str, cursor: LeaseListCursor, limit: u32) -> Bytes {
    let mut encoder = crate::wire::payload_codec::PayloadEncoder::new();
    encoder.put_string(pattern);
    encoder.put_u8(1);
    encoder.put_u64(cursor.snapshot_id);
    encoder.put_u32(cursor.offset);
    encoder.put_u32(limit);
    Bytes::from(encoder.finish())
}

fn new_list_test_sink() -> LeaseDomain {
    LeaseDomain::new(
        Arc::new(Router::new()),
        crate::control::admin::AdminReadModel::new(),
    )
}

fn subscribe_lease_pattern(
    sink: &LeaseDomain,
    family: RouteFamily,
    session_id: u64,
    source: &RouteAddress,
    destination: &RouteAddress,
    mailbox: &Mailbox,
    pattern: &str,
) -> u8 {
    let request = crate::domain::LeaseClientRequest::new(
        fitz_core::runtime::ClientFrameMeta::new(
            session_id,
            ClientChannel::Sub,
            crate::wire::lease_codec::msg_type::SUBSCRIBE,
            family,
        ),
        Ok(crate::domain::LeaseClientFrame::Sub(
            crate::domain::LeaseSubscriptionMessage::Subscribe {
                family_id: family,
                route: Route::new(pattern),
                session_id,
                subscriber: source.clone(),
            },
        )),
    );
    sink.deliver(Envelope::from_route(
        source.clone(),
        destination.clone(),
        request,
    ))
    .expect("deliver lease subscription");
    let response = receive_envelope(mailbox, "lease subscription response")
        .into_payload::<FrameContext>()
        .expect("lease subscription response frame");
    parse_status_only(&response.payload).1
}

fn acquire_immediate(
    sink: &LeaseDomain,
    family: RouteFamily,
    route: &str,
    owner_session_id: u64,
    owner_id: &str,
) -> u64 {
    let request = LeaseAcquireRequest {
        key: lease_key(family, route),
        owner_session_id,
        // Sink-level tests bypass ingress, which normally scopes the raw
        // client-supplied owner_id before it ever reaches `handle_acquire`
        // (see `session_scoped_owner_id`). Scope it here too so
        // `logical_owner_id` (what LIST actually reports) round-trips the
        // same way it would over the real wire path.
        owner_id: crate::domain::protocol::session_scoped_owner_id(owner_session_id, owner_id),
        ttl_secs: 300,
        wait_seconds: 0,
        reply_source: RouteAddress::new(family, Route::new("internal://domain/lease")),
        reply_destination: None,
        channel: ClientChannel::Lease,
        route_family: family,
        correlation: None,
    };
    let response = sink.acquire_for_tests(request);
    let LeaseResponse::Acquired { fencing_token } = response else {
        panic!("expected immediate acquisition of {route}, got {response:?}");
    };
    fencing_token
}

fn parse_status_only(payload: &bytes::Bytes) -> (u8, u8, ()) {
    (0, payload.first().copied().unwrap_or(1), ())
}

mod cursor;
mod retention;
mod scans;
mod subscriptions;
