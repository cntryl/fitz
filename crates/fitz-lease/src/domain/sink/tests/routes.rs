//! Every client route reaches Lease state through one strict form:
//! `lease://`, then non-empty segments, within the shared route bounds.

use super::*;
use crate::lease_codec::{extract_auth_route, msg_type, unroutable_request_error_code};
use crate::wire::error_codes::lease::{ERR_BAD_REQUEST, ERR_INVALID_PATTERN};
use fitz_core::utils::route_shape::MAX_ROUTE_BYTES;

const HELD: &str = "lease://acme/locks/held";
const SESSION: u64 = 7;

/// Spellings of [`HELD`], and a new lease, that are not the strict form.
fn malformed_routes() -> Vec<String> {
    let mut routes: Vec<String> = ["acme/locks/held", "acme/locks/free"]
        .iter()
        .flat_map(|path| {
            [
                "",
                "/",
                "kv://",
                "LEASE://",
                "Lease://",
                "lease:///",
                "lease:/",
                "://",
                " lease://",
            ]
            .map(|prefix| format!("{prefix}{path}"))
        })
        .collect();
    routes.push(format!(
        "lease://acme/locks/{}",
        "x".repeat(MAX_ROUTE_BYTES)
    ));
    routes.push("lease://acme/locks/hel*".to_string());
    routes
}

fn encode_lease_list(selector: &str) -> Bytes {
    let mut encoder = PayloadEncoder::new();
    encoder.put_string(selector);
    encoder.put_u8(0);
    encoder.put_u32(0);
    Bytes::from(encoder.finish())
}

/// One request of every client message type, valid except for `route`.
fn requests(route: &str, token: u64) -> [(u16, Bytes); 7] {
    [
        (msg_type::ACQUIRE, encode_lease_acquire(route, "owner", 30)),
        (
            msg_type::RENEW,
            encode_lease_extend(route, "owner", token, 30),
        ),
        (msg_type::QUERY, encode_lease_query(route)),
        (msg_type::LIST, encode_lease_list(route)),
        (msg_type::SUBSCRIBE, encode_lease_subscribe(route)),
        (msg_type::UNSUBSCRIBE, encode_lease_subscribe(route)),
        (
            msg_type::RELEASE,
            encode_lease_release(route, "owner", token),
        ),
    ]
}

/// A Lease domain and one session that holds [`HELD`] and watches it.
struct Fixture {
    sink: LeaseDomain,
    mailbox: Arc<Mailbox>,
    token: u64,
}

impl Fixture {
    fn new() -> Self {
        let router = Arc::new(Router::new());
        let mailbox = Arc::new(Mailbox::new(8));
        router.register(Self::address("inbox://session/7"), mailbox.clone());
        let sink = LeaseDomain::new(router, crate::control::admin::AdminReadModel::new());
        let mut fixture = Self {
            sink,
            mailbox,
            token: 0,
        };
        let acquire = encode_lease_acquire(HELD, "owner", 300);
        let acquired = fixture.send(true, msg_type::ACQUIRE, &acquire);
        fixture.token = u64::from_be_bytes(acquired[2..10].try_into().expect("fencing token"));
        fixture.send(true, msg_type::SUBSCRIBE, &encode_lease_subscribe(HELD));
        fixture
    }

    fn address(route: &str) -> RouteAddress {
        RouteAddress::new(RouteFamily::new(1), Route::new(route))
    }

    /// Send a request as ingress builds it, or as an unprepared frame.
    fn send(&self, prepared: bool, id: u16, payload: &Bytes) -> Bytes {
        let family = RouteFamily::new(1);
        let frame = FrameContext::new(
            SESSION,
            ChannelId::Lease,
            MessageType::new(id),
            payload.clone(),
            family,
        );
        let source = Self::address("inbox://session/7");
        let destination = Self::address("lease://inbound");
        let envelope = if prepared {
            let request = fitz_core::dispatch::DomainEnvelopeBuildRequest {
                session_id: SESSION,
                channel_id: ChannelId::Lease,
                route_family: family,
                msg_type: MessageType::new(id),
                payload: payload.clone(),
                source,
                destination,
                correlation: None,
                ack_requested: false,
                extensions: crate::wire::wire3::extensions::KnownFields::none(),
                stream_gap_seq: false,
                received_at: Instant::now(),
            };
            let meta = fitz_core::dispatch::client_frame_meta(&request);
            crate::lease_codec::build_envelope(request, meta, &frame)
        } else {
            Envelope::from_route(source, destination, frame)
        };
        self.sink.deliver(envelope).expect("deliver lease frame");
        receive_envelope(&self.mailbox, "lease response")
            .payload::<FrameContext>()
            .expect("lease response frame")
            .payload
            .clone()
    }
}

#[test]
fn should_refuse_malformed_routes_without_touching_lease_state() {
    // Arrange
    let fixture = Fixture::new();
    let mut unexpected = Vec::new();

    // Act
    for route in malformed_routes() {
        for prepared in [true, false] {
            for (id, payload) in requests(&route, fixture.token) {
                let reply = fixture.send(prepared, id, &payload);
                let code = crate::wire::error_codes::decode_error_body(&reply).map(|body| body.0);
                let expected = match id {
                    msg_type::SUBSCRIBE | msg_type::UNSUBSCRIBE | msg_type::LIST => {
                        ERR_INVALID_PATTERN
                    }
                    _ => ERR_BAD_REQUEST,
                };
                if code != Ok(expected) || unroutable_request_error_code(id, &payload) != expected {
                    unexpected.push((id, prepared, route.clone(), code));
                }
            }
        }
    }

    // Assert
    assert!(unexpected.is_empty(), "{unexpected:?}");
    assert_eq!(fixture.sink.lease_count(), 1);
    assert_eq!(fixture.sink.subscription_count(), 1);
}

#[test]
fn should_answer_undecodable_requests_with_the_code_ingress_uses() {
    // Arrange
    let fixture = Fixture::new();
    let truncated = requests("acme/locks/free", 1).map(|(id, mut payload)| {
        payload.truncate(payload.len() - 1);
        (id, payload)
    });

    // Act
    let codes = truncated.map(|(id, payload)| {
        let reply = fixture.send(true, id, &payload);
        let code = crate::wire::error_codes::decode_error_body(&reply).map(|body| body.0);
        (id, code, unroutable_request_error_code(id, &payload))
    });

    // Assert
    for (id, domain_code, ingress_code) in codes {
        assert_eq!(domain_code, Ok(ERR_BAD_REQUEST), "message type {id}");
        assert_eq!(ingress_code, ERR_BAD_REQUEST, "message type {id}");
    }
}

/// Every combination of these prefixes and segments, up to four segments.
fn generated_routes() -> Vec<String> {
    let segments = ["acme", "a.b-c", "", "*", "**", "lock*", "kv:", "\0"];
    let mut paths = vec![String::new()];
    let mut level = vec![String::new()];
    for depth in 0..4 {
        let separator = if depth == 0 { "" } else { "/" };
        level = level
            .iter()
            .flat_map(|path| segments.map(|segment| format!("{path}{separator}{segment}")))
            .collect();
        paths.extend(level.iter().cloned());
    }
    let long = "x".repeat(MAX_ROUTE_BYTES - "lease://a/b/".len());
    paths.extend([format!("a/b/{long}"), format!("a/b/{long}x")]);
    let prefixes = [
        "lease://",
        "",
        "/",
        "lease:///",
        "lease:/",
        "LEASE://",
        "kv://",
        "lease://lease://",
    ];
    prefixes
        .iter()
        .flat_map(|prefix| paths.iter().map(move |path| format!("{prefix}{path}")))
        .collect()
}

#[test]
fn should_authorize_exactly_the_routes_lease_state_accepts() {
    // Arrange
    let family = RouteFamily::new(1);
    let descriptor = fitz_core::runtime::DomainKind::Lease.descriptor();
    let mut accepted = 0;
    let mut mismatched = Vec::new();

    // Act
    for route in generated_routes() {
        let payload = encode_lease_query(&route);
        let authorized_for = |id| {
            extract_auth_route(id, &payload)
                .ok()
                .flatten()
                .map(std::borrow::Cow::into_owned)
        };
        let used = authorized_for(msg_type::QUERY);
        let watched = authorized_for(msg_type::SUBSCRIBE);
        let key = LeaseKey::from_route_str(family, &route).map(|key| key.to_route());
        let selector = descriptor.compile_registration_pattern(&route).is_ok();
        accepted += usize::from(key.is_some());

        let same_route = [&used, &watched]
            .into_iter()
            .flatten()
            .all(|authorized| *authorized == route)
            && key.as_ref().is_none_or(|key| key.as_str() == route);
        // Ingress also compiles a watched selector, so extraction may accept
        // more wildcard selectors than the grammar does, but never fewer.
        let same_verdict = key.is_some() == used.is_some()
            && if route.contains('*') {
                key.is_none() && (watched.is_some() || !selector)
            } else {
                key.is_some() == watched.is_some() && key.is_some() == selector
            };
        if !same_route || !same_verdict {
            mismatched.push(route);
        }
    }

    // Assert
    assert!(accepted > 0, "no generated route was accepted");
    assert!(mismatched.is_empty(), "{mismatched:?}");
}
