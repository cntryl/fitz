//! HELLO answers CONNECT on session establishment.

use super::*;
use crate::protocol::wire3::extensions::{
    decode_payload, ExtensionDirection, RegistrationLimits, HELLO_MESSAGE_TYPE,
};

struct CapturingEncodedFrameSink(Arc<std::sync::Mutex<Vec<crate::runtime::EncodedClientFrame>>>);

impl MailboxSink for CapturingEncodedFrameSink {
    fn deliver(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        if let Some(frame) = envelope.payload::<crate::runtime::EncodedClientFrame>() {
            self.0.lock().unwrap().push(frame.clone());
        }
        Ok(())
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.deliver(envelope)
    }
}

fn open_and_capture(
    router: &crate::runtime::Router,
    ingress: &RuntimeIngress,
    session_id: u64,
) -> (IngressDecision, Vec<crate::runtime::EncodedClientFrame>) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let frames = Arc::new(std::sync::Mutex::new(Vec::<
        crate::runtime::EncodedClientFrame,
    >::new()));
    let captured = frames.clone();
    router.register(
        crate::runtime::routing::RouteAddress::new(
            crate::runtime::routing::RouteFamily::new(1),
            crate::runtime::routing::Route::new(format!("inbox://session/{session_id}")),
        ),
        Arc::new(CapturingEncodedFrameSink(captured)) as Arc<dyn MailboxSink>,
    );
    let mut session = make_session_info(session_id, TransportKind::Tcp);
    session.route_family = crate::runtime::routing::RouteFamily::new(1);

    let decision = rt.block_on(async {
        ingress.on_open(session).await.unwrap();
        ingress
            .on_frame(
                session_id,
                ChannelId::Control,
                crate::protocol::message::MessageType::CONNECT,
                connect_payload(""),
                None,
            )
            .await
    });
    let frames = frames.lock().unwrap().clone();
    (decision, frames)
}

#[test]
fn should_answer_connect_with_hello_as_the_first_frame() {
    // Arrange
    let router = Arc::new(crate::runtime::Router::new());
    let ingress = RuntimeIngress::new(false).with_router(router.clone());
    let session_id = 9_100;

    // Act
    let (decision, frames) = open_and_capture(&router, &ingress, session_id);

    // Assert
    assert_eq!(decision, IngressDecision::Accept);
    assert_eq!(frames.len(), 1, "exactly one HELLO per session");
    assert_eq!(
        frames[0].meta.message_type,
        crate::protocol::wire3::control::HELLO
    );
    assert!(frames[0].meta.extensions_present);
    let decoded = decode_payload(
        &frames[0].payload,
        HELLO_MESSAGE_TYPE,
        ExtensionDirection::BrokerToClient,
        frames[0].meta.extensions_present,
    )
    .expect("HELLO extension envelope");
    let hello_core = decoded
        .core
        .get(&frames[0].payload)
        .expect("HELLO core range fits frame payload");
    let hello =
        crate::protocol::wire3::handshake::Hello::decode(hello_core).expect("HELLO core body");
    assert_eq!(hello.version, crate::protocol::wire3::WIRE_VERSION);
    assert_eq!(
        hello.broker_caps,
        crate::protocol::wire3::BROKER_CAPABILITIES
    );
    assert_eq!(
        hello.max_message_bytes,
        crate::protocol::wire2::DEFAULT_MAX_MESSAGE_BYTES
    );
    assert_eq!(hello.session_id, session_id);
    assert!(
        frames[0].meta.correlation.is_none(),
        "HELLO answers the connection, not a correlated request"
    );
    let capability_ids = decoded.capability_ids.expect("HELLO capability IDs");
    let advertised = capability_ids
        .as_chunks::<4>()
        .0
        .iter()
        .copied()
        .map(u32::from_be_bytes)
        .collect::<Vec<_>>();
    assert_eq!(
        advertised,
        crate::protocol::wire3::BROKER_CAPABILITY_IDS,
        "HELLO advertises the broker's complete capability set"
    );
}

#[test]
fn should_advertise_the_boot_configured_registration_limits() {
    // Arrange
    use crate::domains::stream::StreamSubscriptionLimits;
    use std::num::NonZeroUsize;
    let mut config = crate::boot::BootConfig::new()
        .with_bind_addr("127.0.0.1".to_owned())
        .with_auth_config(crate::auth::AuthConfig::Disabled);
    config.stream_subscription_limits = Ok(StreamSubscriptionLimits::new(
        NonZeroUsize::new(512).unwrap(),
        NonZeroUsize::new(2_000_000).unwrap(),
    ));
    let (router, ingress, _, _) = crate::boot::runtime::init(&config).unwrap();

    // Act
    let (_, frames) = open_and_capture(&router, &ingress, 9_101);
    let hello = &frames[0];
    let decoded = decode_payload(
        &hello.payload,
        HELLO_MESSAGE_TYPE,
        ExtensionDirection::BrokerToClient,
        hello.meta.extensions_present,
    )
    .expect("HELLO extension envelope");

    // Assert
    assert_eq!(
        decoded.registration_limits,
        Some(RegistrationLimits {
            non_stream_total_per_session: 1024,
            non_stream_wildcards_per_session: 128,
            stream_total_per_session: 512,
            stream_shared_budget_bytes: 2_000_000,
        }),
    );
}
