//! Requests of a session that does not read its replies.

use super::*;
use crate::api::buffer_budget::{BrokerBudget, BufferBudget, TransportLimits};
use crate::api::outbound::SessionOutboundSink;
use crate::protocol::error_codes::{decode_error_body, protocol};
use crate::protocol::message::MessageType;
use crate::protocol::wire2::header::{decode_message, encode_message, HeaderFlags};
use crate::runtime::routing::RouteFamily;
use crate::session::{
    CloseReason, NewSessionConfig, SessionInfo, SessionMetadata, SessionPermissions, TransportKind,
};
use std::num::NonZeroU64;
use std::sync::Arc;

const KIB: usize = 1024;
const LEASE_QUERY: u16 = 403;

/// Answers every request at once.
struct ReplyingIngress(SessionOutboundSink);

#[async_trait::async_trait]
impl Ingress for ReplyingIngress {
    async fn on_open(&self, _session: SessionInfo) -> Result<u64, String> {
        Ok(1)
    }

    async fn on_frame(
        &self,
        session_id: u64,
        _channel_id: crate::protocol::frame::ChannelId,
        msg_type: MessageType,
        _message_payload: Bytes,
        correlation: Option<NonZeroU64>,
    ) -> IngressDecision {
        let (kind, reply) = match msg_type.as_u16() {
            1 => (2, vec![]),
            kind => (kind, vec![0; 3 * KIB]),
        };
        match self.0.send_message(session_id, kind, correlation, &reply) {
            Ok(()) => IngressDecision::Accept,
            Err(error) => IngressDecision::Close(format!("{error:?}")),
        }
    }

    fn get_session_info(&self, _session_id: u64) -> Option<SessionInfo> {
        None
    }

    fn record_frame_received(&self, _session_id: u64) {}
    fn record_frame_sent(&self, _session_id: u64) {}
    async fn on_close(&self, _session_id: u64, _reason: CloseReason) {}
}

async fn send(session: &mut Session, ingress: &ReplyingIngress, kind: u16, number: u64) {
    let frame = encode_message(kind, HeaderFlags::none(), NonZeroU64::new(number), &[]);
    let frame = crate::api::buffer_budget::Incoming {
        bytes: frame.into(),
        room: None,
    };
    process_bounded_session_frame_at(session, frame, ingress, Instant::now(), &ingress.0)
        .await
        .expect("the session stays open");
}

/// Reads all replies: the number of the request and the code, 0 for success.
fn read(replies: &mut tokio::sync::mpsc::Receiver<Bytes>) -> Vec<(u64, u16)> {
    std::iter::from_fn(|| replies.try_recv().ok())
        .map(|reply| {
            let (header, body) = decode_message(&reply, u32::MAX).unwrap();
            let code = match body[0] {
                0 => 0,
                _ => decode_error_body(body).unwrap().0,
            };
            (header.correlation.unwrap().get(), code)
        })
        .collect()
}

#[tokio::test]
async fn should_refuse_requests_in_order_until_the_client_reads_when_its_family_is_full() {
    // Arrange
    let broker = Arc::new(BrokerBudget::new(TransportLimits::new(64 * KIB, 0)));
    let neighbour = BufferBudget::new(broker.clone());
    neighbour.join_family(1);
    let _full = neighbour.incoming(vec![0; 60 * KIB].into()).unwrap();
    let (tx, mut replies) = tokio::sync::mpsc::channel(32);
    let outbound = SessionOutboundSink::new(tx).with_buffer_budget(BufferBudget::new(broker));
    let ingress = ReplyingIngress(outbound);
    let mut session = Session::new(
        1,
        NewSessionConfig::unauthenticated(
            TransportKind::Tcp,
            None,
            SessionPermissions::empty(),
            SessionMetadata::new(),
            10,
            None,
            RouteFamily::new(1),
        ),
    );
    send(&mut session, &ingress, 1, 0).await;
    replies.try_recv().unwrap();
    ingress.0.join_family(RouteFamily::new(1));

    // Act
    for number in 1..=8 {
        send(&mut session, &ingress, LEASE_QUERY, number).await;
    }
    let unread = read(&mut replies);
    send(&mut session, &ingress, LEASE_QUERY, 9).await;
    let after_reading = read(&mut replies);

    // Assert
    let busy = (4..=8).map(|number| (number, protocol::ERR_BUSY));
    let expected: Vec<_> = (1..=3).map(|number| (number, 0)).chain(busy).collect();
    assert_eq!(unread, expected);
    assert_eq!(after_reading, [(9, 0)]);
}
