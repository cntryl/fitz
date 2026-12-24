// LAYER: API
//! The broker's own control frames: HELLO, GOAWAY and `CONNECT_REJECTED`.

use super::domain_frame_dispatcher::DomainFrameDispatcher;
use crate::protocol::wire3::extensions::{
    ExtensionField, CAPABILITY_IDS_FIELD_ID, REGISTRATION_LIMITS_FIELD_ID,
};
use bytes::Bytes;
use tracing::debug;

#[derive(Default)]
pub(super) struct DrainAnnouncements {
    drain: Option<(u16, u32, String)>,
    hello_sessions: std::collections::HashSet<u64>,
    goaway_sessions: std::collections::HashSet<u64>,
}

impl DomainFrameDispatcher {
    /// Answer an accepted CONNECT with HELLO: the version in force, the
    /// broker's capabilities, and the limits the client must respect.
    ///
    /// Sent before any domain response can be queued behind it on the single
    /// outbound channel, so the client always reads HELLO first.
    pub(super) fn announce_hello(
        &self,
        session_id: u64,
        route_family: crate::runtime::routing::RouteFamily,
    ) -> Result<(), &'static str> {
        let Some(router) = &self.router else {
            return Ok(());
        };
        let hello = crate::protocol::wire3::handshake::Hello {
            version: crate::protocol::wire3::WIRE_VERSION,
            broker_caps: crate::protocol::wire3::BROKER_CAPABILITIES,
            max_message_bytes: self.max_message_bytes,
            max_in_flight: u32::try_from(crate::api::outbound::MAX_IN_FLIGHT).unwrap_or(u32::MAX),
            session_id,
        };
        let capabilities = crate::protocol::wire3::extensions::encode_capability_ids(
            crate::protocol::wire3::BROKER_CAPABILITY_IDS,
        )
        .expect("broker capability IDs are a valid registered set");
        let registration_limits = self.registration_limits.encode();
        let fields = [
            ExtensionField {
                field_id: CAPABILITY_IDS_FIELD_ID,
                value: &capabilities,
            },
            ExtensionField {
                field_id: REGISTRATION_LIMITS_FIELD_ID,
                value: &registration_limits,
            },
        ];
        let payload = crate::protocol::wire3::extensions::encode_payload(
            &hello.encode(),
            crate::protocol::wire3::extensions::HELLO_MESSAGE_TYPE,
            crate::protocol::wire3::extensions::ExtensionDirection::BrokerToClient,
            &fields,
        )
        .expect("HELLO extensions are valid")
        .value
        .into_owned();
        let mut announcements = self.drain_announcements.lock();
        if self
            .registry
            .session(session_id)
            .is_none_or(|session| session.metadata.connect_deadline_expired())
        {
            return Err("CONNECT deadline exceeded or session closed");
        }
        if !announce_control_frame(
            router,
            session_id,
            route_family,
            crate::protocol::wire3::control::HELLO,
            Bytes::from(payload),
            true,
            "HELLO",
        ) {
            return Err("HELLO could not be queued");
        }
        announcements.hello_sessions.insert(session_id);
        if let Some((code, grace_ms, reason)) = announcements.drain.clone() {
            Self::announce_goaway_once(
                router,
                &mut announcements,
                session_id,
                route_family,
                code,
                grace_ms,
                &reason,
            );
        }
        Ok(())
    }

    /// Tell every live session the broker is going away and how long it will
    /// keep serving. A transport that cannot carry this required control frame
    /// signals its own close rather than silently losing the announcement.
    pub(super) fn announce_goaway(&self, code: u16, grace_ms: u32, reason: &str) {
        let Some(router) = &self.router else {
            return;
        };
        let mut announcements = self.drain_announcements.lock();
        announcements
            .drain
            .get_or_insert_with(|| (code, grace_ms, reason.to_owned()));
        let (code, grace_ms, reason) = announcements
            .drain
            .clone()
            .expect("drain announcement was just set");
        for session in self.registry.active_sessions() {
            if announcements.hello_sessions.contains(&session.session_id) {
                Self::announce_goaway_once(
                    router,
                    &mut announcements,
                    session.session_id,
                    session.route_family,
                    code,
                    grace_ms,
                    &reason,
                );
            }
        }
    }

    pub(super) fn forget_session_announcement(&self, session_id: u64) {
        let mut announcements = self.drain_announcements.lock();
        announcements.hello_sessions.remove(&session_id);
        announcements.goaway_sessions.remove(&session_id);
    }

    fn announce_goaway_once(
        router: &crate::runtime::Router,
        announcements: &mut DrainAnnouncements,
        session_id: u64,
        route_family: crate::runtime::routing::RouteFamily,
        code: u16,
        grace_ms: u32,
        reason: &str,
    ) {
        if !announcements.goaway_sessions.insert(session_id) {
            return;
        }
        let payload = Bytes::from(
            crate::protocol::wire3::handshake::GoAway {
                code,
                grace_ms,
                reason: reason.to_owned(),
            }
            .encode(),
        );
        announce_control_frame(
            router,
            session_id,
            route_family,
            crate::protocol::wire3::control::GOAWAY,
            payload,
            false,
            "GOAWAY",
        );
    }
}

/// Answer a refused CONNECT with `CONNECT_REJECTED`. The session closes right
/// after, so this is the client's only explanation.
pub(super) fn announce_connect_rejected(
    router: &crate::runtime::Router,
    session_id: u64,
    route_family: crate::runtime::routing::RouteFamily,
    code: u16,
    message: &str,
) {
    let body = crate::protocol::wire3::handshake::ConnectRejected {
        code,
        message: message.to_owned(),
    };
    announce_control_frame(
        router,
        session_id,
        route_family,
        crate::protocol::wire3::control::CONNECT_REJECTED,
        Bytes::from(body.encode()),
        false,
        "CONNECT_REJECTED",
    );
}

/// Route one broker control frame and report whether the inbox accepted it.
fn announce_control_frame(
    router: &crate::runtime::Router,
    session_id: u64,
    route_family: crate::runtime::routing::RouteFamily,
    message_type: u16,
    payload: Bytes,
    extensions_present: bool,
    name: &'static str,
) -> bool {
    let frame = crate::runtime::EncodedClientFrame::new(
        crate::runtime::ClientFrameMeta::new(
            session_id,
            crate::runtime::ClientChannel::Control,
            message_type,
            route_family,
        )
        .with_extensions_present(extensions_present),
        payload,
    );
    let inbox = crate::runtime::routing::RouteAddress::new(
        route_family,
        crate::runtime::routing::session_inbox_address(route_family, session_id)
            .route()
            .clone(),
    );
    let envelope = crate::runtime::envelope::Envelope::new(inbox, frame);
    if let Err(error) = router.route(envelope) {
        debug!(
            session_id = session_id,
            control = name,
            error = %error,
            "Ingress: could not deliver control frame"
        );
        return false;
    }
    true
}
