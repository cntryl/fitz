//! Registrations of a failed route family leave the broker-wide gauge.
//!
//! A test binary of its own, because the gauge is one for the whole process.

use fitz_core::runtime::routing::{session_inbox_address, Route, RouteAddress, RouteFamily};
use fitz_core::runtime::{ClientChannel, ClientFrameMeta, Envelope, Mailbox, MailboxSink, Router};
use fitz_core::session::SessionId;
use fitz_notice::control::admin::AdminReadModel;
use fitz_notice::domain::protocol::{NotificationMessage, SubscribeMessage};
use fitz_notice::domain::{NoticeClientRequest, NoticeDomain};
use fitz_notice::domain::{NoticeClientResponse, NoticeResponse};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn wait_for_registrations(expected: u64) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let registrations =
            fitz_core::observability::metrics().gauge_get("fitz_notice_registrations");
        if registrations == expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "registrations stayed at {registrations}, expected {expected}"
        );
        std::thread::yield_now();
    }
}

#[test]
fn should_remove_the_registrations_of_failed_families_from_the_gauge() {
    // Arrange
    let router = Arc::new(Router::new());
    let domain = NoticeDomain::new(router.clone(), AdminReadModel::new());
    for (family, session_id) in [(1, 11), (2, 12)] {
        let family = RouteFamily::new(family);
        let inbox = session_inbox_address(family, session_id);
        let mailbox = Arc::new(Mailbox::new(8));
        router.register(inbox.clone(), mailbox.clone());
        let subscribe = NotificationMessage::Subscribe(SubscribeMessage::new(
            family,
            Route::new("notice://acme/app/events"),
            SessionId(session_id),
            inbox.clone(),
        ));
        let meta = ClientFrameMeta::new(session_id, ClientChannel::Sub, 501, family);
        domain
            .deliver(Envelope::from_route(
                inbox,
                RouteAddress::new(family, Route::new("notice://inbound")),
                NoticeClientRequest::new(meta, Ok(subscribe)),
            ))
            .expect("subscribe delivered");
        let reply = mailbox
            .receiver()
            .recv_timeout(Duration::from_secs(5))
            .expect("subscribe reply")
            .into_payload::<NoticeClientResponse>()
            .expect("typed subscribe reply")
            .response;
        assert!(
            matches!(reply, NoticeResponse::SubscribeOk { .. }),
            "subscribe refused: {reply:?}"
        );
    }
    wait_for_registrations(2);

    // Act: fail one family at a time, so that a failure which wiped the whole
    // gauge would not pass.
    domain.panic_family_actor_for_failpoint(RouteFamily::new(1));
    wait_for_registrations(1);
    domain.panic_family_actor_for_failpoint(RouteFamily::new(2));

    // Assert: the domain still holds the failed families.
    wait_for_registrations(0);
}
