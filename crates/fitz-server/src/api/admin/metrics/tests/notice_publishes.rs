//! Notice publish counter and rate.

use super::*;
use crate::domains::notice::protocol::{
    NotificationMessage, PublishMessage, SubscribeMessage, UnsubscribeAllMessage,
};
use crate::runtime::routing::{session_inbox_address, Route, RouteAddress, RouteFamily};
use crate::runtime::MailboxSink as _;

const ROUTE: &str = "notice://acme/app/events";

struct Broker {
    runtime: Runtime,
    notice: NoticeDomain,
}

impl Broker {
    fn new() -> Self {
        let router = Arc::new(Router::new());
        let admin = crate::control::admin::read_model::AdminReadModel::new();
        let runtime = Runtime::with_admin_read_model(router.clone(), admin.clone());
        let notice = NoticeDomain::new(router.clone(), admin.notice.clone());
        router.register(
            session_inbox_address(RouteFamily::new(1), 7),
            Arc::new(crate::runtime::mailbox::Mailbox::new(64)),
        );
        Self { runtime, notice }
    }

    fn send(&self, message_type: u16, message: NotificationMessage) {
        let family = RouteFamily::new(1);
        let meta = crate::runtime::ClientFrameMeta::new(
            7,
            crate::runtime::ClientChannel::Pub,
            message_type,
            family,
        )
        .with_ack_requested(true);
        self.notice
            .deliver(crate::runtime::Envelope::from_route(
                session_inbox_address(family, 7),
                RouteAddress::new(family, Route::new("notice://inbound")),
                crate::domains::notice::NoticeClientRequest::new(meta, Ok(message)),
            ))
            .expect("Notice request handled");
    }

    fn subscribe(&self, pattern: &str) {
        let family = RouteFamily::new(1);
        self.send(
            501,
            NotificationMessage::Subscribe(SubscribeMessage::new(
                family,
                Route::new(pattern),
                crate::session::SessionId(7),
                session_inbox_address(family, 7),
            )),
        );
    }

    fn publish(&self) {
        self.send(
            500,
            NotificationMessage::Publish(PublishMessage::new(
                RouteFamily::new(1),
                Route::new(ROUTE),
                Bytes::from_static(b"event"),
            )),
        );
    }

    fn unsubscribe_all(&self) {
        self.send(
            503,
            NotificationMessage::UnsubscribeAll(UnsubscribeAllMessage::new(
                crate::session::SessionId(7),
                session_inbox_address(RouteFamily::new(1), 7),
            )),
        );
    }

    fn publishes(&self) -> String {
        family_attributable_samples(&self.runtime, 1)
            .into_iter()
            .find(|sample| sample.name == "fitz_notice_publishes_total")
            .filter(|sample| sample.kind == "counter")
            .map(|sample| format!("{}", sample.value))
            .expect("publish counter")
    }
}

/// A counter may only grow while the process runs.
#[test]
fn should_not_lower_the_publish_counter_when_subscribers_leave() {
    // Arrange
    let broker = Broker::new();
    broker.subscribe(ROUTE);
    broker.subscribe("notice://acme/app/*");
    for _ in 0..5 {
        broker.publish();
    }
    let while_subscribed = broker.publishes();

    // Act
    broker.unsubscribe_all();
    let after_unsubscribe = broker.publishes();

    // Assert
    assert_eq!([while_subscribed, after_unsubscribe], ["5", "5"]);
}

#[test]
fn should_derive_the_publish_rate_from_publishes_only() {
    // Arrange
    let broker = Broker::new();
    broker.subscribe(ROUTE);
    let after_subscribe = broker.runtime.notice_publishes_per_second();

    // Act
    for _ in 0..30 {
        broker.publish();
    }
    let after_publishing = broker.runtime.notice_publishes_per_second();

    // Assert
    assert!(after_subscribe.abs() < f64::EPSILON, "{after_subscribe}");
    assert!(
        (after_publishing - 0.5).abs() < f64::EPSILON,
        "{after_publishing}"
    );
}

#[test]
fn should_export_the_publish_counter_to_prometheus() {
    // Arrange
    let broker = Broker::new();
    broker.publish();
    broker.publish();

    // Act
    let metrics = generate_prometheus_metrics(&broker.runtime);

    // Assert
    assert!(
        metrics.contains(
            "# TYPE fitz_notice_publishes_total counter\nfitz_notice_publishes_total 2\n"
        ),
        "{metrics}"
    );
}
