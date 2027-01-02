use super::*;
use crate::api::buffer_budget::{BrokerBudget, BufferBudget, TransportLimits};
use crate::runtime::routing::{session_inbox_address, RouteFamily};
use crate::runtime::SessionCloseRequest;
use std::sync::Arc;

#[test]
fn should_share_outbound_byte_limit_until_the_transport_releases_the_frame() {
    // Arrange
    let notice = vec![0; 10 * 1024];
    let broker = Arc::new(BrokerBudget::new(TransportLimits::new(64 * 1024, 0)));
    let (first_tx, mut first_rx) = mpsc::channel(8);
    let (second_tx, mut second_rx) = mpsc::channel(8);
    let first =
        SessionOutboundSink::new(first_tx).with_buffer_budget(BufferBudget::new(broker.clone()));
    let second = SessionOutboundSink::new(second_tx).with_buffer_budget(BufferBudget::new(broker));
    first.join_family(RouteFamily::new(1));
    second.join_family(RouteFamily::new(1));
    first.send_message(1, 504, None, &notice.repeat(4)).unwrap();
    second.send_message(2, 504, None, &notice).unwrap();
    second.send_message(2, 504, None, &notice).unwrap();

    // Act
    let refused = second.send_message(2, 504, None, &notice);
    let retained = first_rx.try_recv().unwrap();
    let still_refused = second.send_message(2, 504, None, &notice);
    drop(retained);
    let recovered = second.send_message(2, 504, None, &notice);

    // Assert
    assert!(refused.is_err());
    assert!(still_refused.is_err());
    assert!(recovered.is_ok());
    assert_eq!(std::iter::from_fn(|| second_rx.try_recv().ok()).count(), 3);
}

#[test]
fn should_refuse_a_notice_before_encoding_it_when_the_client_queue_is_full() {
    // Arrange
    let (tx, _rx) = mpsc::channel(1);
    tx.try_send(Bytes::from_static(b"occupied")).unwrap();
    let sink = SessionOutboundSink::new(tx);
    let family = RouteFamily::new(1);
    // Encoding this one would fail, because it is too large.
    let payload = Bytes::from(vec![0; DEFAULT_MAX_MESSAGE_BYTES + 1]);
    let route = crate::runtime::routing::Route::new("notice://acme/news");
    let notice =
        crate::domains::notice::NoticeClientNotification::new(1, family, 7, route, payload);

    // Act
    let result = sink.deliver(Envelope::new(session_inbox_address(family, 1), notice));

    // Assert
    assert!(matches!(result, Err(DeliveryError::MailboxFull { .. })));
}

fn close_envelope(reason: &'static str) -> Envelope {
    Envelope::new(
        session_inbox_address(RouteFamily::new(1), 1),
        SessionCloseRequest { reason },
    )
}

#[test]
fn should_signal_session_close_even_when_outbound_data_is_full() {
    // Arrange
    let (tx, mut data) = mpsc::channel(1);
    tx.try_send(Bytes::from_static(b"pending")).unwrap();
    let (sink, signal) = SessionOutboundSink::with_close_signal(tx);

    // Act
    let result = sink.deliver_high_priority(close_envelope("RPC cancellation grace expired"));

    // Assert
    assert_eq!(result, Ok(()));
    assert_eq!(*signal.borrow(), Some("RPC cancellation grace expired"));
    assert_eq!(data.try_recv().unwrap(), Bytes::from_static(b"pending"));
    assert!(data.try_recv().is_err());
}

#[test]
fn should_preserve_first_close_reason_under_duplicate_requests() {
    // Arrange
    let (tx, _data) = mpsc::channel(1);
    let (sink, signal) = SessionOutboundSink::with_close_signal(tx);
    sink.deliver(close_envelope("first cause")).unwrap();

    // Act
    for _ in 0..1024 {
        sink.deliver(close_envelope("later cause")).unwrap();
    }

    // Assert
    assert_eq!(*signal.borrow(), Some("first cause"));
}

#[test]
fn should_reject_close_request_after_transport_receiver_exits() {
    // Arrange
    let (tx, _data) = mpsc::channel(1);
    let (sink, signal) = SessionOutboundSink::with_close_signal(tx);
    drop(signal);

    // Act
    let result = sink.deliver(close_envelope("closed"));

    // Assert
    assert_eq!(result, Err(DeliveryError::ActorStopped));
}

#[test]
fn should_reject_control_close_for_sink_without_transport_lifecycle() {
    // Arrange
    let (tx, _data) = mpsc::channel(1);
    let sink = SessionOutboundSink::new(tx);

    // Act
    let result = sink.deliver(close_envelope("closed"));

    // Assert
    assert_eq!(result, Err(DeliveryError::UnsupportedPayload));
}

#[test]
fn should_report_frame_in_progress_as_frame_loop_busy_time() {
    // Arrange
    let (tx, _data) = mpsc::channel(1);
    let (sink, _signal) = SessionOutboundSink::with_close_signal(tx);
    let probe = Instant::now() + Duration::from_secs(60);
    let idle = MailboxSink::frame_loop_busy_time(&sink, probe);

    // Act
    let _busy = sink.begin_frame();
    let busy = MailboxSink::frame_loop_busy_time(&sink, probe);

    // Assert
    assert_eq!(idle, Some(Duration::ZERO));
    assert!(busy.is_some_and(|busy| busy >= Duration::from_secs(59)));
}

#[test]
fn should_close_session_when_a_required_reply_cannot_be_queued() {
    // Arrange
    let (tx, _data) = mpsc::channel(1);
    tx.try_send(Bytes::from_static(b"pending")).unwrap();
    let (sink, signal) = SessionOutboundSink::with_close_signal(tx);

    // Act
    let result = sink.send_message(1, 200, std::num::NonZeroU64::new(7), &[0]);

    // Assert
    assert!(matches!(result, Err(DeliveryError::MailboxFull { .. })));
    assert!(signal.borrow().is_some());
}

#[test]
fn should_close_session_when_a_required_reply_exceeds_the_message_budget() {
    // Arrange
    let (tx, _data) = mpsc::channel(8);
    let (sink, signal) = SessionOutboundSink::with_close_signal(tx);
    let sink = sink.with_max_message_bytes(16);
    // Act
    let result = sink.send_message(1, 200, std::num::NonZeroU64::new(7), &[0; 2]);
    // Assert
    assert!(matches!(result, Err(DeliveryError::InvalidPayload { .. })));
    assert!(signal.borrow().is_some());
}

#[test]
fn should_keep_session_open_when_a_best_effort_notification_is_dropped() {
    // Arrange
    let (tx, _data) = mpsc::channel(1);
    tx.try_send(Bytes::from_static(b"pending")).unwrap();
    let (sink, signal) = SessionOutboundSink::with_close_signal(tx);

    // Act
    let result = sink.send_message(1, 504, None, &[0]);

    // Assert
    assert!(matches!(result, Err(DeliveryError::MailboxFull { .. })));
    assert!(signal.borrow().is_none());
}

/// Such a call is refused to its caller. The worker is healthy and has other
/// calls to finish.
#[test]
fn should_keep_the_worker_connected_when_a_call_exceeds_the_message_limit() {
    // Arrange
    let (tx, _data) = mpsc::channel(8);
    let (sink, close) = SessionOutboundSink::with_close_signal(tx);
    let sink = sink.with_max_message_bytes(16);

    // Act
    let result = sink.send_message(1, 302, None, &[0; 2]);

    // Assert
    assert!(matches!(result, Err(DeliveryError::InvalidPayload { .. })));
    assert_eq!(*close.borrow(), None);
}

/// The RPC domain keeps such a call. The time limit of writes ends the session of a
/// worker that stopped reading.
#[test]
fn should_keep_the_worker_connected_when_its_queue_has_no_room_for_a_call() {
    // Arrange
    let (tx, _data) = mpsc::channel(1);
    tx.try_send(Bytes::from_static(b"pending")).unwrap();
    let (sink, close) = SessionOutboundSink::with_close_signal(tx);

    // Act
    let refused = sink.send_message(1, 302, None, &[2; 18]);

    // Assert
    assert!(matches!(refused, Err(DeliveryError::MailboxFull { .. })));
    assert_eq!(*close.borrow(), None);
}

/// A worker without its cancellation would keep running the call.
#[test]
fn should_close_the_worker_session_when_a_cancellation_finds_no_slot() {
    // Arrange
    let (tx, _data) = mpsc::channel(1);
    tx.try_send(Bytes::from_static(b"pending")).unwrap();
    let (sink, close) = SessionOutboundSink::with_close_signal(tx);

    // Act
    let refused = sink.send_message(1, 305, None, &[2; 18]);

    // Assert
    assert!(matches!(refused, Err(DeliveryError::MailboxFull { .. })));
    assert!(close.borrow().is_some());
}

#[test]
fn should_leave_half_of_the_slots_of_a_worker_to_other_messages() {
    // Arrange
    let (tx, mut data) = mpsc::channel(8);
    let (sink, close) = SessionOutboundSink::with_close_signal(tx);
    let family = RouteFamily::new(1);
    let request = crate::domains::rpc::RpcRequest::new(
        family,
        uuid::Uuid::new_v4(),
        crate::runtime::routing::Route::new("rpc://acme/work/jobs/run"),
        Bytes::from_static(b"body"),
    );
    let call = crate::domains::rpc::RpcWorkerRequestDelivery::new(1, family, request, 1_000);

    // Act
    let taken = std::iter::from_fn(|| sink.deliver_rpc_worker_request(&call).ok()).count();
    let refused = sink.deliver_rpc_worker_request(&call);
    let cancellation = sink.send_message(1, 305, None, &[2; 18]);

    // Assert
    assert_eq!(taken, 4);
    assert!(matches!(refused, Err(DeliveryError::MailboxFull { .. })));
    assert_eq!(cancellation, Ok(()));
    assert_eq!(*close.borrow(), None);
    assert_eq!(std::iter::from_fn(|| data.try_recv().ok()).count(), 5);
}
