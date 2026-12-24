//! A response stream that cannot continue ends the call but not the handler.

use super::*;
use crate::wire::rpc_codec::RpcCancellationReason;

fn worker_cancel_reasons(h: &Harness, invocation: uuid::Uuid) -> Vec<u8> {
    h.worker
        .lifecycle_frames
        .lock()
        .iter()
        .map(|frame| lifecycle_payload_for(frame, 2, invocation)[17])
        .collect()
}

#[test]
fn should_cancel_worker_when_a_chunk_arrives_after_its_caller_is_gone() {
    // Arrange
    let h = Harness::new();
    let id = uuid::Uuid::new_v4();
    h.request(id);
    let invocation = h.sink.worker_correlation_for_tests(h.family, id);
    deliver_request(
        &h.sink,
        h.family,
        &h.route,
        session_inbox_address(h.family, 3),
        3,
        uuid::Uuid::new_v4(),
    );
    h.router.unregister(&session_inbox_address(h.family, 1));

    // Act
    h.chunk(id, 0);
    h.disconnect(1);
    let requests_before_ack = h.worker_request_count();
    let live_before_ack = h.capacity();
    h.ack(id);

    // Assert
    assert_eq!(
        worker_cancel_reasons(&h, invocation),
        [RpcCancellationReason::CallerDisconnected as u8]
    );
    assert_eq!(requests_before_ack, 1);
    assert_eq!(live_before_ack, 2);
    assert_eq!(h.worker_request_count(), 2);
    assert_eq!(h.capacity(), 1);
}

#[test]
fn should_hold_slot_of_a_cancelled_worker_when_its_response_sequence_is_invalid() {
    // Arrange
    let h = Harness::new();
    let id = uuid::Uuid::new_v4();
    h.request(id);
    let invocation = h.sink.worker_correlation_for_tests(h.family, id);
    h.request(uuid::Uuid::new_v4());

    // Act
    h.chunk(id, 5);
    let requests_before_ack = h.worker_request_count();
    h.ack(id);

    // Assert
    assert_eq!(
        worker_cancel_reasons(&h, invocation),
        [RpcCancellationReason::CallerDisconnected as u8]
    );
    assert_eq!(requests_before_ack, 1);
    assert_eq!(h.worker_request_count(), 2);
    assert_rpc_terminal_code_error(
        &h.caller.frames.lock()[0],
        id,
        crate::wire::error_codes::rpc::ERR_RPC_INVALID_SEQUENCE,
        RPC_INVALID_SEQUENCE_ERROR,
    );
}

#[test]
fn should_close_worker_that_never_confirms_cleanup_of_a_broken_stream() {
    // Arrange
    let h = Harness::new();
    let id = uuid::Uuid::new_v4();
    h.request(id);
    h.router.unregister(&session_inbox_address(h.family, 1));

    // Act
    h.chunk(id, 0);
    h.sink
        .expire_timed_out_requests_at(Instant::now() + Duration::from_secs(6));

    // Assert
    assert_eq!(
        h.worker.close_reasons.lock().clone(),
        ["RPC cancellation grace period expired"]
    );
    assert_eq!(h.capacity(), 1);
}

#[test]
fn should_free_slot_of_a_broken_stream_whose_worker_already_confirmed_cleanup() {
    // Arrange
    let h = Harness::new();
    let id = uuid::Uuid::new_v4();
    h.request(id);
    h.ack(id);
    h.router.unregister(&session_inbox_address(h.family, 1));

    // Act
    h.complete(id);

    // Assert
    assert_eq!(h.capacity(), 0);
    assert!(h.worker.lifecycle_frames.lock().is_empty());
}
