//! A cleanup acknowledgment can reach the broker before the call has ended.

use super::*;

/// Longer than the default request timeout, shorter than timeout plus grace.
const AFTER_DEADLINE: Duration = Duration::from_secs(31);
const AFTER_GRACE: Duration = Duration::from_secs(60);

fn call_with_early_ack(h: &Harness) -> uuid::Uuid {
    let id = uuid::Uuid::new_v4();
    h.request(id);
    h.ack(id);
    id
}

#[test]
fn should_keep_worker_connected_when_cleanup_ack_arrives_before_the_deadline_sweep() {
    // Arrange
    let h = Harness::new();
    let started = Instant::now();
    let id = call_with_early_ack(&h);

    // Act
    h.sink
        .expire_timed_out_requests_at(started + AFTER_DEADLINE);
    let live_after_deadline = h.capacity();
    h.sink.expire_timed_out_requests_at(started + AFTER_GRACE);

    // Assert
    assert_eq!(live_after_deadline, 0);
    assert_eq!(h.worker.close_reasons.lock().clone(), [] as [&str; 0]);
    assert!(h.worker.lifecycle_frames.lock().is_empty());
    let caller_frames = h.caller.frames.lock();
    assert_eq!(caller_frames.len(), 1);
    assert_rpc_terminal_code_error(
        &caller_frames[0],
        id,
        crate::wire::error_codes::rpc::ERR_TIMEOUT,
        RPC_TIMEOUT_ERROR,
    );
}

#[test]
fn should_hold_slot_after_early_cleanup_ack_until_the_final_response() {
    // Arrange
    let h = Harness::new();
    let id = call_with_early_ack(&h);
    h.request(uuid::Uuid::new_v4());
    let requests_before_response = h.worker_request_count();

    // Act
    h.complete(id);

    // Assert
    assert_eq!(requests_before_response, 1);
    assert_eq!(h.worker_request_count(), 2);
    let caller_frames = h.caller.frames.lock();
    assert_eq!(caller_frames.len(), 1);
    let response = parse_forwarded_rpc_response(&caller_frames[0]);
    assert_eq!(response.correlation_id, id);
    assert_eq!(response.body.as_ref(), b"late completion");
}

#[test]
fn should_free_slot_without_signalling_worker_when_caller_cancels_after_cleanup_ack() {
    // Arrange
    let h = Harness::new();
    let id = call_with_early_ack(&h);
    h.request(uuid::Uuid::new_v4());

    // Act
    h.cancel(id);

    // Assert
    assert_eq!(h.capacity(), 1);
    assert_eq!(h.worker_request_count(), 2);
    assert!(h.worker.lifecycle_frames.lock().is_empty());
    let results = h.caller.lifecycle_frames.lock();
    assert_eq!(results.len(), 1);
    assert_eq!(
        lifecycle_payload_for(&results[0], 4, id)[17],
        crate::wire::rpc_codec::RpcCancellationResult::Forwarded as u8
    );
}

#[test]
fn should_free_slot_when_caller_disconnects_after_cleanup_ack() {
    // Arrange
    let h = Harness::new();
    call_with_early_ack(&h);
    deliver_request(
        &h.sink,
        h.family,
        &h.route,
        session_inbox_address(h.family, 3),
        3,
        uuid::Uuid::new_v4(),
    );

    // Act
    h.disconnect(1);

    // Assert
    assert_eq!(h.capacity(), 1);
    assert_eq!(h.worker_request_count(), 2);
    assert!(h.worker.lifecycle_frames.lock().is_empty());
}

#[test]
fn should_start_grace_when_early_cleanup_ack_does_not_match_the_invocation() {
    // Arrange
    let h = Harness::new();
    let started = Instant::now();
    let id = uuid::Uuid::new_v4();
    h.request(id);
    let invocation = h.sink.worker_correlation_for_tests(h.family, id);

    // Act
    h.ack_as(99, invocation);
    h.ack_as(42, id);
    h.sink
        .expire_timed_out_requests_at(started + AFTER_DEADLINE);
    let live_during_grace = h.capacity();
    h.sink.expire_timed_out_requests_at(started + AFTER_GRACE);

    // Assert
    assert_eq!(live_during_grace, 1);
    assert_eq!(h.worker.lifecycle_frames.lock().len(), 1);
    assert_eq!(
        h.worker.close_reasons.lock().clone(),
        ["RPC cancellation grace period expired"]
    );
}
