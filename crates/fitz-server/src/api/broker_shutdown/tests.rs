use super::*;
use crate::runtime::Router;

#[test]
fn should_withdraw_readiness_when_writer_enters_draining() {
    // Arrange
    let runtime = Runtime::new(Arc::new(Router::new()));
    runtime.mark_storage_ready();
    runtime.mark_domains_ready();
    runtime.mark_auth_config_ready();
    runtime.mark_startup_complete();
    let (shutdown, trigger) = ShutdownCoordinator::manual();
    let mut state = cntryl_midge::WriterState::Serving;
    assert!(runtime.is_ready_for_traffic());

    // Act
    let retired = handle_writer_state_change(
        &runtime,
        &trigger,
        cntryl_midge::WriterState::Draining,
        &mut state,
    );

    // Assert
    assert!(!retired);
    assert!(!runtime.is_storage_ready());
    assert!(!runtime.is_draining());
    assert!(!runtime.is_ready_for_traffic());
    assert_eq!(shutdown.requested(), None);
}

#[test]
fn should_restore_readiness_when_deferred_writer_handoff_resumes() {
    // Arrange
    let runtime = Runtime::new(Arc::new(Router::new()));
    runtime.mark_domains_ready();
    runtime.mark_auth_config_ready();
    runtime.mark_startup_complete();
    let (shutdown, trigger) = ShutdownCoordinator::manual();
    let mut state = cntryl_midge::WriterState::Draining;

    // Act
    let retired = handle_writer_state_change(
        &runtime,
        &trigger,
        cntryl_midge::WriterState::Serving,
        &mut state,
    );

    // Assert
    assert!(!retired);
    assert!(runtime.is_storage_ready());
    assert!(runtime.is_ready_for_traffic());
    assert_eq!(shutdown.requested(), None);
}

#[test]
fn should_immediately_stop_after_a_retired_writer_handoff() {
    // Arrange
    let runtime = Runtime::new(Arc::new(Router::new()));
    runtime.mark_storage_ready();
    let (shutdown, trigger) = ShutdownCoordinator::manual();
    let mut state = cntryl_midge::WriterState::Serving;
    assert!(!handle_writer_state_change(
        &runtime,
        &trigger,
        cntryl_midge::WriterState::Draining,
        &mut state,
    ));

    // Act
    let retired = handle_writer_state_change(
        &runtime,
        &trigger,
        cntryl_midge::WriterState::Retired,
        &mut state,
    );

    // Assert
    assert!(retired);
    assert!(!runtime.is_storage_ready());
    assert!(runtime.is_draining());
    assert_eq!(
        shutdown.requested(),
        Some(ShutdownSignal::StorageWriterHandoff)
    );
    assert!(!shutdown
        .requested()
        .expect("handoff shutdown signal")
        .is_failure());
}

#[test]
fn should_keep_retirement_without_a_drain_transition_as_a_lease_failure() {
    // Arrange
    let runtime = Runtime::new(Arc::new(Router::new()));
    runtime.mark_storage_ready();
    let (shutdown, trigger) = ShutdownCoordinator::manual();
    let mut state = cntryl_midge::WriterState::Serving;

    // Act
    let retired = handle_writer_state_change(
        &runtime,
        &trigger,
        cntryl_midge::WriterState::Retired,
        &mut state,
    );

    // Assert
    assert!(retired);
    assert_eq!(
        shutdown.requested(),
        Some(ShutdownSignal::StorageLeaseFailure)
    );
    assert!(shutdown
        .requested()
        .expect("lease failure signal")
        .is_failure());
}
