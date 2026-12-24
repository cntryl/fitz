use super::{authorize_owned_lease, LeaseAuthorization};
use crate::control::admin::LeaseRecord;
use crate::domain::sink::model::SinkLeaseState;
use std::sync::Arc;
use std::time::Instant;

fn state(owner_id: &str, fencing_token: u64, expiry: Instant) -> SinkLeaseState {
    SinkLeaseState {
        owner_session_id: 7,
        expiry,
        record: Arc::new(LeaseRecord::new(
            owner_id.to_string(),
            fencing_token,
            expiry,
            expiry,
        )),
    }
}

#[test]
fn should_classify_expired_lease_before_owner_plus_token_checks() {
    // Arrange
    let now = Instant::now();
    let lease = state("another-owner", 11, now);

    // Act
    let authorization = authorize_owned_lease(Some(&lease), "owner", 9, now);

    // Assert
    assert_eq!(authorization, LeaseAuthorization::Expired);
}

#[test]
fn should_report_current_token_for_fenced_owner() {
    // Arrange
    let now = Instant::now();
    let lease = state("owner", 11, now + std::time::Duration::from_secs(1));

    // Act
    let authorization = authorize_owned_lease(Some(&lease), "owner", 9, now);

    // Assert
    assert_eq!(
        authorization,
        LeaseAuthorization::Fenced {
            current_token: Some(11)
        }
    );
}
