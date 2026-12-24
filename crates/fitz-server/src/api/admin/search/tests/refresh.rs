//! What a search and a view ask of the families. A silent family shows who was
//! asked, as it is reported.

use super::*;
use crate::boot::domains::BrokerDomains;
use crate::runtime::routing::RouteFamily;

/// Occupy the RPC thread of family 2 until the sender is dropped.
fn block_rpc_family_two(domains: &BrokerDomains) -> crossbeam_channel::Sender<()> {
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded(1);
    domains.block_rpc_family_for_tests(RouteFamily::new(2), entered_tx, release_rx);
    entered_rx.recv().expect("the family should block");
    release_tx
}

#[tokio::test]
async fn should_ask_its_families_while_a_view_refreshes_the_broker() {
    // Arrange
    let (runtime, _store, domains) = broker();
    let release = block_rpc_family_two(&domains);
    let view = runtime.hold_view_refresh_for_tests();

    // Act
    let body = search(&runtime, "route_family=2&q=x&domain=rpc").await;
    drop(view);
    drop(release);

    // Assert
    let note = body["domains"][0]["unavailable"]
        .as_str()
        .unwrap_or_default();
    assert!(note.contains("Route families 2 did not answer"), "{note}");
}

#[test]
fn should_not_ask_another_family_for_a_page_of_one() {
    // Arrange
    let (runtime, _store, domains) = broker();
    let release = block_rpc_family_two(&domains);

    // Act
    let silent = runtime.refresh_domain_rows(DomainKind::Rpc, Some(1));
    drop(release);

    // Assert
    assert_eq!(silent, Vec::new());
}

#[test]
fn should_report_the_silent_family_of_a_view_of_the_broker() {
    // Arrange
    let (runtime, _store, domains) = broker();
    let release = block_rpc_family_two(&domains);

    // Act
    let silent = runtime.refresh_domain_rows(DomainKind::Rpc, None);
    drop(release);

    // Assert
    assert_eq!(silent, vec![(DomainKind::Rpc, RouteFamily::new(2))]);
}
