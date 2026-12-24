//! Adversarial regressions for DROP progress while admin estimates are refreshed.

use super::*;
use crate::domain::key_layout;
use crate::domain::KvDomain;
use crate::wire::frame::ChannelId;
use crate::wire::frame_context::FrameContext;
use crate::wire::message::MessageType;
use crate::wire::payload_codec::PayloadEncoder;
use fitz_core::runtime::routing::{Route, RouteAddress, RouteFamily};
use fitz_core::runtime::{Envelope, Mailbox, MailboxSink, Router};
use std::time::Duration;

struct RefreshDropOutcome {
    answer: Result<(), u16>,
    rows_present: bool,
    inventory_present: bool,
}

fn drop_during_stalled_refresh(family_id: u32, route: &str) -> RefreshDropOutcome {
    let (engine, store, _directory) = local_store();
    assert_eq!(engine.create_column_family("cf_2").unwrap().id(), 2);
    let prefix = key_layout::realm_resource_prefix("acme", "app", "rows");
    let mut seed = store.begin(1, TxMode::ReadWrite).unwrap();
    seed.put(
        key_layout::encode_scoped_key(&prefix, b"key"),
        b"value".to_vec(),
    )
    .unwrap();
    seed.put(
        key_layout::inventory_metadata_key("acme", "app", "rows"),
        crate::domain::inventory::encode_estimate(crate::domain::inventory::KvInventoryEstimate {
            coverage: crate::domain::inventory::KvEstimateCoverage::Outdated,
            ..crate::domain::inventory::KvInventoryEstimate::EMPTY
        }),
    )
    .unwrap();
    seed.commit(WritePolicy::Sync).unwrap();
    let router = Arc::new(Router::new());
    let sink = Arc::new(KvDomain::new_with_store(
        store.clone(),
        router.clone(),
        crate::control::admin::AdminReadModel::new(),
        &[RouteFamily::new(1), RouteFamily::new(2)],
    ));
    let inbox = Arc::new(Mailbox::new(4));
    let family = RouteFamily::new(family_id);
    let source = RouteAddress::new(family, Route::new("inbox://session/77"));
    router.register(source.clone(), inbox.clone());
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded(1);
    let admin_sink = sink.clone();
    let admin = std::thread::spawn(move || {
        let _hook = write_admission::inject_admission(Box::new(move |cf, _| {
            assert_eq!(cf, 1);
            entered_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(15)).unwrap();
            Ok(true)
        }));
        admin_sink.admin_inventory_resource(RouteFamily::new(1), "acme", "app", "rows")
    });
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let mut payload = PayloadEncoder::new();
    payload.put_string(route);
    payload.put_u8(1);

    sink.deliver(Envelope::from_route(
        source,
        RouteAddress::new(family, Route::new("kv://inbound")),
        FrameContext::new(
            77,
            ChannelId::Pub,
            MessageType::new(112),
            Bytes::from(payload.finish()),
            family,
        ),
    ))
    .unwrap();
    let response = inbox
        .receiver()
        .recv_timeout(Duration::from_secs(10))
        .expect("DROP must answer while the refresh is still stalled");
    release_tx.send(()).unwrap();
    assert!(admin.join().unwrap().is_ok());
    let payload = &response.payload::<FrameContext>().unwrap().payload;
    let answer = match payload[0] {
        0 => Ok(()),
        _ => Err(crate::wire::error_codes::decode_error_body(payload)
            .expect("error body")
            .0),
    };
    let tx = store.begin(1, TxMode::ReadOnly).unwrap();
    let rows_present = tx
        .get(&key_layout::encode_scoped_key(&prefix, b"key"))
        .unwrap()
        .is_some();
    let inventory_present = tx
        .get(&key_layout::inventory_metadata_key("acme", "app", "rows"))
        .unwrap()
        .is_some();
    drop(tx);
    sink.stop();
    drop(sink);
    drop(store);
    crate::testkit::midge::shutdown_test_engine(engine);
    RefreshDropOutcome {
        answer,
        rows_present,
        inventory_present,
    }
}

#[test]
fn should_complete_drop_while_another_familys_admin_refresh_is_stalled() {
    // Arrange
    let family = 2;
    // Act
    let outcome = drop_during_stalled_refresh(family, "kv://other/*");
    // Assert
    assert_eq!(outcome.answer, Ok(()));
    assert!(outcome.rows_present);
    assert!(outcome.inventory_present);
}

#[test]
fn should_answer_busy_when_its_own_familys_admin_refresh_is_stalled() {
    // Arrange
    let family = 1;
    // Act
    let outcome = drop_during_stalled_refresh(family, "kv://acme/*");
    // Assert
    assert_eq!(outcome.answer, Err(crate::wire::error_codes::kv::ERR_BUSY));
    assert!(outcome.rows_present);
    assert!(outcome.inventory_present);
}
