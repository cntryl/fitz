use super::*;
use crate::domain::KvResourceScope;
use crate::wire::error_codes;
use crate::wire::frame::ChannelId;
use crate::wire::frame_context::FrameContext;
use crate::wire::message::MessageType;
use bytes::{BufMut, Bytes};
use fitz_core::runtime::routing::{Route, RouteAddress, RouteFamily};
use fitz_core::runtime::{Envelope, Mailbox, MailboxSink, Router};
use std::sync::Arc;
use std::time::{Duration, Instant};

mod accepted_writes;
mod admin_row_errors;
mod admin_transactions;
mod broker;
mod cloud_commits;
mod commit_admission;
mod commit_places;
mod configuration;
mod correctness;
mod drop;
mod drop_frames;
mod failed_family_answers;
mod family_cleanup;
mod fault_injection;
mod idle_expiry;
mod inventory_estimates;
mod late_commit;
mod late_engine_commit;
mod lifecycle;
mod live_gauges;
mod maintenance_after_failure;
mod metadata_inventory;
mod metadata_inventory_pages;
mod refused_writes;
mod request_errors;
mod snapshot;
mod storage_pressure;
mod subscriptions;

#[test]
fn should_exclude_rolled_back_mutations_from_family_activity() {
    // Arrange
    let mut broker = broker::Broker::new(&[1], |sink| sink);
    let route = "kv://acme/orders/active";
    let abandoned = broker.begin(1, 7, route, 1);
    broker
        .put(1, 7, abandoned, route, (b"one", b"old"))
        .unwrap();
    broker.rollback(1, 7, abandoned, route).unwrap();
    let tx = broker.begin(1, 7, route, 1);
    broker.put(1, 7, tx, route, (b"one", b"new")).unwrap();
    broker.put(1, 7, tx, route, (b"two", b"new")).unwrap();
    let _ = broker.get(1, 7, tx, route, b"missing");

    // Act
    broker.commit(1, 7, tx, route).unwrap();

    // Assert
    assert_eq!(
        fitz_core::testkit::observed_activity(&broker.read_model.activity, RouteFamily::new(1)),
        Some([2, 1])
    );
}

fn commit_value(
    store: crate::domain::store::KvStore,
    scope: KvResourceScope,
    key: &'static [u8],
    value: &'static [u8],
) {
    use crate::domain::{KvActor, KvMessage, KvResponse, TxMode};

    let mut actor = KvActor::new(store);
    let KvResponse::BeginOk { tx_id } = actor.handle(KvMessage::Begin {
        scope: scope.clone(),
        mode: TxMode::ReadWrite,
    }) else {
        panic!("begin KV transaction");
    };
    assert!(matches!(
        actor.handle(KvMessage::Put {
            tx_id,
            scope: scope.clone(),
            key: Bytes::copy_from_slice(key),
            value: Bytes::copy_from_slice(value),
        }),
        KvResponse::PutOk
    ));
    assert!(matches!(
        actor.handle(KvMessage::Commit {
            tx_id,
            scope,
            persistence: fitz_storage::domains::CommitPersistence::Sync,
        }),
        KvResponse::CommitOk
    ));
}

#[inline]
fn usize_to_u32_saturating(value: usize) -> u32 {
    u32::try_from(value).unwrap_or(u32::MAX)
}

fn encode_kv_begin(route: &str, mode: u8) -> Bytes {
    let mut payload = Vec::new();
    payload.put_u32(usize_to_u32_saturating(route.len()));
    payload.put_slice(route.as_bytes());
    payload.put_u8(mode);
    Bytes::from(payload)
}

fn encode_kv_put(tx_id: u64, route: &str, key: &[u8], value: &[u8]) -> Bytes {
    let mut payload = Vec::new();
    payload.put_u64(tx_id);
    payload.put_u32(usize_to_u32_saturating(route.len()));
    payload.put_slice(route.as_bytes());
    payload.put_u32(usize_to_u32_saturating(key.len()));
    payload.put_slice(key);
    payload.put_u32(usize_to_u32_saturating(value.len()));
    payload.put_slice(value);
    Bytes::from(payload)
}

fn encode_kv_commit(tx_id: u64, route: &str, persistence: u8) -> Bytes {
    let mut payload = Vec::new();
    payload.put_u64(tx_id);
    payload.put_u32(usize_to_u32_saturating(route.len()));
    payload.put_slice(route.as_bytes());
    payload.put_u8(persistence);
    Bytes::from(payload)
}

fn encode_kv_subscribe(pattern: &str) -> Bytes {
    let mut payload = Vec::new();
    payload.put_u32(usize_to_u32_saturating(pattern.len()));
    payload.put_slice(pattern.as_bytes());
    Bytes::from(payload)
}

fn encode_kv_unsubscribe(pattern: &str) -> Bytes {
    let mut payload = Vec::new();
    payload.put_u32(usize_to_u32_saturating(pattern.len()));
    payload.put_slice(pattern.as_bytes());
    Bytes::from(payload)
}

fn decode_kv_begin_tx_id(payload: &[u8]) -> u64 {
    let tx_id_bytes: [u8; 8] = payload[1..9]
        .try_into()
        .expect("begin response tx_id bytes");
    u64::from_be_bytes(tx_id_bytes)
}

fn decode_kv_subscription_id(payload: &[u8]) -> u64 {
    let subscription_id_bytes: [u8; 8] = payload[1..9]
        .try_into()
        .expect("subscribe response subscription_id bytes");
    u64::from_be_bytes(subscription_id_bytes)
}

fn decode_kv_watch_delivery(frame: &FrameContext) -> (u64, String, u64) {
    let subscription_id = u64::from_be_bytes(frame.payload[0..8].try_into().unwrap());
    let route_len = u32::from_be_bytes(frame.payload[8..12].try_into().unwrap()) as usize;
    let route = String::from_utf8(frame.payload[12..12 + route_len].to_vec())
        .expect("KV watch route should be utf-8");
    let mutation_offset = 12 + route_len;
    let mutation_count = u64::from_be_bytes(
        frame.payload[mutation_offset..mutation_offset + 8]
            .try_into()
            .unwrap(),
    );
    (subscription_id, route, mutation_count)
}

fn decode_error_code(payload: &[u8]) -> u16 {
    error_codes::decode_error_body(payload)
        .expect("error payload")
        .0
}

fn drain_mailbox(mailbox: &Mailbox) {
    while mailbox.receiver().try_recv().is_ok() {}
}

/// Waits long enough for a busy machine. An answer ends the wait at once.
fn receive_envelope(mailbox: &Mailbox, label: &str) -> Envelope {
    mailbox
        .receiver()
        .recv_timeout(Duration::from_secs(10))
        .unwrap_or_else(|_| panic!("{label}"))
}

fn receive_frame(mailbox: &Mailbox, label: &str) -> FrameContext {
    receive_envelope(mailbox, label)
        .into_payload::<FrameContext>()
        .unwrap_or_else(|| panic!("{label} frame"))
}

fn assert_no_envelope(mailbox: &Mailbox) {
    assert!(mailbox
        .receiver()
        .recv_timeout(Duration::from_millis(50))
        .is_err());
}

fn wait_for_active_transaction_count(sink: &KvDomain, expected: usize) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if sink.active_transaction_count() == expected {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(sink.active_transaction_count(), expected);
}
