use super::{kv_scan_item_wire_bytes, KvScanBudget};
use crate::domain::{KvPair, KvResourceScope, KvResponse, ScanQuery};
use crate::wire::payload_codec::PayloadEncoder;
use bytes::Bytes;
use fitz_core::protocol::wire2::header::HEADER_LEN;
use fitz_core::runtime::routing::RouteFamily;

const MAX_MESSAGE_BYTES: usize = 65_535 + HEADER_LEN;

fn budget(query: &ScanQuery) -> KvScanBudget {
    let scope = KvResourceScope::new(RouteFamily::new(1), "acme", "app", "users");
    KvScanBudget::new(MAX_MESSAGE_BYTES, &scope, query)
}

fn whole_resource() -> ScanQuery {
    ScanQuery {
        start: None,
        end: None,
        limit: None,
        reverse: false,
        start_exclusive: false,
    }
}

fn encoded_len(items: Vec<KvPair>) -> usize {
    crate::wire::kv::encode_response(&KvResponse::ScanResult {
        items,
        has_more: false,
    })
    .len()
}

#[test]
fn should_match_the_codec_exactly_for_a_single_pair() {
    // Arrange
    // Budgeting more than the codec writes rejects wire-valid responses at
    // the boundary; budgeting less emits unframable ones. Both are bugs, so
    // the arithmetic is pinned to the encoder.
    let key = Bytes::from(vec![b'k'; 300]);
    let value = Bytes::from(vec![b'v'; 1_024]);

    // Act
    let budgeted =
        kv_scan_item_wire_bytes(key.len(), value.len()) + super::KV_SCAN_ENVELOPE_OVERHEAD_BYTES;
    let actual = encoded_len(vec![KvPair { key, value }]);

    // Assert
    assert_eq!(budgeted, actual, "budget must equal the encoded length");
}

#[test]
fn should_admit_the_largest_wire_valid_single_pair() {
    // Arrange
    // The exact case an over-generous budget rejected.
    let key = Bytes::from(vec![b'k'; 300]);
    let value = Bytes::from(vec![b'v'; 65_200]);
    let pair = KvPair {
        key: key.clone(),
        value: value.clone(),
    };

    // Act
    let cost = kv_scan_item_wire_bytes(key.len(), value.len());
    let actual = encoded_len(vec![pair]);

    let ceiling = budget(&whole_resource()).pairs;

    // Assert
    assert!(
        actual + HEADER_LEN <= MAX_MESSAGE_BYTES,
        "this response is wire-valid at {actual} bytes"
    );
    assert!(
        cost <= ceiling,
        "a wire-valid pair must not be rejected: {cost} charged against {ceiling}"
    );
}

#[test]
fn should_match_the_codec_exactly_across_many_pairs() {
    // Arrange
    let items = (0..50)
        .map(|index| KvPair {
            key: Bytes::from(format!("key-{index:03}")),
            value: Bytes::from(vec![b'v'; 100 + index]),
        })
        .collect::<Vec<_>>();

    // Act
    let budgeted = items
        .iter()
        .map(|item| kv_scan_item_wire_bytes(item.key.len(), item.value.len()))
        .sum::<usize>()
        + super::KV_SCAN_ENVELOPE_OVERHEAD_BYTES;
    let actual = encoded_len(items);

    // Assert
    assert_eq!(budgeted, actual);
}

#[test]
fn should_let_the_longest_resume_key_fill_the_next_request_exactly() {
    // Arrange
    let query = ScanQuery {
        end: Some(Bytes::from_static(b"zzz")),
        limit: Some(10),
        ..whole_resource()
    };

    // Act
    let resume_key = vec![b'k'; budget(&query).resume_key];

    // Assert: the request that a client sends for the next page.
    let mut request = PayloadEncoder::new();
    request.put_u64(1);
    request.put_string("kv://acme/app/users");
    request.put_u8(1);
    request.put_bytes(&resume_key);
    request.put_u8(1);
    request.put_bytes(b"zzz");
    request.put_u8(1);
    request.put_u32(10);
    request.put_u8(crate::kv_codec::SCAN_OPTION_START_EXCLUSIVE);
    assert_eq!(request.finish().len() + HEADER_LEN, MAX_MESSAGE_BYTES);
}
