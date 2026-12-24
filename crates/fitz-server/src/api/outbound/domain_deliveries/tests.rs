use super::*;
use crate::protocol::wire3::header::{decode_message, encode_message};
use fitz_core::runtime::routing::RouteFamily;
use fitz_core::runtime::ClientChannel;
use std::num::NonZeroU64;
use tokio::sync::mpsc;

const RESERVE: u16 = 202;
const CORE: &[u8] = b"\0\0\0\0\0";
const VALUE: &[u8] = b"trace contexts";
/// The frame with the field: header, core length, core, field header, value.
const FRAME_LEN: usize = HEADER_LEN + 4 + CORE.len() + 6 + VALUE.len();

/// The frame of a RESERVE answer with a `trace_contexts` value.
fn answer(negotiated: bool, max_message_bytes: usize) -> Vec<u8> {
    let (tx, mut frames) = mpsc::channel(1);
    let sink = SessionOutboundSink::new(tx).with_max_message_bytes(max_message_bytes);
    sink.connection.set_trace_context(negotiated);
    let meta = ClientFrameMeta::new(1, ClientChannel::Pub, RESERVE, RouteFamily::new(1))
        .with_correlation(NonZeroU64::new(7));
    sink.send_answer(meta, CORE, Some(VALUE)).unwrap();
    frames.try_recv().unwrap().to_vec()
}

fn core_only() -> Vec<u8> {
    let flags = HeaderFlags::response_final();
    encode_message(RESERVE, flags, NonZeroU64::new(7), CORE)
}

#[test]
fn should_add_trace_contexts_to_an_answer_that_fits_exactly() {
    // Arrange
    let field = ExtensionField {
        field_id: TRACE_CONTEXTS_FIELD_ID,
        value: VALUE,
    };
    let expected =
        encode_payload(CORE, RESERVE, ExtensionDirection::BrokerToClient, &[field]).unwrap();

    // Act
    let frame = answer(true, FRAME_LEN);

    // Assert
    let (header, payload) = decode_message(&frame, u32::MAX).unwrap();
    assert_eq!(payload, &*expected.value);
    assert_eq!(header.correlation, NonZeroU64::new(7));
    assert_eq!(
        header.flags,
        HeaderFlags::response_final().with_extensions_present()
    );
}

#[test]
fn should_send_the_answer_without_trace_contexts_that_do_not_fit() {
    assert_eq!(answer(true, FRAME_LEN - 1), core_only());
}

#[test]
fn should_send_the_answer_without_trace_contexts_given_no_negotiated_capability() {
    assert_eq!(answer(false, FRAME_LEN), core_only());
}
