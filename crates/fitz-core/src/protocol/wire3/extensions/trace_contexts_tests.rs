use super::{
    encode_payload, ExtensionDirection, ExtensionField, TraceContextList, TRACE_CONTEXTS_FIELD_ID,
};

const RESERVE: u16 = 202;

#[test]
fn should_list_the_items_that_have_a_trace_context() {
    // Arrange
    let mut list = TraceContextList::new(0, 1_024);

    // Act
    let added = list.push(1, b"ab") && list.push(4, b"c");

    // Assert
    assert!(added);
    assert_eq!(
        list.finish().as_deref(),
        Some(&b"\0\0\0\x02\0\0\0\x01ab\0\0\0\x04c"[..])
    );
}

#[test]
fn should_have_no_field_when_no_item_has_a_trace_context() {
    assert_eq!(TraceContextList::new(0, 1_024).finish(), None);
}

#[test]
fn should_fill_the_payload_limit_exactly() {
    // Arrange
    let core = [7_u8; 10];
    let payload_limit = 4 + core.len() + 6 + 4 + 4 + 3;
    let mut list = TraceContextList::new(core.len(), payload_limit);

    // Act
    let added = list.push(0, b"abc");

    // Assert
    assert!(added);
    let value = list.finish().expect("one trace context");
    let field = ExtensionField {
        field_id: TRACE_CONTEXTS_FIELD_ID,
        value: &value,
    };
    let encoded = encode_payload(&core, RESERVE, ExtensionDirection::BrokerToClient, &[field])
        .expect("valid extension payload");
    assert_eq!(encoded.value.len(), payload_limit);
}

#[test]
fn should_leave_out_a_trace_context_that_does_not_fit() {
    // Arrange
    let payload_limit = 4 + 10 + 6 + 4 + 4 + 3;
    let mut list = TraceContextList::new(10, payload_limit);

    // Act
    let added = list.push(0, b"abcd");

    // Assert
    assert!(!added);
    assert_eq!(list.finish(), None);
}

#[test]
fn should_have_no_room_when_the_core_fills_the_payload_limit() {
    // Arrange
    let mut list = TraceContextList::new(1_024, 1_024);

    // Act
    let added = list.push(0, b"");

    // Assert
    assert!(!added);
}
