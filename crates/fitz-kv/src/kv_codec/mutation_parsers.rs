use bytes::Bytes;

use crate::domain::protocol::{
    KvError, KvGetBatchRequestItem, KvMessage, KvNotification, KvResourceScope, ScanQuery,
};
use crate::wire::kv_codec::frame_and_routes::parse_scope;
use crate::wire::payload_codec::PayloadDecoder;
use fitz_core::runtime::routing::{Route, RouteFamily};

fn usize_to_u32_saturating(value: usize) -> u32 {
    u32::try_from(value).unwrap_or(u32::MAX)
}

fn read_scope(
    decoder: &mut PayloadDecoder<'_>,
    route_family: RouteFamily,
) -> Result<KvResourceScope, KvError> {
    parse_scope(route_family, decoder.get_string_ref()?)
}

fn read_optional_bytes(decoder: &mut PayloadDecoder<'_>) -> Result<Option<Bytes>, String> {
    decoder.get_optional_bytes()
}

fn read_optional_limit(decoder: &mut PayloadDecoder<'_>) -> Result<Option<usize>, String> {
    match decoder.get_u8()? {
        0 => Ok(None),
        1 => usize::try_from(decoder.get_u32()?)
            .map(Some)
            .map_err(|_| "SCAN limit exceeds platform capacity".to_string()),
        value => Err(format!("Invalid SCAN limit discriminator: {value}")),
    }
}

fn ensure_complete(decoder: &PayloadDecoder<'_>, op_name: &str) -> Result<(), String> {
    if decoder.is_complete() {
        Ok(())
    } else {
        Err(format!("Trailing data in {op_name} payload"))
    }
}

#[must_use]
pub fn encode_notify(subscription_id: u64, route: &Route, notification: KvNotification) -> Vec<u8> {
    use bytes::BufMut;

    let mut buf = Vec::new();
    buf.put_u64(subscription_id);
    buf.put_u32(usize_to_u32_saturating(route.as_str().len()));
    buf.put_slice(route.as_str().as_bytes());
    buf.put_u64(notification.mutation_count);
    buf
}

pub(super) fn parse_get(route_family: RouteFamily, payload: &[u8]) -> Result<KvMessage, KvError> {
    let mut decoder = PayloadDecoder::new(payload);
    let tx_id = decoder.get_u64()?;
    let scope = read_scope(&mut decoder, route_family)?;
    let key = decoder.get_bytes()?;
    ensure_complete(&decoder, "GET")?;
    Ok(KvMessage::Get { tx_id, scope, key })
}

pub(super) fn parse_get_batch(
    route_family: RouteFamily,
    payload: &[u8],
) -> Result<KvMessage, KvError> {
    let mut decoder = PayloadDecoder::new(payload);
    let count = usize::try_from(decoder.get_u32()?)
        .map_err(|_| "KV_GET_BATCH count exceeds platform capacity".to_string())?;
    if count == 0 || count > crate::domain::protocol::MAX_GET_BATCH_ITEMS {
        return Err(KvError::InvalidRequest(
            "KV_GET_BATCH item count must be between 1 and 1024".to_string(),
        ));
    }
    let mut items = Vec::with_capacity(count);
    for _ in 0..count {
        let scope =
            super::frame_and_routes::parse_batch_scope(route_family, decoder.get_string_ref()?)?;
        let key = decoder.get_bytes()?;
        items.push(KvGetBatchRequestItem { scope, key });
    }
    ensure_complete(&decoder, "GET_BATCH")?;
    Ok(KvMessage::GetBatch {
        route_family,
        items,
    })
}

pub(super) fn parse_put(route_family: RouteFamily, payload: &[u8]) -> Result<KvMessage, KvError> {
    let mut decoder = PayloadDecoder::new(payload);
    let tx_id = decoder.get_u64()?;
    let scope = read_scope(&mut decoder, route_family)?;
    let key = decoder.get_bytes()?;
    let value = decoder.get_bytes()?;
    ensure_complete(&decoder, "PUT")?;
    Ok(KvMessage::Put {
        tx_id,
        scope,
        key,
        value,
    })
}

pub(super) fn parse_insert(
    route_family: RouteFamily,
    payload: &[u8],
) -> Result<KvMessage, KvError> {
    let mut decoder = PayloadDecoder::new(payload);
    let tx_id = decoder.get_u64()?;
    let scope = read_scope(&mut decoder, route_family)?;
    let key = decoder.get_bytes()?;
    let value = decoder.get_bytes()?;
    ensure_complete(&decoder, "INSERT")?;
    Ok(KvMessage::Insert {
        tx_id,
        scope,
        key,
        value,
    })
}

pub(super) fn parse_delete(
    route_family: RouteFamily,
    payload: &[u8],
) -> Result<KvMessage, KvError> {
    let mut decoder = PayloadDecoder::new(payload);
    let tx_id = decoder.get_u64()?;
    let scope = read_scope(&mut decoder, route_family)?;
    let key = decoder.get_bytes()?;
    ensure_complete(&decoder, "DELETE")?;
    Ok(KvMessage::Delete { tx_id, scope, key })
}

pub(super) fn parse_delete_range(
    route_family: RouteFamily,
    payload: &[u8],
) -> Result<KvMessage, KvError> {
    let mut decoder = PayloadDecoder::new(payload);
    let tx_id = decoder.get_u64()?;
    let scope = read_scope(&mut decoder, route_family)?;
    let start = decoder.get_bytes()?;
    let end = decoder.get_bytes()?;
    ensure_complete(&decoder, "DELETE_RANGE")?;
    Ok(KvMessage::DeleteRange {
        tx_id,
        scope,
        start,
        end,
    })
}

pub(super) fn parse_scan(route_family: RouteFamily, payload: &[u8]) -> Result<KvMessage, KvError> {
    let mut decoder = PayloadDecoder::new(payload);
    let tx_id = decoder.get_u64()?;
    let scope = read_scope(&mut decoder, route_family)?;
    let start = read_optional_bytes(&mut decoder)?;
    let end = read_optional_bytes(&mut decoder)?;
    let limit = read_optional_limit(&mut decoder)?;
    let options = decoder.get_u8()?;
    if options & !(SCAN_OPTION_REVERSE | SCAN_OPTION_START_EXCLUSIVE) != 0 {
        return Err(KvError::InvalidRequest(format!(
            "SCAN options has reserved bits set: {options:#04x}"
        )));
    }
    ensure_complete(&decoder, "SCAN")?;
    Ok(KvMessage::Scan {
        tx_id,
        scope,
        query: ScanQuery {
            start,
            end,
            limit,
            reverse: options & SCAN_OPTION_REVERSE != 0,
            start_exclusive: options & SCAN_OPTION_START_EXCLUSIVE != 0,
        },
    })
}

/// SCAN options bit 0: descending key order.
pub const SCAN_OPTION_REVERSE: u8 = 0b01;
/// SCAN options bit 1: `start_key` is exclusive, which continuation needs.
pub const SCAN_OPTION_START_EXCLUSIVE: u8 = 0b10;
