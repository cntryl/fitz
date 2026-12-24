//! Wire size of Schedule LIST pages.
//!
//! Schedule LIST responses have a domain-specific 65,535-byte payload ceiling,
//! separate from the larger Fitz message limit. CREATE and LIST calculate the
//! size of a page here, so LIST can return every definition CREATE accepts.

/// Maximum encoded Schedule response payload size, independent of the Fitz
/// message limit.
pub(crate) const MAX_SCHEDULE_RESPONSE_PAYLOAD_BYTES: usize = u16::MAX as usize;

/// Longest text before the route in a continuation, `schedule-list-v1:<family>:`
/// with a ten-digit family.
const LONGEST_CONTINUATION_PREFIX_BYTES: usize = "schedule-list-v1:4294967295:".len();

/// Encoded size of one LIST entry: marker, route, cron, delivery mode, payload.
#[must_use]
pub(crate) const fn list_entry_bytes(route: &str, cron: &str, payload_len: usize) -> usize {
    1 + (4 + route.len()) + (4 + cron.len()) + 1 + (4 + payload_len)
}

/// Encoded size of a LIST page: status, version, `has_more`, continuation
/// marker, continuation, entries and end sentinel.
#[must_use]
pub(crate) const fn list_page_bytes(entry_bytes: usize, continuation_len: usize) -> usize {
    4 + (4 + continuation_len) + entry_bytes + 1
}

/// Reject a definition that LIST could not return with a continuation.
///
/// A page names its last route again in the continuation, so a long route
/// counts twice. Refusing the definition at write time is the only point where
/// the client can still do something about it.
///
/// # Errors
///
/// Returns the reason when a page with only this entry would be too large.
pub(crate) fn validate_listable_definition(
    route: &str,
    cron: &str,
    payload_len: usize,
) -> Result<(), String> {
    let page_bytes = list_page_bytes(
        list_entry_bytes(route, cron, payload_len),
        LONGEST_CONTINUATION_PREFIX_BYTES + route.len(),
    );
    if page_bytes > MAX_SCHEDULE_RESPONSE_PAYLOAD_BYTES {
        return Err(format!(
            "schedule definition needs a list response of {page_bytes} bytes, exceeding the \
             {MAX_SCHEDULE_RESPONSE_PAYLOAD_BYTES}-byte limit"
        ));
    }
    Ok(())
}
