//! Loads payloads that are stored outside their fragments together with those
//! of the events that the same read returns next. Neighbouring payloads then
//! share storage reads.

use super::drop_scope::ReadCutoffCache;
use super::{
    decode_payload_blob, decode_payload_blob_ref, decode_payload_locator, encode_payload_blob_key,
    record_is_dropped, record_is_expired, Bytes, CompactAreaPageValue, CompactGlobalPageValue,
    CompactResourcePageValue, CompressedCompactRealmPageValue, INLINE_PAYLOAD_LIMIT,
};
use std::collections::{HashMap, VecDeque};

/// Payloads to load before the size of any is known. A page of the largest
/// events needs three: two that it returns, and one that no longer fits. Four
/// saves a second load for events that are a little smaller.
const FIRST_GROUP: usize = 4;

/// Midge shares reads between at most this many keys.
const MAX_GROUP: usize = 128;

/// How many full responses of payloads one page may load. An event that the
/// filter leaves out adds only a marker to the response, but its payload is
/// loaded and checked too.
const MAX_LOADED_RESPONSES: usize = 8;

#[cfg(test)]
thread_local! {
    /// Payload rows that reads of this thread asked storage for.
    pub(super) static PAYLOADS_READ: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Fail the next read of several payloads.
    pub(super) static FAIL_NEXT_GROUP: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// What a read can still return.
#[derive(Clone, Copy, Default)]
pub(super) struct ReadRoom {
    pub(super) items: usize,
    pub(super) bytes: usize,
}

/// The kind of fragments that a read goes through.
pub(super) enum Plane {
    Resource,
    Area { realm: String, area: String },
    Realm { realm: String },
    Global,
}

/// An event that the read has yet to return.
struct ComingEvent {
    /// Global offset of its payload, unless that is known to be in the fragment.
    payload: Option<u64>,
}

/// The payloads of one read. Without fragments, it loads each on its own.
#[derive(Default)]
pub(super) struct PayloadReadAhead {
    pub(super) room: ReadRoom,
    plane: Option<Plane>,
    now_epoch_ms: u64,
    fragments: VecDeque<Bytes>,
    /// Coming events of the fragments decoded so far.
    coming: VecDeque<ComingEvent>,
    loaded: HashMap<u64, Option<Bytes>>,
    largest: usize,
    /// Size of all payloads that this read has examined.
    examined: usize,
    cutoffs: ReadCutoffCache,
}

impl PayloadReadAhead {
    pub(super) fn new(plane: Plane, now_epoch_ms: u64, rows: &[(Bytes, Bytes)]) -> Self {
        Self {
            plane: Some(plane),
            now_epoch_ms,
            fragments: rows.iter().map(|(_, value)| value.clone()).collect(),
            ..Self::default()
        }
    }

    /// Whether the page must end before its next event. It has then examined at
    /// least one, so the reader makes progress.
    pub(super) fn exhausted(&self, response_payload_limit: usize) -> bool {
        self.examined >= response_payload_limit.saturating_mul(MAX_LOADED_RESPONSES)
    }

    /// Replace a reference to a payload in `body` with that payload.
    pub(super) fn resolve(
        &mut self,
        txn: &cntryl_midge::Transaction,
        body: &mut Bytes,
        metadata: &mut Option<Bytes>,
    ) -> Result<(), String> {
        let Some((global_offset, expected_checksum)) = decode_payload_blob_ref(body)? else {
            return Ok(());
        };
        if metadata.is_some() {
            return Err("ERR_STREAM_CORRUPT_BLOB: blob reference carries metadata".to_string());
        }
        if !self.loaded.contains_key(&global_offset) {
            self.load_from(txn, global_offset)?;
        }
        let value = self
            .loaded
            .remove(&global_offset)
            .flatten()
            .ok_or_else(|| "ERR_STREAM_CORRUPT_BLOB: missing payload blob".to_string())?;
        self.largest = self.largest.max(value.len());
        self.examined = self.examined.saturating_add(value.len());
        let (stored_body, stored_metadata, actual_checksum) = decode_payload_blob(&value)?;
        if actual_checksum != expected_checksum {
            return Err("ERR_STREAM_CORRUPT_BLOB: reference checksum mismatch".to_string());
        }
        *body = stored_body;
        *metadata = stored_metadata;
        Ok(())
    }

    fn load_from(
        &mut self,
        txn: &cntryl_midge::Transaction,
        global_offset: u64,
    ) -> Result<(), String> {
        let offsets = self.next_group(txn, global_offset);
        #[cfg(test)]
        PAYLOADS_READ.set(PAYLOADS_READ.get() + offsets.len());
        let keys: Vec<_> = offsets
            .iter()
            .copied()
            .map(encode_payload_blob_key)
            .collect();
        let keys: Vec<_> = keys.iter().map(Vec::as_slice).collect();
        self.loaded.clear();
        match read_payloads(txn, &keys) {
            Ok(values) => self.loaded.extend(offsets.into_iter().zip(values)),
            Err(error) if keys.len() == 1 => {
                return Err(format!("read Stream payload blob failed: {error:?}"));
            }
            // The read may end before the payload that failed.
            Err(_) => {
                self.plane = None;
                return self.load_from(txn, global_offset);
            }
        }
        Ok(())
    }

    /// `global_offset`, then the payloads that this read likely returns next.
    fn next_group(&mut self, txn: &cntryl_midge::Transaction, global_offset: u64) -> Vec<u64> {
        let mut group = vec![global_offset];
        let most = if self.largest == 0 {
            FIRST_GROUP
        } else {
            MAX_GROUP
        };
        // Payloads outside their fragment are usually larger than this.
        let size = self.largest.max(INLINE_PAYLOAD_LIMIT);
        // One more than fits, because the read ends at the event that does not.
        let wanted = self
            .room
            .bytes
            .div_ceil(size)
            .min(most)
            .min(self.room.items);
        if wanted <= 1 {
            return group;
        }
        while let Some(coming) = self.next_coming(txn) {
            if coming.payload == Some(global_offset) {
                break;
            }
        }
        for _ in 1..self.room.items {
            if group.len() == wanted {
                break;
            }
            match self.next_coming(txn) {
                Some(coming) => group.extend(coming.payload),
                None => break,
            }
        }
        group
    }

    fn next_coming(&mut self, txn: &cntryl_midge::Transaction) -> Option<ComingEvent> {
        while self.coming.is_empty() {
            let fragment = self.fragments.pop_front()?;
            // The read itself reports a bad fragment, if it gets there.
            self.coming = self.payloads_of(txn, &fragment).ok()?;
        }
        self.coming.pop_front()
    }

    fn payloads_of(
        &mut self,
        txn: &cntryl_midge::Transaction,
        fragment: &[u8],
    ) -> Result<VecDeque<ComingEvent>, String> {
        let now = self.now_epoch_ms;
        let cutoffs = &mut self.cutoffs;
        let mut payloads = VecDeque::new();
        let mut add = |scope: Option<(&str, &str, &str)>, payload: Option<u64>| {
            let dropped = match (scope, payload) {
                (Some((realm, area, resource)), Some(offset)) => {
                    record_is_dropped(txn, realm, area, resource, offset, cutoffs)?
                }
                _ => false,
            };
            if !dropped {
                payloads.push_back(ComingEvent { payload });
            }
            Ok::<_, String>(())
        };
        match &self.plane {
            None => {}
            Some(Plane::Resource) => {
                for record in CompactResourcePageValue::try_decode(fragment)?.records {
                    if !record_is_expired(record.expires_at, now) {
                        add(None, blob_offset(&record.body)?)?;
                    }
                }
            }
            Some(Plane::Area { realm, area }) => {
                for record in CompactAreaPageValue::try_decode(fragment)?.records {
                    if !record_is_expired(record.expires_at, now) {
                        let scope = (realm.as_str(), area.as_str(), record.resource.as_ref());
                        add(Some(scope), located_offset(&record.body)?)?;
                    }
                }
            }
            Some(Plane::Realm { realm }) => {
                let page = CompressedCompactRealmPageValue::try_decode(fragment)?;
                for record in page.into_compact_realm_page().records {
                    if !record_is_expired(record.expires_at, now) {
                        let scope = (
                            realm.as_str(),
                            record.area.as_ref(),
                            record.resource.as_ref(),
                        );
                        add(Some(scope), located_offset(&record.body)?)?;
                    }
                }
            }
            Some(Plane::Global) => {
                for record in CompactGlobalPageValue::try_decode(fragment)?.records {
                    if !record_is_expired(record.expires_at, now) {
                        let scope = (
                            record.realm.as_ref(),
                            record.area.as_ref(),
                            record.resource.as_ref(),
                        );
                        add(Some(scope), blob_offset(&record.body)?)?;
                    }
                }
            }
        }
        Ok(payloads)
    }
}

fn read_payloads(
    txn: &cntryl_midge::Transaction,
    keys: &[&[u8]],
) -> cntryl_midge::MidgeResult<Vec<Option<Bytes>>> {
    #[cfg(test)]
    if keys.len() > 1 && FAIL_NEXT_GROUP.replace(false) {
        return Err(cntryl_midge::MidgeError::Internal("injected".into()));
    }
    txn.batch_get(keys)
}

fn blob_offset(body: &[u8]) -> Result<Option<u64>, String> {
    Ok(decode_payload_blob_ref(body)?.map(|(offset, _)| offset))
}

/// Where the payload is if the global fragment does not hold it. Asking for a
/// payload that is not there costs little.
fn located_offset(body: &[u8]) -> Result<Option<u64>, String> {
    Ok(decode_payload_locator(body)?.map(|(offset, _)| offset))
}
