//! A long WAL history of small segments with a bounded logical state.
use cntryl_stress::ProgressHandle;
use fitz::utils::storage_key::{self, DomainKeyspace};
use fitz_e2e::testkit::cloud_process::{backlog::BacklogWriter, Campaign};
use serde::Serialize;

pub(super) const ROUTE: &str = "kv://test/catalog/state";
pub(super) const KEYS: u32 = 32;
/// A page of WAL history holds 64 KiB. One this large is full, so the history
/// links several pages.
pub(super) const FULL_HISTORY_PAGE_BYTES: u64 = 63 * 1024;

pub(super) fn key(slot: u32) -> Vec<u8> {
    let mut encoder = storage_key::domain_marker_encoder("test", DomainKeyspace::Kv, 1, 16);
    storage_key::encode_bytes_segment_into(&mut encoder, b"catalog");
    storage_key::encode_bytes_segment_into(&mut encoder, b"state");
    let mut key = encoder.into_vec();
    key.extend_from_slice(&slot.to_be_bytes());
    key
}

pub(super) fn value(sequence: u32) -> Vec<u8> {
    sequence.to_be_bytes().repeat(32)
}

pub(super) fn expected(records: u32, slot: u32) -> Vec<u8> {
    let last = records - 1;
    value(last - (last - slot) % KEYS)
}

#[derive(Serialize)]
pub(super) struct Fixture {
    pub segments: u32,
    pub largest_history_page_bytes: u64,
    pub wal_bytes: u64,
    pub logical_keys: u32,
}

pub(super) fn publish(campaign: &Campaign, segments: u32, progress: &ProgressHandle) -> Fixture {
    assert!(segments >= KEYS && segments.is_multiple_of(KEYS));
    let mut writer = BacklogWriter::start(env!("CARGO_BIN_EXE_wal_backlog_writer"), campaign);
    // Each strict commit seals one segment.
    for index in 0..segments {
        writer.commit(&[(key(index % KEYS), value(index))]);
        if index.is_multiple_of(128) {
            progress.advance();
        }
    }
    let published = campaign.snapshot("published");
    assert_eq!(published.sst_objects, 0, "the rows are in WAL only");
    assert!(published.remote_wal_objects >= usize::try_from(segments).unwrap());
    writer.crash();
    Fixture {
        segments,
        largest_history_page_bytes: published.largest_history_page_bytes,
        wal_bytes: published.remote_wal_bytes,
        logical_keys: KEYS,
    }
}
