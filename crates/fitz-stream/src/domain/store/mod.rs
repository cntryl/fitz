//! Stream storage layer - STORAGE ONLY, NO SEQUENCING

use crate::domain::prepared_filter::ReadPredicate;
use bytes::Bytes;
use parking_lot::Mutex;
use std::collections::{hash_map::Entry, BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use super::protocol::{
    IngestMetadata, StreamDiscriminator, StreamFilterSet, StreamFilteredReason, StreamReadItem,
    StreamRecord, StreamWriteMode,
};
use super::storage::{
    decode_area_offset_from_key, decode_realm_offset_from_key, decode_resource_offset_from_key,
    encode_area_counter_key, encode_compact_area_page_key, encode_compact_global_page_key,
    encode_compact_resource_page_key, encode_compressed_compact_realm_page_key,
    encode_cursor_state_key, encode_event_trace_context_key, encode_family_writer_epoch_key,
    encode_global_area_posting_key, encode_global_area_resource_posting_key,
    encode_global_ceiling_key, encode_global_counter_key, encode_global_discriminator_key,
    encode_global_resource_posting_key, encode_global_watermark_key, encode_payload_blob_key,
    encode_realm_counter_key, encode_realm_resource_posting_key, encode_resource_meta_key,
    encode_stream_layout_marker_key, encode_watermark_key, AreaCounterValue, CompactAreaPageRecord,
    CompactAreaPageValue, CompactGlobalPageRecord, CompactGlobalPageValue, CompactRealmPageRecord,
    CompactResourcePageRecord, CompactResourcePageValue, CompressedCompactRealmPageValue,
    KeyPrefix, PostingEntry, PostingPageValue, RealmCounterValue, ResourceMetaValue,
    StreamLayoutMarkerValue, WatermarkValue, GLOBAL_PAGE_RECORD_LIMIT, REALM_PAGE_RECORD_LIMIT,
};

#[cfg(test)]
std::thread_local! {
    static FAIL_NEXT_AREA_WATERMARK_GUARD_READ: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FAIL_NEXT_REALM_WATERMARK_GUARD_READ: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FAIL_NEXT_GLOBAL_WATERMARK_PERSIST: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FAIL_NEXT_AREA_WATERMARK_PERSIST: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FAIL_NEXT_REALM_WATERMARK_PERSIST: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[derive(Debug, Clone)]
pub struct EventPayload {
    pub body: Bytes,
    pub metadata: Option<Bytes>,
    pub discriminator: Option<StreamDiscriminator>,
}

/// Active append session buffered until commit.
#[cfg(test)]
struct AppendSession {
    family: u64,
    realm: String,
    area: String,
    resource: String,
    staged_events: Vec<EventPayload>,
    event_count: usize,
    total_bytes: usize,
    ingest_metadata: Option<IngestMetadata>,
}

#[cfg(test)]
type SessionId = u64;
type SequenceGuardKey = (u64, String, String, String);
type SequenceGuard = Arc<Mutex<()>>;

#[cfg(test)]
const ERR_SESSION_ROUTE_FAMILY_MISMATCH: &str = "ERR_SESSION_ROUTE_FAMILY_MISMATCH";

mod wire_budget;
use wire_budget::{
    bounded_max_bytes, charge_wire_budget, stream_read_item_wire_bytes,
    stream_response_byte_ceiling, stream_route_len, WireBudgetDecision,
    MAX_STREAM_RESPONSE_PAYLOAD_BYTES,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum StreamStoreError {
    SessionNotFound,
    ConcurrencyConflict,
    Dropped,
}

impl StreamStoreError {
    pub(super) const fn client_message(self) -> &'static str {
        match self {
            Self::SessionNotFound => "session not found",
            Self::ConcurrencyConflict => "concurrency conflict",
            Self::Dropped => self.store_code(),
        }
    }

    pub(super) const fn store_code(self) -> &'static str {
        match self {
            Self::SessionNotFound => "ERR_SESSION_NOT_FOUND",
            Self::ConcurrencyConflict => "ERR_CONCURRENCY_CONFLICT",
            Self::Dropped => "ERR_STREAM_DROPPED",
        }
    }

    pub(super) const fn client_kind(self) -> crate::domain::StreamClientErrorKind {
        match self {
            Self::SessionNotFound => crate::domain::StreamClientErrorKind::SessionNotFound,
            Self::ConcurrencyConflict | Self::Dropped => {
                crate::domain::StreamClientErrorKind::ConcurrencyConflict
            }
        }
    }

    pub(super) fn from_store_message(message: &str) -> Option<Self> {
        [
            Self::SessionNotFound,
            Self::ConcurrencyConflict,
            Self::Dropped,
        ]
        .into_iter()
        .find(|error| message == error.store_code())
    }
}

impl From<StreamStoreError> for crate::domain::StreamClientError {
    fn from(error: StreamStoreError) -> Self {
        Self::new(error.client_kind(), error.client_message())
    }
}

#[derive(Default)]
struct GlobalCompletionState {
    watermark: Option<u64>,
    resolved: BTreeMap<u64, u64>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum GlobalAllocation {
    Reserved,
    WithEvent,
}

#[derive(Clone, Copy)]
struct GlobalReservation {
    allocation: GlobalAllocation,
    first_offset: u64,
    writer_epoch: u64,
}

#[derive(Clone, Copy)]
struct PendingGlobalReservation {
    resource_offset: u64,
    event_count: usize,
    reservation: GlobalReservation,
}

enum PromotionCommitFailure {
    ScopeConflict,
    Retryable(String),
    Ambiguous(String),
    Resolved(String),
}

impl PromotionCommitFailure {
    fn is_retryable(&self) -> bool {
        matches!(self, Self::ScopeConflict | Self::Retryable(_))
    }

    fn is_scope_conflict(&self) -> bool {
        matches!(self, Self::ScopeConflict)
    }

    fn into_message(self) -> String {
        match self {
            Self::ScopeConflict => StreamStoreError::ConcurrencyConflict
                .store_code()
                .to_string(),
            Self::Retryable(message) | Self::Ambiguous(message) | Self::Resolved(message) => {
                message
            }
        }
    }
}

enum PromotionWriteFailure {
    ScopeConflict,
    WriterFenced,
    Dropped,
    Other(String),
}

impl From<String> for PromotionWriteFailure {
    fn from(message: String) -> Self {
        Self::Other(message)
    }
}

enum PromotionTransactionFailure {
    /// Storage had no room for the transaction in time.
    NoRoom(String),
    /// Storage never accepts a transaction of this size.
    TooLarge(String),
    WriteConflict,
    Ambiguous(String),
    Other(String),
}

type GlobalCompletionStateHandle = Arc<Mutex<GlobalCompletionState>>;
type PendingGlobalReservations = Arc<Mutex<HashMap<SequenceGuardKey, PendingGlobalReservation>>>;

#[derive(Debug, Clone)]
pub struct BatchLimits {
    pub max_batch_events: usize,
    pub max_batch_bytes: usize,
}

impl Default for BatchLimits {
    fn default() -> Self {
        Self {
            max_batch_events: 10_000,
            max_batch_bytes: 10 * 1024 * 1024,
        }
    }
}

/// Parameters for reading stream resource records
#[derive(Debug, Clone)]
pub struct ReadResourceParams<'a> {
    pub family: u64,
    pub realm: &'a str,
    pub area: &'a str,
    pub resource: &'a str,
    pub from_offset: u64,
    pub limit: u64,
    pub max_bytes: Option<usize>,
}

#[derive(Debug, Clone)]
pub(crate) struct ReadAreaParams<'a> {
    pub(super) family: u64,
    pub(super) realm: &'a str,
    pub(super) area: &'a str,
    pub(super) from_offset: u64,
    pub(super) limit: u64,
    pub(super) max_bytes: Option<usize>,
}

#[derive(Clone, Copy)]
pub(crate) struct ReadRealmPostingParams<'a> {
    pub(super) family: u64,
    pub(super) realm: &'a str,
    pub(super) resource: &'a str,
    pub(super) from_offset: u64,
    pub(super) limit: u64,
    pub(super) max_bytes: Option<usize>,
}

#[derive(Clone, Copy)]
pub(crate) struct ReadGlobalPostingParams<'a> {
    pub(super) family: u64,
    pub(super) from_offset: u64,
    pub(super) limit: u64,
    pub(super) max_bytes: Option<usize>,
    pub(super) area: Option<&'a str>,
    pub(super) resource: Option<&'a str>,
}

#[derive(Debug, Clone)]
pub struct CommitRecordsParams<'a> {
    pub family: u64,
    pub realm: &'a str,
    pub area: &'a str,
    pub resource: &'a str,
    pub expected_resource_next_offset: u64,
    pub events: &'a [EventPayload],
    pub ingest_metadata: Option<IngestMetadata>,
    pub mode: StreamWriteMode,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct StreamTTL {
    pub ttl_seconds: Option<u64>,
}

#[derive(Clone, Copy)]
struct PromotionFrontierWriteRowsParams<'a> {
    realm: &'a str,
    area: &'a str,
    resource: &'a str,
    first_resource_offset: u64,
    first_area_offset: u64,
    first_realm_offset: u64,
    first_global_offset: u64,
    events: &'a [EventPayload],
    created_at: u64,
}

#[derive(Clone, Copy)]
struct DiscriminatorWriteRowsParams<'a> {
    realm: &'a str,
    area: &'a str,
    resource: &'a str,
    first_resource_offset: u64,
    first_area_offset: u64,
    first_realm_offset: u64,
    first_global_offset: u64,
    events: &'a [EventPayload],
    ttl_opt: Option<u64>,
}

struct CommitPromotionFrontierBatchParams<'a> {
    family: u64,
    realm: &'a str,
    area: &'a str,
    resource: &'a str,
    first_resource_offset: u64,
    first_area_offset: u64,
    first_realm_offset: u64,
    global: GlobalReservation,
    expected_drop_fence: DropFence,
    events: &'a [EventPayload],
    trace_contexts: &'a [EventTraceContext],
    committed_size_before: u64,
    ingest_metadata: Option<IngestMetadata>,
    mode: StreamWriteMode,
}

enum LayoutActivationFailure {
    Mismatch(String),
    ResetRequired(String),
    Other(String),
}

impl LayoutActivationFailure {
    fn into_string(self) -> String {
        match self {
            Self::Mismatch(message) | Self::ResetRequired(message) | Self::Other(message) => {
                message
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StreamStorageLayout {
    #[default]
    PromotionFrontier,
}

impl StreamStorageLayout {
    #[must_use]
    pub fn from_env() -> Self {
        Self::from_lookup(|name| std::env::var(name))
    }

    /// Reads the layout through `lookup` instead of the process environment.
    pub fn from_lookup(lookup: impl Fn(&str) -> Result<String, std::env::VarError>) -> Self {
        let raw_value = lookup("FITZ_STREAM_STORAGE_LAYOUT")
            .unwrap_or_else(|_| "promotion-frontier".to_string())
            .to_lowercase();

        match raw_value.as_str() {
            "promotion-frontier" | "frontier" => Self::PromotionFrontier,
            _ => {
                tracing::warn!(
                    layout = raw_value,
                    "Unknown stream storage layout, defaulting to promotion frontier layout"
                );
                Self::default()
            }
        }
    }

    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::PromotionFrontier => "promotion-frontier",
        }
    }
}

impl StreamTTL {
    #[must_use]
    #[cfg(any(test, feature = "test-support"))]
    pub fn with_seconds(seconds: u64) -> Self {
        Self {
            ttl_seconds: Some(seconds),
        }
    }

    #[must_use]
    #[cfg(any(test, feature = "test-support"))]
    pub fn never() -> Self {
        Self { ttl_seconds: None }
    }
}

#[derive(Debug, Clone)]
pub struct CommitResponse {
    pub(crate) checkpoints: Option<ScopeCheckpoints>,
    pub first_resource_offset: u64,
    pub last_resource_offset: u64,
    pub first_area_offset: u64,
    pub last_area_offset: u64,
    pub first_realm_offset: u64,
    pub last_realm_offset: u64,
    pub first_global_offset: u64,
    pub last_global_offset: u64,
    pub batch_size: usize,
    pub ingest_metadata: Option<IngestMetadata>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamAdminRecord {
    pub realm: String,
    pub area: String,
    pub resource: String,
    pub next_offset: u64,
    pub committed_size_bytes: u64,
}

pub struct StreamStore {
    visibility: Mutex<HashMap<u64, visibility::Frontiers>>,
    response_payload_limit: usize,
    db: fitz_storage::storage::FitzStorageEngine,
    sync_policy: fitz_storage::domains::WritePolicy,
    sync_write_options: cntryl_midge::WriteOptions,
    buffered_write_options: cntryl_midge::WriteOptions,
    limits: BatchLimits,
    layout: StreamStorageLayout,
    #[cfg(test)]
    sessions: Arc<Mutex<HashMap<SessionId, AppendSession>>>,
    ttl: StreamTTL,
    clock: Arc<dyn fitz_core::runtime::clock::Clock>,
    #[cfg(test)]
    next_session_id: std::sync::atomic::AtomicU64,
    sequencing_guards: resource_guards::ResourceGuards,
    family_sequence_guards: Arc<Mutex<HashMap<u64, SequenceGuard>>>,
    global_completion_states: Arc<Mutex<HashMap<u64, GlobalCompletionStateHandle>>>,
    recovered_global_families: Arc<Mutex<HashSet<u64>>>,
    pending_global_reservations: PendingGlobalReservations,
    traced_realms: trace_contexts::TracedRealms,
    maintenance_queues: Mutex<HashMap<u64, maintenance_queue::MaintenanceQueueState>>,
    maintenance_metrics: fitz_core::observability::metrics::MetricsCollector,
    #[cfg(test)]
    fail_next_promotion_frontier_commit: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    delay_next_promotion_frontier_commit_ms: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    fence_next_promotion_frontier_commit: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    conflict_next_promotion_frontier_commit: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    promotion_frontier_commits: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    area_checkpoint_writes: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    realm_checkpoint_writes: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    fail_next_writer_epoch_recheck: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    fence_next_global_reservation: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    maintenance_failure_stage: std::sync::atomic::AtomicU8,
    #[cfg(test)]
    maintenance_full_scans: std::sync::atomic::AtomicUsize,
}

pub struct StreamDomainStorage {
    engine: fitz_storage::storage::FitzStorageEngine,
}

impl StreamDomainStorage {
    pub(crate) fn into_store(
        self,
        layout: StreamStorageLayout,
        sync: fitz_storage::domains::WritePolicy,
        buffered: fitz_storage::domains::WritePolicy,
        max_message_bytes: usize,
    ) -> Arc<StreamStore> {
        let cloud = sync.is_cloud() || buffered.is_cloud();
        Arc::new(
            StreamStore::with_storage_layout(self.engine, layout)
                .with_write_policies(
                    fitz_storage::domains::CommitPersistence::Sync.storage_policy(cloud),
                    fitz_storage::domains::CommitPersistence::Buffered.storage_policy(cloud),
                )
                .with_max_message_bytes(max_message_bytes),
        )
    }
}

impl From<Arc<cntryl_midge::Engine>> for StreamDomainStorage {
    fn from(engine: Arc<cntryl_midge::Engine>) -> Self {
        Self {
            engine: fitz_storage::storage::FitzStorageEngine::new(engine),
        }
    }
}

impl From<fitz_storage::storage::FitzStorageEngine> for StreamDomainStorage {
    fn from(engine: fitz_storage::storage::FitzStorageEngine) -> Self {
        Self { engine }
    }
}

#[allow(clippy::struct_field_names)]
#[derive(Clone, Copy)]
struct ReadCursorState {
    last_resource_offset: u64,
    last_area_offset: Option<u64>,
    last_realm_offset: Option<u64>,
    last_global_offset: Option<u64>,
}

struct ReadPageState<'a> {
    from_offset: u64,
    limit: usize,
    max_bytes_limit: usize,
    response_payload_limit: usize,
    watermark: Option<u64>,
    filter: Option<ReadPredicate<'a>>,
    cursor: &'a mut ReadCursorState,
    total_bytes: &'a mut usize,
    items: &'a mut Vec<StreamReadItem>,
    has_more: &'a mut bool,
}

fn update_resource_cursor(
    state: &mut ReadCursorState,
    resource_offset: u64,
    page_record: &CompactResourcePageRecord,
) {
    state.last_resource_offset = resource_offset;
    state.last_area_offset = Some(page_record.area_offset);
    state.last_realm_offset = Some(page_record.realm_offset);
}

fn update_area_cursor(
    state: &mut ReadCursorState,
    area_offset: u64,
    page_record: &CompactAreaPageRecord,
) {
    state.last_resource_offset = page_record.resource_offset;
    state.last_area_offset = Some(area_offset);
    state.last_realm_offset = None;
}

fn update_realm_cursor(
    state: &mut ReadCursorState,
    realm_offset: u64,
    page_record: &CompactRealmPageRecord,
) {
    state.last_resource_offset = page_record.resource_offset;
    state.last_area_offset = Some(page_record.area_offset);
    state.last_realm_offset = Some(realm_offset);
}

fn family_to_storage_partition(family: u64) -> u32 {
    u32::try_from(family).unwrap_or(u32::MAX)
}

fn read_limit_to_usize(limit: u64) -> usize {
    usize::try_from(limit)
        .unwrap_or(usize::MAX)
        .min(crate::domain::MAX_READ_ITEMS)
}

fn usize_to_u64_saturating(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

fn record_is_expired(expires_at: Option<u64>, now_epoch_ms: u64) -> bool {
    expires_at.is_some_and(|deadline| deadline <= now_epoch_ms)
}

const PAYLOAD_LOCATOR_MARKER: [u8; 3] = [0, 0xD4, 0x4C];
const PAYLOAD_BLOB_REF_MARKER: [u8; 3] = [0, 0xD4, 0xB0];
const PAYLOAD_BLOB_VALUE_MARKER: [u8; 3] = [0, 0xD4, 0xB1];
const INLINE_PAYLOAD_LIMIT: usize = 16 * 1024;

fn encode_payload_locator(global_offset: u64, parent_fragment_start: u64) -> Bytes {
    let mut bytes = Vec::with_capacity(19);
    bytes.extend_from_slice(&PAYLOAD_LOCATOR_MARKER);
    bytes.extend_from_slice(&global_offset.to_le_bytes());
    bytes.extend_from_slice(&parent_fragment_start.to_le_bytes());
    Bytes::from(bytes)
}

fn decode_payload_locator(bytes: &[u8]) -> Result<Option<(u64, u64)>, String> {
    if !bytes.starts_with(&PAYLOAD_LOCATOR_MARKER) {
        return Ok(None);
    }
    if bytes.len() != 19 {
        return Err("ERR_STREAM_CORRUPT_LOCATOR: invalid payload locator length".to_string());
    }
    let global_offset = u64::from_le_bytes(
        bytes[3..11]
            .try_into()
            .map_err(|_| "ERR_STREAM_CORRUPT_LOCATOR: invalid global offset".to_string())?,
    );
    let parent_fragment_start = u64::from_le_bytes(
        bytes[11..19]
            .try_into()
            .map_err(|_| "ERR_STREAM_CORRUPT_LOCATOR: invalid parent offset".to_string())?,
    );
    Ok(Some((global_offset, parent_fragment_start)))
}

fn payload_checksum(body: &[u8], metadata: Option<&Bytes>) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    digest.update((body.len() as u64).to_le_bytes());
    digest.update(body);
    match metadata {
        Some(metadata) => {
            digest.update([1]);
            digest.update((metadata.len() as u64).to_le_bytes());
            digest.update(metadata);
        }
        None => digest.update([0]),
    }
    digest.finalize().into()
}

fn encode_payload_blob_ref(global_offset: u64, checksum: [u8; 32]) -> Bytes {
    let mut bytes = Vec::with_capacity(43);
    bytes.extend_from_slice(&PAYLOAD_BLOB_REF_MARKER);
    bytes.extend_from_slice(&global_offset.to_le_bytes());
    bytes.extend_from_slice(&checksum);
    Bytes::from(bytes)
}

fn decode_payload_blob_ref(bytes: &[u8]) -> Result<Option<(u64, [u8; 32])>, String> {
    if !bytes.starts_with(&PAYLOAD_BLOB_REF_MARKER) {
        return Ok(None);
    }
    if bytes.len() != 43 {
        return Err("ERR_STREAM_CORRUPT_BLOB: invalid blob reference length".to_string());
    }
    let global_offset = u64::from_le_bytes(
        bytes[3..11]
            .try_into()
            .map_err(|_| "ERR_STREAM_CORRUPT_BLOB: invalid blob offset".to_string())?,
    );
    let checksum = bytes[11..43]
        .try_into()
        .map_err(|_| "ERR_STREAM_CORRUPT_BLOB: invalid blob checksum".to_string())?;
    Ok(Some((global_offset, checksum)))
}

fn encode_payload_blob(
    body: &Bytes,
    metadata: Option<&Bytes>,
    checksum: [u8; 32],
) -> Result<Vec<u8>, String> {
    let body_len = u32::try_from(body.len())
        .map_err(|_| "ERR_STREAM_PAYLOAD_TOO_LARGE: body exceeds blob format".to_string())?;
    let metadata_len = metadata
        .map(|value| {
            u32::try_from(value.len()).map_err(|_| {
                "ERR_STREAM_PAYLOAD_TOO_LARGE: metadata exceeds blob format".to_string()
            })
        })
        .transpose()?
        .unwrap_or(u32::MAX);
    let mut bytes =
        Vec::with_capacity(3 + 32 + 4 + 4 + body.len() + metadata.map_or(0, Bytes::len));
    bytes.extend_from_slice(&PAYLOAD_BLOB_VALUE_MARKER);
    bytes.extend_from_slice(&checksum);
    bytes.extend_from_slice(&body_len.to_le_bytes());
    bytes.extend_from_slice(&metadata_len.to_le_bytes());
    bytes.extend_from_slice(body);
    if let Some(metadata) = metadata {
        bytes.extend_from_slice(metadata);
    }
    Ok(bytes)
}

fn decode_payload_blob(bytes: &[u8]) -> Result<(Bytes, Option<Bytes>, [u8; 32]), String> {
    if bytes.len() < 43 || !bytes.starts_with(&PAYLOAD_BLOB_VALUE_MARKER) {
        return Err("ERR_STREAM_CORRUPT_BLOB: invalid blob header".to_string());
    }
    let checksum: [u8; 32] = bytes[3..35]
        .try_into()
        .map_err(|_| "ERR_STREAM_CORRUPT_BLOB: invalid checksum".to_string())?;
    let body_len = u32::from_le_bytes(bytes[35..39].try_into().unwrap()) as usize;
    let metadata_raw = u32::from_le_bytes(bytes[39..43].try_into().unwrap());
    let metadata_len = (metadata_raw != u32::MAX).then_some(metadata_raw as usize);
    let expected = 43usize
        .checked_add(body_len)
        .and_then(|value| value.checked_add(metadata_len.unwrap_or(0)))
        .ok_or_else(|| "ERR_STREAM_CORRUPT_BLOB: length overflow".to_string())?;
    if bytes.len() != expected {
        return Err("ERR_STREAM_CORRUPT_BLOB: invalid payload length".to_string());
    }
    let body = Bytes::copy_from_slice(&bytes[43..43 + body_len]);
    let metadata = metadata_len
        .map(|length| Bytes::copy_from_slice(&bytes[43 + body_len..43 + body_len + length]));
    if payload_checksum(&body, metadata.as_ref()) != checksum {
        return Err("ERR_STREAM_CORRUPT_BLOB: checksum mismatch".to_string());
    }
    Ok((body, metadata, checksum))
}

impl ReadCursorState {
    fn into_cursor(self, has_more: bool) -> super::protocol::ReadCursor {
        super::protocol::ReadCursor {
            last_resource_offset: self.last_resource_offset,
            last_area_offset: self.last_area_offset,
            last_realm_offset: self.last_realm_offset,
            last_global_offset: self.last_global_offset,
            has_more,
            cursor_fingerprint: None,
            captured_watermark: None,
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn collect_filtered_read_page_items<
    R,
    I,
    FSkipRecord,
    FLoadDiscriminator,
    FHydrateAndMeasure,
    FUpdateCursor,
    FFilteredItem,
    FEventItem,
>(
    records: I,
    state: &mut ReadPageState<'_>,
    mut skip_record: FSkipRecord,
    mut load_discriminator: FLoadDiscriminator,
    mut hydrate_and_measure: FHydrateAndMeasure,
    mut update_cursor: FUpdateCursor,
    mut filtered_item: FFilteredItem,
    mut event_item: FEventItem,
) -> Result<bool, String>
where
    I: IntoIterator<Item = (u64, R)>,
    FSkipRecord: FnMut(u64, &R) -> Result<bool, String>,
    FLoadDiscriminator: FnMut(u64, &R) -> Result<Option<String>, String>,
    // Hydrates an examined record and returns its wire cost, including
    // validation when the record becomes a filter-excluded marker. Returns
    // nothing when the page has loaded enough payloads.
    FHydrateAndMeasure: FnMut(&mut R, bool, ReadRoom) -> Result<Option<usize>, String>,
    FUpdateCursor: FnMut(&mut ReadCursorState, u64, &R),
    FFilteredItem: FnMut(u64, &R) -> StreamReadItem,
    FEventItem: FnMut(u64, R) -> StreamReadItem,
{
    let mut stop_scan = false;

    for (offset, mut record) in records {
        if offset < state.from_offset {
            continue;
        }

        if let Some(watermark) = state.watermark {
            if offset > watermark {
                stop_scan = true;
                break;
            }
        }

        if skip_record(offset, &record)? {
            update_cursor(state.cursor, offset, &record);
            continue;
        }

        if state.items.len() == state.limit {
            *state.has_more = true;
            return Ok(true);
        }

        let discriminator = if state.filter.is_some() {
            load_discriminator(offset, &record)?
        } else {
            None
        };

        // Charge the cost of the item this record will actually become: a
        // filter-excluded record is only ever a cheap `Filtered` marker, so
        // charging it the full `Event` cost would let a body the client never
        // receives stop the page - or, past the wire ceiling, fail a read
        // that had nothing oversized to deliver in the first place.
        let matches_filter =
            StreamStore::record_matches_filter(state.filter, discriminator.as_deref());
        // Offset, visibility, and item-limit checks precede payload hydration.
        // The byte budget needs the hydrated size of the next examined item.
        let room = ReadRoom {
            items: state.limit - state.items.len(),
            bytes: state.max_bytes_limit.saturating_sub(*state.total_bytes),
        };
        let Some(item_bytes) = hydrate_and_measure(&mut record, matches_filter, room)? else {
            *state.has_more = true;
            return Ok(true);
        };
        match charge_wire_budget(
            offset,
            item_bytes,
            *state.total_bytes,
            state.max_bytes_limit,
            stream_response_byte_ceiling(state.response_payload_limit),
        )? {
            WireBudgetDecision::Stop => {
                *state.has_more = true;
                return Ok(true);
            }
            WireBudgetDecision::Include => {}
        }

        update_cursor(state.cursor, offset, &record);
        *state.total_bytes = state.total_bytes.saturating_add(item_bytes);
        let item = if matches_filter {
            event_item(offset, record)
        } else {
            filtered_item(offset, &record)
        };
        state.items.push(item);
    }

    Ok(stop_scan)
}

mod commits_and_sessions;
mod compact_page_writes;
mod config_and_layout;
mod drop_mutation;
mod drop_scope;
use drop_scope::record_is_dropped;
pub(crate) use drop_scope::DropFence;
mod drop_reclamation;
mod global_allocation;
mod group_commit;
pub(crate) use group_commit::GroupCommitItem;
mod global_recovery;
mod inventory;
mod snapshot_read;
pub use inventory::{
    StreamCatalogPage, StreamCatalogPosition, StreamInventoryEntry, StreamInventoryPage,
    StreamInventoryScope,
};
#[cfg(test)]
pub(in crate::domain) mod late_writes;
mod maintenance;
mod maintenance_queue;
mod visibility;
pub(in crate::domain) mod write_admission;
#[cfg(test)]
pub(super) use maintenance::MaintenanceFailureStage;
pub(crate) use maintenance::StreamMaintenanceKind;
pub use maintenance::StreamMaintenanceResult;
mod ordered_reads;
mod payload_read_ahead;
use payload_read_ahead::ReadRoom;
mod read_support;
mod reads;
mod resource_guards;
mod sequence_and_filters;
mod trace_contexts;
pub(crate) use trace_contexts::EventTraceContext;
mod watermarks_and_metadata;

#[cfg(test)]
mod tests;

/// Advisory rows written with a strict cloud transaction. Only the final
/// member of each scope publishes that scope's step.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ScopeCheckpoints {
    pub area: Option<(u64, u64)>,
    pub realm: Option<(u64, u64)>,
}
