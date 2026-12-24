//! Shared persisted format for per-resource KV inventory estimates.
//!
//! The actor write path in `actor/inventory_delta.rs` updates this metadata,
//! while `sink/admin/inventory.rs` reads and refreshes it for admin views.

const VALUE_VERSION: u8 = 1;
const VALUE_LEN: usize = 18;
const RECORD_COUNT_RANGE: std::ops::Range<usize> = 2..10;
const STORAGE_BYTES_RANGE: std::ops::Range<usize> = 10..18;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct KvInventoryEstimate {
    pub(super) estimated_record_count: u64,
    pub(super) estimated_storage_bytes: u64,
    pub(super) coverage: KvEstimateCoverage,
}

/// Which stored rows an estimate counts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum KvEstimateCoverage {
    /// Rows changed after the last count.
    Outdated = 0,
    /// Every row.
    Complete = 1,
    /// Only the first rows, because the resource has more than one count may
    /// read. Counting again cannot improve it while the rows stay the same.
    FirstRows = 2,
}

impl KvInventoryEstimate {
    /// An estimate for rows that nobody has counted yet.
    pub(super) const UNKNOWN: Self = Self {
        estimated_record_count: 0,
        estimated_storage_bytes: 0,
        coverage: KvEstimateCoverage::Outdated,
    };

    pub(super) const EMPTY: Self = Self {
        coverage: KvEstimateCoverage::Complete,
        ..Self::UNKNOWN
    };

    pub(super) fn is_complete(self) -> bool {
        self.coverage == KvEstimateCoverage::Complete
    }

    pub(super) fn outdated(self) -> Self {
        Self {
            coverage: KvEstimateCoverage::Outdated,
            ..self
        }
    }

    /// Whether counting the rows again can give a better estimate.
    pub(super) fn is_outdated(self) -> bool {
        self.coverage == KvEstimateCoverage::Outdated
    }
}

pub(crate) fn encode_estimate(estimate: KvInventoryEstimate) -> Vec<u8> {
    let mut out = Vec::with_capacity(VALUE_LEN);
    out.push(VALUE_VERSION);
    out.push(estimate.coverage as u8);
    out.extend_from_slice(&estimate.estimated_record_count.to_be_bytes());
    out.extend_from_slice(&estimate.estimated_storage_bytes.to_be_bytes());
    out
}

/// Decode one persisted inventory estimate.
///
/// The rows are authoritative and the estimate only describes them. One that
/// cannot be read therefore counts as outdated, and the next count replaces it.
pub(crate) fn decode_estimate(bytes: &[u8]) -> KvInventoryEstimate {
    try_decode_estimate(bytes).unwrap_or_else(|| {
        tracing::warn!(
            domain = "kv",
            length = bytes.len(),
            "KV inventory estimate is unreadable; the rows will be counted again"
        );
        KvInventoryEstimate::UNKNOWN
    })
}

fn try_decode_estimate(bytes: &[u8]) -> Option<KvInventoryEstimate> {
    if bytes.len() != VALUE_LEN || bytes[0] != VALUE_VERSION {
        return None;
    }
    let coverage = match bytes[1] {
        0 => KvEstimateCoverage::Outdated,
        1 => KvEstimateCoverage::Complete,
        2 => KvEstimateCoverage::FirstRows,
        _ => return None,
    };
    Some(KvInventoryEstimate {
        estimated_record_count: u64::from_be_bytes(bytes[RECORD_COUNT_RANGE].try_into().ok()?),
        estimated_storage_bytes: u64::from_be_bytes(bytes[STORAGE_BYTES_RANGE].try_into().ok()?),
        coverage,
    })
}
