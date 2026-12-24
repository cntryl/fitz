//! Buckets that wait for compaction, and how they are found.
//!
//! The queue holds bucket names only, and never more than a fixed number. A
//! commit names a bucket once it can hold more fragments than the threshold.
//! Compacting a realm or global page names its posting buckets, because that
//! page lists every record they index. Discovery reads the family in bounded
//! parts and finds the rest: buckets from before a restart, and buckets that
//! did not fit in the queue.

use super::compact_page_writes::PromotionFrontierBatchWritePlan;
use super::maintenance::{compactable_plane, FRAGMENT_COMPACTION_THRESHOLD};
use super::{
    encode_compact_area_page_key, encode_compact_global_page_key, encode_compact_resource_page_key,
    encode_compressed_compact_realm_page_key, family_to_storage_partition,
    CommitPromotionFrontierBatchParams, StreamStore, GLOBAL_PAGE_RECORD_LIMIT,
};
use fitz_storage::storage::domain_scan::{visit_domain_marker_rows_from, ScanBudget};
use std::collections::BTreeSet;

/// Buckets one family may keep waiting.
pub(super) const MAX_QUEUED_BUCKETS: usize = 4_096;
/// Discovery waits while this many are queued, so it leaves room for commits.
const MAX_QUEUED_BUCKETS_FOR_DISCOVERY: usize = MAX_QUEUED_BUCKETS / 2;
/// What one slice may read to find buckets. The rest of the slice's bytes stay
/// available for the bucket that it compacts.
pub(super) const DISCOVERY_BUDGET: ScanBudget = ScanBudget {
    rows: 1_024,
    bytes: 1024 * 1024,
};

#[derive(Default)]
pub(super) struct MaintenanceQueueState {
    /// Discovery has read the whole family since a bucket last did not fit.
    pub(super) initialized: bool,
    discovery: DiscoveryPosition,
    /// A bucket did not fit since the current discovery pass started.
    overflowed: bool,
    pub(super) prefer_regular: bool,
    last_group: Option<Vec<u8>>,
    pub(super) buckets: BTreeSet<Vec<u8>>,
    retry_buckets: BTreeSet<Vec<u8>>,
}

/// Where the next part of a discovery pass starts. A part can end inside a
/// bucket, so the position keeps the fragments counted for it so far.
#[derive(Clone, Default)]
struct DiscoveryPosition {
    next_key: Option<Vec<u8>>,
    bucket: Vec<u8>,
    fragments: usize,
}

impl MaintenanceQueueState {
    fn insert(&mut self, group_key: Vec<u8>) {
        if self.buckets.len() >= MAX_QUEUED_BUCKETS && !self.buckets.contains(&group_key) {
            // Its fragments stay readable. Another pass finds it again.
            self.overflowed = true;
            self.initialized = false;
            return;
        }
        self.buckets.insert(group_key);
    }
}

/// Whether a commit of these offsets can leave its first bucket with more
/// fragments than the threshold. Later buckets of the commit hold one fragment.
///
/// Every fragment holds at least one offset, so the offsets below `first` limit
/// how many there are. Checking once per threshold of offsets, and when the
/// bucket is full, keeps the bucket near the threshold without queuing it for
/// every commit.
fn may_need_compaction(first: u64, last: u64) -> bool {
    let threshold = FRAGMENT_COMPACTION_THRESHOLD as u64;
    let before = first % GLOBAL_PAGE_RECORD_LIMIT;
    if before < threshold {
        return false;
    }
    let filled = before.saturating_add(last - first);
    filled >= GLOBAL_PAGE_RECORD_LIMIT - 1 || filled / threshold > (before - 1) / threshold
}

#[cfg(test)]
impl StreamStore {
    pub(in crate::domain) fn queued_maintenance_buckets_for_tests(&self, family: u64) -> usize {
        self.maintenance_queues
            .lock()
            .get(&family)
            .map_or(0, |queue| queue.buckets.len())
    }

    /// Fragments in each bucket of the family, by bucket name.
    pub(in crate::domain) fn fragments_by_bucket_for_tests(
        &self,
        family: u64,
    ) -> std::collections::BTreeMap<Vec<u8>, usize> {
        let mut buckets = std::collections::BTreeMap::new();
        let txn = self
            .db
            .begin_tx(
                family_to_storage_partition(family),
                cntryl_midge::TransactionMode::ReadOnly,
            )
            .expect("begin Stream fragment scan");
        fitz_storage::storage::domain_scan::visit_domain_marker_rows(
            &txn,
            fitz_storage::utils::storage_key::DomainKeyspace::Stream,
            |marker| compactable_plane(marker).is_some(),
            "scan Stream fragments failed",
            |key, _| {
                let plane = crate::domain::storage::stream_key_suffix(key).first();
                if plane.copied().and_then(compactable_plane).is_some() {
                    *buckets.entry(key[..key.len() - 16].to_vec()).or_default() += 1;
                }
                Ok(())
            },
        )
        .expect("scan Stream fragments");
        buckets
    }
}

impl StreamStore {
    pub(crate) fn has_pending_maintenance(&self, family: u64) -> bool {
        self.has_pending_drop_reclamation(family)
            || self
                .maintenance_queues
                .lock()
                .get(&family)
                .is_none_or(|queue| !queue.initialized || !queue.buckets.is_empty())
    }

    pub(super) fn queue_committed_maintenance_buckets(
        &self,
        params: &CommitPromotionFrontierBatchParams<'_>,
        plan: &PromotionFrontierBatchWritePlan,
    ) {
        let (realm, area) = (params.realm, params.area);
        let first = params.first_resource_offset;
        if may_need_compaction(first, plan.last_resource_offset) {
            let key = encode_compact_resource_page_key(realm, area, params.resource, first);
            self.queue_maintenance_key(params.family, &key);
        }
        let first = params.first_area_offset;
        if may_need_compaction(first, plan.last_area_offset) {
            let key = encode_compact_area_page_key(realm, area, first);
            self.queue_maintenance_key(params.family, &key);
        }
        let first = params.first_realm_offset;
        if may_need_compaction(first, plan.last_realm_offset) {
            let key = encode_compressed_compact_realm_page_key(realm, first);
            self.queue_maintenance_key(params.family, &key);
        }
        let first = params.global.first_offset;
        if may_need_compaction(first, plan.last_global_offset) {
            self.queue_maintenance_key(params.family, &encode_compact_global_page_key(first));
        }
    }

    pub(super) fn queue_maintenance_key(&self, family: u64, fragment_key: &[u8]) {
        if fragment_key.len() >= 16 {
            self.maintenance_queues
                .lock()
                .entry(family)
                .or_default()
                .insert(fragment_key[..fragment_key.len() - 16].to_vec());
        }
    }

    /// Take the next waiting bucket, and whether an earlier attempt failed.
    pub(super) fn next_maintenance_group(&self, family: u64) -> Option<(Vec<u8>, bool)> {
        let mut queues = self.maintenance_queues.lock();
        let queue = queues.entry(family).or_default();
        let group_key = queue
            .last_group
            .as_ref()
            .and_then(|last| {
                queue
                    .buckets
                    .range::<Vec<u8>, _>((
                        std::ops::Bound::Excluded(last),
                        std::ops::Bound::Unbounded,
                    ))
                    .next()
            })
            .or_else(|| queue.buckets.first())
            .cloned()?;
        queue.buckets.remove(&group_key);
        // Advance before attempting compaction so a malformed
        // group cannot win every retry ahead of healthy work.
        queue.last_group = Some(group_key.clone());
        let is_retry = queue.retry_buckets.contains(&group_key);
        Some((group_key, is_retry))
    }

    pub(super) fn requeue_maintenance_group(&self, family: u64, group_key: Vec<u8>, failed: bool) {
        let mut queues = self.maintenance_queues.lock();
        let queue = queues.entry(family).or_default();
        // The bucket was just taken from the queue, so its place is still free.
        queue.buckets.insert(group_key.clone());
        if failed {
            queue.retry_buckets.insert(group_key);
        }
    }

    pub(super) fn clear_maintenance_retry(&self, family: u64, group_key: &[u8]) {
        if let Some(queue) = self.maintenance_queues.lock().get_mut(&family) {
            queue.retry_buckets.remove(group_key);
        }
    }

    /// Read the next part of the family and queue the buckets that hold more
    /// fragments than the threshold. Returns the rows and bytes it read.
    pub(super) fn discover_maintenance_groups(
        &self,
        family: u64,
    ) -> Result<(usize, usize), String> {
        let mut position = {
            let mut queues = self.maintenance_queues.lock();
            let queue = queues.entry(family).or_default();
            if queue.initialized || queue.buckets.len() >= MAX_QUEUED_BUCKETS_FOR_DISCOVERY {
                return Ok((0, 0));
            }
            if queue.discovery.next_key.is_none() {
                queue.overflowed = false;
                #[cfg(test)]
                self.maintenance_full_scans
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            queue.discovery.clone()
        };
        let txn = self
            .db
            .begin_tx(
                family_to_storage_partition(family),
                cntryl_midge::TransactionMode::ReadOnly,
            )
            .map_err(|error| format!("begin Stream maintenance scan failed: {error:?}"))?;
        let mut found = Vec::new();
        let (mut rows, mut bytes) = (0, 0);
        let next_key = visit_domain_marker_rows_from(
            &txn,
            fitz_storage::utils::storage_key::DomainKeyspace::Stream,
            |marker| compactable_plane(marker).is_some(),
            "scan Stream maintenance rows failed",
            position.next_key.take(),
            DISCOVERY_BUDGET,
            |key, value| {
                rows += 1;
                bytes += key.len() + value.len();
                let suffix = crate::domain::storage::stream_key_suffix(key);
                if suffix
                    .first()
                    .copied()
                    .and_then(compactable_plane)
                    .is_none()
                {
                    return Ok(());
                }
                if key.len() < 24 {
                    return Err(
                        "ERR_STREAM_CORRUPT_FRAGMENT: compactable key too short".to_string()
                    );
                }
                let group_key = &key[..key.len() - 16];
                if position.bucket == group_key {
                    position.fragments += 1;
                } else {
                    position.bucket = group_key.to_vec();
                    position.fragments = 1;
                }
                if position.fragments == FRAGMENT_COMPACTION_THRESHOLD + 1 {
                    found.push(position.bucket.clone());
                }
                Ok(())
            },
        )?;
        position.next_key = next_key;
        let mut queues = self.maintenance_queues.lock();
        let queue = queues.entry(family).or_default();
        for group_key in found {
            queue.insert(group_key);
        }
        if position.next_key.is_some() {
            queue.discovery = position;
        } else {
            // Read the family again if a bucket did not fit in the meantime.
            queue.discovery = DiscoveryPosition::default();
            queue.initialized = !queue.overflowed;
        }
        Ok((rows, bytes))
    }
}
