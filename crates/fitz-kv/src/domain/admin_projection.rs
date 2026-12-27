//! Live KV transaction and latency projection for the admin read model.

use crate::control::admin::{
    AdminReadModel, KvLatencySnapshot, KvTransaction, KvTransactionActivity, KvTransactionKey,
};
use crate::domain::TxMode;
use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};
#[cfg(test)]
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use super::sink::KvResourceLockKey;

const KV_LATENCY_SAMPLE_LIMIT: usize = 256;
/// Bound retained telemetry; new resource keys evict the oldest insertion.
/// Churn may therefore leave a resource without a latency snapshot.
pub(super) const KV_LATENCY_RESOURCE_LIMIT: usize = 128;

#[allow(clippy::cast_precision_loss)]
fn usize_to_f64(value: usize) -> f64 {
    value as f64
}

#[derive(Default)]
struct KvRollingLatency {
    samples: VecDeque<f64>,
}

impl KvRollingLatency {
    fn record(&mut self, latency_ms: f64) {
        if self.samples.len() >= KV_LATENCY_SAMPLE_LIMIT {
            self.samples.pop_front();
        }
        self.samples.push_back(latency_ms);
    }

    fn snapshot(&self) -> KvLatencySnapshot {
        if self.samples.is_empty() {
            return KvLatencySnapshot::default();
        }

        let mut samples = self.samples.iter().copied().collect::<Vec<_>>();
        samples.sort_by(f64::total_cmp);
        let sum = samples.iter().sum::<f64>();
        // Nearest-rank p95 is one-based: ceil(n * 0.95), converted back to a
        // zero-based index after saturating arithmetic keeps small samples safe.
        let p95_index = samples
            .len()
            .saturating_mul(95)
            .saturating_add(99)
            .saturating_div(100)
            .saturating_sub(1);

        KvLatencySnapshot {
            avg_ms: sum / usize_to_f64(samples.len()),
            p95_ms: samples[p95_index],
        }
    }
}

#[derive(Default)]
struct KvResourceLatency {
    reads: KvRollingLatency,
    writes: KvRollingLatency,
}

#[derive(Default)]
struct KvLatencyState {
    resources: HashMap<KvResourceLockKey, KvResourceLatency>,
    insertion_order: VecDeque<KvResourceLockKey>,
}

impl KvLatencyState {
    fn record(&mut self, key: &KvResourceLockKey, latency_ms: f64, is_read: bool) {
        if let Some(resource) = self.resources.get_mut(key) {
            Self::record_latency(resource, latency_ms, is_read);
            return;
        }

        if self.resources.len() >= KV_LATENCY_RESOURCE_LIMIT {
            if let Some(oldest) = self.insertion_order.pop_front() {
                self.resources.remove(&oldest);
            }
        }
        self.insertion_order.push_back(key.clone());
        let resource = self.resources.entry(key.clone()).or_default();
        Self::record_latency(resource, latency_ms, is_read);
    }

    fn record_latency(resource: &mut KvResourceLatency, latency_ms: f64, is_read: bool) {
        if is_read {
            resource.reads.record(latency_ms);
        } else {
            resource.writes.record(latency_ms);
        }
    }
}

/// Admin projection for the KV domain.
///
/// Applies live transaction changes incrementally and keeps admin state
/// synchronized in production by replaying runtime updates.
/// Projection failure must never affect domain correctness.
pub(crate) struct KvAdminProjection {
    pub(super) read_model: Arc<AdminReadModel>,
    #[cfg(test)]
    dirty: AtomicBool,
    latencies: Mutex<KvLatencyState>,
}

impl KvAdminProjection {
    #[must_use]
    pub(crate) fn new(read_model: Arc<AdminReadModel>) -> Self {
        Self {
            read_model,
            #[cfg(test)]
            dirty: AtomicBool::new(false),
            latencies: Mutex::new(KvLatencyState::default()),
        }
    }

    #[cfg(test)]
    pub(crate) fn mark_dirty(&self) {
        self.dirty.store(true, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn refresh_if_dirty<F>(&self, build_transactions: F)
    where
        F: FnOnce() -> Vec<KvTransaction>,
    {
        if self.dirty.swap(false, Ordering::AcqRel) {
            self.read_model
                .replace_kv_transactions(build_transactions());
        }
    }

    /// List a transaction that has just begun.
    pub(crate) fn publish_transaction(
        &self,
        key: KvTransactionKey,
        mode: TxMode,
        activity: Arc<KvTransactionActivity>,
    ) {
        let begun = KvTransaction::begun(&key, mode);
        self.read_model.publish_transaction(key, begun, activity);
    }

    pub(crate) fn withdraw_transaction(&self, key: &KvTransactionKey) {
        self.read_model.withdraw_transaction(key);
    }

    pub(crate) fn record_read_latency(&self, key: &KvResourceLockKey, latency_ms: f64) {
        self.latencies.lock().record(key, latency_ms, true);
    }

    pub(crate) fn record_write_latency(&self, key: &KvResourceLockKey, latency_ms: f64) {
        self.latencies.lock().record(key, latency_ms, false);
    }

    pub(crate) fn latency_snapshots(
        &self,
        key: &KvResourceLockKey,
    ) -> (KvLatencySnapshot, KvLatencySnapshot) {
        self.latencies
            .lock()
            .resources
            .get(key)
            .map_or_default(|latency| (latency.reads.snapshot(), latency.writes.snapshot()))
    }

    #[cfg(test)]
    pub(crate) fn latency_resource_count(&self) -> usize {
        self.latencies.lock().resources.len()
    }
}

#[cfg(test)]
#[path = "tests/admin_projection.rs"]
mod tests;
