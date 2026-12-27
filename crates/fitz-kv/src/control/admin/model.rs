use super::read_model::KvTransactionKey;
use crate::domain::TxMode;
use fitz_core::runtime::utc::rfc3339;
use serde::{Deserialize, Serialize};
use time::UtcDateTime;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KvTransaction {
    pub route_family: u64,
    pub tx_id: u64,
    pub realm: String,
    pub area: String,
    pub resource: String,
    pub mode: String,
    pub started_at: String,
    pub operations_count: usize,
    pub idle_seconds: u64,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct KvLatencySnapshot {
    pub avg_ms: f64,
    pub p95_ms: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KvResourceInventoryEntry {
    pub route_family: u64,
    pub realm: String,
    pub area: String,
    pub resource: String,
    pub estimated_record_count: u64,
    pub estimated_storage_bytes: u64,
    pub estimate_complete: bool,
    pub read_latency_avg_ms: f64,
    pub read_latency_p95_ms: f64,
    pub write_latency_avg_ms: f64,
    pub write_latency_p95_ms: f64,
    pub transactions_active: usize,
}

impl KvTransaction {
    /// The row of a transaction that has just begun. The mode names the owning
    /// session, which is how admin views link a transaction to its client.
    pub(crate) fn begun(key: &KvTransactionKey, mode: TxMode) -> Self {
        let (route_family, realm, area, resource) = key.resource.clone();
        let access = match mode {
            TxMode::ReadOnly => "readonly",
            TxMode::ReadWrite => "readwrite",
        };
        Self {
            route_family,
            tx_id: key.tx_id,
            realm,
            area,
            resource,
            mode: format!("session:{}:{access}", key.session_id),
            started_at: rfc3339(UtcDateTime::now()),
            operations_count: 0,
            idle_seconds: 0,
        }
    }

    /// Whether the transaction can write, and so holds its resource against
    /// other writers and DROP. Read-only transactions block nobody.
    #[must_use]
    pub fn is_read_write(&self) -> bool {
        self.mode.rsplit(':').next() == Some("readwrite")
    }

    /// A read-write transaction with fixed figures, for fixtures.
    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn snapshot(
        route_family: u64,
        tx_id: u64,
        session_id: u64,
        realm: &str,
        area: &str,
        resource: &str,
        started_at: &str,
    ) -> Self {
        let key = KvTransactionKey {
            resource: (
                route_family,
                realm.to_string(),
                area.to_string(),
                resource.to_string(),
            ),
            session_id,
            tx_id,
        };
        Self {
            started_at: started_at.to_string(),
            ..Self::begun(&key, TxMode::ReadWrite)
        }
    }
}
