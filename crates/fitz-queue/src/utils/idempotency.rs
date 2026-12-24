//! Idempotency classification and deduplication support

use std::fmt;
use std::sync::Arc;

/// Idempotency classification of an operation
///
/// Classification shared by the per-domain client specs under `docs/clients/spec/`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Idempotency {
    /// Safe to retry unconditionally (read-only or state-neutral).
    /// Examples: GET, SCAN, READ, LAST, QUERY.
    Idempotent,
    /// Unsafe to retry (modifies state, has side effects).
    /// Examples: PUT, INSERT, DELETE, APPEND, BEGIN, COMMIT, PUBLISH, ENQUEUE.
    NonIdempotent,
    /// Safe to retry only with server-side deduplication.
    /// Examples: COMPLETE, REQUEST.
    ContextDependent { dedup_key: &'static str },
}

impl Idempotency {
    /// Returns the deduplication key description if context-dependent
    #[must_use]
    pub fn dedup_key(&self) -> Option<&'static str> {
        if let Self::ContextDependent { dedup_key } = self {
            Some(dedup_key)
        } else {
            None
        }
    }
}

impl fmt::Display for Idempotency {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Idempotent => write!(f, "Idempotent"),
            Self::NonIdempotent => write!(f, "Non-Idempotent"),
            Self::ContextDependent { dedup_key } => write!(f, "Context-Dependent ({dedup_key})"),
        }
    }
}

/// Fitz domains for classification
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Domain {
    Kv,
    Stream,
    Notice,
    Queue,
    Lease,
    Rpc,
    Schedule,
}

use dashmap::DashMap;
use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};
use uuid::Uuid;

/// Unique identifier for a context-dependent operation that requires deduplication
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum DedupIdentifier {
    /// Queue COMPLETE: (family, area, resource, `owner_session_id`, `message_id`, token)
    QueueComplete {
        family: u64,
        area: String,
        resource: String,
        owner_session_id: u64,
        message_id: u64,
        token: u64,
    },
    /// Queue NACK: first successful relinquishment wins for this reservation.
    QueueNack {
        family: u64,
        area: String,
        resource: String,
        owner_session_id: u64,
        message_id: u64,
        token: u64,
    },
    /// RPC REQUEST: `correlation_id` (`Uuid`)
    RpcRequest(Uuid),
}

/// Composite key for deduplication ensuring realm and domain isolation
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DedupKey {
    pub realm: String,
    pub domain: Domain,
    pub identifier: DedupIdentifier,
}

/// Cached result of a previously processed context-dependent operation
#[derive(Debug, Clone)]
pub struct DedupRecord {
    pub response_payload: Vec<u8>,
    pub expires_at: Instant,
}

/// Answers kept for each route family. Clients cause these records, so their
/// number needs a limit. The oldest ones make room for new ones.
pub const MAX_DEDUP_RECORDS_PER_FAMILY: usize = 65_536;

/// Store for tracking and deduplicating context-dependent operations
///
/// Implements expiration with realm-isolated tracking for context-dependent operations.
pub struct DedupStore {
    families: DashMap<u64, FamilyRecords>,
    default_ttl: Duration,
}

/// The records of one route family. All live equally long, so the order in
/// which they were stored is also the order in which they expire.
#[derive(Default)]
struct FamilyRecords {
    records: HashMap<Arc<DedupKey>, DedupRecord>,
    order: VecDeque<(Instant, Arc<DedupKey>)>,
}

impl FamilyRecords {
    fn remove_oldest(&mut self) {
        let Some((expires_at, key)) = self.order.pop_front() else {
            return;
        };
        // A key that was stored again has a later entry.
        if self
            .records
            .get(&key)
            .is_some_and(|record| record.expires_at == expires_at)
        {
            self.records.remove(&key);
        }
    }

    fn remove_expired(&mut self, now: Instant) {
        while self
            .order
            .front()
            .is_some_and(|(expires_at, _)| *expires_at <= now)
        {
            self.remove_oldest();
        }
    }
}

impl DedupKey {
    fn family(&self) -> u64 {
        match self.identifier {
            DedupIdentifier::QueueComplete { family, .. }
            | DedupIdentifier::QueueNack { family, .. } => family,
            DedupIdentifier::RpcRequest(_) => 0,
        }
    }
}

impl DedupStore {
    /// Create a new deduplication store with the specified default TTL
    #[must_use]
    pub fn new(default_ttl: Duration) -> Self {
        Self {
            families: DashMap::new(),
            default_ttl,
        }
    }

    /// Check if an operation has already been processed and return its cached result
    #[must_use]
    pub fn get(&self, key: &DedupKey) -> Option<Vec<u8>> {
        self.families
            .get(&key.family())?
            .records
            .get(key)
            .filter(|record| record.expires_at > Instant::now())
            .map(|record| record.response_payload.clone())
    }

    /// Record the result of a context-dependent operation
    pub fn record(&self, key: DedupKey, response_payload: Vec<u8>) {
        let mut family = self.families.entry(key.family()).or_default();
        let key = Arc::new(key);
        let expires_at = Instant::now() + self.default_ttl;
        family.order.push_back((expires_at, key.clone()));
        family.records.insert(
            key,
            DedupRecord {
                response_payload,
                expires_at,
            },
        );
        while family.order.len() > MAX_DEDUP_RECORDS_PER_FAMILY {
            family.remove_oldest();
        }
    }

    /// Remove the expired records of every family
    pub fn cleanup(&self) {
        let now = Instant::now();
        for mut family in self.families.iter_mut() {
            family.remove_expired(now);
        }
    }

    /// Remove the expired records of one route family
    pub fn cleanup_family(&self, family: u64) {
        if let Some(mut family) = self.families.get_mut(&family) {
            family.remove_expired(Instant::now());
        }
    }

    /// Get current count of active deduplication records
    #[must_use]
    pub fn len(&self) -> usize {
        self.families
            .iter()
            .map(|family| family.records.len())
            .sum()
    }

    /// Check if deduplication store is empty
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Create a fresh deduplication store using the default queue/RPC retry TTL.
#[must_use]
pub fn default_dedup_store() -> Arc<DedupStore> {
    Arc::new(DedupStore::new(Duration::from_mins(5)))
}

/// Classify an operation by domain and message type ID
#[must_use]
pub fn classify(domain: Domain, msg_type: u16) -> Idempotency {
    match domain {
        Domain::Kv => classify_kv(msg_type),
        Domain::Stream => classify_stream(msg_type),
        Domain::Notice => classify_notice(msg_type),
        Domain::Queue => classify_queue(msg_type),
        Domain::Lease => classify_lease(msg_type),
        Domain::Rpc => classify_rpc(msg_type),
        Domain::Schedule => classify_schedule(msg_type),
    }
}

fn classify_kv(msg_type: u16) -> Idempotency {
    match msg_type {
        // GET, SCAN are idempotent
        103 | 108 => Idempotency::Idempotent,
        // All other KV operations are non-idempotent.
        _ => Idempotency::NonIdempotent, // Default to safe
    }
}

fn classify_stream(msg_type: u16) -> Idempotency {
    match msg_type {
        // READ, LAST, GET_METADATA are idempotent
        604..=606 => Idempotency::Idempotent,
        _ => Idempotency::NonIdempotent,
    }
}

fn classify_notice(msg_type: u16) -> Idempotency {
    let _ = msg_type;
    Idempotency::NonIdempotent
}

fn classify_queue(msg_type: u16) -> Idempotency {
    match msg_type {
        // COMPLETE and NACK are scoped to a single reservation token.
        204 | 210 => Idempotency::ContextDependent {
            dedup_key: "message_id+token",
        },
        // All other queue operations are non-idempotent.
        _ => Idempotency::NonIdempotent,
    }
}

fn classify_lease(msg_type: u16) -> Idempotency {
    match msg_type {
        // QUERY is idempotent
        403 => Idempotency::Idempotent,
        // All other lease operations are non-idempotent.
        _ => Idempotency::NonIdempotent,
    }
}

fn classify_rpc(msg_type: u16) -> Idempotency {
    let _ = msg_type;
    // RPC operations are process-local and must not imply durable replay or deduplication.
    Idempotency::NonIdempotent
}

fn classify_schedule(msg_type: u16) -> Idempotency {
    match msg_type {
        // LIST is idempotent
        702 => Idempotency::Idempotent,
        // All other schedule operations are non-idempotent.
        _ => Idempotency::NonIdempotent,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn complete(family: u64, message_id: u64) -> DedupKey {
        DedupKey {
            realm: "acme".to_string(),
            domain: Domain::Queue,
            identifier: DedupIdentifier::QueueComplete {
                family,
                area: "jobs".to_string(),
                resource: "emails".to_string(),
                owner_session_id: 7,
                message_id,
                token: 1,
            },
        }
    }

    #[test]
    fn should_keep_only_the_newest_answers_given_more_than_the_family_limit() {
        // Arrange
        let store = DedupStore::new(Duration::from_mins(5));
        let limit = MAX_DEDUP_RECORDS_PER_FAMILY as u64;
        store.record(complete(2, 0), vec![2]);

        // Act
        for message_id in 0..limit + 10 {
            store.record(complete(1, message_id), vec![1]);
        }

        // Assert
        assert_eq!(store.len(), MAX_DEDUP_RECORDS_PER_FAMILY + 1);
        assert_eq!(store.get(&complete(1, 9)), None);
        assert_eq!(store.get(&complete(1, 10)), Some(vec![1]));
        assert_eq!(store.get(&complete(1, limit + 9)), Some(vec![1]));
        assert_eq!(store.get(&complete(2, 0)), Some(vec![2]));
    }

    #[test]
    fn should_keep_an_answer_that_was_stored_again_when_its_first_entry_expires() {
        // Arrange
        let store = DedupStore::new(Duration::from_millis(400));
        store.record(complete(1, 5), vec![1]);
        std::thread::sleep(Duration::from_millis(250));
        store.record(complete(1, 5), vec![2]);
        std::thread::sleep(Duration::from_millis(200));

        // Act
        store.cleanup_family(1);

        // Assert
        assert_eq!(store.len(), 1);
    }
}
