//! Persisted queue validation and startup reconciliation.

use super::recovery_store::{QueueStore, QueueStoreError, QueueTransactionMode, STORAGE_WAIT};
use super::{
    storage_key, DomainKeyspace, Duration, HashMap, HashSet, Instant, QueueActor,
    QUEUE_KEY_FAMILY_BODY, QUEUE_KEY_FAMILY_DELAYED_INDEX, QUEUE_KEY_FAMILY_DLQ_INDEX,
    QUEUE_KEY_FAMILY_HEADER, QUEUE_KEY_FAMILY_INDEX_META, QUEUE_KEY_FAMILY_INFLIGHT_INDEX,
    QUEUE_KEY_FAMILY_META, QUEUE_KEY_FAMILY_READY_INDEX, QUEUE_KEY_FAMILY_TRACE_CONTEXT,
};

/// Cloud storage refuses a transaction above a sixteenth of its memory budget.
/// A delete counts there with twice its key and about 430 bytes, so a cleanup
/// transaction within these two limits needs 240 KiB.
pub(super) const MAX_CLEANUP_ROWS: usize = 256;
const MAX_CLEANUP_KEY_BYTES: usize = 64 * 1024;
/// Pause before a cleanup transaction that storage had no room for runs again.
const CLEANUP_RETRY_PAUSE: Duration = Duration::from_millis(10);

struct QueueValidationRow {
    key: Vec<u8>,
    queue_storage_prefix: Vec<u8>,
    message_id: u64,
    category: &'static str,
}

#[derive(Default)]
struct QueueValidationScan {
    required_bodies: HashMap<Vec<u8>, QueueValidationRow>,
    body_rows: HashMap<Vec<u8>, QueueValidationRow>,
    index_keys: HashMap<Vec<u8>, Vec<Vec<u8>>>,
    trace_contexts: Vec<TraceContextRow>,
}

struct TraceContextRow {
    key: Vec<u8>,
    body_key: Vec<u8>,
}

impl QueueValidationScan {
    /// Trace contexts without a complete message. An older broker leaves them
    /// behind when it deletes a message.
    fn take_orphan_trace_contexts(&mut self) -> Vec<Vec<u8>> {
        std::mem::take(&mut self.trace_contexts)
            .into_iter()
            .filter(|row| {
                !self.required_bodies.contains_key(&row.body_key)
                    || !self.body_rows.contains_key(&row.body_key)
            })
            .map(|row| row.key)
            .collect()
    }
}

impl QueueActor {
    /// Validate persisted queue state and reconcile policy-permitted partial rows.
    ///
    /// # Errors
    ///
    /// Returns an error when persisted queue state cannot be validated or reconciled.
    pub(crate) fn prepare_persisted_state_for_existing_families(
        store: impl Into<super::recovery_store::QueueStore>,
    ) -> Result<(), String> {
        let store = store.into();
        let families = store
            .family_ids()
            .map_err(|error| format!("list queue column families failed: {error}"))?;

        let mut storage_deletes = true;
        for family in families {
            if family == 0 {
                continue;
            }
            let trace_contexts = Self::reconcile_fast_persisted_state_for_family(&store, family)?;
            // After one failure the other families do not wait for storage too.
            storage_deletes =
                storage_deletes && discard_trace_contexts(&store, family, trace_contexts);
        }

        Ok(())
    }

    /// # Errors
    ///
    /// Returns an error when any existing queue family contains invalid persisted state.
    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    #[allow(private_bounds)]
    pub fn validate_persisted_state_for_existing_families(
        store: impl Into<super::recovery_store::QueueStore>,
    ) -> Result<(), String> {
        let store = store.into();
        let families = store
            .family_ids()
            .map_err(|error| format!("list queue column families failed: {error}"))?;

        for family in families {
            if family == 0 {
                continue;
            }
            Self::validate_persisted_state_for_family(&store, family)?;
        }

        Ok(())
    }

    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    pub(in crate::domain::actor) fn validate_persisted_state_for_family(
        store: &super::recovery_store::QueueStore,
        family: u32,
    ) -> Result<(), String> {
        let txn = store
            .begin(family, super::recovery_store::QueueTransactionMode::ReadOnly)
            .map_err(|error| {
                format!(
                    "queue reconciliation failed: family={family} key_category=transaction error={error:?}"
                )
            })?;
        let scan = Self::scan_persisted_state_for_family(&txn, family)?;

        if scan
            .required_bodies
            .keys()
            .any(|body_key| !scan.body_rows.contains_key(body_key))
        {
            return Err(format!(
                "queue validation failed: family={family} key_category=body error=missing body for split header"
            ));
        }
        if scan
            .body_rows
            .keys()
            .any(|body_key| !scan.required_bodies.contains_key(body_key))
        {
            return Err(format!(
                "queue validation failed: family={family} key_category=body error=orphan body row"
            ));
        }

        Ok(())
    }

    fn scan_persisted_state_for_family(
        txn: &super::recovery_store::QueueTransaction,
        family: u32,
    ) -> Result<QueueValidationScan, String> {
        let mut scan = QueueValidationScan::default();
        let context = format!("queue validation failed: family={family} key_category=scan");
        txn.visit_rows(&context, |key, value| {
            let Some(suffix) = storage_key::strip_domain_prefix(key, DomainKeyspace::Queue) else {
                return Ok(());
            };

            let Some((queue_prefix, family_marker, suffix_tail)) =
                Self::split_authoritative_key(suffix)
            else {
                return Ok(());
            };
            let mut queue_storage_prefix = key[..key.len() - suffix.len()].to_vec();
            queue_storage_prefix.extend_from_slice(queue_prefix);

            match family_marker {
                QUEUE_KEY_FAMILY_META => {
                    let Some(next_id) = Self::decode_meta(value) else {
                        return Err(format!(
                            "queue validation failed: family={family} key_category=meta error=invalid encoding"
                        ));
                    };
                    if next_id == 0 {
                        return Err(format!(
                            "queue validation failed: family={family} key_category=meta error=next_id is zero"
                        ));
                    }
                }
                QUEUE_KEY_FAMILY_HEADER => {
                    Self::validate_authoritative_message_id(family, "header", suffix_tail)?;
                    if Self::decode_record_header(value).is_err() {
                        return Err(format!(
                            "queue validation failed: family={family} key_category=header error=invalid encoding"
                        ));
                    }
                    let body_key = Self::queue_storage_key(
                        &queue_storage_prefix,
                        QUEUE_KEY_FAMILY_BODY,
                        suffix_tail,
                    );
                    scan.required_bodies.insert(
                        body_key,
                        QueueValidationRow {
                            key: key.to_vec(),
                            queue_storage_prefix,
                            message_id: Self::message_id_from_validated_tail(suffix_tail),
                            category: "header",
                        },
                    );
                }
                QUEUE_KEY_FAMILY_BODY => {
                    Self::validate_authoritative_message_id(family, "body", suffix_tail)?;
                    scan.body_rows.insert(
                        key.to_vec(),
                        QueueValidationRow {
                            key: key.to_vec(),
                            queue_storage_prefix,
                            message_id: Self::message_id_from_validated_tail(suffix_tail),
                            category: "body",
                        },
                    );
                }
                QUEUE_KEY_FAMILY_INDEX_META
                | QUEUE_KEY_FAMILY_READY_INDEX
                | QUEUE_KEY_FAMILY_DELAYED_INDEX
                | QUEUE_KEY_FAMILY_INFLIGHT_INDEX
                | QUEUE_KEY_FAMILY_DLQ_INDEX => {
                    scan.index_keys
                        .entry(queue_storage_prefix)
                        .or_default()
                        .push(key.to_vec());
                }
                QUEUE_KEY_FAMILY_TRACE_CONTEXT => scan.trace_contexts.push(TraceContextRow {
                    key: key.to_vec(),
                    body_key: Self::queue_storage_key(
                        &queue_storage_prefix,
                        QUEUE_KEY_FAMILY_BODY,
                        suffix_tail,
                    ),
                }),
                _ => {}
            }
            Ok(())
        })?;

        Ok(scan)
    }

    /// Returns the trace contexts that belong to no message.
    fn reconcile_fast_persisted_state_for_family(
        store: &QueueStore,
        family: u32,
    ) -> Result<Vec<Vec<u8>>, String> {
        let txn = store
            .begin(family, QueueTransactionMode::ReadOnly)
            .map_err(|error| {
                format!(
                    "queue validation failed: family={family} key_category=transaction error={error:?}"
                )
            })?;
        let mut scan = Self::scan_persisted_state_for_family(&txn, family)?;
        drop(txn);
        let orphan_trace_contexts = scan.take_orphan_trace_contexts();
        let QueueValidationScan {
            required_bodies,
            mut body_rows,
            mut index_keys,
            ..
        } = scan;
        let mut incomplete_rows = Vec::new();

        for (body_key, header_row) in required_bodies {
            if body_rows.remove(&body_key).is_none() {
                incomplete_rows.push(header_row);
            }
        }
        incomplete_rows.extend(body_rows.into_values());

        if incomplete_rows.is_empty() {
            return Ok(orphan_trace_contexts);
        }
        let affected_queues: HashSet<&Vec<u8>> = incomplete_rows
            .iter()
            .map(|row| &row.queue_storage_prefix)
            .collect();
        // The incomplete records go last: if this stops halfway, the next start
        // finds the same queues by them and deletes the rest of their indexes.
        let index_rows = affected_queues
            .iter()
            .filter_map(|queue| index_keys.remove(*queue))
            .flatten();
        let record_rows = incomplete_rows.iter().map(|row| row.key.clone());
        delete_in_batches(store, family, index_rows.chain(record_rows)).map_err(|error| {
            format!(
                "queue reconciliation failed: family={family} key_category=incomplete_record error={error:?}"
            )
        })?;
        for row in &incomplete_rows {
            tracing::warn!(
                domain = "queue",
                route_family = family,
                key_category = row.category,
                message_id = row.message_id,
                "Discarded incomplete fast-policy queue record during startup"
            );
        }
        tracing::warn!(
            domain = "queue",
            route_family = family,
            discarded_rows = incomplete_rows.len(),
            affected_queues = affected_queues.len(),
            "Reconciled incomplete fast-policy queue records and invalidated indexes"
        );
        Ok(orphan_trace_contexts)
    }

    fn queue_storage_key(
        queue_storage_prefix: &[u8],
        family_marker: u8,
        suffix_tail: &[u8],
    ) -> Vec<u8> {
        let mut key = Vec::with_capacity(queue_storage_prefix.len() + 1 + suffix_tail.len());
        key.extend_from_slice(queue_storage_prefix);
        key.push(family_marker);
        key.extend_from_slice(suffix_tail);
        key
    }

    fn message_id_from_validated_tail(suffix_tail: &[u8]) -> u64 {
        u64::from_be_bytes(
            suffix_tail
                .try_into()
                .expect("validated queue message id must contain eight bytes"),
        )
    }
}

/// Delete trace contexts that belong to no message. No message needs this, so
/// a failure does not stop the start: a later one deletes them. Returns whether
/// storage deleted them.
fn discard_trace_contexts(store: &QueueStore, family: u32, rows: Vec<Vec<u8>>) -> bool {
    if rows.is_empty() {
        return true;
    }
    let discarded_rows = rows.len();
    // A write without an answer stops all later ones of its store.
    let store = store.for_family();
    match delete_in_batches(&store, family, rows.into_iter()) {
        Ok(()) => {
            tracing::info!(
                domain = "queue",
                route_family = family,
                discarded_rows,
                "Discarded trace contexts of deleted queue messages during startup"
            );
            true
        }
        Err(error) => {
            tracing::warn!(
                domain = "queue",
                route_family = family,
                error = %error,
                "Failed to discard trace contexts of deleted queue messages; a later start tries again"
            );
            false
        }
    }
}

/// Delete `keys` in their order, in transactions that storage accepts.
fn delete_in_batches(
    store: &QueueStore,
    family: u32,
    keys: impl Iterator<Item = Vec<u8>>,
) -> Result<(), QueueStoreError> {
    let mut keys = keys.peekable();
    while keys.peek().is_some() {
        let mut batch: Vec<Vec<u8>> = Vec::new();
        let mut key_bytes = 0;
        while let Some(key) = keys.next_if(|key| {
            batch.is_empty()
                || (batch.len() < MAX_CLEANUP_ROWS
                    && key_bytes + key.len() <= MAX_CLEANUP_KEY_BYTES)
        }) {
            key_bytes += key.len();
            batch.push(key);
        }
        delete_batch(store, family, &batch)?;
    }
    Ok(())
}

fn delete_batch(store: &QueueStore, family: u32, batch: &[Vec<u8>]) -> Result<(), QueueStoreError> {
    let deadline = Instant::now() + STORAGE_WAIT;
    loop {
        let mut txn = store.begin(family, QueueTransactionMode::ReadWrite)?;
        for key in batch {
            txn.delete(key.clone())?;
        }
        match txn.commit() {
            // The batch before this one can leave storage without room for it.
            Err(error) if error.is_out_of_room(family) && Instant::now() < deadline => {
                std::thread::sleep(CLEANUP_RETRY_PAUSE);
            }
            result => return result,
        }
    }
}
