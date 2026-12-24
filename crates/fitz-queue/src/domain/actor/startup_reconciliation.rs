//! Persisted queue validation and startup reconciliation.

use super::{
    storage_key, DomainKeyspace, HashMap, HashSet, QueueActor, QUEUE_KEY_FAMILY_BODY,
    QUEUE_KEY_FAMILY_DELAYED_INDEX, QUEUE_KEY_FAMILY_DLQ_INDEX, QUEUE_KEY_FAMILY_HEADER,
    QUEUE_KEY_FAMILY_INDEX_META, QUEUE_KEY_FAMILY_INFLIGHT_INDEX, QUEUE_KEY_FAMILY_META,
    QUEUE_KEY_FAMILY_READY_INDEX, QUEUE_KEY_FAMILY_TRACE_CONTEXT,
};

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

        for family in families {
            if family == 0 {
                continue;
            }
            Self::reconcile_fast_persisted_state_for_family(&store, family)?;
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

    fn reconcile_fast_persisted_state_for_family(
        store: &super::recovery_store::QueueStore,
        family: u32,
    ) -> Result<(), String> {
        let mut txn = store
            .begin(family, super::recovery_store::QueueTransactionMode::ReadWrite)
            .map_err(|error| {
                format!(
                    "queue validation failed: family={family} key_category=transaction error={error:?}"
                )
            })?;
        let mut scan = Self::scan_persisted_state_for_family(&txn, family)?;
        let orphan_trace_contexts = scan.take_orphan_trace_contexts();
        let QueueValidationScan {
            required_bodies,
            mut body_rows,
            index_keys,
            ..
        } = scan;
        let mut incomplete_rows = Vec::new();

        for (body_key, header_row) in required_bodies {
            if body_rows.remove(&body_key).is_none() {
                incomplete_rows.push(header_row);
            }
        }
        incomplete_rows.extend(body_rows.into_values());

        if incomplete_rows.is_empty() && orphan_trace_contexts.is_empty() {
            return Ok(());
        }
        let discarded_trace_contexts = orphan_trace_contexts.len();
        for key in orphan_trace_contexts {
            txn.delete(key).map_err(|error| {
                format!(
                    "queue reconciliation failed: family={family} key_category=trace_context error={error:?}"
                )
            })?;
        }
        let mut affected_queues = HashSet::new();
        for row in &incomplete_rows {
            txn.delete(row.key.clone()).map_err(|error| {
                format!(
                    "queue reconciliation failed: family={family} key_category={} error={error:?}",
                    row.category
                )
            })?;
            affected_queues.insert(row.queue_storage_prefix.clone());
        }

        for queue_storage_prefix in &affected_queues {
            for key in index_keys.get(queue_storage_prefix).into_iter().flatten() {
                txn.delete(key.clone()).map_err(|error| {
                    format!(
                        "queue reconciliation failed: family={family} key_category=index error={error:?}"
                    )
                })?;
            }
        }

        txn.commit().map_err(|error| {
            format!(
                "queue reconciliation failed: family={family} key_category=commit error={error:?}"
            )
        })?;
        if discarded_trace_contexts > 0 {
            tracing::info!(
                domain = "queue",
                route_family = family,
                discarded_rows = discarded_trace_contexts,
                "Discarded trace contexts of deleted queue messages during startup"
            );
        }
        if incomplete_rows.is_empty() {
            return Ok(());
        }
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
        Ok(())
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
