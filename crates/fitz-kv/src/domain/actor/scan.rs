//! Range scans with item, pagination, and wire-size bounds.

use super::KvActor;
use crate::domain::key_layout;
use crate::domain::scan_wire_budget::{kv_scan_item_wire_bytes, KvScanBudget};
use crate::domain::{KvError, KvPair, KvResourceScope, KvResponse, ScanQuery};
use bytes::{Buf, Bytes};

pub(super) const MAX_SCAN_ITEMS: usize = 1_024;

impl KvActor {
    pub(super) fn handle_scan(
        &mut self,
        tx_id: u64,
        scope: &KvResourceScope,
        query: &ScanQuery,
    ) -> KvResponse {
        let budget = KvScanBudget::new(self.max_message_bytes, scope, query);
        let active = match self.scoped_transaction_or_err(tx_id, scope) {
            Ok(tx) => tx,
            Err(error) => return error,
        };

        let prefix = active.scoped_prefix.clone();
        let Some((start_key, end_key, effective_limit)) = Self::scan_query(&prefix, query) else {
            return KvResponse::ScanResult {
                items: Vec::new(),
                has_more: false,
            };
        };
        match active.tx.scan(
            &prefix,
            start_key,
            end_key,
            effective_limit.saturating_add(1),
            query.reverse,
        ) {
            Ok(iterator) => Self::collect_scan_items(iterator, &prefix, effective_limit, &budget),
            Err(error) => KvResponse::Error { error },
        }
    }

    fn scan_query(prefix: &[u8], query: &ScanQuery) -> Option<(Vec<u8>, Vec<u8>, usize)> {
        let (start_key, end_key) = Self::scan_bounds(prefix, query)?;
        let effective_limit = query
            .limit
            .filter(|&limit| limit > 0)
            .unwrap_or(MAX_SCAN_ITEMS)
            .min(MAX_SCAN_ITEMS);
        Some((start_key, end_key, effective_limit))
    }

    fn collect_scan_items(
        iterator: impl IntoIterator<Item = Result<(Bytes, Bytes), KvError>>,
        prefix: &[u8],
        effective_limit: usize,
        budget: &KvScanBudget,
    ) -> KvResponse {
        let mut items: Vec<KvPair> = Vec::new();
        let mut used = 0usize;
        for row in iterator {
            let (mut key, value) = match row {
                Ok(pair) => pair,
                Err(error) => return KvResponse::Error { error },
            };
            let Some(user_key) = key.strip_prefix(prefix) else {
                continue;
            };
            used = used.saturating_add(kv_scan_item_wire_bytes(user_key.len(), value.len()));
            if items.len() >= effective_limit || used > budget.pairs {
                return Self::page_to_resume(items, budget);
            }
            // Reuse owned scan keys without retaining a disproportionately
            // large hidden scope prefix behind a small response key.
            let key = if prefix.len() > user_key.len() {
                Bytes::copy_from_slice(user_key)
            } else {
                key.advance(prefix.len());
                key
            };
            items.push(KvPair { key, value });
        }
        KvResponse::ScanResult {
            items,
            has_more: false,
        }
    }

    /// End a page that has more rows after it on a key the client can send back.
    ///
    /// Skipping a pair instead would report success while hiding a stored value,
    /// so a page that cannot make progress is an error.
    fn page_to_resume(mut items: Vec<KvPair>, budget: &KvScanBudget) -> KvResponse {
        while items
            .last()
            .is_some_and(|item| item.key.len() > budget.resume_key)
        {
            items.pop();
        }
        if items.is_empty() {
            return KvResponse::Error {
                error: KvError::ReadResponseTooLarge,
            };
        }
        KvResponse::ScanResult {
            items,
            has_more: true,
        }
    }

    fn scan_bounds(prefix: &[u8], query: &ScanQuery) -> Option<(Vec<u8>, Vec<u8>)> {
        if let (Some(start), Some(end)) = (&query.start, &query.end) {
            let interval_is_empty = if query.reverse {
                start <= end
            } else {
                start >= end
            };
            if interval_is_empty {
                return None;
            }
        }

        if query.reverse {
            let lower = query.end.as_ref().map_or_else(
                || prefix.to_vec(),
                |key| Self::immediate_successor(key_layout::encode_scoped_key(prefix, key)),
            );
            let upper = query.start.as_ref().map_or_else(
                || fitz_storage::utils::storage_key::prefix_range_end(prefix),
                |key| {
                    let scoped = key_layout::encode_scoped_key(prefix, key);
                    if query.start_exclusive {
                        scoped
                    } else {
                        Self::immediate_successor(scoped)
                    }
                },
            );
            Some((lower, upper))
        } else {
            let lower = query.start.as_ref().map_or_else(
                || prefix.to_vec(),
                |key| {
                    let scoped = key_layout::encode_scoped_key(prefix, key);
                    if query.start_exclusive {
                        Self::immediate_successor(scoped)
                    } else {
                        scoped
                    }
                },
            );
            let upper = query.end.as_ref().map_or_else(
                || fitz_storage::utils::storage_key::prefix_range_end(prefix),
                |key| key_layout::encode_scoped_key(prefix, key),
            );
            Some((lower, upper))
        }
    }

    fn immediate_successor(mut key: Vec<u8>) -> Vec<u8> {
        key.push(0);
        key
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    struct OwnedScanKey {
        bytes: Vec<u8>,
        released: Arc<AtomicBool>,
    }

    impl AsRef<[u8]> for OwnedScanKey {
        fn as_ref(&self) -> &[u8] {
            &self.bytes
        }
    }

    impl Drop for OwnedScanKey {
        fn drop(&mut self) {
            self.released.store(true, Ordering::SeqCst);
        }
    }

    const WIDE: KvScanBudget = KvScanBudget {
        pairs: 1024,
        resume_key: 1024,
    };

    #[test]
    fn should_release_large_scope_backing_before_returning_a_tiny_scan_key() {
        // Arrange
        let prefix = vec![b'p'; 1024];
        let mut scoped_key = prefix.clone();
        scoped_key.push(b'k');
        let released = Arc::new(AtomicBool::new(false));
        let key = Bytes::from_owner(OwnedScanKey {
            bytes: scoped_key,
            released: released.clone(),
        });

        // Act
        let row = Ok((key, Bytes::from_static(b"value")));
        let response = KvActor::collect_scan_items([row], &prefix, 1, &WIDE);

        // Assert
        let KvResponse::ScanResult { items, has_more } = response else {
            panic!("expected bounded scan result");
        };
        assert!(released.load(Ordering::SeqCst));
        assert!(!has_more);
        assert_eq!(items[0].key, Bytes::from_static(b"k"));
    }

    #[test]
    fn should_fail_the_page_when_a_scan_errors_after_a_visible_row() {
        // Arrange
        let rows = [
            Ok((Bytes::from_static(b"prefix/key"), Bytes::new())),
            Err(KvError::BackendError("scan failed".into())),
        ];

        // Act
        let response = KvActor::collect_scan_items(rows, b"prefix/", 2, &WIDE);

        // Assert
        assert!(
            matches!(response, KvResponse::Error { error: KvError::BackendError(message) } if message == "scan failed")
        );
    }
}
