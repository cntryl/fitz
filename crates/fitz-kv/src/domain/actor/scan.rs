//! Range scans with item, pagination, and wire-size bounds.

use super::KvActor;
use crate::domain::key_layout;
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
            Ok(iterator) => Self::collect_scan_items(iterator, &prefix, effective_limit),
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

    fn truncated_key_for_error(key: &[u8]) -> String {
        const MAX_ECHOED_KEY_BYTES: usize = 64;

        let head = &key[..key.len().min(MAX_ECHOED_KEY_BYTES)];
        let rendered = String::from_utf8_lossy(head);
        if key.len() > MAX_ECHOED_KEY_BYTES {
            format!("{rendered}...")
        } else {
            rendered.into_owned()
        }
    }

    fn collect_scan_items(
        iterator: impl IntoIterator<Item = Result<(Bytes, Bytes), KvError>>,
        prefix: &[u8],
        effective_limit: usize,
    ) -> KvResponse {
        let ceiling = crate::domain::scan_wire_budget::kv_scan_response_byte_ceiling();
        let mut items: Vec<KvPair> = Vec::new();
        let mut used = 0usize;
        let mut has_more = false;
        let mut unresumable_boundary: Option<Bytes> = None;
        for row in iterator {
            let (mut key, value) = match row {
                Ok(pair) => pair,
                Err(error) => return KvResponse::Error { error },
            };
            let Some(user_key) = key.strip_prefix(prefix) else {
                continue;
            };
            if let Some(boundary) = unresumable_boundary.as_ref() {
                return KvResponse::Error {
                    error: KvError::InvalidRequest(format!(
                        "scan key {} ({} bytes) cannot become a continuation start_key without \
                         itself exceeding the request wire limit",
                        Self::truncated_key_for_error(boundary),
                        boundary.len()
                    )),
                };
            }
            if items.len() >= effective_limit {
                has_more = true;
                break;
            }
            let cost = crate::domain::scan_wire_budget::kv_scan_item_wire_bytes(
                user_key.len(),
                value.len(),
            );
            let unresumable = user_key.len()
                > crate::domain::scan_wire_budget::kv_scan_continuation_max_key_bytes();
            if used.saturating_add(cost) > ceiling {
                if items.is_empty() {
                    return KvResponse::Error {
                        error: KvError::InvalidRequest(format!(
                            "scan pair {} ({} byte key) is {cost} wire bytes, exceeding the \
                             {ceiling}-byte limit a scan response can return",
                            Self::truncated_key_for_error(user_key),
                            user_key.len()
                        )),
                    };
                }
                has_more = true;
                break;
            }
            used = used.saturating_add(cost);
            // Reuse owned scan keys without retaining a disproportionately
            // large hidden scope prefix behind a small response key.
            let key = if prefix.len() > user_key.len() {
                Bytes::copy_from_slice(user_key)
            } else {
                key.advance(prefix.len());
                key
            };
            items.push(KvPair { key, value });
            unresumable_boundary = if unresumable {
                items.last().map(|item| item.key.clone())
            } else {
                None
            };
        }
        KvResponse::ScanResult { items, has_more }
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
        let response =
            KvActor::collect_scan_items([Ok((key, Bytes::from_static(b"value")))], &prefix, 1);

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
        let response = KvActor::collect_scan_items(rows, b"prefix/", 2);

        // Assert
        assert!(
            matches!(response, KvResponse::Error { error: KvError::BackendError(message) } if message == "scan failed")
        );
    }
}
