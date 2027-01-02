use super::KvActor;
use crate::domain::key_layout;
use crate::domain::scan_wire_budget;
use crate::domain::{KvError, KvGetBatchRequestItem, KvGetBatchResultItem, KvResponse, TxMode};

const RESPONSE_HEADER_BYTES: usize = 5;

/// Keys to read before the size of any value is known.
const FIRST_GROUP_KEYS: usize = 8;

/// Midge shares reads between at most this many keys.
const MAX_GROUP_KEYS: usize = 128;

impl KvActor {
    pub(super) fn handle_get_batch(
        &self,
        route_family: fitz_core::runtime::routing::RouteFamily,
        items: &[KvGetBatchRequestItem],
    ) -> KvResponse {
        if items.is_empty() || items.len() > crate::domain::protocol::MAX_GET_BATCH_ITEMS {
            return KvResponse::Error {
                error: KvError::InvalidRequest(
                    "KV_GET_BATCH item count must be between 1 and 1024".to_string(),
                ),
            };
        }
        if items
            .iter()
            .any(|item| item.scope.route_family != route_family)
        {
            return KvResponse::Error {
                error: KvError::InvalidRouteFamily,
            };
        }
        let Ok(column_family) = key_layout::resolve_column_family(route_family) else {
            return KvResponse::Error {
                error: KvError::InvalidRouteFamily,
            };
        };
        let transaction = match self.store.begin(column_family, TxMode::ReadOnly) {
            Ok(transaction) => transaction,
            Err(error) => return KvResponse::Error { error },
        };
        let payload_budget = scan_wire_budget::payload_limit(self.max_message_bytes);
        if payload_budget < RESPONSE_HEADER_BYTES {
            return KvResponse::Error {
                error: KvError::ReadResponseTooLarge,
            };
        }

        let mut results = Vec::with_capacity(items.len());
        let mut used = RESPONSE_HEADER_BYTES;
        let mut largest_cost = 0;
        let mut group_len = FIRST_GROUP_KEYS;
        let mut most_keys = MAX_GROUP_KEYS;
        'groups: while results.len() < items.len() {
            let group = &items[results.len()..items.len().min(results.len() + group_len)];
            let keys: Vec<_> = group.iter().map(storage_key).collect();
            let keys: Vec<_> = keys.iter().map(Vec::as_slice).collect();
            let values = match transaction.batch_get(&keys) {
                Ok(values) => values,
                Err(error) => return KvResponse::Error { error },
            };
            if values.len() < keys.len() {
                // Storage would refuse the next large group too.
                most_keys = values.len();
            }
            for value in values {
                let cost = 5usize.saturating_add(value.as_ref().map_or(0, bytes::Bytes::len));
                if used.saturating_add(cost) > payload_budget {
                    if results.is_empty() {
                        return KvResponse::Error {
                            error: KvError::ReadResponseTooLarge,
                        };
                    }
                    break 'groups;
                }
                used = used.saturating_add(cost);
                largest_cost = largest_cost.max(cost);
                results.push(KvGetBatchResultItem {
                    found: value.is_some(),
                    value,
                });
            }
            // Expect no value larger than the largest so far, so that little is
            // read that the response has no room for.
            group_len = ((payload_budget - used) / largest_cost).clamp(1, most_keys);
        }
        drop(transaction);
        KvResponse::GetBatchResult { items: results }
    }
}

fn storage_key(item: &KvGetBatchRequestItem) -> Vec<u8> {
    let scope = &item.scope;
    let prefix = key_layout::realm_resource_prefix(&scope.realm, &scope.area, &scope.resource);
    key_layout::encode_scoped_key(&prefix, &item.key)
}
