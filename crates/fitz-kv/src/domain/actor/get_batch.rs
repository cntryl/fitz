use super::KvActor;
use crate::domain::key_layout;
use crate::domain::{KvError, KvGetBatchRequestItem, KvGetBatchResultItem, KvResponse, TxMode};

const OUTER_MESSAGE_HEADER_BYTES: usize = fitz_core::protocol::wire2::header::HEADER_LEN;
const RESPONSE_HEADER_BYTES: usize = 5;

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
        let payload_budget = self
            .max_message_bytes
            .saturating_sub(OUTER_MESSAGE_HEADER_BYTES);
        if payload_budget < RESPONSE_HEADER_BYTES {
            return KvResponse::Error {
                error: KvError::ReadResponseTooLarge,
            };
        }

        let mut results = Vec::with_capacity(items.len());
        let mut used = RESPONSE_HEADER_BYTES;
        for item in items {
            let prefix = key_layout::realm_resource_prefix(
                &item.scope.realm,
                &item.scope.area,
                &item.scope.resource,
            );
            let key = key_layout::encode_scoped_key(&prefix, &item.key);
            let value = match transaction.get(&key) {
                Ok(value) => value,
                Err(error) => return KvResponse::Error { error },
            };
            let cost = 5usize.saturating_add(value.as_ref().map_or(0, bytes::Bytes::len));
            if used.saturating_add(cost) > payload_budget {
                if results.is_empty() {
                    return KvResponse::Error {
                        error: KvError::ReadResponseTooLarge,
                    };
                }
                break;
            }
            used = used.saturating_add(cost);
            results.push(KvGetBatchResultItem {
                found: value.is_some(),
                value,
            });
        }
        drop(transaction);
        KvResponse::GetBatchResult { items: results }
    }
}
