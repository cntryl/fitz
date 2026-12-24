//! Transaction lookup and operation-scope validation.

use super::{ActiveKvTx, KvActor};
use crate::domain::{KvError, KvResourceScope, KvResponse, TxMode};

impl KvActor {
    pub(super) fn scoped_transaction_or_err(
        &mut self,
        tx_id: u64,
        scope: &KvResourceScope,
    ) -> Result<&mut ActiveKvTx, KvResponse> {
        let transaction = self
            .transactions
            .get_mut(&tx_id)
            .ok_or_else(|| KvResponse::Error {
                error: KvError::InvalidTxId,
            })?;
        Self::validate_operation_scope(transaction, scope)
            .map_err(|error| KvResponse::Error { error })?;
        Ok(transaction)
    }

    pub(super) fn validate_operation_scope(
        active: &ActiveKvTx,
        scope: &KvResourceScope,
    ) -> Result<(), KvError> {
        if scope.route_family != active.scope.route_family {
            return Err(KvError::InvalidRouteFamily);
        }
        if scope.realm != active.scope.realm {
            return Err(KvError::RealmMismatch);
        }
        if scope.area != active.scope.area || scope.resource != active.scope.resource {
            return Err(KvError::TxScopeViolation {
                expected: format!("{}/{}", active.scope.area, active.scope.resource),
                actual: format!("{}/{}", scope.area, scope.resource),
            });
        }
        Ok(())
    }

    pub(super) fn ensure_writable(active: &ActiveKvTx) -> Result<(), KvResponse> {
        if active.mode == TxMode::ReadOnly {
            return Err(KvResponse::Error {
                error: KvError::ReadOnlyWrite,
            });
        }
        Ok(())
    }
}
