//! Live resource-lock identities and ownership coordination.

use super::state::KvFamilyRuntime;
use crate::domain::KvMessage;

/// Identifies the in-memory write lock owner for a single resource scope.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct KvResourceLockKey {
    pub(super) family_id: u64,
    pub(super) realm: String,
    pub(super) area: String,
    pub(super) resource: String,
}

impl KvResourceLockKey {
    #[must_use]
    pub(crate) fn new(family_id: u64, realm: &str, area: &str, resource: &str) -> Self {
        Self {
            family_id,
            realm: realm.to_string(),
            area: area.to_string(),
            resource: resource.to_string(),
        }
    }

    #[must_use]
    pub(super) fn from_scope(scope: &crate::domain::KvResourceScope) -> Self {
        Self::new(
            scope.route_family.as_u64(),
            &scope.realm,
            &scope.area,
            &scope.resource,
        )
    }
}

#[derive(Clone, Copy)]
pub(super) struct KvResourceLockOwner {
    /// Session that owns the active write transaction lock.
    pub(super) session_id: u64,
    /// Active transaction id that currently holds the lock.
    pub(super) tx_id: u64,
    /// Last request activity used for idle lock expiry.
    pub(super) last_activity: std::time::Instant,
}

impl KvResourceLockOwner {
    const fn is_owned_by(self, session_id: u64, tx_id: u64) -> bool {
        self.session_id == session_id && self.tx_id == tx_id
    }

    /// Whether this owner has been idle long enough to be expired on the next write `BEGIN`.
    pub(super) fn is_idle(self, idle_transaction_ttl: std::time::Duration) -> bool {
        self.last_activity.elapsed() >= idle_transaction_ttl
    }
}

struct KvTransactionLock {
    tx_id: u64,
    resource_key: KvResourceLockKey,
}

impl KvFamilyRuntime<'_> {
    pub(super) fn expire_idle_transactions_for_session(&mut self, session_id: u64) {
        let expired = self
            .core
            .actors
            .get_mut(&session_id)
            .map(|actor| actor.expire_idle_transactions(self.core.idle_transaction_ttl));
        for tx_id in expired.unwrap_or_default() {
            self.core
                .active_transactions
                .remove(session_id, tx_id, self.core.metrics.as_ref());
            self.core
                .resource_locks
                .retain(|_, owner| !owner.is_owned_by(session_id, tx_id));
            self.core.projection.remove_transaction(session_id, tx_id);
        }
    }

    /// Releases a resource lock only when this exact transaction owns it.
    ///
    /// Read-only transactions never take the lock, so finishing one must not
    /// release a write lock another session holds on the same resource.
    pub(super) fn release_resource_lock(
        &mut self,
        resource_key: &KvResourceLockKey,
        session_id: u64,
        tx_id: u64,
    ) {
        if self
            .core
            .resource_locks
            .get(resource_key)
            .copied()
            .is_some_and(|owner| owner.is_owned_by(session_id, tx_id))
        {
            self.core.resource_locks.remove(resource_key);
        }
    }

    pub(super) fn expire_resource_lock_if_idle(&mut self, resource_key: &KvResourceLockKey) {
        let owner = self.core.resource_locks.get(resource_key).copied();
        let Some(owner) = owner.filter(|owner| owner.is_idle(self.core.idle_transaction_ttl))
        else {
            return;
        };
        let actor = self.core.actors.get_mut(&owner.session_id);
        if let Some(actor) = actor {
            actor.rollback_transaction(owner.tx_id);
        }
        self.core.resource_locks.remove(resource_key);
        self.core.active_transactions.remove(
            owner.session_id,
            owner.tx_id,
            self.core.metrics.as_ref(),
        );
        self.core
            .projection
            .remove_transaction(owner.session_id, owner.tx_id);
    }

    fn transaction_lock(message: &crate::domain::KvMessage) -> Option<KvTransactionLock> {
        let (tx_id, scope) = match message {
            KvMessage::Begin { .. } | KvMessage::GetBatch { .. } => return None,
            KvMessage::Commit { tx_id, scope, .. }
            | KvMessage::Rollback { tx_id, scope }
            | KvMessage::Get { tx_id, scope, .. }
            | KvMessage::Put { tx_id, scope, .. }
            | KvMessage::Insert { tx_id, scope, .. }
            | KvMessage::Delete { tx_id, scope, .. }
            | KvMessage::DeleteRange { tx_id, scope, .. }
            | KvMessage::Scan { tx_id, scope, .. } => (*tx_id, scope),
        };
        Some(KvTransactionLock {
            tx_id,
            resource_key: KvResourceLockKey::from_scope(scope),
        })
    }

    pub(super) fn touch_resource_lock(
        &mut self,
        session_id: u64,
        message: &crate::domain::KvMessage,
    ) {
        let Some(transaction_lock) = Self::transaction_lock(message) else {
            return;
        };
        if let Some(owner) = self
            .core
            .resource_locks
            .get_mut(&transaction_lock.resource_key)
        {
            if owner.is_owned_by(session_id, transaction_lock.tx_id) {
                owner.last_activity = std::time::Instant::now();
            }
        }
    }

    pub(super) fn conflicting_session_for_resource(
        &self,
        session_id: u64,
        resource_key: &KvResourceLockKey,
    ) -> Option<u64> {
        self.core
            .resource_locks
            .get(resource_key)
            .filter(|owner| owner.session_id != session_id)
            .map(|owner| owner.session_id)
    }

    /// Returns true if this session currently holds the write lock for the resource.
    ///
    /// The lock table tracks write transactions only.
    pub(super) fn session_holds_resource_lock(
        &self,
        session_id: u64,
        resource_key: &KvResourceLockKey,
    ) -> bool {
        self.core
            .resource_locks
            .get(resource_key)
            .is_some_and(|owner| owner.session_id == session_id)
    }

    pub(super) fn resource_key_for_tx(
        &self,
        session_id: u64,
        tx_id: u64,
    ) -> Option<KvResourceLockKey> {
        self.core
            .actors
            .get(&session_id)
            .and_then(|actor| actor.resource_scope_for_tx(tx_id))
            .map(|scope| KvResourceLockKey::from_scope(&scope))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_not_acquire_a_resource_lock_for_get_batch() {
        // Arrange
        let scope = crate::domain::KvResourceScope::new(
            fitz_core::runtime::routing::RouteFamily::new(1),
            "realm",
            "area",
            "resource",
        );
        let message = KvMessage::GetBatch {
            route_family: scope.route_family,
            items: vec![crate::domain::KvGetBatchRequestItem {
                scope,
                key: bytes::Bytes::from_static(b"key"),
            }],
        };

        // Act
        let lock = KvFamilyRuntime::transaction_lock(&message);

        // Assert
        assert!(lock.is_none());
    }
}
