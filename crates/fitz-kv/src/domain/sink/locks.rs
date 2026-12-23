//! Live resource-lock identities and ownership coordination.

use super::state::KvFamilyRuntime;
use crate::control::admin::KvTransactionKey;
use crate::domain::KvError;
use std::time::Instant;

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

    /// The admin row of one transaction on this resource.
    #[must_use]
    pub(super) fn transaction_key(&self, session_id: u64, tx_id: u64) -> KvTransactionKey {
        KvTransactionKey {
            resource: (
                self.family_id,
                self.realm.clone(),
                self.area.clone(),
                self.resource.clone(),
            ),
            session_id,
            tx_id,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct KvResourceLockOwner {
    /// Session that owns the active write transaction lock.
    pub(super) session_id: u64,
    /// Active transaction id that currently holds the lock.
    pub(super) tx_id: u64,
}

impl KvFamilyRuntime<'_> {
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
            .is_some_and(|owner| owner.session_id == session_id && owner.tx_id == tx_id)
        {
            self.core.resource_locks.remove(resource_key);
        }
    }

    /// The transaction that keeps writers away from a resource, if its client
    /// had been quiet for too long at `now`. One that waits to commit is not
    /// idle: its session has already handed it over.
    pub(super) fn idle_lock_owner(
        &self,
        resource_key: &KvResourceLockKey,
        now: Instant,
    ) -> Option<KvResourceLockOwner> {
        let owner = *self.core.resource_locks.get(resource_key)?;
        let actor = self.core.actors.get(&owner.session_id)?;
        let activity = actor.activity_for_tx(owner.tx_id)?;
        (activity.idle_for(now) >= self.core.idle_transaction_ttl).then_some(owner)
    }

    pub(super) fn expire_resource_lock_if_idle(
        &mut self,
        resource_key: &KvResourceLockKey,
        now: Instant,
    ) {
        if let Some(owner) = self.idle_lock_owner(resource_key, now) {
            self.roll_back_transaction(owner.session_id, owner.tx_id);
        }
    }

    /// Whether no other write transaction holds the resource.
    pub(super) fn ensure_resource_unlocked(
        &self,
        session_id: u64,
        resource_key: &KvResourceLockKey,
    ) -> Result<(), KvError> {
        let Some(owner) = self.core.resource_locks.get(resource_key) else {
            return Ok(());
        };
        let reason = if owner.session_id == session_id {
            "resource already has a read-write transaction for this session"
        } else {
            "resource locked by another session"
        };
        Err(KvError::Conflict(reason.to_string()))
    }
}
