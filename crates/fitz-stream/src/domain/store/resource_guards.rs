//! One commit lock per resource, kept only while somebody uses it.

use super::SequenceGuardKey;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;

/// Commit locks by family, realm, area and resource.
#[derive(Default)]
pub(super) struct ResourceGuards {
    entries: Mutex<HashMap<SequenceGuardKey, Entry>>,
}

struct Entry {
    lock: Arc<Mutex<()>>,
    /// Live [`ResourceGuard`] values for this entry. Read and changed only
    /// under the map lock.
    users: usize,
}

/// The right to use one resource's commit lock.
///
/// An entry leaves the map only when its last user is dropped, and taking an
/// entry and dropping a user both hold the map lock. So as long as somebody
/// can lock a resource, every other caller gets the same lock. The lock itself
/// is private and never handed out as an `Arc`, so nobody can use it without
/// being counted.
pub(super) struct ResourceGuard<'a> {
    owner: &'a ResourceGuards,
    key: SequenceGuardKey,
    lock: Arc<Mutex<()>>,
}

impl ResourceGuards {
    pub(super) fn take(&self, key: SequenceGuardKey) -> ResourceGuard<'_> {
        let mut entries = self.entries.lock();
        let entry = entries.entry(key.clone()).or_insert_with(|| Entry {
            lock: Arc::new(Mutex::new(())),
            users: 0,
        });
        entry.users += 1;
        ResourceGuard {
            owner: self,
            key,
            lock: entry.lock.clone(),
        }
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.entries.lock().len()
    }
}

#[cfg(test)]
impl ResourceGuard<'_> {
    pub(super) fn is_same_lock(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.lock, &other.lock)
    }
}

impl std::ops::Deref for ResourceGuard<'_> {
    type Target = Mutex<()>;

    fn deref(&self) -> &Self::Target {
        &self.lock
    }
}

impl Drop for ResourceGuard<'_> {
    fn drop(&mut self) {
        let mut entries = self.owner.entries.lock();
        if let Some(entry) = entries.get_mut(&self.key) {
            entry.users -= 1;
            if entry.users == 0 {
                entries.remove(&self.key);
            }
        }
    }
}
