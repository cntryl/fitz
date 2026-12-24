//! Live counts that each route family publishes about itself.
//!
//! Admin and metrics reads take them from here without asking the family, so a
//! family that is busy keeps its last published counts instead of reading as
//! empty.
//!
//! Each family writes to its own slot, so families never wait for each other.

use super::routing::RouteFamily;
use parking_lot::{Mutex, RwLock};
use std::collections::BTreeMap;
use std::sync::Arc;

/// Where one family publishes. Unknown until the first publication.
pub struct FamilySlot<C>(Mutex<Option<C>>);

impl<C: Clone + Default> FamilySlot<C> {
    pub fn publish(&self, counts: C) {
        *self.0.lock() = Some(counts);
    }

    /// Change the counts, if the family has published any.
    pub fn revise(&self, revise: impl FnOnce(&mut C)) {
        if let Some(counts) = self.0.lock().as_mut() {
            revise(counts);
        }
    }

    #[must_use]
    pub fn get(&self) -> Option<C> {
        self.0.lock().clone()
    }
}

/// The slots of one domain's families.
pub struct FamilyCounts<C> {
    slots: RwLock<BTreeMap<u32, Arc<FamilySlot<C>>>>,
}

impl<C> Default for FamilyCounts<C> {
    fn default() -> Self {
        Self {
            slots: RwLock::new(BTreeMap::new()),
        }
    }
}

impl<C: Clone + Default> FamilyCounts<C> {
    /// A new, empty slot for `family`. Call it once, when the family starts.
    pub fn register(&self, family: RouteFamily) -> Arc<FamilySlot<C>> {
        let slot = Arc::new(FamilySlot(Mutex::new(None)));
        self.slots.write().insert(family.id(), slot.clone());
        slot
    }

    /// The last published counts of `family`, if it has published any.
    #[must_use]
    pub fn get(&self, family: RouteFamily) -> Option<C> {
        self.slots
            .read()
            .get(&family.id())
            .and_then(|slot| slot.get())
    }

    /// Combine the published counts of all families. Also returns how many
    /// families have published nothing.
    pub fn fold<T>(&self, initial: T, mut combine: impl FnMut(T, &C) -> T) -> (T, usize) {
        self.slots
            .read()
            .values()
            .fold((initial, 0), |(total, missing), slot| match slot.get() {
                Some(counts) => (combine(total, &counts), missing),
                None => (total, missing + 1),
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_report_a_family_that_has_published_nothing_as_missing() {
        // Arrange
        let counts = FamilyCounts::<u64>::default();
        counts.register(RouteFamily::new(1)).publish(3);
        let _silent = counts.register(RouteFamily::new(2));

        // Act
        let total = counts.fold(0, |total, count| total + count);

        // Assert
        assert_eq!(total, (3, 1));
    }
}
