//! Bounds a periodic family command to one queued or running instance.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

/// The right to have one periodic command queued or running for a family. It
/// travels inside the command and is given back on drop, so a command that is
/// refused, discarded with its queue, or panics can never block later ones.
pub struct PeriodicPermit(Arc<AtomicBool>);

impl PeriodicPermit {
    /// Take the permit guarded by `taken`, unless an earlier command holds it.
    #[must_use]
    pub fn try_acquire(taken: &Arc<AtomicBool>) -> Option<Self> {
        (!taken.swap(true, Ordering::AcqRel)).then(|| Self(taken.clone()))
    }
}

impl Drop for PeriodicPermit {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_grant_the_permit_again_only_after_its_holder_is_dropped() {
        // Arrange
        let taken = Arc::new(AtomicBool::new(false));
        let held = PeriodicPermit::try_acquire(&taken);

        // Act
        let while_held = PeriodicPermit::try_acquire(&taken).is_some();
        drop(held);
        let after_drop = PeriodicPermit::try_acquire(&taken).is_some();

        // Assert
        assert_eq!((while_held, after_drop), (false, true));
    }
}
