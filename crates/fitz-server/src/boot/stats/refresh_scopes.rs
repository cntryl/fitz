//! The admin row refreshes that views are running now.

use crate::runtime::routing::RouteFamily;
use parking_lot::Mutex;

/// The family of each running refresh. `None` is the whole broker.
#[derive(Default)]
pub(crate) struct RefreshScopes(Mutex<Vec<Option<RouteFamily>>>);

/// Clears its scope when the refresh ends, also by a panic.
pub(crate) struct RunningRefresh<'a> {
    scopes: &'a RefreshScopes,
    family: Option<RouteFamily>,
}

impl Drop for RunningRefresh<'_> {
    fn drop(&mut self) {
        let mut running = self.scopes.0.lock();
        if let Some(index) = running.iter().position(|family| *family == self.family) {
            running.swap_remove(index);
        }
    }
}

impl RefreshScopes {
    /// `None` when a running refresh already asks all that `family` needs.
    pub(crate) fn begin(&self, family: Option<RouteFamily>) -> Option<RunningRefresh<'_>> {
        let mut running = self.0.lock();
        if running
            .iter()
            .any(|other| other.is_none() || *other == family)
        {
            return None;
        }
        running.push(family);
        Some(RunningRefresh {
            scopes: self,
            family,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn family(id: u32) -> RouteFamily {
        RouteFamily::new(id)
    }

    #[test]
    fn should_skip_a_refresh_that_a_running_one_covers() {
        // Arrange
        let scopes = RefreshScopes::default();
        let _whole = scopes.begin(None);

        // Act
        let started = (
            scopes.begin(Some(family(1))).is_some(),
            scopes.begin(None).is_some(),
        );

        // Assert
        assert_eq!(started, (false, false));
    }

    #[test]
    fn should_refresh_what_the_running_family_does_not_cover() {
        // Arrange
        let scopes = RefreshScopes::default();
        let _hanging = scopes.begin(Some(family(1)));

        // Act
        let started = (
            scopes.begin(Some(family(1))).is_some(),
            scopes.begin(Some(family(2))).is_some(),
            scopes.begin(None).is_some(),
        );

        // Assert
        assert_eq!(started, (false, true, true));
    }

    #[test]
    fn should_clear_a_scope_whose_refresh_panicked() {
        // Arrange
        let scopes = RefreshScopes::default();
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _running = scopes.begin(Some(family(1)));
            panic!("refresh failed");
        }));

        // Act
        let started = scopes.begin(Some(family(1))).is_some();

        // Assert
        assert_eq!((panicked.is_err(), started), (true, true));
    }
}
