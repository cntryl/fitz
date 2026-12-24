//! Environment lookups for broker configuration.
//!
//! Configuration is read through these functions so that a test can replace
//! values for its own thread. No test has to change the process environment,
//! which parallel tests read.

use std::env::VarError;
use std::ffi::OsString;

/// Looks up a variable as [`std::env::var`] does.
pub(crate) fn var(key: &str) -> Result<String, VarError> {
    var_os(key)
        .ok_or(VarError::NotPresent)?
        .into_string()
        .map_err(VarError::NotUnicode)
}

/// Looks up a variable as [`std::env::var_os`] does.
pub(crate) fn var_os(key: &str) -> Option<OsString> {
    #[cfg(test)]
    if let Some(replacement) = fixture::replacement(key) {
        return match replacement {
            fixture::Replacement::Value(value) => Some(value),
            fixture::Replacement::Absent => None,
        };
    }
    std::env::var_os(key)
}

#[cfg(test)]
pub(crate) mod fixture {
    use std::cell::RefCell;
    use std::collections::HashMap;
    use std::ffi::{OsStr, OsString};

    /// What a lookup on this thread finds instead of the process environment.
    #[derive(Clone)]
    pub(super) enum Replacement {
        Value(OsString),
        Absent,
    }

    type Replacements = HashMap<String, Replacement>;

    thread_local! {
        static REPLACEMENTS: RefCell<Replacements> = RefCell::default();
    }

    /// Puts this thread's lookups back as they were when dropped.
    #[must_use]
    pub(crate) struct Scope(Replacements);

    impl Drop for Scope {
        fn drop(&mut self) {
            REPLACEMENTS.set(std::mem::take(&mut self.0));
        }
    }

    pub(crate) fn scope() -> Scope {
        Scope(REPLACEMENTS.with_borrow(Clone::clone))
    }

    /// Gives `key` a value for lookups on this thread.
    pub(crate) fn set(key: &str, value: impl AsRef<OsStr>) {
        let value = Replacement::Value(value.as_ref().to_os_string());
        REPLACEMENTS.with_borrow_mut(|all| all.insert(key.to_string(), value));
    }

    /// Makes `key` absent for lookups on this thread.
    pub(crate) fn remove(key: &str) {
        REPLACEMENTS.with_borrow_mut(|all| all.insert(key.to_string(), Replacement::Absent));
    }

    pub(super) fn replacement(key: &str) -> Option<Replacement> {
        REPLACEMENTS.with_borrow(|all| all.get(key).cloned())
    }
}
