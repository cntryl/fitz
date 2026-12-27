//! Shared deterministic test utilities.

pub mod clock;
pub mod golden;
pub mod logs;
pub mod stalled_family;

/// The counts a domain has recorded so far, including the open tick.
#[must_use]
pub fn observed_activity(
    activity: &crate::observability::activity::Activity,
    family: crate::runtime::routing::RouteFamily,
) -> Option<[u64; 2]> {
    activity.observed_counts(family)
}

#[cfg(feature = "bench-support")]
pub mod stress;

#[cfg(feature = "bench-support")]
pub mod stress_config;

pub mod frames;

#[cfg(feature = "bench-support")]
pub mod operations;
