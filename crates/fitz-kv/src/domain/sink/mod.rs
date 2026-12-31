//! KV runtime sink, admin façade, and behavior-focused internal modules.

mod admin;
mod cleanup;
mod cloud_commits;
mod commands;
mod deferral;
mod delivery;
mod drop_scope;
mod inventory_repair;
mod lifecycle;
mod locks;
mod mailbox;
mod maintenance;
mod observability;
mod operations;
mod parked_commits;
mod responses;
mod state;
mod subscriptions;
#[cfg(test)]
mod test_support;
mod transactions;
mod unsettled_writes;
mod waiting_requests;
#[cfg(test)]
mod write_policy;

pub use admin::{AdminKvPrefixScanResult, AdminKvRowsError, AdminKvRowsRequest, AdminKvRowsResult};
pub(super) use locks::KvResourceLockKey;
pub use state::KvDomain;

#[cfg(test)]
mod tests;
