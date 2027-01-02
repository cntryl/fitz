use crate::domain::RpcClientResponseBody;
/// The answer, whether admin rows changed, and whether the request failed.
pub(super) type RpcDeliveryOutcome = (Option<RpcClientResponseBody>, bool, bool);
use fitz_core::runtime::routing::{Route, RouteAddress, RouteFamily};
use fitz_core::runtime::{Envelope, FamilyActorPoolRuntime, Router};
use rustc_hash::FxBuildHasher;
use std::cmp::Ordering as HeapOrdering;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize};
use std::sync::Arc;
use std::time::{Duration, Instant};

pub(super) type RpcFastMap<K, V> = HashMap<K, V, FxBuildHasher>;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(super) struct RpcCorrelationKey {
    pub(super) family: RouteFamily,
    pub(super) correlation_id: uuid::Uuid,
}

mod constants;
mod expiration;
mod pending_table;
mod registration_table;
mod requests;
mod route_state;
mod route_turns;
mod sink;
mod snapshot;
mod state;
mod worker;

#[cfg(test)]
pub(super) use constants::RPC_MSG_TYPE_RESPONSE;
pub(super) use constants::{
    RPC_ACTOR_REPLY_TIMEOUT, RPC_ADMIN_SNAPSHOT_INTERVAL_US, RPC_BACKPRESSURE_ERROR,
    RPC_BUDGET_EXPIRED_ERROR, RPC_CANCELLATION_CLOSE_RETRY_INTERVAL,
    RPC_CORRELATION_NOT_FOUND_ERROR, RPC_DEFAULT_CANCELLATION_GRACE, RPC_DEFAULT_REQUEST_TIMEOUT,
    RPC_DEFAULT_ROUTE_PENDING_CAPACITY, RPC_DUPLICATE_CORRELATION_ERROR, RPC_FAMILY_FAILED_ERROR,
    RPC_INVALID_SEQUENCE_ERROR, RPC_MAX_CANCELLATION_GRACE_DEFERRAL, RPC_MAX_PENDING_REQUESTS,
    RPC_MAX_TIMEOUT_SWEEP_INTERVAL, RPC_MIN_TIMEOUT_SWEEP_INTERVAL, RPC_MSG_TYPE_CANCELLATION,
    RPC_MSG_TYPE_REQUEST, RPC_NO_WORKERS_ERROR, RPC_REQUEST_TOO_LARGE_ERROR,
    RPC_RESPONSE_UNDELIVERABLE_ERROR, RPC_TIMEOUT_ERROR, RPC_WORKER_NOT_FOUND_ERROR,
    RPC_WRONG_WORKER_ERROR,
};
pub(super) use expiration::{rpc_timeout_sweep_interval, ExpiringPendingRequest};
pub(super) use pending_table::{RpcPendingResponseDisposition, RpcPendingTable};
pub(super) use registration_table::RegistrationTable;
#[cfg(test)]
pub(super) use registration_table::WORKER_CHECKS;
pub(super) use requests::{
    RpcCallEnd, RpcCallPhase, RpcCancellationAckDisposition, RpcCancellationDisposition,
    RpcEndedCall, RpcPendingCleanupResult, RpcPendingDispatchInfo, RpcPendingErrorDelivery,
    RpcPendingRequest, RpcPendingRequestInit, RpcPendingTimeoutResult, RpcQueuedDispatch,
    RpcQueuedRequest, RpcRequestDispatch, RpcRequestRejection, RpcSessionCleanupResult,
    RpcWorkerCancellation, RpcWorkerCleanupResult,
};
pub(super) use route_state::RpcRouteState;
pub(super) use route_turns::RouteTurns;
pub use sink::RpcDomain;
pub(super) use sink::{
    RpcDomainCommand, RpcDomainConfig, RpcFamilyRuntime, RpcFamilyState, RpcLiveCounts,
};
pub(super) use snapshot::rpc_admin_snapshot_due;
#[cfg(test)]
pub(super) use state::RpcDispatchState;
pub(super) use state::{RpcRequestState, RpcResponseState, RpcState, RpcWorkerRegistration};
#[cfg(test)]
pub(super) use worker::ROUTE_CHECKS;
pub(super) use worker::{RpcRegistrationId, RpcWorker, RpcWorkerDispatch, RpcWorkerKey};
