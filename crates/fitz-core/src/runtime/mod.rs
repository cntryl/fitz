// LAYER: RUNTIME (Core Synchronous Engine)
//! Actor runtime and execution model
//!
//! This is the authoritative layer. It contains:
//! - `routing`: Universal addressing model (`RouteFamily`, Route, `RouteAddress`)
//! - `actor`: Actor trait and lifecycle
//! - `mailbox`: Message queuing
//! - `family_actor_pool`: fixed-affinity family scheduling and bounded lanes
//! - `envelope`: Message metadata and routing
//! - `router`: Message delivery infrastructure
//! - `matcher`: Wildcard pattern matching
//! - `subscriptions`: Subscription indexing by route pattern
//!
//! **CRITICAL INVARIANTS:**
//! - 100% synchronous (no async, no Tokio)
//! - No socket I/O
//! - No domain business logic
//! - Receives frames from Session
//! - Returns responses to Session
//!
//! This module is the core of Fitz and must remain pure and deterministic.

pub mod actor;
#[cfg(test)]
mod actor_lifecycle;
pub mod auth_route;
pub mod cleanup_guard;
pub mod client_frame;
pub mod clock;
pub mod context;
pub mod domain_event;
pub mod domain_manifest;
pub mod envelope;
pub mod family_actor_pool;
mod family_counts;
pub mod ingress_support;
pub mod last_answer;
pub mod mailbox;
pub mod matcher;
mod periodic_permit;
pub mod reply_wait;
pub mod router;
pub mod routing;
/// Actor-spawning fixture used only by unit tests; production uses family
/// actor pools directly.
#[cfg(test)]
pub mod scheduler;
pub mod subscriptions;
pub mod supervision;
pub mod utc;

// Re-export commonly used types
pub use actor::{Actor, ActorError, ActorId, ActorRef, ActorState, Context, SendError};
pub use cleanup_guard::{session_cleanup_id, CleanedUpSessions, SessionScoped};
pub use client_frame::{ClientChannel, ClientFrameMeta, EncodedClientFrame, SessionCloseRequest};
pub use clock::{
    epoch_ms_to_instant_with_reference, instant_to_epoch_ms_with_reference, Clock, SystemClock,
};
pub use context::{Timer, TimerId, TimerManager};
pub use domain_event::{DomainPublishEvent, SessionCleanup};
pub use domain_manifest::{DomainDescriptor, DomainKind};
pub use envelope::{Envelope, MessageId};
pub use family_actor_pool::family_actor_enqueue_error_to_delivery_error;
pub use family_actor_pool::{
    family_shard_affinity, shard_count_for_family_count, AdminReply, FamilyActorEnqueueError,
    FamilyActorIngress, FamilyActorLane, FamilyActorPool, FamilyActorPoolError,
    FamilyActorPoolRuntime, FamilyActorShard, FamilyActorWork, RefreshReply, RefreshTicket,
    FAMILY_ACTOR_CONTROL_LANE_CAPACITY, FAMILY_ACTOR_NORMAL_LANE_CAPACITY,
};
pub use family_counts::{FamilyCounts, FamilySlot};
pub use last_answer::{GuardedRequest, LastAnswer, FAMILY_FAILED};
pub use mailbox::Mailbox;
pub use matcher::{Pattern, PatternSegment};
pub use periodic_permit::PeriodicPermit;
pub use router::{DeliveryError, MailboxSink, RouteError, Router};
pub use subscriptions::{SubscriptionId, SubscriptionIndex};
pub use supervision::{SupervisionAction, SupervisorStrategy};

mod session_work;
