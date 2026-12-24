// LAYER: API (Edge/Transport)
//! Edge API surfaces
//!
//! This layer owns:
//! - Tokio async I/O
//! - Socket accept loops
//! - Protocol framing (TCP length-prefix, WebSocket)
//! - Runtime ingress edge coordination
//! - Forwarding framed bytes into the synchronous core
//!
//! Transport handlers in this layer MUST NOT:
//! - Route messages
//! - Create envelopes
//! - Inspect permissions
//! - Contain domain logic
//!
//! `runtime_ingress` is the explicit async edge boundary that performs
//! authentication, authorization, cleanup dispatch, and bounded delivery into
//! the synchronous runtime/domain core.

pub mod admin;
pub(crate) mod authentication;
pub mod background;
mod broker;
mod broker_shutdown;
pub(crate) mod buffer_budget;
pub mod handlers;
pub mod http;
pub mod ingress;
pub mod jwks;
pub mod mcp;
pub mod origin;
pub mod outbound;
pub(crate) mod request_telemetry;
pub mod runtime_ingress;
mod schedule_repair;
pub mod session;
pub mod tcp;
pub(crate) mod workload_identity;

/// Run the broker transport runtime to completion.
///
/// # Errors
/// Returns startup, listener, storage, or shutdown failures.
pub fn run(config: crate::boot::BootConfig) -> crate::boot::BootResult<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(broker::boot(config))
}

pub use schedule_repair::repair_schedules;
pub(crate) mod storage_runtime;
