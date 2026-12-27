mod kv;
mod lease;
mod notice;
mod queue;
mod rpc;
mod schedule;
mod stream;
mod stream_search;

use fitz_core::runtime::utc::{from_epoch_ms, rfc3339};

pub use kv::kv_events_for_resource;
pub use lease::lease_events_for_resource;
pub(crate) use lease::lease_search;
pub(crate) use notice::{failed_notice_diagnostics, failed_notice_family_response};
pub use notice::{
    notice_delivery_observations, notice_events_for_resource, notice_subscriptions_for_resource,
};
pub(crate) use queue::queue_dead_letters_truncated;
pub use queue::{
    queue_dead_letters_for_resource, queue_events_for_resource, queue_inflight_for_resource,
};
pub(crate) use rpc::rpc_call_observations;
pub use rpc::{rpc_events_for_resource, rpc_pending, rpc_workers_for_operation};
pub(crate) use schedule::schedule_missed_observations;
pub use schedule::{schedule_events_for_resource, schedule_executions_for_resource};
pub use stream::{stream_events_for_resource, stream_records_for_resource};
pub(crate) use stream_search::stream_search;

fn timestamp_ms_to_rfc3339(timestamp_ms: u64) -> String {
    from_epoch_ms(timestamp_ms.cast_signed()).map_or_default(rfc3339)
}
