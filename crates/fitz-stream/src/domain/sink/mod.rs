mod budget;
mod cleanup;
mod commit_group;
mod compatibility_inventory;
mod deferral;
mod delivery;
mod drop_scope;
mod event_count;
mod facade;
mod family_commands;
mod inventory;
mod live_gauges;
mod mailbox_sink_impl;
mod model;
mod observability;
mod observability_state;
mod projection;
mod read_filters;
mod reads;
mod storage_workers;
pub use read_filters::StreamReadFilterLimits;
mod session_owners;
mod snapshot;
mod subscriptions;
mod tick_recovery;

pub use model::{
    AdminStreamReadRequest, StreamDomain, StreamRuntimeLimits, StreamSinkInitError,
    StreamStorageWriteOptions,
};

#[cfg(test)]
mod tests;

pub use subscriptions::StreamSubscriptionLimits;

/// The payload that the transport edge would send with this extension field.
#[cfg(test)]
fn test_payload(
    message_type: u16,
    core: &[u8],
    field_id: u16,
    value: Option<&bytes::Bytes>,
) -> Vec<u8> {
    use fitz_core::protocol::wire3::extensions::{
        encode_payload, ExtensionDirection, ExtensionField,
    };

    let fields: Vec<_> = value
        .map(|value| ExtensionField { field_id, value })
        .into_iter()
        .collect();
    encode_payload(
        core,
        message_type,
        ExtensionDirection::BrokerToClient,
        &fields,
    )
    .expect("encode test payload")
    .value
    .into_owned()
}
