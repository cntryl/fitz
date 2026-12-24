//! Mailbox-lane routing and the domain actor's message loop.

use super::state_model::{RpcDomain, RpcDomainCommand, RPC_MSG_TYPE_REQUEST};
use crate::domain::protocol::RpcClientRequestIngress;
use fitz_core::runtime::{DeliveryError, Envelope, MailboxSink};
use std::time::Instant;

/// Arrival of the call that a client message asks for.
fn call_arrival(envelope: &Envelope) -> Option<Instant> {
    let ingress = envelope.payload::<RpcClientRequestIngress>()?;
    (ingress.request.meta.message_type == RPC_MSG_TYPE_REQUEST).then_some(ingress.received_at)
}

impl MailboxSink for RpcDomain {
    fn deliver(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.deliver_with_priority(envelope, false)
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.deliver_with_priority(envelope, true)
    }
}

impl RpcDomain {
    fn deliver_with_priority(
        &self,
        envelope: Envelope,
        high_priority: bool,
    ) -> Result<(), DeliveryError> {
        self.deliver_to_family(envelope, high_priority)
    }
}

impl RpcDomain {
    fn deliver_to_family(
        &self,
        envelope: Envelope,
        high_priority: bool,
    ) -> Result<(), DeliveryError> {
        let envelope = self.config.router.retain_session_work(envelope);
        let runtime = &self.family_runtime;
        let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
        let family = *envelope.destination().family();
        let call_arrival = call_arrival(&envelope);
        let command = RpcDomainCommand::Deliver(envelope, reply_tx);
        let lane = if high_priority {
            fitz_core::runtime::FamilyActorLane::Control
        } else {
            fitz_core::runtime::FamilyActorLane::Normal
        };
        runtime
            .try_enqueue(family, lane, command)
            .map_err(fitz_core::runtime::family_actor_enqueue_error_to_delivery_error)
            .inspect_err(|error| self.count_call_of_stopped_family(error, call_arrival))?;

        reply_rx
            .recv_timeout(super::state_model::RPC_ACTOR_REPLY_TIMEOUT)
            .unwrap_or_else(|error| {
                let error = fitz_core::runtime::reply_wait::map_reply_wait_error(error);
                self.count_call_of_stopped_family(&error, call_arrival);
                Err(error)
            })
    }

    /// Count a call that no actor will handle, because the family has failed or
    /// stopped, before the call arrived or while it waited in the mailbox.
    ///
    /// A full lane is no refusal yet: ingress tries again, and counts the call
    /// if it gives up. After a timeout the actor can still handle the call, and
    /// counts it then.
    fn count_call_of_stopped_family(&self, error: &DeliveryError, call_arrival: Option<Instant>) {
        if let (DeliveryError::ActorStopped, Some(metrics), Some(received_at)) =
            (error, &self.config.metrics, call_arrival)
        {
            metrics.record_refused_request(received_at);
        }
    }
}
