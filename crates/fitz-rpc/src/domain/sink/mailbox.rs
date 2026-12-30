//! Mailbox-lane routing and the domain actor's message loop.

use super::state_model::{RpcDomain, RpcDomainCommand};
use fitz_core::runtime::reply_wait::{DeliveryReceipt, DeliveryReply};
use fitz_core::runtime::{DeliveryError, Envelope, MailboxSink};

impl MailboxSink for RpcDomain {
    fn admit(
        &self,
        envelope: Envelope,
        reply: DeliveryReply,
    ) -> Result<DeliveryReceipt, DeliveryError> {
        self.deliver_to_family(envelope, false, reply)
    }

    fn deliver(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        DeliveryReply::wait(|reply| self.deliver_to_family(envelope, false, reply))
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        DeliveryReply::wait(|reply| self.deliver_to_family(envelope, true, reply))
    }
}

impl RpcDomain {
    fn deliver_to_family(
        &self,
        envelope: Envelope,
        high_priority: bool,
        reply_tx: DeliveryReply,
    ) -> Result<DeliveryReceipt, DeliveryError> {
        let envelope = self.config.router.retain_session_work(envelope);
        let runtime = &self.family_runtime;
        let family = *envelope.destination().family();
        let command = RpcDomainCommand::Deliver(envelope, reply_tx);
        let lane = if high_priority {
            fitz_core::runtime::FamilyActorLane::Control
        } else {
            fitz_core::runtime::FamilyActorLane::Normal
        };
        runtime
            .try_enqueue(family, lane, command)
            .map_err(fitz_core::runtime::family_actor_enqueue_error_to_delivery_error)?;

        Ok(DeliveryReceipt::Pending(
            super::state_model::RPC_ACTOR_REPLY_TIMEOUT,
        ))
    }
}
