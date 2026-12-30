use super::{DeliveryError, Envelope, MailboxSink, NoticeDomain};
use fitz_core::runtime::reply_wait::{DeliveryReceipt, DeliveryReply};

impl MailboxSink for NoticeDomain {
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
