use crate::runtime::DeliveryError;

/// Map a reply-channel wait failure to the `DeliveryError` that actually
/// describes it, instead of collapsing every failure into `ActorStopped`.
///
/// Shared by every domain that waits synchronously on an actor reply (queue,
/// stream, rpc) so the distinction cannot drift back apart: collapsing a
/// timeout into `ActorStopped` reports a busy actor as a dead one, and the
/// ingress layer treats those very differently.
///
/// The message was already accepted into the actor's mailbox by this point
/// (enqueue succeeded), so a wait failure here means one of two distinct
/// things:
/// - `Timeout`: the actor is still alive but did not reply before the
///   deadline (e.g. busy with other work) - busy, not "dead".
///
///   This says nothing about whether the request may be retried. The command
///   was already accepted into the mailbox and may still execute, so callers
///   must treat the outcome as unknown. Only enqueue-time failures
///   (`MailboxFull`/`HighLaneFull`) mean the command was never accepted and
///   are therefore safe to retry.
/// - `Disconnected`: the reply sender was dropped without ever sending,
///   which only happens if the actor stopped (e.g. panicked) while holding
///   this message - genuinely stopped.
#[must_use]
pub fn map_reply_wait_error(error: crossbeam_channel::RecvTimeoutError) -> DeliveryError {
    match error {
        crossbeam_channel::RecvTimeoutError::Timeout => DeliveryError::Timeout,
        crossbeam_channel::RecvTimeoutError::Disconnected => DeliveryError::ActorStopped,
    }
}

/// An accepted delivery either finished inline or left its caller a deadline.
/// Its actor owns the sender until it finishes, even if the caller goes away.
pub enum DeliveryReceipt {
    Complete,
    Pending(std::time::Duration),
}

type Outcome = Result<(), DeliveryError>;
pub struct DeliveryReply(Box<dyn FnOnce(Outcome) + Send>);

impl DeliveryReply {
    pub fn new(observer: impl FnOnce(Outcome) + Send + 'static) -> Self {
        Self(Box::new(observer))
    }

    pub fn send(self, result: Outcome) {
        (self.0)(result);
    }

    /// Synchronous callers include maintenance, control commands and direct domain tests.
    ///
    /// # Errors
    /// Propagates refusal, actor failure or expiry of an accepted delivery.
    pub fn wait(admit: impl FnOnce(Self) -> Result<DeliveryReceipt, DeliveryError>) -> Outcome {
        let (tx, rx) = crossbeam_channel::bounded(1);
        match admit(tx.into())? {
            DeliveryReceipt::Complete => Ok(()),
            DeliveryReceipt::Pending(timeout) => {
                rx.recv_timeout(timeout).map_err(map_reply_wait_error)?
            }
        }
    }
}

impl From<crossbeam_channel::Sender<Outcome>> for DeliveryReply {
    fn from(sender: crossbeam_channel::Sender<Outcome>) -> Self {
        Self::new(move |result| {
            let _ = sender.send(result);
        })
    }
}

#[cfg(test)]
mod reply_wait_error_tests {
    use super::{map_reply_wait_error, DeliveryError};

    #[test]
    fn should_map_reply_wait_timeout_to_timeout_not_actor_stopped() {
        // Arrange
        let error = crossbeam_channel::RecvTimeoutError::Timeout;

        // Act
        let delivery_error = map_reply_wait_error(error);

        // Assert
        assert!(matches!(delivery_error, DeliveryError::Timeout));
    }

    #[test]
    fn should_map_reply_wait_disconnect_to_actor_stopped() {
        // Arrange
        let error = crossbeam_channel::RecvTimeoutError::Disconnected;

        // Act
        let delivery_error = map_reply_wait_error(error);

        // Assert
        assert!(matches!(delivery_error, DeliveryError::ActorStopped));
    }
}
