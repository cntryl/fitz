//! Replay and purge of dead letters for the admin API.

use super::model::{QueueDomain, QueueDomainCommand};
use crate::domain::actor::QUEUE_ACTOR_REPLY_TIMEOUT;
use crate::domain::{MessageId, QueueKey};
use fitz_core::runtime::DeliveryError;

/// Why a replay or purge has no result. The text of each error says whether
/// the message can have changed.
#[derive(Debug, PartialEq, Eq)]
pub enum QueueDeadLetterError {
    DomainUnavailable,
    /// The family did not take the command, so nothing changed.
    NotStarted(DeliveryError),
    /// The family did not answer in time and may still carry out the command,
    /// or storage did not confirm the change.
    OutcomeUnknown,
    /// The command failed before storage took the change, or storage refused
    /// it.
    NothingChanged(String),
}

impl std::fmt::Display for QueueDeadLetterError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DomainUnavailable => {
                formatter.write_str("Queue domain is not initialized; nothing changed")
            }
            Self::NotStarted(error) => write!(
                formatter,
                "Queue dead-letter command was not started; nothing changed: {error}"
            ),
            Self::OutcomeUnknown => formatter.write_str(
                "Queue dead-letter outcome is unknown: the change was not confirmed and may still \
                 take effect; inspect the message before trying again",
            ),
            Self::NothingChanged(reason) => write!(
                formatter,
                "Queue dead-letter command failed; nothing changed: {reason}"
            ),
        }
    }
}

impl std::error::Error for QueueDeadLetterError {}

impl QueueDomain {
    /// Replays a dead-lettered message back into its queue.
    ///
    /// # Errors
    ///
    /// Returns an error when the queue domain actor cannot process the command or
    /// the replay fails.
    pub fn replay_dead_letter(
        &self,
        key: &QueueKey,
        id: MessageId,
    ) -> Result<bool, QueueDeadLetterError> {
        self.send_dead_letter_command(key, |reply| {
            QueueDomainCommand::ReplayDeadLetter(key.clone(), id, reply)
        })
    }

    /// Permanently removes a dead-lettered message from its queue.
    ///
    /// # Errors
    ///
    /// Returns an error when the queue domain actor cannot process the command or
    /// the purge fails.
    pub fn purge_dead_letter(
        &self,
        key: &QueueKey,
        id: MessageId,
    ) -> Result<bool, QueueDeadLetterError> {
        self.send_dead_letter_command(key, |reply| {
            QueueDomainCommand::PurgeDeadLetter(key.clone(), id, reply)
        })
    }

    fn send_dead_letter_command(
        &self,
        key: &QueueKey,
        build_command: impl FnOnce(
            crossbeam_channel::Sender<Result<bool, QueueDeadLetterError>>,
        ) -> QueueDomainCommand,
    ) -> Result<bool, QueueDeadLetterError> {
        let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
        self.family_runtime
            .try_enqueue(
                key.family,
                fitz_core::runtime::FamilyActorLane::Control,
                build_command(reply_tx),
            )
            .map_err(|error| {
                QueueDeadLetterError::NotStarted(
                    fitz_core::runtime::family_actor_enqueue_error_to_delivery_error(error),
                )
            })
            .and_then(|()| {
                reply_rx
                    .recv_timeout(QUEUE_ACTOR_REPLY_TIMEOUT)
                    .unwrap_or(Err(QueueDeadLetterError::OutcomeUnknown))
            })
            .inspect_err(|error| {
                tracing::warn!(domain = "queue", queue = ?key, error = %error, "Queue dead-letter command has no result");
            })
    }
}
