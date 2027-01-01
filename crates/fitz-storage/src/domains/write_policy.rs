//! Fitz write guarantees, independent of the storage engine's option types.

/// Explicit persistence policy. There is no default: callers must choose the
/// acknowledgement guarantee appropriate for the configured storage mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WritePolicy {
    /// Wait for the local WAL to be synced. For local storage only.
    Sync,
    /// Write the local WAL without waiting for fsync. For local storage only.
    Buffered,
    /// Write the local WAL without waiting for fsync or the upload, which follow
    /// in the background. For cloud storage only.
    CloudBuffered,
    /// Wait for the local WAL to be synced, and upload it in the background.
    CloudAsync,
    /// Wait for the write to reach cloud storage before acknowledging it.
    CloudStrict,
}

impl WritePolicy {
    #[must_use]
    pub const fn is_cloud(self) -> bool {
        matches!(
            self,
            Self::CloudBuffered | Self::CloudAsync | Self::CloudStrict
        )
    }

    /// The weaker policy used for best-effort bookkeeping written alongside
    /// data committed under `self`: cloud policies keep cloud persistence
    /// asynchronously, local policies buffer the WAL.
    #[must_use]
    pub const fn buffered_companion(self) -> Self {
        match self {
            Self::CloudBuffered | Self::CloudAsync | Self::CloudStrict => Self::CloudAsync,
            Self::Sync | Self::Buffered => Self::Buffered,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::WritePolicy;

    #[test]
    fn should_pair_cloud_policies_with_cloud_async_companion() {
        // Arrange
        let policies = [
            WritePolicy::Sync,
            WritePolicy::Buffered,
            WritePolicy::CloudBuffered,
            WritePolicy::CloudAsync,
            WritePolicy::CloudStrict,
        ];

        // Act
        let companions = policies.map(WritePolicy::buffered_companion);

        // Assert
        assert_eq!(
            companions,
            [
                WritePolicy::Buffered,
                WritePolicy::Buffered,
                WritePolicy::CloudAsync,
                WritePolicy::CloudAsync,
                WritePolicy::CloudAsync,
            ]
        );
    }
}
