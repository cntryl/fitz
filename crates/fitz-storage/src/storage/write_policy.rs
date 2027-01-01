//! Translate Fitz guarantees to the current engine only at the storage boundary.

use crate::domains::WritePolicy;
use cntryl_midge::WriteOptions;

impl From<WritePolicy> for WriteOptions {
    fn from(policy: WritePolicy) -> Self {
        match policy {
            WritePolicy::Sync | WritePolicy::CloudStrict => Self::strict(),
            WritePolicy::Buffered | WritePolicy::CloudBuffered => Self::buffered(),
        }
    }
}
