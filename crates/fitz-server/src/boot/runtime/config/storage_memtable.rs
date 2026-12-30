use super::env::positive_mib_from_env;
use super::ENV_STORAGE_MEMTABLE_MIB;

/// Optional storage memtable tuning for the embedded Midge engine.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum StorageMemtableConfig {
    /// Use Midge's storage-mode default.
    #[default]
    Auto,
    /// Requested runtime memtable size in bytes.
    Bytes(usize),
    /// Invalid environment configuration captured for later validation.
    Invalid { reason: String },
}

impl StorageMemtableConfig {
    pub(super) fn from_env() -> Self {
        match positive_mib_from_env(ENV_STORAGE_MEMTABLE_MIB) {
            Ok(None) => Self::Auto,
            Ok(Some(bytes)) => Self::Bytes(bytes),
            Err(reason) => Self::Invalid { reason },
        }
    }

    pub(super) fn validate(&self) -> Result<(), String> {
        match self {
            Self::Bytes(0) => Err(format!("{ENV_STORAGE_MEMTABLE_MIB} must be greater than 0")),
            Self::Auto | Self::Bytes(_) => Ok(()),
            Self::Invalid { reason } => Err(reason.clone()),
        }
    }

    #[must_use]
    pub fn bytes(&self) -> Option<usize> {
        match self {
            Self::Bytes(bytes) => Some(*bytes),
            Self::Auto | Self::Invalid { .. } => None,
        }
    }
}
