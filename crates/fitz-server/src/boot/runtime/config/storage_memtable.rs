use super::env::env_non_empty;
use super::ENV_STORAGE_MEMTABLE_BYTES;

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
        let Some(value) = env_non_empty(ENV_STORAGE_MEMTABLE_BYTES) else {
            return Self::Auto;
        };

        match value.parse::<usize>() {
            Ok(0) => Self::Invalid {
                reason: format!("{ENV_STORAGE_MEMTABLE_BYTES} must be greater than 0"),
            },
            Ok(bytes) => Self::Bytes(bytes),
            Err(_) => Self::Invalid {
                reason: format!(
                    "{ENV_STORAGE_MEMTABLE_BYTES} must be an unsigned integer byte count"
                ),
            },
        }
    }

    pub(super) fn validate(&self) -> Result<(), String> {
        match self {
            Self::Bytes(0) => Err(format!(
                "{ENV_STORAGE_MEMTABLE_BYTES} must be greater than 0"
            )),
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
