use super::ExtensionError;
use crate::protocol::payload_codec::{PayloadDecoder, PayloadEncoder};

/// HELLO field announcing configured registration limits.
pub const REGISTRATION_LIMITS_FIELD_ID: u16 = 2;

/// Limits for new registrations. Shared capacity does not indicate live usage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RegistrationLimits {
    pub non_stream_total_per_session: u32,
    pub non_stream_wildcards_per_session: u32,
    pub stream_total_per_session: u64,
    pub stream_shared_budget_bytes: u64,
}

impl RegistrationLimits {
    #[must_use]
    pub fn encode(self) -> Vec<u8> {
        let mut encoder = PayloadEncoder::with_capacity(24);
        encoder.put_u32(self.non_stream_total_per_session);
        encoder.put_u32(self.non_stream_wildcards_per_session);
        encoder.put_u64(self.stream_total_per_session);
        encoder.put_u64(self.stream_shared_budget_bytes);
        encoder.finish()
    }

    /// # Errors
    /// Returns an error when the field is truncated or contains trailing bytes.
    pub fn decode(value: &[u8]) -> Result<Self, ExtensionError> {
        let mut decoder = PayloadDecoder::new(value);
        let invalid = |_| ExtensionError::InvalidRegistrationLimits;
        let limits = Self {
            non_stream_total_per_session: decoder.get_u32().map_err(invalid)?,
            non_stream_wildcards_per_session: decoder.get_u32().map_err(invalid)?,
            stream_total_per_session: decoder.get_u64().map_err(invalid)?,
            stream_shared_budget_bytes: decoder.get_u64().map_err(invalid)?,
        };
        if !decoder.is_complete() {
            return Err(ExtensionError::InvalidRegistrationLimits);
        }
        Ok(limits)
    }
}
