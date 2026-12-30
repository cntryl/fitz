use fitz_core::protocol::payload_codec::{PayloadDecoder, PayloadEncoder};
use serde::{Deserialize, Serialize};

/// Simple discriminator predicate supported by the stream broker.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum StreamFilterClause {
    Equals(String),
    NotEquals(String),
    StartsWith(String),
    AnyOf(Vec<String>),
}

impl StreamFilterClause {
    fn encode_into(&self, enc: &mut PayloadEncoder) {
        match self {
            Self::Equals(value) => {
                enc.put_u8(0);
                enc.put_string(value);
            }
            Self::NotEquals(value) => {
                enc.put_u8(1);
                enc.put_string(value);
            }
            Self::StartsWith(prefix) => {
                enc.put_u8(2);
                enc.put_string(prefix);
            }
            Self::AnyOf(values) => {
                enc.put_u8(3);
                enc.put_u32(u32::try_from(values.len()).unwrap_or(u32::MAX));
                for value in values {
                    enc.put_string(value);
                }
            }
        }
    }

    fn try_decode(dec: &mut PayloadDecoder) -> Result<Self, String> {
        match dec.get_u8()? {
            0 => Ok(Self::Equals(dec.get_string()?)),
            1 => Ok(Self::NotEquals(dec.get_string()?)),
            2 => Ok(Self::StartsWith(dec.get_string()?)),
            3 => {
                let count = Self::decode_any_of_count(dec)?;
                let mut values = Vec::with_capacity(count);
                for _ in 0..count {
                    values.push(dec.get_string()?);
                }
                Ok(Self::AnyOf(values))
            }
            other => Err(format!("Unknown stream filter clause {other}")),
        }
    }

    pub(super) fn decode_any_of_count(dec: &mut PayloadDecoder<'_>) -> Result<usize, String> {
        let count = usize::try_from(dec.get_u32()?)
            .map_err(|_| "decode stream filter clause: invalid AnyOf count".to_string())?;
        if count > dec.remaining() / 4 {
            return Err("decode stream filter clause: impossible AnyOf count".to_string());
        }
        Ok(count)
    }

    pub(super) fn matches(&self, discriminator: &str) -> bool {
        match self {
            Self::Equals(value) => discriminator == value,
            Self::NotEquals(value) => discriminator != value,
            Self::StartsWith(prefix) => discriminator.starts_with(prefix),
            Self::AnyOf(values) => values.iter().any(|value| value == discriminator),
        }
    }
}

/// Conjunctive set of discriminator clauses.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct StreamFilterSet {
    pub clauses: Vec<StreamFilterClause>,
}

impl StreamFilterSet {
    pub(super) const VERSION_MARKER: [u8; 2] = [0, 0xF1];

    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut enc = PayloadEncoder::with_capacity(2 + 4 + self.clauses.len() * 8);
        enc.put_u8(Self::VERSION_MARKER[0]);
        enc.put_u8(Self::VERSION_MARKER[1]);
        enc.put_u32(u32::try_from(self.clauses.len()).unwrap_or(u32::MAX));
        for clause in &self.clauses {
            clause.encode_into(&mut enc);
        }
        enc.finish()
    }

    /// # Errors
    ///
    /// Returns an error when the byte payload is missing the version marker,
    /// contains malformed clauses, or has trailing bytes.
    pub fn try_decode(bytes: &[u8]) -> Result<Self, String> {
        let mut dec = PayloadDecoder::new(bytes);
        let clause_count = Self::decode_header(&mut dec)?;
        let mut clauses = Vec::with_capacity(clause_count);
        for _ in 0..clause_count {
            clauses.push(StreamFilterClause::try_decode(&mut dec)?);
        }

        if !dec.is_complete() {
            return Err("decode stream filter set: trailing bytes".to_string());
        }

        Ok(Self { clauses })
    }

    pub(super) fn decode_header(dec: &mut PayloadDecoder<'_>) -> Result<usize, String> {
        let marker0 = dec.get_u8()?;
        let marker1 = dec.get_u8()?;
        if [marker0, marker1] != Self::VERSION_MARKER {
            return Err("decode stream filter set: missing marker".to_string());
        }

        let clause_count = usize::try_from(dec.get_u32()?)
            .map_err(|_| "decode stream filter set: invalid clause count".to_string())?;
        if clause_count > dec.remaining() {
            return Err("decode stream filter set: impossible clause count".to_string());
        }
        Ok(clause_count)
    }

    #[must_use]
    pub fn matches(&self, discriminator: Option<&str>) -> bool {
        let discriminator = discriminator.unwrap_or("");
        self.clauses
            .iter()
            .all(|clause| clause.matches(discriminator))
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.clauses.is_empty()
    }
}
