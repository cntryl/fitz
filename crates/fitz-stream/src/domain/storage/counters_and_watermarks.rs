#[cfg(any(test, feature = "test-support"))]
use super::OffsetCounterValue;
use super::{
    decode_single_u64_value, decode_two_u64_value, encode_single_u64_value, encode_two_u64_value,
    AreaCounterValue, CompactRealmPageValue, CompressedCompactRealmPageValue, RealmCounterValue,
    ResourceMetaValue, WatermarkValue, COMPRESSED_COMPACT_REALM_PAGE_VALUE_V2_MARKER,
};
use lz4_flex::block::{compress_prepend_size, decompress_size_prepended};

impl CompressedCompactRealmPageValue {
    #[must_use]
    pub fn is_encoded(bytes: &[u8]) -> bool {
        bytes.starts_with(&COMPRESSED_COMPACT_REALM_PAGE_VALUE_V2_MARKER)
    }

    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let compact_page = CompactRealmPageValue {
            records: self.records.clone(),
        };
        let compressed_payload = compress_prepend_size(&compact_page.encode());

        let mut bytes = Vec::with_capacity(2 + compressed_payload.len());
        bytes.extend_from_slice(&COMPRESSED_COMPACT_REALM_PAGE_VALUE_V2_MARKER);
        bytes.extend_from_slice(&compressed_payload);
        bytes
    }

    #[cfg(test)]
    /// # Panics
    ///
    /// Panics when test fixtures contain an invalid compressed page.
    #[must_use]
    pub fn decode(bytes: &[u8]) -> Self {
        Self::try_decode(bytes).expect("deserialize compressed compact realm page value")
    }

    #[must_use]
    pub fn into_compact_realm_page(self) -> CompactRealmPageValue {
        CompactRealmPageValue {
            records: self.records,
        }
    }

    /// # Errors
    ///
    /// Returns an error if the marker is missing, the compressed payload is
    /// absent, decompression fails, or the decoded compact realm page is
    /// invalid.
    pub fn try_decode(bytes: &[u8]) -> Result<Self, String> {
        if !Self::is_encoded(bytes) {
            return Err("decode compressed compact realm page value: missing marker".to_string());
        }
        if bytes.len() <= 2 {
            return Err("decode compressed compact realm page value: payload missing".to_string());
        }

        let decompressed = decompress_size_prepended(&bytes[2..]).map_err(|error| {
            format!("decode compressed compact realm page value: decompress failed: {error}")
        })?;
        let page = CompactRealmPageValue::try_decode(&decompressed)?;

        Ok(Self {
            records: page.records,
        })
    }
}

impl WatermarkValue {
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        encode_single_u64_value(0x01, self.watermark)
    }

    /// # Errors
    ///
    /// Returns an error if `bytes` are not a valid encoded watermark value.
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        Ok(Self {
            watermark: decode_single_u64_value(bytes, 0x01, "decode watermark value")?,
        })
    }
}

pub(crate) fn decode_offset_counter_value(bytes: &[u8]) -> Result<u64, String> {
    decode_single_u64_value(bytes, 0x02, "decode offset counter value")
}

#[cfg(any(test, feature = "test-support"))]
impl OffsetCounterValue {
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        encode_single_u64_value(0x02, self.next_offset)
    }

    /// # Errors
    ///
    /// Returns an error if `bytes` are not a valid encoded offset counter
    /// value.
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        Ok(Self {
            next_offset: decode_offset_counter_value(bytes)?,
        })
    }
}

impl ResourceMetaValue {
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        encode_two_u64_value(0x03, self.next_offset, self.committed_size_bytes)
    }

    /// # Errors
    ///
    /// Returns an error if `bytes` are not a valid encoded resource metadata
    /// value.
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        let (next_offset, committed_size_bytes) =
            decode_two_u64_value(bytes, 0x03, "decode resource metadata value")?;
        Ok(Self {
            next_offset,
            committed_size_bytes,
        })
    }
}

impl AreaCounterValue {
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        encode_single_u64_value(0x04, self.next_offset)
    }

    /// # Errors
    ///
    /// Returns an error if `bytes` are not a valid encoded area counter value.
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        Ok(Self {
            next_offset: decode_single_u64_value(bytes, 0x04, "decode area counter value")?,
        })
    }
}

impl RealmCounterValue {
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        encode_single_u64_value(0x05, self.next_offset)
    }

    /// # Errors
    ///
    /// Returns an error if `bytes` are not a valid encoded realm counter
    /// value.
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        Ok(Self {
            next_offset: decode_single_u64_value(bytes, 0x05, "decode realm counter value")?,
        })
    }
}

/// Create an in-memory Midge database for tests
#[cfg(test)]
#[must_use]
/// # Panics
///
/// Panics if the in-memory test database cannot be created.
pub fn create_test_db() -> std::sync::Arc<cntryl_midge::Engine> {
    use std::sync::Arc;
    Arc::new(
        cntryl_midge::Engine::open(
            cntryl_midge::OpenOptions::in_memory()
                .build()
                .expect("build in-memory test options"),
        )
        .expect("create in-memory db"),
    )
}
