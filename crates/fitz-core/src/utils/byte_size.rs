//! Byte limits whose input unit is part of the environment key.

use std::env::VarError;

/// Units supported by broker size settings.
pub enum ByteSizeUnit {
    Kib,
    Mib,
}

impl ByteSizeUnit {
    /// Reads a whole-number size and converts it to bytes. An absent setting yields `None`.
    ///
    /// # Errors
    /// Returns an error if the value is malformed, overflows, or is below the minimum.
    pub fn read<T: TryFrom<u64>>(
        self,
        key: &str,
        lookup: impl FnOnce(&str) -> Result<String, VarError>,
        minimum: u64,
    ) -> Result<Option<T>, String> {
        let invalid = || format!("{key} must be an unsigned integer without a unit suffix");
        let raw = match lookup(key) {
            Ok(value) => value,
            Err(VarError::NotPresent) => return Ok(None),
            Err(VarError::NotUnicode(_)) => return Err(invalid()),
        };
        let value = raw.trim().parse::<u64>().map_err(|_| invalid())?;
        if value < minimum {
            return Err(format!("{key} must be at least {minimum}"));
        }
        let bytes_per_unit = match self {
            Self::Kib => 1024,
            Self::Mib => 1024 * 1024,
        };
        value
            .checked_mul(bytes_per_unit)
            .and_then(|bytes| T::try_from(bytes).ok())
            .map(Some)
            .ok_or_else(|| format!("{key} is too large"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_convert_whole_mib_to_bytes() {
        // Arrange
        let lookup = |_: &str| Ok("256".to_owned());

        // Act
        let bytes = ByteSizeUnit::Mib
            .read::<u64>("SIZE_MIB", lookup, 1)
            .unwrap();

        // Assert
        assert_eq!(bytes, Some(268_435_456));
    }

    #[test]
    fn should_reject_units_in_a_scaled_value() {
        // Arrange
        let lookup = |_: &str| Ok("256MiB".to_owned());

        // Act
        let error = ByteSizeUnit::Mib
            .read::<u64>("SIZE_MIB", lookup, 1)
            .unwrap_err();

        // Assert
        assert!(error.contains("SIZE_MIB"));
    }

    #[test]
    fn should_reject_overflow_after_scaling() {
        // Arrange
        let lookup = |_: &str| Ok("18446744073709551615".to_owned());

        // Act
        let result = ByteSizeUnit::Mib.read::<u64>("SIZE_MIB", lookup, 1);

        // Assert
        assert!(result.is_err());
    }
}
