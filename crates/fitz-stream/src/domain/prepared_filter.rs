use super::protocol::{
    StreamClientError, StreamClientErrorKind, StreamFilterClause, StreamFilterSet,
};
use bytes::Bytes;
use fitz_core::protocol::payload_codec::PayloadDecoder;
use std::collections::HashSet;

pub(super) const MAX_FILTER_BYTES: usize = 256 * 1024;
const MAX_TERMS: usize = 8192;

pub(crate) struct PreparedFilter {
    pub(super) encoding: Bytes,
    excluded: HashSet<Bytes>,
    residual: StreamFilterSet,
}

#[derive(Clone, Copy)]
pub(crate) enum ReadPredicate<'a> {
    Inline(&'a StreamFilterSet),
    Registered(&'a PreparedFilter),
}

impl ReadPredicate<'_> {
    pub(super) fn matches(self, discriminator: Option<&str>) -> bool {
        match self {
            Self::Inline(filter) => filter.matches(discriminator),
            Self::Registered(filter) => {
                !filter
                    .excluded
                    .contains(discriminator.unwrap_or("").as_bytes())
                    && filter.residual.matches(discriminator)
            }
        }
    }
}

struct FilterFootprint {
    terms: usize,
    excluded: usize,
    residual_bytes: usize,
}

/// Walk the existing clause encoding, either to validate and size it or to build
/// the matcher after admission. The only scratch vector is for a bounded `AnyOf`.
fn scan(
    bytes: &[u8],
    mut visit: impl FnMut(BorrowedClause<'_>),
) -> Result<FilterFootprint, StreamClientError> {
    if bytes.len() > MAX_FILTER_BYTES {
        return Err(limit_error());
    }
    let mut decoder = PayloadDecoder::new(bytes);
    let clauses = StreamFilterSet::decode_header(&mut decoder).map_err(|error| {
        let kind = if error.contains("missing marker") {
            StreamClientErrorKind::FilterUnsupportedVersion
        } else {
            StreamClientErrorKind::FilterInvalidPayload
        };
        StreamClientError::new(kind, error)
    })?;
    let mut sizes = FilterFootprint {
        terms: clauses,
        excluded: 0,
        residual_bytes: 0,
    };
    if clauses > MAX_TERMS {
        return Err(limit_error());
    }
    for _ in 0..clauses {
        let tag = decoder.get_u8().map_err(invalid)?;
        let clause = match tag {
            0..=2 => {
                let value = decoder.get_string_ref().map_err(invalid)?;
                if tag == 1 {
                    sizes.excluded += 1;
                    BorrowedClause::Excluded(value)
                } else {
                    sizes.residual_bytes += value.len();
                    BorrowedClause::Single {
                        value,
                        prefix: tag == 2,
                    }
                }
            }
            3 => {
                let count =
                    StreamFilterClause::decode_any_of_count(&mut decoder).map_err(invalid)?;
                sizes.terms += count;
                if sizes.terms > MAX_TERMS {
                    return Err(limit_error());
                }
                let mut values = Vec::with_capacity(count);
                for _ in 0..count {
                    let value = decoder.get_string_ref().map_err(invalid)?;
                    sizes.residual_bytes += value.len();
                    values.push(value);
                }
                BorrowedClause::AnyOf(values)
            }
            _ => return Err(invalid(format!("Unknown stream filter clause {tag}"))),
        };
        visit(clause);
    }
    if !decoder.is_complete() {
        return Err(invalid(
            "decode stream filter set: trailing bytes".to_string(),
        ));
    }
    Ok(sizes)
}

enum BorrowedClause<'a> {
    Excluded(&'a str),
    Single { value: &'a str, prefix: bool },
    AnyOf(Vec<&'a str>),
}

pub(super) fn limit_error() -> StreamClientError {
    StreamClientError::new(
        StreamClientErrorKind::FilterRegistrationLimit,
        "Stream read filter registration limit exceeded",
    )
}

fn invalid(message: String) -> StreamClientError {
    StreamClientError::new(StreamClientErrorKind::FilterInvalidPayload, message)
}

pub(super) struct FilterAdmission {
    pub(super) charge: usize,
    excluded: usize,
}

impl FilterAdmission {
    pub(super) fn inspect(bytes: &[u8]) -> Result<Self, StreamClientError> {
        let stats = scan(bytes, |_| {})?;
        Ok(Self {
            charge: bytes.len()
                + stats.residual_bytes
                + 96 * stats.terms
                + fitz_core::utils::route_shape::MAX_ROUTE_BYTES
                + 1024,
            excluded: stats.excluded,
        })
    }

    pub(super) fn prepare(self, bytes: &[u8]) -> Result<PreparedFilter, StreamClientError> {
        let encoding = Bytes::copy_from_slice(bytes);
        let mut excluded = HashSet::with_capacity(self.excluded);
        let mut residual = StreamFilterSet::default();
        scan(&encoding, |clause| match clause {
            BorrowedClause::Excluded(value) => {
                excluded.insert(encoding.slice_ref(value.as_bytes()));
            }
            BorrowedClause::Single { value, prefix } => residual.clauses.push(if prefix {
                StreamFilterClause::StartsWith(value.to_owned())
            } else {
                StreamFilterClause::Equals(value.to_owned())
            }),
            BorrowedClause::AnyOf(values) => residual.clauses.push(StreamFilterClause::AnyOf(
                values.into_iter().map(str::to_owned).collect(),
            )),
        })?;
        Ok(PreparedFilter {
            encoding,
            excluded,
            residual,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_match_the_inline_filter_for_mixed_clauses() {
        // Arrange
        let inline = StreamFilterSet {
            clauses: vec![
                StreamFilterClause::StartsWith("order.".into()),
                StreamFilterClause::AnyOf(vec!["order.old".into(), "order.new".into()]),
                StreamFilterClause::NotEquals("order.old".into()),
            ],
        };
        let values = [
            None,
            Some(""),
            Some("order.old"),
            Some("order.new"),
            Some("order.unseen"),
        ];
        let bytes = inline.encode();

        // Act
        let compiled = FilterAdmission::inspect(&bytes)
            .unwrap()
            .prepare(&bytes)
            .unwrap();
        let actual = values.map(|value| ReadPredicate::Registered(&compiled).matches(value));

        // Assert
        assert_eq!(actual, values.map(|value| inline.matches(value)));
    }

    #[test]
    fn should_bound_nested_filter_terms() {
        // Arrange
        let filter = StreamFilterSet {
            clauses: vec![StreamFilterClause::AnyOf(vec![String::new(); MAX_TERMS])],
        };

        // Act
        let result = FilterAdmission::inspect(&filter.encode());

        // Assert
        assert!(
            matches!(result, Err(error) if error.kind == StreamClientErrorKind::FilterRegistrationLimit)
        );
    }

    #[test]
    fn should_bound_filter_payload_bytes_before_compiling() {
        // Arrange
        let filter = StreamFilterSet {
            clauses: vec![StreamFilterClause::NotEquals("x".repeat(MAX_FILTER_BYTES))],
        };

        // Act
        let result = FilterAdmission::inspect(&filter.encode());

        // Assert
        assert!(
            matches!(result, Err(error) if error.kind == StreamClientErrorKind::FilterRegistrationLimit)
        );
    }
}

#[cfg(all(test, feature = "benchkit"))]
mod benchmark {
    use super::*;
    use std::hint::black_box;
    use std::time::{Duration, Instant};

    fn measure(predicate: ReadPredicate<'_>, last: &str) -> Duration {
        let start = Instant::now();
        for _ in 0..50_000 {
            for discriminator in [None, Some("unknown-event-v2"), Some(last)] {
                black_box(predicate.matches(black_box(discriminator)));
            }
        }
        start.elapsed()
    }

    #[test]
    #[ignore = "run explicitly in the release profile to measure matcher speed"]
    fn should_accelerate_large_exact_exclusion_sets() {
        // Arrange
        let values: Vec<_> = (0..1670)
            .map(|index| format!("bench.events.projection{index:04}.excluded-version.v1"))
            .collect();
        let inline = StreamFilterSet {
            clauses: values
                .iter()
                .cloned()
                .map(StreamFilterClause::NotEquals)
                .collect(),
        };
        let encoding = inline.encode();
        let compiled = FilterAdmission::inspect(&encoding)
            .unwrap()
            .prepare(&encoding)
            .unwrap();
        let last = values.last().unwrap();

        // Act
        let inline = measure(ReadPredicate::Inline(&inline), last);
        let prepared = measure(ReadPredicate::Registered(&compiled), last);
        let speedup = inline.as_secs_f64() / prepared.as_secs_f64();

        // Assert
        println!(
            "150000 matcher calls: inline={inline:?} prepared={prepared:?} speedup={speedup:.2}x"
        );
        assert!(speedup >= 5.0, "expected at least a 5× speedup");
    }
}
