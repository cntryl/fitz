//! Family-scoped scans that avoid reading other domains' payload ranges.

use crate::utils::storage_key::{prefix_range_end, strip_domain_prefix, DomainKeyspace};
use bytes::Bytes;
use cntryl_midge::{MidgeError, MidgeResult, Query, TransactionApi};
use std::ops::ControlFlow;

enum ScanError {
    Storage(MidgeError),
    Domain(String),
}

impl From<MidgeError> for ScanError {
    fn from(error: MidgeError) -> Self {
        Self::Storage(error)
    }
}

/// Reduce borrowed rows, preserving domain errors and adding context to storage failures.
///
/// # Errors
/// Returns the first scan or callback failure, including loss of read authority.
pub fn try_fold_scan<A>(
    transaction: &impl TransactionApi,
    query: &Query,
    context: &str,
    init: A,
    mut step: impl FnMut(A, &[u8], &[u8]) -> Result<ControlFlow<A, A>, String>,
) -> Result<A, String> {
    transaction
        .try_fold_scan(query, init, |state, key, value| {
            step(state, key, value).map_err(ScanError::Domain)
        })
        .map_err(|error| match error {
            ScanError::Storage(error) => format!("{context}: {error}"),
            ScanError::Domain(message) => message,
        })
}

/// Visit borrowed rows with the same range skips and legacy visibility as
/// [`scan_domain_marker_rows`]. A skipped range resumes on the same snapshot.
///
/// # Errors
/// Returns the first storage or visitor failure. Earlier callbacks may have run.
pub fn visit_domain_marker_rows(
    transaction: &impl TransactionApi,
    domain: DomainKeyspace,
    include_marker: impl Fn(u8) -> bool,
    context: &str,
    visit: impl FnMut(&[u8], &[u8]) -> Result<(), String>,
) -> Result<(), String> {
    let everything = ScanBudget {
        rows: usize::MAX,
        bytes: usize::MAX,
    };
    visit_domain_marker_rows_from(
        transaction,
        domain,
        include_marker,
        context,
        None,
        everything,
        visit,
    )
    .map(|_| ())
}

/// How much one bounded scan may read. Rows that only identify a skipped range
/// count too. The row that spends the budget is still read in full.
#[derive(Debug, Clone, Copy)]
pub struct ScanBudget {
    pub rows: usize,
    pub bytes: usize,
}

/// [`visit_domain_marker_rows`] in bounded parts: start at `start`, stop when
/// the budget is spent, and return the key to continue from. `None` means that
/// the scan reached the end. Each part may use its own snapshot.
///
/// # Errors
/// Returns the first storage or visitor failure. Earlier callbacks may have run.
pub fn visit_domain_marker_rows_from(
    transaction: &impl TransactionApi,
    domain: DomainKeyspace,
    include_marker: impl Fn(u8) -> bool,
    context: &str,
    start: Option<Vec<u8>>,
    mut budget: ScanBudget,
    mut visit: impl FnMut(&[u8], &[u8]) -> Result<(), String>,
) -> Result<Option<Vec<u8>>, String> {
    let mut start = start;
    loop {
        let query = start
            .take()
            .map_or_else(Query::new, |key| Query::new().start_key(Bytes::from(key)));
        let stop = try_fold_scan(transaction, &query, context, None, |_, key, value| {
            budget.rows = budget.rows.saturating_sub(1);
            budget.bytes = budget.bytes.saturating_sub(key.len() + value.len());
            let skipped_to = skip_range(key, domain, &include_marker);
            if skipped_to.is_none() {
                visit(key, value)?;
            }
            let spent = budget.rows == 0 || budget.bytes == 0;
            Ok(match skipped_to {
                Some(end) => ControlFlow::Break(Some(end)),
                None if spent => ControlFlow::Break(Some([key, &[0]].concat())),
                None => ControlFlow::Continue(None),
            })
        })?;
        if stop.is_none() || budget.rows == 0 || budget.bytes == 0 {
            return Ok(stop);
        }
        start = stop;
    }
}

/// Scan owned and unrecognized rows from one transaction snapshot.
///
/// Unrecognized and legacy binary-leading rows remain visible for corruption
/// validation. Foreign realm/domain ranges, including the empty internal
/// realm used by Stream payload blobs, cost one row and a seek.
///
/// # Errors
/// Returns an error if the initial scan cannot be opened. Later scan errors are returned by the iterator.
pub fn scan_domain_rows(
    transaction: &impl TransactionApi,
    domain: DomainKeyspace,
) -> MidgeResult<impl Iterator<Item = MidgeResult<(Bytes, Bytes)>> + '_> {
    scan_domain_marker_rows(transaction, domain, |_| true)
}

/// Scan selected owned row kinds while preserving unknown/legacy namespaces.
/// Non-selected owned kinds are skipped with a range seek.
///
/// # Errors
/// Returns an error if the initial scan cannot be opened. Later scan errors are returned by the iterator.
pub fn scan_domain_marker_rows<'a>(
    transaction: &'a impl TransactionApi,
    domain: DomainKeyspace,
    include_marker: impl Fn(u8) -> bool + 'a,
) -> MidgeResult<impl Iterator<Item = MidgeResult<(Bytes, Bytes)>> + 'a> {
    let mut rows = Some(transaction.scan(&Query::new())?);
    Ok(std::iter::from_fn(move || loop {
        let row = rows.as_mut()?.next()?;
        let (key, value) = match row {
            Ok(row) => row,
            Err(error) => {
                rows = None;
                return Some(Err(error));
            }
        };
        let Some(end) = skip_range(&key, domain, &include_marker) else {
            return Some(Ok((key, value)));
        };
        // An unwanted row identifies its domain or row-kind range. Seek past
        // that range instead of materializing every irrelevant payload.
        drop(value);
        rows = None;
        match transaction.scan(&Query::new().start_key(Bytes::from(end))) {
            Ok(next) => rows = Some(next),
            Err(error) => return Some(Err(error)),
        }
    }))
}

fn skip_range(
    key: &[u8],
    domain: DomainKeyspace,
    include_marker: &impl Fn(u8) -> bool,
) -> Option<Vec<u8>> {
    // Legacy Stream keys begin with a raw control or high-byte marker. Their
    // binary suffix can resemble a realm/domain prefix by coincidence. Keep
    // them visible; non-ASCII realm prefixes conservatively use the full scan.
    // A leading separator is the empty realm, not a legacy Stream marker.
    // Stream uses it for family-scoped payload blobs and ordering metadata.
    let first = *key.first()?;
    if first != lexkey::LexKey::SEPARATOR && !first.is_ascii_graphic() {
        return None;
    }
    // Most visited rows belong to this domain. Parse their prefix once.
    if let Some(suffix) = strip_domain_prefix(key, domain) {
        return (!include_marker(*suffix.first()?))
            .then(|| prefix_range_end(&key[..=key.len() - suffix.len()]));
    }
    for other in [
        DomainKeyspace::Kv,
        DomainKeyspace::Lease,
        DomainKeyspace::Notice,
        DomainKeyspace::Queue,
        DomainKeyspace::Rpc,
        DomainKeyspace::Schedule,
        DomainKeyspace::Stream,
    ] {
        if other == domain {
            continue;
        }
        if let Some(suffix) = strip_domain_prefix(key, other) {
            return Some(prefix_range_end(&key[..key.len() - suffix.len()]));
        }
    }
    // Keep unknown/legacy keys visible to the owning validator. This helper
    // only skips keyspaces whose ownership is unambiguous.
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testkit::create_test_engine_with_cfs;
    use crate::utils::storage_key::prefixed_key;
    use cntryl_midge::{Direction, ScanIterator, TransactionMode, WriteOptions};

    struct FailingScan;

    impl TransactionApi for FailingScan {
        fn scan(&self, _query: &Query) -> MidgeResult<ScanIterator<'_>> {
            let key = Bytes::from(prefixed_key("app", DomainKeyspace::Schedule, b"definition"));
            Ok(ScanIterator::from_iter(
                [
                    Ok((key, Bytes::from_static(b"value"))),
                    Err(MidgeError::Internal("late scan failure".into())),
                ]
                .into_iter(),
                Direction::Forward,
            ))
        }

        fn put(&mut self, _: Vec<u8>, _: Vec<u8>, _: Option<u64>) -> MidgeResult<()> {
            unreachable!("the recovery scanner only scans")
        }

        fn delete(&mut self, _: Vec<u8>) -> MidgeResult<()> {
            unreachable!("the recovery scanner only scans")
        }

        fn get(&self, _: &[u8]) -> MidgeResult<Option<Bytes>> {
            unreachable!("the recovery scanner only scans")
        }

        fn commit(self, _: WriteOptions) -> MidgeResult<()> {
            unreachable!("the recovery scanner only scans")
        }

        fn commit_with_sequence(self, _: WriteOptions) -> MidgeResult<u64> {
            unreachable!("the recovery scanner only scans")
        }

        fn rollback(self) -> MidgeResult<()> {
            unreachable!("the recovery scanner only scans")
        }
    }

    #[test]
    fn should_surface_a_scan_failure_after_an_owned_row() {
        // Arrange
        let mut rows = scan_domain_rows(&FailingScan, DomainKeyspace::Schedule).unwrap();
        rows.next().unwrap().unwrap();

        // Act
        let failure = rows.next().unwrap().unwrap_err();

        // Assert
        assert!(matches!(failure, MidgeError::Internal(message) if message == "late scan failure"));
    }

    #[test]
    fn should_reject_partial_results_on_a_late_storage_error() {
        // Arrange
        let query = Query::new();

        // Act
        let result = try_fold_scan(&FailingScan, &query, "inventory", 0, |count, _, _| {
            Ok(ControlFlow::Continue(count + 1))
        });

        // Assert
        let error = result.unwrap_err();
        assert!(error.starts_with("inventory: "));
        assert!(error.contains("late scan failure"));
    }

    #[test]
    fn should_preserve_a_domain_error_before_a_late_storage_error() {
        // Arrange
        let query = Query::new();

        // Act
        let result = try_fold_scan(&FailingScan, &query, "inventory", (), |(), _, _| {
            Err("invalid metadata".into())
        });

        // Assert
        assert_eq!(result.unwrap_err(), "invalid metadata");
    }

    const RESOURCE_META: u8 = 0x08;
    const COMPACT_AREA_PAGE: u8 = 0xe4;
    const COMPACT_RESOURCE_PAGE: u8 = 0xea;

    fn payload_blob_key(offset: u64) -> Vec<u8> {
        let mut suffix = vec![0xf0];
        suffix.extend(offset.to_be_bytes());
        prefixed_key("", DomainKeyspace::Stream, &suffix)
    }

    fn seeded_engine(keys: &[Vec<u8>]) -> std::sync::Arc<cntryl_midge::Engine> {
        let engine = create_test_engine_with_cfs(vec![1]);
        let mut tx = engine.begin_tx(1, TransactionMode::ReadWrite).unwrap();
        for key in keys {
            tx.put(key.clone(), b"value".to_vec(), None).unwrap();
        }
        tx.commit(WriteOptions::sync()).unwrap();
        engine
    }

    #[test]
    fn should_scan_stream_metadata_without_payload_ranges_across_realms() {
        // Arrange
        let marker = RESOURCE_META;
        let expected = vec![
            prefixed_key("a", DomainKeyspace::Stream, &[marker, 0]),
            prefixed_key("z", DomainKeyspace::Stream, &[marker, 255]),
        ];
        let mut keys = expected.clone();
        keys.extend([
            payload_blob_key(0),
            payload_blob_key(1),
            prefixed_key("a", DomainKeyspace::Stream, &[marker - 1, 255]),
            prefixed_key("a", DomainKeyspace::Stream, &[marker + 1, 0]),
            prefixed_key("b", DomainKeyspace::Kv, b"other-domain"),
        ]);
        let engine = seeded_engine(&keys);
        let tx = engine.begin_tx(1, TransactionMode::ReadOnly).unwrap();

        // Act
        let actual = scan_domain_marker_rows(&tx, DomainKeyspace::Stream, |value| value == marker)
            .unwrap()
            .map(|row| row.unwrap().0.to_vec())
            .collect::<Vec<_>>();

        // Assert
        assert_eq!(actual, expected);
    }

    #[test]
    fn should_visit_only_selected_or_unknown_rows_across_range_skips() {
        // Arrange
        let expected = vec![
            b"\0unknown\0row".to_vec(),
            prefixed_key("a", DomainKeyspace::Stream, &[RESOURCE_META, 0]),
            prefixed_key("z", DomainKeyspace::Stream, &[RESOURCE_META, 255]),
        ];
        let mut keys = expected.clone();
        keys.extend([
            payload_blob_key(0),
            prefixed_key("a", DomainKeyspace::Stream, &[RESOURCE_META + 1]),
            prefixed_key("b", DomainKeyspace::Queue, b"header"),
        ]);
        let engine = seeded_engine(&keys);
        let tx = engine.begin_tx(1, TransactionMode::ReadOnly).unwrap();
        let mut actual = Vec::new();

        // Act
        visit_domain_marker_rows(
            &tx,
            DomainKeyspace::Stream,
            |marker| marker == RESOURCE_META,
            "inventory",
            |key, _| {
                actual.push(key.to_vec());
                Ok(())
            },
        )
        .unwrap();

        // Assert
        assert_eq!(actual, expected);
    }

    /// Every selected row, read in parts of at most `budget`, and the number of parts.
    fn visit_in_parts(keys: &[Vec<u8>], budget: ScanBudget) -> (Vec<Vec<u8>>, usize) {
        let engine = seeded_engine(keys);
        let (mut rows, mut parts, mut start) = (Vec::new(), 0, None);
        loop {
            let tx = engine.begin_tx(1, TransactionMode::ReadOnly).unwrap();
            parts += 1;
            start = visit_domain_marker_rows_from(
                &tx,
                DomainKeyspace::Stream,
                |marker| marker == RESOURCE_META,
                "inventory",
                start,
                budget,
                |key, _| {
                    rows.push(key.to_vec());
                    Ok(())
                },
            )
            .unwrap();
            if start.is_none() {
                return (rows, parts);
            }
        }
    }

    #[test]
    fn should_continue_a_bounded_visit_without_missing_or_repeating_rows() {
        // Arrange
        let expected = (0..5_u8)
            .map(|index| prefixed_key("a", DomainKeyspace::Stream, &[RESOURCE_META, index]))
            .collect::<Vec<_>>();
        let two_rows = ScanBudget {
            rows: 2,
            bytes: usize::MAX,
        };

        // Act
        let (rows, parts) = visit_in_parts(&expected, two_rows);

        // Assert
        assert_eq!(rows, expected);
        assert_eq!(parts, 3);
    }

    #[test]
    fn should_stop_a_bounded_visit_when_its_bytes_are_spent() {
        // Arrange
        let expected = (0..3_u8)
            .map(|index| prefixed_key("a", DomainKeyspace::Stream, &[RESOURCE_META, index]))
            .collect::<Vec<_>>();
        let one_byte = ScanBudget {
            rows: usize::MAX,
            bytes: 1,
        };

        // Act
        let (rows, parts) = visit_in_parts(&expected, one_byte);

        // Assert
        assert_eq!(rows, expected);
        assert_eq!(parts, 4);
    }

    #[test]
    fn should_count_the_row_that_identifies_a_skipped_range() {
        // Arrange
        let expected = vec![prefixed_key(
            "z",
            DomainKeyspace::Stream,
            &[RESOURCE_META, 0],
        )];
        let mut keys = expected.clone();
        keys.extend(["a", "b"].map(|realm| prefixed_key(realm, DomainKeyspace::Kv, b"row")));
        let one_row = ScanBudget {
            rows: 1,
            bytes: usize::MAX,
        };

        // Act
        let (rows, parts) = visit_in_parts(&keys, one_row);

        // Assert
        assert_eq!(rows, expected);
        assert_eq!(parts, 4);
    }

    #[test]
    fn should_scan_selected_stream_fragment_kinds_without_payload_blobs() {
        // Arrange
        let markers = [COMPACT_AREA_PAGE, COMPACT_RESOURCE_PAGE];
        let expected = vec![
            prefixed_key("a", DomainKeyspace::Stream, &[markers[0], 0]),
            prefixed_key("a", DomainKeyspace::Stream, &[markers[1], 255]),
        ];
        let mut keys = expected.clone();
        keys.push(payload_blob_key(0));
        let engine = seeded_engine(&keys);
        let tx = engine.begin_tx(1, TransactionMode::ReadOnly).unwrap();

        // Act
        let actual = scan_domain_marker_rows(&tx, DomainKeyspace::Stream, |value| {
            markers.contains(&value)
        })
        .unwrap()
        .map(|row| row.unwrap().0.to_vec())
        .collect::<Vec<_>>();

        // Assert
        assert_eq!(actual, expected);
    }

    #[test]
    fn should_preserve_unrecognized_rows_in_marker_scan() {
        // Arrange
        let expected = vec![
            b"\0unknown\0row".to_vec(),
            b"\x05\0st\0legacy".to_vec(),
            b"realm\0st\0".to_vec(),
            b"realm\0unknown\0row".to_vec(),
            b"\xea\0st\0legacy".to_vec(),
        ];
        let engine = seeded_engine(&expected);
        let tx = engine.begin_tx(1, TransactionMode::ReadOnly).unwrap();

        // Act
        let actual =
            scan_domain_marker_rows(&tx, DomainKeyspace::Stream, |value| value == RESOURCE_META)
                .unwrap()
                .map(|row| row.unwrap().0.to_vec())
                .collect::<Vec<_>>();

        // Assert
        assert_eq!(actual, expected);
    }

    #[test]
    fn should_scan_owned_rows_across_realms_without_foreign_domain_rows() {
        // Arrange
        let expected = vec![
            prefixed_key("a", DomainKeyspace::Queue, b"\0"),
            prefixed_key("a", DomainKeyspace::Queue, b"\xff\xff"),
            prefixed_key("z", DomainKeyspace::Queue, b"last"),
        ];
        let mut keys = expected.clone();
        keys.extend([
            prefixed_key("a", DomainKeyspace::Kv, b"first"),
            prefixed_key("a", DomainKeyspace::Kv, b"\xff\xff"),
            prefixed_key("a", DomainKeyspace::Stream, b"last"),
            prefixed_key("b", DomainKeyspace::Kv, b"only-foreign"),
            prefixed_key("z", DomainKeyspace::Schedule, b"last"),
        ]);
        let engine = seeded_engine(&keys);
        let tx = engine.begin_tx(1, TransactionMode::ReadOnly).unwrap();

        // Act
        let actual = scan_domain_rows(&tx, DomainKeyspace::Queue)
            .unwrap()
            .map(|row| row.unwrap().0.to_vec())
            .collect::<Vec<_>>();

        // Assert
        assert_eq!(actual, expected);
    }

    #[test]
    fn should_skip_foreign_family_scoped_stream_payloads() {
        // Arrange
        let expected = vec![prefixed_key("app", DomainKeyspace::Schedule, b"definition")];
        let mut keys = expected.clone();
        keys.push(payload_blob_key(0));
        let engine = seeded_engine(&keys);
        let tx = engine.begin_tx(1, TransactionMode::ReadOnly).unwrap();

        // Act
        let actual = scan_domain_rows(&tx, DomainKeyspace::Schedule)
            .unwrap()
            .map(|row| row.unwrap().0.to_vec())
            .collect::<Vec<_>>();

        // Assert
        assert_eq!(actual, expected);
    }

    #[test]
    fn should_preserve_owned_family_scoped_stream_payloads() {
        // Arrange
        let expected = vec![payload_blob_key(0)];
        let engine = seeded_engine(&expected);
        let tx = engine.begin_tx(1, TransactionMode::ReadOnly).unwrap();

        // Act
        let actual = scan_domain_rows(&tx, DomainKeyspace::Stream)
            .unwrap()
            .map(|row| row.unwrap().0.to_vec())
            .collect::<Vec<_>>();

        // Assert
        assert_eq!(actual, expected);
    }

    #[test]
    fn should_preserve_unrecognized_rows_for_validation() {
        // Arrange
        let expected = vec![
            b"\0unknown\0row".to_vec(),
            b"\x05\0kv\0legacy".to_vec(),
            b"realm\0unknown\0row".to_vec(),
            b"\xea\0kv\0legacy".to_vec(),
        ];
        let engine = seeded_engine(&expected);
        let tx = engine.begin_tx(1, TransactionMode::ReadOnly).unwrap();

        // Act
        let actual = scan_domain_rows(&tx, DomainKeyspace::Stream)
            .unwrap()
            .map(|row| row.unwrap().0.to_vec())
            .collect::<Vec<_>>();

        // Assert
        assert_eq!(actual, expected);
    }
}
