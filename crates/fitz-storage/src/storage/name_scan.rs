//! Seek resource names in storage keys, one name per read.

use super::domain_scan::try_fold_scan;
use crate::utils::storage_key::{self, DomainKeyspace};
use bytes::Bytes;
use cntryl_midge::{CacheFill, Query, TransactionApi};
use std::ops::ControlFlow;

/// Where a domain keeps at least one row for each stored resource:
/// `realm \0 domain \0 [marker] area \0 resource [\0 ...]`.
#[derive(Debug, Clone, Copy)]
pub struct NameKeys {
    pub domain: DomainKeyspace,
    pub marker: Option<u8>,
}

impl NameKeys {
    fn realm_prefix(self, realm: &str) -> Vec<u8> {
        self.marker.map_or_else(
            || storage_key::domain_prefix(realm, self.domain),
            |marker| storage_key::domain_marker_encoder(realm, self.domain, marker, 0).into_vec(),
        )
    }
}

/// The outcome of one seek for a name.
#[derive(Debug, PartialEq, Eq)]
pub enum NameSeek {
    Found(String),
    /// A realm that holds rows of other domains only.
    Skipped(String),
    End,
}

/// Unreadable names that one seek steps over before it gives up.
const MAX_UNREADABLE_NAMES: usize = 1024;

/// Seek the first name from `lower` on, one level below `parents`: a realm,
/// an area of a realm, or a resource of an area. Names are ordered by their
/// bytes, and `name + "\u{1}"` is the `lower` that follows `name`. Keys whose
/// name is not UTF-8 are stepped over, as no route can name them.
///
/// # Errors
///
/// Returns an error for a failed read, or for more than 1024 unreadable names
/// in a row.
pub fn seek_name(
    transaction: &impl TransactionApi,
    keys: NameKeys,
    parents: &[&str],
    lower: &str,
) -> Result<NameSeek, String> {
    let base = match parents {
        // Every domain of a family shares the realms.
        [] => Vec::new(),
        [realm] => keys.realm_prefix(realm),
        [realm, area] => {
            let mut base = keys.realm_prefix(realm);
            storage_key::push_segment(&mut base, area);
            base
        }
        _ => return Ok(NameSeek::End),
    };
    let mut start = [base.as_slice(), lower.as_bytes()].concat();
    if parents.is_empty() {
        // Route names hold no control characters. Skip the internal empty
        // realm and binary-leading legacy keys.
        start = lower.as_bytes().max(b" ".as_slice()).to_vec();
    }
    for _ in 0..MAX_UNREADABLE_NAMES {
        let mut query = Query::new().start_key(Bytes::from(start));
        if !base.is_empty() {
            query = query.prefix(Bytes::from(base.clone()));
        }
        let Some(key) = first_key(transaction, query)? else {
            return Ok(NameSeek::End);
        };
        let name = segment(&key[base.len()..]);
        let Ok(name) = std::str::from_utf8(name) else {
            // The first key past every row under this name.
            start = [base.as_slice(), name, &[1]].concat();
            continue;
        };
        if !parents.is_empty() {
            return Ok(NameSeek::Found(name.to_string()));
        }
        let holds_rows = Query::new().prefix(Bytes::from(keys.realm_prefix(name)));
        return Ok(if first_key(transaction, holds_rows)?.is_some() {
            NameSeek::Found(name.to_string())
        } else {
            NameSeek::Skipped(name.to_string())
        });
    }
    Err("too many unreadable stored names".to_string())
}

/// The bytes of a key up to its first separator.
fn segment(key: &[u8]) -> &[u8] {
    let end = key
        .iter()
        .position(|byte| *byte == lexkey::LexKey::SEPARATOR);
    &key[..end.unwrap_or(key.len())]
}

fn first_key(transaction: &impl TransactionApi, query: Query) -> Result<Option<Bytes>, String> {
    try_fold_scan(
        transaction,
        &query.cache_fill(CacheFill::Bypass).limit(1),
        "seek resource names",
        None,
        |_, key, _| Ok(ControlFlow::Break(Some(Bytes::copy_from_slice(key)))),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testkit::create_test_engine_with_cfs;
    use cntryl_midge::{Direction, MidgeResult, ScanIterator, TransactionMode, WriteOptions};
    use std::cell::Cell;

    const KEYS: NameKeys = NameKeys {
        domain: DomainKeyspace::Queue,
        marker: None,
    };

    fn seeks(parents: &[&str], lowers: &[&str]) -> Vec<NameSeek> {
        let engine = create_test_engine_with_cfs(vec![1]);
        let mut tx = engine.begin_tx(1, TransactionMode::ReadWrite).unwrap();
        for key in [
            b"beta\0kv\0users\0".as_slice(),
            b"prod\0qu\0orders\0a\0rows\x001".as_slice(),
            b"prod\0qu\0orders\0a\0rows\x002".as_slice(),
            b"prod\0qu\0orders\0a-1\0rows\x001".as_slice(),
            b"prod\0qu\0orders\0a\xff\0rows\x001".as_slice(),
            b"p\xff\0qu\0orders\0a\0".as_slice(),
        ] {
            tx.put(key.to_vec(), vec![0], None).unwrap();
        }
        tx.commit(WriteOptions::sync()).unwrap();
        let tx = engine.begin_tx(1, TransactionMode::ReadOnly).unwrap();
        lowers
            .iter()
            .map(|lower| seek_name(&tx, KEYS, parents, lower).unwrap())
            .collect()
    }

    /// Counts the rows that scans hand out.
    struct Counting<'a, T> {
        inner: &'a T,
        rows: Cell<usize>,
    }

    impl<T: TransactionApi> TransactionApi for Counting<'_, T> {
        fn scan(&self, query: &Query) -> MidgeResult<ScanIterator<'_>> {
            let rows: Vec<_> = self.inner.scan(query)?.collect();
            self.rows.set(self.rows.get() + rows.len());
            Ok(ScanIterator::from_iter(
                rows.into_iter(),
                Direction::Forward,
            ))
        }

        fn put(&mut self, _: Vec<u8>, _: Vec<u8>, _: Option<u64>) -> MidgeResult<()> {
            unreachable!("a seek only scans")
        }

        fn delete(&mut self, _: Vec<u8>) -> MidgeResult<()> {
            unreachable!("a seek only scans")
        }

        fn get(&self, _: &[u8]) -> MidgeResult<Option<Bytes>> {
            unreachable!("a seek only scans")
        }

        fn commit(self, _: WriteOptions) -> MidgeResult<()> {
            unreachable!("a seek only scans")
        }

        fn commit_with_sequence(self, _: WriteOptions) -> MidgeResult<u64> {
            unreachable!("a seek only scans")
        }

        fn rollback(self) -> MidgeResult<()> {
            unreachable!("a seek only scans")
        }
    }

    #[test]
    fn should_read_one_row_for_each_name_however_many_rows_it_has() {
        // Arrange
        let engine = create_test_engine_with_cfs(vec![1]);
        let mut tx = engine.begin_tx(1, TransactionMode::ReadWrite).unwrap();
        for name in ["a", "b", "c"] {
            for row in 0..1000 {
                let key = format!("prod\0qu\0orders\0{name}\0rows\0{row}");
                tx.put(key.into_bytes(), vec![0], None).unwrap();
            }
        }
        tx.commit(WriteOptions::sync()).unwrap();
        let tx = engine.begin_tx(1, TransactionMode::ReadOnly).unwrap();
        let counting = Counting {
            inner: &tx,
            rows: Cell::new(0),
        };

        // Act
        for lower in ["", "a\u{1}", "b\u{1}"] {
            seek_name(&counting, KEYS, &["prod", "orders"], lower).unwrap();
        }

        // Assert
        assert_eq!(counting.rows.get(), 3);
    }

    #[test]
    fn should_seek_past_every_row_of_a_resource() {
        // Arrange
        let found = |name: &str| NameSeek::Found(name.to_string());

        // Act
        let names = seeks(&["prod", "orders"], &["", "a\u{1}", "a-1\u{1}"]);

        // Assert
        assert_eq!(names, [found("a"), found("a-1"), NameSeek::End]);
    }

    #[test]
    fn should_step_over_a_name_that_is_not_utf8() {
        // Arrange
        let lowers = ["a-1\u{1}"];

        // Act
        let names = seeks(&["prod", "orders"], &lowers);

        // Assert
        assert_eq!(names, [NameSeek::End]);
    }

    #[test]
    fn should_skip_a_realm_that_holds_other_domains_only() {
        // Arrange
        let lowers = ["", "beta\u{1}", "prod\u{1}"];

        // Act
        let realms = seeks(&[], &lowers);

        // Assert
        assert_eq!(
            realms,
            [
                NameSeek::Skipped("beta".to_string()),
                NameSeek::Found("prod".to_string()),
                NameSeek::End
            ]
        );
    }
}
