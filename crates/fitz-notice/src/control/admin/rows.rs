//! Live rows that their owner adds and removes one at a time.
//!
//! Each change costs the same however many other rows exist, and readers copy
//! the shared rows out before they format them.

use fitz_core::projection::ResourceIdentity;
use fitz_core::runtime::matcher::matches_resource_registration;
use fitz_core::runtime::routing::{route_quad, route_triplet};
use std::collections::BTreeMap;
use std::sync::Arc;

pub(super) trait Row {
    /// Identifies the row within its family.
    type Key: Ord;

    fn family(&self) -> u64;
    fn key(&self) -> Self::Key;
    fn pattern(&self) -> &str;
}

type ByKey<R> = BTreeMap<<R as Row>::Key, Arc<R>>;

pub(super) struct Rows<R: Row> {
    families: BTreeMap<u64, ByKey<R>>,
    /// Rows whose pattern names one resource.
    resources: BTreeMap<ResourceIdentity, ByKey<R>>,
    /// All other rows, by family.
    wildcards: BTreeMap<u64, ByKey<R>>,
}

impl<R: Row> Default for Rows<R> {
    fn default() -> Self {
        Self {
            families: BTreeMap::new(),
            resources: BTreeMap::new(),
            wildcards: BTreeMap::new(),
        }
    }
}

impl<R: Row> FromIterator<R> for Rows<R> {
    fn from_iter<I: IntoIterator<Item = R>>(items: I) -> Self {
        let mut rows = Self::default();
        for item in items {
            rows.insert(Arc::new(item));
        }
        rows
    }
}

impl<R: Row> Rows<R> {
    pub(super) fn insert(&mut self, row: Arc<R>) {
        let family = row.family();
        let narrowed = match resource_of(&*row) {
            Some(resource) => self.resources.entry(resource).or_default(),
            None => self.wildcards.entry(family).or_default(),
        };
        narrowed.insert(row.key(), row.clone());
        let siblings = self.families.entry(family).or_default();
        siblings.insert(row.key(), row);
    }

    pub(super) fn remove(&mut self, row: &R) {
        let key = row.key();
        remove_from(&mut self.families, &row.family(), &key);
        match resource_of(row) {
            Some(resource) => remove_from(&mut self.resources, &resource, &key),
            None => remove_from(&mut self.wildcards, &row.family(), &key),
        }
    }

    pub(super) fn remove_family(&mut self, family: u64) {
        self.families.remove(&family);
        self.wildcards.remove(&family);
        self.resources.retain(|resource, _| resource.0 != family);
    }

    pub(super) fn len(&self) -> usize {
        self.families.values().map(BTreeMap::len).sum()
    }

    /// Up to `limit` matching rows, from one family or from all of them.
    pub(super) fn page(
        &self,
        family: Option<u64>,
        limit: usize,
        matches: impl Fn(&R) -> bool,
    ) -> Vec<Arc<R>> {
        let (first, last) = family.map_or((0, u64::MAX), |family| (family, family));
        self.families
            .range(first..=last)
            .flat_map(|(_, rows)| rows.values())
            .filter(|row| matches(row))
            .take(limit)
            .cloned()
            .collect()
    }

    /// Up to `limit` rows whose pattern matches `resource`. Sets `truncated`
    /// when some may be missing.
    pub(super) fn matching_resource(
        &self,
        resource: &ResourceIdentity,
        limit: usize,
        truncated: &mut bool,
    ) -> Vec<Arc<R>> {
        let mut exact = self
            .resources
            .get(resource)
            .into_iter()
            .flat_map(BTreeMap::values);
        let mut found = exact.by_ref().take(limit).cloned().collect::<Vec<_>>();
        *truncated |= exact.next().is_some();
        // No index narrows these to one resource, so the scan is bounded too.
        let mut wildcards = self
            .wildcards
            .get(&resource.0)
            .into_iter()
            .flat_map(BTreeMap::values);
        for row in wildcards.by_ref().take(limit) {
            if matches_resource_registration(row.pattern(), &resource.1, &resource.2, &resource.3) {
                if found.len() == limit {
                    *truncated = true;
                    break;
                }
                found.push(row.clone());
            }
        }
        *truncated |= wildcards.next().is_some();
        found
    }

    /// Up to `limit` patterns that name exactly `resource`, and whether there
    /// are more.
    pub(super) fn patterns_on(
        &self,
        resource: &ResourceIdentity,
        limit: usize,
    ) -> (Vec<String>, bool) {
        let mut rows = self
            .resources
            .get(resource)
            .into_iter()
            .flat_map(BTreeMap::values);
        let patterns = rows
            .by_ref()
            .take(limit)
            .map(|row| row.pattern().to_string())
            .collect();
        (patterns, rows.next().is_some())
    }

    /// Up to `limit` resources that a pattern names, from `start` on, while
    /// `within` accepts them.
    pub(super) fn resources_from(
        &self,
        start: &ResourceIdentity,
        limit: usize,
        within: impl Fn(&ResourceIdentity) -> bool,
    ) -> Vec<ResourceIdentity> {
        self.resources
            .range(start..)
            .map(|(resource, _)| resource)
            .take_while(|resource| within(resource))
            .take(limit)
            .cloned()
            .collect()
    }
}

fn remove_from<O: Ord, K: Ord, R>(
    index: &mut BTreeMap<O, BTreeMap<K, Arc<R>>>,
    owner: &O,
    key: &K,
) {
    if let Some(rows) = index.get_mut(owner) {
        rows.remove(key);
        if rows.is_empty() {
            index.remove(owner);
        }
    }
}

/// The one resource that the row's pattern names, unless it has a wildcard there.
fn resource_of(row: &impl Row) -> Option<ResourceIdentity> {
    let pattern = row.pattern();
    let (realm, area, resource) = route_quad(pattern)
        .map(|parts| (parts.realm, parts.area, parts.resource))
        .or_else(|| {
            route_triplet(pattern).map(|parts| (parts.realm, parts.area, parts.resource))
        })?;
    if [realm, area, resource]
        .iter()
        .any(|part| part.contains('*'))
    {
        return None;
    }
    Some((
        row.family(),
        realm.to_string(),
        area.to_string(),
        resource.to_string(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Pattern(u64, u64, &'static str);

    impl Row for Pattern {
        type Key = u64;

        fn family(&self) -> u64 {
            self.0
        }

        fn key(&self) -> u64 {
            self.1
        }

        fn pattern(&self) -> &str {
            self.2
        }
    }

    fn rows() -> Rows<Pattern> {
        [
            Pattern(1, 1, "notice://acme/jobs/alpha"),
            Pattern(1, 2, "notice://acme/jobs/alpha/done"),
            Pattern(1, 3, "notice://acme/jobs/*"),
            Pattern(1, 4, "notice://acme/other/*"),
            Pattern(1, 5, "notice://acme/jobs/beta"),
            Pattern(2, 1, "notice://acme/jobs/alpha"),
        ]
        .into_iter()
        .collect()
    }

    fn resource(family: u64, name: &str) -> ResourceIdentity {
        (family, "acme".into(), "jobs".into(), name.into())
    }

    fn keys(rows: &[Arc<Pattern>]) -> Vec<(u64, u64)> {
        rows.iter().map(|row| (row.0, row.1)).collect()
    }

    #[test]
    fn should_find_the_rows_of_a_resource_within_the_limit() {
        // Arrange
        let rows = rows();
        let find = |limit| {
            let mut truncated = false;
            let found = rows.matching_resource(&resource(1, "alpha"), limit, &mut truncated);
            (keys(&found), truncated)
        };

        // Act
        let all = find(9);
        let some = find(2);

        // Assert
        assert_eq!(all, (vec![(1, 1), (1, 2), (1, 3)], false));
        assert_eq!(some, (vec![(1, 1), (1, 2)], true));
    }

    #[test]
    fn should_forget_a_row_everywhere_when_it_is_removed() {
        // Arrange
        let mut rows = rows();

        // Act
        rows.remove(&Pattern(1, 1, "notice://acme/jobs/alpha"));
        rows.remove(&Pattern(1, 3, "notice://acme/jobs/*"));
        rows.remove(&Pattern(1, 5, "notice://acme/jobs/beta"));

        // Assert
        let mut truncated = false;
        let left = rows.matching_resource(&resource(1, "alpha"), 9, &mut truncated);
        assert_eq!(keys(&left), [(1, 2)]);
        assert_eq!(
            keys(&rows.page(None, 9, |_| true)),
            [(1, 2), (1, 4), (2, 1)]
        );
        assert_eq!(rows.len(), 3);
        assert_eq!(
            rows.resources_from(&resource(0, ""), 9, |_| true),
            [resource(1, "alpha"), resource(2, "alpha")]
        );
    }

    #[test]
    fn should_keep_other_families_when_one_is_removed() {
        // Arrange
        let mut rows = rows();

        // Act
        rows.remove_family(1);

        // Assert
        let mut truncated = false;
        assert_eq!(keys(&rows.page(None, 9, |_| true)), [(2, 1)]);
        assert!(rows
            .matching_resource(&resource(1, "alpha"), 9, &mut truncated)
            .is_empty());
        assert_eq!(
            rows.resources_from(&resource(0, ""), 9, |_| true),
            [resource(2, "alpha")]
        );
    }
}
