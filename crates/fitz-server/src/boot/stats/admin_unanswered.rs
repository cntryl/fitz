//! The route families that did not answer the admin request this thread serves.
//!
//! The rows of such a family are those it published earlier. Every answer that
//! read them says so, and one place notes it for all of them: whatever asks the
//! families records who was silent, and the JSON answer adds the note. A failed
//! family is not asked, so it is never called late.

use crate::runtime::routing::RouteFamily;
use crate::runtime::DomainKind;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default)]
struct Collected {
    /// The one domain that the answer shows, if it shows only one.
    only: Option<&'static str>,
    silent: BTreeSet<(&'static str, u64)>,
}

thread_local! {
    static COLLECTED: RefCell<Option<Collected>> = const { RefCell::new(None) };
}

/// Serve one admin request, which runs on this thread from start to end.
pub(crate) fn collecting<T>(serve: impl FnOnce() -> T) -> T {
    struct Restore(Option<Collected>);
    impl Drop for Restore {
        fn drop(&mut self) {
            COLLECTED.with(|collected| *collected.borrow_mut() = self.0.take());
        }
    }
    let _restore =
        Restore(COLLECTED.with(|collected| collected.borrow_mut().replace(Collected::default())));
    serve()
}

/// Say that the request shows `domain` only, so that a silent family of
/// another domain does not mark it.
pub(crate) fn show_only(domain: Option<DomainKind>) {
    COLLECTED.with(|collected| {
        if let Some(collected) = collected.borrow_mut().as_mut() {
            collected.only = domain.map(DomainKind::as_str);
        }
    });
}

/// Note the families that did not answer, if a request is being served.
pub(crate) fn record(silent: &[(DomainKind, RouteFamily)]) {
    COLLECTED.with(|collected| {
        if let Some(collected) = collected.borrow_mut().as_mut() {
            collected.silent.extend(
                silent
                    .iter()
                    .map(|(domain, family)| (domain.as_str(), family.as_u64())),
            );
        }
    });
}

/// What the answer to this request has to say, by domain name.
pub(crate) fn notes() -> BTreeMap<&'static str, String> {
    COLLECTED.with(|collected| {
        collected
            .borrow()
            .as_ref()
            .map_or_else(BTreeMap::new, |collected| {
                notes_by_domain(
                    collected
                        .silent
                        .iter()
                        .filter(|(domain, _)| collected.only.is_none_or(|only| only == *domain))
                        .copied(),
                )
            })
    })
}

/// One sentence for each domain that has silent families.
pub(crate) fn notes_by_domain(
    silent: impl IntoIterator<Item = (&'static str, u64)>,
) -> BTreeMap<&'static str, String> {
    let mut late: BTreeMap<&'static str, Vec<String>> = BTreeMap::new();
    for (domain, family) in silent {
        late.entry(domain).or_default().push(family.to_string());
    }
    late.into_iter()
        .map(|(domain, families)| {
            let families = families.join(", ");
            let note = format!(
                "Route families {families} did not answer in time, so recent changes may be missing"
            );
            (domain, note)
        })
        .collect()
}
