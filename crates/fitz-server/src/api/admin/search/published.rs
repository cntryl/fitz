//! Current rows of the domains that publish them on request.

use super::model::{AdminSearchDomain, SearchOptions};
use crate::boot::domains::{ADMIN_REFRESH_BUDGET, PUBLISHED_DOMAINS};
use crate::boot::Runtime;
use crate::runtime::routing::RouteFamily;
use crate::runtime::DomainKind;
use std::collections::BTreeMap;
use std::time::Instant;

/// Ask the searched families of the requested domains for current rows. Returns
/// what may be missing, by domain name.
pub(super) fn refresh(
    runtime: &Runtime,
    options: &SearchOptions,
    families: &[u64],
) -> BTreeMap<&'static str, String> {
    let kinds: Vec<DomainKind> = PUBLISHED_DOMAINS
        .into_iter()
        .filter(|kind| {
            (options.names.is_some() || options.id.is_some())
                && options
                    .domain
                    .as_deref()
                    .is_none_or(|only| only == kind.as_str())
        })
        .collect();
    let families: Vec<RouteFamily> = families
        .iter()
        .filter_map(|&family| RouteFamily::try_from(family).ok())
        .collect();
    if kinds.is_empty() || families.is_empty() {
        return BTreeMap::new();
    }

    let deadline = Instant::now() + ADMIN_REFRESH_BUDGET;
    let unanswered = runtime.refresh_admin_rows(&kinds, &families, deadline);
    let mut behind: BTreeMap<&'static str, Vec<String>> = BTreeMap::new();
    for (kind, family) in unanswered {
        behind
            .entry(kind.as_str())
            .or_default()
            .push(family.as_u64().to_string());
    }
    behind
        .into_iter()
        .map(|(domain, families)| {
            let families = families.join(", ");
            let note = format!(
                "Route families {families} did not answer in time, so recent changes may be missing"
            );
            (domain, note)
        })
        .collect()
}

pub(super) fn mark(domains: &mut [AdminSearchDomain], behind: &BTreeMap<&'static str, String>) {
    for domain in domains {
        if let Some(note) = behind.get(domain.domain.as_str()) {
            domain.unavailable = Some(match domain.unavailable.take() {
                Some(why) => format!("{why}; {note}"),
                None => note.clone(),
            });
        }
    }
}
