//! Search of resource names by route prefix, in every domain.
//!
//! Complete segments of `realm/area/resource[/operation]` match exactly and the
//! last one matches by prefix. Names are read in order, one seek for each, from
//! the sorted read models and from stored keys, so the cost of a page depends on
//! its size and not on how many resources exist. An `id` is looked up exactly,
//! among what the broker holds in memory.

mod ids;
mod model;
mod pager;
mod published;
mod sessions;
mod sources;

use crate::api::admin::auth::{AdminPrincipal, AdminRouteFamilyAccess};
use crate::api::http::Response;
use crate::boot::Runtime;
use crate::runtime::DomainKind;
use hyper::StatusCode;
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use model::{
    AdminSearchDomain, AdminSearchResponse, AdminSearchResult, NamePath, SearchOptions, LEVELS,
};

/// Past this, a search stops skipping and returns a cursor to continue from.
const SEARCH_TIME_BUDGET: Duration = Duration::from_secs(2);

/// The searchable domains in result order. `None` is the live sessions.
const DOMAINS: [Option<DomainKind>; 8] = [
    Some(DomainKind::Kv),
    Some(DomainKind::Lease),
    Some(DomainKind::Notice),
    Some(DomainKind::Queue),
    Some(DomainKind::Rpc),
    Some(DomainKind::Schedule),
    None,
    Some(DomainKind::Stream),
];

pub fn handle_search(uri: &hyper::Uri, runtime: &Runtime, principal: &AdminPrincipal) -> Response {
    let options = match SearchOptions::from_uri(uri) {
        Ok(options) => options,
        Err(message) => {
            return crate::api::admin::error_response(StatusCode::BAD_REQUEST, &message);
        }
    };

    if let Some(route_family) = options.route_family.as_deref() {
        if !principal.route_family_access.allows(route_family) {
            return crate::api::admin::error_response(
                StatusCode::FORBIDDEN,
                "Route family is not allowed for this admin session",
            );
        }
    }

    crate::api::admin::json_response(search_runtime(
        runtime,
        &options,
        &principal.route_family_access,
    ))
}

fn search_runtime(
    runtime: &Runtime,
    options: &SearchOptions,
    access: &AdminRouteFamilyAccess,
) -> AdminSearchResponse {
    let families = searched_families(runtime, options.route_family.as_deref(), access);
    let behind = published::refresh(runtime, options, &families);
    let deadline = Instant::now() + SEARCH_TIME_BUDGET;
    let mut results = Vec::new();
    let mut domains = Vec::new();
    if let Some(id) = &options.id {
        domains = ids::search(runtime, options, id, &families, &mut results);
    } else {
        for kind in DOMAINS {
            let name = kind.map_or("sessions", DomainKind::as_str);
            if options.domain.as_deref().is_some_and(|only| only != name) {
                continue;
            }
            match kind {
                // No path means that no name can match.
                Some(kind) => {
                    domains.extend(options.names.as_ref().map(|path| {
                        search_domain(
                            runtime,
                            options,
                            path,
                            kind,
                            &families,
                            deadline,
                            &mut results,
                        )
                    }));
                }
                None => domains.extend(sessions::search(runtime, options, &families, &mut results)),
            }
        }
    }

    published::mark(&mut domains, &behind);

    AdminSearchResponse {
        query: options.query.clone(),
        route_family: options.route_family.clone(),
        domain: options.domain.clone(),
        limit: options.limit,
        total: results.len(),
        truncated: domains
            .iter()
            .any(|domain| domain.next_cursor.is_some() || domain.unavailable.is_some()),
        results,
        domains,
    }
}

/// The families to search: what the caller asked for, within what the caller
/// may see.
fn searched_families(
    runtime: &Runtime,
    requested: Option<&str>,
    access: &AdminRouteFamilyAccess,
) -> Vec<u64> {
    let parse = |family: &String| family.parse::<u64>().ok();
    let provisioned: BTreeSet<u64> = runtime
        .admin_auth()
        .provisioned_route_families()
        .iter()
        .filter_map(parse)
        .collect();
    let candidates: BTreeSet<u64> = match requested {
        Some(family) => family.parse().ok().into_iter().collect(),
        None if access.is_wildcard() => provisioned.clone(),
        None => access.route_families().iter().filter_map(parse).collect(),
    };
    candidates
        .into_iter()
        .filter(|family| access.allows(&family.to_string()))
        .filter(|family| provisioned.is_empty() || provisioned.contains(family))
        .collect()
}

fn search_domain(
    runtime: &Runtime,
    options: &SearchOptions,
    path: &NamePath,
    kind: DomainKind,
    families: &[u64],
    deadline: Instant,
    results: &mut Vec<AdminSearchResult>,
) -> AdminSearchDomain {
    let domain = kind.as_str();
    let mut unavailable: Vec<String> = failed_message(runtime, kind, families)
        .into_iter()
        .collect();

    let model = runtime.admin_read_model();
    let store = runtime.admin_store();
    let mut stored_missing = false;
    let page = sources::Seeker::new(&model, store.as_ref(), kind, families, &path.parents)
        .and_then(|mut seeker| {
            stored_missing = seeker.stored_missing;
            pager::page(
                families,
                |family, lower| seeker.seek(family, lower),
                path,
                options.after.as_ref(),
                options.limit,
                deadline,
            )
        });
    if stored_missing {
        unavailable.push("Stored resources cannot be read".to_string());
    }

    let next_cursor = match page {
        Ok(page) => {
            if page.timed_out {
                unavailable.push("The search ran out of time".to_string());
            }
            results.extend(
                page.hits
                    .into_iter()
                    .map(|hit| resource_result(domain, path, hit)),
            );
            page.next.map(|position| options.cursor(domain, position))
        }
        Err(error) => {
            unavailable.push(error);
            None
        }
    };

    AdminSearchDomain {
        domain: domain.to_string(),
        next_cursor,
        unavailable: (!unavailable.is_empty()).then(|| unavailable.join("; ")),
    }
}

/// Says which of the searched families cannot answer for `kind`.
fn failed_message(runtime: &Runtime, kind: DomainKind, families: &[u64]) -> Option<String> {
    let failed = runtime
        .failed_families(kind, None)
        .into_iter()
        .filter(|family| families.contains(family))
        .map(|family| family.to_string())
        .collect::<Vec<_>>();
    (!failed.is_empty()).then(|| format!("Route families {} have failed", failed.join(", ")))
}

/// The page that shows the last name of `segments`. An operation is shown on
/// the page of its resource.
fn name_href(domain: &str, segments: &[String]) -> String {
    segments
        .iter()
        .take(3)
        .fold(format!("/{domain}"), |href, name| {
            format!("{href}/{}", encode_path_segment(name))
        })
}

fn resource_result(domain: &str, path: &NamePath, hit: pager::Position) -> AdminSearchResult {
    let level = path.parents.len();
    let kind = LEVELS[level];
    let mut segments = path.parents.clone();
    segments.push(hit.name.clone());
    let joined = segments.join("/");
    let part = |index: usize| segments.get(index).cloned();
    let href = name_href(domain, &segments);

    AdminSearchResult {
        id: format!("{domain}:{kind}:{}:{joined}", hit.family),
        domain: domain.to_string(),
        kind: kind.to_string(),
        route_family: Some(hit.family.to_string()),
        realm: part(0),
        area: part(1),
        resource: part(2),
        operation: part(3),
        title: hit.name,
        summary: joined,
        health: None,
        href,
        matched_fields: (!path.prefix.is_empty())
            .then(|| kind.to_string())
            .into_iter()
            .collect(),
        metadata: BTreeMap::new(),
    }
}

/// Encodes a name for one path segment, where `+` means itself and not a space.
pub(crate) fn encode_path_segment(value: &str) -> String {
    // Form encoding writes a space as `+` and a literal plus as `%2B`.
    encode_query_value(value).replace('+', "%20")
}

fn encode_query_value(value: &str) -> String {
    url::form_urlencoded::byte_serialize(value.as_bytes()).collect()
}

#[cfg(test)]
mod tests;
