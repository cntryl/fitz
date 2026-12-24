//! Search request parsing, the response, and the page cursor.

use super::pager::Position;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};

const DEFAULT_SEARCH_LIMIT: usize = 50;
const MAX_SEARCH_LIMIT: usize = 100;
/// Room for a cursor after the longest name: JSON writes a byte of it as six at
/// most, and base64 adds a third.
const MAX_CURSOR_BYTES: usize = 8 * fitz_core::utils::route_shape::MAX_ROUTE_BYTES + 512;
const MAX_ID_BYTES: usize = 1024;
const SEARCH_DOMAINS: [&str; 8] = [
    "kv", "lease", "notice", "queue", "rpc", "schedule", "sessions", "stream",
];
/// The name of each segment of a path.
pub(super) const LEVELS: [&str; 4] = ["realm", "area", "resource", "operation"];

#[derive(Debug, Serialize)]
pub(super) struct AdminSearchResponse {
    pub query: String,
    pub route_family: Option<String>,
    pub domain: Option<String>,
    pub limit: usize,
    pub total: usize,
    pub truncated: bool,
    pub results: Vec<AdminSearchResult>,
    pub domains: Vec<AdminSearchDomain>,
}

/// How far the search of one domain got.
#[derive(Debug, Serialize)]
pub(super) struct AdminSearchDomain {
    pub domain: String,
    /// Set when the domain may hold more matches.
    pub next_cursor: Option<String>,
    /// Why some of the domain was not searched.
    pub unavailable: Option<String>,
}

#[derive(Debug, Serialize)]
pub(super) struct AdminSearchResult {
    pub id: String,
    pub domain: String,
    pub kind: String,
    pub route_family: Option<String>,
    pub realm: Option<String>,
    pub area: Option<String>,
    pub resource: Option<String>,
    pub operation: Option<String>,
    pub title: String,
    pub summary: String,
    pub health: Option<String>,
    pub href: String,
    pub matched_fields: Vec<String>,
    pub metadata: BTreeMap<String, String>,
}

/// Which names match: those below `parents` that start with `prefix`.
#[derive(Debug, Clone, Serialize)]
pub(super) struct NamePath {
    pub parents: Vec<String>,
    pub prefix: String,
    /// Only the name `prefix` itself, as an exact filter asks.
    pub exact: bool,
}

pub(super) struct SearchOptions {
    pub query: String,
    pub route_family: Option<String>,
    pub domain: Option<String>,
    pub limit: usize,
    /// The text that sessions match. `None` when a filter or a domain's scheme
    /// names a route, which no session has.
    pub session_text: Option<String>,
    pub names: Option<NamePath>,
    /// Set for a lookup by exact id, which searches no names.
    pub id: Option<String>,
    pub after: Option<Position>,
    fingerprint: [u8; 32],
}

#[derive(Deserialize, Serialize)]
struct Cursor {
    search: [u8; 32],
    domain: String,
    position: Position,
}

impl SearchOptions {
    pub(super) fn from_uri(uri: &hyper::Uri) -> Result<Self, String> {
        let params: HashMap<String, String> = uri.query().map_or_default(|query| {
            url::form_urlencoded::parse(query.as_bytes())
                .into_owned()
                .collect()
        });
        let limit = params
            .get("limit")
            .map(|value| {
                value
                    .parse::<usize>()
                    .map_err(|_| "Invalid limit query parameter".to_string())
                    .map(|limit| limit.clamp(1, MAX_SEARCH_LIMIT))
            })
            .transpose()?
            .unwrap_or(DEFAULT_SEARCH_LIMIT);
        let query = params.get("q").cloned().unwrap_or_default();
        // A scheme that names no domain is plain text, as identities hold them.
        let route = query.trim().split_once("://").and_then(|(scheme, typed)| {
            let scheme = scheme.to_ascii_lowercase();
            (scheme != "sessions" && SEARCH_DOMAINS.contains(&scheme.as_str()))
                .then_some((scheme, typed))
        });
        let (scheme, typed) = match route {
            Some((scheme, typed)) => (Some(scheme), typed),
            None => (None, query.trim()),
        };
        let mut domain = params.get("domain").map(|value| value.to_ascii_lowercase());
        // Pages display `kv://realm/area/resource`: the scheme names the domain.
        if let Some(wanted) = &scheme {
            if domain.as_ref().is_some_and(|only| only != wanted) {
                return Err("The route in q is not of the requested domain".to_string());
            }
            domain = Some(wanted.clone());
        }
        if domain
            .as_deref()
            .is_some_and(|domain| !SEARCH_DOMAINS.contains(&domain))
        {
            return Err("Unknown search domain".to_string());
        }
        let route_family = params
            .get("route_family")
            .or_else(|| params.get("routeFamily"))
            .map(|value| {
                value
                    .strip_prefix("family-")
                    .unwrap_or(value)
                    .trim()
                    .to_string()
            });
        let filter = |name: &str| params.get(name).filter(|value| !value.is_empty());
        let filters = LEVELS.map(filter);
        let id = filter("id").cloned();
        if id.is_some()
            && (!query.is_empty()
                || filters.iter().any(Option::is_some)
                || params.contains_key("cursor"))
        {
            return Err("id is a lookup of its own and takes no names or cursor".to_string());
        }
        if id.as_ref().is_some_and(|id| id.len() > MAX_ID_BYTES) {
            return Err("id is too long".to_string());
        }
        if fitz_core::utils::route_shape::contains_control_character(typed) {
            return Err("Search names must not contain control characters".to_string());
        }
        // Sessions have no route: they match the whole text, slashes included.
        let session_text =
            (id.is_none() && scheme.is_none() && filters.iter().all(Option::is_none))
                .then(|| typed.to_string());
        let names = match id {
            Some(_) => None,
            // No route name holds a scheme.
            None if typed.contains("://") => None,
            None => match name_path(typed, filters) {
                Ok(names) => names,
                // Text that is no route can still start a session's identity.
                Err(_)
                    if session_text.is_some()
                        && domain.as_deref().is_none_or(|only| only == "sessions") =>
                {
                    None
                }
                Err(error) => return Err(error),
            },
        };

        let search = serde_json::to_vec(&(&route_family, &names, &session_text, filters))
            .map_err(|error| error.to_string())?;
        let mut options = Self {
            query,
            route_family,
            domain,
            limit,
            session_text,
            names,
            id,
            after: None,
            fingerprint: Sha256::digest(search).into(),
        };
        if let Some(token) = params.get("cursor") {
            options.after = Some(options.parse_cursor(token)?);
        }
        Ok(options)
    }

    /// An opaque cursor that only continues this search of `domain`. A search
    /// of every domain is continued one domain at a time.
    pub(super) fn cursor(&self, domain: &str, position: Position) -> String {
        let cursor = Cursor {
            search: self.fingerprint,
            domain: domain.to_string(),
            position,
        };
        let bytes = serde_json::to_vec(&cursor).expect("cursor contains only serializable values");
        URL_SAFE_NO_PAD.encode(bytes)
    }

    fn parse_cursor(&self, token: &str) -> Result<Position, String> {
        let error = || "Invalid search cursor".to_string();
        if token.len() > MAX_CURSOR_BYTES {
            return Err(error());
        }
        let data = URL_SAFE_NO_PAD.decode(token).map_err(|_| error())?;
        let cursor: Cursor = serde_json::from_slice(&data).map_err(|_| error())?;
        if cursor.search != self.fingerprint
            || self.domain.as_deref() != Some(cursor.domain.as_str())
        {
            return Err(error());
        }
        Ok(cursor.position)
    }
}

/// Join the scope filters and the typed path. `realm` and `area` come before the
/// query; `resource` and `operation` are exact filters on what it finds.
/// `None` means that they contradict each other.
fn name_path(query: &str, filters: [Option<&String>; 4]) -> Result<Option<NamePath>, String> {
    let [realm, area, resource, operation] = filters;
    if area.is_some() && realm.is_none() {
        return Err("area requires realm".to_string());
    }
    let mut parents: Vec<String> = [realm, area].into_iter().flatten().cloned().collect();
    parents.extend(query.split('/').map(str::to_string));
    // An operation is the whole rest of the path, as a Notice pattern may be.
    if parents.len() > LEVELS.len() {
        let rest = parents.split_off(LEVELS.len() - 1).join("/");
        parents.push(rest);
    }
    let mut prefix = parents.pop().unwrap_or_default();
    let level = parents.len();
    if parents.iter().any(String::is_empty) {
        return Err("q must be realm/area/resource/operation or a start of it".to_string());
    }
    if parents
        .iter()
        .chain([&prefix])
        .chain(filters.into_iter().flatten())
        .any(|part| fitz_core::utils::route_shape::contains_control_character(part))
    {
        return Err("Search names must not contain control characters".to_string());
    }

    let mut exact = false;
    for (index, filter) in [(2, resource), (3, operation)] {
        let Some(filter) = filter else {
            continue;
        };
        if index > level {
            return Err(format!(
                "The {} filter needs the names before it",
                LEVELS[index]
            ));
        }
        if index < level {
            if parents[index] != *filter {
                return Ok(None);
            }
        } else {
            if !filter.starts_with(&prefix) {
                return Ok(None);
            }
            prefix.clone_from(filter);
            exact = true;
        }
    }

    Ok(Some(NamePath {
        parents,
        prefix,
        exact,
    }))
}
