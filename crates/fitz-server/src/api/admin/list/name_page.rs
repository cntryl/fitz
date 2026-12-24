//! `limit` and `cursor` for the Lease, Schedule, Notice, RPC and Queue lists.
//!
//! Each of these lists holds one row for a name, sorted by that name. A cursor
//! holds the last name of its page, so names that come and go between two pages
//! move no other name from one page to another.

use super::{parse_admin_record_limit, parse_query_params};
use crate::api::admin::{error_response, json_response};
use crate::api::http::Response;
use crate::runtime::DomainKind;
use base64::Engine;
use serde::{Deserialize, Serialize};

const INVALID_CURSOR: &str = "Invalid cursor query parameter";
const ENCODING: base64::engine::GeneralPurpose = base64::engine::general_purpose::URL_SAFE_NO_PAD;

/// The list that a cursor belongs to. A list of realms has neither `realm` nor
/// `area`, a list of areas has a `realm`, and a list of resources has both.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct ListScope {
    domain: String,
    family: Option<u64>,
    realm: Option<String>,
    area: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct NameCursor<S, N> {
    list: S,
    after: N,
}

/// The page that a request asks for.
pub(crate) struct NamePage {
    list: ListScope,
    after: Option<String>,
    limit: usize,
}

#[derive(Serialize)]
struct Paged<T> {
    #[serde(flatten)]
    list: T,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_cursor: Option<String>,
}

impl NamePage {
    /// `None` when the request sends neither `limit` nor `cursor`.
    fn parse(uri: &hyper::Uri, list: ListScope) -> Result<Option<Self>, String> {
        let params = parse_query_params(uri);
        let cursor = params.get("cursor");
        if cursor.is_none() && !params.contains_key("limit") {
            return Ok(None);
        }
        let limit = parse_admin_record_limit(uri)?;
        let after = cursor
            .map(|token| -> Result<String, &str> {
                let bytes = ENCODING.decode(token).map_err(|_| INVALID_CURSOR)?;
                let cursor: NameCursor<ListScope, String> =
                    serde_json::from_slice(&bytes).map_err(|_| INVALID_CURSOR)?;
                if cursor.list == list {
                    Ok(cursor.after)
                } else {
                    Err(INVALID_CURSOR)
                }
            })
            .transpose()?;
        Ok(Some(Self { list, after, limit }))
    }

    /// Leaves the rows of this page in `rows`, which are sorted by `name`, and
    /// returns the cursor of the next page if there is one.
    fn cut<R>(&self, rows: &mut Vec<R>, name: fn(&R) -> &str) -> Option<String> {
        if let Some(after) = &self.after {
            let start = rows.partition_point(|row| name(row) <= after.as_str());
            rows.drain(..start);
        }
        if rows.len() <= self.limit {
            return None;
        }
        rows.truncate(self.limit);
        let cursor = NameCursor {
            list: &self.list,
            after: name(rows.last()?),
        };
        serde_json::to_vec(&cursor)
            .ok()
            .map(|bytes| ENCODING.encode(bytes))
    }
}

/// Answers a list request with the page it asks for. The Stream and KV lists
/// are not paged here; their pages come from the inventory routes.
pub(crate) fn name_paged(
    uri: &hyper::Uri,
    scheme: &str,
    family: Option<u64>,
    realm: Option<&str>,
    area: Option<&str>,
    respond: impl FnOnce(Option<&NamePage>) -> Response,
) -> Response {
    let paged = matches!(
        DomainKind::from_scheme(scheme),
        Some(
            DomainKind::Lease
                | DomainKind::Schedule
                | DomainKind::Notice
                | DomainKind::Rpc
                | DomainKind::Queue
        )
    );
    if !paged {
        return respond(None);
    }
    let list = ListScope {
        domain: scheme.to_string(),
        family,
        realm: realm.map(str::to_string),
        area: area.map(str::to_string),
    };
    match NamePage::parse(uri, list) {
        Ok(page) => respond(page.as_ref()),
        Err(message) => error_response(hyper::StatusCode::BAD_REQUEST, &message),
    }
}

/// The JSON of `list`, cut to `page`. Without a page it is the whole list.
pub(crate) fn list_response<T: Serialize, R>(
    page: Option<&NamePage>,
    mut list: T,
    rows: fn(&mut T) -> &mut Vec<R>,
    name: fn(&R) -> &str,
) -> Response {
    let Some(page) = page else {
        return json_response(list);
    };
    let next_cursor = page.cut(rows(&mut list), name);
    json_response(Paged { list, next_cursor })
}
