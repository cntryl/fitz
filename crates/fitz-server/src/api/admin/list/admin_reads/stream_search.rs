//! Bounded committed record search with a cursor across resources and offsets.
use super::super::{
    ResourcePath, Response, RouteFamily, Runtime, StreamRecordsResponse, StreamSearchRequest,
};
use super::stream::stream_read_item_to_admin_record;
use crate::api::admin::{error_response, json_response};
use crate::domains::stream::admin::{AdminStreamReadRequest, StreamCatalogPosition};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use hyper::StatusCode;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const CATALOG_BUDGET: usize = 16;
const BODY_BUDGET: usize = 2 * 1024 * 1024;

#[derive(Deserialize, Serialize)]
struct SearchCursor {
    scope: [u8; 32],
    position: StreamCatalogPosition,
    offset: Option<u64>,
}

pub(crate) fn stream_search(runtime: &Runtime, request: &StreamSearchRequest) -> Response {
    let scope = search_scope(request);
    let cursor = match parse_cursor(request, scope) {
        Ok(cursor) => cursor,
        Err(error) => return error_response(StatusCode::BAD_REQUEST, error),
    };
    let (records, next) = match search_page(runtime, request, cursor) {
        Ok(page) => page,
        Err(error) => return error_response(StatusCode::SERVICE_UNAVAILABLE, &error),
    };
    let next_cursor = next.and_then(|(position, offset)| {
        let cursor = SearchCursor {
            scope,
            position,
            offset,
        };
        serde_json::to_vec(&cursor)
            .ok()
            .map(|bytes| URL_SAFE_NO_PAD.encode(bytes))
    });
    json_response(StreamRecordsResponse {
        route_family: request.family,
        realm: request.realm.clone(),
        area: request.area.clone(),
        resource: request.resource.clone(),
        from_offset: request.from_offset,
        limit: request.limit,
        has_more: next_cursor.is_some(),
        next_cursor,
        records,
    })
}

type Continuation = (StreamCatalogPosition, Option<u64>);

fn search_page(
    runtime: &Runtime,
    request: &StreamSearchRequest,
    cursor: Option<SearchCursor>,
) -> Result<(Vec<super::super::StreamAdminRecord>, Option<Continuation>), String> {
    let family = RouteFamily::try_from(request.family)
        .expect("admin route family is validated at the HTTP boundary");
    let after = cursor.as_ref().map(|cursor| cursor.position.clone());
    let resume = cursor.and_then(|cursor| cursor.offset.map(|offset| (cursor.position, offset)));
    let exact = request
        .realm
        .as_ref()
        .zip(request.area.as_ref())
        .zip(request.resource.as_ref());
    let (candidates, next) = if let Some(((realm, area), resource)) = exact {
        let position = StreamCatalogPosition {
            realm: realm.clone(),
            area: area.clone(),
            resource: resource.clone(),
        };
        (
            if after.is_none() {
                vec![position]
            } else {
                vec![]
            },
            None,
        )
    } else {
        let catalog = runtime.stream_catalog_page(
            family,
            request.realm.as_deref(),
            request.area.as_deref(),
            after,
            CATALOG_BUDGET,
        )?;
        (catalog.entries, catalog.next_after)
    };
    let mut candidates = resume
        .into_iter()
        .chain(
            candidates
                .into_iter()
                .filter(|position| {
                    request
                        .resource
                        .as_ref()
                        .is_none_or(|resource| position.resource == *resource)
                })
                .map(|position| (position, request.from_offset)),
        )
        .peekable();
    let mut records = Vec::new();
    let mut bytes = 0usize;
    while let Some((position, offset)) = candidates.next() {
        let path = ResourcePath {
            realm: &position.realm,
            area: &position.area,
            resource: &position.resource,
        };
        let (items, cursor) = runtime.stream_read_resource_records(&AdminStreamReadRequest {
            family,
            realm: path.realm,
            area: path.area,
            resource: path.resource,
            from_offset: offset,
            limit: u64::try_from(request.limit - records.len()).unwrap_or(u64::MAX),
            discriminator: request.discriminator.clone(),
        })?;
        for item in items {
            let Some(record) = stream_read_item_to_admin_record(request.family, &path, item) else {
                continue;
            };
            bytes = bytes
                .saturating_add(record.body.len_bytes)
                .saturating_add(record.metadata.as_ref().map_or(0, |meta| meta.len_bytes));
            if !records.is_empty() && bytes > BODY_BUDGET {
                let offset = record.resource_offset;
                return Ok((records, Some((position, Some(offset)))));
            }
            records.push(record);
        }
        if cursor.has_more {
            let offset = cursor.last_resource_offset.saturating_add(1);
            return Ok((records, Some((position, Some(offset)))));
        }
        if records.len() >= request.limit || bytes >= BODY_BUDGET {
            let more = candidates.peek().is_some() || next.is_some();
            return Ok((records, more.then_some((position, None))));
        }
    }
    Ok((records, next.map(|position| (position, None))))
}

fn search_scope(request: &StreamSearchRequest) -> [u8; 32] {
    let scope = (
        request.family,
        &request.realm,
        &request.area,
        &request.resource,
        request.from_offset,
        &request.discriminator,
    );
    let encoded =
        serde_json::to_vec(&scope).expect("search scope contains only serializable values");
    Sha256::digest(encoded).into()
}

fn parse_cursor(
    request: &StreamSearchRequest,
    scope: [u8; 32],
) -> Result<Option<SearchCursor>, &'static str> {
    const ERROR: &str = "Invalid Stream search cursor";
    let Some(token) = request.cursor.as_deref() else {
        return Ok(None);
    };
    if token.len() > 4096 {
        return Err(ERROR);
    }
    let data = URL_SAFE_NO_PAD.decode(token).map_err(|_| ERROR)?;
    let cursor: SearchCursor = serde_json::from_slice(&data).map_err(|_| ERROR)?;
    let position = &cursor.position;
    if cursor.scope != scope
        || request
            .realm
            .as_ref()
            .is_some_and(|realm| position.realm != *realm)
        || request
            .area
            .as_ref()
            .is_some_and(|area| !position.area.is_empty() && position.area != *area)
        || cursor.offset.is_some_and(|offset| {
            offset < request.from_offset
                || position.area.is_empty()
                || position.resource.is_empty()
                || request
                    .resource
                    .as_ref()
                    .is_some_and(|resource| position.resource != *resource)
        })
    {
        return Err(ERROR);
    }
    Ok(Some(cursor))
}
