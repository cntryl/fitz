//! Live sessions have no route name. They match by the start of their id,
//! subject or identity value.

use super::model::{AdminSearchDomain, AdminSearchResult, SearchOptions};
use super::pager::Position;
use crate::boot::Runtime;
use crate::control::admin::SessionInfo;
use std::collections::BTreeMap;

/// Sessions of the searched families examined for one search.
pub(super) const MAX_EXAMINED_SESSIONS: usize = 10_000;

/// `None` when the search names a route, which no session has.
pub(super) fn search(
    runtime: &Runtime,
    options: &SearchOptions,
    families: &[u64],
    results: &mut Vec<AdminSearchResult>,
) -> Option<AdminSearchDomain> {
    let text = options.session_text.as_deref()?;
    let (sessions, incomplete) = runtime.sessions_of_families(families, MAX_EXAMINED_SESSIONS);
    let mut matches = sessions
        .into_iter()
        .filter_map(|session| {
            let position = Position {
                name: session.session_id.clone(),
                family: session.route_family,
            };
            if options
                .after
                .as_ref()
                .is_some_and(|after| position <= *after)
            {
                return None;
            }
            let matched: Vec<String> = [
                ("session_id", &session.session_id),
                ("subject", &session.subject),
                ("identity_value", &session.identity_value),
            ]
            .into_iter()
            .filter(|(_, value)| value.starts_with(text))
            .map(|(field, _)| field.to_string())
            .collect();
            (!matched.is_empty()).then_some((position, session, matched))
        })
        .collect::<Vec<_>>();
    matches.sort_by(|left, right| left.0.cmp(&right.0));
    let more = matches.len() > options.limit;
    matches.truncate(options.limit);
    let next_cursor = matches
        .last()
        .filter(|_| more)
        .map(|(position, ..)| options.cursor("sessions", position.clone()));

    results.extend(matches.into_iter().map(|(position, session, matched)| {
        let matched = if text.is_empty() { Vec::new() } else { matched };
        session_result(position.family, session, matched)
    }));

    Some(AdminSearchDomain {
        domain: "sessions".to_string(),
        next_cursor,
        unavailable: incomplete.then(|| "Only some live sessions were examined".to_string()),
    })
}

pub(super) fn session_result(
    family: u64,
    session: SessionInfo,
    matched: Vec<String>,
) -> AdminSearchResult {
    let title = if session.identity_value.is_empty() {
        format!("Session {}", session.session_id)
    } else {
        format!(
            "Session {} ({})",
            session.session_id, session.identity_value
        )
    };
    AdminSearchResult {
        id: format!("session:{family}:{}", session.session_id),
        domain: "sessions".to_string(),
        kind: "session".to_string(),
        route_family: Some(family.to_string()),
        realm: None,
        area: None,
        resource: None,
        operation: None,
        title,
        summary: format!(
            "{} transport, idle {}s, {} received / {} sent",
            session.transport,
            session.idle_seconds,
            session.messages_received,
            session.messages_sent
        ),
        health: Some("live".to_string()),
        href: "/sessions".to_string(),
        matched_fields: matched,
        metadata: BTreeMap::from([
            ("connected_at".to_string(), session.connected_at),
            ("remote_addr".to_string(), session.remote_addr),
        ]),
    }
}
