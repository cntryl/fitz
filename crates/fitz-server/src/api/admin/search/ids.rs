//! Lookup by exact id among what the broker holds in memory. No storage is
//! read, so ready and delayed Queue messages are not found.

use super::model::{AdminSearchDomain, AdminSearchResult, SearchOptions, LEVELS};
use crate::boot::Runtime;
use crate::control::admin::read_model::AdminReadModel;
use crate::runtime::routing::route_quad;
use crate::runtime::DomainKind;
use std::collections::BTreeMap;

/// Rows of one kind examined in one family.
pub(super) const MAX_EXAMINED_ROWS: usize = 10_000;

const TOO_MANY_ROWS: &str = "Too many rows to examine them all";

/// The matches of one domain.
#[derive(Default)]
struct Matches {
    results: Vec<AdminSearchResult>,
    /// Why some rows were not examined.
    missed: Vec<&'static str>,
}

impl Matches {
    /// Those of `rows` that `matches` accepts, from no more than the limit.
    fn examine<T>(
        &mut self,
        rows: impl IntoIterator<Item = T>,
        matches: impl Fn(&T) -> bool,
    ) -> Vec<T> {
        let mut rows = rows.into_iter();
        let found = rows
            .by_ref()
            .take(MAX_EXAMINED_ROWS)
            .filter(matches)
            .collect();
        if rows.next().is_some() {
            self.miss(TOO_MANY_ROWS);
        }
        found
    }

    /// `found`, noting rows that a read model left unexamined.
    fn examined<T>(&mut self, (found, more): (Vec<T>, bool)) -> Vec<T> {
        if more {
            self.miss(TOO_MANY_ROWS);
        }
        found
    }

    fn miss(&mut self, reason: &'static str) {
        if !self.missed.contains(&reason) {
            self.missed.push(reason);
        }
    }

    fn push(&mut self, entity: Entity<'_>) {
        let Entity {
            domain,
            kind,
            family,
            path,
            field,
            id,
            title,
            summary,
        } = entity;
        let joined = path.join("/");
        let part = |index: usize| path.get(index).cloned();
        debug_assert!(path.len() <= LEVELS.len());
        self.results.push(AdminSearchResult {
            // A transaction id repeats across sessions, so the position tells
            // equal ids apart.
            id: format!(
                "{domain}:{kind}:{family}:{joined}:{id}:{}",
                self.results.len()
            ),
            domain: domain.to_string(),
            kind: kind.to_string(),
            route_family: Some(family.to_string()),
            realm: part(0),
            area: part(1),
            resource: part(2),
            operation: part(3),
            title,
            summary,
            health: None,
            href: super::name_href(domain, &path),
            matched_fields: vec![field.to_string()],
            metadata: BTreeMap::from([(field.to_string(), id.to_string())]),
        });
    }
}

/// Something with an id, on one resource.
struct Entity<'a> {
    domain: &'static str,
    kind: &'static str,
    family: u64,
    path: Vec<String>,
    field: &'static str,
    id: &'a str,
    title: String,
    summary: String,
}

/// The domains that have ids, in result order. `None` is the live sessions.
const ID_DOMAINS: [Option<DomainKind>; 5] = [
    Some(DomainKind::Kv),
    Some(DomainKind::Lease),
    Some(DomainKind::Queue),
    Some(DomainKind::Rpc),
    None,
];

pub(super) fn search(
    runtime: &Runtime,
    options: &SearchOptions,
    id: &str,
    families: &[u64],
    results: &mut Vec<AdminSearchResult>,
) -> Vec<AdminSearchDomain> {
    let model = runtime.admin_read_model();
    let mut domains = Vec::new();
    for kind in ID_DOMAINS {
        let name = kind.map_or("sessions", DomainKind::as_str);
        if options.domain.as_deref().is_some_and(|only| only != name) {
            continue;
        }
        let mut matches = Matches::default();
        let mut unavailable = Vec::new();
        match kind {
            Some(kind) => {
                unavailable.extend(super::failed_message(runtime, kind, families));
                for &family in families {
                    lookup(&model, kind, family, id, &mut matches);
                }
            }
            None => session(runtime, id, families, &mut matches),
        }
        unavailable.extend(matches.missed.iter().map(ToString::to_string));
        if matches.results.len() > options.limit {
            matches.results.truncate(options.limit);
            unavailable.push(format!("Only {} matches are shown", options.limit));
        }
        results.append(&mut matches.results);
        domains.push(AdminSearchDomain {
            domain: name.to_string(),
            next_cursor: None,
            unavailable: (!unavailable.is_empty()).then(|| unavailable.join("; ")),
        });
    }
    domains
}

fn lookup(model: &AdminReadModel, kind: DomainKind, family: u64, id: &str, matches: &mut Matches) {
    match kind {
        DomainKind::Kv => transactions(model, family, id, matches),
        DomainKind::Lease => leases(model, family, id, matches),
        DomainKind::Queue => messages(model, family, id, matches),
        DomainKind::Rpc => pending_calls(model, family, id, matches),
        DomainKind::Notice | DomainKind::Stream | DomainKind::Schedule => {}
    }
}

fn transactions(model: &AdminReadModel, family: u64, id: &str, matches: &mut Matches) {
    let Ok(tx_id) = id.parse::<u64>() else {
        return;
    };
    let found = model
        .kv
        .transactions_with_id(family, tx_id, MAX_EXAMINED_ROWS);
    for tx in matches.examined(found) {
        matches.push(Entity {
            domain: "kv",
            kind: "transaction",
            family,
            path: vec![tx.realm, tx.area, tx.resource],
            field: "tx_id",
            id,
            title: format!("KV transaction {tx_id}"),
            summary: format!(
                "{}, {} operations, idle {}s",
                tx.mode, tx.operations_count, tx.idle_seconds
            ),
        });
    }
}

fn leases(model: &AdminReadModel, family: u64, holder: &str, matches: &mut Matches) {
    let found = model.lease.leases_of(family, holder, MAX_EXAMINED_ROWS);
    for lease in matches.examined(found) {
        let title = format!("Lease held by {}", lease.holder());
        matches.push(Entity {
            domain: "lease",
            kind: "lease",
            family,
            path: vec![lease.realm, lease.area, lease.resource],
            field: if lease.owner_id == holder {
                "owner_id"
            } else {
                "session_id"
            },
            id: holder,
            title,
            summary: format!("Expires {}", lease.expires_at),
        });
    }
}

fn messages(model: &AdminReadModel, family: u64, id: &str, matches: &mut Matches) {
    let Ok(message_id) = id.parse::<u64>() else {
        return;
    };
    let inflight = model.queue.queue_inflight_rows();
    for message in matches.examine(inflight.scoped(Some(family)), |row| {
        row.message_id == message_id
    }) {
        matches.push(Entity {
            domain: "queue",
            kind: "inflight_message",
            family,
            path: vec![
                message.realm.clone(),
                message.area.clone(),
                message.resource.clone(),
            ],
            field: "message_id",
            id,
            title: format!("In-flight message {message_id}"),
            summary: format!(
                "Held by session {}, attempt {}, expires {}",
                message.session_id, message.attempts, message.expires_at
            ),
        });
    }
    drop(inflight);

    let dead_letters = model.queue.queue_dead_letters_rows();
    for message in matches.examine(dead_letters.scoped(Some(family)), |row| {
        row.message_id == message_id
    }) {
        matches.push(Entity {
            domain: "queue",
            kind: "dead_letter_message",
            family,
            path: vec![
                message.realm.clone(),
                message.area.clone(),
                message.resource.clone(),
            ],
            field: "message_id",
            id,
            title: format!("Dead-lettered message {message_id}"),
            summary: format!("{} attempts, {}", message.attempts, message.reason),
        });
    }
    let listed = dead_letters
        .scoped(Some(family))
        .take(MAX_EXAMINED_ROWS)
        .count();
    drop(dead_letters);
    let queues = model.queue.queues_rows();
    let counted: usize = matches
        .examine(queues.scoped(Some(family)), |_| true)
        .iter()
        .map(|queue| queue.messages_dead_lettered)
        .sum();
    if counted > listed {
        matches.miss("Some dead letters have not been read yet");
    }
}

fn pending_calls(model: &AdminReadModel, family: u64, id: &str, matches: &mut Matches) {
    let pending = model.rpc.rpc_pending_rows();
    for call in matches.examine(pending.scoped(Some(family)), |row| row.correlation_id == id) {
        let Some(route) = route_quad(&call.route) else {
            continue;
        };
        matches.push(Entity {
            domain: "rpc",
            kind: "pending_call",
            family,
            path: [route.realm, route.area, route.resource, route.operation]
                .map(str::to_string)
                .to_vec(),
            field: "correlation_id",
            id,
            title: format!("Pending call {id}"),
            summary: format!("Waiting {}s", call.age_seconds),
        });
    }
}

fn session(runtime: &Runtime, id: &str, families: &[u64], matches: &mut Matches) {
    let found = runtime
        .find_session(id)
        .filter(|session| families.contains(&session.route_family));
    if let Some(session) = found {
        let family = session.route_family;
        let matched = vec!["session_id".to_string()];
        matches
            .results
            .push(super::sessions::session_result(family, session, matched));
    }
}
