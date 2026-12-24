//! Where each domain keeps names in order.

use crate::control::admin::read_model::AdminReadModel;
use crate::runtime::routing::{route_quad, RouteFamily};
use crate::runtime::DomainKind;
use crate::storage::name_scan::{seek_name, NameKeys, NameSeek};
use crate::storage::FitzStorageEngine;
use fitz_core::projection::ResourceIdentity;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

/// Registrations read to list the operations of one resource.
const MAX_REGISTRATIONS: usize = 10_000;

/// Seeks the first name from the given bound on. See
/// [`crate::storage::name_scan::seek_name`].
type Source<'a> = Box<dyn FnMut(&str) -> Result<NameSeek, String> + 'a>;

/// The names one level below `parents` in each family. At most one storage
/// transaction is open at a time.
pub(super) struct Seeker<'a> {
    memory: BTreeMap<u64, Vec<Source<'a>>>,
    stored: Option<(&'a FitzStorageEngine, NameKeys)>,
    open: Option<(u64, Source<'a>)>,
    parents: &'a [String],
    /// The domain stores resources, and they cannot be read.
    pub stored_missing: bool,
}

impl<'a> Seeker<'a> {
    pub(super) fn new(
        model: &'a AdminReadModel,
        store: Option<&'a FitzStorageEngine>,
        kind: DomainKind,
        families: &[u64],
        parents: &'a [String],
    ) -> Result<Self, String> {
        let memory: BTreeMap<_, _> = families
            .iter()
            .map(|&family| Ok((family, in_memory(model, kind, family, parents)?)))
            .collect::<Result<_, String>>()?;
        let keys = stored_keys(kind).filter(|_| parents.len() < 3);
        Ok(Self {
            memory,
            stored: keys.and_then(|keys| store.map(|store| (store, keys))),
            open: None,
            parents,
            stored_missing: keys.is_some() && store.is_none(),
        })
    }

    pub(super) fn seek(&mut self, family: u64, lower: &str) -> Result<NameSeek, String> {
        let mut seek = NameSeek::End;
        for source in self.memory.get_mut(&family).into_iter().flatten() {
            seek = earlier(seek, source(lower)?);
        }
        let Some((store, keys)) = self.stored else {
            return Ok(seek);
        };
        if self.open.as_ref().is_none_or(|(open, _)| *open != family) {
            self.open = None;
            self.open = Some((family, stored(store, family, keys, self.parents)?));
        }
        if let Some((_, source)) = &mut self.open {
            seek = earlier(seek, source(lower)?);
        }
        Ok(seek)
    }
}

/// The answer of two sources for one bound: the earlier name, and a match
/// before a skip of the same name.
fn earlier(left: NameSeek, right: NameSeek) -> NameSeek {
    fn order(seek: &NameSeek) -> (bool, &str, bool) {
        match seek {
            NameSeek::Found(name) => (false, name, false),
            NameSeek::Skipped(name) => (false, name, true),
            NameSeek::End => (true, "", false),
        }
    }
    if order(&right) < order(&left) {
        right
    } else {
        left
    }
}

fn stored_keys(kind: DomainKind) -> Option<NameKeys> {
    match kind {
        DomainKind::Kv => Some(crate::domains::kv::admin::STORED_NAME_KEYS),
        DomainKind::Stream => Some(crate::domains::stream::admin::STORED_NAME_KEYS),
        DomainKind::Queue => Some(crate::domains::queue::STORED_NAME_KEYS),
        DomainKind::Notice | DomainKind::Rpc | DomainKind::Lease | DomainKind::Schedule => None,
    }
}

/// The sources of the names that the read model holds for one family.
fn in_memory<'a>(
    model: &'a AdminReadModel,
    kind: DomainKind,
    family: u64,
    parents: &'a [String],
) -> Result<Vec<Source<'a>>, String> {
    let mut list = Vec::new();
    if let [realm, area, resource] = parents {
        let identity = (family, realm.clone(), area.clone(), resource.clone());
        match kind {
            DomainKind::Schedule => list.push(schedule_operations(model, identity)),
            DomainKind::Rpc => list.push(rpc_operations(model, &identity)?),
            DomainKind::Notice => list.push(notice_operations(model, &identity)?),
            DomainKind::Kv | DomainKind::Queue | DomainKind::Stream | DomainKind::Lease => {}
        }
        return Ok(list);
    }

    match kind {
        DomainKind::Kv => list.push(identities(family, parents, move |start| {
            model.kv.resources_from(start, 1, |_| true).pop()
        })),
        DomainKind::Stream => {}
        DomainKind::Queue => list.push(identities(family, parents, move |start| {
            let rows = model.queue.queues_rows();
            rows.resource_page(start.clone(), |_| true, None, 1).pop()
        })),
        DomainKind::Notice => list.push(identities(family, parents, move |start| {
            model.notice.resources_from(start, 1, |_| true).pop()
        })),
        DomainKind::Rpc => {
            list.push(identities(family, parents, move |start| {
                let rows = model.rpc.rpc_workers_rows();
                rows.resource_page(start.clone(), |_| true, None, 1).pop()
            }));
            list.push(identities(family, parents, move |start| {
                let rows = model.rpc.rpc_pending_rows();
                rows.resource_page(start.clone(), |_| true, None, 1).pop()
            }));
        }
        DomainKind::Lease => list.push(identities(family, parents, move |start| {
            model.lease.lease_identities_from(start, 1, |_| true).pop()
        })),
        DomainKind::Schedule => list.push(identities(family, parents, move |start| {
            let (family, realm, area, resource) = start.clone();
            let start = (family, realm, area, resource, String::new());
            let rows = model.schedule.schedules_rows();
            let next = rows
                .range(start..)
                .next()
                .map(|(key, _)| (key.0, key.1.clone(), key.2.clone(), key.3.clone()));
            next
        })),
    }
    Ok(list)
}

/// Seek a sorted index of resources. `next` returns its first resource from a
/// given one on.
fn identities<'a>(
    family: u64,
    parents: &'a [String],
    next: impl Fn(&ResourceIdentity) -> Option<ResourceIdentity> + 'a,
) -> Source<'a> {
    Box::new(move |lower| {
        let level = parents.len();
        let part = |index: usize| match index.cmp(&level) {
            std::cmp::Ordering::Less => parents[index].clone(),
            std::cmp::Ordering::Equal => lower.to_string(),
            std::cmp::Ordering::Greater => String::new(),
        };
        let start = (family, part(0), part(1), part(2));
        let found = next(&start).filter(|key| {
            key.0 == family
                && [&key.1, &key.2, &key.3]
                    .into_iter()
                    .zip(parents)
                    .all(|(name, parent)| name == parent)
        });
        Ok(found.map_or(NameSeek::End, |key| {
            let mut names = [key.1, key.2, key.3];
            NameSeek::Found(std::mem::take(&mut names[level]))
        }))
    })
}

/// Seek stored keys on the calling thread, so that no family thread waits.
fn stored<'a>(
    store: &FitzStorageEngine,
    family: u64,
    keys: NameKeys,
    parents: &'a [String],
) -> Result<Source<'a>, String> {
    let family = RouteFamily::try_from(family).map_err(|_| "invalid route family".to_string())?;
    let transaction = store
        .begin_tx(family.id(), cntryl_midge::TransactionMode::ReadOnly)
        .map_err(|error| format!("Stored resources cannot be read: {error}"))?;
    let parents: Vec<&str> = parents.iter().map(String::as_str).collect();
    Ok(Box::new(move |lower| {
        seek_name(&transaction, keys, &parents, lower)
    }))
}

fn schedule_operations(model: &AdminReadModel, identity: ResourceIdentity) -> Source<'_> {
    Box::new(move |lower| {
        let (family, realm, area, resource) = identity.clone();
        let start = (family, realm, area, resource, lower.to_string());
        let rows = model.schedule.schedules_rows();
        let found = rows.range(start..).next().filter(|(key, _)| {
            key.0 == identity.0 && key.1 == identity.1 && key.2 == identity.2 && key.3 == identity.3
        });
        Ok(found.map_or(NameSeek::End, |(key, _)| NameSeek::Found(key.4.clone())))
    })
}

fn rpc_operations<'a>(
    model: &AdminReadModel,
    identity: &ResourceIdentity,
) -> Result<Source<'a>, String> {
    let workers = model.rpc.rpc_workers_rows();
    let pending = model.rpc.rpc_pending_rows();
    let mut routes = workers
        .resource_rows(identity)
        .map(|worker| worker.route.as_str())
        .chain(
            pending
                .resource_rows(identity)
                .map(|request| request.route.as_str()),
        );
    let examined: Vec<&str> = routes.by_ref().take(MAX_REGISTRATIONS).collect();
    let more = routes.next().is_some();
    let names = examined
        .into_iter()
        .filter_map(route_quad)
        .map(|parts| parts.operation);
    operations(names, more)
}

fn notice_operations<'a>(
    model: &AdminReadModel,
    identity: &ResourceIdentity,
) -> Result<Source<'a>, String> {
    let (patterns, more) = model.notice.patterns_on(identity, MAX_REGISTRATIONS);
    // The whole rest of a pattern, as deep as it goes.
    let names = patterns.iter().filter_map(|pattern| {
        let path = pattern
            .split_once("://")
            .map_or(pattern.as_str(), |(_, path)| path);
        path.splitn(4, '/').nth(3)
    });
    operations(names, more)
}

/// Seek the operations of one resource, wildcards as the pages show them.
fn operations<'a, 'routes>(
    names: impl IntoIterator<Item = &'routes str>,
    more: bool,
) -> Result<Source<'a>, String> {
    if more {
        return Err("Too many registrations on this resource to list its operations".to_string());
    }
    let operations: BTreeSet<String> = names.into_iter().map(str::to_string).collect();
    Ok(Box::new(move |lower| {
        let next = operations
            .range::<str, _>((Bound::Included(lower), Bound::Unbounded))
            .next();
        Ok(next.map_or(NameSeek::End, |name| NameSeek::Found(name.clone())))
    }))
}
