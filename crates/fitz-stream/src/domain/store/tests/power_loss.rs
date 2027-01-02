//! Random histories of commits, DROPs, compaction and flushes, cut off by power
//! loss. What a restarted broker reads must be a prefix of the history that
//! holds every synchronous write, and the same prefix through every selector.

use super::cloud_crash::CloudBroker;
use super::single_event_sync::CrashStore;
use super::*;
use crate::domain::protocol::{ReadCursor, StreamFilterClause};
use crate::domain::StreamDropScope;
use fitz_core::runtime::routing::RouteFamily;

const FAMILY: u64 = 1;
const REALMS: [&str; 2] = ["north", "south"];
const AREAS: [&str; 2] = ["orders", "billing"];
const RESOURCES: [&str; 3] = ["r0", "r1", "r2"];
const PAGE: u64 = 50;
const SEEDS: [u64; 4] = [1, 2, 3, 4];
const STEPS: usize = 40;
/// Short, so that some losses find part of the buffered writes uploaded.
const UPLOAD_DELAY: std::time::Duration = std::time::Duration::from_millis(20);

/// Repeatable random choices, so that a seed names one history.
struct Random(u64);

impl Random {
    fn below(&mut self, end: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        usize::try_from(self.0 >> 33).expect("31 bits") % end
    }

    fn pick<T: Copy>(&mut self, choices: &[T]) -> T {
        choices[self.below(choices.len())]
    }

    fn write_mode(&mut self) -> StreamWriteMode {
        self.pick(&[StreamWriteMode::Sync, StreamWriteMode::Buffered])
    }
}

type Row = (u64, Bytes);

/// A selector of the READ matrix, or a DROP scope. `None` is a wildcard.
#[derive(Clone, Copy, Debug)]
struct Selector {
    realm: Option<&'static str>,
    area: Option<&'static str>,
    resource: Option<&'static str>,
}

impl Selector {
    fn all() -> Vec<Self> {
        fn names(names: &[&'static str]) -> Vec<Option<&'static str>> {
            names.iter().copied().map(Some).chain([None]).collect()
        }
        let mut all = Vec::new();
        for realm in names(&REALMS) {
            for area in names(&AREAS) {
                for resource in names(&RESOURCES) {
                    all.push(Self {
                        realm,
                        area,
                        resource,
                    });
                }
            }
        }
        all
    }

    fn matches(&self, event: &Event) -> bool {
        self.realm.is_none_or(|realm| realm == event.realm)
            && self.area.is_none_or(|area| area == event.area)
            && self.resource.is_none_or(|name| name == event.resource)
    }

    /// The offset that the selector reads by: resource, area, realm or global.
    fn axis(&self) -> usize {
        match (self.realm, self.area, self.resource) {
            (Some(_), Some(_), Some(_)) => 0,
            (Some(_), Some(_), None) => 1,
            (Some(_), None, _) => 2,
            (None, _, _) => 3,
        }
    }

    fn read_page(
        &self,
        store: &StreamStore,
        from_offset: u64,
    ) -> Result<(Vec<StreamReadItem>, ReadCursor), String> {
        let (family, limit, max_bytes) = (FAMILY, PAGE, None);
        match (self.realm, self.area, self.resource) {
            (Some(realm), Some(area), Some(resource)) => store.read_resource(&ReadResourceParams {
                family,
                realm,
                area,
                resource,
                from_offset,
                limit,
                max_bytes,
            }),
            (Some(realm), Some(area), None) => {
                store.read_area(family, realm, area, from_offset, limit, max_bytes)
            }
            (Some(realm), None, Some(resource)) => store.read_realm_resource_posting(
                &ReadRealmPostingParams {
                    family,
                    realm,
                    resource,
                    from_offset,
                    limit,
                    max_bytes,
                },
                None,
            ),
            (Some(realm), None, None) => {
                store.read_realm(family, realm, from_offset, limit, max_bytes)
            }
            (None, area, resource) => store.read_global_posting(
                &ReadGlobalPostingParams {
                    family,
                    from_offset,
                    limit,
                    max_bytes,
                    area,
                    resource,
                },
                None,
            ),
        }
    }

    /// Everything that a client reads which follows the cursor.
    fn read(&self, store: &StreamStore) -> Result<Vec<Row>, String> {
        let axis = self.axis();
        let mut rows = Vec::new();
        let mut from = 0;
        loop {
            let (items, cursor) = self.read_page(store, from)?;
            for record in event_records(items) {
                let offsets = [
                    Some(record.resource_offset),
                    record.area_offset,
                    record.realm_offset,
                    record.global_offset,
                ];
                rows.push((offsets[axis].expect("an offset on the axis"), record.body));
            }
            if !cursor.has_more {
                return Ok(rows);
            }
            let last = [
                Some(cursor.last_resource_offset),
                cursor.last_area_offset,
                cursor.last_realm_offset,
                cursor.last_global_offset,
            ];
            match last[axis] {
                Some(last) if last >= from => from = last + 1,
                last => return Err(format!("no progress from {from}: {last:?}")),
            }
        }
    }
}

struct Event {
    realm: &'static str,
    area: &'static str,
    resource: &'static str,
    offsets: [u64; 4],
    body: Bytes,
    labeled: bool,
}

enum Operation {
    Commit(Vec<Event>),
    Drop(Selector),
}

trait Broker: Sized {
    fn engine(&self) -> &Arc<cntryl_midge::Engine>;
    fn store(&self) -> &StreamStore;
    /// Forget what the store keeps in memory.
    fn reopen_store(&mut self);
    /// The broker that starts from what a power loss at this moment leaves.
    fn after_power_loss(&self, random: &mut Random) -> Self;
}

impl Broker for CrashStore {
    fn engine(&self) -> &Arc<cntryl_midge::Engine> {
        &self.engine
    }

    fn store(&self) -> &StreamStore {
        &self.store
    }

    fn reopen_store(&mut self) {
        self.store = StreamStore::new(self.engine.clone());
    }

    fn after_power_loss(&self, random: &mut Random) -> Self {
        let device = self.device.fork();
        device.process_crash();
        // Writes that were not synced yet are all lost, all kept, or mixed.
        match random.below(6) {
            0 => device.power_loss_with(|_| 0),
            1 => device.power_loss_with(|decision| decision.options - 1),
            _ => device.power_loss(random.below(usize::MAX) as u64),
        }
        self.restart(device)
    }
}

impl Broker for CloudBroker {
    fn engine(&self) -> &Arc<cntryl_midge::Engine> {
        &self.engine
    }

    fn store(&self) -> &StreamStore {
        &self.store
    }

    fn reopen_store(&mut self) {
        self.store = Self::open_store(&self.engine);
    }

    fn after_power_loss(&self, _random: &mut Random) -> Self {
        self.replace()
    }
}

/// A broker and what it was told to do.
struct History<B> {
    random: Random,
    broker: B,
    operations: Vec<Operation>,
    /// So many of the first operations must survive a power loss.
    synced: usize,
    compactions: usize,
    power_losses: usize,
}

impl<B: Broker> History<B> {
    fn new(seed: u64, broker: B) -> Self {
        Self {
            random: Random(seed),
            broker,
            operations: Vec::new(),
            synced: 0,
            compactions: 0,
            power_losses: 0,
        }
    }

    fn record(&mut self, operation: Operation, mode: StreamWriteMode) {
        self.operations.push(operation);
        if mode == StreamWriteMode::Sync {
            self.synced = self.operations.len();
        }
    }

    fn step(&mut self) -> Result<(), String> {
        let compacted = match self.random.below(20) {
            0..=9 => {
                for _ in 0..=self.random.below(6) {
                    self.commit()?;
                }
                false
            }
            10..=16 => self.compact()?,
            17 => {
                self.drop_scope()?;
                false
            }
            18 => {
                self.flush();
                false
            }
            _ => {
                self.broker.reopen_store();
                false
            }
        };
        // Storage writes a compaction in one go, so a cut inside it is rare.
        // Take every chance.
        if compacted || self.random.below(8) == 0 {
            self.lose_power()?;
        }
        Ok(())
    }

    /// Run maintenance until it has compacted something.
    fn compact(&mut self) -> Result<bool, String> {
        for _ in 0..20 {
            let compactions = self
                .broker
                .store()
                .run_maintenance(FAMILY)?
                .buckets_compacted;
            if compactions > 0 {
                self.compactions += compactions;
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn commit(&mut self) -> Result<(), String> {
        // Most commits share a resource, so that its buckets fill up.
        let [realm, area, resource] = if self.random.below(4) == 0 {
            [
                self.random.pick(&REALMS),
                self.random.pick(&AREAS),
                self.random.pick(&RESOURCES),
            ]
        } else {
            [REALMS[0], AREAS[0], RESOURCES[0]]
        };
        // The longest batch ends in a bucket after the one it starts in.
        let count = self.random.pick(&[1, 1, 1, 2, 5, 70]);
        // The largest bodies are stored apart from their page.
        let sizes: &[usize] = if count > 5 {
            &[0, 10]
        } else {
            &[0, 900, 15_900, 17_000]
        };
        let events: Vec<EventPayload> = (0..count)
            .map(|index| {
                let mut body = format!("{}.{index}|", self.operations.len()).into_bytes();
                body.resize(body.len() + self.random.pick(sizes), b'p');
                EventPayload {
                    body: body.into(),
                    metadata: None,
                    discriminator: (self.random.below(2) == 0).then(|| "label".into()),
                }
            })
            .collect();
        let mode = self.random.write_mode();
        let store = self.broker.store();
        let committed = store.commit_records(CommitRecordsParams {
            family: FAMILY,
            realm,
            area,
            resource,
            expected_resource_next_offset: store
                .get_next_resource_offset(FAMILY, realm, area, resource)?,
            events: &events,
            ingest_metadata: None,
            mode,
        })?;
        let first = [
            committed.first_resource_offset,
            committed.first_area_offset,
            committed.first_realm_offset,
            committed.first_global_offset,
        ];
        let events = (0..).zip(events).map(|(index, event)| Event {
            realm,
            area,
            resource,
            offsets: first.map(|offset| offset + index),
            body: event.body,
            labeled: event.discriminator.is_some(),
        });
        self.record(Operation::Commit(events.collect()), mode);
        Ok(())
    }

    fn drop_scope(&mut self) -> Result<(), String> {
        let realm = self.random.pick(&REALMS);
        let area = self.random.pick(&AREAS);
        let resource = self.random.pick(&RESOURCES);
        let (route, area, resource) = match self.random.below(4) {
            0 => (format!("stream://{realm}/*"), None, None),
            1 => (format!("stream://{realm}/{area}/*"), Some(area), None),
            _ => (
                format!("stream://{realm}/{area}/{resource}"),
                Some(area),
                Some(resource),
            ),
        };
        let scope = StreamDropScope::parse(RouteFamily::new(1), &route)?;
        let mode = self.random.write_mode();
        self.broker.store().drop_scope(&scope, mode)?;
        let dropped = Selector {
            realm: Some(realm),
            area,
            resource,
        };
        self.record(Operation::Drop(dropped), mode);
        Ok(())
    }

    fn flush(&mut self) {
        let engine = self.broker.engine();
        let families = engine.list_column_families().expect("list families");
        let family = families
            .iter()
            .find(|family| u64::from(family.id()) == FAMILY);
        engine
            .flush_cf(family.expect("the Stream family"))
            .expect("flush the Stream family");
        self.synced = self.operations.len();
    }

    /// Cut the power and compare what a restarted broker still has. Then go on
    /// with either broker.
    fn lose_power(&mut self) -> Result<(), String> {
        self.power_losses += 1;
        let recovered = self.broker.after_power_loss(&mut self.random);
        let kept = self.surviving(recovered.store(), self.synced)?;
        if self.random.below(2) == 0 {
            self.operations.truncate(kept);
            self.synced = kept;
            self.broker = recovered;
        } else {
            finish_maintenance(recovered.store())?;
            let compacted = self.surviving(recovered.store(), self.synced)?;
            if compacted != kept {
                return Err(format!(
                    "compaction changed {kept} operations to {compacted}"
                ));
            }
        }
        Ok(())
    }

    /// How many operations `store` holds. They are at least `synced` and form a
    /// prefix, or this is an error.
    fn surviving(&self, store: &StreamStore, synced: usize) -> Result<usize, String> {
        let mut views = Vec::new();
        for selector in Selector::all() {
            let rows = selector
                .read(store)
                .map_err(|error| format!("{selector:?}: {error}"))?;
            views.push((selector, rows));
        }
        let mut difference = String::new();
        for kept in (synced..=self.operations.len()).rev() {
            let live = self.live_events(kept);
            let wrong = views.iter().find(|(selector, rows)| {
                let expected = live.iter().filter(|event| selector.matches(event));
                !expected
                    .map(|event| (event.offsets[selector.axis()], &event.body))
                    .eq(rows.iter().map(|(offset, body)| (*offset, body)))
            });
            match wrong {
                None => return Ok(kept),
                Some((selector, rows)) => {
                    let offsets = rows.iter().map(|(offset, _)| offset).collect::<Vec<_>>();
                    difference = format!("{selector:?} has {offsets:?}");
                }
            }
        }
        let all = self.operations.len();
        Err(format!("no prefix from {synced} to {all}: {difference}"))
    }

    /// The events left after the first `count` operations, in commit order.
    fn live_events(&self, count: usize) -> Vec<&Event> {
        let mut live = Vec::new();
        for operation in &self.operations[..count] {
            match operation {
                Operation::Commit(events) => live.extend(events),
                Operation::Drop(scope) => live.retain(|event| !scope.matches(event)),
            }
        }
        live
    }

    /// Run `steps`, let compaction finish, and compare everything once more.
    fn run(&mut self, steps: usize) -> Result<(), String> {
        for step in 0..steps {
            self.step()
                .map_err(|error| format!("step {step}: {error}"))?;
        }
        finish_maintenance(self.broker.store())?;
        self.surviving(self.broker.store(), self.operations.len())?;
        self.compare_labels()
    }

    fn compare_labels(&self) -> Result<(), String> {
        let filter = StreamFilterSet {
            clauses: vec![StreamFilterClause::Equals("label".into())],
        };
        let live = self.live_events(self.operations.len());
        let expected = live.iter().filter(|event| event.labeled).count();
        let mut found = 0;
        for realm in REALMS {
            let mut from = 0;
            loop {
                let (items, cursor) = self.broker.store().read_realm_with_filter(
                    FAMILY,
                    realm,
                    from,
                    PAGE,
                    None,
                    Some(&filter),
                )?;
                found += event_records(items).len();
                if !cursor.has_more {
                    break;
                }
                from = cursor.last_realm_offset.expect("a realm offset") + 1;
            }
        }
        if found == expected {
            Ok(())
        } else {
            Err(format!("{found} labeled events instead of {expected}"))
        }
    }
}

fn finish_maintenance(store: &StreamStore) -> Result<(), String> {
    for _ in 0..20_000 {
        if !store.has_pending_maintenance(FAMILY) {
            return Ok(());
        }
        store.run_maintenance(FAMILY)?;
    }
    Err("maintenance does not finish".into())
}

#[test]
fn should_recover_a_prefix_of_the_history_after_losing_a_cloud_broker() {
    // Arrange
    let mut histories = SEEDS.map(|seed| History::new(seed, CloudBroker::new(UPLOAD_DELAY)));

    // Act: shorter histories, because every synced write is an upload.
    let results = histories.each_mut().map(|history| history.run(STEPS / 2));

    // Assert
    assert_eq!(results, SEEDS.map(|_| Ok(())), "results of seeds {SEEDS:?}");
    let losses: usize = histories.iter().map(|history| history.power_losses).sum();
    assert!(losses >= 5, "only {losses} power losses");
}

#[test]
fn should_recover_a_prefix_of_the_history_after_power_loss() {
    // Arrange
    let mut histories = SEEDS.map(|seed| History::new(seed, CrashStore::new()));

    // Act
    let results = histories.each_mut().map(|history| history.run(STEPS));

    // Assert
    assert_eq!(results, SEEDS.map(|_| Ok(())), "results of seeds {SEEDS:?}");
    let compactions: usize = histories.iter().map(|history| history.compactions).sum();
    let losses: usize = histories.iter().map(|history| history.power_losses).sum();
    assert!(compactions >= 20, "only {compactions} compactions");
    assert!(losses >= 20, "only {losses} power losses");
}
