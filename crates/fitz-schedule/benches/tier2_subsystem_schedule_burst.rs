//! Large due bursts and disconnects through the real Schedule domain.
//!
//! A burst runs at the production timer pace of one scan per 250 ms and stops
//! after one minute, when every-minute schedules would start to skip
//! occurrences. A broker that fires one batch per timer scan handles 128
//! occurrences a second: 1,000 of them take 8 seconds, and 10,000 do not finish.

use bytes::Bytes;
use cntryl_stress::{stress, stress_main, ObservationDirection, ObservationUnit, StressContext};
use fitz_core::runtime::routing::{Route, RouteAddress, RouteFamily};
use fitz_core::runtime::{
    ClientChannel, ClientFrameMeta, DeliveryError, Envelope, MailboxSink, Router,
};
use fitz_schedule::control::admin::AdminReadModel;
use fitz_schedule::domain::{
    ScheduleClientRequest, ScheduleCreateEntry, ScheduleDeliveryMode, ScheduleDomain,
    ScheduleMessage,
};
use fitz_schedule::testkit::create_write_heavy_bench_store_with_cfs;
use fitz_schedule::testkit::domain_internals::{ScheduleActor, ScheduleStore};
use fitz_storage::domains::WritePolicy;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const TIMER_INTERVAL: Duration = Duration::from_millis(250);
const BURST_LIMIT: Duration = Duration::from_mins(1);
const DISCONNECTS: u64 = 32;
const STABLE_SESSION: u64 = 1;

fn family() -> RouteFamily {
    RouteFamily::new(1)
}

/// Records when each envelope arrives.
#[derive(Default)]
struct ArrivalSink(Mutex<Vec<Instant>>);

impl ArrivalSink {
    fn count(&self) -> usize {
        self.0.lock().expect("arrivals").len()
    }

    fn wait_for(&self, count: usize) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while self.count() < count {
            assert!(Instant::now() < deadline, "schedule reply did not arrive");
            std::thread::sleep(Duration::from_micros(50));
        }
    }

    fn take(&self) -> Vec<Instant> {
        std::mem::take(&mut self.0.lock().expect("arrivals"))
    }
}

impl MailboxSink for ArrivalSink {
    fn deliver(&self, _envelope: Envelope) -> Result<(), DeliveryError> {
        self.0.lock().expect("arrivals").push(Instant::now());
        Ok(())
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.deliver(envelope)
    }
}

struct Broker {
    domain: ScheduleDomain,
    router: Arc<Router>,
}

impl Broker {
    /// A running domain with `count` schedules, none of them due by itself.
    fn start(count: usize, mode: ScheduleDeliveryMode) -> Self {
        let engine = create_write_heavy_bench_store_with_cfs([1]);
        let mut actor = ScheduleActor::new(
            family(),
            ScheduleStore::new(engine.clone()),
            WritePolicy::Buffered,
        );
        let entries: Vec<_> = (0..count)
            .map(|index| ScheduleCreateEntry {
                route: format!("schedule://acme/jobs/task{index:06}/run"),
                cron: "0 0 1 1 *".to_string(),
                delivery_mode: mode,
                payload: Bytes::from_static(b"payload"),
            })
            .collect();
        for batch in entries.chunks(1_000) {
            actor.create_schedules(batch.to_vec()).expect("create");
        }
        drop(actor);

        let router = Arc::new(Router::new());
        let domain = ScheduleDomain::new_with_engine_and_families(
            fitz_storage::storage::FitzStorageEngine::new(engine),
            router.clone(),
            AdminReadModel::new(),
            &[family()],
        );
        domain.preload_persisted_families().expect("preload");
        Self { domain, router }
    }

    fn subscribe(&self, session_id: u64, pattern: &str) -> Arc<ArrivalSink> {
        let subscriber = RouteAddress::new(
            family(),
            Route::new(format!("inbox://session/{session_id}")),
        );
        let sink = Arc::new(ArrivalSink::default());
        self.router.register(subscriber.clone(), sink.clone());
        self.domain
            .deliver(Envelope::from_route(
                subscriber.clone(),
                RouteAddress::new(family(), Route::new(pattern)),
                ScheduleClientRequest::new(
                    ClientFrameMeta::new(session_id, ClientChannel::Sub, 703, family()),
                    Ok(ScheduleMessage::Subscribe {
                        family_id: family(),
                        route: Route::new(pattern),
                        session_id,
                        subscriber,
                    }),
                ),
            ))
            .expect("subscribe");
        sink.wait_for(1);
        sink.take();
        sink
    }

    /// Make `count` schedules due at once and scan at the timer pace until all
    /// have fired or the burst limit is reached.
    fn run_burst(&self, sink: &ArrivalSink, count: usize) -> Vec<Duration> {
        self.domain.force_due_scan_for_tests(count);
        let mut next_tick = Instant::now() + TIMER_INTERVAL;
        let deadline = Instant::now() + BURST_LIMIT;
        while sink.count() < count && Instant::now() < deadline {
            if Instant::now() >= next_tick {
                next_tick += TIMER_INTERVAL;
                self.domain.scan_due_schedules();
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        let arrivals = sink.take();
        let started = arrivals.first().copied().expect("the burst fired");
        arrivals
            .into_iter()
            .map(|arrival| arrival.duration_since(started))
            .collect()
    }
}

fn count_as_f64(count: usize) -> f64 {
    f64::from(u32::try_from(count).expect("bench count fits u32"))
}

fn sustained_burst(ctx: &mut StressContext, name: &str, count: usize) {
    let broker = Broker::start(count, ScheduleDeliveryMode::Broadcast);
    let sink = broker.subscribe(STABLE_SESSION, "schedule://acme/jobs/*/run");

    let delays = broker.run_burst(&sink, count);

    assert!(delays.len() <= count, "an occurrence fired twice");
    let drain = delays.last().copied().unwrap_or_default();
    ctx.parameter("schedules", count);
    ctx.parameter("completed_unit", "notifications");
    ctx.record_external(
        name,
        drain,
        u64::try_from(delays.len()).expect("delivered count"),
    );
    for delay in &delays {
        ctx.record_latency(*delay);
    }
    ctx.metadata("latency_is", "delay_after_the_first_notification");
    ctx.record_observation(
        "worst_delay",
        drain.as_secs_f64() * 1_000_000.0,
        ObservationUnit::Microseconds,
        ObservationDirection::LowerIsBetter,
    );
    ctx.record_observation(
        "skipped",
        count_as_f64(count - delays.len()),
        ObservationUnit::Count,
        ObservationDirection::LowerIsBetter,
    );
}

/// Each disconnect removes the last subscription with its pattern, so the
/// family checks every tracked round-robin position.
fn disconnect(ctx: &mut StressContext, name: &str, count: usize) {
    let broker = Broker::start(count, ScheduleDeliveryMode::Single);
    let stable = broker.subscribe(STABLE_SESSION, "schedule://acme/jobs/*/run");
    assert_eq!(broker.run_burst(&stable, count).len(), count);

    let mut elapsed = Duration::ZERO;
    for session_id in 100..100 + DISCONNECTS {
        let _sink = broker.subscribe(session_id, "schedule://acme/**");
        let started = Instant::now();
        broker
            .domain
            .cleanup_session(family(), session_id)
            .expect("cleanup");
        let latency = started.elapsed();
        ctx.record_latency(latency);
        elapsed += latency;
    }

    ctx.parameter("tracked_single_schedules", count);
    ctx.parameter("completed_unit", "disconnects");
    ctx.record_external(name, elapsed, DISCONNECTS);
}

#[stress(tier = 2, name = "sustained_burst_1000")]
fn should_drain_sustained_burst_1000(ctx: &mut StressContext) {
    sustained_burst(ctx, "sustained_burst_1000", 1_000);
}

#[stress(tier = 2, name = "sustained_burst_10000")]
fn should_drain_sustained_burst_10000(ctx: &mut StressContext) {
    sustained_burst(ctx, "sustained_burst_10000", 10_000);
}

#[stress(tier = 2, name = "sustained_burst_100000")]
fn should_drain_sustained_burst_100000(ctx: &mut StressContext) {
    sustained_burst(ctx, "sustained_burst_100000", 100_000);
}

#[stress(tier = 2, name = "disconnect_with_1000_single_schedules")]
fn should_disconnect_with_1000_single_schedules(ctx: &mut StressContext) {
    disconnect(ctx, "disconnect_with_1000_single_schedules", 1_000);
}

#[stress(tier = 2, name = "disconnect_with_10000_single_schedules")]
fn should_disconnect_with_10000_single_schedules(ctx: &mut StressContext) {
    disconnect(ctx, "disconnect_with_10000_single_schedules", 10_000);
}

stress_main!();
