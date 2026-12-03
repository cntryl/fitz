//! Measure a separate broker or the local Midge engine. See the fitz-e2e README.
mod broker;
mod midge;

use broker::{Broker, Client};
use serde::Serialize;
use serde_json::{json, Value};
use std::path::Path;
use std::time::Instant;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Serialize)]
struct Sample {
    #[serde(rename = "begin_us")]
    begin: u128,
    #[serde(rename = "append_us")]
    append: u128,
    #[serde(rename = "commit_us")]
    commit: u128,
    #[serde(rename = "cycle_us")]
    cycle: u128,
}

fn distribution(mut values: Vec<u128>) -> Value {
    values.sort_unstable();
    let quantile = |p: usize| values[(values.len() * p).div_ceil(100) - 1];
    json!({"p50":quantile(50),"p95":quantile(95),"p99":quantile(99),"max":values.last()})
}

struct Writer {
    client: Client,
    route: String,
    next: u64,
    events: u64,
}

impl Writer {
    fn execute(&mut self, count: usize, new_streams: bool) -> Result<Vec<Sample>> {
        (0..count)
            .map(|_| {
                let sample = if new_streams {
                    self.client.write_events(
                        &format!("{}-{}", self.route, self.next),
                        0,
                        self.events,
                    )?
                } else {
                    self.client
                        .write_events(&self.route, self.next, self.events)?
                };
                self.next += if new_streams { 1 } else { self.events };
                Ok(sample)
            })
            .collect()
    }
}

fn phase(writers: &mut [Writer], count: usize, new_streams: bool) -> Result<Vec<Sample>> {
    let n = writers.len();
    let start = std::sync::Barrier::new(n);
    std::thread::scope(|scope| {
        let workers = writers
            .iter_mut()
            .enumerate()
            .map(|(i, writer)| {
                let start = &start;
                scope.spawn(move || {
                    start.wait();
                    writer.execute(count / n + usize::from(i < count % n), new_streams)
                })
            })
            .collect::<Vec<_>>();
        let mut samples = Vec::with_capacity(count);
        for worker in workers {
            samples.extend(worker.join().map_err(|_| "client thread panicked")??);
        }
        Ok(samples)
    })
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let (binary, scenario, writers, count, warmups, events) = match args.as_slice() {
        [binary, scenario, writers, count, warmups] => {
            (binary, scenario, writers, count, warmups, "1")
        }
        [binary, scenario, writers, count, warmups, events] => {
            (binary, scenario, writers, count, warmups, events.as_str())
        }
        _ => return Err(
            "usage: stream_sync_latency BROKER existing|new|split|midge WRITERS MEASURED WARMUPS [EVENTS_PER_COMMIT]"
                .into(),
        ),
    };
    let events: u64 = events.parse()?;
    if events == 0 {
        return Err("EVENTS_PER_COMMIT must be positive".into());
    }
    let n: usize = writers.parse()?;
    let count: usize = count.parse()?;
    let warmups: usize = warmups.parse()?;
    if n == 0 || count < n || warmups < n {
        return Err("supply at least one warmup and measurement per writer".into());
    }
    if scenario == "midge" {
        if n != 1 {
            return Err("the direct Midge control measures one writer".into());
        }
        return midge::run(count, warmups);
    }
    if !matches!(scenario.as_str(), "existing" | "new" | "split") {
        return Err("unknown workload".into());
    }
    let split = scenario == "split";
    let broker = Broker::start(Path::new(binary), if split { n } else { 1 })?;
    let mut writers = (0..n)
        .map(|i| {
            Ok(Writer {
                client: broker.connect(if split { i + 1 } else { 1 })?,
                route: format!("stream://bench/orders/stream-{i}"),
                next: 0,
                events,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let cold = writers[0]
        .client
        .write_events("stream://bench/orders/cold", 0, events)?;
    phase(&mut writers, warmups, scenario == "new")?;
    let start = Instant::now();
    let samples = phase(&mut writers, count, scenario == "new")?;
    let elapsed_us = start.elapsed().as_micros();
    let report = json!({
        "binary": binary,
        "scenario": scenario,
        "writers": n,
        "events_per_commit": events,
        "warmups": warmups,
        "measured": samples.len(),
        "errors": 0,
        "client_retries": 0,
        "elapsed_us": elapsed_us,
        "cold": cold,
        "begin_us": distribution(samples.iter().map(|s| s.begin).collect()),
        "append_us": distribution(samples.iter().map(|s| s.append).collect()),
        "commit_us": distribution(samples.iter().map(|s| s.commit).collect()),
        "cycle_us": distribution(samples.iter().map(|s| s.cycle).collect()),
        "samples": samples,
    });
    println!("{report}");
    Ok(())
}
