//! The last six complete five-minute intervals for one authorized family.

use crate::api::http::Response;
use crate::boot::Runtime;
use crate::runtime::routing::RouteFamily;
use fitz_core::observability::activity::{Activity, Coverage, Cutoff, GROUP_SECONDS};
use fitz_core::runtime::utc::rfc3339;
use serde::Serialize;
use std::collections::BTreeMap;
use time::UtcDateTime;

#[derive(Serialize)]
struct ActivityReport {
    route_family: u64,
    as_of: String,
    bucket_seconds: u64,
    domains: BTreeMap<&'static str, DomainActivity>,
}

#[derive(Serialize)]
struct DomainActivity {
    coverage: Coverage,
    buckets: [Option<BTreeMap<&'static str, u64>>; 6],
}

pub(super) fn handle(runtime: &Runtime, family: u64) -> Response {
    let family = RouteFamily::try_from(family).expect("validated route family");
    let model = runtime.admin_read_model();
    let cutoff = Cutoff::now();
    let as_of = UtcDateTime::now() - cutoff.lag();
    let series = |activity: &Activity, names: [&'static str; 2]| {
        let snapshot = activity.snapshot(family, cutoff);
        DomainActivity {
            coverage: snapshot.coverage,
            buckets: snapshot.buckets.map(|pair| {
                pair.map(|counts| BTreeMap::from([(names[0], counts[0]), (names[1], counts[1])]))
            }),
        }
    };
    super::json_response(ActivityReport {
        route_family: family.as_u64(),
        as_of: rfc3339(as_of),
        bucket_seconds: GROUP_SECONDS,
        domains: BTreeMap::from([
            ("kv", series(&model.kv.activity, ["writes", "reads"])),
            (
                "lease",
                series(&model.lease.activity, ["acquired", "released"]),
            ),
            (
                "notice",
                series(&model.notice.activity, ["published", "fanout"]),
            ),
            (
                "queue",
                series(&model.queue.activity, ["enqueued", "completed"]),
            ),
            (
                "rpc",
                series(&model.rpc.activity, ["accepted", "completed"]),
            ),
            (
                "schedule",
                series(&model.schedule.activity, ["claimed", "confirmed"]),
            ),
            (
                "stream",
                series(&model.stream.activity, ["written", "read"]),
            ),
        ]),
    })
}
