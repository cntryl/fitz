//! A WAL backlog that a real writer leaves when it is killed.
//! Write outside the broker cap; recover using the ordinary runtime image.
use super::{
    support::{Broker, Campaign},
    workload, CAMPAIGN_LIMIT, MIB,
};
use crate::fixtures::transport::{
    build_kv_begin, build_kv_get, build_kv_rollback, extract_kv_value, parse_kv_tx_id,
};
use cntryl_midge::{Engine, OpenOptions, TransactionMode};
use fitz::utils::storage_key::{self, DomainKeyspace};
use fitz_e2e::testkit::cloud_process::backlog::BacklogWriter;
use serde_json::json;
use std::time::Duration;

const RECORDS: u32 = 40_960;
/// 16 MiB of values for each commit, and so for each WAL segment.
const COMMIT_RECORDS: u32 = 1_024;
const ROUTE: &str = "kv://test/s3/large";

fn scoped_key(index: u32) -> Vec<u8> {
    let mut encoder = storage_key::domain_marker_encoder("test", DomainKeyspace::Kv, 1, 16);
    storage_key::encode_bytes_segment_into(&mut encoder, b"s3");
    storage_key::encode_bytes_segment_into(&mut encoder, b"large");
    let mut key = encoder.into_vec();
    key.extend_from_slice(&index.to_be_bytes());
    key
}

/// Leave `records` rows in unflushed WAL and return the size of their values.
pub(super) fn publish(campaign: &Campaign, records: u32) -> u64 {
    let mut writer = BacklogWriter::start(env!("CARGO_BIN_EXE_wal_backlog_writer"), campaign);
    let mut value_bytes = 0;
    for first in (0..records).step_by(usize::try_from(COMMIT_RECORDS).unwrap()) {
        let rows: Vec<_> = (first..records.min(first + COMMIT_RECORDS))
            .map(|index| (scoped_key(index), workload::body(index)))
            .collect();
        writer.commit(&rows);
        value_bytes += rows
            .iter()
            .map(|(_, value)| u64::try_from(value.len()).unwrap())
            .sum::<u64>();
    }
    writer.crash();
    value_bytes
}

#[test]
fn should_recover_the_backlog_of_a_killed_writer_from_an_empty_cache() {
    // Arrange
    let campaign = Campaign::new("fixture-format");
    let published_bytes = publish(&campaign, 32);
    let snapshot = campaign.snapshot("published");
    assert_eq!(snapshot.sst_objects, 0, "the rows are in WAL only");
    let cache = tempfile::tempdir().unwrap();

    // Act
    let mut engine = Engine::open(
        OpenOptions::cloud(cache.path(), campaign.location())
            .build()
            .unwrap(),
    )
    .unwrap();
    let tx = engine.begin_tx(1, TransactionMode::ReadOnly).unwrap();
    let values: Vec<_> = (0..32)
        .map(|index| tx.get(&scoped_key(index)).unwrap().unwrap())
        .collect();
    drop(tx);
    engine.shutdown(Duration::from_secs(30)).unwrap();

    // Assert
    assert!(snapshot.remote_wal_bytes >= published_bytes);
    assert_eq!(values.len(), 32);
    for (index, value) in (0..32).zip(values) {
        assert_eq!(value.as_ref(), workload::body(index));
    }
}

pub(super) async fn verify(broker: &Broker, records: u32) {
    let mut workers = tokio::task::JoinSet::new();
    for worker in 0..16 {
        let address = broker.address();
        workers.spawn(async move {
            let mut client = super::super::connect(address).await;
            let started = super::super::request(&mut client, &build_kv_begin(ROUTE, 0), 100).await;
            let id = parse_kv_tx_id(&started).unwrap();
            let mut verified = 0;
            for index in (worker..records).step_by(16) {
                let value = super::super::request(
                    &mut client,
                    &build_kv_get(id, ROUTE, &index.to_be_bytes()),
                    103,
                )
                .await;
                assert_eq!(extract_kv_value(&value).unwrap(), workload::body(index));
                verified += 1;
            }
            super::super::request(&mut client, &build_kv_rollback(id, ROUTE), 102).await;
            verified
        });
    }
    let mut verified = 0;
    while let Some(result) = workers.join_next().await {
        verified += result.unwrap();
    }
    assert_eq!(verified, records);
}

async fn recover() -> serde_json::Value {
    let campaign = Campaign::new("large");
    let wal_bytes = publish(&campaign, RECORDS);
    let backlog = campaign.snapshot("large-backlog");
    assert!(wal_bytes > 512 * MIB);
    assert!(backlog.remote_wal_bytes >= wal_bytes);
    assert_eq!(backlog.sst_objects, 0, "the rows are in WAL only");
    let mut broker = Broker::start(&campaign);
    let ready_seconds = broker.ready().await;
    verify(&broker, RECORDS).await;
    super::super::smoke(broker.address(), &format!("large-{}", campaign.id)).await;
    let after = super::super::inspect_container(&broker.name);
    let report = json!({ "killed_writer_wal": true, "wal_bytes": wal_bytes,
        "exact_kv_values_verified": RECORDS, "ready_seconds": ready_seconds,
        "backlog": backlog, "after": after });
    campaign.report(&report);
    broker.remove();
    report
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn should_recover_s3_wal_larger_than_container_memory_from_empty_cache() {
    // Arrange
    let deadline = CAMPAIGN_LIMIT;

    // Act
    let report = tokio::time::timeout(deadline, recover()).await.unwrap();

    // Assert
    assert_eq!(report["exact_kv_values_verified"], RECORDS);
}
