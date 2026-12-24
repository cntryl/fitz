use super::*;
use crate::domain::protocol::ScheduleDeliveryMode;
use crate::testkit::create_test_engine_with_cfs;
use bytes::Bytes;
use fitz_storage::domains::WritePolicy;
use fitz_storage::utils::storage_key::{self, DomainKeyspace};
use std::sync::Arc;

fn make_store() -> (ScheduleStore, Arc<cntryl_midge::Engine>) {
    let db = create_test_engine_with_cfs(vec![1]);
    (ScheduleStore::new(db.clone()), db)
}

fn u64_to_u32_saturating(value: u64) -> u32 {
    u32::try_from(value).unwrap_or(u32::MAX)
}

fn put_raw(
    db: &Arc<cntryl_midge::Engine>,
    cf_id: u64,
    key: Vec<u8>,
    value: Vec<u8>,
) -> Result<(), String> {
    let mut txn = db
        .begin_tx(
            u64_to_u32_saturating(cf_id),
            cntryl_midge::TransactionMode::ReadWrite,
        )
        .map_err(|e| format!("begin_tx failed: {e:?}"))?;
    txn.put(key, value, None)
        .map_err(|e| format!("put failed: {e:?}"))?;
    txn.commit(WritePolicy::Buffered.into())
        .map_err(|e| format!("commit failed: {e:?}"))
}

fn read_raw_value(db: &Arc<cntryl_midge::Engine>, cf_id: u64, key: &[u8]) -> Option<Vec<u8>> {
    let txn = db
        .begin_tx(
            u64_to_u32_saturating(cf_id),
            cntryl_midge::TransactionMode::ReadOnly,
        )
        .expect("begin read tx");

    txn.get(key)
        .expect("read raw key")
        .map(|value| value.to_vec())
}

fn count_acme_rows(db: &cntryl_midge::Engine, cf_id: u64, marker: u8) -> u64 {
    let txn = db
        .begin_tx(
            u64_to_u32_saturating(cf_id),
            cntryl_midge::TransactionMode::ReadOnly,
        )
        .expect("begin read tx");
    let prefix = storage_key::domain_marker_encoder("acme", DomainKeyspace::Schedule, marker, 0);
    txn.count_scan(&cntryl_midge::Query::new().prefix(prefix.into_vec().into()))
        .expect("count schedule rows")
}

#[test]
fn should_encode_schedule_definition_key_with_typed_segments() {
    // Arrange
    let mut expected = storage_key::domain_marker_encoder(
        "acme",
        DomainKeyspace::Schedule,
        DEFINITION_PREFIX[0],
        13,
    );
    storage_key::encode_segment_into(&mut expected, "jobs");
    storage_key::encode_segment_into(&mut expected, "backup");
    expected.encode_string_into("run");

    // Act
    let key = ScheduleStore::encode_definition_key("schedule://acme/jobs/backup/run");

    // Assert
    assert_eq!(key, expected.into_vec());
}

#[test]
fn should_match_golden_schedule_storage_key_plus_value_bytes() {
    // Arrange
    const GOLDEN_KEY: &str = "61636d6500736300016a6f6273006261636b75700072756e";
    const GOLDEN_VALUE: &str = "030000018bcfe5680000000000000000000000000000000007";

    // Act
    let key = ScheduleStore::encode_definition_key("schedule://acme/jobs/backup/run");
    let value = ScheduleStore::encode_definition_metadata_value(1_700_000_000_000, None, 7);

    // Assert
    assert_eq!(hex::encode(key), GOLDEN_KEY);
    assert_eq!(hex::encode(value), GOLDEN_VALUE);
}

#[test]
fn should_persist_definition_without_due_index_for_inserted_schedule() {
    // Arrange
    let (store, db) = make_store();
    let route = "schedule://acme/jobs/backup/run";
    let payload = Bytes::from_static(b"payload");
    let next_fire_ms = 1_700_000_001_000_u64;

    // Act
    store
        .insert(
            1,
            ScheduleInsert {
                route,
                cron: "* * * * *",
                delivery_mode: crate::domain::ScheduleDeliveryMode::Broadcast,
                payload: &payload,
                next_fire_ms,
                last_fire_ms: None,
                executions_total: 0,
            },
            WritePolicy::Buffered,
        )
        .expect("insert schedule");

    let definition_key = ScheduleStore::encode_definition_key(route);
    let definition_value = read_raw_value(&db, 1, &definition_key).expect("definition row");
    let body_key = ScheduleStore::encode_body_key(route);
    let body_value = read_raw_value(&db, 1, &body_key).expect("body row");

    // Assert
    assert_eq!(
        ScheduleStore::decode_definition_value(&definition_value).unwrap(),
        DecodedDefinitionRow {
            next_fire_ms,
            last_fire_ms: None,
            executions_total: 0,
        }
    );
    assert_eq!(
        ScheduleStore::decode_definition_body_value(&body_value).unwrap(),
        (
            "* * * * *".to_string(),
            ScheduleDeliveryMode::Broadcast,
            Bytes::from_static(b"payload"),
        )
    );
    assert_eq!(
        count_acme_rows(&db, 1, BODY_PREFIX[0]),
        1,
        "body row should be persisted alongside metadata"
    );
    assert_eq!(
        count_acme_rows(&db, 1, DEFINITION_PREFIX[0]),
        1,
        "definition metadata row should be persisted"
    );
    assert_eq!(
        count_acme_rows(&db, 1, DUE_PREFIX[0]),
        0,
        "live insert should not persist the derived due index"
    );
}

#[test]
fn should_load_definitions_without_writing_due_rows() {
    // Arrange
    let (store, db) = make_store();
    let route = "schedule://acme/jobs/rebuild/run";
    let payload = Bytes::from_static(b"payload");
    let next_fire_ms = 1_700_000_001_500_u64;

    store
        .insert(
            1,
            ScheduleInsert {
                route,
                cron: "*/5 * * * *",
                delivery_mode: crate::domain::ScheduleDeliveryMode::Broadcast,
                payload: &payload,
                next_fire_ms,
                last_fire_ms: None,
                executions_total: 0,
            },
            WritePolicy::Buffered,
        )
        .expect("insert schedule");

    // Act
    let loaded = store.load_all(1).expect("load schedules").schedules;

    // Assert
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].route, route);
    assert_eq!(loaded[0].cron, "*/5 * * * *");
    assert_eq!(loaded[0].payload, payload);
    assert_eq!(loaded[0].next_fire_ms, next_fire_ms);
    assert_eq!(count_acme_rows(&db, 1, DUE_PREFIX[0]), 0);
}

#[test]
fn should_delete_obsolete_due_rows_across_realms_without_loading_pending_claims() {
    // Arrange
    let (store, db) = make_store();
    let routes = ["schedule://a/jobs/one/run", "schedule://z/jobs/two/run"];
    for route in routes {
        store
            .insert(
                1,
                ScheduleInsert {
                    route,
                    cron: "* * * * *",
                    delivery_mode: ScheduleDeliveryMode::Broadcast,
                    payload: &Bytes::from_static(b"body"),
                    next_fire_ms: 42,
                    last_fire_ms: None,
                    executions_total: 0,
                },
                WritePolicy::Buffered,
            )
            .unwrap();
    }
    let due_keys = routes.map(|route| ScheduleStore::encode_due_key(42, route));
    for key in &due_keys {
        put_raw(&db, 1, key.clone(), DUE_INDEX_VALUE.to_vec()).unwrap();
    }
    let pending = ScheduleStore::encode_pending_fire_key(41, routes[0]);
    put_raw(&db, 1, pending.clone(), b"invalid claim".to_vec()).unwrap();

    // Act
    let loaded = store.load_all(1).unwrap();
    store
        .delete_obsolete_due_keys(1, &loaded.obsolete_due_keys, WritePolicy::Buffered)
        .unwrap();

    // Assert
    assert_eq!(
        loaded
            .schedules
            .iter()
            .map(|row| row.route.as_str())
            .collect::<Vec<_>>(),
        routes
    );
    assert_eq!(
        read_raw_value(&db, 1, &pending),
        Some(b"invalid claim".to_vec())
    );
    for key in &due_keys {
        assert_eq!(read_raw_value(&db, 1, key), None);
    }
}

#[test]
fn should_preserve_unowned_binary_keys_when_deleting_obsolete_due_rows() {
    // Arrange
    let (store, db) = make_store();
    let key = b"\x03\0st\0legacy";
    put_raw(&db, 1, key.to_vec(), b"other".to_vec()).unwrap();

    // Act
    let loaded = store.load_all(1).unwrap();
    store
        .delete_obsolete_due_keys(1, &loaded.obsolete_due_keys, WritePolicy::Buffered)
        .unwrap();

    // Assert
    assert_eq!(read_raw_value(&db, 1, key), Some(b"other".to_vec()));
}

#[test]
fn should_remove_every_row_of_a_schedule_when_cancelling_it() {
    // Arrange
    let (store, db) = make_store();
    let route = "schedule://acme/jobs/delete/run";
    let payload = Bytes::from_static(b"payload");
    let next_fire_ms = 1_700_000_010_000_u64;
    store
        .insert(
            1,
            ScheduleInsert {
                route,
                cron: "0 * * * *",
                delivery_mode: crate::domain::ScheduleDeliveryMode::Broadcast,
                payload: &payload,
                next_fire_ms,
                last_fire_ms: None,
                executions_total: 0,
            },
            WritePolicy::Buffered,
        )
        .expect("insert schedule");

    let pending_fire_ms = [next_fire_ms - 120_000, next_fire_ms - 60_000];
    for fire_ms in pending_fire_ms {
        put_raw(
            &db,
            1,
            ScheduleStore::encode_pending_fire_key(fire_ms, route),
            ScheduleStore::encode_pending_fire_value(
                &payload,
                fire_ms,
                ScheduleDeliveryMode::Broadcast,
            ),
        )
        .expect("seed pending claim");
    }

    // Act
    store
        .delete_current(1, route, &pending_fire_ms, WritePolicy::Buffered)
        .expect("delete schedule");

    // Assert
    assert!(
        read_raw_value(&db, 1, &ScheduleStore::encode_definition_key(route)).is_none(),
        "definition row should be deleted"
    );
    assert!(
        read_raw_value(&db, 1, &ScheduleStore::encode_body_key(route)).is_none(),
        "body row should be deleted"
    );
    assert_eq!(
        count_acme_rows(&db, 1, PENDING_FIRE_PREFIX[0]),
        0,
        "pending claims should be deleted"
    );
}

#[test]
fn should_persist_pending_fire_given_claimed_due_schedule() {
    // Arrange
    let (store, db) = make_store();
    let route = "schedule://acme/jobs/claim/run";
    let payload = Bytes::from_static(b"payload");
    let original_fire_ms = 1_700_000_020_000_u64;
    let next_fire_ms = 1_700_000_080_000_u64;

    store
        .insert(
            1,
            ScheduleInsert {
                route,
                cron: "* * * * *",
                delivery_mode: crate::domain::ScheduleDeliveryMode::Broadcast,
                payload: &payload,
                next_fire_ms: original_fire_ms,
                last_fire_ms: None,
                executions_total: 0,
            },
            WritePolicy::Buffered,
        )
        .expect("insert schedule");

    // Act
    store
        .claim_due_batch(
            1,
            &[ScheduleFireClaim {
                route,
                cron: "* * * * *",
                delivery_mode: crate::domain::ScheduleDeliveryMode::Broadcast,
                payload: &payload,
                claimed_at_ms: 1_700_000_020_500_u64,
                next_fire_ms,
                previous_fire_ms: original_fire_ms,
                last_fire_ms: None,
                executions_total: 0,
            }],
            WritePolicy::Buffered,
        )
        .expect("claim due schedule");
    let pending = store
        .load_pending_fire_claims(1)
        .expect("load pending fire claims");

    // Assert
    assert_eq!(
        pending,
        vec![PersistedPendingFireClaim {
            route: route.into(),
            payload: payload.clone(),
            delivery_mode: ScheduleDeliveryMode::Broadcast,
            claimed_at_ms: 1_700_000_020_500_u64,
            fire_ms: original_fire_ms,
        }]
    );
    assert_eq!(
        count_acme_rows(&db, 1, DUE_PREFIX[0]),
        0,
        "live claim should not persist a due key"
    );
    assert!(
        read_raw_value(
            &db,
            1,
            &ScheduleStore::encode_pending_fire_key(original_fire_ms, route),
        )
        .is_some(),
        "pending fire should be persisted after claim"
    );
    assert_eq!(
        ScheduleStore::decode_definition_body_value(
            &read_raw_value(&db, 1, &ScheduleStore::encode_body_key(route))
                .expect("body row should remain after claim"),
        )
        .unwrap(),
        (
            "* * * * *".to_string(),
            ScheduleDeliveryMode::Broadcast,
            Bytes::from_static(b"payload"),
        )
    );
}

#[test]
fn should_record_acknowledgement_state_given_acknowledged_claimed_due_schedule() {
    // Arrange
    let (store, db) = make_store();
    let route = "schedule://acme/jobs/claim/run";
    let payload = Bytes::from_static(b"payload");
    let original_fire_ms = 1_700_000_020_000_u64;
    let next_fire_ms = 1_700_000_080_000_u64;
    let acknowledged_at_ms = 1_700_000_021_500_u64;

    store
        .insert(
            1,
            ScheduleInsert {
                route,
                cron: "* * * * *",
                delivery_mode: crate::domain::ScheduleDeliveryMode::Broadcast,
                payload: &payload,
                next_fire_ms: original_fire_ms,
                last_fire_ms: None,
                executions_total: 0,
            },
            WritePolicy::Buffered,
        )
        .expect("insert schedule");
    store
        .claim_due_batch(
            1,
            &[ScheduleFireClaim {
                route,
                cron: "* * * * *",
                delivery_mode: crate::domain::ScheduleDeliveryMode::Broadcast,
                payload: &payload,
                claimed_at_ms: 1_700_000_020_500_u64,
                next_fire_ms,
                previous_fire_ms: original_fire_ms,
                last_fire_ms: None,
                executions_total: 0,
            }],
            WritePolicy::Buffered,
        )
        .expect("claim due schedule");

    // Act
    store
        .ack_pending_fire_claims(
            1,
            &[SchedulePendingFireClaimAck {
                route,
                fire_ms: original_fire_ms,
                acknowledged_at_ms,
                definition: Some(ScheduleAckDefinition {
                    next_fire_ms,
                    cron: "* * * * *",
                    payload: &payload,
                    executions_total: 1,
                }),
            }],
            WritePolicy::Buffered,
        )
        .expect("ack pending fire claim");
    let pending = store
        .load_pending_fire_claims(1)
        .expect("load pending fire claims");
    let schedules = store.load_all(1).expect("load schedules").schedules;

    // Assert
    assert!(
        pending.is_empty(),
        "pending fire should be removed after ack"
    );
    assert_eq!(schedules.len(), 1);
    assert_eq!(schedules[0].last_fire_ms, Some(acknowledged_at_ms));
    assert_eq!(schedules[0].executions_total, 1);
    assert!(
        read_raw_value(
            &db,
            1,
            &ScheduleStore::encode_pending_fire_key(original_fire_ms, route),
        )
        .is_none(),
        "pending fire row should be deleted after ack"
    );
}

#[test]
fn should_remove_pending_fire_without_recreating_definition_given_missing_schedule_state() {
    // Arrange
    let (store, db) = make_store();
    let route = "schedule://acme/jobs/claim/run";
    let payload = Bytes::from_static(b"payload");
    let original_fire_ms = 1_700_000_020_000_u64;
    let next_fire_ms = 1_700_000_080_000_u64;
    let acknowledged_at_ms = 1_700_000_021_500_u64;

    store
        .insert(
            1,
            ScheduleInsert {
                route,
                cron: "* * * * *",
                delivery_mode: crate::domain::ScheduleDeliveryMode::Broadcast,
                payload: &payload,
                next_fire_ms: original_fire_ms,
                last_fire_ms: None,
                executions_total: 0,
            },
            WritePolicy::Buffered,
        )
        .expect("insert schedule");
    store
        .claim_due_batch(
            1,
            &[ScheduleFireClaim {
                route,
                cron: "* * * * *",
                delivery_mode: crate::domain::ScheduleDeliveryMode::Broadcast,
                payload: &payload,
                claimed_at_ms: 1_700_000_020_500_u64,
                next_fire_ms,
                previous_fire_ms: original_fire_ms,
                last_fire_ms: None,
                executions_total: 0,
            }],
            WritePolicy::Buffered,
        )
        .expect("claim due schedule");
    store
        .delete_current(1, route, &[], WritePolicy::Buffered)
        .expect("delete schedule definition");

    // Act
    let recovered = store
        .load_pending_fire_claims(1)
        .expect("recover orphan claim");
    store
        .ack_pending_fire_claims(
            1,
            &[SchedulePendingFireClaimAck {
                route,
                fire_ms: original_fire_ms,
                acknowledged_at_ms,
                definition: None,
            }],
            WritePolicy::Buffered,
        )
        .expect("ack pending fire claim");
    let pending = store
        .load_pending_fire_claims(1)
        .expect("load pending fire claims");
    let schedules = store.load_all(1).expect("load schedules").schedules;

    // Assert
    assert_eq!(recovered.len(), 1);
    assert_eq!(&*recovered[0].route, route);
    assert!(
        pending.is_empty(),
        "pending fire should be removed after ack"
    );
    assert!(
        schedules.is_empty(),
        "schedule definition should stay deleted"
    );
    assert!(
        read_raw_value(
            &db,
            1,
            &ScheduleStore::encode_pending_fire_key(original_fire_ms, route),
        )
        .is_none(),
        "pending fire row should be deleted after ack"
    );
    assert!(
        read_raw_value(&db, 1, &ScheduleStore::encode_definition_key(route)).is_none(),
        "schedule definition should not be recreated"
    );
}

#[test]
fn should_reject_malformed_persisted_schedule_definition_on_load() {
    // Arrange
    let (store, db) = make_store();
    put_raw(
        &db,
        1,
        ScheduleStore::encode_definition_key("schedule://acme/jobs/bad/run"),
        b"broken".to_vec(),
    )
    .expect("write malformed definition");

    // Act
    let result = store.load_all(1);

    // Assert
    assert!(result
        .expect_err("malformed definition should fail recovery")
        .to_string()
        .contains("decode persisted schedule definition failed"));
}

#[test]
fn should_reject_missing_schedule_body_on_load() {
    // Arrange
    let (store, db) = make_store();
    put_raw(
        &db,
        1,
        ScheduleStore::encode_definition_key("schedule://acme/jobs/missing/run"),
        ScheduleStore::encode_definition_metadata_value(1_700_000_000_000, None, 0),
    )
    .expect("write metadata without body");

    // Act
    let result = store.load_all(1);

    // Assert
    assert!(result
        .expect_err("missing body should fail recovery")
        .to_string()
        .contains("missing schedule body row"));
}

#[test]
fn should_reject_malformed_pending_fire_claim_on_load() {
    // Arrange
    let (store, db) = make_store();
    put_raw(
        &db,
        1,
        ScheduleStore::encode_pending_fire_key(1_700_000_000_000, "schedule://acme/jobs/bad/run"),
        b"broken".to_vec(),
    )
    .expect("write malformed pending fire claim");

    // Act
    let result = store.load_pending_fire_claims(1);

    // Assert
    assert!(result
        .expect_err("malformed pending claim should fail recovery")
        .to_string()
        .contains("decode pending schedule fire failed"));
}

fn store_with_wildcard_pending_claim() -> (ScheduleStore, Arc<cntryl_midge::Engine>, u64) {
    let (store, db) = make_store();
    let fire_ms = 1_700_000_000_000;
    let mut key = ScheduleStore::encode_pending_fire_key(fire_ms, "schedule://acme/jobs/x/run");
    let resource_byte = key
        .iter()
        .position(|byte| *byte == b'x')
        .expect("resource byte");
    key[resource_byte] = b'*';
    put_raw(
        &db,
        1,
        key,
        ScheduleStore::encode_pending_fire_value(
            &Bytes::from_static(b"payload"),
            fire_ms,
            ScheduleDeliveryMode::Broadcast,
        ),
    )
    .expect("seed semantically malformed pending claim");
    (store, db, fire_ms)
}

#[test]
fn should_reject_pending_fire_claim_with_wildcard_resource_on_load() {
    // Arrange
    let (store, _, _) = store_with_wildcard_pending_claim();

    // Act
    let result = store.load_pending_fire_claims(1);

    // Assert
    let error = result
        .expect_err("invalid concrete claim route must fail recovery")
        .to_string();
    assert!(error.contains("decode pending schedule fire failed"));
    assert!(error.contains("must not contain wildcards"));
}

#[test]
fn should_fail_recovery_before_invalid_claim_can_block_valid_acknowledgements() {
    // Arrange
    let (store, db, fire_ms) = store_with_wildcard_pending_claim();
    put_raw(
        &db,
        1,
        ScheduleStore::encode_pending_fire_key(fire_ms + 1, "schedule://acme/jobs/valid/run"),
        ScheduleStore::encode_pending_fire_value(
            &Bytes::from_static(b"valid payload"),
            fire_ms + 1,
            ScheduleDeliveryMode::Broadcast,
        ),
    )
    .expect("seed valid pending claim");

    // Act
    let recovered = crate::domain::ScheduleActor::try_new(
        fitz_core::runtime::routing::RouteFamily::new(1),
        store,
        WritePolicy::Buffered,
    );
    let (rejected, acknowledgement_error, claims_remaining) = match recovered {
        Err(_) => (true, None, 0),
        Ok(mut actor) => {
            let pending: Vec<_> = actor
                .pending_claimed_occurrences_for_publish()
                .into_iter()
                .map(|claim| (claim.fire_ms, claim.route))
                .collect();
            let acknowledged = actor.ack_pending_fire_claims(&pending);
            (false, acknowledged.err(), actor.pending_fire_count())
        }
    };

    // Assert
    assert!(rejected, "malformed claim must fail startup; accepted state has acknowledgement_error={acknowledgement_error:?}, claims_remaining={claims_remaining}");
}

#[test]
fn should_submit_a_write_when_committing_a_barrier() {
    // Arrange: a commit without writes reports the current sequence.
    let (store, db) = make_store();
    let current_sequence = || {
        db.begin_tx(1, cntryl_midge::TransactionMode::ReadWrite)
            .expect("begin empty commit")
            .commit_with_sequence(WritePolicy::Buffered.into())
            .expect("empty commit")
    };
    let before = current_sequence();

    // Act
    store
        .commit_barrier(1, WritePolicy::Buffered)
        .expect("barrier");

    // Assert
    assert!(
        current_sequence() > before,
        "a commit without writes would skip the engine's commit queue"
    );
}

#[test]
fn should_remove_a_definition_only_while_its_body_is_missing() {
    // Arrange
    let (store, _db) = make_store();
    let routes = ["schedule://acme/jobs/a/run", "schedule://acme/jobs/b/run"];
    for route in routes {
        let definition = ScheduleInsert {
            route,
            cron: "0 9 * * *",
            delivery_mode: ScheduleDeliveryMode::Broadcast,
            payload: &Bytes::new(),
            next_fire_ms: 1_700_000_000_000,
            last_fire_ms: None,
            executions_total: 0,
        };
        store
            .insert(1, definition, WritePolicy::Buffered)
            .expect("insert definition");
    }
    store.lose_body_for_tests(1, routes[1]).expect("lose body");

    // Act
    let removed = [routes[0], routes[1], "schedule://acme/jobs/unknown/run"].map(|route| {
        store
            .remove_damaged_definition(1, route, WritePolicy::Buffered)
            .expect("remove")
    });

    // Assert
    assert_eq!(removed, [false, true, false]);
    let left = store.load_all(1).expect("load").schedules;
    let left: Vec<_> = left.iter().map(|schedule| &schedule.route).collect();
    assert_eq!(left, [routes[0]]);
}
