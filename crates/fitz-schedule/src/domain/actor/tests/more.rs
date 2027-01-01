#[test]
fn should_not_fire_original_due_occurrence_given_batch_reschedule_before_due_scan() {
    // Arrange
    let mut actor = make_actor();
    let route = "schedule://acme/jobs/batch-reschedule/run".to_string();
    let original_payload = Bytes::from_static(b"original");
    let replacement_payload = Bytes::from_static(b"replacement");
    let created_at = SystemClock.now_epoch_ms();

    actor
        .create_schedule_at(
            route.clone(),
            "* * * * *".to_string(),
            original_payload,
            created_at,
        )
        .expect("create schedule");

    let original = actor.schedules.get(route.as_str()).expect("schedule").clone();
    let entries = vec![ScheduleCreateEntry {
        route: route.clone(),
        cron: "0 2 * * *".to_string(),
        delivery_mode: crate::domain::ScheduleDeliveryMode::Broadcast,
        payload: replacement_payload.clone(),
    }];

    // Act
    let changed = actor
        .create_schedules_at(entries, original.next_fire_ms)
        .expect("batch reschedule");
    let fired = actor.collect_due_occurrences_for_publish_at(original.next_fire_ms);

    // Assert
    assert_eq!(changed, 1, "batch reschedule should rewrite the schedule");
    assert!(
        fired.is_empty(),
        "reschedule before the due scan should suppress the original occurrence"
    );
    let schedule = actor.schedules.get(route.as_str()).expect("schedule");
    assert_eq!(&*schedule.entry.cron, "0 2 * * *");
    assert_eq!(schedule.entry.payload, replacement_payload);
    assert!(schedule.next_fire_ms > original.next_fire_ms);
}

#[test]
fn should_not_fire_original_due_occurrence_given_single_reschedule_before_due_scan() {
    // Arrange
    let mut actor = make_actor();
    let route = "schedule://acme/jobs/reschedule/run".to_string();
    let original_payload = Bytes::from_static(b"original");
    let replacement_payload = Bytes::from_static(b"replacement");
    let created_at = SystemClock.now_epoch_ms();

    actor
        .create_schedule_at(
            route.clone(),
            "* * * * *".to_string(),
            original_payload,
            created_at,
        )
        .expect("create schedule");

    let original = actor.schedules.get(route.as_str()).expect("schedule").clone();

    // Act
    let changed = actor
        .create_schedule_at(
            route.clone(),
            "0 2 * * *".to_string(),
            replacement_payload.clone(),
            original.next_fire_ms,
        )
        .expect("reschedule before due scan");
    let fired = actor.collect_due_occurrences_for_publish_at(original.next_fire_ms);

    // Assert
    assert!(changed, "single reschedule should rewrite the schedule");
    assert!(
        fired.is_empty(),
        "reschedule before the due scan should suppress the original occurrence"
    );
    let schedule = actor.schedules.get(route.as_str()).expect("schedule");
    assert_eq!(&*schedule.entry.cron, "0 2 * * *");
    assert_eq!(schedule.entry.payload, replacement_payload);
    assert!(schedule.next_fire_ms > original.next_fire_ms);
}

#[test]
fn should_allow_claimed_due_occurrence_given_single_reschedule_after_due_scan() {
    // Arrange
    let clock = Arc::new(MockClock::new(epoch_ms(2026, 3, 31, 5, 59, 30)));
    let mut actor = make_actor_with_clock(clock.clone());
    let route = "schedule://acme/jobs/reschedule-after-scan/run".to_string();
    let original_payload = Bytes::from_static(b"original");
    let replacement_payload = Bytes::from_static(b"replacement");

    actor
        .create_schedule_at(
            route.clone(),
            "* * * * *".to_string(),
            original_payload.clone(),
            clock.now_epoch_ms(),
        )
        .expect("create schedule");

    let original = actor.schedules.get(route.as_str()).expect("schedule").clone();
    clock.advance(Duration::from_millis(
        original.next_fire_ms - clock.now_epoch_ms(),
    ));

    // Act
    let first_fired = actor.collect_due_occurrences_for_publish();
    let changed = actor
        .create_schedule_at(
            route.clone(),
            "0 2 * * *".to_string(),
            replacement_payload.clone(),
            clock.now_epoch_ms(),
        )
        .expect("reschedule after due scan");
    clock.advance(actor.scan_dedup_window);
    let second_fired = actor.collect_due_occurrences_for_publish();

    // Assert
    assert_eq!(
        first_fired.len(),
        1,
        "scan should claim the original due occurrence"
    );
    assert_eq!(first_fired[0].0, route);
    assert_eq!(first_fired[0].1, original_payload);
    assert!(
        changed,
        "reschedule after the due scan should update future occurrences"
    );
    assert!(
            second_fired.is_empty(),
            "rescheduling after the due scan should not create a duplicate fire at the old due boundary"
        );
    let schedule = actor
        .schedules
        .get("schedule://acme/jobs/reschedule-after-scan/run")
        .expect("schedule");
    assert_eq!(&*schedule.entry.cron, "0 2 * * *");
    assert_eq!(schedule.entry.payload, replacement_payload);
    assert!(schedule.next_fire_ms > original.next_fire_ms);
}

#[test]
fn should_ignore_a_scan_within_the_dedup_window_of_the_last_one() {
    // Arrange
    let clock = Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 59, 30)));
    let mut actor = make_actor_with_clock(clock.clone());
    actor
        .create_schedule(
            "schedule://acme/jobs/dedup/run".to_string(),
            "0 9 * * *".to_string(),
            Bytes::new(),
        )
        .expect("create schedule");
    clock.advance(Duration::from_millis(29_995));
    let mut scan_after = |elapsed| {
        clock.advance(Duration::from_millis(elapsed));
        actor.collect_due_occurrences_for_publish().len()
    };

    // Act
    let fired = [scan_after(0), scan_after(5), scan_after(5), scan_after(10)];

    // Assert
    assert_eq!(fired, [0, 0, 1, 0]);
}

#[test]
#[serial]
fn should_not_advance_schedule_state_given_persistence_failure() {
    // Arrange
    let mut actor = make_actor();
    let route = "schedule://acme/jobs/create-fail/run";
    let create_before = metric_counter(METRIC_CREATE_PERSISTENCE_FAILURES_TOTAL);
    let upsert_before = metric_counter(METRIC_UPSERT_PERSISTENCE_FAILURES_TOTAL);
    let cancel_before = metric_counter(METRIC_CANCEL_PERSISTENCE_FAILURES_TOTAL);

    // Act
    actor.store.fail_next_commit_for_tests();
    let result = actor.create_schedule(
        route.to_string(),
        "* * * * *".to_string(),
        Bytes::from_static(b"payload"),
    );

    // Assert
    assert!(result.is_err(), "create should propagate the store error");
    assert_eq!(
        metric_counter(METRIC_CREATE_PERSISTENCE_FAILURES_TOTAL),
        create_before + 1,
        "create persistence failures should increment"
    );
    assert_eq!(
        metric_counter(METRIC_UPSERT_PERSISTENCE_FAILURES_TOTAL),
        upsert_before,
        "upsert persistence failures must not increment on create failure"
    );
    assert_eq!(
        metric_counter(METRIC_CANCEL_PERSISTENCE_FAILURES_TOTAL),
        cancel_before,
        "cancel persistence failures must not increment on create failure"
    );
    assert!(
        !actor.schedules.contains_key(route),
        "schedule must not be inserted into in-memory map on persist failure"
    );
    assert!(
        !actor.ready_heap.iter().any(|(_, heap_route)| **heap_route == *route),
        "ready heap must not contain the route on persist failure"
    );
    assert!(
        actor.routes.iter().all(|listed| **listed != *route),
        "list index must not contain the route on persist failure"
    );
}

#[test]
fn should_retry_schedule_create_given_runtime_queue_backpressure() {
    // Arrange
    let mut actor = make_actor();
    let route = "schedule://acme/jobs/create-stall/run";
    actor.store.stall_next_commit_for_tests();

    // Act
    let result = actor.create_schedule(
        route.to_string(),
        "* * * * *".to_string(),
        Bytes::from_static(b"payload"),
    );

    // Assert
    assert_eq!(result, Ok(true));
    assert!(actor.schedules.contains_key(route));
}

#[test]
fn should_classify_schedule_write_stall_without_matching_debug_text() {
    // Arrange
    let mut attempts = 0;

    // Act
    let result = retry_persistence(|| {
        attempts += 1;
        if attempts == 1 {
            return Err(SchedulePersistenceError::midge(
                "commit failed",
                cntryl_midge::MidgeError::write_stall(cntryl_midge::WriteStallReason::Deferred, "different detail".to_string()),
            ));
        }
        Ok(())
    });

    // Assert
    assert_eq!(result, Ok(()));
    assert_eq!(attempts, 2);
}

#[test]
fn should_retry_schedule_delete_given_runtime_queue_backpressure() {
    // Arrange
    let mut actor = make_actor();
    let route = "schedule://acme/jobs/delete-stall/run";
    actor
        .create_schedule(
            route.to_string(),
            "* * * * *".to_string(),
            Bytes::from_static(b"payload"),
        )
        .expect("create schedule");
    actor.store.stall_next_commit_for_tests();

    // Act
    let result = actor.delete_schedule(route);

    // Assert
    assert_eq!(result, Ok(true));
    assert!(!actor.schedules.contains_key(route));
}

#[test]
fn should_retry_schedule_claim_given_runtime_queue_backpressure() {
    // Arrange
    let mut actor = make_actor();
    let route = "schedule://acme/jobs/claim-stall/run";
    actor
        .create_schedule(
            route.to_string(),
            "* * * * *".to_string(),
            Bytes::from_static(b"payload"),
        )
        .expect("create schedule");
    actor.bench_prepare_scan(1);
    actor.store.stall_next_commit_for_tests();

    // Act
    let claimed = actor.bench_claim_due_fires();

    // Assert
    assert_eq!(claimed.len(), 1);
    assert_eq!(&*claimed[0].route, route);
}

#[test]
fn should_retry_schedule_ack_given_runtime_queue_backpressure() {
    // Arrange
    let mut actor = make_actor();
    let route = "schedule://acme/jobs/ack-stall/run";
    actor
        .create_schedule(
            route.to_string(),
            "* * * * *".to_string(),
            Bytes::from_static(b"payload"),
        )
        .expect("create schedule");
    actor.bench_prepare_scan(1);
    let claimed = actor.bench_claim_due_fires();
    actor.store.stall_next_commit_for_tests();

    // Act
    let result = actor.ack_pending_fire_claims(&[(claimed[0].fire_ms, route.into())]);

    // Assert
    assert_eq!(result.map(|(count, _)| count), Ok(1));
    assert_eq!(actor.pending_fire_count(), 0);
}

#[test]
#[serial]
fn should_not_update_schedule_given_upsert_persistence_failure() {
    // Arrange
    let mut actor = make_actor();
    let route = "schedule://acme/jobs/upsert-fail/run";
    actor
        .create_schedule(
            route.to_string(),
            "* * * * *".to_string(),
            Bytes::from_static(b"original"),
        )
        .expect("create schedule");
    let original = actor.schedules[route].clone();
    let create_before = metric_counter(METRIC_CREATE_PERSISTENCE_FAILURES_TOTAL);
    let upsert_before = metric_counter(METRIC_UPSERT_PERSISTENCE_FAILURES_TOTAL);
    let cancel_before = metric_counter(METRIC_CANCEL_PERSISTENCE_FAILURES_TOTAL);

    // Act
    actor.store.fail_next_commit_for_tests();
    let result = actor.create_schedule(
        route.to_string(),
        "0 2 * * *".to_string(),
        Bytes::from_static(b"updated"),
    );

    // Assert
    assert!(result.is_err(), "upsert should propagate the store error");
    assert_eq!(
        metric_counter(METRIC_CREATE_PERSISTENCE_FAILURES_TOTAL),
        create_before,
        "create persistence failures must not increment on upsert failure"
    );
    assert_eq!(
        metric_counter(METRIC_UPSERT_PERSISTENCE_FAILURES_TOTAL),
        upsert_before + 1,
        "upsert persistence failures should increment"
    );
    assert_eq!(
        metric_counter(METRIC_CANCEL_PERSISTENCE_FAILURES_TOTAL),
        cancel_before,
        "cancel persistence failures must not increment on upsert failure"
    );
    let schedule = actor.schedules.get(route).expect("schedule still present");
    assert_eq!(
        schedule.entry.cron, original.entry.cron,
        "cron must not change on upsert persist failure"
    );
    assert_eq!(
        schedule.entry.payload,
        Bytes::from_static(b"original"),
        "payload must not change on upsert persist failure"
    );
    assert_eq!(
        schedule.next_fire_ms, original.next_fire_ms,
        "next_fire_ms must not change on upsert persist failure"
    );
}

#[test]
#[serial]
fn should_not_remove_schedule_given_cancel_persistence_failure() {
    // Arrange
    let mut actor = make_actor();
    let route = "schedule://acme/jobs/cancel-fail/run";
    actor
        .create_schedule(
            route.to_string(),
            "* * * * *".to_string(),
            Bytes::from_static(b"payload"),
        )
        .expect("create schedule");
    let create_before = metric_counter(METRIC_CREATE_PERSISTENCE_FAILURES_TOTAL);
    let upsert_before = metric_counter(METRIC_UPSERT_PERSISTENCE_FAILURES_TOTAL);
    let cancel_before = metric_counter(METRIC_CANCEL_PERSISTENCE_FAILURES_TOTAL);

    // Act
    actor.store.fail_next_commit_for_tests();
    let result = actor.delete_schedule(route);

    // Assert
    assert!(result.is_err(), "cancel should propagate the store error");
    assert_eq!(
        metric_counter(METRIC_CREATE_PERSISTENCE_FAILURES_TOTAL),
        create_before,
        "create persistence failures must not increment on cancel failure"
    );
    assert_eq!(
        metric_counter(METRIC_UPSERT_PERSISTENCE_FAILURES_TOTAL),
        upsert_before,
        "upsert persistence failures must not increment on cancel failure"
    );
    assert_eq!(
        metric_counter(METRIC_CANCEL_PERSISTENCE_FAILURES_TOTAL),
        cancel_before + 1,
        "cancel persistence failures should increment"
    );
    assert!(
        actor.schedules.contains_key(route),
        "schedule must not be removed from in-memory map on cancel persist failure"
    );
    assert!(
        actor.ready_heap.iter().any(|(_, heap_route)| **heap_route == *route),
        "ready heap must still contain the route on cancel persist failure"
    );
    assert!(
        actor.routes.contains(route),
        "list index must still contain the route on cancel persist failure"
    );
}

#[test]
#[serial]
fn should_reconcile_schedule_after_cancel_commit_outcome_is_unknown() {
    // Arrange
    let mut actor = make_actor();
    let route = "schedule://acme/jobs/cancel-unknown/run";
    actor
        .create_schedule(
            route.to_string(),
            "* * * * *".to_string(),
            Bytes::from_static(b"payload"),
        )
        .expect("create schedule");
    actor.store.report_unknown_after_next_applied_commit_for_tests();

    // Act
    let result = actor.delete_schedule(route);
    let persisted = actor
        .store
        .load_all(actor.family.as_u64())
        .expect("read persisted schedules")
        .schedules;

    // Assert
    assert!(result.is_err(), "cancel should report the ambiguous outcome");
    assert!(persisted.is_empty(), "the injected cancel should have applied");
    assert!(
        !actor.schedules.contains_key(route),
        "actor must reconcile its cache before serving more schedule work"
    );
}

#[test]
#[serial]
fn should_recover_claimed_occurrence_after_claim_commit_outcome_is_unknown() {
    // Arrange
    let mut actor = make_actor();
    let route = "schedule://acme/jobs/claim-unknown/run";
    actor
        .create_schedule(
            route.to_string(),
            "* * * * *".to_string(),
            Bytes::from_static(b"payload"),
        )
        .expect("create schedule");
    actor.bench_prepare_scan(1);
    actor.store.report_unknown_after_next_applied_commit_for_tests();

    // Act
    let returned_claims = actor.bench_claim_due_fires();

    // Assert
    assert!(returned_claims.is_empty(), "unknown claims are not delivered inline");
    assert_eq!(actor.pending_fire_count(), 1);
    assert_eq!(&*actor.pending_claimed_occurrences_for_publish()[0].route, route);
}

#[test]
#[serial]
fn should_reconcile_acknowledged_occurrence_after_ack_commit_outcome_is_unknown() {
    // Arrange
    let mut actor = make_actor();
    let route = "schedule://acme/jobs/ack-unknown/run";
    actor
        .create_schedule(
            route.to_string(),
            "* * * * *".to_string(),
            Bytes::from_static(b"payload"),
        )
        .expect("create schedule");
    actor.bench_prepare_scan(1);
    let claimed = actor.bench_claim_due_fires();
    assert_eq!(claimed.len(), 1);
    actor.store.report_unknown_after_next_applied_commit_for_tests();

    // Act
    let result = actor.ack_pending_fire_claims(&[(claimed[0].fire_ms, route.into())]);

    // Assert
    assert!(result.is_err(), "ACK should report the ambiguous outcome");
    assert_eq!(actor.pending_fire_count(), 0);
    assert_eq!(actor.schedules[route].executions_total, 1);
}

#[test]
fn should_page_a_byte_bounded_list_to_completion_via_cursor() {
    // Arrange
    // A page is bounded by the wire budget and can therefore hold fewer
    // entries than `limit` asks for. `has_more` and the continuation cursor
    // are the only signal, so following them must recover every entry
    // rather than stopping at the first short page.
    let mut actor = make_actor();
    let payload = Bytes::from(vec![b'p'; 1024]);
    let total = 300;
    for index in 0..total {
        actor
            .create_schedule(
                format!("schedule://acme/jobs/list-page-{index:04}/run"),
                "* * * * *".to_string(),
                payload.clone(),
            )
            .expect("create schedule");
    }

    // Act
    let mut seen = std::collections::HashSet::new();
    let mut cursor: Option<String> = None;
    let mut pages = 0;
    loop {
        let (entries, has_more, continuation) = actor
            .list_entries(cursor.as_deref(), 1_000)
            .expect("list entries");
        pages += 1;
        assert!(pages < 50, "pagination must converge");
        assert!(!entries.is_empty(), "each page must make forward progress");
        for entry in entries.iter() {
            seen.insert(entry.route.clone());
        }
        if !has_more {
            break;
        }
        cursor = Some(continuation.expect("a continuation accompanies has_more"));
    }

    // Assert
    assert!(pages > 1, "1 KiB payloads must not fit in a single page");
    assert_eq!(
        seen.len(),
        total,
        "cursor continuation must recover every entry"
    );
}

#[test]
fn should_continue_after_deleted_schedule_list_cursor_anchor() {
    // Arrange
    let mut actor = make_actor();
    let routes = [
        "schedule://acme/jobs/a/run",
        "schedule://acme/jobs/b/run",
        "schedule://acme/jobs/c/run",
    ];
    for route in routes {
        actor
            .create_schedule(route.to_string(), "* * * * *".to_string(), Bytes::new())
            .expect("create schedule");
    }
    let (first_page, has_more, cursor) = actor.list_entries(None, 2).expect("first page");
    assert!(has_more);
    assert_eq!(&*first_page[1].route, routes[1]);
    let cursor = cursor.expect("continuation cursor");
    actor.delete_schedule(routes[1]).expect("cancel cursor route");

    // Act
    let (next_page, has_more, _) = actor
        .list_entries(Some(&cursor), 2)
        .expect("continue after deleted cursor route");

    // Assert
    assert_eq!(next_page.len(), 1);
    assert_eq!(&*next_page[0].route, routes[2]);
    assert!(!has_more);
}

#[test]
fn should_return_first_schedule_list_page_given_unusable_cursor() {
    // Arrange
    let mut actor = make_actor();
    let routes = ["schedule://acme/jobs/a/run", "schedule://acme/jobs/b/run"];
    for route in routes {
        actor
            .create_schedule(route.to_string(), "* * * * *".to_string(), Bytes::new())
            .expect("create schedule");
    }
    let cursors = [
        "",
        "schedule-list-v1:2:schedule://acme/jobs/a/run",
        "schedule://acme/jobs/a/run",
        "schedule-list-v1:invalid",
        "schedule-list-v1:1:",
    ];

    // Act
    let pages = cursors
        .iter()
        .map(|cursor| {
            let (entries, has_more, continuation) = actor
                .list_entries(Some(cursor), 1)
                .expect("unusable cursor lists from the first page");
            (entries[0].route.clone(), has_more, continuation)
        })
        .collect::<Vec<_>>();

    // Assert
    for (route, has_more, continuation) in pages {
        assert_eq!(&*route, routes[0]);
        assert!(has_more);
        assert_eq!(
            continuation.as_deref(),
            Some("schedule-list-v1:1:schedule://acme/jobs/a/run")
        );
    }
}

#[test]
fn should_list_current_schedules_in_route_order_after_mutations() {
    // Arrange
    let mut actor = make_actor();
    let routes = [
        "schedule://acme/jobs/c/run",
        "schedule://acme/jobs/a/run",
        "schedule://acme/jobs/b/run",
    ];
    for route in routes {
        actor
            .create_schedule(route.to_string(), "* * * * *".to_string(), Bytes::new())
            .expect("create schedule");
    }

    // Act
    actor
        .create_schedule(
            routes[1].to_string(),
            "0 2 * * *".to_string(),
            Bytes::from_static(b"updated"),
        )
        .expect("update schedule");
    actor.delete_schedule(routes[0]).expect("delete schedule");
    let (entries, has_more, _) = actor.list_entries(None, 10).expect("list entries");

    // Assert
    let listed: Vec<_> = entries.iter().map(|entry| &*entry.route).collect();
    assert_eq!(listed, [routes[1], routes[2]]);
    assert_eq!(&*entries[0].cron, "0 2 * * *");
    assert_eq!(entries[0].payload, Bytes::from_static(b"updated"));
    assert!(!has_more);
}

#[test]
fn should_bound_list_response_to_one_wire_frame() {
    // Arrange
    // Schedule LIST has a domain payload limit. `limit = 0` means "all remaining";
    // this fixture verifies that multiple valid entries are paginated when
    // their combined payload exceeds the page ceiling.
    let mut actor = make_actor();
    let payload = Bytes::from(vec![b'p'; 1024]);
    for index in 0..250 {
        actor
            .create_schedule(
                format!("schedule://acme/jobs/bulk-{index:04}/run"),
                "* * * * *".to_string(),
                payload.clone(),
            )
            .expect("create schedule");
    }

    // Act
    let (entries, has_more, continuation) =
        actor.list_entries(None, 1_000).expect("list entries");
    let payload_bytes = crate::wire::schedule_codec::encode_response(
        702,
        &crate::domain::ScheduleResponse::ListPage {
            entries: entries.clone(),
            has_more,
            continuation,
        },
    );

    // Assert
    assert!(has_more, "a short page must say more remains");
    assert!(
        u16::try_from(payload_bytes.len()).is_ok(),
        "list response is {} bytes, past the {}-byte page ceiling",
        payload_bytes.len(),
        u16::MAX
    );
    assert!(
        !entries.is_empty(),
        "the page must still make forward progress"
    );
    assert!(
        entries.len() < 250,
        "an oversized listing must be truncated into a page, not returned whole"
    );
}
