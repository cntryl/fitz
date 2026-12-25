use super::*;
use std::sync::atomic::Ordering::SeqCst;

const KIB: usize = 1024;
/// A session may hold 64 KiB in each direction, a family 576 KiB, the broker
/// 1152 KiB, or 1728 KiB with required frames, of which one family gets half.
const SESSION: usize = 64 * KIB;
const LIMITS: fn() -> TransportLimits = || TransportLimits::new(SESSION, 512 * KIB);

fn broker() -> Arc<BrokerBudget> {
    Arc::new(BrokerBudget::new(LIMITS()))
}

fn session(broker: &Arc<BrokerBudget>, family: u32) -> BufferBudget {
    let session = BufferBudget::new(broker.clone());
    session.join_family(family);
    session
}

/// A request, which may be refused.
fn frame(bytes: usize) -> Bytes {
    Bytes::from(vec![0; bytes])
}

fn message(kind: u16, bytes: usize) -> Bytes {
    let mut frame = vec![0; bytes];
    frame[..2].copy_from_slice(&kind.to_be_bytes());
    Bytes::from(frame)
}

/// The result of a worker, which must not be refused.
fn rpc_response(bytes: usize) -> Bytes {
    message(303, bytes)
}

/// Takes calls of 16 KiB for new workers of family 1 until one is refused.
fn fill_with_calls(broker: &Arc<BrokerBudget>) -> Vec<Bytes> {
    let call = || message(302, 16 * KIB);
    std::iter::from_fn(|| session(broker, 1).outgoing(call(), |_| true).ok()).collect()
}

/// Fills the broker with required replies. One family alone gets only half of
/// it, so many of them do it together.
fn fill_to_the_ceiling(broker: &Arc<BrokerBudget>) -> Vec<Bytes> {
    let held: Vec<_> = (100..140)
        .flat_map(|family| {
            let busy = session(broker, family);
            (0..4)
                .filter_map(|_| busy.outgoing(frame(SESSION / 4), |_| true).ok())
                .collect::<Vec<_>>()
        })
        .collect();
    assert!(broker.held() >= broker.limits.ceiling);
    held
}

/// Takes frames of `size` bytes until one is refused.
fn fill(session: &BufferBudget, size: usize) -> Vec<Bytes> {
    std::iter::from_fn(|| {
        session
            .incoming(frame(size))
            .ok()
            .map(|incoming| incoming.bytes)
    })
    .collect()
}

fn family_bytes(broker: &BrokerBudget, family: u32) -> usize {
    broker.families.lock()[&family].held.load(Relaxed)
}

fn assert_nothing_held(broker: &BrokerBudget, sessions: &[BufferBudget]) {
    assert_eq!(broker.held(), 0);
    assert_eq!(broker.forwarding.load(Relaxed), 0);
    assert_eq!(broker.strangers.load(Relaxed), 0);
    for (family, held) in broker.families.lock().iter() {
        assert_eq!(held.held.load(Relaxed), 0, "family {family}");
        assert_eq!(held.forwarding.load(Relaxed), 0, "family {family}");
    }
    for session in sessions {
        assert_eq!(session.0.incoming.load(Relaxed), 0);
        assert_eq!(session.0.outgoing.load(Relaxed), 0);
    }
}

#[test]
fn should_hold_the_room_until_the_last_slice_of_a_frame_is_dropped() {
    // Arrange
    let broker = broker();
    let session = session(&broker, 1);
    let held = session.incoming(frame(SESSION)).unwrap().bytes;
    let slice = held.slice(1..2);

    // Act
    drop(held);
    let while_retained = session.incoming(frame(1));
    drop(slice);

    // Assert
    assert!(while_retained.is_err());
    assert_nothing_held(&broker, &[session]);
}

#[test]
fn should_keep_the_room_for_replies_when_requests_fill_theirs() {
    // Arrange
    let session = session(&broker(), 1);
    let _waiting = session.incoming(frame(SESSION)).unwrap();

    // Act
    let request = session.incoming(frame(1));
    let reply = session.outgoing(frame(SESSION), |_| true);

    // Assert
    assert_eq!(request.unwrap_err(), Full::Session);
    assert!(reply.is_ok());
}

#[test]
fn should_accept_small_frames_when_everything_is_full() {
    // Arrange
    let broker = broker();
    let _held = fill_to_the_ceiling(&broker);
    let stranger = BufferBudget::new(broker.clone());

    // Act
    let connect = stranger.incoming(frame(FLOOR_BYTES));
    let hello = stranger.outgoing(frame(FLOOR_BYTES), |_| true);
    let larger = stranger.outgoing(frame(1), |_| true);

    // Assert
    assert!(connect.is_ok());
    assert!(hello.is_ok());
    assert!(larger.is_err());
}

#[test]
fn should_leave_room_beside_eight_busy_sessions_that_hold_as_much_as_before() {
    // Arrange
    let broker = broker();
    let busy: Vec<_> = (0..8).map(|_| session(&broker, 1)).collect();

    // Act
    let held: Vec<_> = busy
        .iter()
        .map(|session| fill(session, SESSION / 4))
        .collect();
    let quiet = session(&broker, 1).incoming(frame(SESSION / 2));

    // Assert
    assert!(held.iter().all(|frames| frames.len() == 4));
    assert!(quiet.is_ok());
}

#[test]
fn should_give_equal_parts_to_sessions_that_stay_busy() {
    // Arrange
    let broker = broker();
    let busy: Vec<_> = (0..17).map(|_| session(&broker, 1)).collect();
    let mut held: Vec<_> = busy.iter().map(|_| Vec::new()).collect();

    // Act
    for _ in 0..200 {
        for (session, held) in busy.iter().zip(&mut held) {
            held.extend(session.incoming(frame(KIB)));
        }
    }

    // Assert: 17 parts are taken and one is free, less the floors.
    let part = 576 / 18;
    for frames in &held {
        assert!(
            (part - 1..=part + FLOOR_BYTES / KIB + 1).contains(&frames.len()),
            "{}",
            frames.len()
        );
    }
    assert!(session(&broker, 1).incoming(frame(20 * KIB)).is_ok());
}

#[test]
fn should_leave_room_for_other_families_when_one_is_full() {
    // Arrange
    let broker = broker();
    let _busy: Vec<_> = (0..64)
        .map(|_| fill(&session(&broker, 1), 16 * KIB))
        .collect();
    let of_family = family_bytes(&broker, 1);

    // Act
    let quiet = fill(&session(&broker, 2), 16 * KIB);

    // Assert
    assert!(of_family > 512 * KIB && of_family < 576 * KIB + 16 * KIB);
    assert_eq!(quiet.len(), 4);
}

#[test]
fn should_accept_a_message_of_any_size_from_a_session_below_its_share() {
    // Arrange
    let broker = Arc::new(BrokerBudget::new(TransportLimits::new(SESSION, SESSION)));
    let _others: Vec<_> = (0..4)
        .map(|_| session(&broker, 1).incoming(frame(28 * KIB)).unwrap())
        .collect();

    // Act: the family holds 112 of its 128 KiB.
    let first = session(&broker, 1).incoming(frame(SESSION));
    let second = session(&broker, 1).incoming(frame(SESSION));

    // Assert
    assert!(first.is_ok());
    assert_eq!(second.unwrap_err(), Full::Shared);
    assert_eq!(broker.held(), 112 * KIB + SESSION);
}

#[test]
fn should_accept_required_frames_of_a_full_family_up_to_half_of_the_ceiling() {
    // Arrange
    let broker = broker();
    let _busy: Vec<_> = (0..64)
        .map(|_| fill(&session(&broker, 1), 16 * KIB))
        .collect();
    let mut held = Vec::new();

    // Act
    let request = session(&broker, 1).incoming(frame(16 * KIB));
    let result = session(&broker, 1).incoming(rpc_response(16 * KIB));
    let notice = session(&broker, 1).outgoing(frame(16 * KIB), |_| false);
    while let Ok(reply) = session(&broker, 1).outgoing(frame(16 * KIB), |_| true) {
        held.push(reply);
    }

    // Assert
    assert!(request.is_err());
    assert!(result.is_ok());
    assert!(notice.is_err());
    assert_eq!(broker.held(), 864 * KIB + 16 * KIB);
}

/// 35 clients of one family pipeline 64 requests with replies of 100 KiB each
/// and read none of them, under the limits of a broker without configuration.
#[test]
fn should_keep_room_for_another_family_when_one_reads_none_of_its_replies() {
    // Arrange
    let limits = TransportLimits::for_message_limit(1024 * 1024);
    let broker = Arc::new(BrokerBudget::new(limits));
    let reply = frame(100 * KIB);
    let unread: Vec<_> = (0..35)
        .flat_map(|_| {
            let busy = session(&broker, 1);
            (0..64)
                .filter_map(|_| busy.outgoing(reply.clone(), |_| true).ok())
                .collect::<Vec<_>>()
        })
        .collect();
    let of_family = family_bytes(&broker, 1);
    let quiet = session(&broker, 2);

    // Act
    let reply = quiet.outgoing(frame(9 * KIB), |_| true);
    let request = quiet.incoming(frame(9 * KIB));

    // Assert
    assert!(unread.len() < 35 * 64);
    assert!((108 * 1024 * KIB..109 * 1024 * KIB).contains(&of_family));
    assert!(reply.is_ok());
    assert!(request.is_ok());
}

#[test]
fn should_give_back_the_family_room_of_a_frame_that_the_broker_refuses() {
    // Arrange
    let broker = broker();
    let _held = fill_to_the_ceiling(&broker);
    let quiet = session(&broker, 9);

    // Act
    let refused = quiet.incoming(frame(16 * KIB));

    // Assert
    assert_eq!(refused.unwrap_err(), Full::Shared);
    assert_eq!(family_bytes(&broker, 9), 0);
    assert_eq!(quiet.0.incoming.load(Relaxed), 0);
}

/// Strangers hold less than the 512 KiB they could fill together when sessions
/// had one shared limit: half of it, one message, and their floors. What they
/// claim to send does not matter.
#[test]
fn should_bound_what_connections_hold_before_they_authenticate() {
    // Arrange
    let broker = broker();
    let strangers: Vec<_> = (0..64).map(|_| BufferBudget::new(broker.clone())).collect();
    let message = 16 * KIB;
    let fill_with_results = |stranger: &BufferBudget| {
        std::iter::from_fn(|| {
            stranger
                .incoming(rpc_response(message))
                .ok()
                .map(|incoming| incoming.bytes)
        })
        .collect()
    };

    // Act
    let held: Vec<_> = strangers
        .iter()
        .flat_map(|stranger| [fill(stranger, FLOOR_BYTES), fill_with_results(stranger)])
        .collect();
    let joined = session(&broker, 1).incoming(frame(SESSION));

    // Assert
    assert!(broker.strangers.load(Relaxed) <= 256 * KIB + message);
    assert!(joined.is_ok());
    drop((held, joined));
    assert_nothing_held(&broker, &strangers);
}

/// The frame counts among the strangers until it is dropped.
#[test]
fn should_release_a_frame_where_it_was_counted_when_the_session_joins_meanwhile() {
    // Arrange
    let broker = broker();
    let session = BufferBudget::new(broker.clone());
    let waiting = session.incoming(frame(SESSION / 2)).unwrap();

    // Act
    session.join_family(1);
    let after = session.incoming(frame(SESSION / 2)).unwrap();
    let of_family = family_bytes(&broker, 1);
    drop((waiting, after));

    // Assert
    assert_eq!(of_family, SESSION / 2);
    assert_nothing_held(&broker, &[session]);
}

#[test]
fn should_start_no_request_for_a_session_with_unread_replies_while_its_family_is_full() {
    // Arrange
    let broker = broker();
    let slow = session(&broker, 1);
    let unread = slow.outgoing(frame(FLOOR_BYTES + 1), |_| true).unwrap();
    let alone = slow.has_room_for_replies();
    let busy: Vec<_> = (0..64)
        .map(|_| fill(&session(&broker, 1), 16 * KIB))
        .collect();

    // Act
    let while_full = slow.has_room_for_replies();
    let quiet = session(&broker, 1).has_room_for_replies();
    drop(unread);
    let after_reading = slow.has_room_for_replies();

    // Assert
    assert!(alone);
    assert!(!while_full);
    assert!(quiet);
    assert!(after_reading);
    drop(busy);
    assert_nothing_held(&broker, &[slow]);
}

/// How a thread that holds frames gets rid of them.
fn end(frame: Bytes, random: u64, others: &crossbeam_channel::Sender<Bytes>) {
    match random % 4 {
        0 => drop(frame),
        // The last owner is a slice in another thread.
        1 => {
            let _ = others.send(frame.slice(frame.len() / 2..));
        }
        // Unwinding drops it. This panic does not reach the hook that prints.
        2 => {
            let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                let _held = frame;
                std::panic::resume_unwind(Box::new("unwinds"));
            }));
            assert!(unwound.is_err());
        }
        // The task that owns it is aborted before it ends.
        _ => {
            let runtime = tokio::runtime::Handle::current();
            let task = runtime.spawn(async move {
                let _held = frame;
                std::future::pending::<()>().await;
            });
            task.abort();
        }
    }
}

/// Eight threads share sessions of three families and of nobody. Each count is
/// checked after every step, so a sum that was too large for a moment fails.
async fn use_from_many_threads(any_required: bool) {
    const LARGEST: usize = 24 * KIB;
    let broker = broker();
    let sessions: Vec<_> = (0..24)
        .map(|number| match number % 4 {
            0 => BufferBudget::new(broker.clone()),
            family => session(&broker, family),
        })
        .collect();
    let (others, dropped_elsewhere) = crossbeam_channel::bounded::<Bytes>(64);
    let refused = Arc::new(AtomicUsize::new(0));
    let limit = if any_required {
        broker.limits.ceiling
    } else {
        broker.limits.broker
    };

    let threads: Vec<_> = (0..8_u64)
        .map(|thread| {
            let (broker, sessions, others) = (broker.clone(), sessions.clone(), others.clone());
            let (elsewhere, refused) = (dropped_elsewhere.clone(), refused.clone());
            tokio::task::spawn_blocking(move || {
                let mut random = 0x9E37_79B9_7F4A_7C15 ^ thread;
                let mut held = std::collections::VecDeque::new();
                for _ in 0..20_000 {
                    // xorshift64
                    random ^= random << 13;
                    random ^= random >> 7;
                    random ^= random << 17;
                    let session = &sessions[usize::try_from(random % 24).unwrap()];
                    let bytes = frame(usize::try_from(random >> 8).unwrap() % LARGEST);
                    let required = any_required && random & (1 << 40) != 0;
                    let taken = if random & (1 << 41) == 0 && !required {
                        session.incoming(bytes).map(|incoming| incoming.bytes)
                    } else {
                        session.outgoing(bytes, |_| required)
                    };
                    match taken {
                        Ok(frame) => held.push_back(frame),
                        Err(_) => drop(refused.fetch_add(1, SeqCst)),
                    }
                    assert!(broker.held() < limit + LARGEST);
                    for held in broker.families.lock().values() {
                        assert!(any_required || held.held.load(Relaxed) < 576 * KIB + LARGEST);
                    }
                    assert!(session.0.incoming.load(Relaxed) <= SESSION);
                    assert!(session.0.outgoing.load(Relaxed) <= SESSION);
                    while held.len() > 24 {
                        end(held.pop_front().unwrap(), random >> 42, &others);
                    }
                    while elsewhere.len() > 32 {
                        drop(elsewhere.try_recv());
                    }
                }
            })
        })
        .collect();
    for thread in threads {
        thread.await.unwrap();
    }
    while dropped_elsewhere.try_recv().is_ok() {}
    // Aborted tasks drop what they own soon after.
    for _ in 0..1_000 {
        let frames_left = |session: &BufferBudget| Arc::strong_count(&session.0) > 1;
        if !sessions.iter().any(frames_left) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    assert!(refused.load(SeqCst) > 0, "the limits were never reached");
    assert_nothing_held(&broker, &sessions);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn should_give_back_every_byte_once_however_requests_end() {
    // Arrange, Act, Assert
    use_from_many_threads(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn should_give_back_every_byte_once_however_replies_end() {
    // Arrange, Act, Assert
    use_from_many_threads(true).await;
}

#[test]
fn should_keep_half_of_the_room_of_a_worker_for_its_replies() {
    // Arrange
    let worker = session(&broker(), 1);
    let call = || message(302, 16 * KIB);

    // Act
    let expected = worker.has_room_for_call(16 * KIB);
    let calls: Vec<_> = std::iter::from_fn(|| worker.outgoing(call(), |_| true).ok()).collect();
    let expected_after = worker.has_room_for_call(16 * KIB);
    let reply = worker.outgoing(frame(SESSION / 2), |_| true);

    // Assert
    assert_eq!(calls.len(), 2);
    assert_eq!([expected, expected_after], [true, false]);
    assert!(reply.is_ok());
}

/// Otherwise the calls of a family could keep out the responses that end them, and
/// the responses the replies that they become.
#[test]
fn should_leave_room_for_responses_beside_calls_that_fill_a_family() {
    // Arrange
    let broker = broker();
    let _calls = fill_with_calls(&broker);
    let worker = session(&broker, 1);
    let another_call = worker.has_room_for_call(16 * KIB);

    // Act
    let mut responses = Vec::new();
    while let Ok(response) = session(&broker, 1).incoming(rpc_response(16 * KIB)) {
        responses.push(response);
    }
    let reply = session(&broker, 1).outgoing(frame(SESSION), |_| true);

    // Assert
    assert!(!another_call);
    assert_eq!(responses.len(), 144 / 16);
    assert!(reply.is_ok());
}

#[test]
fn should_take_a_cancellation_for_a_worker_when_everything_is_full() {
    // Arrange
    let broker = broker();
    let worker = session(&broker, 1);
    let _call = worker.outgoing(message(302, SESSION / 2), |_| true);
    let _held = fill_to_the_ceiling(&broker);
    let held = broker.held();

    // Act
    let cancellation = worker.outgoing(message(305, 33), |_| true);

    // Assert
    assert!(cancellation.is_ok());
    assert_eq!(broker.held(), held);
}

#[tokio::test(start_paused = true)]
async fn should_let_a_response_wait_until_others_free_their_room() {
    // Arrange
    let broker = broker();
    let held = fill_to_the_ceiling(&broker);
    let worker = session(&broker, 1);
    let response = rpc_response(SESSION / 2);
    let refused = worker.incoming(response.clone());
    let free = async {
        tokio::time::sleep(RESULT_PATIENCE / 2).await;
        drop(held);
    };

    // Act
    let (taken, ()) = tokio::join!(worker.incoming_later(&response), free);

    // Assert
    assert_eq!(refused.unwrap_err(), Full::Shared);
    assert_eq!(taken.map(|incoming| incoming.bytes), Some(response));
}

#[tokio::test(start_paused = true)]
async fn should_give_up_on_a_response_that_finds_no_room_in_time() {
    // Arrange
    let broker = broker();
    let _held = fill_to_the_ceiling(&broker);
    let worker = session(&broker, 1);
    let started = tokio::time::Instant::now();

    // Act
    let taken = worker.incoming_later(&rpc_response(SESSION / 2)).await;

    // Assert
    assert!(taken.is_none());
    assert!(started.elapsed() >= RESULT_PATIENCE);
}

#[tokio::test(start_paused = true)]
async fn should_refuse_a_request_without_letting_it_wait() {
    // Arrange
    let session = session(&broker(), 1);
    let started = tokio::time::Instant::now();

    // Act
    let taken = session.incoming_later(&frame(SESSION / 2)).await;

    // Assert
    assert!(taken.is_none());
    assert_eq!(started.elapsed(), Duration::ZERO);
}

/// 18 workers alone could hold the 72 MiB of the family in calls they do not read.
#[test]
fn should_leave_room_for_a_call_beside_many_workers_that_do_not_read() {
    // Arrange
    const CALL: usize = 128 * KIB;
    let limits = TransportLimits::for_message_limit(1024 * KIB);
    let broker = Arc::new(BrokerBudget::new(limits));
    let call = message(302, CALL);
    let stuck: Vec<_> = (0..20).map(|_| session(&broker, 1)).collect();
    let _unread: Vec<Vec<_>> = stuck
        .iter()
        .map(|worker| std::iter::from_fn(|| worker.outgoing(call.clone(), |_| true).ok()).collect())
        .collect();
    let unread_bytes = family_bytes(&broker, 1);
    let healthy = session(&broker, 1);

    // Act
    let expected = healthy.has_room_for_call(CALL);
    let taken = healthy.outgoing(call, |_| true);

    // Assert
    assert!(unread_bytes > 71 * 1024 * KIB);
    assert_eq!([expected, taken.is_ok()], [true, true]);
}

/// Every response that waits tries again and again. Together they would take the
/// room of the replies that have to leave before one of them fits.
#[test]
fn should_not_count_a_frame_in_its_family_while_there_is_no_room_for_it() {
    // Arrange
    let broker = broker();
    let _held = fill_to_the_ceiling(&broker);
    let worker = session(&broker, 1);
    let response = rpc_response(SESSION / 2);
    let trying = std::sync::atomic::AtomicBool::new(true);

    // Act
    let most = std::thread::scope(|scope| {
        scope.spawn(|| {
            for _ in 0..100_000 {
                assert!(worker.incoming(response.clone()).is_err());
            }
            trying.store(false, SeqCst);
        });
        let mut most = 0;
        while trying.load(SeqCst) {
            most = most.max(family_bytes(&broker, 1));
        }
        most
    });

    // Assert
    assert_eq!(most, 0);
}

#[test]
fn should_keep_room_to_forward_accepted_rpc_responses() {
    // Arrange
    let broker = Arc::new(BrokerBudget::new(TransportLimits::new(
        512 * KIB,
        1024 * KIB,
    )));
    let bytes = 248 * KIB;
    let _other: Vec<_> = (0..5)
        .map(|_| session(&broker, 1).incoming(frame(bytes)).unwrap())
        .collect();
    let received: Vec<_> = (0..3)
        .map(|_| session(&broker, 1).incoming(rpc_response(bytes)).unwrap())
        .collect();

    // Act
    let replies: Vec<_> = received
        .iter()
        .map(|incoming| {
            session(&broker, 1).forwarded(rpc_response(bytes), incoming.room.as_ref().unwrap())
        })
        .collect();

    // Assert
    assert_eq!(replies.iter().filter(|reply| reply.is_ok()).count(), 3);
    assert_eq!(broker.forwarding.load(Relaxed), 3 * bytes);
    drop(received);
    assert_eq!(broker.forwarding.load(Relaxed), 3 * bytes);
    drop(replies);
    assert_eq!(broker.forwarding.load(Relaxed), 0);
}

#[test]
fn should_keep_room_for_concurrent_rpc_forwards_beside_unrelated_replies() {
    // Arrange
    let broker = Arc::new(BrokerBudget::new(TransportLimits::new(
        512 * KIB,
        1024 * KIB,
    )));
    let bytes = 248 * KIB;
    let workers: Vec<_> = (0..3).map(|_| session(&broker, 1)).collect();
    let callers: Vec<_> = (0..3).map(|_| session(&broker, 1)).collect();
    let other: Vec<_> = (0..5)
        .map(|_| session(&broker, 1).incoming(frame(bytes)).unwrap())
        .collect();
    let received = std::thread::scope(|scope| {
        let tasks: Vec<_> = workers
            .iter()
            .map(|worker| scope.spawn(move || worker.incoming(rpc_response(bytes)).unwrap()))
            .collect();
        tasks
            .into_iter()
            .map(|task| task.join().unwrap())
            .collect::<Vec<_>>()
    });
    let unrelated: Vec<_> =
        std::iter::from_fn(|| session(&broker, 1).outgoing(frame(bytes), |_| true).ok()).collect();

    // Act
    let replies = std::thread::scope(|scope| {
        let tasks: Vec<_> = callers
            .iter()
            .zip(&received)
            .map(|(caller, incoming)| {
                scope.spawn(move || {
                    caller.forwarded(rpc_response(bytes), incoming.room.as_ref().unwrap())
                })
            })
            .collect();
        tasks
            .into_iter()
            .map(|task| task.join().unwrap())
            .collect::<Vec<_>>()
    });

    // Assert
    assert!(replies.iter().all(Result::is_ok));
    drop((other, received, unrelated, replies));
    assert_nothing_held(&broker, &workers);
    assert_nothing_held(&broker, &callers);
}

#[test]
fn should_return_forwarding_space_when_the_caller_has_no_room() {
    // Arrange
    let broker = broker();
    let caller = session(&broker, 1);
    let unread = caller.outgoing(frame(SESSION), |_| true).unwrap();
    let worker = session(&broker, 1);
    let incoming = worker.incoming(rpc_response(16 * KIB)).unwrap();

    // Act
    let failed = caller.forwarded(rpc_response(16 * KIB), incoming.room.as_ref().unwrap());

    // Assert
    assert_eq!(failed.unwrap_err(), Full::Session);
    drop((incoming, unread));
    assert_nothing_held(&broker, &[caller, worker]);
}

#[test]
fn should_return_unused_reply_space_on_disconnect() {
    // Arrange
    let broker = broker();
    let worker = session(&broker, 1);
    let incoming = worker.incoming(rpc_response(16 * KIB)).unwrap();
    assert_eq!(broker.forwarding.load(Relaxed), 16 * KIB);

    // Act
    drop(incoming);

    // Assert
    assert_nothing_held(&broker, &[worker]);
}

#[test]
fn should_wait_for_forwarding_space_before_accepting_another_result() {
    // Arrange
    let broker = broker();
    let worker = session(&broker, 1);
    let bytes = 16 * KIB;
    let replies: Vec<_> = std::iter::from_fn(|| {
        let incoming = worker.incoming(rpc_response(bytes)).ok()?;
        session(&broker, 1)
            .forwarded(rpc_response(bytes), incoming.room.as_ref()?)
            .ok()
    })
    .collect();

    // Act
    let blocked = worker.incoming(rpc_response(bytes));
    drop(replies);
    let recovered = worker.incoming(rpc_response(bytes));

    // Assert
    assert_eq!(blocked.unwrap_err(), Full::Shared);
    assert!(recovered.is_ok());
    drop(recovered);
    assert_nothing_held(&broker, &[worker]);
}
