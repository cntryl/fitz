//! Loading a queue can write its index again, and that can go unconfirmed.

use super::super::client_bench::*;
use super::super::*;
use super::broker::*;

/// A broker on a stored queue whose index is gone.
fn bench_without_index(bodies: &[&str]) -> (Bench, Client) {
    let store = crate::testkit::create_test_engine_with_cfs(vec![1]);
    let producer = Bench::on(store.clone());
    let client = producer.client(2);
    for body in bodies {
        producer.enqueue(&client, ROUTE, body).expect("ENQUEUE");
    }
    let bench = Bench::on(store.clone());
    let store = &bench.sink.config.store;
    store.remove_index_for_tests(&bench.key(ROUTE));
    let client = bench.client(3);
    (bench, client)
}

#[test]
fn should_not_use_a_queue_whose_new_index_was_not_confirmed() {
    // Arrange
    let (bench, client) = bench_without_index(&["first", "second"]);
    bench.delay_next_commit();

    // Act
    let answers = [(); 2].map(|()| bench.reserve(&client, ROUTE));

    // Assert
    assert_eq!(answers, [Err(BUSY), Err(BUSY)]);
    assert_eq!(bench.late_writes().queued(), 1);
}

#[test]
fn should_offer_a_queue_again_after_its_new_index_was_settled() {
    // Arrange
    let (bench, client) = bench_without_index(&["first"]);
    bench.delay_next_commit();
    bench.reserve(&client, ROUTE).expect_err("busy");
    let while_closed = bench.reserve(&client, ANY);

    // Act
    bench.settle();
    let afterwards = bench.reserve(&client, ANY);

    // Assert
    assert_eq!(while_closed, Err(BUSY));
    assert_eq!(bodies(&afterwards), ["first"]);
}

#[test]
fn should_answer_a_worker_that_waits_for_a_queue_that_closed_while_loading() {
    // Arrange
    let delivered = [ROUTE, ANY].map(|selector| {
        let (bench, client) = bench_without_index(&["first"]);
        bench.delay_next_commit();
        bench.wait_for_job(&client, selector, 300);

        // Act
        bench.settle();
        bench.sweep(1);
        let answer = client.frames().first().map(|it| jobs(it, selector == ANY));
        answer.map(|jobs| bodies(&jobs).join(" "))
    });

    // Assert
    assert_eq!(delivered, [(); 2].map(|()| Some("first".to_string())));
}

#[test]
fn should_notify_a_subscriber_that_came_while_a_queue_without_an_actor_was_closed() {
    // Arrange
    let (bench, client) = bench_without_index(&["first"]);
    let subscriber = bench.client(4);
    bench.delay_next_commit();
    bench.reserve(&client, ROUTE).expect_err("busy");
    bench.call(&subscriber, SUBSCRIBE, encode_queue_watch(ANY));

    // Act
    bench.settle();

    // Assert
    assert_eq!(subscriber.notified_routes(), [ROUTE]);
}

/// The queue is empty and not in memory. Only its ID counter is stored.
#[test]
fn should_not_call_a_queue_empty_that_closed_while_loading() {
    // Arrange
    let bench = Bench::new();
    let (client, worker) = (bench.client(2), bench.client(3));
    let job = bench.lease(&client, "old");
    bench.complete(&client, &job).expect("COMPLETE");
    bench.sink.force_actor_idle_for_tests(bench.family, ROUTE);
    bench.sweep(2);
    let store = &bench.sink.config.store;
    store.remove_index_for_tests(&bench.key(ROUTE));
    let no_job = Job {
        id: 999_999,
        token: 1,
        body: String::new(),
    };
    bench.delay_next_commit();
    let loaded = bench.complete(&client, &no_job);
    let while_closed = bench.reserve(&client, ROUTE);
    bench.wait_for_job(&worker, ROUTE, 300);

    // Act
    bench.settle();
    let afterwards = bench.reserve(&client, ROUTE);
    bench.enqueue(&client, ROUTE, "first").expect("ENQUEUE");

    // Assert
    assert_eq!((loaded, while_closed), (Err(BUSY), Err(BUSY)));
    assert_eq!(afterwards, Ok(Vec::new()));
    assert_eq!(bodies(&jobs(&worker.frames()[0], false)), ["first"]);
}
