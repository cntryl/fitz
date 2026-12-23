//! Live transaction rows in the admin view.

use super::broker::Broker;
use super::*;

const WRITER: &str = "kv://acme/app/users";
const READER: &str = "kv://acme/app/reports";

#[test]
fn should_report_operations_idle_time_and_mode_of_open_transactions() {
    // Arrange
    let mut broker = Broker::new(&[1], |sink| sink);
    let writer = broker.begin(1, 7, WRITER, 1);
    for key in [b"a", b"b", b"c"] {
        broker
            .put(1, 7, writer, WRITER, (key, b"value"))
            .expect("PUT");
    }
    broker.begin(1, 8, READER, 0);
    std::thread::sleep(Duration::from_millis(1_100));

    // Act
    let mut rows = broker.read_model.kv_transactions(None);

    // Assert
    rows.sort_by(|left, right| right.resource.cmp(&left.resource));
    let actual: Vec<_> = rows
        .iter()
        .map(|row| {
            (
                row.resource.as_str(),
                row.mode.as_str(),
                row.operations_count,
                row.idle_seconds >= 1,
            )
        })
        .collect();
    assert_eq!(
        actual,
        [
            ("users", "session:7:readwrite", 3, true),
            ("reports", "session:8:readonly", 0, true)
        ]
    );
}

#[test]
fn should_stop_listing_a_transaction_when_it_ends() {
    // Arrange
    let mut broker = Broker::new(&[1], |sink| sink);
    let writer = broker.begin(1, 7, WRITER, 1);
    let reader = broker.begin(1, 8, READER, 0);
    let open = broker.read_model.kv_transactions(None).len();

    // Act
    broker.commit(1, 7, writer, WRITER).expect("COMMIT");
    broker.rollback(1, 8, reader, READER).expect("ROLLBACK");

    // Assert
    assert_eq!(open, 2);
    assert!(broker.read_model.kv_transactions(None).is_empty());
    assert_eq!(broker.sink.active_transaction_count(), 0);
}
