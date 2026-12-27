use super::{Activity, Coverage, Cutoff};
use crate::runtime::routing::RouteFamily;
use std::time::Duration;

fn at(seconds: u64) -> Duration {
    Duration::from_secs(seconds)
}

#[test]
fn should_count_each_boundary_in_only_the_newer_interval() {
    // Arrange
    let activity = Activity::default();
    let family = RouteFamily::new(7);
    let writer = activity.register_at(family, at(0));
    writer.record_at(at(0), 1, 0);
    writer.record_at(at(1499), 2, 0);
    writer.record_at(at(1500), 0, 3);
    writer.record_at(at(1800), 0, 4);

    // Act
    let snapshot = activity.snapshot(family, Cutoff::at(at(1803)));

    // Assert
    assert_eq!(snapshot.coverage, Coverage::Complete);
    assert_eq!(
        snapshot.buckets,
        [
            Some([1, 0]),
            Some([0, 0]),
            Some([0, 0]),
            Some([0, 0]),
            Some([2, 0]),
            Some([0, 3]),
        ]
    );
}

#[test]
fn should_distinguish_a_warming_family_from_an_idle_family() {
    // Arrange
    let activity = Activity::default();
    let family = RouteFamily::new(3);
    let _writer = activity.register_at(family, at(1081));

    // Act
    let snapshot = activity.snapshot(family, Cutoff::at(at(1800)));

    // Assert
    assert_eq!(snapshot.coverage, Coverage::WarmingUp);
    assert_eq!(
        snapshot.buckets,
        [None, None, None, None, Some([0, 0]), Some([0, 0])]
    );
}

#[test]
fn should_expire_old_counts_when_a_ring_wraps_after_an_idle_period() {
    // Arrange
    let activity = Activity::default();
    let family = RouteFamily::new(7);
    let writer = activity.register_at(family, at(0));
    writer.record_at(at(5), 99, 1);
    writer.record_at(at(3600), 3, 2);

    // Act
    let snapshot = activity.snapshot(family, Cutoff::at(at(3900)));

    // Assert
    assert_eq!(
        snapshot.buckets,
        [
            Some([0, 0]),
            Some([0, 0]),
            Some([0, 0]),
            Some([0, 0]),
            Some([0, 0]),
            Some([3, 2]),
        ]
    );
}

#[test]
fn should_keep_only_complete_intervals_when_a_family_stops() {
    // Arrange
    let activity = Activity::default();
    let family = RouteFamily::new(7);
    let writer = activity.register_at(family, at(0));
    writer.record_at(at(1300), 7, 1);
    writer.stop_at(at(1501));

    // Act
    let snapshot = activity.snapshot(family, Cutoff::at(at(1800)));

    // Assert
    assert_eq!(snapshot.coverage, Coverage::Interrupted);
    assert_eq!(snapshot.buckets[4..], [Some([7, 1]), None]);
}

#[test]
fn should_mark_only_the_group_with_an_indeterminate_outcome_as_incomplete() {
    // Arrange
    let activity = Activity::default();
    let family = RouteFamily::new(7);
    let writer = activity.register_at(family, at(0));
    writer.record_at(at(1250), 9, 0);
    writer.interrupt_at(at(1399));
    writer.record_at(at(1399), 4, 0);
    writer.record_at(at(1799), 1, 0);

    // Act
    let snapshot = activity.snapshot(family, Cutoff::at(at(1800)));

    // Assert
    assert_eq!(snapshot.coverage, Coverage::Interrupted);
    assert_eq!(snapshot.buckets[3..], [Some([0, 0]), None, Some([1, 0])]);
}

#[test]
fn should_mark_overwritten_groups_when_the_reader_is_delayed() {
    // Arrange
    let activity = Activity::default();
    let family = RouteFamily::new(7);
    let writer = activity.register_at(family, at(0));
    let cutoff = Cutoff::at(at(1800));
    writer.record_at(at(1805), 9, 0);

    // Act
    let snapshot = activity.snapshot(family, cutoff);

    // Assert
    assert_eq!(snapshot.coverage, Coverage::Interrupted);
    assert_eq!(snapshot.buckets[0], None);
    assert_eq!(snapshot.buckets[1], Some([0, 0]));
}

#[test]
fn should_isolate_activity_between_families() {
    // Arrange
    let activity = Activity::default();
    let family = RouteFamily::new(1);
    let _idle = activity.register_at(family, at(0));
    let busy = activity.register_at(RouteFamily::new(2), at(0));
    busy.record_at(at(1799), 99, 1);

    // Act
    let snapshot = activity.snapshot(family, Cutoff::at(at(1800)));

    // Assert
    assert_eq!(snapshot.buckets, [Some([0, 0]); 6]);
}

#[test]
fn should_report_an_unregistered_family_as_unavailable() {
    // Arrange
    let activity = Activity::default();

    // Act
    let snapshot = activity.snapshot(RouteFamily::new(9), Cutoff::at(at(1800)));

    // Assert
    assert_eq!(snapshot.coverage, Coverage::Unavailable);
    assert_eq!(snapshot.buckets, [None; 6]);
}
