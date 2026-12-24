use crate::runtime::routing::RouteFamily;
use crate::snapshot::{
    SnapshotArtifact, SnapshotDomain, SnapshotSelector, SnapshotStreamRecord,
    SnapshotStreamResource,
};

/// An artifact as Fitz 0.5.4 writes it. Its records have no discriminator field.
const ARTIFACT_0_5_4: &[u8] = include_bytes!("stream_artifact_0_5_4.json");

fn records() -> Vec<SnapshotStreamRecord> {
    vec![
        SnapshotStreamRecord {
            body: b"first".to_vec(),
            metadata: None,
            discriminator: None,
        },
        SnapshotStreamRecord {
            body: b"second".to_vec(),
            metadata: Some(b"meta".to_vec()),
            discriminator: None,
        },
    ]
}

#[test]
fn should_read_a_stream_artifact_from_before_discriminators_were_captured() {
    // Arrange

    // Act
    let artifact = SnapshotArtifact::from_bytes(ARTIFACT_0_5_4).expect("decode older artifact");

    // Assert
    assert_eq!(artifact.stream_resources()[0].records, records());
}

#[test]
fn should_write_events_without_discriminators_like_an_older_broker() {
    // Arrange
    let route = "stream://acme/jobs/orders";
    let selector = SnapshotSelector::new(SnapshotDomain::Stream, RouteFamily::new(7), route)
        .expect("exact selector");
    let resource = SnapshotStreamResource {
        route: route.to_string(),
        captured_watermark: 2,
        records: records(),
    };

    // Act
    let artifact = SnapshotArtifact::from_stream_resources(&selector, vec![resource])
        .and_then(|artifact| artifact.to_bytes())
        .expect("encode artifact");

    // Assert
    assert_eq!(artifact, ARTIFACT_0_5_4);
}
