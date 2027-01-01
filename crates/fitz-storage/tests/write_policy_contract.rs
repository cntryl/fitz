use cntryl_midge::WriteOptions;
use fitz_storage::domains::WritePolicy;

#[test]
fn should_preserve_each_write_guarantee_at_the_engine_boundary() {
    // Arrange
    let cases = [
        (WritePolicy::Sync, WriteOptions::strict()),
        (WritePolicy::Buffered, WriteOptions::buffered()),
        (WritePolicy::CloudBuffered, WriteOptions::buffered()),
        (WritePolicy::CloudStrict, WriteOptions::strict()),
    ];

    // Act
    let converted = cases.map(|(policy, _)| WriteOptions::from(policy));

    // Assert
    assert_eq!(converted, cases.map(|(_, options)| options));
}
