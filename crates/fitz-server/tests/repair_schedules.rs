//! The `fitz` program's command line, as an operator uses it.

use std::process::{Command, Output};

fn fitz(storage: &std::path::Path, arguments: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_fitz"));
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("FITZ_") {
            command.env_remove(key);
        }
    }
    command
        .args(arguments)
        .env("FITZ_STORAGE_MODE", "local")
        .env("FITZ_STORAGE_PATH", storage)
        .env("FITZ_ROUTE_FAMILIES", "1")
        .env("OTEL_ENABLED", "false")
        .output()
        .expect("run fitz")
}

#[test]
fn should_print_the_repair_report_instead_of_starting_a_broker() {
    // Arrange
    let directory = tempfile::tempdir().expect("directory");
    let storage = directory.path().join("store");

    // Act
    let output = fitz(&storage, &["repair-schedules"]);

    // Assert
    let report = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        report,
        "route family 1: 0 definitions with a body, 0 without\nNo definition lacks its body.\n"
    );
}

#[test]
fn should_not_start_a_broker_for_a_misspelled_command() {
    // Arrange
    let directory = tempfile::tempdir().expect("directory");
    let storage = directory.path().join("store");

    // Act
    let output = fitz(&storage, &["repair-schedule"]);

    // Assert
    let error = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(2));
    assert!(error.contains("usage:"), "{error}");
    assert!(!storage.exists(), "storage was opened");
}
