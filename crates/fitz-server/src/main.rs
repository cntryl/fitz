// LAYER: BIN
//! Fitz single-node broker
//!
//! Minimal entry point that bootstraps the broker using the boot module.
//! All startup logic is modularized in src/boot/ for testability.

use fitz::boot::{BootConfig, Command};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let command = Command::parse(std::env::args().skip(1)).unwrap_or_else(|error| {
        eprintln!("fitz: {error}");
        std::process::exit(2);
    });
    fitz::boot::enforce_startup_resource_limits()?;

    let config = BootConfig::new();
    match command {
        Command::RunBroker => fitz::api::run(config),
        Command::RepairSchedules { apply } => {
            fitz::api::repair_schedules(config, apply, &mut std::io::stdout().lock())
        }
    }
}
