//! Command kafko is a modern, container-friendly Kafka CLI.

use std::process::ExitCode;

fn main() -> ExitCode {
    match kafko_rs::cli::run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("kafko-rs: {e:#}");
            ExitCode::FAILURE
        }
    }
}
