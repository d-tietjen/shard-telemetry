//! Streaming consumer of public logging, embedded and native client APIs.
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Args, Parser, Subcommand};
use config::{Arm, Config, Profile};

mod allocator;
mod bridge;
mod config;
mod counters;
mod input;
mod load;
mod mapping;
mod memory;
mod reads;
#[cfg(test)]
mod tests;
mod wire;

type Error = Box<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, Error>;

#[derive(Parser)]
#[command(about = "Stream pinned rows into one isolated destination")]
struct Cli {
    /// Number of complete physical cores allocated to this arm.
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..))]
    cores: u32,
    /// Memory policy for an embedded writer. A remote server owns its policy.
    #[arg(long)]
    profile: Profile,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Read bounded neutral batches from stdin. Use a fresh destination.
    Load(Load),
    /// Print the common loader and engine split without opening a destination.
    MemoryPlan {
        #[arg(long)]
        manifest: PathBuf,
    },
    /// Compare fast-telemetry recording with and without an exporter.
    Bridge {
        #[arg(long)]
        enabled: bool,
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..))]
        count: u32,
    },
}

#[derive(Args)]
struct Load {
    #[arg(long)]
    arm: Arm,
    #[arg(long)]
    manifest: PathBuf,
    /// Split recognized log lines into static declarations on the declared and native arms.
    #[arg(long)]
    declared_templates: bool,
    /// Permit transformed fields for an explicitly unscored comparison.
    #[arg(long)]
    allow_mapped: bool,
    /// Stream redacted sender frame lengths to a new file on a remote Rust arm.
    #[arg(long)]
    wire_observations: Option<PathBuf>,
    /// Issue a one-row, 64 KiB read on an independent worker during delivery.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..=60_000))]
    read_interval_ms: Option<u64>,
}

fn execute() -> Result<()> {
    let cli = Cli::parse();
    let config = Config::from_env(cli.profile, cli.cores)?;
    match cli.command {
        Command::MemoryPlan { manifest } => {
            let pin = input::Pin::open(&manifest)?;
            println!(
                "{}",
                serde_json::to_string(&memory::Plan::from_config(&config, &pin)?)?
            );
            Ok(())
        }
        Command::Load(options) => {
            let pin = input::Pin::open(&options.manifest)?;
            load::run(&options, &config, &pin)
        }
        Command::Bridge { enabled, count } => bridge::run(&config, enabled, count),
    }
}

fn main() -> ExitCode {
    match execute() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!(
                "{}",
                serde_json::json!({"completed":false,"failure":error.to_string()})
            );
            ExitCode::FAILURE
        }
    }
}
