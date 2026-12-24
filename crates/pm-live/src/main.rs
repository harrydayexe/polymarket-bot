//! `pmlive`: the live paper-trading system's command line.

use std::{path::PathBuf, sync::Arc};

use anyhow::{Context, Result, bail};
use chrono::Utc;
use clap::{Parser, Subcommand};
use pm_core::{
    client::Clients,
    clock::{SharedClock, SystemClock},
    fees::FeeTable,
    market::parse_markets,
    random::{RandomSource, SystemRandom},
};
use pm_live::{
    action::RunMode,
    config::Config,
    ingest::registry::{GammaSource, MarketSource},
    runtime::{self, RunSetup, Sources},
    sink::JsonlSink,
    variants::Variants,
};
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(version, about = "Live paper-trading system for Polymarket")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Runs until stopped (SIGINT or SIGTERM).
    Run {
        #[arg(short, long, default_value = "./pmlive.toml")]
        config: PathBuf,
        #[arg(long, value_enum, default_value_t = RunMode::Shadow)]
        mode: RunMode,
    },
    /// Prints how many markets the registry would select right now.
    Markets {
        #[arg(short, long, default_value = "./pmlive.toml")]
        config: PathBuf,
    },
}

fn load(path: &std::path::Path) -> Result<(Config, Clients)> {
    let config = Config::load(path).with_context(|| format!("loading {}", path.display()))?;
    let clients =
        Clients::build(&config.endpoints, &config.http).context("building HTTP clients")?;
    Ok((config, clients))
}

async fn shutdown_signal(token: CancellationToken) {
    let mut term = match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
        Ok(term) => term,
        Err(error) => {
            tracing::error!(%error, "cannot listen for SIGTERM");
            return;
        }
    };
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
    }
    tracing::info!("shutdown requested");
    token.cancel();
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    match Cli::parse().command {
        Command::Markets { config } => {
            let (config, clients) = load(&config)?;
            let source = GammaSource::connect(clients.meta.gamma().clone(), &config.ingest).await?;
            let (markets, skipped) = parse_markets(source.open_markets().await?, Utc::now());
            let rules = config.ingest.registry_config().selection;
            let selected = markets
                .iter()
                .filter(|m| pm_core::market::qualifies(m, &rules))
                .count();
            let with_fees = markets.iter().filter(|m| m.fee_params.is_some()).count();
            println!(
                "listed {} (skipped {}), selected {selected}, with a Gamma fee schedule {with_fees}",
                markets.len(),
                skipped.len()
            );
            Ok(())
        }
        Command::Run { config, mode } => {
            if mode == RunMode::Paper {
                bail!("paper mode needs the paper broker (C7), which is not built yet");
            }
            let (config, clients) = load(&config)?;
            let fee_table = FeeTable::load(&config.run.fee_table).with_context(|| {
                format!("loading the fee table {}", config.run.fee_table.display())
            })?;
            let variants = Variants::load(&config.run.variants).with_context(|| {
                format!("loading the variants {}", config.run.variants.display())
            })?;
            let clock: SharedClock = Arc::new(SystemClock);
            let run_id = format!(
                "r-{}-{}",
                clock.now().format("%Y%m%d-%H%M"),
                SystemRandom.random_id(4)
            );
            // Before the records file: while Gamma is unreachable, the supervisor restarts this
            // every few seconds, and each attempt would leave an empty one.
            let markets =
                GammaSource::connect(clients.meta.gamma().clone(), &config.ingest).await?;
            let sink = JsonlSink::create(&config.run.data_dir, &run_id)
                .context("creating the records file")?;
            tracing::info!(run_id, records = %sink.path().display(), "starting in shadow mode");
            let sources = Sources {
                markets: Arc::new(markets),
                clob: Arc::new(clients.meta.clob().clone()),
                data_bulk: clients.data_bulk.clone(),
            };
            let token = CancellationToken::new();
            tokio::spawn(shutdown_signal(token.clone()));
            let setup = RunSetup {
                run_id,
                mode,
                config: Arc::new(config),
                variants,
                fee_table,
            };
            let outcome = runtime::run(setup, clock, sources, Box::new(sink), token).await?;
            tracing::info!(
                files = outcome.log_files.len(),
                envelopes = outcome.engine.seq(),
                "stopped cleanly"
            );
            Ok(())
        }
    }
}
