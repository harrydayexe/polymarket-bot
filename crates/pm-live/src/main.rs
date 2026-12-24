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
    db::{self, Db, PgSink, import::import},
    event::RestoredMarks,
    ingest::registry::{GammaSource, MarketSource},
    replay::replay,
    runtime::{self, RunSetup, Sources},
    sink::{JsonlSink, RecordSink, TeeSink},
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
    /// Loads records files (`<data_dir>/records/*.jsonl`) into the Postgres of `DATABASE_URL`,
    /// in the order their runs started. Can be repeated. Stop `pmlive run` first.
    Import {
        #[arg(required = true)]
        files: Vec<PathBuf>,
    },
    /// Replays a run from the engine log and checks that it gives the rows of its records file.
    Replay {
        /// `<data_dir>/records/<run_id>.jsonl`, of a run that has ended.
        records: PathBuf,
        /// By default the `engine_log` beside the folder of the records file.
        #[arg(long)]
        engine_log: Option<PathBuf>,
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
        Command::Import { files } => {
            let url = db::url_from_env().with_context(|| format!("{} is not set", db::URL_VAR))?;
            let db = Db::open(&url).await?;
            let imported = import(&db, &files).await?;
            println!("runs: {}", imported.run_ids.join(", "));
            println!("{:<16}{:>12}{:>14}", "", "in the files", "in Postgres");
            for count in &imported.counts {
                println!(
                    "{:<16}{:>12}{:>14}",
                    count.rows, count.in_files, count.in_database
                );
            }
            println!(
                "(markets and resolutions are stored once per market, whichever run saw them)"
            );
            if imported.unknown_marks > 0 {
                bail!(
                    "{} mark results are for marks of runs not in Postgres: import those runs' files too, then these again",
                    imported.unknown_marks
                );
            }
            Ok(())
        }
        Command::Replay {
            records,
            engine_log,
        } => {
            let engine_log = engine_log
                .or_else(|| Some(records.parent()?.parent()?.join("engine_log")))
                .context("give the engine log's folder with --engine-log")?;
            let replayed = replay(&records, &engine_log)?;
            println!(
                "{}: {} events replayed; all {} rows identical, {} groups among them",
                replayed.run_id, replayed.events, replayed.rows, replayed.groups
            );
            if replayed.beyond_the_file > 0 {
                println!(
                    "({} more rows than the file has: the run was killed before it wrote them)",
                    replayed.beyond_the_file
                );
            }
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
            // Before the records file: while Gamma or Postgres is unreachable, the supervisor
            // restarts this every few seconds, and each attempt would leave an empty one.
            let markets =
                GammaSource::connect(clients.meta.gamma().clone(), &config.ingest).await?;
            let db = match db::url_from_env() {
                Some(url) => Some(Db::open(&url).await?),
                None => {
                    tracing::warn!(
                        "{} is not set: rows go to the records file only, and a restart loses pending marks",
                        db::URL_VAR
                    );
                    None
                }
            };
            let restored = match &db {
                Some(db) => db
                    .pending_marks()
                    .await
                    .context("reading the pending marks")?,
                None => RestoredMarks::default(),
            };
            let file = JsonlSink::create(&config.run.data_dir, &run_id)
                .context("creating the records file")?;
            tracing::info!(run_id, records = %file.path().display(), postgres = db.is_some(), "starting in shadow mode");
            let sink: Box<dyn RecordSink> = match db {
                Some(db) => Box::new(TeeSink {
                    file,
                    other: Box::new(PgSink::start(db, &run_id)),
                }),
                None => Box::new(file),
            };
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
                restored,
            };
            let outcome = runtime::run(setup, clock, sources, sink, token).await?;
            tracing::info!(
                files = outcome.log_files.len(),
                envelopes = outcome.engine.seq(),
                "stopped cleanly"
            );
            Ok(())
        }
    }
}
