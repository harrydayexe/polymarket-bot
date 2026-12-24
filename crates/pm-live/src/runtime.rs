//! Wiring: the I/O tasks, the engine loop and the executor of the engine's actions.
//!
//! ```text
//! slots (one ReconnectingMarketChannel each) ─┐
//! registry task (Gamma, CLOB fees)  ──────────┼─> events ─> engine loop ─> engine log
//! backfill task (Data API, data_bulk) ────────┤               │ step()
//! resolutions task (Data API, data_bulk) ─────┤               v
//! ticker (100 ms) ────────────────────────────┘           executor: slots, hints, backfill and
//!                                                         resolution requests, record sink
//! ```
//!
//! A task that fails cancels the run; the process exits non-zero and its supervisor restarts it.

use std::{
    collections::BTreeMap,
    future::Future,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, bail};
use futures_util::FutureExt;
use marcasite::{data::DataClient, types::ConditionId, ws::ReconnectingMarketChannelHandle};
use pm_core::{archive::record::ConnSlotId, clock::SharedClock, fees::FeeTable, units::UtcMicros};
use sha2::{Digest, Sha256};
use tokio::{
    sync::mpsc,
    time::{self, MissedTickBehavior},
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use crate::{
    action::{Action, Record, RegistryHint, RunInfo, RunMode},
    config::Config,
    engine::Engine,
    engine_log::EngineLogWriter,
    event::{Event, RestoredMarks, Stamped},
    ingest::{
        backfill::{BackfillRequest, backfill_task},
        registry::{ClobFees, MarketSource, RegistryState, registry_task},
        resolutions::resolutions_task,
        ws::{open_channel, run_slot},
    },
    sink::RecordSink,
    variants::Variants,
};

/// Envelopes waiting for the engine; senders wait when it is full.
pub const EVENT_QUEUE: usize = 65_536;
/// How often the engine sends a `Tick`.
pub const TICK_INTERVAL: Duration = Duration::from_millis(100);
/// How long tasks get to stop after cancellation.
pub const SHUTDOWN_LIMIT: Duration = Duration::from_secs(10);
const FLUSH_INTERVAL: Duration = Duration::from_secs(1);
const SUMMARY_INTERVAL: Duration = Duration::from_secs(60);

/// The outside services a run reads.
pub struct Sources {
    pub markets: Arc<dyn MarketSource>,
    pub clob: Arc<dyn ClobFees>,
    /// The Data API client on the `data_bulk` budget.
    pub data_bulk: DataClient,
}

/// What a run is: its name, settings and mode.
pub struct RunSetup {
    pub run_id: String,
    pub mode: RunMode,
    pub config: Arc<Config>,
    pub variants: Variants,
    pub fee_table: FeeTable,
    /// What earlier runs left pending; empty without a database.
    pub restored: RestoredMarks,
}

impl RunSetup {
    /// The run's `runs` row.
    ///
    /// # Errors
    ///
    /// If the settings cannot be serialised.
    pub fn info(&self, started_at: UtcMicros) -> Result<RunInfo> {
        let config = serde_json::json!({
            "pmlive": serde_json::to_value(&*self.config).context("serialising the config")?,
            "variants": serde_json::to_value(&self.variants).context("serialising the variants")?,
        });
        Ok(RunInfo {
            run_id: self.run_id.clone(),
            started_at,
            mode: self.mode,
            code_version: env!("PMLIVE_CODE_VERSION").into(),
            config_hash: hex(&Sha256::digest(config.to_string())),
            config,
        })
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// What a run leaves behind.
pub struct RunOutcome {
    pub engine: Engine,
    pub log_files: Vec<PathBuf>,
}

/// Runs `task` and cancels the run if it fails or panics (a panic is caught only where
/// panics unwind: the release profile aborts).
async fn supervise(
    name: &'static str,
    token: CancellationToken,
    failed: Arc<AtomicBool>,
    task: impl Future<Output = Result<()>>,
) {
    let outcome = std::panic::AssertUnwindSafe(task).catch_unwind().await;
    let error = match outcome {
        Ok(Ok(())) => return,
        Ok(Err(error)) => format!("{error:#}"),
        Err(_) => "panicked".to_string(),
    };
    tracing::error!(task = name, %error, "task failed; stopping the run");
    failed.store(true, Ordering::SeqCst);
    token.cancel();
}

/// Carries out the engine's actions.
struct Executor {
    config: Arc<Config>,
    clock: SharedClock,
    events: mpsc::Sender<Stamped>,
    slots: BTreeMap<ConnSlotId, ReconnectingMarketChannelHandle>,
    tracker: TaskTracker,
    token: CancellationToken,
    failed: Arc<AtomicBool>,
    hints: mpsc::UnboundedSender<RegistryHint>,
    backfill: mpsc::UnboundedSender<BackfillRequest>,
    polls: mpsc::UnboundedSender<Vec<ConditionId>>,
    sink: Box<dyn RecordSink>,
}

impl Executor {
    /// Carries out `actions`. After a failure only the rows among them are still written: the
    /// records file must have every row of the step, whatever happened to Postgres.
    fn execute(&mut self, actions: Vec<Action>) -> Result<()> {
        let mut outcome = Ok(());
        for action in actions {
            if outcome.is_ok() || matches!(action, Action::Persist(_)) {
                let done = self.carry_out(action);
                // The first failure is the cause of any later one.
                outcome = outcome.and(done);
            }
        }
        outcome
    }

    fn carry_out(&mut self, action: Action) -> Result<()> {
        match action {
            Action::OpenSlot { slot, tokens } => {
                let channel = open_channel(&self.config.endpoints.ws, &self.config.ingest, tokens)
                    .with_context(|| format!("could not open slot {slot}"))?;
                let handle = channel.handle();
                let tokens = {
                    let handle = handle.clone();
                    move || handle.asset_ids()
                };
                tracing::info!(%slot, tokens = handle.asset_ids().len(), "opening connection slot");
                let task = run_slot(
                    slot.clone(),
                    channel,
                    tokens,
                    self.clock.clone(),
                    self.events.clone(),
                );
                self.tracker.spawn(supervise(
                    "slot",
                    self.token.clone(),
                    self.failed.clone(),
                    async move { task.await.map_err(anyhow::Error::from) },
                ));
                self.slots.insert(slot, handle);
            }
            Action::Subscribe { slot, tokens } => self.handle(&slot)?.subscribe(tokens)?,
            Action::Unsubscribe { slot, tokens } => self.handle(&slot)?.unsubscribe(tokens)?,
            Action::Resnapshot { slot, tokens } => {
                tracing::info!(%slot, tokens = tokens.len(), "resubscribing to force fresh books");
                let handle = self.handle(&slot)?;
                handle.unsubscribe(tokens.clone())?;
                handle.subscribe(tokens)?;
            }
            Action::CloseSlot { slot } => {
                if let Some(handle) = self.slots.remove(&slot) {
                    tracing::info!(%slot, "closing connection slot");
                    handle.close();
                }
            }
            Action::RequestBackfill {
                conditions,
                from,
                until,
            } => {
                // The backfill task stopping means the run is ending.
                let _ = self.backfill.send(BackfillRequest {
                    conditions,
                    from,
                    until,
                });
            }
            Action::PollResolutions { conditions } => {
                let _ = self.polls.send(conditions);
            }
            Action::RegistryHint(hint) => {
                let _ = self.hints.send(hint);
            }
            Action::Persist(record) => self
                .sink
                .write(&record)
                .context("could not store a record")?,
        }
        Ok(())
    }

    fn handle(&self, slot: &ConnSlotId) -> Result<&ReconnectingMarketChannelHandle> {
        self.slots
            .get(slot)
            .with_context(|| format!("the engine addressed unknown slot {slot}"))
    }

    fn close_all(&mut self) {
        for handle in self.slots.values() {
            handle.close();
        }
    }
}

async fn ticker(
    clock: SharedClock,
    out: mpsc::Sender<Stamped>,
    token: CancellationToken,
) -> Result<()> {
    let mut tick = time::interval(TICK_INTERVAL);
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            () = token.cancelled() => return Ok(()),
            _ = tick.tick() => {
                // A full queue already wakes the engine; skip this tick rather than wait.
                if let Err(mpsc::error::TrySendError::Closed(_)) = out.try_send(Stamped::at(clock.now(), Event::Tick)) {
                    return Ok(());
                }
            }
        }
    }
}

/// Runs the live system until `token` is cancelled or a task fails.
///
/// # Errors
///
/// If a task failed, the engine hit an invariant, or the engine log could not be written.
pub async fn run(
    setup: RunSetup,
    clock: SharedClock,
    sources: Sources,
    mut sink: Box<dyn RecordSink>,
    token: CancellationToken,
) -> Result<RunOutcome> {
    let info = setup.info(clock.now())?;
    tracing::info!(run_id = %info.run_id, code = %info.code_version, config = %info.config_hash, "starting");
    sink.write(&Record::Run(Box::new(info)))
        .context("could not store the run")?;
    let RunSetup {
        run_id,
        config,
        variants,
        fee_table,
        restored,
        ..
    } = setup;
    let mut engine = Engine::new(config.engine.clone(), &run_id, variants.detectors)
        .context("could not build the engine")?;
    let (events_tx, mut events) = mpsc::channel(EVENT_QUEUE);
    let (hints_tx, hints) = mpsc::unbounded_channel();
    let (backfill_tx, backfill_rx) = mpsc::unbounded_channel();
    let (polls_tx, polls) = mpsc::unbounded_channel();
    let tracker = TaskTracker::new();
    let failed = Arc::new(AtomicBool::new(false));
    let mut registry = RegistryState::new(&config.ingest, fee_table);
    let now = clock.now();
    // Below the liquidity floor by now, a market would not be tracked again by itself, and its
    // marks could not be taken.
    registry.take_back(
        restored
            .marks
            .iter()
            .filter(|mark| mark.due_at.is_some_and(|due| due > now))
            .map(|mark| mark.condition_id.clone()),
    );
    if !restored.marks.is_empty() {
        tracing::info!(marks = restored.marks.len(), "taking over pending marks");
        // Before any task can send: it is the first event.
        events_tx
            .try_send(Stamped::at(clock.now(), Event::MarksRestored(restored)))
            .context("could not queue the pending marks")?;
    }

    tracker.spawn(supervise(
        "registry",
        token.clone(),
        failed.clone(),
        registry_task(
            registry,
            sources.markets,
            sources.clob,
            clock.clone(),
            events_tx.clone(),
            hints,
            token.child_token(),
        ),
    ));
    tracker.spawn(supervise(
        "resolutions",
        token.clone(),
        failed.clone(),
        resolutions_task(
            sources.data_bulk.clone(),
            clock.clone(),
            events_tx.clone(),
            polls,
            token.child_token(),
        ),
    ));
    tracker.spawn(supervise(
        "backfill",
        token.clone(),
        failed.clone(),
        backfill_task(
            sources.data_bulk,
            config.ingest.backfill_concurrency,
            config.ingest.backfill_max_pages,
            clock.clone(),
            events_tx.clone(),
            backfill_rx,
            token.child_token(),
        ),
    ));
    tracker.spawn(supervise(
        "ticker",
        token.clone(),
        failed.clone(),
        ticker(clock.clone(), events_tx.clone(), token.child_token()),
    ));

    let retention = chrono::TimeDelta::from_std(config.run.engine_log_retention)
        .context("run.engine_log_retention is out of range")?;
    let mut log = EngineLogWriter::new(config.run.data_dir.join("engine_log"), &run_id)
        .with_retention(retention);
    let mut executor = Executor {
        config: config.clone(),
        clock: clock.clone(),
        events: events_tx,
        slots: BTreeMap::new(),
        tracker: tracker.clone(),
        token: token.clone(),
        failed: failed.clone(),
        hints: hints_tx,
        backfill: backfill_tx,
        polls: polls_tx,
        sink,
    };
    let flush_every = chrono::TimeDelta::from_std(FLUSH_INTERVAL).unwrap_or(chrono::TimeDelta::MAX);
    let summary_every =
        chrono::TimeDelta::from_std(SUMMARY_INTERVAL).unwrap_or(chrono::TimeDelta::MAX);
    let mut last_flush = clock.now();
    let mut last_summary = clock.now();
    let mut outcome: Result<()> = Ok(());
    tracing::info!(run_id, "pmlive running");
    loop {
        let stamped = tokio::select! {
            biased;
            () = token.cancelled() => break,
            stamped = events.recv() => match stamped {
                Some(stamped) => stamped,
                None => break,
            },
        };
        let envelope = engine.accept(stamped);
        let now = envelope.available_at;
        let step = log
            .append(&envelope)
            .context("could not write the engine log")
            .and_then(|()| engine.step(envelope).context("engine invariant failed"))
            .and_then(|actions| executor.execute(actions));
        if let Err(error) = step {
            outcome = Err(error);
            break;
        }
        if now - last_flush >= flush_every {
            last_flush = now;
            if let Err(error) = log
                .flush()
                .context("could not flush the engine log")
                .and_then(|()| executor.sink.flush().context("could not flush records"))
            {
                outcome = Err(error);
                break;
            }
        }
        if now - last_summary >= summary_every {
            last_summary = now;
            let books: Vec<_> = engine
                .markets()
                .flat_map(|m| [&m.info.tokens.yes, &m.info.tokens.no])
                .collect();
            let untrusted = books
                .iter()
                .filter(|t| engine.book(t).is_some_and(|b| !b.is_trusted()))
                .count();
            let connected = engine.slots().values().filter(|s| s.connected()).count();
            tracing::info!(
                markets = engine.markets().count(),
                slots = engine.slots().len(),
                connected,
                untrusted,
                seq = engine.seq(),
                "summary"
            );
        }
    }

    tracing::info!("pmlive stopping");
    if let Err(error) = executor.execute(engine.finish()) {
        tracing::warn!(error = %format!("{error:#}"), "could not store the last metrics");
    }
    token.cancel();
    executor.close_all();
    // Tasks blocked on a full queue see it closed and stop.
    drop(events);
    tracker.close();
    let deadline = time::Instant::now() + SHUTDOWN_LIMIT;
    let (stopped, records) = tokio::join!(
        time::timeout_at(deadline, tracker.wait()),
        time::timeout_at(deadline, executor.sink.close()),
    );
    if stopped.is_err() {
        tracing::warn!("tasks did not stop in time");
    }
    // Both, whatever the other's outcome: a failure to store records must not leave the open
    // hour uncompressed or abandon compressions in flight.
    let records = records
        .map_err(|_| {
            anyhow::anyhow!(
                "not every row was stored in time; the records file has them all: `pmlive import` it"
            )
        })
        .and_then(|closed| closed.context("could not store the last records"));
    let log_files = log.finish().context("could not finish the engine log")?;
    // The first failure is the cause of any later one.
    outcome?;
    records?;
    if failed.load(Ordering::SeqCst) {
        bail!("a task failed");
    }
    Ok(RunOutcome { engine, log_files })
}

#[cfg(test)]
mod tests;
