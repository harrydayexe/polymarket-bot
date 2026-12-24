//! `pmlive replay`: runs a recorded run's engine log through a fresh engine and checks that it
//! gives the rows of the run's records file, byte for byte.

use std::{
    fs::File,
    io::{BufRead, BufReader},
    path::Path,
};

use anyhow::{Context, Result, bail, ensure};

use crate::{
    action::{Action, Record},
    config::Config,
    engine::Engine,
    engine_log::{LogReader, run_files},
    sink::{StoredLine, line},
    variants::Variants,
};

/// A replay that gave the recorded rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Replayed {
    pub run_id: String,
    pub events: u64,
    /// Rows compared, not counting the run's own.
    pub rows: u64,
    /// Groups of prints among them.
    pub groups: u64,
    /// Rows the replay gave beyond the end of the file: a run that was killed had not written
    /// its last ones.
    pub beyond_the_file: u64,
}

/// The rows of a records file, as text.
struct Recorded {
    lines: std::iter::Peekable<std::io::Lines<BufReader<File>>>,
    read: u64,
}

impl Recorded {
    fn next(&mut self) -> Result<Option<String>> {
        let Some(line) = self.lines.next().transpose()? else {
            return Ok(None);
        };
        self.read += 1;
        // The last line of a killed run may be cut off.
        if self.lines.peek().is_none() && serde_json::from_str::<StoredLine>(&line).is_err() {
            return Ok(None);
        }
        Ok(Some(line))
    }
}

/// Replays the run of `records` from the engine log under `engine_log`.
///
/// # Errors
///
/// If a file cannot be read, the log does not start with the run's first event, or the replay
/// gives a different row than the run did.
pub fn replay(records: &Path, engine_log: &Path) -> Result<Replayed> {
    let file = File::open(records).with_context(|| format!("opening {}", records.display()))?;
    let mut recorded = Recorded {
        lines: BufReader::new(file).lines().peekable(),
        read: 0,
    };
    let first = recorded.next()?.context("the records file is empty")?;
    let first: StoredLine = serde_json::from_str(&first).context("reading the first record")?;
    let Record::Run(run) = first.record else {
        bail!("the records file does not start with a run");
    };
    if run.code_version != env!("PMLIVE_CODE_VERSION") {
        tracing::warn!(
            run = %run.code_version,
            this = env!("PMLIVE_CODE_VERSION"),
            "the run was made by another version of pmlive; differences may come from that"
        );
    }
    let mut config: Config =
        serde_json::from_value(run.config["pmlive"].clone()).context("reading the run's config")?;
    config.sync();
    let variants: Variants = serde_json::from_value(run.config["variants"].clone())
        .context("reading the run's variants")?;
    let mut engine = Engine::new(config.engine, &run.run_id, variants.detectors)
        .context("could not build the engine")?;

    let files = run_files(engine_log, &run.run_id)?;
    ensure!(
        !files.is_empty(),
        "no engine log of run {} under {}",
        run.run_id,
        engine_log.display()
    );
    let mut replayed = Replayed {
        run_id: run.run_id.clone(),
        events: 0,
        rows: 0,
        groups: 0,
        beyond_the_file: 0,
    };
    let mut compare = |actions: Vec<Action>, replayed: &mut Replayed| -> Result<()> {
        for action in actions {
            let Action::Persist(record) = action else {
                continue;
            };
            let Some(expected) = recorded.next()? else {
                replayed.beyond_the_file += 1;
                continue;
            };
            let got = line(&run.run_id, &record)?;
            ensure!(
                got == expected,
                "line {} of the records file differs after event {}\n  recorded: {expected}\n  replayed: {got}",
                recorded.read,
                replayed.events,
            );
            replayed.rows += 1;
            replayed.groups += u64::from(matches!(record, Record::PrintGroup { .. }));
        }
        Ok(())
    };
    for envelope in LogReader::open(files) {
        let envelope = envelope?;
        ensure!(
            replayed.events > 0 || envelope.seq == 1,
            "the engine log starts at event {}: its first hours have been deleted",
            envelope.seq
        );
        replayed.events += 1;
        let actions = engine.step(envelope).context("engine invariant failed")?;
        compare(actions, &mut replayed)?;
    }
    compare(engine.finish(), &mut replayed)?;
    if let Some(extra) = recorded.next()? {
        bail!(
            "the engine log ended before line {} of the records file (a run that was killed can lose \
             the last second of either): {extra}",
            recorded.read
        );
    }
    Ok(replayed)
}
