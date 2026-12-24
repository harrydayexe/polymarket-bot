//! `pmlive import`: loads records files into Postgres.
//!
//! For runs from before there was a database, and for one that stopped because its rows could
//! not be stored. A file can be imported any number of times.

use std::{
    collections::BTreeMap,
    fs::File,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
};

use pm_core::units::UtcMicros;

use super::{Db, DbError, write_batch};
use crate::{action::Record, sink::StoredLine};

/// Rows per transaction.
const BATCH_ROWS: usize = 1000;

#[derive(Debug, thiserror::Error)]
pub enum ImportError {
    #[error("{path}: {source}")]
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("{path}, line {line}: {source}")]
    Line {
        path: PathBuf,
        line: u64,
        source: serde_json::Error,
    },
    #[error("{path} does not start with a run: it is not a records file, or from before M3")]
    NoRun { path: PathBuf },
    #[error("{path}, line {line} is of run {found}, not {expected}")]
    OtherRun {
        path: PathBuf,
        line: u64,
        expected: String,
        found: String,
    },
    #[error("{path}: {source}")]
    Store { path: PathBuf, source: DbError },
    #[error("cannot count the imported rows: {0}")]
    Count(sqlx::Error),
}

/// How one kind of row fared.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Count {
    pub rows: &'static str,
    /// In the files given.
    pub in_files: u64,
    /// Of the files' runs, in the database now.
    pub in_database: u64,
}

/// What an import did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Imported {
    /// In the order they were imported.
    pub run_ids: Vec<String>,
    pub counts: Vec<Count>,
    /// Results for marks that are neither in the files nor in the database.
    pub unknown_marks: u64,
}

macro_rules! count_of {
    ($table:literal) => {
        concat!("SELECT count(*) FROM ", $table, " WHERE run_id = ANY($1)")
    };
}

/// What is counted, and how the database counts it.
const COUNTS: [(&str, &str); 10] = [
    ("runs", count_of!("runs")),
    ("markets", count_of!("markets")),
    ("market_fees", count_of!("market_fees")),
    ("print_groups", count_of!("print_groups")),
    ("tier1_evals", count_of!("tier1_evals")),
    ("book_snapshots", count_of!("book_snapshots")),
    ("marks", count_of!("marks")),
    (
        "marks taken",
        "SELECT count(*) FROM marks WHERE taken_run_id = ANY($1)",
    ),
    ("resolutions", count_of!("resolutions")),
    ("metrics", count_of!("metrics")),
];

/// The name in [COUNTS] of what `record` is.
fn counted_as(record: &Record) -> &'static str {
    match record {
        Record::Run(_) => "runs",
        Record::Market { .. } => "markets",
        Record::MarketFees { .. } => "market_fees",
        Record::Resolution { .. } => "resolutions",
        Record::PrintGroup { .. } => "print_groups",
        Record::Tier1Eval { .. } => "tier1_evals",
        Record::BookSnapshot(_) => "book_snapshots",
        Record::MarkScheduled(_) => "marks",
        Record::MarkTaken { .. } => "marks taken",
        Record::Metric(_) => "metrics",
    }
}

/// The records of one file, with their places in it.
struct Records {
    path: PathBuf,
    reader: BufReader<File>,
    /// Lines read so far.
    lines: u64,
}

impl Records {
    fn open(path: &Path) -> Result<Self, ImportError> {
        let file = File::open(path).map_err(|source| ImportError::Io {
            path: path.into(),
            source,
        })?;
        Ok(Self {
            path: path.into(),
            reader: BufReader::new(file),
            lines: 0,
        })
    }

    /// The next record. An unfinished last line, which a crash leaves, is no record.
    fn next(&mut self) -> Result<Option<(u64, StoredLine)>, ImportError> {
        let mut line = Vec::new();
        let read = self
            .reader
            .read_until(b'\n', &mut line)
            .map_err(|source| ImportError::Io {
                path: self.path.clone(),
                source,
            })?;
        if read == 0 {
            return Ok(None);
        }
        let record_no = self.lines;
        self.lines += 1;
        match serde_json::from_slice(&line) {
            Ok(stored) => Ok(Some((record_no, stored))),
            Err(error) if !line.ends_with(b"\n") => {
                tracing::warn!(path = %self.path.display(), line = self.lines, %error, "skipping an unfinished last line");
                Ok(None)
            }
            Err(source) => Err(ImportError::Line {
                path: self.path.clone(),
                line: self.lines,
                source,
            }),
        }
    }
}

/// When the run of `path` started, `None` if it has no records at all.
fn started_at(path: &Path) -> Result<Option<(UtcMicros, String)>, ImportError> {
    let Some((_, first)) = Records::open(path)?.next()? else {
        return Ok(None);
    };
    match first.record {
        Record::Run(run) => Ok(Some((run.started_at, run.run_id))),
        _ => Err(ImportError::NoRun { path: path.into() }),
    }
}

/// Imports `files` in the order their runs started. Those that cannot be read are found before
/// anything is written; a line that cannot stops the import there, and it can be repeated.
///
/// # Errors
///
/// The first problem found.
pub async fn import(db: &Db, files: &[PathBuf]) -> Result<Imported, ImportError> {
    let mut runs: Vec<(UtcMicros, String, &Path)> = Vec::new();
    for path in files {
        match started_at(path)? {
            Some((at, run_id)) => runs.push((at, run_id, path)),
            None => tracing::warn!(path = %path.display(), "skipping a file with no records"),
        }
    }
    runs.sort();
    let mut seen: BTreeMap<&'static str, u64> = BTreeMap::new();
    let mut unknown_marks = 0;
    for (_, run_id, path) in &runs {
        let mut records = Records::open(path)?;
        let mut batch: Vec<(u64, Record)> = Vec::with_capacity(BATCH_ROWS);
        loop {
            let next = records.next()?;
            let ended = next.is_none();
            if let Some((record_no, stored)) = next {
                if stored.run_id != *run_id {
                    return Err(ImportError::OtherRun {
                        path: records.path,
                        line: records.lines,
                        expected: run_id.clone(),
                        found: stored.run_id,
                    });
                }
                *seen.entry(counted_as(&stored.record)).or_default() += 1;
                batch.push((record_no, stored.record));
            }
            if batch.len() == BATCH_ROWS || (ended && !batch.is_empty()) {
                let written = write_batch(db.pool(), run_id, &batch)
                    .await
                    .map_err(|source| ImportError::Store {
                        path: records.path.clone(),
                        source,
                    })?;
                unknown_marks += written.unknown_marks;
                batch.clear();
            }
            if ended {
                break;
            }
        }
        tracing::info!(run_id, path = %path.display(), records = records.lines, "imported");
    }

    let run_ids: Vec<String> = runs.into_iter().map(|(_, run_id, _)| run_id).collect();
    let mut counts = Vec::with_capacity(COUNTS.len());
    for (rows, statement) in COUNTS {
        let in_database: i64 = sqlx::query_scalar(statement)
            .bind(&run_ids)
            .fetch_one(db.pool())
            .await
            .map_err(ImportError::Count)?;
        counts.push(Count {
            rows,
            in_files: seen.get(rows).copied().unwrap_or(0),
            in_database: in_database.unsigned_abs(),
        });
    }
    Ok(Imported {
        run_ids,
        counts,
        unknown_marks,
    })
}
