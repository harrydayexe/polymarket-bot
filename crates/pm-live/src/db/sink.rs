//! The live writer: rows go on a bounded queue, and one task stores them in batches.

use std::{
    io,
    sync::{Arc, OnceLock},
    time::Duration,
};

use async_trait::async_trait;
use tokio::{
    sync::mpsc,
    task::JoinHandle,
    time::{Instant, sleep, timeout, timeout_at},
};

use super::{Db, DbError, write_batch};
use crate::{action::Record, sink::RecordSink};

/// Rows waiting to be stored. At the ten or so a second of a busy market day, an outage of
/// Postgres can last a couple of hours before this is full.
const QUEUE: usize = 65_536;
/// Most rows in one transaction.
const BATCH_ROWS: usize = 1000;
/// Longest a row waits for others to share its transaction.
const BATCH_WAIT: Duration = Duration::from_millis(250);
/// Longest one attempt may take; a connection can go silent without closing.
const ATTEMPT_LIMIT: Duration = Duration::from_secs(30);
const FIRST_RETRY: Duration = Duration::from_millis(100);
const MAX_RETRY: Duration = Duration::from_secs(5);
/// How often an outage is logged.
const REPORT_EVERY: Duration = Duration::from_secs(60);

type Queued = (u64, Record);

/// Rows to Postgres. [RecordSink::write] never waits: while Postgres is unreachable the queue
/// grows, and when it is full the row is refused, which stops the run rather than leave a hole.
pub struct PgSink {
    /// `None` once closed.
    queue: Option<mpsc::Sender<Queued>>,
    writer: Option<JoinHandle<()>>,
    /// Why the writer stopped, if it did so by itself.
    failure: Arc<OnceLock<String>>,
    /// The next row's place in the run's records.
    record_no: u64,
}

impl PgSink {
    /// Starts the writer for run `run_id`.
    pub fn start(db: Db, run_id: &str) -> Self {
        Self::with_queue(db, run_id, QUEUE)
    }

    pub(super) fn with_queue(db: Db, run_id: &str, capacity: usize) -> Self {
        let (queue, rows) = mpsc::channel(capacity);
        let failure = Arc::new(OnceLock::new());
        let (run_id, slot) = (run_id.to_owned(), failure.clone());
        let writer = tokio::spawn(async move {
            // The receiver lives until the failure is set, so a sender that finds the queue
            // closed finds the reason too.
            let mut rows = rows;
            if let Err(error) = store_all(&db, &run_id, &mut rows).await {
                tracing::error!(%error, "the Postgres writer stopped");
                let _ = slot.set(error.to_string());
            }
        });
        Self {
            queue: Some(queue),
            writer: Some(writer),
            failure,
            record_no: 0,
        }
    }

    fn stopped(&self) -> io::Error {
        let reason = self.failure.get().map_or("it was closed", String::as_str);
        failed(reason)
    }
}

/// What to tell whoever reads the log of a run that stopped here.
fn failed(reason: &str) -> io::Error {
    io::Error::other(format!(
        "rows could not be stored in Postgres ({reason}); this run's records file has them all: \
         `pmlive import` it"
    ))
}

#[async_trait]
impl RecordSink for PgSink {
    fn write(&mut self, record: &Record) -> io::Result<()> {
        let Some(queue) = &self.queue else {
            return Err(self.stopped());
        };
        match queue.try_send((self.record_no, record.clone())) {
            Ok(()) => {
                self.record_no += 1;
                Ok(())
            }
            Err(mpsc::error::TrySendError::Full(_)) => Err(failed(
                "it has been unreachable or too slow for so long that the queue is full",
            )),
            Err(mpsc::error::TrySendError::Closed(_)) => Err(self.stopped()),
        }
    }

    /// Does not wait for the writer: rows are stored within [BATCH_WAIT] by themselves.
    fn flush(&mut self) -> io::Result<()> {
        if self.failure.get().is_some() {
            return Err(self.stopped());
        }
        Ok(())
    }

    /// Waits until every row is stored.
    async fn close(&mut self) -> io::Result<()> {
        self.queue = None;
        if let Some(writer) = self.writer.take() {
            writer
                .await
                .map_err(|error| failed(&format!("the writer panicked: {error}")))?;
        }
        self.flush()
    }
}

impl Drop for PgSink {
    /// A writer still running was not waited for, or no longer is: the time a shutdown may take
    /// is up.
    fn drop(&mut self) {
        if let Some(writer) = self.writer.take() {
            writer.abort();
        }
    }
}

/// Stores the rows until the queue is closed and empty.
async fn store_all(
    db: &Db,
    run_id: &str,
    rows: &mut mpsc::Receiver<Queued>,
) -> Result<(), DbError> {
    let mut batch: Vec<Queued> = Vec::new();
    while let Some(first) = rows.recv().await {
        batch.push(first);
        let until = Instant::now() + BATCH_WAIT;
        while batch.len() < BATCH_ROWS {
            let room = BATCH_ROWS - batch.len();
            match timeout_at(until, rows.recv_many(&mut batch, room)).await {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            }
        }
        store(db, run_id, &batch).await?;
        batch.clear();
    }
    Ok(())
}

/// Stores one batch, however long Postgres is away.
async fn store(db: &Db, run_id: &str, batch: &[Queued]) -> Result<(), DbError> {
    let started = Instant::now();
    let mut retry = FIRST_RETRY;
    let mut reported: Option<Instant> = None;
    loop {
        let attempt = timeout(ATTEMPT_LIMIT, write_batch(db.pool(), run_id, batch)).await;
        let error = match attempt {
            Ok(Ok(_)) => {
                if reported.is_some() {
                    tracing::info!(after = ?started.elapsed(), "Postgres is back");
                }
                return Ok(());
            }
            Ok(Err(error)) if error.is_transient() => error.to_string(),
            Ok(Err(error)) => return Err(error),
            Err(_) => format!("no answer in {ATTEMPT_LIMIT:?}"),
        };
        if reported.is_none_or(|at| at.elapsed() >= REPORT_EVERY) {
            reported = Some(Instant::now());
            tracing::warn!(error, waiting = ?started.elapsed(), "cannot store rows in Postgres; retrying");
        }
        sleep(retry).await;
        retry = (retry * 2).min(MAX_RETRY);
    }
}
