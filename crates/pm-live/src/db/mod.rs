//! Postgres (C8): every stored row, and the pending marks a restart picks up again.
//!
//! The connection string comes from the environment ([URL_VAR]) and nowhere else, so that it
//! cannot end up in `runs.config`; it is never logged. Without one, rows only go to the JSONL
//! file, which is kept either way: it is what [import] reads when Postgres missed something.

pub mod import;
mod sink;
mod write;

use std::time::{Duration, Instant};

use marcasite::types::{ConditionId, TokenId};
use pm_core::units::UtcMicros;
use serde::de::DeserializeOwned;
use sqlx::{
    Connection, PgConnection, PgPool, Row,
    migrate::Migrator,
    postgres::{PgConnectOptions, PgPoolOptions, PgRow},
};
use tokio::time::{sleep, timeout};
use uuid::Uuid;

use crate::{
    action::Mark,
    event::{LiveMarket, RestoredMarket, RestoredMarks},
};
pub use sink::PgSink;
pub use write::{Written, write_batch};

/// The environment variable with the connection string.
pub const URL_VAR: &str = "DATABASE_URL";
/// The tables' definitions, compiled in.
pub static MIGRATIONS: Migrator = sqlx::migrate!();

/// How long a start waits for Postgres, which may be starting too.
const CONNECT_LIMIT: Duration = Duration::from_secs(30);
const CONNECT_RETRY: Duration = Duration::from_secs(1);
/// How long to wait for a connection of the pool. With one gone silent, longer would only
/// delay the retry.
const ACQUIRE_LIMIT: Duration = Duration::from_secs(5);

#[derive(Debug, thiserror::Error)]
pub enum DbError {
    #[error("{URL_VAR} is not a usable Postgres connection string: {0}")]
    Url(#[source] sqlx::Error),
    #[error("cannot connect to Postgres: {0}")]
    Connect(#[source] sqlx::Error),
    #[error("cannot bring the tables up to date: {0}")]
    Migrate(#[from] sqlx::migrate::MigrateError),
    #[error("Postgres: {0}")]
    Sql(#[from] sqlx::Error),
    #[error("a stored {what} cannot be read back: {source}")]
    Stored {
        what: &'static str,
        source: serde_json::Error,
    },
    #[error("a row cannot be stored: {0}")]
    Row(#[from] serde_json::Error),
}

impl DbError {
    /// Whether the same statement may work later: Postgres was unreachable, restarting or
    /// overloaded, as opposed to refusing it.
    pub fn is_transient(&self) -> bool {
        match self {
            DbError::Sql(error) | DbError::Connect(error) => transient(error),
            _ => false,
        }
    }
}

fn transient(error: &sqlx::Error) -> bool {
    match error {
        sqlx::Error::Io(_)
        | sqlx::Error::Tls(_)
        // The connection broke in the middle of an answer.
        | sqlx::Error::Protocol(_)
        | sqlx::Error::PoolTimedOut
        | sqlx::Error::WorkerCrashed => true,
        sqlx::Error::Database(refusal) => refusal.code().is_some_and(|code| {
            // Connection exceptions; shutting down or starting; out of connections, memory or
            // disk; transactions that lost out to another; statements cancelled or timed out;
            // and locks not granted in time.
            ["08", "57P", "53", "40", "57014", "55P03"]
                .iter()
                .any(|class| code.starts_with(class))
        }),
        _ => false,
    }
}

/// [URL_VAR]'s value, `None` if it is unset or empty.
pub fn url_from_env() -> Option<String> {
    std::env::var(URL_VAR).ok().filter(|url| !url.is_empty())
}

/// The database, with its tables up to date.
#[derive(Debug, Clone)]
pub struct Db {
    pool: PgPool,
}

impl Db {
    /// Connects and applies the migrations not applied yet.
    ///
    /// # Errors
    ///
    /// If `url` is malformed, Postgres refuses it or stays unreachable for [CONNECT_LIMIT], or a
    /// migration fails.
    pub async fn open(url: &str) -> Result<Self, DbError> {
        Self::open_with(url.parse().map_err(DbError::Url)?).await
    }

    async fn open_with(options: PgConnectOptions) -> Result<Self, DbError> {
        let options = options.application_name("pmlive");
        let started = Instant::now();
        // Not through the pool, which only says that it timed out.
        loop {
            let attempt = timeout(ACQUIRE_LIMIT, PgConnection::connect_with(&options)).await;
            let error = match attempt {
                Ok(Ok(connection)) => {
                    let _ = connection.close().await;
                    break;
                }
                Ok(Err(error)) => error,
                Err(_) => sqlx::Error::Io(std::io::ErrorKind::TimedOut.into()),
            };
            if !transient(&error) || started.elapsed() >= CONNECT_LIMIT {
                return Err(DbError::Connect(error));
            }
            tracing::warn!(%error, "cannot connect to Postgres yet");
            sleep(CONNECT_RETRY).await;
        }
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .acquire_timeout(ACQUIRE_LIMIT)
            .connect_lazy_with(options);
        MIGRATIONS.run(&pool).await?;
        Ok(Self { pool })
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// The marks no run has taken yet, in the order they are due, and the markets whose
    /// resolution some of them wait for.
    ///
    /// # Errors
    ///
    /// If Postgres cannot be read, or holds something this version does not know.
    pub async fn pending_marks(&self) -> Result<RestoredMarks, DbError> {
        let marks = sqlx::query(
            "SELECT * FROM marks WHERE status = 'pending' ORDER BY due_at NULLS LAST, mark_id",
        )
        .fetch_all(&self.pool)
        .await?;
        let marks = marks.iter().map(read_mark).collect::<Result<_, _>>()?;
        let markets: Vec<serde_json::Value> = sqlx::query_scalar(
            "SELECT details FROM markets WHERE condition_id IN
                 (SELECT condition_id FROM marks WHERE status = 'pending' AND due_at IS NULL)
             ORDER BY condition_id",
        )
        .fetch_all(&self.pool)
        .await?;
        let markets = markets
            .into_iter()
            .map(|details| {
                let market: LiveMarket =
                    serde_json::from_value(details).map_err(|source| DbError::Stored {
                        what: "market",
                        source,
                    })?;
                Ok(RestoredMarket {
                    condition_id: market.info.condition_id,
                    tokens: market.info.tokens,
                    outcome_order: market.outcome_order,
                })
            })
            .collect::<Result<_, DbError>>()?;
        Ok(RestoredMarks { marks, markets })
    }
}

/// A value stored under its serde name.
fn named<T: DeserializeOwned>(row: &PgRow, column: &'static str) -> Result<T, DbError> {
    let name: String = row.try_get(column)?;
    serde_json::from_value(name.into()).map_err(|source| DbError::Stored {
        what: column,
        source,
    })
}

fn read_mark(row: &PgRow) -> Result<Mark, DbError> {
    Ok(Mark {
        mark_id: row.try_get::<Uuid, _>("mark_id")?,
        subject_kind: named(row, "subject_kind")?,
        subject_id: row.try_get("subject_id")?,
        condition_id: ConditionId::new(row.try_get::<String, _>("condition_id")?),
        token_id: TokenId::new(row.try_get::<String, _>("token_id")?),
        horizon: named(row, "horizon")?,
        anchor_at: row.try_get::<UtcMicros, _>("anchor_at")?,
        due_at: row.try_get("due_at")?,
    })
}

#[cfg(test)]
mod tests;
