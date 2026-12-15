//! The SQLite backend: WAL, migrations, the cross-process lock, batched transactions, the
//! lookup-table interning and the queries the inspector and the rollback engine read.
//!
//! One [`SqliteStore`] lives on the pipeline's worker thread; the tick loop never touches it.
//! The bundled `rusqlite` keeps SQLite inside this crate, away from the plugin's client graph.

pub mod java_import;

mod lock;
mod migrate;
mod read;
mod rollback;
mod schema;
mod write;

pub use read::{BlockRow, ContainerRow, EntityRow, ItemRow, MessageRow, SessionRow, UsernameRow};
pub use rollback::{RollbackInfo, RollbackRows};

use std::error::Error;
use std::fmt;
use std::time::Duration;

use rusqlite::Connection;

use super::intern::Interner;

#[cfg(test)]
use super::types::{Action, BlockRecord, LogEvent, Position};

/// Anything that can go wrong in the store or its interning tables.
#[derive(Debug)]
pub enum StoreError {
    Sqlite(rusqlite::Error),
    JournalMode(String),
    InternExhausted(&'static str),
    Corrupt(&'static str),
    /// The file was written by a newer build than this one.
    NewerSchema {
        found: i64,
        supported: i64,
    },
    /// The file holds a Java CoreProtect plugin's tables and none of ours.
    ForeignDatabase,
    /// Another live process holds the lock row.
    Locked {
        pid: u32,
        host: String,
    },
    /// SQLite answered that another connection is writing the file.
    Busy(String),
}

impl fmt::Display for StoreError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StoreError::Sqlite(error) => write!(formatter, "sqlite: {error}"),
            StoreError::JournalMode(mode) => {
                write!(
                    formatter,
                    "sqlite did not switch to WAL (journal_mode = {mode})"
                )
            }
            StoreError::InternExhausted(kind) => write!(formatter, "the {kind} id space is full"),
            StoreError::Corrupt(what) => write!(formatter, "corrupt lookup table: {what}"),
            StoreError::NewerSchema { found, supported } => write!(
                formatter,
                "the database schema is newer than this build (found v{found}, \
                 this build supports v{supported}); upgrade the server"
            ),
            StoreError::ForeignDatabase => write!(
                formatter,
                "not a Sunrise CoreProtect database (found a Java CoreProtect table)"
            ),
            StoreError::Locked { pid, host } => write!(
                formatter,
                "the database is locked by pid {pid} on {host}; close that server or \
                 wait for its heartbeat to go stale"
            ),
            StoreError::Busy(what) => write!(formatter, "sqlite is busy: {what}"),
        }
    }
}

impl Error for StoreError {}

impl From<rusqlite::Error> for StoreError {
    fn from(error: rusqlite::Error) -> Self {
        StoreError::Sqlite(error)
    }
}

/// The value of a log row's `rolled_back` column: `0` live, `1` rolled back, `2` restored.
///
/// The flag lives on the live row, so an undo is just flipping the row back to
/// [`RollbackState::Live`]; there is no shadow copy to swap in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RollbackState {
    Live,
    RolledBack,
    Restored,
}

impl RollbackState {
    pub const fn code(self) -> i64 {
        match self {
            RollbackState::Live => 0,
            RollbackState::RolledBack => 1,
            RollbackState::Restored => 2,
        }
    }
}

/// How a database file is opened.
#[derive(Clone, Copy, Debug)]
pub struct StoreOptions {
    /// Put the file in WAL mode (default `true`).
    pub wal: bool,
    /// Take the cross-process lock row (default `true`).
    pub database_lock: bool,
    /// Seconds between `wal_checkpoint(TRUNCATE)` calls on the worker; `0` disables.
    pub checkpoint_seconds: u32,
}

impl Default for StoreOptions {
    fn default() -> Self {
        Self {
            wal: true,
            database_lock: true,
            checkpoint_seconds: 300,
        }
    }
}

/// The SQLite connection, its interner and the schema, owned by the pipeline worker.
pub struct SqliteStore {
    conn: Connection,
    interner: Interner,
    /// Whether this store took the `database_lock` row and must release it on drop.
    owns_lock: bool,
    /// The worker's checkpoint cadence; `None` when `checkpoint_seconds` is `0`.
    checkpoint_interval: Option<Duration>,
}

impl Drop for SqliteStore {
    fn drop(&mut self) {
        if self.owns_lock {
            lock::release(&self.conn);
        }
    }
}

#[cfg(test)]
impl SqliteStore {
    fn row_counts(&self) -> Result<RowCounts, StoreError> {
        let count = |table: &str| -> Result<i64, StoreError> {
            Ok(self
                .conn
                .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                    row.get(0)
                })?)
        };
        Ok(RowCounts {
            users: count("users")?,
            materials: count("materials")?,
            worlds: count("worlds")?,
            blocks: count("block_logs")?,
            containers: count("container_logs")?,
            entities: count("entity_logs")?,
            messages: count("message_logs")?,
            items: count("item_logs")?,
            sessions: count("session_logs")?,
            usernames: count("username_log")?,
        })
    }
}

#[cfg(test)]
#[derive(Debug, Default, PartialEq, Eq)]
struct RowCounts {
    users: i64,
    materials: i64,
    worlds: i64,
    blocks: i64,
    containers: i64,
    entities: i64,
    messages: i64,
    items: i64,
    sessions: i64,
    usernames: i64,
}

#[cfg(test)]
fn block(user: &str, world: &str, pos: Position, old: &str, new: &str) -> LogEvent {
    let mut record = BlockRecord::new(user, world, pos, Action::BlockPlace);
    record.timestamp = 1_000;
    record.old_mat = Some(old.to_owned());
    record.new_mat = Some(new.to_owned());
    LogEvent::Block(record)
}
