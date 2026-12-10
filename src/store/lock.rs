//! The cross-process lock row: one row in `database_lock` held by the process that opened the
//! file.
//!
//! SQLite keeps the *file* consistent between two writers, so the file alone cannot prevent two
//! servers from corrupting the log: the interning tables are loaded into memory per process, so
//! each process hands out its own ids for the same names. The row turns that from corruption into
//! a refusal that names the other process.
//!
//! The row is not part of [`super::schema::SCHEMA`]: migration 1 predates it and must never change,
//! so it is created here instead.

use std::collections::HashSet;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, OptionalExtension, params};

use super::{SqliteStore, StoreError};

/// The lock row. `id = 1` makes SQLite itself refuse a second row.
const LOCK_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS database_lock (
    id        INTEGER PRIMARY KEY CHECK (id = 1),
    pid       INTEGER NOT NULL,
    host      TEXT    NOT NULL,
    started   INTEGER NOT NULL,
    heartbeat INTEGER NOT NULL
)";

/// A heartbeat older than this many seconds may be stolen.
const STALE_SECONDS: i64 = 120;

/// How often the worker refreshes the heartbeat, so an idle but live server keeps its row.
const HEARTBEAT_SECONDS: u64 = 30;

/// Who holds the row right now.
struct Holder {
    pid: u32,
    host: String,
    heartbeat: i64,
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .unwrap_or(0)
}

/// This machine's name. One value per process, so a row written by us always compares equal.
pub(super) fn host() -> &'static str {
    static HOST: OnceLock<String> = OnceLock::new();
    HOST.get_or_init(|| {
        std::env::var("HOSTNAME")
            .or_else(|_| std::env::var("COMPUTERNAME"))
            .unwrap_or_else(|_| "unknown".to_owned())
    })
}

fn holder(conn: &Connection) -> Result<Option<Holder>, StoreError> {
    Ok(conn
        .query_row(
            "SELECT pid, host, heartbeat FROM database_lock WHERE id = 1",
            [],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?, row.get(2)?)),
        )
        .optional()?
        .map(|(pid, host, heartbeat)| Holder {
            pid: u32::try_from(pid).unwrap_or(u32::MAX),
            host,
            heartbeat,
        }))
}

/// Take the row, replacing whatever is there. Used for a fresh table and for a steal.
fn take(conn: &Connection) -> Result<(), StoreError> {
    let sql = "INSERT INTO database_lock (id, pid, host, started, heartbeat) \
               VALUES (1, ?1, ?2, ?3, ?3) \
               ON CONFLICT(id) DO UPDATE SET \
                   pid = excluded.pid, host = excluded.host, \
                   started = excluded.started, heartbeat = excluded.heartbeat";
    match conn.execute(sql, params![i64::from(std::process::id()), host(), now()]) {
        Ok(_) => Ok(()),
        Err(error) if busy(&error) => Err(StoreError::Busy(error.to_string())),
        Err(error) => Err(StoreError::Sqlite(error)),
    }
}

fn refresh(conn: &Connection) -> Result<(), StoreError> {
    conn.execute(
        "UPDATE database_lock SET heartbeat = ?1 WHERE id = 1 AND pid = ?2 AND host = ?3",
        params![now(), i64::from(std::process::id()), host()],
    )?;
    Ok(())
}

fn busy(error: &rusqlite::Error) -> bool {
    matches!(
        error,
        rusqlite::Error::SqliteFailure(code, _) if code.code == rusqlite::ErrorCode::DatabaseBusy
    )
}

/// Whether a live-looking row can be taken over.
///
/// Another machine is only visible through its heartbeat. On this machine a pid probe decides,
/// but only together with an old heartbeat: an alive process that has not refreshed yet keeps the
/// row, and a dead pid with a fresh heartbeat is given the grace period too.
fn may_steal(held: &Holder) -> bool {
    let age = now().saturating_sub(held.heartbeat);
    if held.host != host() {
        return age > STALE_SECONDS;
    }
    !process_alive(held.pid) && age > STALE_SECONDS
}

fn process_alive(pid: u32) -> bool {
    #[cfg(target_os = "linux")]
    {
        std::path::Path::new(&format!("/proc/{pid}")).exists()
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = pid;
        true
    }
}

/// Take the row for this process, refresh it if we already hold it, or refuse with the holder.
///
/// "Ours" needs one more check than pid and host: two stores in one process share both, yet they
/// intern names independently exactly like two processes do, so the second must be refused. The
/// process therefore remembers the database files it currently holds; a matching row whose file is
/// in that set belongs to another store, while a matching row that is not is a leftover from an
/// open that never released (a panic) and is refreshed in place.
pub(super) fn acquire(conn: &Connection) -> Result<(), StoreError> {
    conn.execute_batch(LOCK_SCHEMA)?;
    let key = database_key(conn);
    let Some(held) = holder(conn)? else {
        take(conn)?;
        remember(key);
        return Ok(());
    };
    if held.pid == std::process::id() && held.host == host() {
        if key.as_ref().is_some_and(|key| holds(key)) {
            return Err(StoreError::Locked {
                pid: held.pid,
                host: held.host,
            });
        }
        refresh(conn)?;
        remember(key);
        return Ok(());
    }
    if may_steal(&held) {
        take(conn)?;
        remember(key);
        return Ok(());
    }
    Err(StoreError::Locked {
        pid: held.pid,
        host: held.host,
    })
}

/// The absolute path of the `main` database, used as the process-local ownership key.
fn database_key(conn: &Connection) -> Option<String> {
    let mut statement = conn.prepare("PRAGMA database_list").ok()?;
    let mut rows = statement.query([]).ok()?;
    while let Ok(Some(row)) = rows.next() {
        let name: String = row.get(1).ok()?;
        if name != "main" {
            continue;
        }
        let file: String = row.get(2).ok()?;
        if file.is_empty() {
            return None;
        }
        return Some(
            std::fs::canonicalize(&file)
                .map(|path| path.display().to_string())
                .unwrap_or(file),
        );
    }
    None
}

fn held_files() -> &'static Mutex<HashSet<String>> {
    static HELD: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    HELD.get_or_init(|| Mutex::new(HashSet::new()))
}

fn holds(key: &str) -> bool {
    held_files()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .contains(key)
}

fn remember(key: Option<String>) {
    if let Some(key) = key {
        held_files()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(key);
    }
}

fn forget(key: Option<String>) {
    if let Some(key) = key {
        held_files()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&key);
    }
}

/// Delete the row when this process holds it. Called from [`SqliteStore`]'s `Drop`.
pub(super) fn release(conn: &Connection) {
    let _ = conn.execute(
        "DELETE FROM database_lock WHERE id = 1 AND pid = ?1 AND host = ?2",
        params![i64::from(std::process::id()), host()],
    );
    forget(database_key(conn));
}

/// Move the heartbeat forward when this process holds the row; nothing otherwise.
pub(super) fn heartbeat(conn: &Connection) {
    let _ = refresh(conn);
}

impl SqliteStore {
    /// Refresh the lock row if this store owns it. A no-op otherwise, so the worker can call it
    /// unconditionally on its timer.
    pub fn heartbeat(&self) {
        if self.owns_lock {
            heartbeat(&self.conn);
        }
    }

    /// How often the worker must call [`Self::heartbeat`]; `None` when this store owns no row.
    pub fn heartbeat_interval(&self) -> Option<Duration> {
        self.owns_lock
            .then_some(Duration::from_secs(HEARTBEAT_SECONDS))
    }
}
