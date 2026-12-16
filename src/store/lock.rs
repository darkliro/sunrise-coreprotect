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

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, OptionalExtension, params};

use super::{SqliteStore, StoreError};

/// The lock row. `id = 1` makes SQLite itself refuse a second row. `token` fences writes against
/// a lock that was stolen after acquisition.
const LOCK_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS database_lock (
    id        INTEGER PRIMARY KEY CHECK (id = 1),
    pid       INTEGER NOT NULL,
    host      TEXT    NOT NULL,
    started   INTEGER NOT NULL,
    heartbeat INTEGER NOT NULL,
    token     TEXT    NOT NULL DEFAULT ''
)";

/// A heartbeat older than this many seconds may be stolen.
const STALE_SECONDS: i64 = 120;

/// How often the worker refreshes the heartbeat, so an idle but live server keeps its row.
const HEARTBEAT_SECONDS: u64 = 30;

/// Who holds the row right now.
struct Holder {
    pid: u32,
    host: String,
    started: i64,
    heartbeat: i64,
    token: String,
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .unwrap_or(0)
}

fn new_token() -> String {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let sequence = NEXT.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos())
        .unwrap_or(0);
    format!("{}-{}-{}-{}", host(), std::process::id(), nanos, sequence)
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
            "SELECT pid, host, started, heartbeat, token FROM database_lock WHERE id = 1",
            [],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, String>(4)?,
                ))
            },
        )
        .optional()?
        .map(|(pid, host, started, heartbeat, token)| Holder {
            pid: u32::try_from(pid).unwrap_or(u32::MAX),
            host,
            started,
            heartbeat,
            token,
        }))
}

fn ensure_schema(conn: &Connection) -> Result<(), StoreError> {
    conn.execute_batch(LOCK_SCHEMA)?;
    if !column_exists(conn, "database_lock", "token")? {
        conn.execute_batch("ALTER TABLE database_lock ADD COLUMN token TEXT NOT NULL DEFAULT ''")?;
    }
    Ok(())
}

fn column_exists(conn: &Connection, table: &str, column: &str) -> Result<bool, StoreError> {
    let mut statement = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        let name: String = row.get(1)?;
        if name == column {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Take a fresh row. Used when no holder exists.
fn take_fresh(conn: &Connection, token: &str) -> Result<(), StoreError> {
    let sql = "INSERT INTO database_lock (id, pid, host, started, heartbeat, token) \
               VALUES (1, ?1, ?2, ?3, ?3, ?4)";
    match conn.execute(
        sql,
        params![i64::from(std::process::id()), host(), now(), token],
    ) {
        Ok(_) => Ok(()),
        Err(error) if busy(&error) => Err(StoreError::Busy(error.to_string())),
        Err(error) => Err(StoreError::Sqlite(error)),
    }
}

/// Replace the exact stale row we inspected; fails cleanly if another process got there first.
fn steal(conn: &Connection, held: &Holder, token: &str) -> Result<bool, StoreError> {
    let changed = conn.execute(
        "UPDATE database_lock SET pid = ?1, host = ?2, started = ?3, heartbeat = ?3, token = ?4 \
         WHERE id = 1 AND pid = ?5 AND host = ?6 AND started = ?7 AND heartbeat = ?8 \
           AND token = ?9",
        params![
            i64::from(std::process::id()),
            host(),
            now(),
            token,
            i64::from(held.pid),
            held.host,
            held.started,
            held.heartbeat,
            held.token,
        ],
    )?;
    Ok(changed == 1)
}

/// Adopt a leftover row owned by this process (for example after a panic) with a fresh token.
fn adopt(conn: &Connection, held: &Holder, token: &str) -> Result<bool, StoreError> {
    let changed = conn.execute(
        "UPDATE database_lock SET heartbeat = ?1, token = ?2 \
         WHERE id = 1 AND pid = ?3 AND host = ?4 AND started = ?5 AND heartbeat = ?6 \
           AND token = ?7",
        params![
            now(),
            token,
            i64::from(std::process::id()),
            host(),
            held.started,
            held.heartbeat,
            held.token,
        ],
    )?;
    Ok(changed == 1)
}

fn refresh_token(conn: &Connection, token: &str) -> Result<usize, StoreError> {
    Ok(conn.execute(
        "UPDATE database_lock SET heartbeat = ?1 \
         WHERE id = 1 AND pid = ?2 AND host = ?3 AND token = ?4",
        params![now(), i64::from(std::process::id()), host(), token],
    )?)
}

fn busy(error: &rusqlite::Error) -> bool {
    matches!(
        error,
        rusqlite::Error::SqliteFailure(code, _) if code.code == rusqlite::ErrorCode::DatabaseBusy
    )
}

/// Whether a live-looking row can be taken over.
///
/// Another machine is only visible through its heartbeat. On this machine a dead pid is reclaimed
/// immediately; otherwise the heartbeat must be old enough to expire.
fn may_steal(held: &Holder) -> bool {
    let age = now().saturating_sub(held.heartbeat);
    if held.host != host() {
        return age > STALE_SECONDS;
    }
    #[cfg(target_os = "linux")]
    {
        !process_alive(held.pid) || age >= STALE_SECONDS
    }
    #[cfg(not(target_os = "linux"))]
    {
        age > STALE_SECONDS
    }
}

#[cfg(target_os = "linux")]
fn process_alive(pid: u32) -> bool {
    let proc_path = format!("/proc/{pid}");
    let proc_dir = std::path::Path::new(&proc_path);
    if !proc_dir.exists() {
        return false;
    }
    match std::fs::read_to_string(proc_dir.join("stat")) {
        Ok(stat) => !matches!(
            stat.rfind(')')
                .and_then(|end| stat[end + 1..].trim_start().chars().next()),
            Some('Z') | Some('X')
        ),
        Err(_) => proc_dir.exists(),
    }
}

#[cfg(not(target_os = "linux"))]
fn process_alive(pid: u32) -> bool {
    let _ = pid;
    true
}

/// Take the row for this process, refresh it if we already hold it, or refuse with the holder.
///
/// "Ours" needs one more check than pid and host: two stores in one process share both, yet they
/// intern names independently exactly like two processes do, so the second must be refused. The
/// process therefore remembers the database files it currently holds; a matching row whose file is
/// in that set belongs to another store, while a matching row that is not is a leftover from an
/// open that never released (a panic) and is refreshed in place.
pub(super) fn acquire(conn: &Connection) -> Result<(), StoreError> {
    ensure_schema(conn)?;
    let key = database_key(conn);
    let token = new_token();
    let Some(held) = holder(conn)? else {
        take_fresh(conn, &token)?;
        remember(key, &token);
        return Ok(());
    };
    if held.pid == std::process::id() && held.host == host() {
        if key.as_ref().is_some_and(|key| holds(key)) {
            return Err(StoreError::Locked {
                pid: held.pid,
                host: held.host,
            });
        }
        if adopt(conn, &held, &token)? {
            remember(key, &token);
            return Ok(());
        }
        let current = holder(conn)?.unwrap_or(held);
        return Err(StoreError::Locked {
            pid: current.pid,
            host: current.host,
        });
    }
    if may_steal(&held) {
        if steal(conn, &held, &token)? {
            remember(key, &token);
            return Ok(());
        }
        let current = holder(conn)?.unwrap_or(held);
        return Err(StoreError::Locked {
            pid: current.pid,
            host: current.host,
        });
    }
    Err(StoreError::Locked {
        pid: held.pid,
        host: held.host,
    })
}

/// Verify this store still owns the exact lock row it acquired before a write.
pub(super) fn verify(conn: &Connection) -> Result<(), StoreError> {
    let key = held_key(conn);
    let Some(token) = token_for(&key) else {
        return Err(StoreError::Corrupt("database lock token is missing"));
    };
    match holder(conn)? {
        Some(held)
            if held.pid == std::process::id() && held.host == host() && held.token == token =>
        {
            Ok(())
        }
        Some(held) => Err(StoreError::Locked {
            pid: held.pid,
            host: held.host,
        }),
        None => Err(StoreError::Corrupt("database lock row is missing")),
    }
}

/// The absolute path of the `main` database, used as the process-local ownership key.
pub(super) fn database_path(conn: &Connection) -> Option<String> {
    database_key(conn)
}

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

fn held_key(conn: &Connection) -> String {
    database_key(conn).unwrap_or_else(|| "memory".to_owned())
}

fn held_files() -> &'static Mutex<HashMap<String, String>> {
    static HELD: OnceLock<Mutex<HashMap<String, String>>> = OnceLock::new();
    HELD.get_or_init(|| Mutex::new(HashMap::new()))
}

fn holds(key: &str) -> bool {
    held_files()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .contains_key(key)
}

fn token_for(key: &str) -> Option<String> {
    held_files()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(key)
        .cloned()
}

fn remember(key: Option<String>, token: &str) {
    let key = key.unwrap_or_else(|| "memory".to_owned());
    held_files()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(key, token.to_owned());
}

fn forget(key: Option<String>) {
    let key = key.unwrap_or_else(|| "memory".to_owned());
    held_files()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(&key);
}

/// Delete the row when this process holds it. Called from [`SqliteStore`]'s `Drop`.
pub(super) fn release(conn: &Connection) {
    let key = database_key(conn);
    if let Some(token) = token_for(&key.clone().unwrap_or_else(|| "memory".to_owned())) {
        let _ = conn.execute(
            "DELETE FROM database_lock \
             WHERE id = 1 AND pid = ?1 AND host = ?2 AND token = ?3",
            params![i64::from(std::process::id()), host(), token],
        );
    }
    forget(key);
}

/// Move the heartbeat forward when this process holds the row; nothing otherwise.
pub(super) fn heartbeat(conn: &Connection) {
    let key = held_key(conn);
    if let Some(token) = token_for(&key) {
        let _ = refresh_token(conn, &token);
    }
}

impl SqliteStore {
    /// Refresh the lock row if this store owns it. A no-op otherwise, so the worker can call it
    /// unconditionally on its timer.
    pub fn heartbeat(&self) {
        if self.owns_lock {
            heartbeat(&self.conn);
        }
    }

    /// Verify this store still holds the lock row it acquired before a write.
    pub(super) fn verify_lock(&self) -> Result<(), StoreError> {
        if self.owns_lock {
            verify(&self.conn)?;
        }
        Ok(())
    }

    /// How often the worker must call [`Self::heartbeat`]; `None` when this store owns no row.
    pub fn heartbeat_interval(&self) -> Option<Duration> {
        self.owns_lock
            .then_some(Duration::from_secs(HEARTBEAT_SECONDS))
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    #[test]
    fn a_fresh_lock_from_a_dead_pid_on_this_host_is_reclaimed_immediately() {
        let dir = std::env::temp_dir().join(format!(
            "sunrise-lock-test-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|elapsed| elapsed.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("logs.db");
        let conn = Connection::open(&path).unwrap();
        ensure_schema(&conn).unwrap();
        let fresh = now();
        conn.execute(
            "INSERT INTO database_lock (id, pid, host, started, heartbeat, token) \
             VALUES (1, 999999999, ?1, ?2, ?2, 'dead-holder')",
            params![host(), fresh],
        )
        .unwrap();

        acquire(&conn).unwrap();

        let pid: i64 = conn
            .query_row("SELECT pid FROM database_lock WHERE id = 1", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(pid, i64::from(std::process::id()));
        release(&conn);
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn an_alive_pid_lock_is_reclaimed_only_after_stale_seconds() {
        let dir = std::env::temp_dir().join(format!(
            "sunrise-lock-live-test-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|elapsed| elapsed.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("logs.db");
        let conn = Connection::open(&path).unwrap();
        ensure_schema(&conn).unwrap();
        let alive_pid = 1;
        let fresh = now();
        conn.execute(
            "INSERT INTO database_lock (id, pid, host, started, heartbeat, token) \
             VALUES (1, ?1, ?2, ?3, ?3, 'alive-fresh')",
            params![alive_pid, host(), fresh],
        )
        .unwrap();

        assert!(matches!(acquire(&conn), Err(StoreError::Locked { .. })));

        let stale = now() - STALE_SECONDS - 10;
        conn.execute(
            "UPDATE database_lock SET heartbeat = ?1 WHERE id = 1",
            params![stale],
        )
        .unwrap();

        acquire(&conn).unwrap();
        let pid: i64 = conn
            .query_row("SELECT pid FROM database_lock WHERE id = 1", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(pid, i64::from(std::process::id()));
        release(&conn);
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }
}
