//! Version stamping and the ordered schema migrations.
//!
//! The file carries one `schema_version` row with the version this binary writes. A file written
//! before versioning (our tables, no version table) is the only kind that existed when migration 1
//! shipped, so it adopts v1 by running every later migration: migration 1 is `SCHEMA`, whose every
//! statement is `CREATE ... IF NOT EXISTS`, and the newer entries only add tables or indices.
//!
//! A file from a newer build is refused, never opened read-only, and a Java CoreProtect file is
//! refused before any of our DDL can land in it.

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior};

use super::StoreError;
use super::schema::{DURABILITY_COLUMNS, MIGRATIONS, SCHEMA_VERSION};

/// One row, written once by [`migrate`] and only updated by later migrations.
const VERSION_TABLE: &str = "CREATE TABLE IF NOT EXISTS schema_version (version INTEGER NOT NULL)";

/// Bring `conn`'s file to [`SCHEMA_VERSION`], returning the version it now reports.
///
/// The pending migrations and the version row commit in one `BEGIN IMMEDIATE` transaction, so a
/// failing migration leaves the previous schema and version in place and the previous binary can
/// still open the file.
pub(super) fn migrate(conn: &Connection) -> Result<i64, StoreError> {
    let has_version = table_exists(conn, "schema_version")?;
    let has_our_tables = table_exists(conn, "block_logs")?;
    if !has_our_tables && foreign_tables_exist(conn)? {
        return Err(StoreError::ForeignDatabase);
    }

    if has_version {
        let found: Option<i64> = conn
            .query_row("SELECT version FROM schema_version LIMIT 1", [], |row| {
                row.get(0)
            })
            .optional()?;
        if let Some(found) = found {
            if found > SCHEMA_VERSION {
                return Err(StoreError::NewerSchema {
                    found,
                    supported: SCHEMA_VERSION,
                });
            }
            if found == SCHEMA_VERSION {
                return Ok(found);
            }
            apply_pending(conn, found)?;
            return Ok(SCHEMA_VERSION);
        }
    }

    if has_our_tables {
        // Pre-version file: v1's tables are there, so start from 1 and create every later table.
        apply_pending(conn, 1)?;
        return Ok(SCHEMA_VERSION);
    }

    // A fresh file: create the version table and run every migration, in one transaction.
    let transaction = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    transaction.execute_batch(VERSION_TABLE)?;
    for (version, sql) in MIGRATIONS {
        apply_migration(&transaction, *version, sql)?;
    }
    stamp(&transaction, SCHEMA_VERSION)?;
    transaction.commit()?;
    Ok(SCHEMA_VERSION)
}

/// Apply every migration newer than `from` and move the version row along, in one transaction.
fn apply_pending(conn: &Connection, from: i64) -> Result<(), StoreError> {
    let transaction = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    transaction.execute_batch(VERSION_TABLE)?;
    for (version, sql) in MIGRATIONS {
        if *version <= from {
            continue;
        }
        apply_migration(&transaction, *version, sql)?;
        stamp(&transaction, *version)?;
    }
    // A pre-version file has no row yet; when nothing newer than `from` exists this still inserts
    // the current version instead of leaving the file unstamped.
    stamp(&transaction, SCHEMA_VERSION)?;
    transaction.commit()?;
    Ok(())
}

fn apply_migration(conn: &Connection, version: i64, sql: &str) -> Result<(), StoreError> {
    conn.execute_batch(sql)?;
    if version == 3 {
        for (table, column, alter) in DURABILITY_COLUMNS {
            if !column_exists(conn, table, column)? {
                conn.execute_batch(alter)?;
            }
        }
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

fn stamp(conn: &Connection, version: i64) -> Result<(), StoreError> {
    conn.execute("UPDATE schema_version SET version = ?1", [version])?;
    if conn.changes() == 0 {
        conn.execute(
            "INSERT INTO schema_version (version) VALUES (?1)",
            [version],
        )?;
    }
    Ok(())
}

fn table_exists(conn: &Connection, name: &str) -> Result<bool, StoreError> {
    Ok(conn
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1",
            [name],
            |_| Ok(()),
        )
        .optional()?
        .is_some())
}

/// The Java plugin's own tables; a file holding one of them is not ours.
fn foreign_tables_exist(conn: &Connection) -> Result<bool, StoreError> {
    Ok(table_exists(conn, "co_block")? || table_exists(conn, "co_session")?)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    use rusqlite::Connection;

    use super::super::{SqliteStore, StoreError, StoreOptions};
    use super::*;
    use crate::types::{Action, BlockRecord, LogEvent, Position};

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

    fn temp_dir() -> std::path::PathBuf {
        let unique = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "sunrise-coreprotect-migrate-{}-{unique}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn block(user: &str, pos: Position) -> LogEvent {
        let mut record = BlockRecord::new(user, "minecraft:overworld", pos, Action::BlockPlace);
        record.timestamp = 1_000;
        record.old_mat = Some("minecraft:air".to_owned());
        record.new_mat = Some("minecraft:stone".to_owned());
        LogEvent::Block(record)
    }

    fn table_names(store: &SqliteStore) -> Vec<String> {
        let mut statement = store
            .conn
            .prepare("SELECT name FROM sqlite_master WHERE type = 'table'")
            .unwrap();
        statement
            .query_map([], |row| row.get(0))
            .unwrap()
            .map(|name| name.unwrap())
            .collect()
    }

    /// Every CoreProtect 22.4 table and the table of ours that satisfies it. The five tables at
    /// the end are the ones migration 2 adds verbatim; the rest are interned or shared.
    const CORE_TABLES: [(&str, &str); 18] = [
        ("co_art_map", "art_map"),
        ("co_block", "block_logs"),
        ("co_blockdata_map", "blockdata_map"),
        ("co_chat", "message_logs"),
        ("co_command", "message_logs"),
        ("co_container", "container_logs"),
        ("co_database_lock", "database_lock"),
        ("co_entity", "entity_logs"),
        ("co_entity_map", "entity_map"),
        ("co_item", "item_logs"),
        ("co_material_map", "materials"),
        ("co_session", "session_logs"),
        ("co_sign", "sign"),
        ("co_skull", "skull"),
        ("co_user", "users"),
        ("co_username_log", "username_log"),
        ("co_version", "schema_version"),
        ("co_world", "worlds"),
    ];

    #[test]
    fn a_fresh_file_is_stamped_with_the_schema_version_and_every_table() {
        let dir = temp_dir();
        let store = SqliteStore::open(dir.join("logs.db")).unwrap();
        assert_eq!(store.schema_version().unwrap(), SCHEMA_VERSION);
        let tables = table_names(&store);
        for (upstream, ours) in CORE_TABLES {
            assert!(
                tables.iter().any(|table| table == ours),
                "missing {upstream} as {ours}"
            );
        }
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_v1_file_gains_the_parity_tables_when_opened() {
        let dir = temp_dir();
        let path = dir.join("logs.db");
        {
            let store = SqliteStore::open(&path).unwrap();
            let conn = &store.conn;
            for table in ["art_map", "blockdata_map", "entity_map", "sign", "skull"] {
                conn.execute_batch(&format!("DROP TABLE {table}")).unwrap();
            }
            conn.execute("UPDATE schema_version SET version = 1", [])
                .unwrap();
        }

        let store = SqliteStore::open(&path).unwrap();
        assert_eq!(store.schema_version().unwrap(), SCHEMA_VERSION);
        let tables = table_names(&store);
        for table in ["art_map", "blockdata_map", "entity_map", "sign", "skull"] {
            assert!(tables.iter().any(|name| name == table), "missing {table}");
        }
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn opening_the_same_file_twice_is_idempotent() {
        let dir = temp_dir();
        let path = dir.join("logs.db");
        let version = {
            let store = SqliteStore::open(&path).unwrap();
            store.schema_version().unwrap()
        };
        let store = SqliteStore::open(&path).unwrap();
        assert_eq!(store.schema_version().unwrap(), version);
        let rows: i64 = store
            .conn
            .query_row("SELECT COUNT(*) FROM schema_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(rows, 1, "one row, not one per open");
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_newer_schema_is_refused() {
        let dir = temp_dir();
        let path = dir.join("logs.db");
        drop(SqliteStore::open(&path).unwrap());
        let conn = Connection::open(&path).unwrap();
        conn.execute("UPDATE schema_version SET version = 999", [])
            .unwrap();
        drop(conn);

        match SqliteStore::open(&path).err() {
            Some(StoreError::NewerSchema { found, supported }) => {
                assert_eq!(found, 999);
                assert_eq!(supported, SCHEMA_VERSION);
            }
            other => panic!("expected NewerSchema, got {other:?}"),
        }
        let conn = Connection::open(&path).unwrap();
        let version: i64 = conn
            .query_row("SELECT version FROM schema_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, 999, "a refused open must not touch the file");
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_pre_version_file_adopts_v1_without_losing_rows() {
        let dir = temp_dir();
        let path = dir.join("logs.db");
        {
            let mut store = SqliteStore::open(&path).unwrap();
            store
                .insert_batch(&[block("Alice", Position::new(1, 64, 1))])
                .unwrap();
        }
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch("DROP TABLE schema_version").unwrap();
        drop(conn);

        let store = SqliteStore::open(&path).unwrap();
        assert_eq!(store.schema_version().unwrap(), SCHEMA_VERSION);
        let rows = store
            .block_at("minecraft:overworld", Position::new(1, 64, 1), 10, 0)
            .unwrap();
        assert_eq!(rows.len(), 1, "the old rows survived the adoption");
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_foreign_coreprotect_file_is_refused() {
        let dir = temp_dir();
        let path = dir.join("logs.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch("CREATE TABLE co_block (id INTEGER PRIMARY KEY)")
            .unwrap();
        drop(conn);

        assert!(matches!(
            SqliteStore::open(&path),
            Err(StoreError::ForeignDatabase)
        ));
        let conn = Connection::open(&path).unwrap();
        let ours: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'block_logs'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(ours, 0, "no DDL landed in a foreign file");
        drop(conn);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn disabling_wal_opens_a_rollback_journal_file() {
        let dir = temp_dir();
        let path = dir.join("logs.db");
        let store = SqliteStore::open_with(
            &path,
            StoreOptions {
                wal: false,
                ..StoreOptions::default()
            },
        )
        .unwrap();
        let mode = store.journal_mode().unwrap().to_ascii_lowercase();
        assert_ne!(mode, "wal", "the file was opened without WAL");
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_second_open_is_refused_until_the_first_store_drops() {
        let dir = temp_dir();
        let path = dir.join("logs.db");
        let first = SqliteStore::open(&path).unwrap();
        match SqliteStore::open(&path).err() {
            Some(StoreError::Locked { pid, host }) => {
                assert_eq!(pid, std::process::id());
                assert_eq!(host, super::super::lock::host());
            }
            other => panic!("expected Locked, got {other:?}"),
        }
        drop(first);
        let second = SqliteStore::open(&path).unwrap();
        drop(second);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_stale_lock_row_is_stolen() {
        let dir = temp_dir();
        let path = dir.join("logs.db");
        drop(SqliteStore::open(&path).unwrap());

        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|elapsed| elapsed.as_secs() as i64)
            .unwrap_or(0);
        let conn = Connection::open(&path).unwrap();
        conn.execute(
            "INSERT INTO database_lock (id, pid, host, started, heartbeat) \
             VALUES (1, 4000000000, ?1, ?2, ?2)",
            rusqlite::params![super::super::lock::host(), now - 1_000],
        )
        .unwrap();
        drop(conn);

        let store = SqliteStore::open(&path).unwrap();
        let conn = Connection::open(&path).unwrap();
        let pid: i64 = conn
            .query_row("SELECT pid FROM database_lock WHERE id = 1", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(pid, i64::from(std::process::id()), "we took the row over");
        drop(conn);
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }
}
