//! Opening the database, interning names and writing batches.

use std::fmt;
use std::path::Path;
use std::time::Duration;

use rusqlite::types::Value;
use rusqlite::{Connection, OptionalExtension, params, params_from_iter};

/// The result of `PRAGMA wal_checkpoint(TRUNCATE)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CheckpointResult {
    pub busy: bool,
    pub log_frames: i64,
    pub checkpointed_frames: i64,
}

use super::super::types::{
    Action, LogEvent, MaterialId, Position, RecordId, Timestamp, UserId, WorldId,
};
use super::{RollbackState, SqliteStore, StoreError, StoreOptions, lock, migrate};
use crate::intern::Interner;

enum Resolved {
    Block {
        timestamp: Timestamp,
        user: UserId,
        world: WorldId,
        pos: Position,
        action: Action,
        old_mat: Option<MaterialId>,
        old_nbt: Option<String>,
        new_mat: Option<MaterialId>,
        new_nbt: Option<String>,
    },
    Container {
        timestamp: Timestamp,
        user: UserId,
        world: WorldId,
        pos: Position,
        action: Action,
        material: MaterialId,
        amount: i64,
        item_nbt: Option<String>,
        slot: Option<i64>,
    },
    Entity {
        timestamp: Timestamp,
        user: UserId,
        world: WorldId,
        pos: Position,
        action: Action,
        entity_type: String,
        entity_nbt: Option<String>,
    },
    Message {
        timestamp: Timestamp,
        user: UserId,
        world: WorldId,
        pos: Position,
        action: Action,
        message: String,
    },
    Item {
        timestamp: Timestamp,
        user: UserId,
        world: WorldId,
        pos: Position,
        action: Action,
        material: MaterialId,
        amount: i64,
        item_nbt: Option<String>,
    },
    Session {
        timestamp: Timestamp,
        user: UserId,
        action: Action,
    },
    Username {
        timestamp: Timestamp,
        user: UserId,
        old_name: String,
        new_name: String,
    },
}

impl SqliteStore {
    /// Open `path` with [`StoreOptions::default`]: WAL, the lock row and a five-minute checkpoint.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        Self::open_with(path, StoreOptions::default())
    }

    /// Open `path`, stamp the schema version, switch the journal mode and take the lock row.
    pub fn open_with(path: impl AsRef<Path>, options: StoreOptions) -> Result<Self, StoreError> {
        let conn = Connection::open(path)?;
        Self::from_connection(conn, options)
    }

    /// An in-memory store for tests and for a server that runs without a world root. No journal
    /// switch and no lock row: the database does not outlive the process.
    pub fn open_in_memory() -> Result<Self, StoreError> {
        let conn = Connection::open_in_memory()?;
        Self::from_connection(
            conn,
            StoreOptions {
                wal: false,
                database_lock: false,
                checkpoint_seconds: 0,
            },
        )
    }

    fn from_connection(conn: Connection, options: StoreOptions) -> Result<Self, StoreError> {
        conn.busy_timeout(Duration::from_secs(5))?;
        // Migration first: it owns the transaction that stamps the version, and it works in either
        // journal mode (a fresh file is in `delete` until the switch below).
        migrate::migrate(&conn)?;
        if options.wal {
            let mode: String = conn.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
            if !mode.eq_ignore_ascii_case("wal") {
                return Err(StoreError::JournalMode(mode));
            }
        }
        conn.execute_batch(
            "PRAGMA synchronous = NORMAL; PRAGMA foreign_keys = ON; PRAGMA temp_store = MEMORY; PRAGMA journal_size_limit = 67108864;",
        )?;
        if options.database_lock {
            lock::acquire(&conn)?;
        }
        let store = Self {
            conn,
            interner: Interner::new(),
            owns_lock: options.database_lock,
            checkpoint_interval: (options.checkpoint_seconds > 0)
                .then_some(Duration::from_secs(u64::from(options.checkpoint_seconds))),
        };
        // On failure the store is dropped, which releases a lock it just took.
        store.load_interner()?;
        Ok(store)
    }

    /// Truncate the write-ahead log. The worker calls this on its maintenance timer, never the
    /// tick thread: it owns the connection.
    pub fn checkpoint(&self) -> Result<CheckpointResult, StoreError> {
        self.verify_lock()?;
        let (busy, log_frames, checkpointed_frames): (i64, i64, i64) =
            self.conn
                .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                })?;
        Ok(CheckpointResult {
            busy: busy != 0,
            log_frames,
            checkpointed_frames,
        })
    }

    /// How often the worker should call [`Self::checkpoint`]; `None` when disabled.
    pub fn checkpoint_interval(&self) -> Option<Duration> {
        self.checkpoint_interval
    }

    /// Compact the file after a purge: truncate the write-ahead log, then `VACUUM`.
    ///
    /// `/co purge #optimize` asks the worker for this once its delete transaction has committed.
    /// `VACUUM` rewrites the whole file, so it runs outside any transaction and only on demand.
    pub fn optimize(&self) -> Result<(), StoreError> {
        let checkpoint = self.checkpoint()?;
        if checkpoint.busy {
            return Err(StoreError::Busy(format!(
                "wal checkpoint blocked ({} of {} frames)",
                checkpoint.checkpointed_frames, checkpoint.log_frames
            )));
        }
        self.conn.execute_batch("VACUUM;")?;
        Ok(())
    }

    fn load_interner(&self) -> Result<(), StoreError> {
        let mut next = 1u64;
        {
            let mut statement = self.conn.prepare("SELECT id, name FROM users")?;
            let mut rows = statement.query([])?;
            while let Some(row) = rows.next()? {
                let raw: i64 = row.get(0)?;
                let id = u32::try_from(raw).map_err(|_| StoreError::Corrupt("users.id"))?;
                let name: String = row.get(1)?;
                self.interner.insert_user(id, name);
                next = next.max(u64::from(id) + 1);
            }
        }
        self.interner.set_user_next(next);

        let mut next = 1u64;
        {
            let mut statement = self.conn.prepare("SELECT id, name FROM materials")?;
            let mut rows = statement.query([])?;
            while let Some(row) = rows.next()? {
                let raw: i64 = row.get(0)?;
                let id = u16::try_from(raw).map_err(|_| StoreError::Corrupt("materials.id"))?;
                let name: String = row.get(1)?;
                self.interner.insert_material(id, name);
                next = next.max(u64::from(id) + 1);
            }
        }
        self.interner.set_material_next(next);

        let mut next = 1u64;
        {
            let mut statement = self.conn.prepare("SELECT id, name FROM worlds")?;
            let mut rows = statement.query([])?;
            while let Some(row) = rows.next()? {
                let raw: i64 = row.get(0)?;
                let id = u8::try_from(raw).map_err(|_| StoreError::Corrupt("worlds.id"))?;
                let name: String = row.get(1)?;
                self.interner.insert_world(id, name);
                next = next.max(u64::from(id) + 1);
            }
        }
        self.interner.set_world_next(next);
        Ok(())
    }

    pub(super) fn user_id(&self, name: &str) -> Result<UserId, StoreError> {
        if let Some(id) = self.interner.user(name) {
            return Ok(id);
        }
        let id = self.insert_lookup("users", name, u32::MAX as i64, "user")?;
        let id = u32::try_from(id).map_err(|_| StoreError::Corrupt("users.id"))?;
        self.interner.insert_user(id, name.to_owned());
        self.interner.set_user_next(u64::from(id) + 1);
        Ok(id)
    }

    fn material_id(&self, name: Option<&str>) -> Result<Option<MaterialId>, StoreError> {
        let Some(name) = name else {
            return Ok(None);
        };
        if let Some(id) = self.interner.material(name) {
            return Ok(Some(id));
        }
        let id = self.insert_lookup("materials", name, u16::MAX as i64, "material")?;
        let id = u16::try_from(id).map_err(|_| StoreError::Corrupt("materials.id"))?;
        self.interner.insert_material(id, name.to_owned());
        self.interner.set_material_next(u64::from(id) + 1);
        Ok(Some(id))
    }

    fn world_id(&self, name: &str) -> Result<WorldId, StoreError> {
        if let Some(id) = self.interner.world(name) {
            return Ok(id);
        }
        let id = self.insert_lookup("worlds", name, u8::MAX as i64, "world")?;
        let id = u8::try_from(id).map_err(|_| StoreError::Corrupt("worlds.id"))?;
        self.interner.insert_world(id, name.to_owned());
        self.interner.set_world_next(u64::from(id) + 1);
        Ok(id)
    }

    /// The persisted UUID for `world_name`, if one has been recorded.
    pub fn world_uuid(&self, world_name: &str) -> Result<Option<String>, StoreError> {
        Ok(self
            .conn
            .query_row(
                "SELECT world_uuid FROM worlds WHERE name = ?1",
                [world_name],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()?
            .flatten())
    }

    /// Persist `uuid` for `world_name`, or verify it matches a UUID already recorded there.
    pub fn record_or_verify_world_uuid(
        &self,
        world_name: &str,
        uuid: impl fmt::Display,
    ) -> Result<(), StoreError> {
        self.verify_lock()?;
        let expected = uuid.to_string();
        let world = self.world_id(world_name)?;
        let world_id = i64::from(world);
        let existing: Option<String> = self.conn.query_row(
            "SELECT world_uuid FROM worlds WHERE id = ?1",
            [world_id],
            |row| row.get(0),
        )?;
        match existing {
            Some(actual) if actual == expected => Ok(()),
            Some(_) => Err(StoreError::Corrupt("world uuid mismatch")),
            None => {
                let changed = self.conn.execute(
                    "UPDATE worlds SET world_uuid = ?1 WHERE id = ?2 AND world_uuid IS NULL",
                    params![expected, world_id],
                )?;
                if changed == 1 {
                    return Ok(());
                }
                let actual: Option<String> = self.conn.query_row(
                    "SELECT world_uuid FROM worlds WHERE id = ?1",
                    [world_id],
                    |row| row.get(0),
                )?;
                if actual.as_deref() == Some(expected.as_str()) {
                    Ok(())
                } else {
                    Err(StoreError::Corrupt("world uuid mismatch"))
                }
            }
        }
    }

    /// Persist the slot of one container row.
    pub fn set_container_slot(&self, id: RecordId, slot: Option<i64>) -> Result<usize, StoreError> {
        self.verify_lock()?;
        Ok(self.conn.execute(
            "UPDATE container_logs SET slot = ?1 WHERE id = ?2",
            params![slot, id],
        )?)
    }

    /// Insert `name` into a lookup table and return the id it holds. The in-memory interner is
    /// updated by the caller only after this succeeds, so a failed write cannot leave a name
    /// mapped to an id SQLite never stored.
    fn insert_lookup(
        &self,
        table: &'static str,
        name: &str,
        max: i64,
        kind: &'static str,
    ) -> Result<i64, StoreError> {
        let next: i64 = self.conn.query_row(
            &format!("SELECT COALESCE(MAX(id), 0) + 1 FROM {table}"),
            [],
            |row| row.get(0),
        )?;
        if next > max {
            return Err(StoreError::InternExhausted(kind));
        }
        self.conn.execute(
            &format!("INSERT OR IGNORE INTO {table} (id, name) VALUES (?1, ?2)"),
            params![next, name],
        )?;
        // `OR IGNORE` may have matched an existing name (for example a row written by a previous
        // attempt that failed after the insert), so read back the id that actually won.
        self.conn
            .query_row(
                &format!("SELECT id FROM {table} WHERE name = ?1"),
                [name],
                |row| row.get(0),
            )
            .map_err(|error| match error {
                rusqlite::Error::QueryReturnedNoRows => StoreError::Corrupt("lookup name"),
                error => StoreError::from(error),
            })
    }

    fn resolve(&self, event: &LogEvent) -> Result<Resolved, StoreError> {
        match event {
            LogEvent::Block(record) => Ok(Resolved::Block {
                timestamp: record.timestamp,
                user: self.user_id(&record.user)?,
                world: self.world_id(&record.world)?,
                pos: record.pos,
                action: record.action,
                old_mat: self.material_id(record.old_mat.as_deref())?,
                old_nbt: record.old_nbt.clone(),
                new_mat: self.material_id(record.new_mat.as_deref())?,
                new_nbt: record.new_nbt.clone(),
            }),
            LogEvent::Container(record) => Ok(Resolved::Container {
                timestamp: record.timestamp,
                user: self.user_id(&record.user)?,
                world: self.world_id(&record.world)?,
                pos: record.pos,
                action: record.action,
                material: self
                    .material_id(Some(&record.material))?
                    .ok_or(StoreError::Corrupt("a container row without a material"))?,
                amount: record.amount,
                item_nbt: record.item_nbt.clone(),
                slot: record.slot.map(i64::from),
            }),
            LogEvent::Entity(record) => Ok(Resolved::Entity {
                timestamp: record.timestamp,
                user: self.user_id(&record.user)?,
                world: self.world_id(&record.world)?,
                pos: record.pos,
                action: record.action,
                entity_type: record.entity_type.clone(),
                entity_nbt: record.entity_nbt.clone(),
            }),
            LogEvent::Message(record) => Ok(Resolved::Message {
                timestamp: record.timestamp,
                user: self.user_id(&record.user)?,
                world: self.world_id(&record.world)?,
                pos: record.pos,
                action: record.action,
                message: record.message.clone(),
            }),
            LogEvent::Item(record) => Ok(Resolved::Item {
                timestamp: record.timestamp,
                user: self.user_id(&record.user)?,
                world: self.world_id(&record.world)?,
                pos: record.pos,
                action: record.action,
                material: self
                    .material_id(Some(&record.material))?
                    .ok_or(StoreError::Corrupt("an item row without a material"))?,
                amount: record.amount,
                item_nbt: record.item_nbt.clone(),
            }),
            LogEvent::Session(record) => Ok(Resolved::Session {
                timestamp: record.timestamp,
                user: self.user_id(&record.user)?,
                action: record.action,
            }),
            LogEvent::Username(record) => Ok(Resolved::Username {
                timestamp: record.timestamp,
                user: self.user_id(&record.user)?,
                old_name: record.old_name.clone(),
                new_name: record.new_name.clone(),
            }),
        }
    }

    /// Intern the batch and write it in one transaction. Returns the number of rows written.
    pub fn insert_batch(&mut self, events: &[LogEvent]) -> Result<usize, StoreError> {
        if events.is_empty() {
            return Ok(0);
        }
        self.verify_lock()?;
        let resolved: Vec<Resolved> = events
            .iter()
            .map(|event| self.resolve(event))
            .collect::<Result<Vec<_>, _>>()?;
        let tx = self.conn.transaction()?;
        {
            let mut blocks = tx.prepare_cached(
                "INSERT INTO block_logs \
                 (timestamp, user_id, world_id, x, y, z, action, old_mat, old_nbt, new_mat, new_nbt) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            )?;
            let mut containers = tx.prepare_cached(
                "INSERT INTO container_logs \
                 (timestamp, user_id, world_id, x, y, z, action, material_id, amount, item_nbt, slot) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            )?;
            let mut entities = tx.prepare_cached(
                "INSERT INTO entity_logs \
                 (timestamp, user_id, world_id, x, y, z, action, entity_type, entity_nbt) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            )?;
            let mut messages = tx.prepare_cached(
                "INSERT INTO message_logs \
                 (timestamp, user_id, world_id, x, y, z, action, message) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            )?;
            let mut items = tx.prepare_cached(
                "INSERT INTO item_logs \
                 (timestamp, user_id, world_id, x, y, z, action, material_id, amount, item_nbt) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            )?;
            let mut sessions = tx.prepare_cached(
                "INSERT INTO session_logs (timestamp, user_id, action) VALUES (?1, ?2, ?3)",
            )?;
            let mut usernames = tx.prepare_cached(
                "INSERT INTO username_log (timestamp, user_id, old_name, new_name) \
                 VALUES (?1, ?2, ?3, ?4)",
            )?;
            for event in &resolved {
                match event {
                    Resolved::Block {
                        timestamp,
                        user,
                        world,
                        pos,
                        action,
                        old_mat,
                        old_nbt,
                        new_mat,
                        new_nbt,
                    } => {
                        blocks.execute(params![
                            timestamp,
                            i64::from(*user),
                            i64::from(*world),
                            pos.x,
                            pos.y,
                            pos.z,
                            i64::from(action.code()),
                            old_mat.map(i64::from),
                            old_nbt.as_deref(),
                            new_mat.map(i64::from),
                            new_nbt.as_deref(),
                        ])?;
                    }
                    Resolved::Container {
                        timestamp,
                        user,
                        world,
                        pos,
                        action,
                        material,
                        amount,
                        item_nbt,
                        slot,
                    } => {
                        containers.execute(params![
                            timestamp,
                            i64::from(*user),
                            i64::from(*world),
                            pos.x,
                            pos.y,
                            pos.z,
                            i64::from(action.code()),
                            i64::from(*material),
                            amount,
                            item_nbt.as_deref(),
                            *slot,
                        ])?;
                    }
                    Resolved::Entity {
                        timestamp,
                        user,
                        world,
                        pos,
                        action,
                        entity_type,
                        entity_nbt,
                    } => {
                        entities.execute(params![
                            timestamp,
                            i64::from(*user),
                            i64::from(*world),
                            pos.x,
                            pos.y,
                            pos.z,
                            i64::from(action.code()),
                            entity_type.as_str(),
                            entity_nbt.as_deref(),
                        ])?;
                    }
                    Resolved::Message {
                        timestamp,
                        user,
                        world,
                        pos,
                        action,
                        message,
                    } => {
                        messages.execute(params![
                            timestamp,
                            i64::from(*user),
                            i64::from(*world),
                            pos.x,
                            pos.y,
                            pos.z,
                            i64::from(action.code()),
                            message.as_str(),
                        ])?;
                    }
                    Resolved::Item {
                        timestamp,
                        user,
                        world,
                        pos,
                        action,
                        material,
                        amount,
                        item_nbt,
                    } => {
                        items.execute(params![
                            timestamp,
                            i64::from(*user),
                            i64::from(*world),
                            pos.x,
                            pos.y,
                            pos.z,
                            i64::from(action.code()),
                            i64::from(*material),
                            amount,
                            item_nbt.as_deref(),
                        ])?;
                    }
                    Resolved::Session {
                        timestamp,
                        user,
                        action,
                    } => {
                        sessions.execute(params![
                            timestamp,
                            i64::from(*user),
                            i64::from(action.code()),
                        ])?;
                    }
                    Resolved::Username {
                        timestamp,
                        user,
                        old_name,
                        new_name,
                    } => {
                        usernames.execute(params![
                            timestamp,
                            i64::from(*user),
                            old_name.as_str(),
                            new_name.as_str(),
                        ])?;
                    }
                }
            }
        }
        tx.commit()?;
        Ok(resolved.len())
    }

    /// Set the `rolled_back` flag of `ids` in every log table that carries one. Returns the rows
    /// changed. `true` writes [`RollbackState::RolledBack`], `false` writes
    /// [`RollbackState::Live`]; use [`Self::set_rollback_state`] for a restore.
    pub fn mark_rolled_back(
        &self,
        ids: &[RecordId],
        rolled_back: bool,
    ) -> Result<usize, StoreError> {
        let state = if rolled_back {
            RollbackState::RolledBack
        } else {
            RollbackState::Live
        };
        self.set_rollback_state(ids, state)
    }

    /// Write `state` into the `rolled_back` column of `ids`, on the live rows themselves.
    ///
    /// The column is the undo switch: a move writes `1`, a restore `2`, and an undo flips the ids
    /// back to `0`. Every log table that carries the column is updated, so an id that belongs to
    /// another table simply matches nothing.
    pub fn set_rollback_state(
        &self,
        ids: &[RecordId],
        state: RollbackState,
    ) -> Result<usize, StoreError> {
        if ids.is_empty() {
            return Ok(0);
        }
        self.verify_lock()?;
        let mut values = Vec::with_capacity(ids.len() + 1);
        values.push(Value::Integer(state.code()));
        values.extend(ids.iter().copied().map(Value::Integer));
        let placeholders = vec!["?"; ids.len()].join(", ");
        let tx = self.conn.unchecked_transaction()?;
        let mut changed = 0;
        for table in [
            "block_logs",
            "container_logs",
            "entity_logs",
            "message_logs",
            "item_logs",
            "session_logs",
        ] {
            let sql = format!("UPDATE {table} SET rolled_back = ? WHERE id IN ({placeholders})");
            changed += tx.execute(&sql, params_from_iter(values.iter()))?;
        }
        tx.commit()?;
        Ok(changed)
    }

    /// Delete every row older than `before` from every log table, its mirror and the moves.
    /// Returns the rows removed.
    pub fn purge_before(&mut self, before: Timestamp) -> Result<usize, StoreError> {
        self.verify_lock()?;
        let tx = self.conn.transaction()?;
        let mut removed = 0;
        for table in [
            "block_logs",
            "container_logs",
            "entity_logs",
            "message_logs",
            "item_logs",
            "session_logs",
            "username_log",
        ] {
            removed += tx.execute(
                &format!("DELETE FROM {table} WHERE timestamp < ?1"),
                params![before],
            )?;
        }
        for table in [
            "block_rolled_back",
            "container_rolled_back",
            "entity_rolled_back",
            "message_rolled_back",
            "item_rolled_back",
            "session_rolled_back",
        ] {
            removed += tx.execute(
                &format!("DELETE FROM {table} WHERE timestamp < ?1"),
                params![before],
            )?;
        }
        removed += tx.execute(
            "DELETE FROM rollbacks WHERE timestamp < ?1",
            params![before],
        )?;
        tx.commit()?;
        Ok(removed)
    }

    /// Delete rows matching the optional filters on a separate connection so maintenance does not
    /// stall the ingestion worker.
    pub fn purge_with_filter(
        &self,
        world_id: Option<i64>,
        user_id: Option<i64>,
        older_than_secs: Option<i64>,
    ) -> Result<usize, StoreError> {
        self.verify_lock()?;
        match lock::database_path(&self.conn) {
            Some(path) => purge_with_filter(path, world_id, user_id, older_than_secs),
            None => purge_on_connection(&self.conn, world_id, user_id, older_than_secs),
        }
    }
}

/// Delete log rows matching the optional world, user and age filters on a fresh SQLite connection.
pub fn purge_with_filter(
    path: impl AsRef<Path>,
    world_id: Option<i64>,
    user_id: Option<i64>,
    older_than_secs: Option<i64>,
) -> Result<usize, StoreError> {
    let conn = Connection::open(path)?;
    conn.busy_timeout(Duration::from_secs(5))?;
    conn.execute_batch("PRAGMA journal_size_limit = 67108864;")?;
    purge_on_connection(&conn, world_id, user_id, older_than_secs)
}

/// Rows deleted per transaction so maintenance never blocks live ingestion for long.
const PURGE_BATCH_SIZE: usize = 5_000;

fn purge_on_connection(
    conn: &Connection,
    world_id: Option<i64>,
    user_id: Option<i64>,
    older_than_secs: Option<i64>,
) -> Result<usize, StoreError> {
    let before = older_than_secs.map(|secs| crate::types::unix_now().saturating_sub(secs));
    let checkpoint = lock::database_path(conn).is_some();
    let mut removed = 0;
    for table in [
        "block_logs",
        "container_logs",
        "entity_logs",
        "message_logs",
        "item_logs",
    ] {
        removed += purge_table(
            conn, table, "id", true, world_id, user_id, before, checkpoint,
        )?;
    }
    for table in [
        "block_rolled_back",
        "container_rolled_back",
        "entity_rolled_back",
        "message_rolled_back",
        "item_rolled_back",
    ] {
        removed += purge_table(
            conn, table, "rowid", true, world_id, user_id, before, checkpoint,
        )?;
    }
    for table in ["session_logs", "username_log"] {
        removed += purge_table(
            conn, table, "id", false, world_id, user_id, before, checkpoint,
        )?;
    }
    removed += purge_table(
        conn,
        "session_rolled_back",
        "rowid",
        false,
        world_id,
        user_id,
        before,
        checkpoint,
    )?;
    if world_id.is_none() {
        removed += purge_table(
            conn,
            "rollbacks",
            "id",
            false,
            None,
            user_id,
            before,
            checkpoint,
        )?;
    }
    Ok(removed)
}

#[allow(clippy::too_many_arguments)]
fn purge_table(
    conn: &Connection,
    table: &str,
    id_column: &str,
    has_world: bool,
    world_id: Option<i64>,
    user_id: Option<i64>,
    before: Option<Timestamp>,
    checkpoint: bool,
) -> Result<usize, StoreError> {
    let mut conditions = Vec::new();
    let mut values = Vec::new();
    if has_world && let Some(world) = world_id {
        values.push(Value::Integer(world));
        conditions.push(format!("world_id = ?{}", values.len()));
    }
    if let Some(user) = user_id {
        values.push(Value::Integer(user));
        conditions.push(format!("user_id = ?{}", values.len()));
    }
    if let Some(before) = before {
        values.push(Value::Integer(before));
        conditions.push(format!("timestamp < ?{}", values.len()));
    }
    let filter = if conditions.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", conditions.join(" AND "))
    };
    values.push(Value::Integer(PURGE_BATCH_SIZE as i64));
    let limit_index = values.len();
    let sql = format!(
        "DELETE FROM {table} WHERE {id_column} IN \
         (SELECT {id_column} FROM {table}{filter} LIMIT ?{limit_index})"
    );
    let mut removed = 0;
    loop {
        let tx = conn.unchecked_transaction()?;
        let deleted = tx.execute(&sql, params_from_iter(values.iter()))?;
        tx.commit()?;
        removed += deleted;
        if deleted == 0 {
            break;
        }
        if checkpoint {
            conn.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |_| Ok(()))?;
        }
    }
    Ok(removed)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::super::block;
    use super::*;
    use crate::query::{Filter, Order};
    use crate::types::{ItemRecord, MessageRecord, SessionRecord, UsernameRecord, unix_now};

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

    fn temp_dir() -> std::path::PathBuf {
        let unique = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "sunrise-coreprotect-{}-{unique}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn a_file_store_switches_to_wal() {
        let dir = temp_dir();
        let store = SqliteStore::open(dir.join("logs.db")).unwrap();
        assert_eq!(store.journal_mode().unwrap().to_ascii_lowercase(), "wal");
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn optimize_compacts_the_store_without_losing_rows() {
        let dir = temp_dir();
        let mut store = SqliteStore::open(dir.join("logs.db")).unwrap();
        store
            .insert_batch(&[block(
                "Alice",
                "minecraft:overworld",
                Position::new(3, 64, 3),
                "minecraft:air",
                "minecraft:stone",
            )])
            .unwrap();
        store.optimize().unwrap();
        assert_eq!(
            store
                .block_at("minecraft:overworld", Position::new(3, 64, 3), 10, 0)
                .unwrap()
                .len(),
            1
        );
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_batch_interns_every_name_once_and_writes_the_rows() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        let events = vec![
            block(
                "Alice",
                "minecraft:overworld",
                Position::new(1, 64, 2),
                "minecraft:air",
                "minecraft:stone",
            ),
            block(
                "Alice",
                "minecraft:overworld",
                Position::new(1, 64, 3),
                "minecraft:air",
                "minecraft:dirt",
            ),
            block(
                "Bob",
                "minecraft:overworld",
                Position::new(2, 64, 2),
                "minecraft:stone",
                "minecraft:air",
            ),
        ];
        assert_eq!(store.insert_batch(&events).unwrap(), 3);
        let counts = store.row_counts().unwrap();
        assert_eq!((counts.users, counts.worlds), (2, 1));
        assert_eq!(
            counts.materials, 3,
            "air, stone and dirt, each interned once"
        );
        assert_eq!(
            (counts.blocks, counts.containers, counts.entities),
            (3, 0, 0)
        );

        let rows = store
            .block_at("minecraft:overworld", Position::new(1, 64, 2), 10, 0)
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].user, "Alice");
        assert_eq!(rows[0].old_mat.as_deref(), Some("minecraft:air"));
        assert_eq!(rows[0].new_mat.as_deref(), Some("minecraft:stone"));
        assert!(!rows[0].rolled_back);
    }

    #[test]
    fn opening_an_existing_file_reloads_the_interning_tables() {
        let dir = temp_dir();
        let path = dir.join("logs.db");
        {
            let mut store = SqliteStore::open(&path).unwrap();
            store
                .insert_batch(&[block(
                    "Alice",
                    "minecraft:overworld",
                    Position::new(0, 0, 0),
                    "minecraft:air",
                    "minecraft:stone",
                )])
                .unwrap();
        }
        let store = SqliteStore::open(&path).unwrap();
        assert_eq!(store.interner.user("Alice"), Some(1));
        assert_eq!(
            store
                .interner
                .material("minecraft:stone")
                .map(|id: MaterialId| id),
            Some(2)
        );
        drop(store);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_rollback_flag_round_trips_and_purge_removes_old_rows() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        store
            .insert_batch(&[block(
                "Alice",
                "minecraft:overworld",
                Position::new(0, 64, 0),
                "minecraft:air",
                "minecraft:stone",
            )])
            .unwrap();
        let rows = store
            .block_at("minecraft:overworld", Position::new(0, 64, 0), 10, 0)
            .unwrap();
        assert_eq!(store.mark_rolled_back(&[rows[0].id], true).unwrap(), 1);
        let rows = store
            .block_at("minecraft:overworld", Position::new(0, 64, 0), 10, 0)
            .unwrap();
        assert!(rows[0].rolled_back);

        assert_eq!(store.purge_before(unix_now() + 60).unwrap(), 1);
        assert!(
            store
                .block_at("minecraft:overworld", Position::new(0, 64, 0), 10, 0)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn the_rolled_back_column_round_trips_live_rolled_back_and_restored() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        store
            .insert_batch(&[block(
                "Alice",
                "minecraft:overworld",
                Position::new(7, 64, 7),
                "minecraft:air",
                "minecraft:stone",
            )])
            .unwrap();
        let id = store
            .block_at("minecraft:overworld", Position::new(7, 64, 7), 10, 0)
            .unwrap()[0]
            .id;
        let raw = |store: &SqliteStore| -> i64 {
            store
                .conn
                .query_row(
                    "SELECT rolled_back FROM block_logs WHERE id = ?1",
                    [id],
                    |row| row.get(0),
                )
                .unwrap()
        };
        assert_eq!(raw(&store), RollbackState::Live.code());

        assert_eq!(
            store
                .set_rollback_state(&[id], RollbackState::RolledBack)
                .unwrap(),
            1
        );
        assert_eq!(raw(&store), 1, "a rollback writes 1 on the live row");

        assert_eq!(
            store
                .set_rollback_state(&[id], RollbackState::Restored)
                .unwrap(),
            1
        );
        assert_eq!(raw(&store), 2, "a restore writes 2 on the live row");

        assert_eq!(
            store
                .set_rollback_state(&[id], RollbackState::Live)
                .unwrap(),
            1
        );
        assert_eq!(raw(&store), 0, "an undo flips the same row back to live");
    }

    #[test]
    fn a_rollback_flag_round_trips_on_message_item_and_session_rows() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        let here = Position::new(2, 64, 2);
        let mut message = MessageRecord::new(
            "Alice",
            "minecraft:overworld",
            here,
            Action::Command,
            "/spawn",
        );
        message.timestamp = 1_000;
        let mut item = ItemRecord::new(
            "Alice",
            "minecraft:overworld",
            here,
            Action::InventoryRemove,
            "minecraft:stone",
            -1,
        );
        item.timestamp = 1_000;
        let mut logout = SessionRecord::new("Alice", Action::SessionLogout);
        logout.timestamp = 1_000;
        store
            .insert_batch(&[
                LogEvent::Message(message),
                LogEvent::Item(item),
                LogEvent::Session(logout),
            ])
            .unwrap();

        let messages = store
            .messages_at("minecraft:overworld", here, 10, 0)
            .unwrap();
        let items = store.items_at("minecraft:overworld", here, 10, 0).unwrap();
        let sessions = store
            .query_sessions(&Filter::default(), Order::NewestFirst, 10, 0)
            .unwrap();
        let ids = vec![messages[0].id, items[0].id, sessions[0].id];
        assert_eq!(store.mark_rolled_back(&ids, true).unwrap(), 3);

        assert!(
            store
                .messages_at("minecraft:overworld", here, 10, 0)
                .unwrap()[0]
                .rolled_back
        );
        assert!(store.items_at("minecraft:overworld", here, 10, 0).unwrap()[0].rolled_back);
        assert!(
            store
                .query_sessions(&Filter::default(), Order::NewestFirst, 10, 0)
                .unwrap()[0]
                .rolled_back
        );

        assert_eq!(store.mark_rolled_back(&ids, false).unwrap(), 3);
        assert!(
            !store
                .query_sessions(&Filter::default(), Order::NewestFirst, 10, 0)
                .unwrap()[0]
                .rolled_back
        );
    }

    #[test]
    fn purge_removes_every_new_log_table() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        let here = Position::new(0, 64, 0);
        let mut message =
            MessageRecord::new("Alice", "minecraft:overworld", here, Action::Chat, "hi");
        message.timestamp = 1_000;
        let mut item = ItemRecord::new(
            "Alice",
            "minecraft:overworld",
            here,
            Action::ItemAdd,
            "minecraft:apple",
            1,
        );
        item.timestamp = 1_000;
        let mut login = SessionRecord::new("Alice", Action::SessionLogin);
        login.timestamp = 1_000;
        let mut username = UsernameRecord::new("Alice", "AliceOld", "Alice");
        username.timestamp = 1_000;
        store
            .insert_batch(&[
                LogEvent::Message(message),
                LogEvent::Item(item),
                LogEvent::Session(login),
                LogEvent::Username(username),
            ])
            .unwrap();

        assert_eq!(store.purge_before(2_000).unwrap(), 4);
        let counts = store.row_counts().unwrap();
        assert_eq!(
            (
                counts.messages,
                counts.items,
                counts.sessions,
                counts.usernames
            ),
            (0, 0, 0, 0)
        );
        assert_eq!(counts.users, 1, "purging rows keeps the interned names");
    }
}
