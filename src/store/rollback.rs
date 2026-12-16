//! The move log: copying applied rows into the mirrors, reading them back, and `/co undo`.

use rusqlite::OptionalExtension;
use rusqlite::params;
use rusqlite::params_from_iter;
use rusqlite::types::Value;

use super::super::types::{Action, Position, RecordId, Table, Timestamp, unix_now};
use super::read::{
    BlockRow, ContainerRow, EntityRow, ItemRow, read_block, read_container, read_item,
};
use super::{RollbackState, SqliteStore, StoreError};

/// One logged move (`/co rollback` or `/co restore`) that has not been undone yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RollbackInfo {
    pub id: RecordId,
    pub timestamp: Timestamp,
    pub user: String,
    pub direction: String,
    pub rows: i64,
}

/// One persistent rollback job.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RollbackJob {
    pub id: RecordId,
    pub user_id: Option<i64>,
    pub kind: String,
    pub status: String,
    pub total_rows: i64,
    pub applied_rows: i64,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

/// The rows a move touched, joined back to their names. Blocks, containers, items and entities
/// each carry a state a `/co undo` can put back, so those are the only row kinds returned.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RollbackRows {
    pub blocks: Vec<BlockRow>,
    pub containers: Vec<ContainerRow>,
    pub items: Vec<ItemRow>,
    /// The entity rows in the order the move applied them, so an undo replays them the same
    /// way: a kill's recorded NBT lets an undo summon the mob back.
    pub entities: Vec<EntityRow>,
}

/// The tables an undo can read back: the source table and the mirror holding the pre-move rows.
///
/// The mirror repeats the source's columns (without its `id`: `original_id` names the source row)
/// and adds `rollback_id`. A mirror row is therefore a verbatim copy of the row as it stood when
/// the move touched it, which is exactly what reverting the move needs.
struct MirrorSpec {
    source: &'static str,
    mirror: &'static str,
    columns: &'static [&'static str],
}

const BLOCK_COLUMNS: &[&str] = &[
    "timestamp",
    "user_id",
    "world_id",
    "x",
    "y",
    "z",
    "action",
    "old_mat",
    "old_nbt",
    "new_mat",
    "new_nbt",
    "rolled_back",
];
const CONTAINER_COLUMNS: &[&str] = &[
    "timestamp",
    "user_id",
    "world_id",
    "x",
    "y",
    "z",
    "action",
    "material_id",
    "amount",
    "item_nbt",
    "slot",
    "rolled_back",
];
const ENTITY_COLUMNS: &[&str] = &[
    "timestamp",
    "user_id",
    "world_id",
    "x",
    "y",
    "z",
    "action",
    "entity_type",
    "entity_nbt",
    "rolled_back",
];
const MESSAGE_COLUMNS: &[&str] = &[
    "timestamp",
    "user_id",
    "world_id",
    "x",
    "y",
    "z",
    "action",
    "message",
    "rolled_back",
];
const ITEM_COLUMNS: &[&str] = &[
    "timestamp",
    "user_id",
    "world_id",
    "x",
    "y",
    "z",
    "action",
    "material_id",
    "amount",
    "item_nbt",
    "rolled_back",
];
const SESSION_COLUMNS: &[&str] = &["timestamp", "user_id", "action", "rolled_back"];

/// The mirror a table's rows are copied to, or `None` for a table no undo can touch.
///
/// `Table::Message` and `Table::Session` mirror their rows but return none of them from
/// [`SqliteStore::rollback_rows`]. `Table::Username` names `username_log`, which has no
/// `rolled_back` flag and no mirror, so it is never copied or flagged.
fn mirror_spec(table: Table) -> Option<MirrorSpec> {
    let spec = match table {
        Table::Block => MirrorSpec {
            source: "block_logs",
            mirror: "block_rolled_back",
            columns: BLOCK_COLUMNS,
        },
        Table::Container => MirrorSpec {
            source: "container_logs",
            mirror: "container_rolled_back",
            columns: CONTAINER_COLUMNS,
        },
        Table::Entity => MirrorSpec {
            source: "entity_logs",
            mirror: "entity_rolled_back",
            columns: ENTITY_COLUMNS,
        },
        Table::Message => MirrorSpec {
            source: "message_logs",
            mirror: "message_rolled_back",
            columns: MESSAGE_COLUMNS,
        },
        Table::Item => MirrorSpec {
            source: "item_logs",
            mirror: "item_rolled_back",
            columns: ITEM_COLUMNS,
        },
        Table::Session => MirrorSpec {
            source: "session_logs",
            mirror: "session_rolled_back",
            columns: SESSION_COLUMNS,
        },
        Table::Username => return None,
    };
    Some(spec)
}

impl SqliteStore {
    /// Record a move and return its id, for `/co undo`.
    ///
    /// The row lives until [`SqliteStore::finish_undo`] consumes it: a `rollbacks` row is only the
    /// moves a moderator can still undo.
    pub fn begin_rollback(&self, user: &str, direction: &str) -> Result<RecordId, StoreError> {
        self.verify_lock()?;
        let user_id = self.user_id(user)?;
        self.conn.execute(
            "INSERT INTO rollbacks (timestamp, user_id, direction, rows) VALUES (?1, ?2, ?3, 0)",
            params![unix_now(), i64::from(user_id), direction],
        )?;
        Ok(self.conn.last_insert_rowid())
    }

    /// Copy `ids` of `table` into its mirror under `rollback_id`, then set their `rolled_back`
    /// flag. Returns the rows copied, all in one transaction.
    ///
    /// `true` writes [`RollbackState::RolledBack`] and `false` writes [`RollbackState::Live`]; a
    /// restore uses [`Self::apply_rollback_state`] with [`RollbackState::Restored`]. The mirror is
    /// the undo ledger: each copied row keeps its pre-move columns, so
    /// [`SqliteStore::rollback_rows`] can read back what the world looked like before the move.
    /// A row already carrying the requested state is skipped, so applying the same ids twice
    /// copies and flags nothing the second time, and an id that is not in `table` (or belongs to
    /// another table) is never flagged. The move's `rows` count grows by the copy.
    pub fn apply_rollback(
        &self,
        rollback_id: RecordId,
        table: Table,
        ids: &[RecordId],
        rolled_back: bool,
    ) -> Result<usize, StoreError> {
        let state = if rolled_back {
            RollbackState::RolledBack
        } else {
            RollbackState::Live
        };
        self.apply_rollback_state(rollback_id, table, ids, state)
    }

    /// [`Self::apply_rollback`] with the exact tri-state value to write: a restore writes
    /// [`RollbackState::Restored`] on rows a rollback did not touch.
    pub fn apply_rollback_state(
        &self,
        rollback_id: RecordId,
        table: Table,
        ids: &[RecordId],
        state: RollbackState,
    ) -> Result<usize, StoreError> {
        let Some(spec) = mirror_spec(table) else {
            return Ok(0);
        };
        if ids.is_empty() {
            return Ok(0);
        }
        self.verify_lock()?;
        let tx = self.conn.unchecked_transaction()?;
        let copied = apply_rollback_state_in_tx(&tx, rollback_id, &spec, ids, state.code())?;
        tx.commit()?;
        Ok(copied)
    }

    /// Mirror/flag one rollback slice and record its job progress in a single transaction.
    pub fn apply_rollback_state_and_job_progress(
        &self,
        rollback_id: RecordId,
        table: Table,
        ids: &[RecordId],
        state: RollbackState,
        job_id: RecordId,
        applied_rows: i64,
    ) -> Result<usize, StoreError> {
        self.verify_lock()?;
        let tx = self.conn.unchecked_transaction()?;
        let copied = match mirror_spec(table) {
            Some(spec) if !ids.is_empty() => {
                apply_rollback_state_in_tx(&tx, rollback_id, &spec, ids, state.code())?
            }
            _ => 0,
        };
        tx.execute(
            "UPDATE rollback_jobs SET applied_rows = ?1, updated_at = ?2 \
             WHERE id = ?3 AND status = 'running'",
            params![applied_rows, unix_now(), job_id],
        )?;
        tx.commit()?;
        Ok(copied)
    }

    /// The rows a rollback touched, joined back to their names, newest id first.
    ///
    /// Blocks, containers, items and entities are returned: those are the row kinds `/co undo`
    /// puts back. Message and session rows are mirrored and flagged, but a restore or undo has no
    /// world state to replay for them. Entity rows come back in the order the move applied them.
    pub fn rollback_rows(&self, rollback_id: RecordId) -> Result<RollbackRows, StoreError> {
        Ok(RollbackRows {
            blocks: self.rollback_blocks(rollback_id)?,
            containers: self.rollback_containers(rollback_id)?,
            items: self.rollback_items(rollback_id)?,
            entities: self.rollback_entities(rollback_id)?,
        })
    }

    fn rollback_blocks(&self, rollback_id: RecordId) -> Result<Vec<BlockRow>, StoreError> {
        let mut statement = self.conn.prepare(
            "SELECT m.original_id, m.timestamp, u.name, w.name, m.x, m.y, m.z, m.action, \
                    mo.name, m.old_nbt, mn.name, m.new_nbt, m.rolled_back \
             FROM block_rolled_back m \
             JOIN users u ON u.id = m.user_id \
             JOIN worlds w ON w.id = m.world_id \
             LEFT JOIN materials mo ON mo.id = m.old_mat \
             LEFT JOIN materials mn ON mn.id = m.new_mat \
             WHERE m.rollback_id = ?1 ORDER BY m.original_id DESC",
        )?;
        let rows = statement.query_map(params![rollback_id], read_block)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    fn rollback_containers(&self, rollback_id: RecordId) -> Result<Vec<ContainerRow>, StoreError> {
        let mut statement = self.conn.prepare(
            "SELECT m.original_id, m.timestamp, u.name, w.name, m.x, m.y, m.z, m.action, \
                    ma.name, m.amount, m.item_nbt, m.rolled_back \
             FROM container_rolled_back m \
             JOIN users u ON u.id = m.user_id \
             JOIN worlds w ON w.id = m.world_id \
             JOIN materials ma ON ma.id = m.material_id \
             WHERE m.rollback_id = ?1 ORDER BY m.original_id DESC",
        )?;
        let rows = statement.query_map(params![rollback_id], read_container)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    fn rollback_items(&self, rollback_id: RecordId) -> Result<Vec<ItemRow>, StoreError> {
        let mut statement = self.conn.prepare(
            "SELECT m.original_id, m.timestamp, u.name, w.name, m.x, m.y, m.z, m.action, \
                    ma.name, m.amount, m.item_nbt, m.rolled_back \
             FROM item_rolled_back m \
             JOIN users u ON u.id = m.user_id \
             JOIN worlds w ON w.id = m.world_id \
             JOIN materials ma ON ma.id = m.material_id \
             WHERE m.rollback_id = ?1 ORDER BY m.original_id DESC",
        )?;
        let rows = statement.query_map(params![rollback_id], read_item)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// The move's entity rows, in the order it applied them: the undo replays a kill by
    /// summoning the recorded NBT back and a spawn by removing the entity.
    ///
    /// Ascending timestamp and id is apply order: a forward move reads its rows oldest first,
    /// and an undo reverses only its block rows.
    fn rollback_entities(&self, rollback_id: RecordId) -> Result<Vec<EntityRow>, StoreError> {
        let mut statement = self.conn.prepare(
            "SELECT m.original_id, m.timestamp, u.name, w.name, m.x, m.y, m.z, m.action, \
                    m.entity_type, m.entity_nbt, m.rolled_back \
             FROM entity_rolled_back m \
             JOIN users u ON u.id = m.user_id \
             JOIN worlds w ON w.id = m.world_id \
             WHERE m.rollback_id = ?1 ORDER BY m.timestamp ASC, m.original_id ASC",
        )?;
        let rows = statement.query_map(params![rollback_id], read_entity_mirror)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// Delete the mirror rows of `rollback_id` and clear `rolled_back` on the originals the move
    /// still owns. Returns the mirror rows removed, all in one transaction.
    ///
    /// This is the other half of [`SqliteStore::apply_rollback`]: the mirror rows are collected
    /// first, so exactly the source rows this move copied are cleared, and only while they still
    /// carry the state this move wrote. A row a later move flagged or restored therefore keeps
    /// that move's state, and its own undo remains the one that clears it. The move's `rollbacks`
    /// row goes too, which makes [`SqliteStore::last_rollback`] skip it.
    pub fn finish_undo(&self, rollback_id: RecordId) -> Result<usize, StoreError> {
        self.verify_lock()?;
        let tx = self.conn.unchecked_transaction()?;
        let direction: Option<String> = tx
            .query_row(
                "SELECT direction FROM rollbacks WHERE id = ?1",
                params![rollback_id],
                |row| row.get(0),
            )
            .optional()?;
        let Some(direction) = direction else {
            tx.commit()?;
            return Ok(0);
        };
        let applied = if direction.eq_ignore_ascii_case("restore") {
            RollbackState::Restored.code()
        } else {
            RollbackState::RolledBack.code()
        };
        let mut removed = 0;
        for table in [
            Table::Block,
            Table::Container,
            Table::Entity,
            Table::Message,
            Table::Item,
            Table::Session,
        ] {
            let Some(spec) = mirror_spec(table) else {
                continue;
            };
            let sql = format!(
                "UPDATE {source} SET rolled_back = 0 \
                 WHERE rolled_back = ?2 \
                   AND EXISTS (SELECT 1 FROM {mirror} m \
                               WHERE m.original_id = {source}.id AND m.rollback_id = ?1)",
                source = spec.source,
                mirror = spec.mirror,
            );
            tx.execute(&sql, params![rollback_id, applied])?;
            removed += tx.execute(
                &format!("DELETE FROM {} WHERE rollback_id = ?1", spec.mirror),
                params![rollback_id],
            )?;
        }
        tx.execute("DELETE FROM rollbacks WHERE id = ?1", params![rollback_id])?;
        tx.commit()?;
        Ok(removed)
    }

    /// The newest unfinished move, for `/co undo` after a restart.
    pub fn last_rollback(&self) -> Result<Option<RollbackInfo>, StoreError> {
        let mut statement = self.conn.prepare(
            "SELECT r.id, r.timestamp, u.name, r.direction, r.rows \
             FROM rollbacks r JOIN users u ON u.id = r.user_id \
             ORDER BY r.id DESC LIMIT 1",
        )?;
        let mut rows = statement.query([])?;
        match rows.next()? {
            Some(row) => Ok(Some(RollbackInfo {
                id: row.get(0)?,
                timestamp: row.get(1)?,
                user: row.get(2)?,
                direction: row.get(3)?,
                rows: row.get(4)?,
            })),
            None => Ok(None),
        }
    }

    /// The newest unfinished move initiated by `user_id`, for caller-scoped `/co undo`.
    pub fn last_rollback_for_user(&self, user_id: i64) -> Result<Option<RollbackInfo>, StoreError> {
        let mut statement = self.conn.prepare(
            "SELECT r.id, r.timestamp, u.name, r.direction, r.rows \
             FROM rollbacks r JOIN users u ON u.id = r.user_id \
             WHERE r.user_id = ?1 ORDER BY r.id DESC LIMIT 1",
        )?;
        let mut rows = statement.query(params![user_id])?;
        match rows.next()? {
            Some(row) => Ok(Some(RollbackInfo {
                id: row.get(0)?,
                timestamp: row.get(1)?,
                user: row.get(2)?,
                direction: row.get(3)?,
                rows: row.get(4)?,
            })),
            None => Ok(None),
        }
    }

    /// Create a persistent job row with status `running` and zero applied rows.
    pub fn create_rollback_job(
        &self,
        user_id: impl Into<Option<i64>>,
        kind: impl AsRef<str>,
        total_rows: i64,
    ) -> Result<RecordId, StoreError> {
        self.verify_lock()?;
        let user_id: Option<i64> = user_id.into();
        let kind: &str = kind.as_ref();
        let now = unix_now();
        self.conn.execute(
            "INSERT INTO rollback_jobs \
             (user_id, kind, status, total_rows, applied_rows, created_at, updated_at) \
             VALUES (?1, ?2, 'running', ?3, 0, ?4, ?4)",
            params![user_id, kind, total_rows, now],
        )?;
        Ok(self.conn.last_insert_rowid())
    }

    /// Record how many rows a running job has applied so far.
    pub fn update_rollback_job_progress(
        &self,
        job_id: RecordId,
        applied_rows: i64,
    ) -> Result<usize, StoreError> {
        self.verify_lock()?;
        Ok(self.conn.execute(
            "UPDATE rollback_jobs SET applied_rows = ?1, updated_at = ?2 \
             WHERE id = ?3 AND status = 'running'",
            params![applied_rows, unix_now(), job_id],
        )?)
    }

    /// Mark a running job completed.
    pub fn finish_rollback_job(&self, job_id: RecordId) -> Result<usize, StoreError> {
        self.verify_lock()?;
        Ok(self.conn.execute(
            "UPDATE rollback_jobs SET status = 'completed', updated_at = ?1 \
             WHERE id = ?2 AND status = 'running'",
            params![unix_now(), job_id],
        )?)
    }

    /// Mark a running job cancelled.
    pub fn cancel_rollback_job(&self, job_id: RecordId) -> Result<usize, StoreError> {
        self.verify_lock()?;
        Ok(self.conn.execute(
            "UPDATE rollback_jobs SET status = 'cancelled', updated_at = ?1 \
             WHERE id = ?2 AND status = 'running'",
            params![unix_now(), job_id],
        )?)
    }

    /// Every job that is neither completed, cancelled nor failed, oldest first.
    pub fn active_rollback_jobs(&self) -> Result<Vec<RollbackJob>, StoreError> {
        let mut statement = self.conn.prepare(
            "SELECT id, user_id, kind, status, total_rows, applied_rows, created_at, updated_at \
             FROM rollback_jobs \
             WHERE status NOT IN ('completed', 'cancelled', 'failed') \
             ORDER BY id ASC",
        )?;
        let mut rows = statement.query([])?;
        let mut jobs = Vec::new();
        while let Some(row) = rows.next()? {
            jobs.push(RollbackJob {
                id: row.get(0)?,
                user_id: row.get(1)?,
                kind: row.get(2)?,
                status: row.get(3)?,
                total_rows: row.get(4)?,
                applied_rows: row.get(5)?,
                created_at: row.get(6)?,
                updated_at: row.get(7)?,
            });
        }
        Ok(jobs)
    }
}

fn apply_rollback_state_in_tx(
    tx: &rusqlite::Transaction<'_>,
    rollback_id: RecordId,
    spec: &MirrorSpec,
    ids: &[RecordId],
    flag: i64,
) -> Result<usize, StoreError> {
    let columns = spec.columns.join(", ");
    let placeholders = vec!["?"; ids.len()].join(", ");
    let target = ids.len() + 2;
    let copied = {
        let sql = format!(
            "INSERT INTO {mirror} ({columns}, rollback_id, original_id) \
             SELECT {columns}, ?1, id FROM {source} \
             WHERE id IN ({placeholders}) AND rolled_back <> ?{target}",
            mirror = spec.mirror,
            source = spec.source,
        );
        let mut values = Vec::with_capacity(ids.len() + 2);
        values.push(Value::Integer(rollback_id));
        values.extend(ids.iter().copied().map(Value::Integer));
        values.push(Value::Integer(flag));
        tx.execute(&sql, params_from_iter(values.iter()))?
    };
    {
        let sql = format!(
            "UPDATE {source} SET rolled_back = ?1 WHERE id IN ({placeholders}) \
             AND id IN (SELECT original_id FROM {mirror} WHERE rollback_id = ?{target})",
            source = spec.source,
            mirror = spec.mirror,
        );
        let mut values = Vec::with_capacity(ids.len() + 2);
        values.push(Value::Integer(flag));
        values.extend(ids.iter().copied().map(Value::Integer));
        values.push(Value::Integer(rollback_id));
        tx.execute(&sql, params_from_iter(values.iter()))?;
    }
    if copied > 0 {
        tx.execute(
            "UPDATE rollbacks SET rows = rows + ?1 WHERE id = ?2",
            params![copied as i64, rollback_id],
        )?;
    }
    Ok(copied)
}

/// Decode one `entity_rolled_back` row: the same columns as [`super::read`]'s decoder, whose
/// function is private to that module, plus this file's `original_id`-first select order.
fn read_entity_mirror(row: &rusqlite::Row<'_>) -> rusqlite::Result<EntityRow> {
    Ok(EntityRow {
        id: row.get(0)?,
        timestamp: row.get(1)?,
        user: row.get(2)?,
        world: row.get(3)?,
        pos: Position::new(row.get(4)?, row.get(5)?, row.get(6)?),
        action: Action::from_code(row.get::<_, u8>(7)?),
        entity_type: row.get(8)?,
        entity_nbt: row.get(9)?,
        rolled_back: row.get::<_, bool>(10)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::{Filter, Order};
    use crate::types::{
        Action, BlockRecord, ContainerRecord, EntityRecord, ItemRecord, LogEvent, Position,
    };

    fn three_blocks(store: &mut SqliteStore) -> Vec<RecordId> {
        let mut events = Vec::new();
        for index in 0..3 {
            let mut record = BlockRecord::new(
                "Alice",
                "minecraft:overworld",
                Position::new(index, 64, 0),
                Action::BlockPlace,
            );
            record.timestamp = 1_000;
            record.old_mat = Some("minecraft:air".to_owned());
            record.new_mat = Some("minecraft:stone".to_owned());
            events.push(LogEvent::Block(record));
        }
        store.insert_batch(&events).unwrap();
        store
            .query_blocks(
                "minecraft:overworld",
                &Filter::default(),
                Order::OldestFirst,
                10,
                0,
            )
            .unwrap()
            .into_iter()
            .map(|row| row.id)
            .collect()
    }

    fn block_flags(store: &SqliteStore) -> Vec<bool> {
        store
            .query_blocks(
                "minecraft:overworld",
                &Filter::default(),
                Order::OldestFirst,
                10,
                0,
            )
            .unwrap()
            .into_iter()
            .map(|row| row.rolled_back)
            .collect()
    }

    fn raw_flag(store: &SqliteStore, id: RecordId) -> i64 {
        store
            .conn
            .query_row(
                "SELECT rolled_back FROM block_logs WHERE id = ?1",
                [id],
                |row| row.get(0),
            )
            .unwrap()
    }

    #[test]
    fn a_restore_marks_2_and_undo_flips_the_same_rows_back_to_live() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        let ids = three_blocks(&mut store);

        let restore = store.begin_rollback("Alice", "restore").unwrap();
        assert_eq!(
            store
                .apply_rollback_state(restore, Table::Block, &ids[..2], RollbackState::Restored)
                .unwrap(),
            2
        );
        assert_eq!(
            store
                .apply_rollback_state(restore, Table::Block, &ids[..2], RollbackState::Restored)
                .unwrap(),
            0,
            "a second restore pass over the same ids copies nothing"
        );
        assert_eq!(raw_flag(&store, ids[0]), 2);
        assert_eq!(raw_flag(&store, ids[1]), 2);
        assert_eq!(raw_flag(&store, ids[2]), 0);
        assert_eq!(
            store
                .query_blocks(
                    "minecraft:overworld",
                    &Filter::default(),
                    Order::OldestFirst,
                    10,
                    0,
                )
                .unwrap()
                .iter()
                .filter(|row| row.rolled_back)
                .count(),
            2,
            "restored rows read as flagged while the third stays live"
        );

        assert_eq!(store.finish_undo(restore).unwrap(), 2);
        for id in &ids[..2] {
            assert_eq!(
                raw_flag(&store, *id),
                0,
                "undo flips the live row back to 0"
            );
        }
        assert!(
            !store
                .query_blocks(
                    "minecraft:overworld",
                    &Filter::default(),
                    Order::OldestFirst,
                    10,
                    0,
                )
                .unwrap()
                .iter()
                .any(|row| row.rolled_back)
        );
    }

    #[test]
    fn a_move_copies_exactly_the_applied_ids_and_flags_only_them() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        let ids = three_blocks(&mut store);

        let rollback = store.begin_rollback("Alice", "rollback").unwrap();
        assert_eq!(
            store
                .apply_rollback(rollback, Table::Block, &ids[..2], true)
                .unwrap(),
            2
        );
        assert_eq!(
            store
                .apply_rollback(rollback, Table::Block, &ids[..2], true)
                .unwrap(),
            0,
            "a second pass over flagged ids copies nothing"
        );
        assert_eq!(block_flags(&store), vec![true, true, false]);

        let mirrored = store.rollback_rows(rollback).unwrap();
        assert_eq!(
            mirrored.blocks.iter().map(|row| row.id).collect::<Vec<_>>(),
            vec![ids[1], ids[0]],
            "the newest source id comes first"
        );
        assert!(mirrored.containers.is_empty());
        assert!(mirrored.items.is_empty());
    }

    #[test]
    fn rollback_rows_returns_the_pre_move_values_with_resolved_names() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        let here = Position::new(4, 65, 4);
        let mut block_record =
            BlockRecord::new("Alice", "minecraft:overworld", here, Action::BlockBreak);
        block_record.timestamp = 1_000;
        block_record.old_mat = Some("minecraft:diamond_ore".to_owned());
        block_record.old_nbt = Some("{ore:1}".to_owned());
        block_record.new_mat = Some("minecraft:air".to_owned());
        let mut container = ContainerRecord::new(
            "Bob",
            "minecraft:overworld",
            here,
            Action::ContainerRemove,
            "minecraft:diamond",
            -3,
        );
        container.timestamp = 1_001;
        container.item_nbt = Some("{Damage:0}".to_owned());
        let mut item = ItemRecord::new(
            "Bob",
            "minecraft:overworld",
            here,
            Action::InventoryRemove,
            "minecraft:apple",
            -2,
        );
        item.timestamp = 1_002;
        store
            .insert_batch(&[
                LogEvent::Block(block_record),
                LogEvent::Container(container),
                LogEvent::Item(item),
            ])
            .unwrap();

        let block_id = store.block_at("minecraft:overworld", here, 10, 0).unwrap()[0].id;
        let container_id = store
            .containers_at("minecraft:overworld", here, 10, 0)
            .unwrap()[0]
            .id;
        let item_id = store.items_at("minecraft:overworld", here, 10, 0).unwrap()[0].id;
        let rollback = store.begin_rollback("Moderator", "rollback").unwrap();
        store
            .apply_rollback(rollback, Table::Block, &[block_id], true)
            .unwrap();
        store
            .apply_rollback(rollback, Table::Container, &[container_id], true)
            .unwrap();
        store
            .apply_rollback(rollback, Table::Item, &[item_id], true)
            .unwrap();

        let rows = store.rollback_rows(rollback).unwrap();
        assert_eq!(rows.blocks.len(), 1);
        assert_eq!(rows.blocks[0].id, block_id);
        assert_eq!(rows.blocks[0].user, "Alice");
        assert_eq!(rows.blocks[0].world, "minecraft:overworld");
        assert_eq!(
            rows.blocks[0].old_mat.as_deref(),
            Some("minecraft:diamond_ore")
        );
        assert_eq!(rows.blocks[0].old_nbt.as_deref(), Some("{ore:1}"));
        assert_eq!(rows.blocks[0].new_mat.as_deref(), Some("minecraft:air"));
        assert!(
            !rows.blocks[0].rolled_back,
            "the mirror keeps the row as it stood before the move"
        );
        assert_eq!(rows.containers[0].user, "Bob");
        assert_eq!(rows.containers[0].material, "minecraft:diamond");
        assert_eq!(rows.containers[0].amount, -3);
        assert_eq!(rows.containers[0].item_nbt.as_deref(), Some("{Damage:0}"));
        assert_eq!(rows.items[0].material, "minecraft:apple");
        assert_eq!(rows.items[0].amount, -2);
    }

    #[test]
    fn mirrored_entity_rows_come_back_in_apply_order() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        let mut events = Vec::new();
        for (index, kind) in ["minecraft:zombie", "minecraft:cow"]
            .into_iter()
            .enumerate()
        {
            let mut record = EntityRecord::new(
                "Alice",
                "minecraft:overworld",
                Position::new(index as i32, 64, 0),
                Action::EntityKill,
                kind,
            );
            record.timestamp = 1_000 + index as i64;
            record.entity_nbt = Some(format!("{{id:\"{kind}\"}}"));
            events.push(LogEvent::Entity(record));
        }
        store.insert_batch(&events).unwrap();
        let ids: Vec<RecordId> = store
            .query_entities(&Filter::default(), "minecraft:overworld", 0, 10)
            .unwrap()
            .into_iter()
            .map(|row| row.id)
            .collect();
        assert_eq!(ids.len(), 2);

        let rollback = store.begin_rollback("Alice", "rollback").unwrap();
        assert_eq!(
            store
                .apply_rollback(rollback, Table::Entity, &ids, true)
                .unwrap(),
            2
        );

        let rows = store.rollback_rows(rollback).unwrap();
        assert_eq!(
            rows.entities.iter().map(|row| row.id).collect::<Vec<_>>(),
            ids,
            "a kill's undo reads its rows oldest first"
        );
        assert_eq!(rows.entities[0].action, Action::EntityKill);
        assert_eq!(rows.entities[0].entity_type, "minecraft:zombie");
        assert_eq!(
            rows.entities[0].entity_nbt.as_deref(),
            Some("{id:\"minecraft:zombie\"}")
        );
        assert!(
            !rows.entities[0].rolled_back,
            "the mirror keeps the row as it stood before the move"
        );
        assert_eq!(rows.entities[1].entity_type, "minecraft:cow");
    }

    #[test]
    fn finish_undo_clears_only_the_origins_it_deleted() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        let ids = three_blocks(&mut store);

        let first = store.begin_rollback("Alice", "rollback").unwrap();
        store
            .apply_rollback(first, Table::Block, &ids[..2], true)
            .unwrap();
        let second = store.begin_rollback("Bob", "rollback").unwrap();
        store
            .apply_rollback(second, Table::Block, &ids[2..], true)
            .unwrap();
        assert_eq!(block_flags(&store), vec![true, true, true]);

        assert_eq!(store.finish_undo(first).unwrap(), 2);
        assert_eq!(
            block_flags(&store),
            vec![false, false, true],
            "Bob's move keeps its flag"
        );
        assert!(
            store.rollback_rows(first).unwrap().blocks.is_empty(),
            "the mirror was emptied"
        );
        assert_eq!(
            store.last_rollback().unwrap().map(|info| info.id),
            Some(second),
            "the undone move is no longer pending"
        );

        assert_eq!(store.finish_undo(second).unwrap(), 1);
        assert_eq!(block_flags(&store), vec![false, false, false]);
        assert_eq!(store.last_rollback().unwrap(), None);
    }

    #[test]
    fn finish_undo_does_not_clobber_a_later_moves_state() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        let ids = three_blocks(&mut store);
        let id = ids[0];

        let first = store.begin_rollback("Alice", "rollback").unwrap();
        store
            .apply_rollback(first, Table::Block, &[id], true)
            .unwrap();
        let second = store.begin_rollback("Bob", "restore").unwrap();
        store
            .apply_rollback_state(second, Table::Block, &[id], RollbackState::Restored)
            .unwrap();
        assert_eq!(raw_flag(&store, id), RollbackState::Restored.code());

        assert_eq!(store.finish_undo(first).unwrap(), 1);
        assert_eq!(
            raw_flag(&store, id),
            RollbackState::Restored.code(),
            "undoing move A leaves the state move B wrote"
        );
        assert_eq!(
            store.rollback_rows(second).unwrap().blocks.len(),
            1,
            "move B's mirror is untouched"
        );

        assert_eq!(store.finish_undo(second).unwrap(), 1);
        assert_eq!(
            raw_flag(&store, id),
            RollbackState::Live.code(),
            "move B's own undo clears its flag"
        );
    }

    #[test]
    fn last_rollback_returns_the_newest_unfinished_move() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        let ids = three_blocks(&mut store);
        assert_eq!(store.last_rollback().unwrap(), None);

        let first = store.begin_rollback("Alice", "rollback").unwrap();
        store
            .apply_rollback(first, Table::Block, &ids[..1], true)
            .unwrap();
        let second = store.begin_rollback("Bob", "restore").unwrap();

        let newest = store.last_rollback().unwrap().unwrap();
        assert_eq!(newest.id, second);
        assert_eq!(newest.user, "Bob");
        assert_eq!(newest.direction, "restore");
        assert_eq!(newest.rows, 0);

        store.finish_undo(second).unwrap();
        let oldest = store.last_rollback().unwrap().unwrap();
        assert_eq!(oldest.id, first);
        assert_eq!(oldest.user, "Alice");
        assert_eq!(oldest.direction, "rollback");
        assert_eq!(oldest.rows, 1);
    }

    #[test]
    fn purge_before_removes_mirror_and_rollbacks_rows() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        let ids = three_blocks(&mut store);
        let rollback = store.begin_rollback("Alice", "rollback").unwrap();
        store
            .apply_rollback(rollback, Table::Block, &ids, true)
            .unwrap();
        assert_eq!(store.rollback_rows(rollback).unwrap().blocks.len(), 3);

        assert_eq!(store.purge_before(unix_now() + 60).unwrap(), 7);
        assert!(store.rollback_rows(rollback).unwrap().blocks.is_empty());
        assert_eq!(store.last_rollback().unwrap(), None);
        assert!(
            store
                .block_at("minecraft:overworld", Position::new(0, 64, 0), 10, 0)
                .unwrap()
                .is_empty()
        );
    }
}
