//! The row types the inspector sees and the queries that read them, newest first.

use rusqlite::types::Value;
use rusqlite::{params, params_from_iter};

use super::super::query::{
    BLOCK_FROM, BLOCK_SELECT, BlockSql, Filter, ITEM_FROM, ITEM_SELECT, MESSAGE_FROM,
    MESSAGE_SELECT, Order, block_query_sql, count_item_sql, count_message_sql, count_session_sql,
    count_sql, count_username_sql, item_query_sql, message_query_sql, session_query_sql,
    summary_sql, username_query_sql,
};
use super::super::types::{Action, Position, RecordId, Table, Timestamp};
use super::{SqliteStore, StoreError};

/// One block row, with the interned names resolved by the query's joins.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockRow {
    pub id: RecordId,
    pub timestamp: Timestamp,
    pub user: String,
    pub world: String,
    pub pos: Position,
    pub action: Action,
    pub old_mat: Option<String>,
    pub old_nbt: Option<String>,
    pub new_mat: Option<String>,
    pub new_nbt: Option<String>,
    pub rolled_back: bool,
}

/// One container row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContainerRow {
    pub id: RecordId,
    pub timestamp: Timestamp,
    pub user: String,
    pub world: String,
    pub pos: Position,
    pub action: Action,
    pub material: String,
    pub amount: i64,
    pub item_nbt: Option<String>,
    pub rolled_back: bool,
}

/// One entity row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EntityRow {
    pub id: RecordId,
    pub timestamp: Timestamp,
    pub user: String,
    pub world: String,
    pub pos: Position,
    pub action: Action,
    pub entity_type: String,
    pub entity_nbt: Option<String>,
    pub rolled_back: bool,
}

/// One chat, command, sign or click row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageRow {
    pub id: RecordId,
    pub timestamp: Timestamp,
    pub user: String,
    pub world: String,
    pub pos: Position,
    pub action: Action,
    pub message: String,
    pub rolled_back: bool,
}

/// One item movement row outside a container.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ItemRow {
    pub id: RecordId,
    pub timestamp: Timestamp,
    pub user: String,
    pub world: String,
    pub pos: Position,
    pub action: Action,
    pub material: String,
    pub amount: i64,
    pub item_nbt: Option<String>,
    pub rolled_back: bool,
}

/// One login or logout row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionRow {
    pub id: RecordId,
    pub timestamp: Timestamp,
    pub user: String,
    pub action: Action,
    pub rolled_back: bool,
}

/// One username change row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UsernameRow {
    pub id: RecordId,
    pub timestamp: Timestamp,
    pub user: String,
    pub old_name: String,
    pub new_name: String,
}

impl SqliteStore {
    /// The effective journal mode, for `/co status` and the WAL test.
    pub fn journal_mode(&self) -> Result<String, StoreError> {
        Ok(self
            .conn
            .query_row("PRAGMA journal_mode", [], |row| row.get(0))?)
    }

    /// The schema version this file carries, for `/co status`.
    pub fn schema_version(&self) -> Result<i64, StoreError> {
        Ok(self
            .conn
            .query_row("SELECT version FROM schema_version LIMIT 1", [], |row| {
                row.get(0)
            })?)
    }

    /// The history of one block, newest first.
    pub fn block_at(
        &self,
        world: &str,
        pos: Position,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<BlockRow>, StoreError> {
        let sql = format!(
            "{BLOCK_SELECT}{BLOCK_FROM} \
             WHERE w.name = ?1 AND b.x = ?2 AND b.y = ?3 AND b.z = ?4 \
             ORDER BY b.timestamp DESC, b.id DESC LIMIT ?5 OFFSET ?6"
        );
        let mut statement = self.conn.prepare(&sql)?;
        let rows = statement.query_map(
            params![
                world,
                pos.x,
                pos.y,
                pos.z,
                i64::from(limit.max(1)),
                i64::from(offset),
            ],
            read_block,
        )?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// Every block row matching `filter` in `world`, in the requested order.
    pub fn query_blocks(
        &self,
        world: &str,
        filter: &Filter,
        order: Order,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<BlockRow>, StoreError> {
        let built = block_query_sql(world, filter, order, limit, offset);
        let mut statement = self.conn.prepare(&built.sql)?;
        let rows = statement.query_map(params_from_iter(built.params.iter()), read_block)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// How many block rows match `filter`, without paging.
    pub fn count_blocks(&self, world: &str, filter: &Filter) -> Result<i64, StoreError> {
        let built = count_sql(world, filter);
        self.count_query(built)
    }

    /// How many container rows match `filter`, without paging.
    pub fn count_containers(&self, world: &str, filter: &Filter) -> Result<i64, StoreError> {
        let built = count_container_sql(filter, world);
        self.count_query(built)
    }

    /// How many entity rows match `filter`, without paging.
    pub fn count_entities(&self, world: &str, filter: &Filter) -> Result<i64, StoreError> {
        let built = count_entity_sql(filter, world);
        self.count_query(built)
    }

    /// How many item rows match `filter`, without paging.
    pub fn count_items(&self, world: &str, filter: &Filter) -> Result<i64, StoreError> {
        let built = count_item_sql(world, filter);
        self.count_query(built)
    }

    /// How many message rows match `filter`, without paging.
    pub fn count_messages(&self, world: &str, filter: &Filter) -> Result<i64, StoreError> {
        let built = count_message_sql(world, filter);
        self.count_query(built)
    }

    /// How many session rows match `filter`, without paging.
    pub fn count_sessions(&self, filter: &Filter) -> Result<i64, StoreError> {
        let built = count_session_sql(filter);
        self.count_query(built)
    }

    /// How many username rows match `filter`, without paging.
    pub fn count_usernames(&self, filter: &Filter) -> Result<i64, StoreError> {
        let built = count_username_sql(filter);
        self.count_query(built)
    }

    fn count_query(&self, built: BlockSql) -> Result<i64, StoreError> {
        let mut statement = self.conn.prepare(&built.sql)?;
        Ok(statement.query_row(params_from_iter(built.params.iter()), |row| row.get(0))?)
    }

    /// The matching block rows per user, most active first.
    pub fn summarize_blocks(
        &self,
        world: &str,
        filter: &Filter,
    ) -> Result<Vec<(String, i64)>, StoreError> {
        let built = summary_sql(world, filter);
        let mut statement = self.conn.prepare(&built.sql)?;
        let rows = statement.query_map(params_from_iter(built.params.iter()), |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// The container history of one position, newest first.
    pub fn containers_at(
        &self,
        world: &str,
        pos: Position,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<ContainerRow>, StoreError> {
        let mut statement = self.conn.prepare(
            "SELECT c.id, c.timestamp, u.name, w.name, c.x, c.y, c.z, c.action, m.name, \
                    c.amount, c.item_nbt, c.rolled_back \
             FROM container_logs c \
             JOIN users u ON u.id = c.user_id \
             JOIN worlds w ON w.id = c.world_id \
             JOIN materials m ON m.id = c.material_id \
             WHERE w.name = ?1 AND c.x = ?2 AND c.y = ?3 AND c.z = ?4 \
             ORDER BY c.timestamp DESC, c.id DESC LIMIT ?5 OFFSET ?6",
        )?;
        let rows = statement.query_map(
            params![
                world,
                pos.x,
                pos.y,
                pos.z,
                i64::from(limit.max(1)),
                i64::from(offset),
            ],
            read_container,
        )?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// Every container row matching `filter` in `world`, oldest first: the order a move replays
    /// them in, independent of the block directions (`/co rollback` reads newest first).
    ///
    /// A move with no block position to read its container rows at (an `a:container` or
    /// `a:inventory` filter) pages through this, `rollback_page` rows at a time.
    pub fn query_containers(
        &self,
        filter: &Filter,
        world: &str,
        offset: u32,
        limit: u32,
    ) -> Result<Vec<ContainerRow>, StoreError> {
        let (sql, params) = container_query_sql(filter, world, limit, offset);
        let mut statement = self.conn.prepare(&sql)?;
        let rows = statement.query_map(params_from_iter(params.iter()), read_container)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// Entity rows matching `filter`, in the order a rollback applies them.
    pub fn query_entities(
        &self,
        filter: &Filter,
        world: &str,
        offset: u32,
        limit: u32,
    ) -> Result<Vec<EntityRow>, StoreError> {
        let (sql, params) = entity_query_sql(filter, world, limit, offset);
        let mut statement = self.conn.prepare(&sql)?;
        let rows = statement.query_map(params_from_iter(params.iter()), read_entity)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// The entity history of one position, newest first.
    pub fn entities_at(
        &self,
        world: &str,
        pos: Position,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<EntityRow>, StoreError> {
        let mut statement = self.conn.prepare(
            "SELECT e.id, e.timestamp, u.name, w.name, e.x, e.y, e.z, e.action, e.entity_type, \
                    e.entity_nbt, e.rolled_back \
             FROM entity_logs e \
             JOIN users u ON u.id = e.user_id \
             JOIN worlds w ON w.id = e.world_id \
             WHERE w.name = ?1 AND e.x = ?2 AND e.y = ?3 AND e.z = ?4 \
             ORDER BY e.timestamp DESC, e.id DESC LIMIT ?5 OFFSET ?6",
        )?;
        let rows = statement.query_map(
            params![
                world,
                pos.x,
                pos.y,
                pos.z,
                i64::from(limit.max(1)),
                i64::from(offset),
            ],
            read_entity,
        )?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// The message history of one position, newest first.
    pub fn messages_at(
        &self,
        world: &str,
        pos: Position,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<MessageRow>, StoreError> {
        let sql = format!(
            "{MESSAGE_SELECT}{MESSAGE_FROM} \
             WHERE w.name = ?1 AND m.x = ?2 AND m.y = ?3 AND m.z = ?4 \
             ORDER BY m.timestamp DESC, m.id DESC LIMIT ?5 OFFSET ?6"
        );
        let mut statement = self.conn.prepare(&sql)?;
        let rows = statement.query_map(
            params![
                world,
                pos.x,
                pos.y,
                pos.z,
                i64::from(limit.max(1)),
                i64::from(offset),
            ],
            read_message,
        )?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// The item movement history of one position, newest first.
    pub fn items_at(
        &self,
        world: &str,
        pos: Position,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<ItemRow>, StoreError> {
        let sql = format!(
            "{ITEM_SELECT}{ITEM_FROM} \
             WHERE w.name = ?1 AND i.x = ?2 AND i.y = ?3 AND i.z = ?4 \
             ORDER BY i.timestamp DESC, i.id DESC LIMIT ?5 OFFSET ?6"
        );
        let mut statement = self.conn.prepare(&sql)?;
        let rows = statement.query_map(
            params![
                world,
                pos.x,
                pos.y,
                pos.z,
                i64::from(limit.max(1)),
                i64::from(offset),
            ],
            read_item,
        )?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// Every message row matching `filter` in `world`, in the requested order.
    pub fn query_messages(
        &self,
        world: &str,
        filter: &Filter,
        order: Order,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<MessageRow>, StoreError> {
        let built = message_query_sql(world, filter, order, limit, offset);
        let mut statement = self.conn.prepare(&built.sql)?;
        let rows = statement.query_map(params_from_iter(built.params.iter()), read_message)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// Every item row matching `filter` in `world`, in the requested order.
    pub fn query_items(
        &self,
        world: &str,
        filter: &Filter,
        order: Order,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<ItemRow>, StoreError> {
        let built = item_query_sql(world, filter, order, limit, offset);
        let mut statement = self.conn.prepare(&built.sql)?;
        let rows = statement.query_map(params_from_iter(built.params.iter()), read_item)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// Every session row matching `filter`, in the requested order.
    pub fn query_sessions(
        &self,
        filter: &Filter,
        order: Order,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<SessionRow>, StoreError> {
        let built = session_query_sql(filter, order, limit, offset);
        let mut statement = self.conn.prepare(&built.sql)?;
        let rows = statement.query_map(params_from_iter(built.params.iter()), read_session)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// Every username row matching `filter`, in the requested order.
    pub fn query_usernames(
        &self,
        filter: &Filter,
        order: Order,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<UsernameRow>, StoreError> {
        let built = username_query_sql(filter, order, limit, offset);
        let mut statement = self.conn.prepare(&built.sql)?;
        let rows = statement.query_map(params_from_iter(built.params.iter()), read_username)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }
}

/// The table a filtered container query reads: `container_logs` joined back to its names.
const CONTAINER_SELECT: &str = "SELECT c.id, c.timestamp, u.name, w.name, c.x, c.y, c.z, \
     c.action, ma.name, c.amount, c.item_nbt, c.rolled_back";
const CONTAINER_FROM: &str = " FROM container_logs c \
     JOIN users u ON u.id = c.user_id \
     JOIN worlds w ON w.id = c.world_id \
     JOIN materials ma ON ma.id = c.material_id";

/// Build a filtered and paginated container query, oldest first.
///
/// `query.rs` builds the SQL of every other filtered query and shares one condition builder
/// across them; `container_query_sql` belongs there too (P6's plan lists it), but that module
/// is outside this change's files, so the same conditions are spelled out here over
/// `container_logs` with the `c` alias. Keep the two in step.
fn container_query_sql(
    filter: &Filter,
    world: &str,
    limit: u32,
    offset: u32,
) -> (String, Vec<Value>) {
    let (where_clause, mut params) = container_where(filter, world);
    params.push(Value::Integer(i64::from(limit.max(1))));
    params.push(Value::Integer(i64::from(offset)));
    let sql = format!(
        "{CONTAINER_SELECT}{CONTAINER_FROM} WHERE {where_clause} \
         ORDER BY c.timestamp ASC, c.id ASC LIMIT ? OFFSET ?"
    );
    (sql, params)
}

fn count_container_sql(filter: &Filter, world: &str) -> BlockSql {
    let (where_clause, params) = container_where(filter, world);
    let sql = format!("SELECT COUNT(*){CONTAINER_FROM} WHERE {where_clause}");
    BlockSql { sql, params }
}

fn container_where(filter: &Filter, world: &str) -> (String, Vec<Value>) {
    let mut conditions: Vec<String> = Vec::new();
    let mut params: Vec<Value> = Vec::new();
    if !filter.global {
        conditions.push("w.name = ?".to_owned());
        params.push(Value::Text(
            filter.world.as_deref().unwrap_or(world).to_owned(),
        ));
    }
    if !filter.users.is_empty() {
        conditions.push(format!("u.name IN ({})", placeholders(filter.users.len())));
        params.extend(filter.users.iter().cloned().map(Value::Text));
    }
    if !filter.excluded_users.is_empty() {
        conditions.push(format!(
            "u.name NOT IN ({})",
            placeholders(filter.excluded_users.len())
        ));
        params.extend(filter.excluded_users.iter().cloned().map(Value::Text));
    }
    if let Some(since) = filter.since {
        conditions.push("c.timestamp >= ?".to_owned());
        params.push(Value::Integer(since));
    }
    if let Some(until) = filter.until {
        conditions.push("c.timestamp <= ?".to_owned());
        params.push(Value::Integer(until));
    }
    if let Some(area) = filter.radius {
        let radius = i64::from(area.radius);
        let height = i64::from(area.height.unwrap_or(area.radius));
        let x = i64::from(area.center.x);
        let y = i64::from(area.center.y);
        let z = i64::from(area.center.z);
        conditions
            .push("c.x BETWEEN ? AND ? AND c.y BETWEEN ? AND ? AND c.z BETWEEN ? AND ?".to_owned());
        params.extend([
            Value::Integer(x - radius),
            Value::Integer(x + radius),
            Value::Integer(y - height),
            Value::Integer(y + height),
            Value::Integer(z - radius),
            Value::Integer(z + radius),
        ]);
    }
    let selected: Vec<Action> = filter
        .actions
        .iter()
        .copied()
        .filter(|action| action.table() == Table::Container)
        .collect();
    if !filter.actions.is_empty() {
        if selected.is_empty() {
            conditions.push("0".to_owned());
        } else {
            conditions.push(format!("c.action IN ({})", placeholders(selected.len())));
            params.extend(
                selected
                    .iter()
                    .map(|action| Value::Integer(i64::from(action.code()))),
            );
        }
    }
    let excluded: Vec<Action> = filter
        .excluded_actions
        .iter()
        .copied()
        .filter(|action| action.table() == Table::Container)
        .collect();
    if !excluded.is_empty() {
        conditions.push(format!(
            "c.action NOT IN ({})",
            placeholders(excluded.len())
        ));
        params.extend(
            excluded
                .iter()
                .map(|action| Value::Integer(i64::from(action.code()))),
        );
    }
    if !filter.include_materials.is_empty() {
        conditions.push(format!(
            "(ma.name IN ({}))",
            placeholders(filter.include_materials.len())
        ));
        params.extend(filter.include_materials.iter().cloned().map(Value::Text));
    }
    if !filter.exclude_materials.is_empty() {
        conditions.push(format!(
            "(COALESCE(ma.name, '') NOT IN ({}))",
            placeholders(filter.exclude_materials.len())
        ));
        params.extend(filter.exclude_materials.iter().cloned().map(Value::Text));
    }
    let where_clause = if conditions.is_empty() {
        "1 = 1".to_owned()
    } else {
        conditions.join(" AND ")
    };
    (where_clause, params)
}

/// The table a filtered entity query reads: `entity_logs` joined back to its names.
const ENTITY_SELECT: &str = "SELECT e.id, e.timestamp, u.name, w.name, e.x, e.y, e.z, \
     e.action, e.entity_type, e.entity_nbt, e.rolled_back";
const ENTITY_FROM: &str = " FROM entity_logs e \
     JOIN users u ON u.id = e.user_id \
     JOIN worlds w ON w.id = e.world_id";

/// Build a filtered and paginated entity query, oldest first: the order a rollback applies them
/// in.
///
/// Spelled out here beside [`container_query_sql`] for the same reason: `query.rs` builds every
/// other filtered query and is outside this change's files. Keep the two in step.
fn entity_query_sql(filter: &Filter, world: &str, limit: u32, offset: u32) -> (String, Vec<Value>) {
    let (where_clause, mut params) = entity_where(filter, world);
    params.push(Value::Integer(i64::from(limit.max(1))));
    params.push(Value::Integer(i64::from(offset)));
    let sql = format!(
        "{ENTITY_SELECT}{ENTITY_FROM} WHERE {where_clause} \
         ORDER BY e.timestamp ASC, e.id ASC LIMIT ? OFFSET ?"
    );
    (sql, params)
}

fn count_entity_sql(filter: &Filter, world: &str) -> BlockSql {
    let (where_clause, params) = entity_where(filter, world);
    let sql = format!("SELECT COUNT(*){ENTITY_FROM} WHERE {where_clause}");
    BlockSql { sql, params }
}

fn entity_where(filter: &Filter, world: &str) -> (String, Vec<Value>) {
    let mut conditions: Vec<String> = Vec::new();
    let mut params: Vec<Value> = Vec::new();
    if !filter.global {
        conditions.push("w.name = ?".to_owned());
        params.push(Value::Text(
            filter.world.as_deref().unwrap_or(world).to_owned(),
        ));
    }
    if !filter.users.is_empty() {
        conditions.push(format!("u.name IN ({})", placeholders(filter.users.len())));
        params.extend(filter.users.iter().cloned().map(Value::Text));
    }
    if !filter.excluded_users.is_empty() {
        conditions.push(format!(
            "u.name NOT IN ({})",
            placeholders(filter.excluded_users.len())
        ));
        params.extend(filter.excluded_users.iter().cloned().map(Value::Text));
    }
    if let Some(since) = filter.since {
        conditions.push("e.timestamp >= ?".to_owned());
        params.push(Value::Integer(since));
    }
    if let Some(until) = filter.until {
        conditions.push("e.timestamp <= ?".to_owned());
        params.push(Value::Integer(until));
    }
    if let Some(area) = filter.radius {
        let radius = i64::from(area.radius);
        let height = i64::from(area.height.unwrap_or(area.radius));
        let x = i64::from(area.center.x);
        let y = i64::from(area.center.y);
        let z = i64::from(area.center.z);
        conditions
            .push("e.x BETWEEN ? AND ? AND e.y BETWEEN ? AND ? AND e.z BETWEEN ? AND ?".to_owned());
        params.extend([
            Value::Integer(x - radius),
            Value::Integer(x + radius),
            Value::Integer(y - height),
            Value::Integer(y + height),
            Value::Integer(z - radius),
            Value::Integer(z + radius),
        ]);
    }
    let selected: Vec<Action> = filter
        .actions
        .iter()
        .copied()
        .filter(|action| action.table() == Table::Entity)
        .collect();
    if !filter.actions.is_empty() {
        if selected.is_empty() {
            conditions.push("0".to_owned());
        } else {
            conditions.push(format!("e.action IN ({})", placeholders(selected.len())));
            params.extend(
                selected
                    .iter()
                    .map(|action| Value::Integer(i64::from(action.code()))),
            );
        }
    }
    let excluded: Vec<Action> = filter
        .excluded_actions
        .iter()
        .copied()
        .filter(|action| action.table() == Table::Entity)
        .collect();
    if !excluded.is_empty() {
        conditions.push(format!(
            "e.action NOT IN ({})",
            placeholders(excluded.len())
        ));
        params.extend(
            excluded
                .iter()
                .map(|action| Value::Integer(i64::from(action.code()))),
        );
    }
    let where_clause = if conditions.is_empty() {
        "1 = 1".to_owned()
    } else {
        conditions.join(" AND ")
    };
    (where_clause, params)
}

/// One `?` per value, for an `IN (...)` list.
fn placeholders(count: usize) -> String {
    let mut out = String::with_capacity(count.saturating_mul(3).saturating_sub(1));
    for index in 0..count {
        if index > 0 {
            out.push_str(", ");
        }
        out.push('?');
    }
    out
}

pub(super) fn read_block(row: &rusqlite::Row<'_>) -> rusqlite::Result<BlockRow> {
    Ok(BlockRow {
        id: row.get(0)?,
        timestamp: row.get(1)?,
        user: row.get(2)?,
        world: row.get(3)?,
        pos: Position::new(row.get(4)?, row.get(5)?, row.get(6)?),
        action: Action::from_code(row.get::<_, u8>(7)?),
        old_mat: row.get(8)?,
        old_nbt: row.get(9)?,
        new_mat: row.get(10)?,
        new_nbt: row.get(11)?,
        rolled_back: row.get::<_, bool>(12)?,
    })
}

pub(super) fn read_container(row: &rusqlite::Row<'_>) -> rusqlite::Result<ContainerRow> {
    Ok(ContainerRow {
        id: row.get(0)?,
        timestamp: row.get(1)?,
        user: row.get(2)?,
        world: row.get(3)?,
        pos: Position::new(row.get(4)?, row.get(5)?, row.get(6)?),
        action: Action::from_code(row.get::<_, u8>(7)?),
        material: row.get(8)?,
        amount: row.get(9)?,
        item_nbt: row.get(10)?,
        rolled_back: row.get::<_, bool>(11)?,
    })
}

fn read_entity(row: &rusqlite::Row<'_>) -> rusqlite::Result<EntityRow> {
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

fn read_message(row: &rusqlite::Row<'_>) -> rusqlite::Result<MessageRow> {
    Ok(MessageRow {
        id: row.get(0)?,
        timestamp: row.get(1)?,
        user: row.get(2)?,
        world: row.get(3)?,
        pos: Position::new(row.get(4)?, row.get(5)?, row.get(6)?),
        action: Action::from_code(row.get::<_, u8>(7)?),
        message: row.get(8)?,
        rolled_back: row.get::<_, bool>(9)?,
    })
}

pub(super) fn read_item(row: &rusqlite::Row<'_>) -> rusqlite::Result<ItemRow> {
    Ok(ItemRow {
        id: row.get(0)?,
        timestamp: row.get(1)?,
        user: row.get(2)?,
        world: row.get(3)?,
        pos: Position::new(row.get(4)?, row.get(5)?, row.get(6)?),
        action: Action::from_code(row.get::<_, u8>(7)?),
        material: row.get(8)?,
        amount: row.get(9)?,
        item_nbt: row.get(10)?,
        rolled_back: row.get::<_, bool>(11)?,
    })
}

fn read_session(row: &rusqlite::Row<'_>) -> rusqlite::Result<SessionRow> {
    Ok(SessionRow {
        id: row.get(0)?,
        timestamp: row.get(1)?,
        user: row.get(2)?,
        action: Action::from_code(row.get::<_, u8>(3)?),
        rolled_back: row.get::<_, bool>(4)?,
    })
}

fn read_username(row: &rusqlite::Row<'_>) -> rusqlite::Result<UsernameRow> {
    Ok(UsernameRow {
        id: row.get(0)?,
        timestamp: row.get(1)?,
        user: row.get(2)?,
        old_name: row.get(3)?,
        new_name: row.get(4)?,
    })
}

#[cfg(test)]
mod tests {
    use super::super::block;
    use super::*;
    use crate::types::{
        BlockRecord, ContainerRecord, EntityRecord, ItemRecord, LogEvent, MessageRecord,
        SessionRecord, UsernameRecord,
    };

    #[test]
    fn filters_select_time_user_action_and_material_without_touching_other_rows() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        let mut events = Vec::new();
        for (index, (user, old, new)) in [
            ("Alice", "minecraft:air", "minecraft:stone"),
            ("Bob", "minecraft:air", "minecraft:dirt"),
            ("Alice", "minecraft:stone", "minecraft:air"),
        ]
        .into_iter()
        .enumerate()
        {
            let mut record = BlockRecord::new(
                user,
                "minecraft:overworld",
                Position::new(index as i32, 64, 0),
                Action::BlockPlace,
            );
            record.timestamp = 1_000 + index as i64;
            record.old_mat = Some(old.to_owned());
            record.new_mat = Some(new.to_owned());
            events.push(LogEvent::Block(record));
        }
        store.insert_batch(&events).unwrap();

        let mut filter = Filter::default();
        filter.users.push("Alice".to_owned());
        filter.actions.push(Action::BlockPlace);
        let rows = store
            .query_blocks("minecraft:overworld", &filter, Order::NewestFirst, 10, 0)
            .unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].user, "Alice");
        assert_eq!(rows[0].pos.x, 2, "newest first");

        let mut filter = Filter::default();
        filter.include_materials.push("minecraft:dirt".to_owned());
        let rows = store
            .query_blocks("minecraft:overworld", &filter, Order::OldestFirst, 10, 0)
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].user, "Bob");

        let filter = Filter {
            since: Some(1_001),
            ..Default::default()
        };
        let rows = store
            .query_blocks("minecraft:overworld", &filter, Order::OldestFirst, 10, 0)
            .unwrap();
        assert_eq!(rows.len(), 2);
    }

    #[test]
    fn count_and_summary_group_only_the_rows_the_filter_matches() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        let mut events = Vec::new();
        for (user, new) in [
            ("Alice", "minecraft:stone"),
            ("Bob", "minecraft:stone"),
            ("Alice", "minecraft:dirt"),
        ] {
            let mut record = BlockRecord::new(
                user,
                "minecraft:overworld",
                Position::new(0, 64, 0),
                Action::BlockPlace,
            );
            record.timestamp = 1_000;
            record.new_mat = Some(new.to_owned());
            events.push(LogEvent::Block(record));
        }
        store.insert_batch(&events).unwrap();

        let mut filter = Filter::default();
        filter.excluded_users.push("Bob".to_owned());
        assert_eq!(
            store.count_blocks("minecraft:overworld", &filter).unwrap(),
            2,
            "Bob's row is excluded"
        );
        assert_eq!(
            store
                .summarize_blocks("minecraft:overworld", &filter)
                .unwrap(),
            vec![("Alice".to_owned(), 2)]
        );

        let mut filter = Filter::default();
        filter.include_materials.push("minecraft:stone".to_owned());
        assert_eq!(
            store.count_blocks("minecraft:overworld", &filter).unwrap(),
            2
        );
        assert_eq!(
            store
                .summarize_blocks("minecraft:overworld", &filter)
                .unwrap(),
            vec![("Alice".to_owned(), 1), ("Bob".to_owned(), 1)]
        );
    }

    #[test]
    fn pagination_walks_the_history_without_repeating_a_row() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        let mut events = Vec::new();
        for index in 0..5 {
            let mut record = BlockRecord::new(
                "Alice",
                "minecraft:overworld",
                Position::new(0, 64, 0),
                Action::BlockPlace,
            );
            record.timestamp = 1_000 + index;
            events.push(LogEvent::Block(record));
        }
        store.insert_batch(&events).unwrap();
        let page = store
            .block_at("minecraft:overworld", Position::new(0, 64, 0), 2, 0)
            .unwrap();
        let next = store
            .block_at("minecraft:overworld", Position::new(0, 64, 0), 2, 2)
            .unwrap();
        assert_eq!(page.len(), 2);
        assert_eq!(next.len(), 2);
        assert_ne!(page[0].id, next[0].id);
    }

    #[test]
    fn container_and_entity_rows_keep_their_own_columns() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        let mut container = ContainerRecord::new(
            "Alice",
            "minecraft:overworld",
            Position::new(4, 65, 4),
            Action::ContainerRemove,
            "minecraft:diamond",
            -3,
        );
        container.item_nbt = Some("{Damage:0}".to_owned());
        let mut entity = EntityRecord::new(
            "Alice",
            "minecraft:overworld",
            Position::new(4, 65, 4),
            Action::EntityKill,
            "minecraft:villager",
        );
        entity.timestamp = 1_000;
        store
            .insert_batch(&[LogEvent::Container(container), LogEvent::Entity(entity)])
            .unwrap();
        let containers = store
            .containers_at("minecraft:overworld", Position::new(4, 65, 4), 10, 0)
            .unwrap();
        assert_eq!(containers.len(), 1);
        assert_eq!(containers[0].material, "minecraft:diamond");
        assert_eq!(containers[0].amount, -3);
        assert_eq!(containers[0].item_nbt.as_deref(), Some("{Damage:0}"));
        let entities = store
            .entities_at("minecraft:overworld", Position::new(4, 65, 4), 10, 0)
            .unwrap();
        assert_eq!(entities.len(), 1);
        assert_eq!(entities[0].entity_type, "minecraft:villager");
    }

    #[test]
    fn message_item_session_and_username_rows_keep_their_own_columns() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        let here = Position::new(1, 70, 1);
        let mut message = MessageRecord::new(
            "Alice",
            "minecraft:overworld",
            here,
            Action::Chat,
            "hello there",
        );
        message.timestamp = 1_000;
        let mut item = ItemRecord::new(
            "Alice",
            "minecraft:overworld",
            here,
            Action::ItemAdd,
            "minecraft:diamond",
            2,
        );
        item.timestamp = 1_001;
        item.item_nbt = Some("{Damage:0}".to_owned());
        let mut login = SessionRecord::new("Alice", Action::SessionLogin);
        login.timestamp = 1_002;
        let mut username = UsernameRecord::new("Alice", "AliceOld", "Alice");
        username.timestamp = 1_003;
        store
            .insert_batch(&[
                LogEvent::Message(message),
                LogEvent::Item(item),
                LogEvent::Session(login),
                LogEvent::Username(username),
            ])
            .unwrap();

        let counts = store.row_counts().unwrap();
        assert_eq!(
            (
                counts.messages,
                counts.items,
                counts.sessions,
                counts.usernames
            ),
            (1, 1, 1, 1)
        );

        let messages = store
            .messages_at("minecraft:overworld", here, 10, 0)
            .unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].message, "hello there");
        assert_eq!(messages[0].action, Action::Chat);
        assert!(!messages[0].rolled_back);

        let items = store.items_at("minecraft:overworld", here, 10, 0).unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].material, "minecraft:diamond");
        assert_eq!(items[0].amount, 2);
        assert_eq!(items[0].item_nbt.as_deref(), Some("{Damage:0}"));

        let sessions = store
            .query_sessions(&Filter::default(), Order::NewestFirst, 10, 0)
            .unwrap();
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].user, "Alice");
        assert_eq!(sessions[0].action, Action::SessionLogin);

        let usernames = store
            .query_usernames(&Filter::default(), Order::NewestFirst, 10, 0)
            .unwrap();
        assert_eq!(usernames.len(), 1);
        assert_eq!(usernames[0].user, "Alice");
        assert_eq!(usernames[0].old_name, "AliceOld");
        assert_eq!(usernames[0].new_name, "Alice");

        let mut filter = Filter::default();
        filter
            .include_materials
            .push("minecraft:diamond".to_owned());
        assert_eq!(
            store
                .query_items("minecraft:overworld", &filter, Order::NewestFirst, 10, 0)
                .unwrap()
                .len(),
            1
        );
        let mut filter = Filter::default();
        filter.include_materials.push("minecraft:dirt".to_owned());
        assert!(
            store
                .query_items("minecraft:overworld", &filter, Order::NewestFirst, 10, 0)
                .unwrap()
                .is_empty()
        );

        let mut filter = Filter::default();
        filter.users.push("Bob".to_owned());
        assert!(
            store
                .query_sessions(&filter, Order::NewestFirst, 10, 0)
                .unwrap()
                .is_empty()
        );
        assert!(
            store
                .query_usernames(&filter, Order::NewestFirst, 10, 0)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn a_message_prefix_filter_includes_and_excludes_with_literal_wildcards() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        let here = Position::new(0, 64, 0);
        for (index, text) in [
            "hello world",
            "hello there",
            "100% done",
            "1000 done",
            "under_score",
            "underXscore",
        ]
        .into_iter()
        .enumerate()
        {
            let mut record =
                MessageRecord::new("Alice", "minecraft:overworld", here, Action::Chat, text);
            record.timestamp = 1_000 + index as i64;
            store.insert_batch(&[LogEvent::Message(record)]).unwrap();
        }

        let query = |filter: Filter| {
            store
                .query_messages("minecraft:overworld", &filter, Order::OldestFirst, 10, 0)
                .unwrap()
                .into_iter()
                .map(|row| row.message)
                .collect::<Vec<_>>()
        };

        let mut filter = Filter::default();
        filter.message_filter.include.push("hello".to_owned());
        assert_eq!(query(filter), vec!["hello world", "hello there"]);

        let mut filter = Filter::default();
        filter.message_filter.include.push("hello".to_owned());
        filter.message_filter.exclude.push("hello t".to_owned());
        assert_eq!(query(filter), vec!["hello world"]);

        let mut filter = Filter::default();
        filter.message_filter.include.push("100%".to_owned());
        assert_eq!(query(filter), vec!["100% done"], "`%` matches itself");

        let mut filter = Filter::default();
        filter.message_filter.include.push("under_".to_owned());
        assert_eq!(query(filter), vec!["under_score"], "`_` matches itself");

        let mut filter = Filter::default();
        filter.message_filter.exclude.push("hello".to_owned());
        assert_eq!(
            query(filter),
            vec!["100% done", "1000 done", "under_score", "underXscore"]
        );
    }

    #[test]
    fn a_filtered_container_query_pages_in_apply_order_and_respects_the_filter() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        let here = Position::new(4, 65, 4);
        let elsewhere = Position::new(9, 65, 9);
        let mut events = Vec::new();
        for (index, (user, pos, action, material, amount)) in [
            ("Alice", here, Action::ContainerAdd, "minecraft:stone", 3),
            (
                "Bob",
                elsewhere,
                Action::ContainerRemove,
                "minecraft:dirt",
                -1,
            ),
            ("Alice", here, Action::ContainerAdd, "minecraft:stone", 2),
            ("Bob", elsewhere, Action::ContainerAdd, "minecraft:dirt", 4),
            (
                "Alice",
                here,
                Action::ContainerRemove,
                "minecraft:stone",
                -1,
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let mut record =
                ContainerRecord::new(user, "minecraft:overworld", pos, action, material, amount);
            record.timestamp = 1_000 + index as i64;
            events.push(LogEvent::Container(record));
        }
        store.insert_batch(&events).unwrap();

        // A move replays container rows oldest first, so the query orders by time and id.
        let all = store
            .query_containers(&Filter::default(), "minecraft:overworld", 0, 10)
            .unwrap();
        assert_eq!(all.len(), 5);
        assert_eq!(all[0].timestamp, 1_000);
        assert_eq!(all[4].timestamp, 1_004);

        // Paging walks the history without repeating or skipping a row.
        let first = store
            .query_containers(&Filter::default(), "minecraft:overworld", 0, 2)
            .unwrap();
        let second = store
            .query_containers(&Filter::default(), "minecraft:overworld", 2, 2)
            .unwrap();
        assert_eq!((first.len(), second.len()), (2, 2));
        assert!(first.iter().all(|row| row.id < second[0].id));

        // User, action and material narrow the same query.
        let mut filter = Filter::default();
        filter.actions.push(Action::ContainerAdd);
        filter.users.push("Alice".to_owned());
        filter.include_materials.push("minecraft:stone".to_owned());
        let rows = store
            .query_containers(&filter, "minecraft:overworld", 0, 10)
            .unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|row| row.action == Action::ContainerAdd));
        assert!(rows.iter().all(|row| row.user == "Alice"));

        // An action of another table selects no container row at all.
        let mut filter = Filter::default();
        filter.actions.push(Action::BlockBreak);
        assert!(
            store
                .query_containers(&filter, "minecraft:overworld", 0, 10)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn a_filtered_entity_query_pages_in_apply_order_and_respects_the_filter() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        let here = Position::new(4, 65, 4);
        let elsewhere = Position::new(9, 65, 9);
        let mut events = Vec::new();
        for (index, (user, pos, action, entity_type)) in [
            ("Alice", here, Action::EntitySpawn, "minecraft:villager"),
            ("Bob", elsewhere, Action::EntityKill, "minecraft:cow"),
            ("Alice", here, Action::EntitySpawn, "minecraft:pig"),
        ]
        .into_iter()
        .enumerate()
        {
            let mut record =
                EntityRecord::new(user, "minecraft:overworld", pos, action, entity_type);
            record.timestamp = 1_000 + index as i64;
            events.push(LogEvent::Entity(record));
        }
        store.insert_batch(&events).unwrap();

        // A rollback replays entity rows oldest first, so the query orders by time and id.
        let all = store
            .query_entities(&Filter::default(), "minecraft:overworld", 0, 10)
            .unwrap();
        assert_eq!(all.len(), 3);
        assert_eq!(all[0].timestamp, 1_000);
        assert_eq!(all[2].timestamp, 1_002);

        // Paging walks the history without repeating or skipping a row.
        let first = store
            .query_entities(&Filter::default(), "minecraft:overworld", 0, 2)
            .unwrap();
        let second = store
            .query_entities(&Filter::default(), "minecraft:overworld", 2, 2)
            .unwrap();
        assert_eq!((first.len(), second.len()), (2, 1));
        assert!(first.iter().all(|row| row.id < second[0].id));

        // The user and action filters narrow the same query.
        let mut filter = Filter::default();
        filter.users.push("Alice".to_owned());
        filter.actions.push(Action::EntitySpawn);
        let rows = store
            .query_entities(&filter, "minecraft:overworld", 0, 10)
            .unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|row| row.user == "Alice"));
        assert!(rows.iter().all(|row| row.action == Action::EntitySpawn));

        // An action of another table selects no entity row at all.
        let mut filter = Filter::default();
        filter.actions.push(Action::BlockBreak);
        assert!(
            store
                .query_entities(&filter, "minecraft:overworld", 0, 10)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn an_action_filter_from_another_table_matches_nothing() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        let here = Position::new(0, 64, 0);
        let mut message =
            MessageRecord::new("Alice", "minecraft:overworld", here, Action::Chat, "hi");
        message.timestamp = 1_000;
        let mut chat_filter = Filter::default();
        chat_filter.actions.push(Action::Chat);
        let mut block_filter = Filter::default();
        block_filter.actions.push(Action::BlockBreak);
        store
            .insert_batch(&[
                LogEvent::Message(message),
                block(
                    "Alice",
                    "minecraft:overworld",
                    here,
                    "minecraft:air",
                    "minecraft:stone",
                ),
            ])
            .unwrap();

        assert_eq!(
            store
                .query_messages(
                    "minecraft:overworld",
                    &chat_filter,
                    Order::NewestFirst,
                    10,
                    0
                )
                .unwrap()
                .len(),
            1
        );
        assert!(
            store
                .query_messages(
                    "minecraft:overworld",
                    &block_filter,
                    Order::NewestFirst,
                    10,
                    0
                )
                .unwrap()
                .is_empty(),
            "a block action cannot select a message row"
        );
        assert!(
            store
                .query_blocks(
                    "minecraft:overworld",
                    &chat_filter,
                    Order::NewestFirst,
                    10,
                    0
                )
                .unwrap()
                .is_empty(),
            "a message action cannot select a block row"
        );
        assert!(
            store
                .query_sessions(&chat_filter, Order::NewestFirst, 10, 0)
                .unwrap()
                .is_empty(),
            "a message action cannot select a session row"
        );
        assert!(
            store
                .query_usernames(&chat_filter, Order::NewestFirst, 10, 0)
                .unwrap()
                .is_empty(),
            "a message action cannot select a username row"
        );
    }
}
