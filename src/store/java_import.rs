//! Importing a Java CoreProtect SQLite database into a Sunrise store.

use std::collections::HashMap;
use std::path::Path;

use rusqlite::types::ValueRef;
use rusqlite::{
    Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior, params,
};

use crate::types::Action;

/// How many rows an import copied from a Java CoreProtect database.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct JavaImportStats {
    pub worlds: u64,
    pub users: u64,
    pub materials: u64,
    pub blocks: u64,
    pub containers: u64,
}

const REQUIRED_TABLES: [&str; 4] = ["co_world", "co_user", "co_material_map", "co_block"];

/// Copy worlds, users, materials, blocks and (when present) containers from `source_path`.
pub fn import_java_coreprotect_db(
    source_path: &Path,
    dest_conn: &mut Connection,
) -> Result<JavaImportStats, String> {
    let source = Connection::open_with_flags(source_path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(|error| {
            format!(
                "cannot open Java CoreProtect database {}: {error}",
                source_path.display()
            )
        })?;

    for table in REQUIRED_TABLES {
        if !table_exists(&source, table)? {
            return Err(format!(
                "not a Java CoreProtect database: missing table `{table}`"
            ));
        }
    }
    let has_containers = table_exists(&source, "co_container")?;

    super::migrate::migrate(dest_conn)
        .map_err(|error| format!("destination database is not usable: {error}"))?;

    let worlds = read_named_rows(&source, "co_world", "world")?;
    let users = read_named_rows(&source, "co_user", "user")?;
    let materials: Vec<(i64, String)> = read_named_rows(&source, "co_material_map", "material")?
        .into_iter()
        .map(|(id, name)| (id, normalize_material(&name)))
        .collect();

    let transaction = dest_conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|error| format!("cannot start destination transaction: {error}"))?;

    let (world_ids, imported_worlds) = import_names(&transaction, "worlds", &worlds)?;
    let (user_ids, imported_users) = import_names(&transaction, "users", &users)?;
    let (material_ids, imported_materials) = import_names(&transaction, "materials", &materials)?;

    let blocks = import_blocks(&source, &transaction, &world_ids, &user_ids, &material_ids)?;
    let containers = if has_containers {
        import_containers(&source, &transaction, &world_ids, &user_ids, &material_ids)?
    } else {
        0
    };

    transaction
        .commit()
        .map_err(|error| format!("cannot commit import transaction: {error}"))?;

    Ok(JavaImportStats {
        worlds: imported_worlds,
        users: imported_users,
        materials: imported_materials,
        blocks,
        containers,
    })
}

fn table_exists(conn: &Connection, table: &str) -> Result<bool, String> {
    conn.query_row(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1",
        [table],
        |_| Ok(()),
    )
    .optional()
    .map(|row| row.is_some())
    .map_err(|error| format!("cannot inspect database schema: {error}"))
}

fn read_named_rows(
    source: &Connection,
    table: &str,
    name_column: &str,
) -> Result<Vec<(i64, String)>, String> {
    let sql = format!("SELECT id, {name_column} FROM {table} ORDER BY id");
    let mut statement = source
        .prepare(&sql)
        .map_err(|error| format!("cannot read {table}: {error}"))?;
    let rows = statement
        .query_map([], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(|error| format!("cannot read {table}: {error}"))?;
    rows.collect::<Result<Vec<_>, _>>()
        .map_err(|error| format!("cannot read {table}: {error}"))
}

fn normalize_material(name: &str) -> String {
    let trimmed = name.trim();
    if trimmed.contains(':') {
        trimmed.to_ascii_lowercase()
    } else {
        format!("minecraft:{}", trimmed.to_ascii_lowercase())
    }
}

fn import_names(
    transaction: &Transaction<'_>,
    table: &'static str,
    rows: &[(i64, String)],
) -> Result<(HashMap<i64, i64>, u64), String> {
    let insert_sql = format!("INSERT OR IGNORE INTO {table} (name) VALUES (?1)");
    let select_sql = format!("SELECT id FROM {table} WHERE name = ?1");
    let mut insert = transaction
        .prepare(&insert_sql)
        .map_err(|error| format!("cannot prepare {table} insert: {error}"))?;
    let mut select = transaction
        .prepare(&select_sql)
        .map_err(|error| format!("cannot prepare {table} lookup: {error}"))?;

    let mut ids = HashMap::with_capacity(rows.len());
    let mut inserted = 0u64;
    for (source_id, name) in rows {
        let changed = insert
            .execute(params![name])
            .map_err(|error| format!("cannot insert {table} row `{name}`: {error}"))?;
        if changed > 0 {
            inserted += 1;
        }
        let dest_id: i64 = select
            .query_row(params![name], |row| row.get(0))
            .map_err(|error| format!("cannot read back {table} row `{name}`: {error}"))?;
        ids.insert(*source_id, dest_id);
    }
    Ok((ids, inserted))
}

fn import_blocks(
    source: &Connection,
    transaction: &Transaction<'_>,
    world_ids: &HashMap<i64, i64>,
    user_ids: &HashMap<i64, i64>,
    material_ids: &HashMap<i64, i64>,
) -> Result<u64, String> {
    let mut statement = source
        .prepare(
            "SELECT time, user, wid, x, y, z, type, action, rolled_back \
             FROM co_block ORDER BY rowid",
        )
        .map_err(|error| format!("cannot read co_block: {error}"))?;
    let mut rows = statement
        .query([])
        .map_err(|error| format!("cannot read co_block: {error}"))?;

    let mut insert = transaction
        .prepare(
            "INSERT INTO block_logs \
             (timestamp, user_id, world_id, x, y, z, action, old_mat, old_nbt, new_mat, new_nbt, rolled_back) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, NULL, ?9, NULL, ?10)",
        )
        .map_err(|error| format!("cannot prepare block_logs insert: {error}"))?;

    let mut imported = 0u64;
    while let Some(row) = rows
        .next()
        .map_err(|error| format!("cannot read co_block row: {error}"))?
    {
        let timestamp: i64 = row
            .get(0)
            .map_err(|error| format!("bad co_block row: {error}"))?;
        let source_user: i64 = row
            .get(1)
            .map_err(|error| format!("bad co_block row: {error}"))?;
        let source_world: i64 = row
            .get(2)
            .map_err(|error| format!("bad co_block row: {error}"))?;
        let x: i64 = row
            .get(3)
            .map_err(|error| format!("bad co_block row: {error}"))?;
        let y: i64 = row
            .get(4)
            .map_err(|error| format!("bad co_block row: {error}"))?;
        let z: i64 = row
            .get(5)
            .map_err(|error| format!("bad co_block row: {error}"))?;
        let source_material: Option<i64> = row
            .get(6)
            .map_err(|error| format!("bad co_block row: {error}"))?;
        let java_action: i64 = row
            .get(7)
            .map_err(|error| format!("bad co_block row: {error}"))?;
        let rolled_back: Option<i64> = row
            .get(8)
            .map_err(|error| format!("bad co_block row: {error}"))?;

        let user_id = *user_ids
            .get(&source_user)
            .ok_or_else(|| format!("co_block references unknown user id {source_user}"))?;
        let world_id = *world_ids
            .get(&source_world)
            .ok_or_else(|| format!("co_block references unknown world id {source_world}"))?;
        let material_id = source_material.and_then(|id| material_ids.get(&id).copied());
        let (action, old_mat, new_mat) = map_block_action(java_action, material_id);

        insert
            .execute(params![
                timestamp,
                user_id,
                world_id,
                x,
                y,
                z,
                action,
                old_mat,
                new_mat,
                i64::from(rolled_back.unwrap_or(0) != 0),
            ])
            .map_err(|error| format!("cannot insert block_logs row: {error}"))?;
        imported += 1;
    }
    Ok(imported)
}

fn map_block_action(java_action: i64, material: Option<i64>) -> (i64, Option<i64>, Option<i64>) {
    match java_action {
        0 => (i64::from(Action::BlockBreak.code()), material, None),
        1 => (i64::from(Action::BlockPlace.code()), None, material),
        2 => (i64::from(Action::Click.code()), material, material),
        _ => (i64::from(Action::Unknown.code()), material, material),
    }
}

fn import_containers(
    source: &Connection,
    transaction: &Transaction<'_>,
    world_ids: &HashMap<i64, i64>,
    user_ids: &HashMap<i64, i64>,
    material_ids: &HashMap<i64, i64>,
) -> Result<u64, String> {
    let mut statement = source
        .prepare(
            "SELECT time, user, wid, x, y, z, type, amount, metadata, action, rolled_back \
             FROM co_container ORDER BY rowid",
        )
        .map_err(|error| format!("cannot read co_container: {error}"))?;
    let mut rows = statement
        .query([])
        .map_err(|error| format!("cannot read co_container: {error}"))?;

    let mut insert = transaction
        .prepare(
            "INSERT INTO container_logs \
             (timestamp, user_id, world_id, x, y, z, action, material_id, amount, item_nbt, rolled_back) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        )
        .map_err(|error| format!("cannot prepare container_logs insert: {error}"))?;

    let mut imported = 0u64;
    while let Some(row) = rows
        .next()
        .map_err(|error| format!("cannot read co_container row: {error}"))?
    {
        let timestamp: i64 = row
            .get(0)
            .map_err(|error| format!("bad co_container row: {error}"))?;
        let source_user: i64 = row
            .get(1)
            .map_err(|error| format!("bad co_container row: {error}"))?;
        let source_world: i64 = row
            .get(2)
            .map_err(|error| format!("bad co_container row: {error}"))?;
        let x: i64 = row
            .get(3)
            .map_err(|error| format!("bad co_container row: {error}"))?;
        let y: i64 = row
            .get(4)
            .map_err(|error| format!("bad co_container row: {error}"))?;
        let z: i64 = row
            .get(5)
            .map_err(|error| format!("bad co_container row: {error}"))?;
        let source_material: i64 = row
            .get(6)
            .map_err(|error| format!("bad co_container row: {error}"))?;
        let amount: Option<i64> = row
            .get(7)
            .map_err(|error| format!("bad co_container row: {error}"))?;
        let item_nbt = match row
            .get_ref(8)
            .map_err(|error| format!("bad co_container row: {error}"))?
        {
            ValueRef::Null => None,
            ValueRef::Text(bytes) => Some(String::from_utf8_lossy(bytes).into_owned()),
            ValueRef::Blob(bytes) => Some(String::from_utf8_lossy(bytes).into_owned()),
            _ => None,
        };
        let java_action: i64 = row
            .get(9)
            .map_err(|error| format!("bad co_container row: {error}"))?;
        let rolled_back: Option<i64> = row
            .get(10)
            .map_err(|error| format!("bad co_container row: {error}"))?;

        let user_id = *user_ids
            .get(&source_user)
            .ok_or_else(|| format!("co_container references unknown user id {source_user}"))?;
        let world_id = *world_ids
            .get(&source_world)
            .ok_or_else(|| format!("co_container references unknown world id {source_world}"))?;
        let material_id = *material_ids.get(&source_material).ok_or_else(|| {
            format!("co_container references unknown material id {source_material}")
        })?;
        let add = java_action == 1;
        let action = if add {
            Action::ContainerAdd
        } else {
            Action::ContainerRemove
        };
        let signed_amount = if add {
            amount.unwrap_or(0).abs()
        } else {
            -amount.unwrap_or(0).abs()
        };

        insert
            .execute(params![
                timestamp,
                user_id,
                world_id,
                x,
                y,
                z,
                i64::from(action.code()),
                material_id,
                signed_amount,
                item_nbt.as_deref(),
                i64::from(rolled_back.unwrap_or(0) != 0),
            ])
            .map_err(|error| format!("cannot insert container_logs row: {error}"))?;
        imported += 1;
    }
    Ok(imported)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    use rusqlite::Connection;

    use super::*;

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

    fn temp_dir() -> PathBuf {
        let unique = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "sunrise-coreprotect-java-import-{}-{unique}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn create_java_source(path: &Path, with_containers: bool) {
        let conn = Connection::open(path).unwrap();
        let mut schema = String::from(
            "CREATE TABLE co_world (id INTEGER PRIMARY KEY, world TEXT);
             CREATE TABLE co_user (id INTEGER PRIMARY KEY, user TEXT, uuid TEXT);
             CREATE TABLE co_material_map (id INTEGER PRIMARY KEY, material TEXT);
             CREATE TABLE co_block (
                 row INTEGER PRIMARY KEY, time INTEGER, user INTEGER, wid INTEGER,
                 x INTEGER, y INTEGER, z INTEGER, type INTEGER, data INTEGER,
                 meta BLOB, blockdata BLOB, action INTEGER, rolled_back INTEGER
             );
             INSERT INTO co_world (id, world) VALUES
                 (1, 'minecraft:overworld'), (2, 'minecraft:the_nether');
             INSERT INTO co_user (id, user, uuid) VALUES
                 (1, 'Alice', NULL), (2, '#tnt', NULL);
             INSERT INTO co_material_map (id, material) VALUES
                 (1, 'minecraft:stone'), (2, 'STONE'),
                 (3, 'minecraft:dirt'), (4, 'minecraft:oak_planks');
             INSERT INTO co_block
                 (row, time, user, wid, x, y, z, type, data, meta, blockdata, action, rolled_back)
             VALUES
                 (1, 1000, 1, 1, 10, 64, 20, 1, 0, NULL, NULL, 0, 0),
                 (2, 1001, 1, 1, 10, 64, 20, 3, 0, NULL, NULL, 1, 0),
                 (3, 1002, 2, 2, -5, 70, 8, 4, 0, NULL, NULL, 0, 1),
                 (4, 1003, 1, 1, 10, 64, 20, 1, 0, NULL, NULL, 2, 0);
            ",
        );
        if with_containers {
            schema.push_str(
                "CREATE TABLE co_container (
                     row INTEGER PRIMARY KEY, time INTEGER, user INTEGER, wid INTEGER,
                     x INTEGER, y INTEGER, z INTEGER, type INTEGER, data INTEGER,
                     amount INTEGER, metadata BLOB, action INTEGER, rolled_back INTEGER
                 );
                 INSERT INTO co_container
                     (row, time, user, wid, x, y, z, type, data, amount, metadata, action, rolled_back)
                 VALUES
                     (1, 2000, 1, 1, 3, 65, 4, 4, 0, 4, X'6e6274', 1, 0),
                     (2, 2001, 1, 1, 3, 65, 4, 4, 0, 2, NULL, 0, 0);
                ",
            );
        }
        conn.execute_batch(&schema).unwrap();
    }

    #[test]
    fn imports_a_java_coreprotect_database() {
        let dir = temp_dir();
        let path = dir.join("java.db");
        create_java_source(&path, true);

        let mut dest = Connection::open_in_memory().unwrap();
        let stats = import_java_coreprotect_db(&path, &mut dest).unwrap();
        assert_eq!(
            stats,
            JavaImportStats {
                worlds: 2,
                users: 2,
                materials: 3,
                blocks: 4,
                containers: 2,
            }
        );

        let mut worlds = dest
            .prepare("SELECT name FROM worlds ORDER BY name")
            .unwrap();
        let world_names: Vec<String> = worlds
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(
            world_names,
            vec![
                "minecraft:overworld".to_owned(),
                "minecraft:the_nether".to_owned()
            ]
        );

        let mut users = dest
            .prepare("SELECT name FROM users ORDER BY name")
            .unwrap();
        let user_names: Vec<String> = users
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(user_names, vec!["#tnt".to_owned(), "Alice".to_owned()]);

        let mut materials = dest
            .prepare("SELECT name FROM materials ORDER BY name")
            .unwrap();
        let material_names: Vec<String> = materials
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(
            material_names,
            vec![
                "minecraft:dirt".to_owned(),
                "minecraft:oak_planks".to_owned(),
                "minecraft:stone".to_owned(),
            ]
        );

        let mut blocks = dest
            .prepare(
                "SELECT b.timestamp, u.name, w.name, b.x, b.y, b.z, b.action, \
                        mo.name, mn.name, b.rolled_back \
                 FROM block_logs b \
                 JOIN users u ON u.id = b.user_id \
                 JOIN worlds w ON w.id = b.world_id \
                 LEFT JOIN materials mo ON mo.id = b.old_mat \
                 LEFT JOIN materials mn ON mn.id = b.new_mat \
                 ORDER BY b.timestamp",
            )
            .unwrap();
        type BlockJoined = (
            i64,
            String,
            String,
            i64,
            i64,
            i64,
            i64,
            Option<String>,
            Option<String>,
            bool,
        );
        let block_rows: Vec<BlockJoined> = blocks
            .query_map([], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                    row.get(7)?,
                    row.get(8)?,
                    row.get(9)?,
                ))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(
            block_rows[0],
            (
                1000,
                "Alice".to_owned(),
                "minecraft:overworld".to_owned(),
                10,
                64,
                20,
                1,
                Some("minecraft:stone".to_owned()),
                None,
                false,
            )
        );
        assert_eq!(
            block_rows[1],
            (
                1001,
                "Alice".to_owned(),
                "minecraft:overworld".to_owned(),
                10,
                64,
                20,
                2,
                None,
                Some("minecraft:dirt".to_owned()),
                false,
            )
        );
        assert_eq!(
            block_rows[2],
            (
                1002,
                "#tnt".to_owned(),
                "minecraft:the_nether".to_owned(),
                -5,
                70,
                8,
                1,
                Some("minecraft:oak_planks".to_owned()),
                None,
                true,
            )
        );
        assert_eq!(
            block_rows[3],
            (
                1003,
                "Alice".to_owned(),
                "minecraft:overworld".to_owned(),
                10,
                64,
                20,
                53,
                Some("minecraft:stone".to_owned()),
                Some("minecraft:stone".to_owned()),
                false,
            )
        );

        let mut containers = dest
            .prepare(
                "SELECT c.timestamp, u.name, w.name, c.action, m.name, c.amount, c.item_nbt, c.rolled_back \
                 FROM container_logs c \
                 JOIN users u ON u.id = c.user_id \
                 JOIN worlds w ON w.id = c.world_id \
                 JOIN materials m ON m.id = c.material_id \
                 ORDER BY c.timestamp",
            )
            .unwrap();
        type ContainerJoined = (i64, String, String, i64, String, i64, Option<String>, bool);
        let container_rows: Vec<ContainerJoined> = containers
            .query_map([], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                    row.get(7)?,
                ))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(
            container_rows,
            vec![
                (
                    2000,
                    "Alice".to_owned(),
                    "minecraft:overworld".to_owned(),
                    11,
                    "minecraft:oak_planks".to_owned(),
                    4,
                    Some("nbt".to_owned()),
                    false,
                ),
                (
                    2001,
                    "Alice".to_owned(),
                    "minecraft:overworld".to_owned(),
                    12,
                    "minecraft:oak_planks".to_owned(),
                    -2,
                    None,
                    false,
                ),
            ]
        );

        drop(containers);
        drop(blocks);
        drop(materials);
        drop(users);
        drop(worlds);
        drop(dest);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn imports_without_the_optional_container_table() {
        let dir = temp_dir();
        let path = dir.join("java.db");
        create_java_source(&path, false);

        let mut dest = Connection::open_in_memory().unwrap();
        let stats = import_java_coreprotect_db(&path, &mut dest).unwrap();
        assert_eq!(stats.blocks, 4);
        assert_eq!(stats.containers, 0);
        let count: i64 = dest
            .query_row("SELECT COUNT(*) FROM container_logs", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 0);

        drop(dest);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn rejects_a_database_that_is_not_java_coreprotect() {
        let dir = temp_dir();
        let path = dir.join("other.db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch("CREATE TABLE co_world (id INTEGER, world TEXT)")
                .unwrap();
        }
        let mut dest = Connection::open_in_memory().unwrap();
        let error = import_java_coreprotect_db(&path, &mut dest).unwrap_err();
        assert!(
            error.contains("not a Java CoreProtect database"),
            "unexpected error: {error}"
        );
        assert!(error.contains("co_user"), "unexpected error: {error}");

        drop(dest);
        let _ = std::fs::remove_dir_all(dir);
    }
}
