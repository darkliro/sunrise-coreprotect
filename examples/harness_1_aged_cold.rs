#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Instant;

use rusqlite::types::Value;
use rusqlite::{Connection, params, params_from_iter};
use sunrise_coreprotect::query::count_sql;
use sunrise_coreprotect::{
    Action, BlockRow, ContainerRow, EntityRow, Filter, Order, SqliteStore, Timestamp,
    block_query_sql, unix_now,
};

const SEED_ROWS: usize = 5_000_000;
const SEED_BATCH_ROWS: usize = 100_000;
const PLAYERS: usize = 1_000;
const WORLDS: [&str; 3] = ["world", "world_nether", "world_the_end"];
const SECONDS_PER_DAY: i64 = 86_400;
const SEED_SPAN_DAYS: i64 = 60;
const ORACLE_PLAYER_INDEX: usize = 42;
const PAGE_LIMIT: u32 = 50;
const DEEP_OFFSET: u32 = 5_000;
const DEEP_LIMIT: u32 = 20;
const REPEATS: usize = 10;
const REAL_DISK_BASE: &str = "/srv/build/t3-target/sunrise-pentest";
const MATERIALS: [&str; 5] = [
    "minecraft:air",
    "minecraft:stone",
    "minecraft:dirt",
    "minecraft:diamond",
    "minecraft:cobblestone",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LogTable {
    Block,
    Container,
    Entity,
}

impl LogTable {
    const ALL: [Self; 3] = [Self::Block, Self::Container, Self::Entity];

    const fn index(self) -> usize {
        match self {
            Self::Block => 0,
            Self::Container => 1,
            Self::Entity => 2,
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::Block => "block_logs",
            Self::Container => "container_logs",
            Self::Entity => "entity_logs",
        }
    }
}

struct TempDb {
    path: PathBuf,
}

impl TempDb {
    fn new() -> Self {
        let base = if Path::new("/srv/build").is_dir() {
            let base = Path::new(REAL_DISK_BASE);
            std::fs::create_dir_all(base).expect("create real-disk temp base");
            base.to_path_buf()
        } else {
            std::env::temp_dir()
        };
        let path = base.join(format!("stress-db-h1-{}", std::process::id()));
        if path.exists() {
            let _ = std::fs::remove_dir_all(&path);
        }
        std::fs::create_dir_all(&path).expect("create isolated real-disk temp DB dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn db_path(&self) -> PathBuf {
        self.path.join("coreprotect.db")
    }
}

impl Drop for TempDb {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.path) {
            eprintln!(
                "failed to clean up temp DB directory {}: {error}",
                self.path.display()
            );
        }
    }
}

struct Stats {
    p50: f64,
    p99: f64,
    max: f64,
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let rank = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
    let index = rank.saturating_sub(1).min(sorted.len() - 1);
    sorted[index]
}

fn stats(mut values: Vec<f64>) -> Stats {
    values.sort_by(|a, b| a.total_cmp(b));
    Stats {
        p50: percentile(&values, 50.0),
        p99: percentile(&values, 99.0),
        max: values.last().copied().unwrap_or(0.0),
    }
}

fn print_stats(label: &str, values: &[f64]) {
    let summary = stats(values.to_vec());
    println!("{label}_samples: {}", values.len());
    println!("{label}_p50_ms: {:.3}", summary.p50);
    println!("{label}_p99_ms: {:.3}", summary.p99);
    println!("{label}_max_ms: {:.3}", summary.max);
}

fn file_size(path: &Path) -> u64 {
    std::fs::metadata(path).map(|meta| meta.len()).unwrap_or(0)
}

fn wal_path(db: &Path) -> PathBuf {
    let mut name = db.as_os_str().to_os_string();
    name.push("-wal");
    PathBuf::from(name)
}

fn status_value_kib(field: &str) -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").expect("read /proc/self/status");
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix(field)
            && let Some(value) = rest.split_whitespace().next()
        {
            return value.parse().expect("parse proc status value");
        }
    }
    panic!("{field} missing from /proc/self/status");
}

fn seed_table_index(index: usize) -> usize {
    match index % 10 {
        0..=5 => LogTable::Block.index(),
        6..=7 => LogTable::Container.index(),
        _ => LogTable::Entity.index(),
    }
}

fn seed_timestamp(index: usize, oldest: Timestamp, newest: Timestamp) -> Timestamp {
    oldest + (index as i64 * (newest - oldest)) / (SEED_ROWS as i64 - 1)
}

fn oracle_player_name() -> String {
    format!("Player{ORACLE_PLAYER_INDEX:04}")
}

fn seed_player_index(index: usize) -> usize {
    (index / 11) % PLAYERS
}

struct OracleCounts {
    window_60d: [[i64; WORLDS.len()]; 3],
    window_14d: [[i64; WORLDS.len()]; 3],
    player_60d: [[i64; WORLDS.len()]; 3],
}

fn compute_oracle(
    oldest: Timestamp,
    newest: Timestamp,
    since_14d: Timestamp,
    since_60d: Timestamp,
) -> OracleCounts {
    let mut counts = OracleCounts {
        window_60d: [[0; WORLDS.len()]; 3],
        window_14d: [[0; WORLDS.len()]; 3],
        player_60d: [[0; WORLDS.len()]; 3],
    };
    for index in 0..SEED_ROWS {
        let world = index % WORLDS.len();
        let table = seed_table_index(index);
        let timestamp = seed_timestamp(index, oldest, newest);
        if timestamp >= since_60d {
            counts.window_60d[table][world] += 1;
            if seed_player_index(index) == ORACLE_PLAYER_INDEX {
                counts.player_60d[table][world] += 1;
            }
        }
        if timestamp >= since_14d {
            counts.window_14d[table][world] += 1;
        }
    }
    counts
}

fn seed_database(conn: &mut Connection, oldest: Timestamp, newest: Timestamp) {
    conn.execute_batch("PRAGMA synchronous = OFF; PRAGMA temp_store = MEMORY;")
        .expect("configure seed connection");
    {
        let tx = conn.transaction().expect("begin lookup seed");
        {
            let mut users = tx
                .prepare("INSERT INTO users (id, name) VALUES (?1, ?2)")
                .expect("prepare user seed");
            for id in 1..=PLAYERS as i64 {
                users
                    .execute(params![id, format!("Player{:04}", id - 1)])
                    .expect("seed user");
            }
            let mut worlds = tx
                .prepare("INSERT INTO worlds (id, name) VALUES (?1, ?2)")
                .expect("prepare world seed");
            for (index, name) in WORLDS.iter().enumerate() {
                worlds
                    .execute(params![(index + 1) as i64, name])
                    .expect("seed world");
            }
            let mut materials = tx
                .prepare("INSERT INTO materials (id, name) VALUES (?1, ?2)")
                .expect("prepare material seed");
            for (index, name) in MATERIALS.iter().enumerate() {
                materials
                    .execute(params![(index + 1) as i64, name])
                    .expect("seed material");
            }
        }
        tx.commit().expect("commit lookup seed");
    }

    for batch_start in (0..SEED_ROWS).step_by(SEED_BATCH_ROWS) {
        let batch_end = (batch_start + SEED_BATCH_ROWS).min(SEED_ROWS);
        let tx = conn.transaction().expect("begin log seed batch");
        {
            let mut blocks = tx
                .prepare(
                    "INSERT INTO block_logs \
                     (timestamp, user_id, world_id, x, y, z, action, old_mat, old_nbt, new_mat, new_nbt, rolled_back) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, 0)",
                )
                .expect("prepare block seed");
            let mut containers = tx
                .prepare(
                    "INSERT INTO container_logs \
                     (timestamp, user_id, world_id, x, y, z, action, material_id, amount, item_nbt, rolled_back, slot) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 0, ?11)",
                )
                .expect("prepare container seed");
            let mut entities = tx
                .prepare(
                    "INSERT INTO entity_logs \
                     (timestamp, user_id, world_id, x, y, z, action, entity_type, entity_nbt, rolled_back) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 0)",
                )
                .expect("prepare entity seed");

            for index in batch_start..batch_end {
                let timestamp = seed_timestamp(index, oldest, newest);
                let world_id = (index % WORLDS.len()) as i64 + 1;
                let user_id = seed_player_index(index) as i64 + 1;
                let x = (index % 1_000) as i64;
                let y = 64 + (index % 5) as i64;
                let z = ((index / 1_000) % 1_000) as i64;
                match seed_table_index(index) {
                    table if table == LogTable::Block.index() => {
                        let place = index % 20 < 10;
                        let action = if place {
                            Action::BlockPlace
                        } else {
                            Action::BlockBreak
                        };
                        let (old_mat, new_mat) = if place { (1i64, 2i64) } else { (2i64, 1i64) };
                        let new_nbt = if index % 7 == 0 {
                            Some("{id:\"minecraft:stone\"}")
                        } else {
                            None
                        };
                        blocks
                            .execute(params![
                                timestamp,
                                user_id,
                                world_id,
                                x,
                                y,
                                z,
                                action.code() as i64,
                                old_mat,
                                Option::<String>::None,
                                new_mat,
                                new_nbt,
                            ])
                            .expect("seed block row");
                    }
                    table if table == LogTable::Container.index() => {
                        let add = index % 20 < 10;
                        let action = if add {
                            Action::ContainerAdd
                        } else {
                            Action::ContainerRemove
                        };
                        let material_id = if index.is_multiple_of(3) { 4i64 } else { 2i64 };
                        let amount = if add { 1i64 } else { -1i64 };
                        let slot = (index % 27) as i64;
                        let item_nbt =
                            format!("{{Slot:{slot}b,id:\"minecraft:diamond\",Count:1b}}");
                        containers
                            .execute(params![
                                timestamp,
                                user_id,
                                world_id,
                                x,
                                y,
                                z,
                                action.code() as i64,
                                material_id,
                                amount,
                                item_nbt,
                                slot,
                            ])
                            .expect("seed container row");
                    }
                    _ => {
                        let spawn = index % 20 < 10;
                        let action = if spawn {
                            Action::EntitySpawn
                        } else {
                            Action::EntityKill
                        };
                        let entity_type = if index.is_multiple_of(2) {
                            "minecraft:zombie"
                        } else {
                            "minecraft:cow"
                        };
                        entities
                            .execute(params![
                                timestamp,
                                user_id,
                                world_id,
                                x,
                                y,
                                z,
                                action.code() as i64,
                                entity_type,
                                Some("{Health:20.0f}"),
                            ])
                            .expect("seed entity row");
                    }
                }
            }
        }
        tx.commit().expect("commit log seed batch");
    }
    conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
        .expect("checkpoint seeded database");
}

fn verify_seed_shape(conn: &Connection, oldest: Timestamp, newest: Timestamp) -> i64 {
    let block_rows: i64 = conn
        .query_row("SELECT COUNT(*) FROM block_logs", [], |row| row.get(0))
        .expect("count block_logs");
    let container_rows: i64 = conn
        .query_row("SELECT COUNT(*) FROM container_logs", [], |row| row.get(0))
        .expect("count container_logs");
    let entity_rows: i64 = conn
        .query_row("SELECT COUNT(*) FROM entity_logs", [], |row| row.get(0))
        .expect("count entity_logs");
    assert_eq!(block_rows, 3_000_000, "seeded block rows");
    assert_eq!(container_rows, 1_000_000, "seeded container rows");
    assert_eq!(entity_rows, 1_000_000, "seeded entity rows");
    let container_slot_nbt: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM container_logs WHERE slot IS NOT NULL AND item_nbt IS NOT NULL",
            [],
            |row| row.get(0),
        )
        .expect("count container slot+nbt");
    assert_eq!(
        container_slot_nbt, container_rows,
        "every container row carries slot and NBT"
    );
    println!("seed_total_rows: {}", SEED_ROWS);
    println!("seeded_block_logs: {block_rows}");
    println!("seeded_container_logs: {container_rows}");
    println!("seeded_entity_logs: {entity_rows}");
    println!("seeded_container_slot_nbt: {container_slot_nbt}");

    for table in ["block_logs", "container_logs", "entity_logs"] {
        let sql = format!(
            "SELECT world_id, COUNT(*), MIN(timestamp), MAX(timestamp) FROM {table} \
             GROUP BY world_id ORDER BY world_id"
        );
        let mut statement = conn.prepare(&sql).expect("prepare span query");
        let rows: Vec<(i64, i64, i64, i64)> = statement
            .query_map([], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })
            .expect("query spans")
            .collect::<Result<Vec<_>, _>>()
            .expect("collect spans");
        assert_eq!(rows.len(), WORLDS.len(), "{table} must span 3 worlds");
        let mut counts = Vec::with_capacity(rows.len());
        for (world_id, count, min_ts, max_ts) in rows {
            assert!((1..=WORLDS.len() as i64).contains(&world_id));
            assert!(count > 0, "{table} world {world_id} has rows");
            assert!(
                min_ts <= oldest + 60,
                "{table} world {world_id} starts too late: {} > {}",
                min_ts,
                oldest + 60
            );
            assert!(
                max_ts >= newest - 60,
                "{table} world {world_id} ends too early: {} < {}",
                max_ts,
                newest - 60
            );
            counts.push(count);
            println!(
                "seed_span table={table} world_id={world_id} rows={count} min_age_secs={} max_age_secs={}",
                newest - min_ts,
                newest - max_ts
            );
        }
        let min_count = *counts.iter().min().expect("world counts");
        let max_count = *counts.iter().max().expect("world counts");
        assert!(
            max_count - min_count <= 10,
            "{table} world count skew: {counts:?}"
        );
    }
    block_rows + container_rows + entity_rows
}

fn explain_plan(conn: &Connection, label: &str, sql: &str, params: &[Value]) {
    let explain = format!("EXPLAIN QUERY PLAN {sql}");
    let mut statement = conn
        .prepare(&explain)
        .unwrap_or_else(|error| panic!("prepare plan {label}: {error}\n{sql}"));
    let rows = statement
        .query_map(params_from_iter(params.iter()), |row| {
            let id: i64 = row.get(0)?;
            let parent: i64 = row.get(1)?;
            let detail: String = row.get(3)?;
            Ok((id, parent, detail))
        })
        .unwrap_or_else(|error| panic!("run plan {label}: {error}"))
        .collect::<Result<Vec<_>, _>>()
        .unwrap_or_else(|error| panic!("read plan {label}: {error}"));
    println!("--- EXPLAIN QUERY PLAN: {label} ---");
    for (id, parent, detail) in &rows {
        println!("plan_row label={label} id={id} parent={parent} detail={detail}");
    }
    let has_index = rows.iter().any(|(_, _, detail)| {
        detail.contains("USING INDEX") || detail.contains("USING COVERING INDEX")
    });
    let plan = rows
        .iter()
        .map(|(_, _, detail)| detail.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        has_index,
        "query plan for {label} did not use an index:\n{plan}"
    );
}

fn run_explain_plans(
    conn: &Connection,
    since_14d: Timestamp,
    since_60d: Timestamp,
    before: Timestamp,
) {
    let world = WORLDS[0];
    let player = oracle_player_name();
    let filter_14d = Filter {
        since: Some(since_14d),
        ..Filter::default()
    };
    let filter_player = Filter {
        users: vec![player],
        since: Some(since_60d),
        ..Filter::default()
    };
    let filter_60d = Filter {
        since: Some(since_60d),
        ..Filter::default()
    };

    let lookup = block_query_sql(world, &filter_14d, Order::NewestFirst, PAGE_LIMIT, 0);
    explain_plan(conn, "block_lookup_world_14d", &lookup.sql, &lookup.params);
    let count = count_sql(world, &filter_14d);
    explain_plan(conn, "block_count_world_14d", &count.sql, &count.params);

    let player_lookup = block_query_sql(world, &filter_player, Order::NewestFirst, PAGE_LIMIT, 0);
    explain_plan(
        conn,
        "block_lookup_player_60d",
        &player_lookup.sql,
        &player_lookup.params,
    );
    let player_count = count_sql(world, &filter_player);
    explain_plan(
        conn,
        "block_count_player_60d",
        &player_count.sql,
        &player_count.params,
    );

    let deep_lookup = block_query_sql(
        world,
        &filter_60d,
        Order::NewestFirst,
        DEEP_LIMIT,
        DEEP_OFFSET,
    );
    explain_plan(
        conn,
        "block_lookup_deep_page_5000",
        &deep_lookup.sql,
        &deep_lookup.params,
    );

    let container_sql = "SELECT COUNT(*) FROM container_logs c \
         JOIN users u ON u.id = c.user_id \
         JOIN worlds w ON w.id = c.world_id \
         JOIN materials m ON m.id = c.material_id \
         WHERE w.name = ? AND c.timestamp >= ?";
    let container_params = [Value::Text(world.to_owned()), Value::Integer(since_14d)];
    explain_plan(
        conn,
        "container_count_world_14d",
        container_sql,
        &container_params,
    );

    let entity_sql = "SELECT COUNT(*) FROM entity_logs e \
         JOIN users u ON u.id = e.user_id \
         JOIN worlds w ON w.id = e.world_id \
         WHERE w.name = ? AND e.timestamp >= ?";
    let entity_params = [Value::Text(world.to_owned()), Value::Integer(since_14d)];
    explain_plan(conn, "entity_count_world_14d", entity_sql, &entity_params);

    let purge_params = [
        Value::Integer(1),
        Value::Integer(before),
        Value::Integer(5_000),
    ];
    explain_plan(
        conn,
        "purge_block_world_before",
        "DELETE FROM block_logs WHERE id IN \
         (SELECT id FROM block_logs WHERE world_id = ? AND timestamp < ? LIMIT ?)",
        &purge_params,
    );
    explain_plan(
        conn,
        "purge_container_world_before",
        "DELETE FROM container_logs WHERE id IN \
         (SELECT id FROM container_logs WHERE world_id = ? AND timestamp < ? LIMIT ?)",
        &purge_params,
    );
    explain_plan(
        conn,
        "purge_entity_world_before",
        "DELETE FROM entity_logs WHERE id IN \
         (SELECT id FROM entity_logs WHERE world_id = ? AND timestamp < ? LIMIT ?)",
        &purge_params,
    );
}

fn verify_block_rows(rows: &[BlockRow], world: &str, since: Timestamp, user: Option<&str>) {
    for row in rows {
        assert_eq!(row.world, world, "block row world filter");
        assert!(row.timestamp >= since, "block row outside window");
        if let Some(user) = user {
            assert_eq!(row.user, user, "block row player filter");
        }
    }
    for pair in rows.windows(2) {
        let newest = &pair[0];
        let older = &pair[1];
        assert!(
            newest.timestamp > older.timestamp
                || (newest.timestamp == older.timestamp && newest.id > older.id),
            "block page is not newest-first"
        );
    }
}

fn verify_container_rows(rows: &[ContainerRow], world: &str, since: Timestamp, user: Option<&str>) {
    for row in rows {
        assert_eq!(row.world, world, "container row world filter");
        assert!(row.timestamp >= since, "container row outside window");
        if let Some(user) = user {
            assert_eq!(row.user, user, "container row player filter");
        }
    }
    for pair in rows.windows(2) {
        let older = &pair[0];
        let newer = &pair[1];
        assert!(
            older.timestamp < newer.timestamp
                || (older.timestamp == newer.timestamp && older.id < newer.id),
            "container page is not oldest-first"
        );
    }
}

fn verify_entity_rows(rows: &[EntityRow], world: &str, since: Timestamp, user: Option<&str>) {
    for row in rows {
        assert_eq!(row.world, world, "entity row world filter");
        assert!(row.timestamp >= since, "entity row outside window");
        if let Some(user) = user {
            assert_eq!(row.user, user, "entity row player filter");
        }
    }
    for pair in rows.windows(2) {
        let older = &pair[0];
        let newer = &pair[1];
        assert!(
            older.timestamp < newer.timestamp
                || (older.timestamp == newer.timestamp && older.id < newer.id),
            "entity page is not oldest-first"
        );
    }
}

fn run_oracle_queries(
    store: &SqliteStore,
    oracle: &OracleCounts,
    since_14d: Timestamp,
    since_60d: Timestamp,
) {
    let player_name = oracle_player_name();
    let variants = [
        (
            "14d",
            Filter {
                since: Some(since_14d),
                ..Filter::default()
            },
            PAGE_LIMIT,
            0u32,
        ),
        (
            "60d",
            Filter {
                since: Some(since_60d),
                ..Filter::default()
            },
            PAGE_LIMIT,
            0u32,
        ),
        (
            "player",
            Filter {
                users: vec![player_name.clone()],
                since: Some(since_60d),
                ..Filter::default()
            },
            PAGE_LIMIT,
            0u32,
        ),
        (
            "deep_page",
            Filter {
                since: Some(since_60d),
                ..Filter::default()
            },
            DEEP_LIMIT,
            DEEP_OFFSET,
        ),
    ];

    let mut count_latencies = Vec::new();
    let mut page_latencies = Vec::new();
    let mut by_variant: BTreeMap<&'static str, Vec<f64>> = BTreeMap::new();

    for (world_index, world) in WORLDS.iter().enumerate() {
        for table in LogTable::ALL {
            let table_index = table.index();
            for (variant_name, filter, limit, offset) in &variants {
                let expected_total = match *variant_name {
                    "14d" => oracle.window_14d[table_index][world_index],
                    "60d" | "deep_page" => oracle.window_60d[table_index][world_index],
                    "player" => oracle.player_60d[table_index][world_index],
                    other => panic!("unknown oracle variant {other}"),
                };
                assert!(
                    expected_total > 0,
                    "oracle expected zero rows for {world} {} {variant_name}",
                    table.name()
                );
                let since = filter.since.expect("variant has since window");
                let offset_i = i64::from(*offset);
                let limit_i = i64::from(*limit);
                let expected_page = (expected_total - offset_i).clamp(0, limit_i) as usize;
                assert!(
                    expected_page > 0,
                    "oracle expected an empty page for {world} {} {variant_name}",
                    table.name()
                );
                let user_filter = (*variant_name == "player").then_some(player_name.as_str());

                let mut actual_count = 0i64;
                let mut page_len = 0usize;
                for _ in 0..REPEATS {
                    let count_start = Instant::now();
                    let count = match table {
                        LogTable::Block => {
                            store.count_blocks(world, filter).expect("count block rows")
                        }
                        LogTable::Container => store
                            .count_containers(world, filter)
                            .expect("count container rows"),
                        LogTable::Entity => store
                            .count_entities(world, filter)
                            .expect("count entity rows"),
                    };
                    let count_ms = count_start.elapsed().as_secs_f64() * 1_000.0;
                    assert_eq!(
                        count,
                        expected_total,
                        "count oracle mismatch for {world} {} {variant_name}",
                        table.name()
                    );
                    actual_count = count;
                    count_latencies.push(count_ms);
                    by_variant.entry(*variant_name).or_default().push(count_ms);

                    let page_start = Instant::now();
                    let rows = match table {
                        LogTable::Block => {
                            let rows = store
                                .query_blocks(world, filter, Order::NewestFirst, *limit, *offset)
                                .expect("query block rows");
                            assert_eq!(
                                rows.len(),
                                expected_page,
                                "block page length mismatch for {world} {variant_name}"
                            );
                            verify_block_rows(&rows, world, since, user_filter);
                            rows.len()
                        }
                        LogTable::Container => {
                            let rows = store
                                .query_containers(filter, world, *offset, *limit)
                                .expect("query container rows");
                            assert_eq!(
                                rows.len(),
                                expected_page,
                                "container page length mismatch for {world} {variant_name}"
                            );
                            verify_container_rows(&rows, world, since, user_filter);
                            rows.len()
                        }
                        LogTable::Entity => {
                            let rows = store
                                .query_entities(filter, world, *offset, *limit)
                                .expect("query entity rows");
                            assert_eq!(
                                rows.len(),
                                expected_page,
                                "entity page length mismatch for {world} {variant_name}"
                            );
                            verify_entity_rows(&rows, world, since, user_filter);
                            rows.len()
                        }
                    };
                    let page_ms = page_start.elapsed().as_secs_f64() * 1_000.0;
                    page_len = rows;
                    page_latencies.push(page_ms);
                    by_variant.entry(*variant_name).or_default().push(page_ms);
                }
                println!(
                    "oracle_ok world={world} table={} variant={variant_name} offset={offset} limit={limit} expected_count={expected_total} actual_count={actual_count} page_rows={page_len}",
                    table.name()
                );
            }
        }
    }

    println!();
    println!("=== Query Latency Summary ===");
    for (variant, values) in &by_variant {
        print_stats(&format!("variant_{}_query_latency", *variant), values);
    }
    print_stats("count_query_latency", &count_latencies);
    print_stats("page_query_latency", &page_latencies);
    let mut all_latencies = count_latencies;
    all_latencies.extend(page_latencies);
    print_stats("all_query_latency", &all_latencies);
}

fn main() {
    let seed_at = unix_now();
    let oldest = seed_at - SEED_SPAN_DAYS * SECONDS_PER_DAY;
    let newest = seed_at - 60;
    let since_14d = seed_at - 14 * SECONDS_PER_DAY;
    let since_60d = seed_at - SEED_SPAN_DAYS * SECONDS_PER_DAY;
    assert_eq!(since_60d, oldest);

    let temp = TempDb::new();
    let cleanup_path = temp.path().to_path_buf();
    let db_path = temp.db_path();
    println!("db_path: {}", db_path.display());

    {
        let store = SqliteStore::open(&db_path).expect("create schema");
        let version = store.schema_version().expect("read schema version");
        println!("schema_version: {version}");
    }

    let seed_start = Instant::now();
    {
        let mut conn = Connection::open(&db_path).expect("open seed connection");
        conn.busy_timeout(std::time::Duration::from_secs(5))
            .expect("seed busy timeout");
        seed_database(&mut conn, oldest, newest);
    }
    let seed_elapsed = seed_start.elapsed();
    println!("seed_duration_s: {:.3}", seed_elapsed.as_secs_f64());

    let oracle = compute_oracle(oldest, newest, since_14d, since_60d);

    let verified_rows = {
        let conn = Connection::open(&db_path).expect("reopen fresh verification connection");
        conn.busy_timeout(std::time::Duration::from_secs(5))
            .expect("verify busy timeout");
        let verified_rows = verify_seed_shape(&conn, oldest, newest);
        run_explain_plans(&conn, since_14d, since_60d, seed_at - 30 * SECONDS_PER_DAY);
        let quick_check: String = conn
            .query_row("PRAGMA quick_check", [], |row| row.get(0))
            .expect("run PRAGMA quick_check");
        assert_eq!(
            quick_check, "ok",
            "PRAGMA quick_check failed: {quick_check}"
        );
        println!("quick_check: {quick_check}");
        verified_rows
    };
    assert_eq!(verified_rows, SEED_ROWS as i64);

    let store = SqliteStore::open(&db_path).expect("reopen fresh store for oracle queries");
    run_oracle_queries(&store, &oracle, since_14d, since_60d);

    let db_bytes = file_size(&db_path);
    let wal_bytes = file_size(&wal_path(&db_path));
    let vm_hwm_kib = status_value_kib("VmHWM:");
    println!();
    println!("=== Disk & Memory Summary ===");
    println!("db_size_bytes: {db_bytes}");
    println!("db_size_mb: {:.3}", db_bytes as f64 / (1024.0 * 1024.0));
    println!("wal_size_bytes: {wal_bytes}");
    println!("wal_size_mb: {:.3}", wal_bytes as f64 / (1024.0 * 1024.0));
    println!("vm_hwm_mib: {:.3}", vm_hwm_kib as f64 / 1024.0);

    drop(store);
    drop(temp);
    assert!(
        !cleanup_path.exists(),
        "temp DB directory was not cleaned up: {}",
        cleanup_path.display()
    );
    println!("temp_db_cleaned: true");
}
