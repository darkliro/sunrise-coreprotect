/// The schema, in the order the indices are built.
///
/// `rolled_back` on a log table is a tri-state integer: `0` live, `1` rolled back, `2` restored.
/// A move flags its rows and an undo flips them back to `0`; the value is carried on the live row,
/// never in a shadow copy.
pub(super) const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS users (
    id   INTEGER PRIMARY KEY,
    name TEXT    NOT NULL UNIQUE
);
CREATE TABLE IF NOT EXISTS materials (
    id   INTEGER PRIMARY KEY,
    name TEXT    NOT NULL UNIQUE
);
CREATE TABLE IF NOT EXISTS worlds (
    id   INTEGER PRIMARY KEY,
    name TEXT    NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS block_logs (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp   INTEGER NOT NULL,
    user_id     INTEGER NOT NULL,
    world_id    INTEGER NOT NULL,
    x           INTEGER NOT NULL,
    y           INTEGER NOT NULL,
    z           INTEGER NOT NULL,
    action      INTEGER NOT NULL,
    old_mat     INTEGER,
    old_nbt     TEXT,
    new_mat     INTEGER,
    new_nbt     TEXT,
    rolled_back INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS block_logs_position
    ON block_logs (world_id, x, y, z, timestamp);
CREATE INDEX IF NOT EXISTS block_logs_time_user
    ON block_logs (timestamp, user_id);
CREATE INDEX IF NOT EXISTS block_logs_rollback
    ON block_logs (rolled_back, timestamp);

CREATE TABLE IF NOT EXISTS container_logs (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp   INTEGER NOT NULL,
    user_id     INTEGER NOT NULL,
    world_id    INTEGER NOT NULL,
    x           INTEGER NOT NULL,
    y           INTEGER NOT NULL,
    z           INTEGER NOT NULL,
    action      INTEGER NOT NULL,
    material_id INTEGER NOT NULL,
    amount      INTEGER NOT NULL,
    item_nbt    TEXT,
    rolled_back INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS container_logs_position
    ON container_logs (world_id, x, y, z, timestamp);
CREATE INDEX IF NOT EXISTS container_logs_time_user
    ON container_logs (timestamp, user_id);

CREATE TABLE IF NOT EXISTS entity_logs (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp   INTEGER NOT NULL,
    user_id     INTEGER NOT NULL,
    world_id    INTEGER NOT NULL,
    x           INTEGER NOT NULL,
    y           INTEGER NOT NULL,
    z           INTEGER NOT NULL,
    action      INTEGER NOT NULL,
    entity_type TEXT    NOT NULL,
    entity_nbt  TEXT,
    rolled_back INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS entity_logs_position
    ON entity_logs (world_id, x, y, z, timestamp);
CREATE INDEX IF NOT EXISTS entity_logs_time_user
    ON entity_logs (timestamp, user_id);

CREATE TABLE IF NOT EXISTS message_logs (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp   INTEGER NOT NULL,
    user_id     INTEGER NOT NULL,
    world_id    INTEGER NOT NULL,
    x           INTEGER NOT NULL,
    y           INTEGER NOT NULL,
    z           INTEGER NOT NULL,
    action      INTEGER NOT NULL,
    message     TEXT    NOT NULL,
    rolled_back INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS message_logs_position
    ON message_logs (world_id, x, y, z, timestamp);
CREATE INDEX IF NOT EXISTS message_logs_time_user
    ON message_logs (timestamp, user_id);

CREATE TABLE IF NOT EXISTS item_logs (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp   INTEGER NOT NULL,
    user_id     INTEGER NOT NULL,
    world_id    INTEGER NOT NULL,
    x           INTEGER NOT NULL,
    y           INTEGER NOT NULL,
    z           INTEGER NOT NULL,
    action      INTEGER NOT NULL,
    material_id INTEGER NOT NULL,
    amount      INTEGER NOT NULL,
    item_nbt    TEXT,
    rolled_back INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS item_logs_position
    ON item_logs (world_id, x, y, z, timestamp);
CREATE INDEX IF NOT EXISTS item_logs_time_user
    ON item_logs (timestamp, user_id);

CREATE TABLE IF NOT EXISTS session_logs (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp   INTEGER NOT NULL,
    user_id     INTEGER NOT NULL,
    action      INTEGER NOT NULL,
    rolled_back INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS session_logs_time_user
    ON session_logs (timestamp, user_id);

CREATE TABLE IF NOT EXISTS username_log (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp   INTEGER NOT NULL,
    user_id     INTEGER NOT NULL,
    old_name    TEXT    NOT NULL,
    new_name    TEXT    NOT NULL
);

CREATE TABLE IF NOT EXISTS rollbacks (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp  INTEGER NOT NULL,
    user_id    INTEGER NOT NULL,
    direction  TEXT    NOT NULL,
    rows       INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS block_rolled_back (
    timestamp   INTEGER NOT NULL,
    user_id     INTEGER NOT NULL,
    world_id    INTEGER NOT NULL,
    x           INTEGER NOT NULL,
    y           INTEGER NOT NULL,
    z           INTEGER NOT NULL,
    action      INTEGER NOT NULL,
    old_mat     INTEGER,
    old_nbt     TEXT,
    new_mat     INTEGER,
    new_nbt     TEXT,
    rolled_back INTEGER NOT NULL DEFAULT 0,
    rollback_id INTEGER NOT NULL,
    original_id INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS block_rolled_back_rollback
    ON block_rolled_back (rollback_id);

CREATE TABLE IF NOT EXISTS container_rolled_back (
    timestamp   INTEGER NOT NULL,
    user_id     INTEGER NOT NULL,
    world_id    INTEGER NOT NULL,
    x           INTEGER NOT NULL,
    y           INTEGER NOT NULL,
    z           INTEGER NOT NULL,
    action      INTEGER NOT NULL,
    material_id INTEGER NOT NULL,
    amount      INTEGER NOT NULL,
    item_nbt    TEXT,
    rolled_back INTEGER NOT NULL DEFAULT 0,
    rollback_id INTEGER NOT NULL,
    original_id INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS container_rolled_back_rollback
    ON container_rolled_back (rollback_id);

CREATE TABLE IF NOT EXISTS entity_rolled_back (
    timestamp   INTEGER NOT NULL,
    user_id     INTEGER NOT NULL,
    world_id    INTEGER NOT NULL,
    x           INTEGER NOT NULL,
    y           INTEGER NOT NULL,
    z           INTEGER NOT NULL,
    action      INTEGER NOT NULL,
    entity_type TEXT    NOT NULL,
    entity_nbt  TEXT,
    rolled_back INTEGER NOT NULL DEFAULT 0,
    rollback_id INTEGER NOT NULL,
    original_id INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS entity_rolled_back_rollback
    ON entity_rolled_back (rollback_id);

CREATE TABLE IF NOT EXISTS message_rolled_back (
    timestamp   INTEGER NOT NULL,
    user_id     INTEGER NOT NULL,
    world_id    INTEGER NOT NULL,
    x           INTEGER NOT NULL,
    y           INTEGER NOT NULL,
    z           INTEGER NOT NULL,
    action      INTEGER NOT NULL,
    message     TEXT    NOT NULL,
    rolled_back INTEGER NOT NULL DEFAULT 0,
    rollback_id INTEGER NOT NULL,
    original_id INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS message_rolled_back_rollback
    ON message_rolled_back (rollback_id);

CREATE TABLE IF NOT EXISTS item_rolled_back (
    timestamp   INTEGER NOT NULL,
    user_id     INTEGER NOT NULL,
    world_id    INTEGER NOT NULL,
    x           INTEGER NOT NULL,
    y           INTEGER NOT NULL,
    z           INTEGER NOT NULL,
    action      INTEGER NOT NULL,
    material_id INTEGER NOT NULL,
    amount      INTEGER NOT NULL,
    item_nbt    TEXT,
    rolled_back INTEGER NOT NULL DEFAULT 0,
    rollback_id INTEGER NOT NULL,
    original_id INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS item_rolled_back_rollback
    ON item_rolled_back (rollback_id);

CREATE TABLE IF NOT EXISTS session_rolled_back (
    timestamp   INTEGER NOT NULL,
    user_id     INTEGER NOT NULL,
    action      INTEGER NOT NULL,
    rolled_back INTEGER NOT NULL DEFAULT 0,
    rollback_id INTEGER NOT NULL,
    original_id INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS session_rolled_back_rollback
    ON session_rolled_back (rollback_id);
"#;

/// The five CoreProtect 22.4 tables the interned schema did not yet carry. Their columns and
/// indices match `Database.createDatabaseTables` for SQLite, minus the configurable `co_` prefix.
pub(super) const PARITY_TABLES: &str = r#"
CREATE TABLE IF NOT EXISTS art_map (
    id  INTEGER,
    art TEXT
);
CREATE INDEX IF NOT EXISTS art_map_id_index ON art_map (id);

CREATE TABLE IF NOT EXISTS blockdata_map (
    id   INTEGER,
    data TEXT
);
CREATE INDEX IF NOT EXISTS blockdata_map_id_index ON blockdata_map (id);

CREATE TABLE IF NOT EXISTS entity_map (
    id     INTEGER,
    entity TEXT
);
CREATE INDEX IF NOT EXISTS entity_map_id_index ON entity_map (id);

CREATE TABLE IF NOT EXISTS sign (
    time            INTEGER,
    user            INTEGER,
    wid             INTEGER,
    x               INTEGER,
    y               INTEGER,
    z               INTEGER,
    action          INTEGER,
    color           INTEGER,
    color_secondary INTEGER,
    data            INTEGER,
    waxed           INTEGER,
    face            INTEGER,
    line_1          TEXT,
    line_2          TEXT,
    line_3          TEXT,
    line_4          TEXT,
    line_5          TEXT,
    line_6          TEXT,
    line_7          TEXT,
    line_8          TEXT
);
CREATE INDEX IF NOT EXISTS sign_index ON sign (wid, x, z, time);
CREATE INDEX IF NOT EXISTS sign_user_index ON sign (user, time);
CREATE INDEX IF NOT EXISTS sign_time_index ON sign (time);

CREATE TABLE IF NOT EXISTS skull (
    id    INTEGER PRIMARY KEY ASC,
    time  INTEGER,
    owner TEXT
);
"#;

/// The schema version this binary writes and reads.
pub(super) const SCHEMA_VERSION: i64 = 2;

/// Ordered migrations; each is applied exactly once and is idempotent for a fresh file.
///
/// Append only: never edit a shipped entry. Migration 1 is the whole original schema and every
/// statement is `CREATE ... IF NOT EXISTS`, which is why a file written before versioning adopts
/// v1 without any DDL on its tables. Migration 2 adds the remaining CoreProtect 22.4 tables.
pub(super) const MIGRATIONS: &[(i64, &str)] = &[(1, SCHEMA), (2, PARITY_TABLES)];
