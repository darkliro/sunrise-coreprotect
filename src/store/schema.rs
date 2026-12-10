/// The schema, in the order the indices are built. `rolled_back` is the one mutable flag: a
/// rollback sets it, a restore clears it.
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

/// The schema version this binary writes and reads.
pub(super) const SCHEMA_VERSION: i64 = 1;

/// Ordered migrations; each is applied exactly once and is idempotent for a fresh file.
///
/// Append only: never edit a shipped entry. Migration 1 is the whole original schema and every
/// statement is `CREATE ... IF NOT EXISTS`, which is why a file written before versioning adopts
/// v1 without any DDL on its tables.
pub(super) const MIGRATIONS: &[(i64, &str)] = &[(1, SCHEMA)];
