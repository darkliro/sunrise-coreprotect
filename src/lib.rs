//! The block-logging, inspection and rollback engine (`/co`).
//!
//! The engine is split into layers that never run on the tick thread together:
//!
//! - [`types`] and [`intern`] are the vocabulary: compact numeric ids for users, materials and
//!   worlds, with the bidirectional lookup tables SQLite keeps.
//! - [`store`] is the SQLite backend. The schema is WAL, every batch is one transaction, and the
//!   [`store::SqliteStore`] boundary is the place a PostgreSQL backend would plug in.
//! - [`pipeline`] owns the one background thread: the tick loop only calls
//!   [`pipeline::LogPipeline::log`], which never waits on disk, and queries are posted and polled.
//! - [`query`] parses the moderator filter syntax, [`rollback`] turns matching rows into
//!   chunk-grouped steps a tick budget can drain.
//!
//! The crate is standalone: SQLite arrives through the bundled `rusqlite`, and the plugin that
//! hosts the engine lives in its own crate.

#![forbid(unsafe_code)]

pub mod blacklist;
pub mod commands;
pub mod config;
pub mod inspect;
pub mod intern;
pub mod listeners;
pub mod permissions;
pub mod pipeline;
pub mod query;
pub mod rollback;
pub mod sdk_plugin;
pub mod store;
pub mod types;

pub use blacklist::{Blacklist, BlacklistEntry, BlacklistError, is_ignored_line};
pub use config::{
    CoreProtectConfig, EnvFamily, FamilyTable, LoggingToggles, Node, PermissionLevel,
    PermissionTable, StorageConfig, WorldOverrides,
};
pub use inspect::{
    Click, Face, InspectTarget, Inspector, Lookup, PageView, action_label, format_inspection,
    format_line, format_row, humanize_age, inspect_target,
};
pub use intern::Interner;
pub use permissions::{Family, Levels, apply_grants};
pub use pipeline::{
    LogPipeline, PipelineConfig, PipelineError, PipelineSnapshot, PipelineStats, PushOutcome,
    StoreResult,
};
pub use query::{
    Filter, FilterError, Flags, Order, Query, RadiusFilter, block_query_sql, parse_filter,
    parse_flags, parse_query,
};
pub use rollback::{
    ChunkBatch, Direction, PREVIEW_TTL, Preview, PreviewSessions, RollbackPlan, RollbackStep,
};
pub use sdk_plugin::{CoreProtectPlugin, CoreProtectService};
pub use store::{
    BlockRow, ContainerRow, EntityRow, RollbackInfo, RollbackRows, SqliteStore, StoreError,
};
pub use types::{
    Action, BlockRecord, ContainerRecord, EntityRecord, LogEvent, MaterialId, Position, RecordId,
    Timestamp, UserId, WorldId, unix_now,
};
