//! `sunrise-plugin-sdk` host binding for the CoreProtect engine.
//!
//! [`CoreProtectPlugin`] owns the one [`LogPipeline`] a server runs and registers the `/co`
//! command tree; [`CoreProtectService`] is the shared handle listeners and commands use. All
//! blocking work (SQLite queries, world writes) happens on the caller's thread, never inside the
//! logger's worker.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, TryRecvError};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};
use std::time::{Duration, Instant};

use rusqlite::{Connection, OptionalExtension, params};
use serde::Deserialize;
use sunrise_plugin_sdk::actor::{CommandActor, MessageSink};
use sunrise_plugin_sdk::admin_panel::{EvidenceRef, PanelDescriptor, PanelWidget};
use sunrise_plugin_sdk::block_data::BlockEntityData;
use sunrise_plugin_sdk::capabilities::{BatchHost, BatchOptions, BatchOwner, BatchRegion};
use sunrise_plugin_sdk::command::{ArgSpec, CommandSpec};
use sunrise_plugin_sdk::component::Component;
use sunrise_plugin_sdk::config::ConfigStore;
use sunrise_plugin_sdk::effect::{EffectHost, EffectOwner};
use sunrise_plugin_sdk::entity::{EntityId, EntityUuid};
use sunrise_plugin_sdk::error::{SdkError, SdkResult};
use sunrise_plugin_sdk::event::EventPriority;
use sunrise_plugin_sdk::events::player::{InteractAction, PlayerInteractEvent};
use sunrise_plugin_sdk::feedback::{Particle, Sound, SoundCategory};
use sunrise_plugin_sdk::folia::FoliaTaskId;
use sunrise_plugin_sdk::identity::{PlayerId, WorldId as SdkWorldId};
use sunrise_plugin_sdk::inventory::Inventory;
use sunrise_plugin_sdk::item::{ItemStack, MaterialId};
use sunrise_plugin_sdk::manager::{Plugin, PluginContext};
use sunrise_plugin_sdk::pdc::NamespacedKey;
use sunrise_plugin_sdk::plugin::{ApiVersion, CommandResult, PluginMeta};
use sunrise_plugin_sdk::server::ServerContext;
use sunrise_plugin_sdk::spatial::{BlockPos, Location};
use sunrise_plugin_sdk::world::{BlockState, WorldUuid};
use sunrise_plugin_sdk::world_services::BoundingBox;

use crate::blacklist::{Blacklist, BlacklistEntry};
use crate::config::{CoreProtectConfig, Node};
use crate::inspect::{Click, Face, Inspector, Lookup, action_label, format_row, inspect_target};
use crate::permissions::{Levels, apply_grants};
use crate::pipeline::{LogPipeline, PipelineError, PipelineSnapshot, PushOutcome, StoreResult};
use crate::query::{Filter, Flags, LookupCounts, Order, RadiusFilter, parse_query};
use crate::rollback::{ActiveRollbackJob, Direction, PREVIEW_TTL};
use crate::store::java_import::{JavaImportStats, import_java_coreprotect_db};
use crate::store::{
    BlockRow, ContainerRow, EntityRow, ItemRow, RollbackInfo, RollbackRows, RollbackState,
    SqliteStore, StoreError, StoreOptions,
};
use crate::types::{Action, LogEvent, Position, RecordId, Timestamp, unix_now};

/// The plugin manifest name used by the SDK manager.
pub const PLUGIN_NAME: &str = "sunrise-coreprotect";
/// The admin-console panel id for recent audit and rollback activity.
pub const PANEL_ID: &str = PLUGIN_NAME;
/// How many recent audit/rollback lines the panel keeps.
const PANEL_ACTIVITY_LIMIT: usize = 24;

/// The config file the `[coreprotect]` section is read from.
pub const CONFIG_PATH: &str = "coreprotect.toml";
/// The pre-rename config name, read only when [`CONFIG_PATH`] is absent.
pub const LEGACY_CONFIG_PATH: &str = "suntps.toml";
/// The pre-rename database directory, used only when the new file is absent.
pub const LEGACY_DATABASE_DIR: &str = "suntps";

/// Hard cap on rows a `/co rollback` or `/co restore` plan may materialize in memory.
pub const MAX_ROLLBACK_PLAN_ROWS: usize = 250_000;

/// Wall-clock budget for one rollback job tick, in addition to the block count cap.
const MAX_ROLLBACK_TICK_BUDGET: Duration = Duration::from_millis(8);
const ROLLBACK_WRITE_CHUNK: usize = 64;
const SMALL_DATABASE_PLANNING_GRACE: Duration = Duration::from_millis(50);
const LARGE_DATABASE_PLANNING_GRACE: Duration = Duration::from_millis(2);
const LARGE_DATABASE_BYTES: u64 = 8 * 1024 * 1024;

/// A `/co rollback` or `/co restore` query running on a background planning thread.
struct PendingPlan {
    player: String,
    direction: Direction,
    receiver: Receiver<Result<PendingRollback, String>>,
    silent: bool,
}

/// Refuse a rollback/restore plan that would materialize more than [`MAX_ROLLBACK_PLAN_ROWS`].
pub fn ensure_rollback_plan_within_limit(total: usize) -> Result<(), String> {
    if total > MAX_ROLLBACK_PLAN_ROWS {
        return Err(rollback_plan_cap_error(total));
    }
    Ok(())
}

fn rollback_plan_cap_error(total: usize) -> String {
    format!(
        "rollback/restore plan would materialize {total} rows, exceeding the \
         {MAX_ROLLBACK_PLAN_ROWS}-row safety cap; add filters (time, user, radius, ...) and retry"
    )
}

/// A `/co rollback` or `/co restore` waiting for `/co apply` or `/co cancel`.
#[derive(Clone, Debug)]
pub struct PendingRollback {
    pub player: String,
    pub direction: Direction,
    pub created: Timestamp,
    pub blocks: Vec<BlockRow>,
    pub containers: Vec<ContainerRow>,
    pub entities: Vec<EntityRow>,
    pub items: Vec<ItemRow>,
}

impl PendingRollback {
    pub fn total_rows(&self) -> usize {
        self.blocks.len() + self.containers.len() + self.entities.len() + self.items.len()
    }

    pub fn ensure_within_limit(&self) -> Result<(), String> {
        ensure_rollback_plan_within_limit(self.total_rows())
    }

    fn is_expired(&self, now: Timestamp) -> bool {
        now.saturating_sub(self.created) > PREVIEW_TTL
    }
}

/// What one applied move touched, for the command's acknowledgement line.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AppliedCounts {
    pub blocks: usize,
    pub containers: usize,
    pub entities: usize,
    pub items: usize,
    pub chunks: usize,
    /// The rows the move tried to write, including the ones the world refused.
    pub attempted: usize,
}

impl AppliedCounts {
    pub const fn total(self) -> usize {
        self.blocks + self.containers + self.entities + self.items
    }

    /// Rows whose world write did not land.
    pub const fn failed(self) -> usize {
        self.attempted.saturating_sub(self.total())
    }
}

/// The row ids one table actually wrote, so only those are flagged in the ledger.
#[derive(Clone, Debug, Default)]
struct AppliedIds {
    ids: Vec<RecordId>,
    attempted: usize,
}

/// The per-table write results of one move.
#[derive(Debug, Default)]
struct AppliedWorld {
    blocks: AppliedIds,
    containers: AppliedIds,
    entities: AppliedIds,
    items: AppliedIds,
}

impl AppliedWorld {
    fn counts(&self, chunks: usize) -> AppliedCounts {
        AppliedCounts {
            blocks: self.blocks.ids.len(),
            containers: self.containers.ids.len(),
            entities: self.entities.ids.len(),
            items: self.items.ids.len(),
            chunks,
            attempted: self.blocks.attempted
                + self.containers.attempted
                + self.entities.attempted
                + self.items.attempted,
        }
    }
}

/// The shared engine handle: one pipeline, the inspector toggles and the previews.
pub struct CoreProtectService {
    data_dir: PathBuf,
    database: PathBuf,
    config: Arc<RwLock<CoreProtectConfig>>,
    pipeline: Arc<LogPipeline>,
    inspector: Arc<Mutex<Inspector>>,
    previews: Mutex<HashMap<String, PendingRollback>>,
    pages: Arc<Mutex<HashMap<String, Vec<String>>>>,
    blacklist: RwLock<Blacklist>,
    network_debug: AtomicBool,
    started: Timestamp,
    plugin_channels: Arc<Mutex<crate::listeners::channel::PluginChannels>>,
    populated_chunks: Arc<Mutex<crate::listeners::world::PopulatedChunks>>,
    batch_owner: Mutex<Option<BatchOwner>>,
    effect_owner: Mutex<Option<EffectOwner>>,
    world_uuids: Mutex<HashMap<String, WorldUuid>>,
    active_rollback_jobs: Mutex<Vec<ActiveRollbackJob>>,
    pending_plans: Mutex<Vec<PendingPlan>>,
    aux_store: Mutex<Option<SqliteStore>>,
    rollback_store: Mutex<Option<SqliteStore>>,
    recent_activity: Mutex<VecDeque<String>>,
}

/// The blacklist lookup one event resolves to, shared by the server-bus and direct funnels.
fn blacklist_entry(event: &LogEvent) -> BlacklistEntry<'_> {
    let (action, id, user, command) = match event {
        LogEvent::Block(record) => (
            record.action,
            record
                .new_mat
                .as_deref()
                .or(record.old_mat.as_deref())
                .unwrap_or(""),
            record.user.as_str(),
            None,
        ),
        LogEvent::Container(record) => (
            record.action,
            record.material.as_str(),
            record.user.as_str(),
            None,
        ),
        LogEvent::Entity(record) => (
            record.action,
            record.entity_type.as_str(),
            record.user.as_str(),
            None,
        ),
        LogEvent::Message(record) => (
            record.action,
            "",
            record.user.as_str(),
            (record.action == Action::Command).then_some(record.message.as_str()),
        ),
        LogEvent::Item(record) => (
            record.action,
            record.material.as_str(),
            record.user.as_str(),
            None,
        ),
        LogEvent::Session(record) => (record.action, "", record.user.as_str(), None),
        LogEvent::Username(record) => (Action::Username, "", record.new_name.as_str(), None),
    };
    BlacklistEntry {
        action,
        id,
        user,
        command,
        renamed: false,
    }
}

impl CoreProtectService {
    /// Open `<data_dir>/coreprotect.db` in WAL mode and start its worker.
    pub fn open(data_dir: impl AsRef<Path>, config: CoreProtectConfig) -> Result<Self, String> {
        let data_dir = data_dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&data_dir)
            .map_err(|error| format!("create {}: {error}", data_dir.display()))?;
        let database = data_dir.join("coreprotect.db");
        let legacy = data_dir.join(LEGACY_DATABASE_DIR).join("coreprotect.db");
        let database = if !database.exists() && legacy.exists() {
            legacy
        } else {
            database
        };
        let store = SqliteStore::open(&database).map_err(|error| error.to_string())?;
        let pipeline = LogPipeline::start(store, config.pipeline_config());
        Ok(Self::build(data_dir, database, config, pipeline))
    }

    /// An in-memory engine for tests; nothing survives the process.
    pub fn open_in_memory(config: CoreProtectConfig) -> Result<Self, String> {
        let store = SqliteStore::open_in_memory().map_err(|error| error.to_string())?;
        let pipeline = LogPipeline::start(store, config.pipeline_config());
        Ok(Self::build(
            PathBuf::from("coreprotect-test"),
            PathBuf::from(":memory:"),
            config,
            pipeline,
        ))
    }

    fn build(
        data_dir: PathBuf,
        database: PathBuf,
        config: CoreProtectConfig,
        pipeline: LogPipeline,
    ) -> Self {
        Self {
            data_dir,
            database,
            config: Arc::new(RwLock::new(config)),
            pipeline: Arc::new(pipeline),
            inspector: Arc::new(Mutex::new(Inspector::new())),
            previews: Mutex::new(HashMap::new()),
            pages: Arc::new(Mutex::new(HashMap::new())),
            blacklist: RwLock::new(Blacklist::default()),
            network_debug: AtomicBool::new(false),
            started: unix_now(),
            plugin_channels: Arc::new(Mutex::new(
                crate::listeners::channel::PluginChannels::default(),
            )),
            populated_chunks: Arc::new(Mutex::new(
                crate::listeners::world::PopulatedChunks::default(),
            )),
            batch_owner: Mutex::new(None),
            effect_owner: Mutex::new(None),
            world_uuids: Mutex::new(HashMap::new()),
            active_rollback_jobs: Mutex::new(Vec::new()),
            pending_plans: Mutex::new(Vec::new()),
            aux_store: Mutex::new(None),
            rollback_store: Mutex::new(None),
            recent_activity: Mutex::new(VecDeque::new()),
        }
    }

    fn set_batch_owner(&self, owner: Option<BatchOwner>) {
        *Self::guard(&self.batch_owner) = owner;
    }

    fn batch_owner(&self) -> Option<BatchOwner> {
        Self::guard(&self.batch_owner).clone()
    }

    fn take_batch_owner(&self) -> Option<BatchOwner> {
        Self::guard(&self.batch_owner).take()
    }

    fn set_effect_owner(&self, owner: Option<EffectOwner>) {
        *Self::guard(&self.effect_owner) = owner;
    }

    fn effect_owner(&self) -> Option<EffectOwner> {
        Self::guard(&self.effect_owner).clone()
    }

    fn clear_world_uuids(&self) {
        Self::guard(&self.world_uuids).clear();
    }

    fn with_aux_store<T>(
        &self,
        operation: impl FnOnce(&SqliteStore) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        if self.database == Path::new(":memory:") {
            let store = SqliteStore::open_in_memory()?;
            return operation(&store);
        }
        let mut guard = Self::guard(&self.aux_store);
        if guard.is_none() {
            *guard = Some(SqliteStore::open_with(
                &self.database,
                StoreOptions {
                    wal: false,
                    database_lock: false,
                    checkpoint_seconds: 0,
                },
            )?);
        }
        let store = guard
            .as_ref()
            .ok_or(StoreError::Corrupt("auxiliary store unavailable"))?;
        operation(store)
    }

    fn with_rollback_store<T>(
        &self,
        operation: impl FnOnce(&SqliteStore) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        if self.database == Path::new(":memory:") {
            let store = SqliteStore::open_in_memory()?;
            return operation(&store);
        }
        let mut guard = Self::guard(&self.rollback_store);
        if guard.is_none() {
            *guard = Some(SqliteStore::open_with(
                &self.database,
                StoreOptions {
                    wal: false,
                    database_lock: false,
                    checkpoint_seconds: 0,
                },
            )?);
        }
        let store = guard
            .as_ref()
            .ok_or(StoreError::Corrupt("rollback store unavailable"))?;
        operation(store)
    }

    fn planning_grace(&self) -> Duration {
        if self.database == Path::new(":memory:") {
            return SMALL_DATABASE_PLANNING_GRACE;
        }
        let size = std::fs::metadata(&self.database)
            .map(|metadata| metadata.len())
            .unwrap_or(0);
        if size > LARGE_DATABASE_BYTES {
            LARGE_DATABASE_PLANNING_GRACE
        } else {
            SMALL_DATABASE_PLANNING_GRACE
        }
    }

    fn persist_world_uuid(&self, world: &str, uuid: WorldUuid) -> Result<(), String> {
        if self.database == Path::new(":memory:") {
            return Ok(());
        }
        self.with_aux_store(|store| store.record_or_verify_world_uuid(world, uuid))
            .map_err(|error| match error {
                StoreError::Corrupt("world uuid mismatch") => format!(
                    "world '{world}' UUID mismatch: the database already recorded a different UUID for this world"
                ),
                other => format!("persist world '{world}' UUID failed: {other}"),
            })
    }

    fn persisted_world_uuid(&self, world: &str) -> Option<String> {
        if self.database == Path::new(":memory:") {
            return None;
        }
        self.with_rollback_store(|store| store.world_uuid(world))
            .ok()
            .flatten()
    }

    /// The tracked UUID for `world`, once resolved from the host or its deterministic fallback.
    pub fn world_uuid(&self, world: &str) -> Option<WorldUuid> {
        SdkWorldId::new(world)
            .ok()
            .and_then(|id| Self::guard(&self.world_uuids).get(id.key()).copied())
    }

    pub fn tracked_world_uuids(&self) -> HashMap<String, WorldUuid> {
        Self::guard(&self.world_uuids).clone()
    }

    fn resolve_world_uuid(
        &self,
        server: &mut dyn ServerContext,
        world_id: &SdkWorldId,
    ) -> WorldUuid {
        let uuid = Self::current_world_uuid(server, world_id);
        Self::guard(&self.world_uuids).insert(world_id.key().to_owned(), uuid);
        uuid
    }

    fn current_world_uuid(server: &mut dyn ServerContext, world_id: &SdkWorldId) -> WorldUuid {
        server
            .chunk_world_host()
            .and_then(|host| host.world_uuid(world_id))
            .unwrap_or_else(|| WorldUuid::for_world_id(world_id))
    }

    fn check_world_uuid(
        &self,
        server: &mut dyn ServerContext,
        world_id: &SdkWorldId,
    ) -> Result<WorldUuid, String> {
        let current = Self::current_world_uuid(server, world_id);
        if let Some(stored) = self.persisted_world_uuid(world_id.key())
            && stored != current.to_string()
        {
            return Err(format!(
                "world '{}' UUID changed from {stored} to {current}; refusing rollback into a mismatched world",
                world_id.key()
            ));
        }
        let mut tracked = Self::guard(&self.world_uuids);
        if let Some(recorded) = tracked.get(world_id.key()) {
            if *recorded != current {
                return Err(format!(
                    "world '{}' UUID changed from {recorded} to {current}; refusing rollback into a mismatched world",
                    world_id.key()
                ));
            }
            return Ok(*recorded);
        }
        tracked.insert(world_id.key().to_owned(), current);
        Ok(current)
    }

    fn track_server_worlds(&self, server: &mut dyn ServerContext) -> Result<(), String> {
        let ids = server.world_ids();
        for id in ids {
            let uuid = self.resolve_world_uuid(server, &id);
            self.persist_world_uuid(id.key(), uuid)?;
        }
        Ok(())
    }

    fn emit_feedback(
        &self,
        server: &mut dyn ServerContext,
        location: Option<Location>,
        player: Option<PlayerId>,
        particle_key: &'static str,
        sound_key: &'static str,
        pitch: f32,
    ) {
        let Some(owner) = self.effect_owner() else {
            return;
        };
        let Ok(sound) = Sound::new(
            NamespacedKey::from_static("minecraft", sound_key),
            SoundCategory::Master,
            1.0,
            pitch,
        ) else {
            return;
        };
        let particle = Particle::new(
            NamespacedKey::from_static("minecraft", particle_key),
            12,
            0.25,
            0.25,
            0.25,
            0.02,
        );
        let Some(host) = server.effect_host() else {
            return;
        };
        if let Some(location) = &location {
            let _ = EffectHost::spawn_particle(host, &owner, location, &particle);
        }
        if let Some(player) = player {
            let _ = EffectHost::play_sound(host, &owner, player, &sound);
        }
    }

    fn guard<T>(lock: &Mutex<T>) -> MutexGuard<'_, T> {
        lock.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    /// The client-mod handshake registry, shared with the channel listeners.
    pub fn plugin_channels(&self) -> Arc<Mutex<crate::listeners::channel::PluginChannels>> {
        Arc::clone(&self.plugin_channels)
    }

    /// The in-memory chunk-population map, shared with the world listeners.
    pub fn populated_chunks(&self) -> Arc<Mutex<crate::listeners::world::PopulatedChunks>> {
        Arc::clone(&self.populated_chunks)
    }

    pub fn database(&self) -> &Path {
        &self.database
    }

    pub fn started(&self) -> Timestamp {
        self.started
    }

    pub fn config(&self) -> CoreProtectConfig {
        self.config
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The one pipeline listeners and commands share.
    pub fn pipeline(&self) -> Arc<LogPipeline> {
        Arc::clone(&self.pipeline)
    }

    pub fn inspector_handle(&self) -> Arc<Mutex<Inspector>> {
        Arc::clone(&self.inspector)
    }

    pub fn config_handle(&self) -> Arc<RwLock<CoreProtectConfig>> {
        Arc::clone(&self.config)
    }

    pub fn network_debug(&self) -> bool {
        self.network_debug.load(Ordering::Relaxed)
    }

    pub fn set_network_debug(&self, enabled: bool) {
        self.network_debug.store(enabled, Ordering::Relaxed);
    }

    /// Push one event into the logger's bounded queue.
    pub fn log(&self, event: LogEvent) -> PushOutcome {
        self.pipeline.log(event)
    }

    /// Push one event unless the blacklist silences it, for listeners without a `ServerContext`.
    pub fn log_service(&self, event: LogEvent) {
        if self.drops_event(&event) {
            return;
        }
        self.log(event);
    }

    /// Whether one event's actor, material or command is on the loaded blacklist.
    pub(crate) fn drops_event(&self, event: &LogEvent) -> bool {
        self.is_blacklisted(&blacklist_entry(event))
    }

    pub fn is_blacklisted(&self, entry: &BlacklistEntry<'_>) -> bool {
        self.blacklist
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .blocks(entry)
    }

    pub fn stats(&self) -> PipelineSnapshot {
        self.pipeline.stats()
    }

    pub fn paused(&self) -> bool {
        self.pipeline.paused()
    }

    /// Record one short audit or rollback line for the admin-console panel.
    pub fn record_activity(&self, line: impl Into<String>) {
        let mut activity = Self::guard(&self.recent_activity);
        activity.push_back(line.into());
        while activity.len() > PANEL_ACTIVITY_LIMIT {
            activity.pop_front();
        }
    }

    /// Recent audit/rollback activity newest first, for panels and commands.
    pub fn recent_activity(&self) -> Vec<String> {
        Self::guard(&self.recent_activity)
            .iter()
            .rev()
            .cloned()
            .collect()
    }

    /// Admin-console panel builder for recent audit/rollback activity and evidence summary.
    pub fn panel_descriptor(&self) -> PanelDescriptor {
        let stats = self.stats();
        let active_jobs = Self::guard(&self.active_rollback_jobs).len();
        let pending_plans = Self::guard(&self.pending_plans).len();
        let recent = self.recent_activity();
        let last = self.last_rollback().ok().flatten();
        let mut widgets = vec![
            PanelWidget::metric("events_pushed", stats.pushed as f64),
            PanelWidget::metric("events_written", stats.written as f64),
            PanelWidget::metric("events_dropped", stats.dropped as f64),
            PanelWidget::metric("failed_batches", stats.failed_batches as f64),
            PanelWidget::metric("active_rollback_jobs", active_jobs as f64),
            PanelWidget::metric("pending_plans", pending_plans as f64),
            PanelWidget::new(Component::text(format!(
                "paused={} last_error={}",
                stats.paused,
                stats.last_error.as_deref().unwrap_or("none")
            ))),
        ];
        let log_lines = if recent.is_empty() {
            vec!["No recent audit or rollback activity.".to_owned()]
        } else {
            recent
        };
        widgets.push(PanelWidget::log(log_lines));
        let rows = match &last {
            Some(info) => vec![vec![
                info.id.to_string(),
                info.timestamp.to_string(),
                info.user.clone(),
                info.direction.clone(),
                info.rows.to_string(),
            ]],
            None => vec![vec![
                "-".to_owned(),
                "-".to_owned(),
                "-".to_owned(),
                "none".to_owned(),
                "0".to_owned(),
            ]],
        };
        widgets.push(PanelWidget::Table {
            columns: vec![
                "id".to_owned(),
                "timestamp".to_owned(),
                "user".to_owned(),
                "direction".to_owned(),
                "rows".to_owned(),
            ],
            rows,
        });
        let mut panel = PanelDescriptor::new(PANEL_ID, Component::text("Sunrise CoreProtect"))
            .with_revision(stats.written)
            .with_widgets(widgets)
            .with_evidence(
                EvidenceRef::new("sqlite", self.database.display().to_string())
                    .with_label("CoreProtect SQLite database"),
            )
            .with_evidence(
                EvidenceRef::new("config", CONFIG_PATH).with_label("CoreProtect configuration"),
            )
            .with_evidence(
                EvidenceRef::new(
                    "pipeline",
                    format!(
                        "pushed={};written={};dropped={};failed={}",
                        stats.pushed, stats.written, stats.dropped, stats.failed_batches
                    ),
                )
                .with_label("Logger pipeline counters"),
            );
        if let Some(info) = &last {
            panel = panel.with_evidence(
                EvidenceRef::new("rollback", info.id.to_string())
                    .with_label(format!("Latest {} by {}", info.direction, info.user)),
            );
        }
        panel
    }

    fn with_pipeline<T>(
        &self,
        send: impl FnOnce(&LogPipeline) -> Result<Receiver<StoreResult<T>>, PipelineError>,
    ) -> Result<T, StoreError> {
        let receiver = send(&self.pipeline).map_err(|error| StoreError::Busy(error.to_string()))?;
        match receiver.recv_timeout(Duration::from_secs(5)) {
            Ok(result) => result,
            Err(_) => Err(StoreError::Busy(
                "the log worker did not answer within 5s".to_owned(),
            )),
        }
    }

    pub fn block_at(
        &self,
        world: &str,
        pos: Position,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<BlockRow>, StoreError> {
        self.with_pipeline(|pipeline| pipeline.block_at(world, pos, limit, offset))
    }

    pub fn blocks(
        &self,
        world: &str,
        filter: Filter,
        order: Order,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<BlockRow>, StoreError> {
        self.with_pipeline(|pipeline| pipeline.blocks(world, filter, order, limit, offset))
    }

    pub fn containers(
        &self,
        world: &str,
        filter: Filter,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<ContainerRow>, StoreError> {
        self.with_pipeline(|pipeline| pipeline.containers(world, filter, limit, offset))
    }

    pub fn containers_at(
        &self,
        world: &str,
        pos: Position,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<ContainerRow>, StoreError> {
        self.with_pipeline(|pipeline| pipeline.containers_at(world, pos, limit, offset))
    }

    pub fn entities(
        &self,
        world: &str,
        filter: Filter,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<EntityRow>, StoreError> {
        self.with_pipeline(|pipeline| pipeline.entities(world, filter, limit, offset))
    }

    pub fn items(
        &self,
        world: &str,
        filter: Filter,
        order: Order,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<ItemRow>, StoreError> {
        self.with_pipeline(|pipeline| pipeline.items(world, filter, order, limit, offset))
    }

    pub fn messages(
        &self,
        world: &str,
        filter: Filter,
        order: Order,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<crate::store::MessageRow>, StoreError> {
        self.with_pipeline(|pipeline| pipeline.messages(world, filter, order, limit, offset))
    }

    pub fn sessions(
        &self,
        filter: Filter,
        order: Order,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<crate::store::SessionRow>, StoreError> {
        self.with_pipeline(|pipeline| pipeline.sessions(filter, order, limit, offset))
    }

    pub fn usernames(
        &self,
        filter: Filter,
        order: Order,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<crate::store::UsernameRow>, StoreError> {
        self.with_pipeline(|pipeline| pipeline.usernames(filter, order, limit, offset))
    }

    pub fn count(&self, world: &str, filter: Filter) -> Result<i64, StoreError> {
        self.with_pipeline(|pipeline| pipeline.count(world, filter))
    }

    pub fn summary(&self, world: &str, filter: Filter) -> Result<Vec<(String, i64)>, StoreError> {
        self.with_pipeline(|pipeline| pipeline.summary(world, filter))
    }

    pub fn lookup_counts(&self, world: &str, filter: Filter) -> Result<LookupCounts, StoreError> {
        let blocks = self.count(world, filter.clone())?;
        if self.database != Path::new(":memory:") {
            return self.with_aux_store(|store| {
                Ok(LookupCounts {
                    blocks,
                    containers: store.count_containers(world, &filter)?,
                    entities: store.count_entities(world, &filter)?,
                    items: store.count_items(world, &filter)?,
                    messages: store.count_messages(world, &filter)?,
                    sessions: store.count_sessions(&filter)?,
                    usernames: store.count_usernames(&filter)?,
                })
            });
        }
        let containers =
            count_pages(|limit, offset| self.containers(world, filter.clone(), limit, offset))?;
        let entities =
            count_pages(|limit, offset| self.entities(world, filter.clone(), limit, offset))?;
        let items = count_pages(|limit, offset| {
            self.items(world, filter.clone(), Order::NewestFirst, limit, offset)
        })?;
        let messages = count_pages(|limit, offset| {
            self.messages(world, filter.clone(), Order::NewestFirst, limit, offset)
        })?;
        let sessions = count_pages(|limit, offset| {
            self.sessions(filter.clone(), Order::NewestFirst, limit, offset)
        })?;
        let usernames = count_pages(|limit, offset| {
            self.usernames(filter.clone(), Order::NewestFirst, limit, offset)
        })?;
        Ok(LookupCounts {
            blocks,
            containers,
            entities,
            items,
            messages,
            sessions,
            usernames,
        })
    }

    pub fn purge_before(&self, before: Timestamp) -> Result<usize, StoreError> {
        self.with_pipeline(|pipeline| pipeline.purge_before(before))
    }

    pub fn purge_with_filter(
        &self,
        world_name: Option<&str>,
        user_name: Option<&str>,
        older_than_secs: Option<i64>,
    ) -> Result<usize, String> {
        let world_id = match world_name {
            Some(name) => match self
                .lookup_id("worlds", name)
                .map_err(|error| error.to_string())?
            {
                Some(id) => Some(id),
                None => return Err(format!("unknown world '{name}'")),
            },
            None => None,
        };
        let user_id = match user_name {
            Some(name) => match self
                .lookup_id("users", name)
                .map_err(|error| error.to_string())?
            {
                Some(id) => Some(id),
                None => return Err(format!("unknown user '{name}'")),
            },
            None => None,
        };
        if self.database == Path::new(":memory:") {
            return match older_than_secs {
                Some(seconds) => self
                    .purge_before(unix_now().saturating_sub(seconds))
                    .map_err(|error| error.to_string()),
                None => Ok(0),
            };
        }
        self.with_aux_store(|store| store.purge_with_filter(world_id, user_id, older_than_secs))
            .map_err(|error| error.to_string())
    }

    fn lookup_id(&self, table: &str, name: &str) -> Result<Option<i64>, StoreError> {
        if self.database == Path::new(":memory:") {
            return Ok(None);
        }
        let conn = Connection::open(&self.database)?;
        let id = match table {
            "worlds" => conn
                .query_row("SELECT id FROM worlds WHERE name = ?1", [name], |row| {
                    row.get(0)
                })
                .optional()?,
            "users" => conn
                .query_row("SELECT id FROM users WHERE name = ?1", [name], |row| {
                    row.get(0)
                })
                .optional()?,
            _ => None,
        };
        Ok(id)
    }

    pub fn import_java_db(&self, path: &Path) -> Result<JavaImportStats, String> {
        if self.database == Path::new(":memory:") {
            return Err("cannot import into an in-memory CoreProtect database".to_owned());
        }
        self.flush()?;
        let mut conn = Connection::open(&self.database)
            .map_err(|error| format!("open destination database: {error}"))?;
        conn.busy_timeout(Duration::from_secs(5))
            .map_err(|error| format!("configure destination database: {error}"))?;
        import_java_coreprotect_db(path, &mut conn)
    }

    fn container_slot(&self, row: &ContainerRow) -> Option<usize> {
        if self.database == Path::new(":memory:") {
            return None;
        }
        let conn = Connection::open(&self.database).ok()?;
        conn.busy_timeout(Duration::from_secs(1)).ok()?;
        let source: Option<i64> = conn
            .query_row(
                "SELECT slot FROM container_logs WHERE id = ?1",
                params![row.id],
                |result| result.get(0),
            )
            .optional()
            .ok()
            .flatten();
        let slot = source.or_else(|| {
            conn.query_row(
                "SELECT slot FROM container_rolled_back WHERE original_id = ?1 LIMIT 1",
                params![row.id],
                |result| result.get(0),
            )
            .optional()
            .ok()
            .flatten()
        });
        slot.and_then(|value| usize::try_from(value).ok())
    }

    /// Truncate the WAL and `VACUUM` the database after an explicit `/co purge #optimize`.
    pub fn optimize(&self) -> Result<(), String> {
        self.with_pipeline(|pipeline| pipeline.optimize())
            .map_err(|error| error.to_string())
    }

    /// Pause (`false`) or resume (`true`) new log writes.
    pub fn set_paused(&self, paused: bool) -> bool {
        if paused {
            self.pipeline.pause();
        } else {
            self.pipeline.resume();
        }
        true
    }

    /// Commit everything buffered so far.
    pub fn flush(&self) -> Result<(), String> {
        let config = self.config();
        self.pipeline
            .flush(Duration::from_secs(config.batch_ms.max(1) / 1000 + 5))
            .map_err(|error| error.to_string())
    }

    /// Flush, stop the worker and drop every per-player preview or inspector toggle.
    pub fn shutdown(&self) {
        let _ = self.pipeline.shutdown();
        Self::guard(self.inspector.as_ref()).clear();
        Self::guard(&self.previews).clear();
        Self::guard(self.pages.as_ref()).clear();
        Self::guard(&self.active_rollback_jobs).clear();
        Self::guard(&self.pending_plans).clear();
        Self::guard(&self.aux_store).take();
        Self::guard(&self.rollback_store).take();
    }

    // -- inspector ---------------------------------------------------------

    /// Toggle `/co i` for `player`, returning whether it is now on.
    pub fn toggle_inspector(&self, player: &str) -> bool {
        Self::guard(self.inspector.as_ref()).toggle(player)
    }

    pub fn inspector_enabled(&self, player: &str) -> bool {
        Self::guard(self.inspector.as_ref()).is_inspecting(player)
    }

    /// Format one inspector click at `pos` in `world`.
    pub fn inspect_click(
        &self,
        world: &str,
        pos: Position,
        click: Click,
        face: Face,
        limit: u32,
    ) -> Result<Vec<String>, StoreError> {
        let now = unix_now();
        let target = inspect_target(pos, click, face);
        match target.lookup {
            Lookup::Block => {
                let rows = self.block_at(world, target.position, limit.max(1), 0)?;
                Ok(rows.iter().map(|row| format_row(row, now)).collect())
            }
            Lookup::Container => {
                let rows = self.containers_at(world, target.position, limit.max(1), 0)?;
                Ok(rows
                    .iter()
                    .map(|row| {
                        format!(
                            "[{}] {} {} {} x{}",
                            crate::inspect::humanize_age(now, row.timestamp),
                            row.user,
                            action_label(row.action),
                            row.material,
                            row.amount.abs()
                        )
                    })
                    .collect())
            }
        }
    }

    // -- previews ----------------------------------------------------------

    fn player_key(player: &str) -> String {
        player.trim().to_ascii_lowercase()
    }

    /// Open or replace `player`'s pending preview, pruning expired ones first.
    pub fn set_preview(&self, pending: PendingRollback) {
        let now = unix_now();
        let mut previews = Self::guard(&self.previews);
        previews.retain(|_, preview| !preview.is_expired(now));
        previews.insert(Self::player_key(&pending.player), pending);
    }

    pub fn preview_count(&self) -> usize {
        let now = unix_now();
        Self::guard(&self.previews)
            .values()
            .filter(|preview| !preview.is_expired(now))
            .count()
    }

    /// Take `player`'s preview, refusing an expired one.
    pub fn take_preview(&self, player: &str) -> Option<PendingRollback> {
        let now = unix_now();
        let mut previews = Self::guard(&self.previews);
        let pending = previews.remove(&Self::player_key(player))?;
        if pending.is_expired(now) {
            None
        } else {
            Some(pending)
        }
    }

    pub fn cancel_preview(&self, player: &str) -> bool {
        Self::guard(&self.previews)
            .remove(&Self::player_key(player))
            .is_some()
    }

    pub fn preview_summary(&self, player: &str) -> Option<(usize, i64)> {
        let previews = Self::guard(&self.previews);
        previews.get(&Self::player_key(player)).map(|pending| {
            (
                pending.total_rows(),
                PREVIEW_TTL - (unix_now() - pending.created),
            )
        })
    }

    // -- lookup pages ------------------------------------------------------

    pub fn remember_page(&self, player: &str, lines: Vec<String>) {
        Self::guard(self.pages.as_ref()).insert(Self::player_key(player), lines);
    }

    pub fn page(&self, player: &str, page: u32, rows: u32) -> Option<(u32, u32, Vec<String>)> {
        let pages = Self::guard(self.pages.as_ref());
        let lines = pages.get(&Self::player_key(player))?;
        let row_count = rows.max(1) as usize;
        let total_pages = lines.len().div_ceil(row_count).max(1) as u32;
        let page = page.max(1).min(total_pages);
        let start = (page as usize - 1) * row_count;
        let end = (start + row_count).min(lines.len());
        Some((
            page,
            total_pages,
            lines.get(start..end).unwrap_or(&[]).to_vec(),
        ))
    }

    // -- rollback / restore / undo ----------------------------------------

    /// Apply `rows` to the live world and mirror/flag them under one rollback id.
    pub fn apply_move(
        &self,
        server: &mut dyn ServerContext,
        user: &str,
        direction: Direction,
        blocks: &[BlockRow],
        containers: &[ContainerRow],
        entities: &[EntityRow],
        items: &[ItemRow],
    ) -> Result<(RecordId, AppliedCounts), String> {
        self.apply_move_with_deadline(
            server, user, direction, blocks, containers, entities, items, None,
        )
    }

    fn apply_move_with_deadline(
        &self,
        server: &mut dyn ServerContext,
        user: &str,
        direction: Direction,
        blocks: &[BlockRow],
        containers: &[ContainerRow],
        entities: &[EntityRow],
        items: &[ItemRow],
        deadline: Option<Instant>,
    ) -> Result<(RecordId, AppliedCounts), String> {
        let total_rows = blocks
            .len()
            .saturating_add(containers.len())
            .saturating_add(entities.len())
            .saturating_add(items.len());
        ensure_rollback_plan_within_limit(total_rows)?;
        self.prevalidate_move_worlds(server, blocks, containers, entities, items)?;
        let label = match direction {
            Direction::Rollback => "rollback",
            Direction::Restore => "restore",
        };
        let rollback_id = self.begin_rollback_row(user, label)?;
        let state = match direction {
            Direction::Rollback => RollbackState::RolledBack,
            Direction::Restore => RollbackState::Restored,
        };
        let config = self.config();
        let defer = plan_exceeds_budget(&config, blocks);
        let mut remaining = blocks.to_vec();
        let applied_blocks = match apply_blocks_budget(
            self,
            server,
            direction,
            &mut remaining,
            defer.then_some(1),
            deadline,
        ) {
            Ok(applied) => applied,
            Err((partial, error)) => {
                return Err(self.discard_or_flag_failed_move(rollback_id, state, &partial, error));
            }
        };
        let applied = AppliedWorld {
            blocks: applied_blocks,
            containers: apply_containers(self, server, direction, containers),
            entities: if self.config().rollback_entities {
                apply_entities(server, direction, entities)
            } else {
                AppliedIds::default()
            },
            items: apply_items(server, direction, items),
        };
        self.flag_world(rollback_id, state, &applied)?;
        let counts = applied.counts(chunks(blocks));
        if !remaining.is_empty() {
            let total_rows = blocks.len() + containers.len() + entities.len() + items.len();
            let job_id = self.create_job_row(user, label, total_rows)?;
            let applied_rows = counts.total();
            self.update_job_progress_row(job_id, applied_rows as i64)?;
            let job = ActiveRollbackJob {
                job_id,
                rollback_id,
                user: user.to_owned(),
                direction,
                state,
                remaining_blocks: remaining,
                total_rows,
                applied_rows,
            };
            Self::guard(&self.active_rollback_jobs).push(job);
        }
        self.record_activity(format!(
            "{label} #{rollback_id} by {user}: {} row(s) ({} block(s), {} container(s), {} entity(ies), {} item(s))",
            counts.total(),
            counts.blocks,
            counts.containers,
            counts.entities,
            counts.items
        ));
        self.emit_move_feedback(server, user, direction, blocks);
        Ok((rollback_id, counts))
    }

    fn discard_or_flag_failed_move(
        &self,
        rollback_id: RecordId,
        state: RollbackState,
        blocks: &AppliedIds,
        error: String,
    ) -> String {
        if blocks.ids.is_empty() {
            if let Err(cleanup) = self.with_pipeline(|pipeline| pipeline.finish_undo(rollback_id)) {
                return format!("{error}; failed to discard empty rollback row: {cleanup}");
            }
        } else if let Err(flag_error) = self.flag(
            rollback_id,
            crate::types::Table::Block,
            blocks.ids.iter().copied(),
            state,
        ) {
            return format!("{error}; failed to flag partial rollback rows: {flag_error}");
        }
        error
    }

    fn flag_world(
        &self,
        rollback_id: RecordId,
        state: RollbackState,
        applied: &AppliedWorld,
    ) -> Result<(), String> {
        self.flag(
            rollback_id,
            crate::types::Table::Block,
            applied.blocks.ids.iter().copied(),
            state,
        )?;
        self.flag(
            rollback_id,
            crate::types::Table::Container,
            applied.containers.ids.iter().copied(),
            state,
        )?;
        self.flag(
            rollback_id,
            crate::types::Table::Entity,
            applied.entities.ids.iter().copied(),
            state,
        )?;
        self.flag(
            rollback_id,
            crate::types::Table::Item,
            applied.items.ids.iter().copied(),
            state,
        )?;
        Ok(())
    }

    fn prevalidate_move_worlds(
        &self,
        server: &mut dyn ServerContext,
        blocks: &[BlockRow],
        containers: &[ContainerRow],
        entities: &[EntityRow],
        items: &[ItemRow],
    ) -> Result<(), String> {
        let mut worlds: Vec<&str> = Vec::new();
        for row in blocks {
            let world = row.world.as_str();
            if !world.is_empty() && !worlds.contains(&world) {
                worlds.push(world);
            }
        }
        for row in containers {
            let world = row.world.as_str();
            if !world.is_empty() && !worlds.contains(&world) {
                worlds.push(world);
            }
        }
        for row in entities {
            let world = row.world.as_str();
            if !world.is_empty() && !worlds.contains(&world) {
                worlds.push(world);
            }
        }
        for row in items {
            let world = row.world.as_str();
            if !world.is_empty() && !worlds.contains(&world) {
                worlds.push(world);
            }
        }
        for world in worlds {
            if let Some(world_id) = world_id(world) {
                self.check_world_uuid(server, &world_id)?;
            }
        }
        Ok(())
    }

    fn begin_rollback_row(&self, user: &str, label: &str) -> Result<RecordId, String> {
        if self.database == Path::new(":memory:") {
            return self
                .with_pipeline(|pipeline| {
                    pipeline.begin_rollback(user.to_owned(), label.to_owned())
                })
                .map_err(|error| error.to_string());
        }
        self.with_rollback_store(|store| store.begin_rollback(user, label))
            .map_err(|error| error.to_string())
    }

    fn create_job_row(
        &self,
        user: &str,
        kind: &str,
        total_rows: usize,
    ) -> Result<RecordId, String> {
        let user_id = self
            .lookup_id("users", user)
            .map_err(|error| error.to_string())?;
        self.with_rollback_store(|store| {
            store.create_rollback_job(user_id, kind, total_rows as i64)
        })
        .map_err(|error| error.to_string())
    }

    fn update_job_progress_row(&self, job_id: RecordId, applied_rows: i64) -> Result<(), String> {
        self.with_rollback_store(|store| store.update_rollback_job_progress(job_id, applied_rows))
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    fn finish_job_row(&self, job_id: RecordId) -> Result<(), String> {
        self.with_rollback_store(|store| store.finish_rollback_job(job_id))
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    fn cancel_job_row(&self, job_id: RecordId) -> Result<(), String> {
        self.with_rollback_store(|store| store.cancel_rollback_job(job_id))
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    /// Number of rollback/restore plans still running on a background planning thread.
    pub fn pending_plan_count(&self) -> usize {
        Self::guard(&self.pending_plans).len()
    }

    /// Block until every pending planning query finishes and start its first apply slice.
    pub fn wait_for_pending_plans(&self, server: &mut dyn ServerContext) {
        loop {
            let pending = {
                let mut guard = Self::guard(&self.pending_plans);
                if guard.is_empty() {
                    return;
                }
                std::mem::take(&mut *guard)
            };
            let mut keep = Vec::new();
            for plan in pending {
                match plan.receiver.recv_timeout(Duration::from_secs(30)) {
                    Ok(result) => self.finish_planned_move(server, &plan, result, None),
                    Err(RecvTimeoutError::Timeout) => keep.push(plan),
                    Err(RecvTimeoutError::Disconnected) => self.finish_planned_move(
                        server,
                        &plan,
                        Err("planning worker disconnected".to_owned()),
                        None,
                    ),
                }
            }
            if !keep.is_empty() {
                Self::guard(&self.pending_plans).extend(keep);
            }
        }
    }

    pub fn tick_rollback_jobs(&self, server: &mut dyn ServerContext) {
        let deadline = Instant::now() + MAX_ROLLBACK_TICK_BUDGET;
        let jobs = {
            let mut guard = Self::guard(&self.active_rollback_jobs);
            std::mem::take(&mut *guard)
        };
        let mut keep = Vec::new();
        for mut job in jobs {
            match self.advance_rollback_job(server, &mut job, Some(deadline)) {
                Ok(true) => {}
                Ok(false) => keep.push(job),
                Err(error) => {
                    let _ = self.cancel_job_row(job.job_id);
                    server.logger().warn(
                        PLUGIN_NAME,
                        &format!("rollback job {} failed: {error}", job.job_id),
                    );
                }
            }
        }
        if !keep.is_empty() {
            Self::guard(&self.active_rollback_jobs).extend(keep);
        }
        self.poll_pending_plans(server, Some(deadline));
    }

    fn poll_pending_plans(&self, server: &mut dyn ServerContext, deadline: Option<Instant>) {
        let pending = {
            let mut guard = Self::guard(&self.pending_plans);
            if guard.is_empty() {
                return;
            }
            std::mem::take(&mut *guard)
        };
        let mut keep = Vec::new();
        for plan in pending {
            match plan.receiver.try_recv() {
                Ok(result) => self.finish_planned_move(server, &plan, result, deadline),
                Err(TryRecvError::Empty) => keep.push(plan),
                Err(TryRecvError::Disconnected) => self.finish_planned_move(
                    server,
                    &plan,
                    Err("planning worker disconnected".to_owned()),
                    deadline,
                ),
            }
        }
        if !keep.is_empty() {
            Self::guard(&self.pending_plans).extend(keep);
        }
    }

    fn finish_planned_move(
        &self,
        server: &mut dyn ServerContext,
        plan: &PendingPlan,
        result: Result<PendingRollback, String>,
        deadline: Option<Instant>,
    ) {
        let verb = match plan.direction {
            Direction::Rollback => "rollback",
            Direction::Restore => "restore",
        };
        let pending = match result {
            Ok(pending) => pending,
            Err(error) => {
                server.logger().warn(
                    PLUGIN_NAME,
                    &format!("async {verb} planning for {} failed: {error}", plan.player),
                );
                return;
            }
        };
        if pending.total_rows() == 0 {
            if !plan.silent {
                server.logger().info(
                    PLUGIN_NAME,
                    &format!("async {verb} for {} matched no rows", plan.player),
                );
            }
            return;
        }
        match self.apply_move_with_deadline(
            server,
            &plan.player,
            plan.direction,
            &pending.blocks,
            &pending.containers,
            &pending.entities,
            &pending.items,
            deadline,
        ) {
            Ok((id, counts)) => {
                if !plan.silent {
                    server.logger().info(
                        PLUGIN_NAME,
                        &format!(
                            "async {verb} for {} started [rollback #{id}]: {} row(s), {} block(s)",
                            plan.player,
                            counts.total(),
                            counts.blocks
                        ),
                    );
                }
            }
            Err(error) => {
                server.logger().warn(
                    PLUGIN_NAME,
                    &format!("async {verb} for {} failed: {error}", plan.player),
                );
            }
        }
    }

    fn advance_rollback_job(
        &self,
        server: &mut dyn ServerContext,
        job: &mut ActiveRollbackJob,
        deadline: Option<Instant>,
    ) -> Result<bool, String> {
        if job.is_complete() {
            self.finish_job_row(job.job_id)?;
            return Ok(true);
        }
        let applied = match apply_blocks_budget(
            self,
            server,
            job.direction,
            &mut job.remaining_blocks,
            Some(1),
            deadline,
        ) {
            Ok(applied) => applied,
            Err((partial, error)) => {
                if !partial.ids.is_empty() {
                    job.applied_rows += partial.ids.len();
                    let _ = self.flag_block_batch_with_progress(
                        job.job_id,
                        job.rollback_id,
                        &partial.ids,
                        job.state,
                        job.applied_rows,
                    );
                }
                return Err(error);
            }
        };
        if !applied.ids.is_empty() {
            job.applied_rows += applied.ids.len();
            self.flag_block_batch_with_progress(
                job.job_id,
                job.rollback_id,
                &applied.ids,
                job.state,
                job.applied_rows,
            )?;
        }
        if job.is_complete() {
            self.finish_job_row(job.job_id)?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn flag_block_batch_with_progress(
        &self,
        job_id: RecordId,
        rollback_id: RecordId,
        ids: &[RecordId],
        state: RollbackState,
        applied_rows: usize,
    ) -> Result<(), String> {
        if self.database == Path::new(":memory:") {
            self.flag(
                rollback_id,
                crate::types::Table::Block,
                ids.iter().copied(),
                state,
            )?;
            return self.update_job_progress_row(job_id, applied_rows as i64);
        }
        self.with_rollback_store(|store| {
            store.apply_rollback_state_and_job_progress(
                rollback_id,
                crate::types::Table::Block,
                ids,
                state,
                job_id,
                applied_rows as i64,
            )
        })
        .map(|_| ())
        .map_err(|error| error.to_string())
    }

    fn recover_stale_rollback_jobs(&self) -> Result<usize, String> {
        let jobs = self
            .with_aux_store(|store| store.active_rollback_jobs())
            .map_err(|error| error.to_string())?;
        let mut recovered = 0;
        for job in jobs {
            if job.status == "running" {
                self.cancel_job_row(job.id)?;
                recovered += 1;
            }
        }
        Ok(recovered)
    }

    pub fn cancel_active_rollback(&self, user_name: &str) -> Result<usize, String> {
        let pending_cancelled = {
            let mut guard = Self::guard(&self.pending_plans);
            let before = guard.len();
            guard.retain(|plan| !plan.player.trim().eq_ignore_ascii_case(user_name.trim()));
            before - guard.len()
        };
        let cancelled = {
            let mut guard = Self::guard(&self.active_rollback_jobs);
            let jobs = std::mem::take(&mut *guard);
            let (cancelled, kept): (Vec<_>, Vec<_>) =
                jobs.into_iter().partition(|job| job.owned_by(user_name));
            *guard = kept;
            cancelled
        };
        let count = cancelled.len() + pending_cancelled;
        for job in cancelled {
            self.cancel_job_row(job.job_id)?;
        }
        Ok(count)
    }

    fn cancel_all_active_rollbacks(&self) {
        Self::guard(&self.pending_plans).clear();
        let jobs = {
            let mut guard = Self::guard(&self.active_rollback_jobs);
            std::mem::take(&mut *guard)
        };
        for job in jobs {
            let _ = self.cancel_job_row(job.job_id);
        }
    }

    fn emit_move_feedback(
        &self,
        server: &mut dyn ServerContext,
        user: &str,
        direction: Direction,
        blocks: &[BlockRow],
    ) {
        let player = server.player_by_name(user);
        let block_location = blocks.first().and_then(|row| {
            SdkWorldId::new(row.world.clone()).ok().map(|world| {
                Location::at(
                    world,
                    f64::from(row.pos.x) + 0.5,
                    f64::from(row.pos.y) + 0.5,
                    f64::from(row.pos.z) + 0.5,
                )
            })
        });
        let location = block_location.or_else(|| player.and_then(|id| player_location(server, id)));
        let (particle, sound, pitch) = match direction {
            Direction::Rollback => ("cloud", "entity.experience_orb.pickup", 0.8),
            Direction::Restore => ("happy_villager", "entity.experience_orb.pickup", 1.2),
        };
        self.emit_feedback(server, location, player, particle, sound, pitch);
    }

    fn flag(
        &self,
        rollback_id: RecordId,
        table: crate::types::Table,
        ids: impl Iterator<Item = RecordId>,
        state: RollbackState,
    ) -> Result<(), String> {
        let ids: Vec<RecordId> = ids.collect();
        if ids.is_empty() {
            return Ok(());
        }
        if self.database == Path::new(":memory:") {
            self.with_pipeline(|pipeline| {
                pipeline.apply_rollback_state(rollback_id, table, ids, state)
            })
            .map_err(|error| error.to_string())?;
            return Ok(());
        }
        self.with_rollback_store(|store| {
            store.apply_rollback_state(rollback_id, table, &ids, state)
        })
        .map_err(|error| error.to_string())?;
        Ok(())
    }

    /// The newest move a moderator can still undo.
    pub fn last_rollback(&self) -> Result<Option<RollbackInfo>, String> {
        self.with_pipeline(|pipeline| pipeline.last_rollback())
            .map_err(|error| error.to_string())
    }

    /// Undo the newest move, returning what it touched.
    pub fn undo_last(
        &self,
        server: &mut dyn ServerContext,
    ) -> Result<Option<(RollbackInfo, AppliedCounts)>, String> {
        self.undo_last_for_user(server, None)
    }

    fn last_rollback_for_user(&self, user: &str) -> Result<Option<RollbackInfo>, String> {
        if let Some(user_id) = self
            .lookup_id("users", user)
            .map_err(|error| error.to_string())?
        {
            let info = self
                .with_aux_store(|store| store.last_rollback_for_user(user_id))
                .map_err(|error| error.to_string())?;
            return Ok(info);
        }
        Ok(self
            .last_rollback()?
            .filter(|info| info.user.eq_ignore_ascii_case(user.trim())))
    }

    /// Undo the newest move by `user_name`, or the newest move overall when `None`.
    pub fn undo_last_for_user(
        &self,
        server: &mut dyn ServerContext,
        user_name: Option<&str>,
    ) -> Result<Option<(RollbackInfo, AppliedCounts)>, String> {
        let info = match user_name {
            Some(user) => self.last_rollback_for_user(user)?,
            None => self.last_rollback()?,
        };
        let Some(info) = info else {
            return Ok(None);
        };
        let rows: RollbackRows = self
            .with_pipeline(|pipeline| pipeline.rollback_rows(info.id))
            .map_err(|error| error.to_string())?;
        let direction = if info.direction.eq_ignore_ascii_case("restore") {
            Direction::Rollback
        } else {
            Direction::Restore
        };
        let applied = self
            .apply_world(
                server,
                direction,
                &rows.blocks,
                &rows.containers,
                &rows.entities,
                &rows.items,
                None,
            )
            .map_err(|(_, error)| error)?;
        let counts = applied.counts(chunks(&rows.blocks));
        // A partial world write must leave the move undoable: retrying `/co undo` is the only
        // way to finish the rows the world refused.
        if counts.failed() == 0 {
            self.with_pipeline(|pipeline| pipeline.finish_undo(info.id))
                .map_err(|error| error.to_string())?;
        }
        self.record_activity(format!(
            "undo #{} from {}: {} row(s), {} failed",
            info.id,
            info.direction,
            counts.total(),
            counts.failed()
        ));
        Ok(Some((info, counts)))
    }

    /// Write each row's pre- or post-action state into the live world.
    fn apply_world(
        &self,
        server: &mut dyn ServerContext,
        direction: Direction,
        blocks: &[BlockRow],
        containers: &[ContainerRow],
        entities: &[EntityRow],
        items: &[ItemRow],
        deadline: Option<Instant>,
    ) -> Result<AppliedWorld, (AppliedIds, String)> {
        if let Err(error) =
            self.prevalidate_move_worlds(server, blocks, containers, entities, items)
        {
            return Err((AppliedIds::default(), error));
        }
        let blocks = apply_blocks(self, server, direction, blocks, deadline)?;
        Ok(AppliedWorld {
            blocks,
            containers: apply_containers(self, server, direction, containers),
            entities: if self.config().rollback_entities {
                apply_entities(server, direction, entities)
            } else {
                AppliedIds::default()
            },
            items: apply_items(server, direction, items),
        })
    }
}

fn count_pages<T>(
    mut fetch: impl FnMut(u32, u32) -> Result<Vec<T>, StoreError>,
) -> Result<i64, StoreError> {
    const PAGE: u32 = 1_000;
    let mut total = 0i64;
    let mut offset = 0u32;
    loop {
        let rows = fetch(PAGE, offset)?;
        let count = rows.len() as u32;
        total = total.saturating_add(i64::from(count));
        if count < PAGE {
            return Ok(total);
        }
        offset = offset.saturating_add(count);
    }
}

fn chunks(rows: &[BlockRow]) -> usize {
    let mut chunks: Vec<(String, (i32, i32))> = Vec::new();
    for row in rows {
        let key = (row.world.clone(), row.pos.chunk());
        if !chunks.contains(&key) {
            chunks.push(key);
        }
    }
    chunks.len()
}

fn world_id(name: &str) -> Option<SdkWorldId> {
    SdkWorldId::new(name).ok()
}

fn player_location(server: &mut dyn ServerContext, player: PlayerId) -> Option<Location> {
    let mut location = None;
    server.with_player(player, &mut |view| location = Some(view.location()));
    location
}

fn emit_inspect_hit_feedback(
    service: &CoreProtectService,
    event: &PlayerInteractEvent,
    server: &mut dyn ServerContext,
) {
    if !matches!(
        event.action,
        InteractAction::LeftClickBlock | InteractAction::RightClickBlock
    ) {
        return;
    }
    let Some(clicked) = event.clicked_block else {
        return;
    };
    let mut name = None;
    server.with_player(event.player, &mut |view| {
        name = Some(view.name().to_owned());
    });
    let Some(name) = name else {
        return;
    };
    if !service.inspector_enabled(&name) {
        return;
    }
    let location = Location::at(
        event.world.clone(),
        f64::from(clicked.x) + 0.5,
        f64::from(clicked.y) + 0.5,
        f64::from(clicked.z) + 0.5,
    );
    service.emit_feedback(
        server,
        Some(location),
        Some(event.player),
        "end_rod",
        "block.note_block.pling",
        1.1,
    );
}

fn rollback_budget(config: &CoreProtectConfig, world: &str) -> usize {
    config
        .worlds
        .get(world)
        .and_then(|overrides| overrides.rollback_blocks_per_tick)
        .unwrap_or(config.rollback_blocks_per_tick)
        .max(1) as usize
}

fn plan_exceeds_budget(config: &CoreProtectConfig, blocks: &[BlockRow]) -> bool {
    let mut counts: Vec<(&str, usize)> = Vec::new();
    for row in blocks {
        match counts
            .iter_mut()
            .find(|(world, _)| *world == row.world.as_str())
        {
            Some((_, count)) => *count += 1,
            None => counts.push((row.world.as_str(), 1)),
        }
    }
    counts
        .into_iter()
        .any(|(world, count)| count > rollback_budget(config, world))
}

fn apply_blocks(
    service: &CoreProtectService,
    server: &mut dyn ServerContext,
    direction: Direction,
    rows: &[BlockRow],
    deadline: Option<Instant>,
) -> Result<AppliedIds, (AppliedIds, String)> {
    let mut remaining = rows.to_vec();
    apply_blocks_budget(service, server, direction, &mut remaining, None, deadline)
}

fn apply_blocks_budget(
    service: &CoreProtectService,
    server: &mut dyn ServerContext,
    direction: Direction,
    rows: &mut Vec<BlockRow>,
    max_batches: Option<usize>,
    deadline: Option<Instant>,
) -> Result<AppliedIds, (AppliedIds, String)> {
    let mut applied = AppliedIds::default();
    let mut worlds: Vec<String> = Vec::new();
    for row in rows.iter() {
        if !worlds.contains(&row.world) {
            worlds.push(row.world.clone());
        }
    }
    for world in &worlds {
        if let Some(world_id) = world_id(world)
            && let Err(error) = service.check_world_uuid(server, &world_id)
        {
            return Err((applied, error));
        }
    }
    let batch_owner = service.batch_owner();
    let config = service.config();
    let mut batches = 0usize;
    let mut made_progress = false;
    while let Some(first) = rows.first() {
        if max_batches.is_some_and(|limit| batches >= limit) {
            break;
        }
        if made_progress && deadline.is_some_and(|limit| Instant::now() >= limit) {
            break;
        }
        let world = first.world.clone();
        let Some(world_id) = world_id(&world) else {
            rows.retain(|row| row.world != world);
            continue;
        };
        let budget = rollback_budget(&config, &world);
        let mut grouped: std::collections::BTreeMap<(i32, i32), Vec<usize>> =
            std::collections::BTreeMap::new();
        for (index, row) in rows.iter().enumerate() {
            if row.world == world {
                grouped.entry(row.pos.chunk()).or_default().push(index);
            }
        }
        let mut slice = Vec::with_capacity(budget.min(rows.len()));
        for indices in grouped.into_values() {
            for index in indices {
                slice.push(index);
                if slice.len() >= budget {
                    break;
                }
            }
            if slice.len() >= budget {
                break;
            }
        }
        if slice.is_empty() {
            rows.retain(|row| row.world != world);
            continue;
        }
        batches += 1;
        let mut consumed = HashSet::new();
        let mut slice_pos = 0usize;
        while slice_pos < slice.len() {
            if made_progress && deadline.is_some_and(|limit| Instant::now() >= limit) {
                break;
            }
            let chunk_end = (slice_pos + ROLLBACK_WRITE_CHUNK).min(slice.len());
            let chunk_indices = &slice[slice_pos..chunk_end];
            let mut staged: Vec<(RecordId, BlockPos, BlockState)> =
                Vec::with_capacity(chunk_indices.len());
            for &index in chunk_indices {
                let row = &rows[index];
                consumed.insert(row.id);
                let target = match direction {
                    Direction::Rollback => row.old_mat.as_deref(),
                    Direction::Restore => row.new_mat.as_deref(),
                };
                let state = match target {
                    Some(material) => match MaterialId::parse(material) {
                        Ok(material) => BlockState::new(material),
                        Err(_) => continue,
                    },
                    None => BlockState::air(),
                };
                staged.push((
                    row.id,
                    BlockPos::new(row.pos.x, row.pos.y, row.pos.z),
                    state,
                ));
            }
            applied.attempted += chunk_indices.len();
            if !staged.is_empty() {
                if let Some(owner) = batch_owner.as_ref() {
                    if server.batch_host().is_none() {
                        return Err((
                            applied,
                            "rollback batch failed: host disappeared mid-rollback".to_owned(),
                        ));
                    }
                    if let Err(error) = apply_batch(server, owner, &world_id, &staged, &mut applied)
                    {
                        return Err((applied, error));
                    }
                } else {
                    apply_direct(server, &world_id, &staged, &mut applied);
                }
            }
            made_progress = true;
            slice_pos = chunk_end;
        }
        if !consumed.is_empty() {
            rows.retain(|row| !consumed.contains(&row.id));
        }
    }
    Ok(applied)
}

fn apply_batch(
    server: &mut dyn ServerContext,
    owner: &BatchOwner,
    world_id: &SdkWorldId,
    staged: &[(RecordId, BlockPos, BlockState)],
    applied: &mut AppliedIds,
) -> Result<(), String> {
    let Some(first) = staged.first() else {
        return Ok(());
    };
    let mut min = first.1;
    let mut max = first.1;
    for (_, pos, _) in staged {
        min.x = min.x.min(pos.x);
        min.y = min.y.min(pos.y);
        min.z = min.z.min(pos.z);
        max.x = max.x.max(pos.x);
        max.y = max.y.max(pos.y);
        max.z = max.z.max(pos.z);
    }
    let region = BatchRegion::new(world_id.clone(), min, max)
        .map_err(|error| format!("rollback batch region failed: {error}"))?;
    let host = server
        .batch_host()
        .ok_or_else(|| "rollback batch failed: host disappeared mid-rollback".to_owned())?;
    let mut options = BatchOptions::default();
    options.max_entries = Some(staged.len());
    let mut batch = BatchHost::open_batch(host, owner, region, options)
        .map_err(|error| format!("rollback batch open failed: {error}"))?;
    for (_, pos, state) in staged {
        batch
            .set_block(*pos, state.clone())
            .map_err(|error| format!("rollback batch set_block failed: {error}"))?;
    }
    BatchHost::flush_batch(host, owner, batch)
        .map_err(|error| format!("rollback batch flush failed: {error}"))?;
    for (record, _, _) in staged {
        applied.ids.push(*record);
    }
    Ok(())
}

fn apply_direct(
    server: &mut dyn ServerContext,
    world_id: &SdkWorldId,
    staged: &[(RecordId, BlockPos, BlockState)],
    applied: &mut AppliedIds,
) {
    server.with_world(world_id, &mut |world| {
        for (record, pos, state) in staged {
            if world.set_block(*pos, state.clone()).is_ok() {
                applied.ids.push(*record);
            }
        }
    });
}

/// Rebuild an item stack, carrying `item_nbt` back into the SDK's component map.
///
/// The SDK has no raw-SNBT constructor, but `ItemStack.components.custom_data` preserves the
/// payload under `coreprotect:item_nbt`, and the common `Damage` key maps to the typed component,
/// so an undo never silently drops the logged metadata.
fn restoration_stack(material: MaterialId, amount: u8, nbt: Option<&str>) -> Option<ItemStack> {
    let mut stack = ItemStack::new(material, amount).ok()?;
    if let Some(nbt) = nbt {
        if let Some(damage) = parse_nbt_damage(nbt) {
            stack = stack.with_damage(damage);
        }
        if let Some(raw) = parse_raw_components(nbt) {
            stack.set_raw_components(raw);
        }
        if let Ok(key) = sunrise_plugin_sdk::pdc::NamespacedKey::new("coreprotect", "item_nbt") {
            stack.components.custom_data.set(
                key,
                sunrise_plugin_sdk::pdc::PdcValue::String(nbt.to_owned()),
            );
        }
    }
    Some(stack)
}

/// Decode the lossless raw-components payload appended to modern `item_nbt` snapshots.
fn parse_raw_components(nbt: &str) -> Option<sunrise_plugin_sdk::nbt::NbtCompound> {
    let marker = "raw_components_hex:\"";
    let start = nbt.find(marker)? + marker.len();
    let rest = nbt.get(start..)?;
    let end = rest.find('"')?;
    let bytes = crate::listeners::unhex(rest.get(..end)?)?;
    sunrise_plugin_sdk::nbt::NbtCompound::from_bytes(&bytes).ok()
}

/// Read the top-level `Damage` key out of an SNBT snapshot such as `{Damage:5s,...}`.
///
/// The key must start a compound entry (`{` or `,` at the root) and be spelled exactly `Damage`,
/// so `FooDamage`, a nested `display.Name` containing `Damage:` or a quoted string cannot match.
fn parse_nbt_damage(nbt: &str) -> Option<u32> {
    let bytes = nbt.as_bytes();
    let mut depth = 0usize;
    let mut root: Option<u8> = None;
    let mut quote: Option<u8> = None;
    let mut escaped = false;
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        if let Some(active) = quote {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == active {
                quote = None;
            }
            index += 1;
            continue;
        }
        match byte {
            b'"' | b'\'' => quote = Some(byte),
            b'{' | b'[' => {
                if depth == 0 {
                    root = Some(byte);
                }
                depth += 1;
                if depth == 1
                    && byte == b'{'
                    && let Some(damage) = damage_at(nbt, index + 1)
                {
                    return Some(damage);
                }
            }
            b'}' | b']' => depth = depth.saturating_sub(1),
            b',' if depth == 1 && root == Some(b'{') => {
                if let Some(damage) = damage_at(nbt, index + 1) {
                    return Some(damage);
                }
            }
            _ => {}
        }
        index += 1;
    }
    None
}

/// Parses one compound entry starting at `start` when its key is `Damage`.
fn damage_at(nbt: &str, start: usize) -> Option<u32> {
    let bytes = nbt.as_bytes();
    let mut index = start;
    while index < bytes.len() && bytes[index].is_ascii_whitespace() {
        index += 1;
    }
    let key_start;
    let key_end;
    match bytes.get(index) {
        Some(&quote @ (b'"' | b'\'')) => {
            key_start = index + 1;
            let mut end = key_start;
            while end < bytes.len() && bytes[end] != quote {
                end += 1;
            }
            if end >= bytes.len() {
                return None;
            }
            key_end = end;
            index = end + 1;
        }
        _ => {
            key_start = index;
            while index < bytes.len()
                && (bytes[index].is_ascii_alphanumeric()
                    || matches!(bytes[index], b'_' | b'-' | b'.' | b'+'))
            {
                index += 1;
            }
            key_end = index;
        }
    }
    if nbt.get(key_start..key_end)? != "Damage" {
        return None;
    }
    while index < bytes.len() && bytes[index].is_ascii_whitespace() {
        index += 1;
    }
    if bytes.get(index) != Some(&b':') {
        return None;
    }
    index += 1;
    while index < bytes.len() && bytes[index].is_ascii_whitespace() {
        index += 1;
    }
    let digits = index;
    while index < bytes.len() && bytes[index].is_ascii_digit() {
        index += 1;
    }
    if index == digits {
        return None;
    }
    nbt.get(digits..index)?.parse().ok()
}

fn apply_containers(
    service: &CoreProtectService,
    server: &mut dyn ServerContext,
    direction: Direction,
    rows: &[ContainerRow],
) -> AppliedIds {
    let mut applied = AppliedIds {
        attempted: rows.len(),
        ..AppliedIds::default()
    };
    for row in rows {
        let Some(world_id) = world_id(&row.world) else {
            continue;
        };
        let Ok(material) = MaterialId::parse(&row.material) else {
            continue;
        };
        let amount = u32::try_from(row.amount.unsigned_abs()).unwrap_or(u32::MAX);
        let adding = match (direction, row.action) {
            (Direction::Rollback, Action::ContainerAdd) => false,
            (Direction::Rollback, _) => true,
            (Direction::Restore, Action::ContainerAdd) => true,
            (Direction::Restore, _) => false,
        };
        let slot = service.container_slot(row);
        let pos = BlockPos::new(row.pos.x, row.pos.y, row.pos.z);
        let mut wrote = false;
        server.with_container_world(&world_id, &mut |view| {
            let found = view.with_container(pos, &mut |inventory| {
                wrote = if adding {
                    let Some(stack) = restoration_stack(
                        material.clone(),
                        u8::try_from(amount).unwrap_or(u8::MAX),
                        row.item_nbt.as_deref(),
                    ) else {
                        return;
                    };
                    if let Some(slot) = slot
                        && slot < inventory.size()
                    {
                        inventory.set(slot, Some(stack)).is_ok()
                    } else {
                        // `None` means the whole stack fit; leftover items are a partial write.
                        inventory.add_item(stack, 64).is_none()
                    }
                } else if let Some(slot) = slot {
                    remove_from_slot(inventory, slot, &material, amount) >= amount
                } else {
                    inventory.remove_item(&material, amount) >= amount
                };
            });
            wrote &= found;
        });
        if wrote {
            applied.ids.push(row.id);
        }
    }
    applied
}

fn remove_from_slot(
    inventory: &mut Inventory,
    slot: usize,
    material: &MaterialId,
    amount: u32,
) -> u32 {
    let existing = match inventory.get(slot) {
        Ok(Some(stack)) => Some(stack.clone()),
        Ok(None) => None,
        Err(_) => return inventory.remove_item(material, amount),
    };
    let Some(stack) = existing else {
        return inventory.remove_item(material, amount);
    };
    if &stack.material != material || stack.is_empty() {
        return inventory.remove_item(material, amount);
    }
    let take = u32::from(stack.amount).min(amount);
    let remaining = stack.amount.saturating_sub(take as u8);
    let replacement = if remaining == 0 {
        None
    } else {
        let mut stack = stack;
        stack.amount = remaining;
        Some(stack)
    };
    if inventory.set(slot, replacement).is_err() {
        return inventory.remove_item(material, amount);
    }
    let mut removed = take;
    if removed < amount {
        removed += inventory.remove_item(material, amount - removed);
    }
    removed
}

fn decode_entity_uuid(entity_nbt: Option<&str>) -> Option<EntityUuid> {
    let value = entity_nbt?;
    let raw = value.strip_prefix(crate::listeners::entities::ENTITY_UUID_PREFIX)?;
    raw.parse().ok()
}

fn apply_entities(
    server: &mut dyn ServerContext,
    direction: Direction,
    rows: &[EntityRow],
) -> AppliedIds {
    let mut applied = AppliedIds {
        attempted: rows.len(),
        ..AppliedIds::default()
    };
    for row in rows {
        let Some(world_id) = world_id(&row.world) else {
            continue;
        };
        let location = Location::at(
            world_id.clone(),
            row.pos.x as f64 + 0.5,
            row.pos.y as f64,
            row.pos.z as f64 + 0.5,
        );
        let spawn = match (direction, row.action) {
            (Direction::Rollback, Action::EntityKill) => true,
            (Direction::Rollback, _) => false,
            (Direction::Restore, Action::EntityKill) => false,
            (Direction::Restore, _) => true,
        };
        let expected_uuid = decode_entity_uuid(row.entity_nbt.as_deref());
        let mut wrote = false;
        server.with_world(&world_id, &mut |world| {
            if spawn {
                let data = if expected_uuid.is_some() {
                    None
                } else {
                    row.entity_nbt.as_deref().map(|nbt| {
                        crate::listeners::unhex(nbt).unwrap_or_else(|| nbt.as_bytes().to_vec())
                    })
                };
                if world
                    .spawn_entity_with_data(&row.entity_type, location.clone(), data)
                    .is_ok()
                {
                    wrote = true;
                }
            } else {
                let bounds = BoundingBox::new(
                    BlockPos::new(row.pos.x - 1, row.pos.y - 1, row.pos.z - 1),
                    BlockPos::new(row.pos.x + 1, row.pos.y + 1, row.pos.z + 1),
                );
                let target = sunrise_plugin_sdk::pdc::NamespacedKey::parse(&row.entity_type).ok();
                let mut ids: Vec<_> = world
                    .entities_in_box(&bounds)
                    .into_iter()
                    .filter(|entity| target.as_ref().is_none_or(|kind| entity.kind == *kind))
                    .map(|entity| entity.id)
                    .collect();
                if let Some(uuid) = expected_uuid {
                    let exact: Vec<_> = ids
                        .iter()
                        .copied()
                        .filter(|id| {
                            let mut matches = false;
                            world.with_entity(EntityId::new(*id), &mut |entity| {
                                matches = entity.entity_uuid() == uuid;
                            });
                            matches
                        })
                        .collect();
                    if !exact.is_empty() {
                        ids = exact;
                    }
                }
                for id in ids {
                    if world.remove_entity(EntityId::new(id)) {
                        wrote = true;
                    }
                }
            }
        });
        if wrote {
            applied.ids.push(row.id);
        }
    }
    applied
}

fn apply_items(
    server: &mut dyn ServerContext,
    direction: Direction,
    rows: &[ItemRow],
) -> AppliedIds {
    let mut applied = AppliedIds {
        attempted: rows.len(),
        ..AppliedIds::default()
    };
    for row in rows {
        let Some(world_id) = world_id(&row.world) else {
            continue;
        };
        let pos = BlockPos::new(row.pos.x, row.pos.y, row.pos.z);
        let location = Location::at(
            world_id.clone(),
            row.pos.x as f64 + 0.5,
            row.pos.y as f64 + 1.0,
            row.pos.z as f64 + 0.5,
        );
        let drop = match (direction, row.action) {
            (Direction::Rollback, Action::ItemAdd) => false,
            (Direction::Rollback, _) => true,
            (Direction::Restore, Action::ItemAdd) => true,
            (Direction::Restore, _) => false,
        };
        let mut wrote = false;
        server.with_world(&world_id, &mut |world| {
            if drop {
                let Ok(material) = MaterialId::parse(&row.material) else {
                    return;
                };
                let amount = u8::try_from(row.amount.unsigned_abs()).unwrap_or(u8::MAX);
                if let Some(stack) = restoration_stack(material, amount, row.item_nbt.as_deref())
                    && world.drop_item(location.clone(), stack).is_ok()
                {
                    wrote = true;
                }
            } else {
                let bounds = BoundingBox::new(
                    BlockPos::new(pos.x - 2, pos.y - 2, pos.z - 2),
                    BlockPos::new(pos.x + 2, pos.y + 2, pos.z + 2),
                );
                let ids: Vec<_> = world
                    .entities_in_box(&bounds)
                    .into_iter()
                    .filter(|entity| entity.kind.key() == "item")
                    .map(|entity| entity.id)
                    .collect();
                // One log row is one dropped stack: remove a single item entity instead of every
                // stack in the cube. When the row carries item data, prefer the entity carrying
                // that payload so an unrelated nearby drop survives.
                let expected = row.item_nbt.as_deref().map(|nbt| {
                    crate::listeners::unhex(nbt).unwrap_or_else(|| nbt.as_bytes().to_vec())
                });
                let mut chosen = None;
                if let Some(expected) = expected.as_deref() {
                    for id in &ids {
                        let mut matches = false;
                        world.with_entity(
                            sunrise_plugin_sdk::entity::EntityId::new(*id),
                            &mut |entity| {
                                matches = entity.persistent_data() == Some(expected);
                            },
                        );
                        if matches {
                            chosen = Some(*id);
                            break;
                        }
                    }
                }
                let chosen = chosen.or_else(|| ids.first().copied());
                if let Some(id) = chosen
                    && world.remove_entity(sunrise_plugin_sdk::entity::EntityId::new(id))
                {
                    wrote = true;
                }
            }
        });
        if wrote {
            applied.ids.push(row.id);
        }
    }
    applied
}

/// Load `[coreprotect]` from `store`, falling back to defaults when absent.
pub fn load_config(store: &dyn ConfigStore) -> CoreProtectConfig {
    let raw = match store.load_raw(CONFIG_PATH) {
        Ok(Some(raw)) => raw,
        Ok(None) => match store.load_raw(LEGACY_CONFIG_PATH) {
            Ok(Some(raw)) => raw,
            _ => return CoreProtectConfig::default(),
        },
        Err(_) => return CoreProtectConfig::default(),
    };
    #[derive(Deserialize)]
    struct Root {
        coreprotect: Option<CoreProtectConfig>,
    }
    match toml::from_str::<Root>(&raw) {
        Ok(root) => root.coreprotect.unwrap_or_default(),
        Err(_) => CoreProtectConfig::default(),
    }
}

/// The plugin descriptor: one service, one `/co` tree.
pub struct CoreProtectPlugin {
    meta: PluginMeta,
    service: Option<Arc<CoreProtectService>>,
    rollback_task: Option<FoliaTaskId>,
    purge_task: Option<FoliaTaskId>,
}

impl CoreProtectPlugin {
    pub fn new() -> Self {
        let mut meta = PluginMeta::new(PLUGIN_NAME, env!("CARGO_PKG_VERSION"))
            .with_api_version(ApiVersion::new(8, 0));
        meta.soft_depends = vec!["sunrise-worldedit".to_owned()];
        Self {
            meta,
            service: None,
            rollback_task: None,
            purge_task: None,
        }
    }

    pub fn service(&self) -> Option<Arc<CoreProtectService>> {
        self.service.as_ref().map(Arc::clone)
    }

    /// Admin-console panel exposed by the enabled plugin.
    pub fn panel_descriptor(&self) -> Option<PanelDescriptor> {
        self.service
            .as_ref()
            .map(|service| service.panel_descriptor())
    }
}

impl Default for CoreProtectPlugin {
    fn default() -> Self {
        Self::new()
    }
}

impl Plugin for CoreProtectPlugin {
    fn meta(&self) -> &PluginMeta {
        &self.meta
    }

    fn on_enable(&mut self, ctx: &mut PluginContext<'_>) -> SdkResult<()> {
        let config = load_config(&ctx.config());
        config
            .check()
            .map_err(|error| SdkError::ConfigError(error.to_owned()))?;
        let auto_purge =
            parse_auto_purge(config.auto_purge.as_deref()).map_err(SdkError::ConfigError)?;
        let service = Arc::new(
            CoreProtectService::open(ctx.data_dir(), config.clone())
                .map_err(SdkError::PluginError)?,
        );
        // The listener guard reads this on every event, so the file must be live before the first
        // event, not only after an operator runs `/co reload`.
        let blacklist = read_blacklist(service.data_dir(), config.blacklist.as_deref())
            .map_err(SdkError::PluginError)?;
        *service
            .blacklist
            .write()
            .unwrap_or_else(PoisonError::into_inner) = blacklist;
        let has_batch_host = ctx.server().batch_host().is_some();
        if has_batch_host {
            service.set_batch_owner(Some(ctx.batch_owner()));
        }
        let has_effect_host = ctx.server().effect_host().is_some();
        if has_effect_host {
            service.set_effect_owner(Some(ctx.effect_owner()));
        }
        service
            .recover_stale_rollback_jobs()
            .map_err(SdkError::PluginError)?;
        service
            .track_server_worlds(ctx.server())
            .map_err(SdkError::PluginError)?;
        ctx.register_service(Arc::clone(&service))?;
        crate::commands::register(ctx, Arc::clone(&service))?;
        crate::listeners::register_listeners(ctx, Arc::clone(&service))?;
        let hit_service = Arc::clone(&service);
        ctx.subscribe::<PlayerInteractEvent>(EventPriority::Monitor, move |event, server| {
            emit_inspect_hit_feedback(&hit_service, event, server);
        });
        let rollback_service = Arc::clone(&service);
        let owner = ctx.folia_owner();
        let rollback_task = ctx.server().global_scheduler_mut().run_at_fixed_rate(
            &owner,
            1,
            1,
            Box::new(move |server, _handle| {
                rollback_service.tick_rollback_jobs(server);
            }),
        )?;
        self.rollback_task = Some(rollback_task);
        if let Some(retention_secs) = auto_purge {
            if let Err(error) = service.purge_with_filter(None, None, Some(retention_secs)) {
                ctx.logger().warn(
                    PLUGIN_NAME,
                    &format!("auto_purge startup purge failed: {error}"),
                );
            }
            let purge_service = Arc::clone(&service);
            let purge_owner = ctx.folia_owner();
            let purge_task = ctx.server().global_scheduler_mut().run_at_fixed_rate(
                &purge_owner,
                AUTO_PURGE_PERIOD_TICKS,
                AUTO_PURGE_PERIOD_TICKS,
                Box::new(move |_server, _handle| {
                    let _ = purge_service.purge_with_filter(None, None, Some(retention_secs));
                }),
            )?;
            self.purge_task = Some(purge_task);
        }
        self.service = Some(service);
        Ok(())
    }

    fn on_disable(&mut self, ctx: &mut PluginContext<'_>) -> SdkResult<()> {
        let owner = ctx.folia_owner();
        if let Some(task) = self.rollback_task.take() {
            let _ = ctx.server().global_scheduler_mut().cancel(&owner, task);
        }
        if let Some(task) = self.purge_task.take() {
            let _ = ctx.server().global_scheduler_mut().cancel(&owner, task);
        }
        if let Some(service) = self.service.take() {
            service.cancel_all_active_rollbacks();
            if let Some(owner) = service.take_batch_owner()
                && let Some(host) = ctx.server().batch_host()
            {
                let _ = BatchHost::revoke_batches(host, &owner);
            }
            service.set_effect_owner(None);
            service.clear_world_uuids();
            service.shutdown();
        }
        Ok(())
    }
}

const AUTO_PURGE_PERIOD_TICKS: u64 = 1_200;

fn parse_auto_purge(value: Option<&str>) -> Result<Option<i64>, String> {
    let Some(value) = value else {
        return Ok(None);
    };
    let value = value.trim();
    if value.is_empty() {
        return Ok(None);
    }
    let bad = || format!("coreprotect.auto_purge `{value}` is not a duration (e.g. 30d, 12h)");
    let bytes = value.as_bytes();
    let mut cursor = 0usize;
    let mut total = 0.0f64;
    while cursor < bytes.len() {
        let start = cursor;
        while cursor < bytes.len() && (bytes[cursor].is_ascii_digit() || bytes[cursor] == b'.') {
            cursor += 1;
        }
        if cursor == start {
            return Err(bad());
        }
        let count: f64 = value[start..cursor].parse().map_err(|_| bad())?;
        let (multiplier, next) = if value[cursor..].starts_with("mo") {
            (2_592_000u64, cursor + 2)
        } else if cursor < bytes.len() {
            let multiplier = match bytes[cursor] {
                b's' => 1,
                b'm' => 60,
                b'h' => 3_600,
                b'd' => 86_400,
                b'w' => 604_800,
                b'y' => 31_536_000,
                _ => return Err(bad()),
            };
            (multiplier, cursor + 1)
        } else {
            (1, cursor)
        };
        total += count * multiplier as f64;
        cursor = next;
    }
    if !total.is_finite() || total < 0.0 || total > i64::MAX as f64 {
        return Err(bad());
    }
    let seconds = total.round() as i64;
    Ok((seconds > 0).then_some(seconds))
}

/// Read the configured blacklist, defaulting to `<data_dir>/blacklist.txt`.
///
/// A missing file is an empty blacklist; any other read error aborts the load so an operator sees
/// a typo in the path instead of silently un-blacklisting a server.
fn read_blacklist(data_dir: &Path, configured: Option<&str>) -> Result<Blacklist, String> {
    let path = data_dir.join(configured.unwrap_or("blacklist.txt"));
    match std::fs::read_to_string(&path) {
        Ok(text) => Ok(Blacklist::parse(&text).0),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Blacklist::default()),
        Err(error) => Err(format!("read {}: {error}", path.display())),
    }
}

/// Reload `[coreprotect]` and the blacklist without reopening the database.
pub fn reload_config(
    store: &dyn ConfigStore,
    service: &CoreProtectService,
) -> Result<CoreProtectConfig, String> {
    let config = load_config(store);
    config.check()?;
    let blacklist = read_blacklist(service.data_dir(), config.blacklist.as_deref())?;
    *service
        .config
        .write()
        .unwrap_or_else(PoisonError::into_inner) = config.clone();
    *service
        .blacklist
        .write()
        .unwrap_or_else(PoisonError::into_inner) = blacklist;
    Ok(config)
}

/// Commands hand their world and actor to this helper so every path agrees on both.
pub fn actor_world(actor: &CommandActor, server: &dyn ServerContext, filter: &Filter) -> String {
    if let Some(world) = &filter.world {
        return world.clone();
    }
    if let Some(location) = actor.location() {
        return location.world.key().to_owned();
    }
    server
        .world_ids()
        .first()
        .map(|world| world.key().to_owned())
        .unwrap_or_else(|| "minecraft:overworld".to_owned())
}

/// `/co` root command spec.
pub fn command_spec() -> CommandSpec {
    CommandSpec::new("co")
        .alias("coreprotect")
        .alias("core")
        .description("CoreProtect block logging, inspection and rollback")
        .usage("/co <subcommand:choice> [arguments:arguments]")
        .arg(
            ArgSpec::optional("arguments")
                .with_type(sunrise_plugin_sdk::brigadier::ArgumentType::GreedyString),
        )
}

fn change_direction_for(raw: &str) -> Option<Direction> {
    match raw.to_ascii_lowercase().as_str() {
        "rollback" | "rb" => Some(Direction::Rollback),
        "restore" | "rs" => Some(Direction::Restore),
        _ => None,
    }
}

fn staff_level_for(actor: &CommandActor, server: &mut dyn ServerContext) -> Option<u8> {
    let id = actor.player_id()?;
    let mut op = false;
    server.with_player(id, &mut |player| op = player.is_op());
    Some(if op { 4 } else { 0 })
}

fn permitted_for(
    service: &CoreProtectService,
    actor: &CommandActor,
    server: &mut dyn ServerContext,
    node: Node,
) -> bool {
    if actor.is_console() {
        return true;
    }
    let permission = format!("coreprotect.{}", node.key());
    if actor.has_permission(server.permissions(), &permission) {
        return true;
    }
    let config = service.config();
    let staff = staff_level_for(actor, server);
    let levels = Levels::resolve(&config.permissions, staff);
    match staff {
        Some(level) if level >= 4 => levels.allows(node),
        Some(_) => config.permissions.level_for(node).is_some() && levels.allows(node),
        None => false,
    }
}

fn apply_area_for(
    _service: &CoreProtectService,
    actor: &CommandActor,
    filter: &mut Filter,
    rest: &str,
    config: &CoreProtectConfig,
    sink: &mut dyn MessageSink,
) -> Result<(), CommandResult> {
    let explicit = rest.split_whitespace().any(|token| {
        let lower = token.to_ascii_lowercase();
        lower.starts_with("r:") || lower.starts_with("radius:")
    });
    if explicit {
        if let Some(area) = filter.radius
            && config.max_radius > 0
            && area.radius > config.max_radius
        {
            sink.send_message(&format!(
                "Radius {} exceeds the configured maximum of {}.",
                area.radius, config.max_radius
            ));
            return Err(CommandResult::Usage(
                "/co lookup|rollback|restore ... (radius at most the configured maximum)"
                    .to_owned(),
            ));
        }
        return Ok(());
    }
    if filter.global {
        return Ok(());
    }
    if let Some(area) = filter.radius.as_mut() {
        area.radius = config.default_radius;
        return Ok(());
    }
    let Some(location) = actor.location() else {
        return Ok(());
    };
    let pos = location.block_pos();
    filter.radius = Some(RadiusFilter {
        center: Position::new(pos.x, pos.y, pos.z),
        radius: config.default_radius,
        height: None,
    });
    Ok(())
}

fn query_all_paged<T>(
    mut fetch: impl FnMut(u32, u32) -> Result<Vec<T>, StoreError>,
    max_rows: usize,
) -> Result<Vec<T>, String> {
    const PAGE: u32 = 1_000;
    let mut all = Vec::new();
    let mut offset = 0u32;
    loop {
        let batch = fetch(PAGE, offset).map_err(|error| error.to_string())?;
        let count = u32::try_from(batch.len()).unwrap_or(u32::MAX);
        if all.len().saturating_add(batch.len()) > max_rows {
            return Err(rollback_plan_cap_error(MAX_ROLLBACK_PLAN_ROWS + 1));
        }
        all.extend(batch);
        if count < PAGE {
            return Ok(all);
        }
        offset = offset.saturating_add(count);
    }
}

fn plan_rollback_rows(
    service: &CoreProtectService,
    world: &str,
    order: Order,
    block_filter: Filter,
    container_filter: Filter,
    entity_filter: Filter,
    item_filter: Filter,
    player: String,
    direction: Direction,
    created: Timestamp,
) -> Result<PendingRollback, String> {
    let mut total = 0usize;
    let blocks = query_all_paged(
        |limit, offset| service.blocks(world, block_filter.clone(), order, limit, offset),
        MAX_ROLLBACK_PLAN_ROWS.saturating_sub(total),
    )?;
    total = total.saturating_add(blocks.len());
    let containers = query_all_paged(
        |limit, offset| service.containers(world, container_filter.clone(), limit, offset),
        MAX_ROLLBACK_PLAN_ROWS.saturating_sub(total),
    )?;
    total = total.saturating_add(containers.len());
    let entities = query_all_paged(
        |limit, offset| service.entities(world, entity_filter.clone(), limit, offset),
        MAX_ROLLBACK_PLAN_ROWS.saturating_sub(total),
    )?;
    total = total.saturating_add(entities.len());
    let items = query_all_paged(
        |limit, offset| service.items(world, item_filter.clone(), order, limit, offset),
        MAX_ROLLBACK_PLAN_ROWS.saturating_sub(total),
    )?;
    Ok(PendingRollback {
        player,
        direction,
        created,
        blocks,
        containers,
        entities,
        items,
    })
}

fn apply_planned_move_sync(
    service: &CoreProtectService,
    server: &mut dyn ServerContext,
    sink: &mut dyn MessageSink,
    flags: Flags,
    pending: PendingRollback,
) -> CommandResult {
    if pending.total_rows() == 0 {
        sink.send_message("No rows matched.");
        return CommandResult::Ok(None);
    }
    let direction = pending.direction;
    let (id, counts) = match service.apply_move(
        server,
        &pending.player,
        direction,
        &pending.blocks,
        &pending.containers,
        &pending.entities,
        &pending.items,
    ) {
        Ok(result) => result,
        Err(error) => {
            sink.send_message(&format!("Apply failed: {error}"));
            return CommandResult::Error(error);
        }
    };
    let verb = match direction {
        Direction::Rollback => "Rolled back",
        Direction::Restore => "Restored",
    };
    let partial = if counts.failed() > 0 {
        format!(
            " WARNING: applied {} of {} row(s); the rest could not be written.",
            counts.total(),
            counts.attempted
        )
    } else {
        String::new()
    };
    if !flags.silent {
        sink.send_message(&format!(
            "{verb} {} row(s) in {} chunk(s) [rollback #{id}]: {} block(s), {} container(s), {} entity(ies), {} item(s). Use /co undo within the session to revert.{partial}",
            counts.total(),
            counts.chunks,
            counts.blocks,
            counts.containers,
            counts.entities,
            counts.items
        ));
    }
    CommandResult::Ok(None)
}

fn async_change_command(
    service: &Arc<CoreProtectService>,
    actor: &CommandActor,
    args: &[String],
    server: &mut dyn ServerContext,
    sink: &mut dyn MessageSink,
) -> Option<CommandResult> {
    let line = args.join(" ");
    let mut tokens = line.split_whitespace();
    let raw = tokens.next()?;
    let direction = change_direction_for(raw)?;
    let rest_line = tokens.collect::<Vec<_>>().join(" ");
    let node = match direction {
        Direction::Rollback => Node::Rollback,
        Direction::Restore => Node::Restore,
    };
    if !permitted_for(service, actor, server, node) {
        let message = format!("You do not have permission to run /co {}", node.key());
        sink.send_message(&message);
        return Some(CommandResult::Denied(message));
    }
    let created = unix_now();
    let parsed = match parse_query(&rest_line, created) {
        Ok(parsed) => parsed,
        Err(error) => {
            sink.send_message(&format!("Bad filter: {error}"));
            return Some(CommandResult::Usage(
                "/co rollback|restore <filters> [#preview]".to_owned(),
            ));
        }
    };
    let flags = parsed.flags;
    if flags.preview {
        return None;
    }
    let mut filter = parsed.filter;
    let config = service.config();
    let staff = staff_level_for(actor, server);
    let levels = Levels::resolve(&config.permissions, staff);
    if let Err(family) = apply_grants(&mut filter, levels, staff) {
        let message = format!(
            "You do not have permission to read the {} family",
            family.keyword()
        );
        sink.send_message(&message);
        return Some(CommandResult::Denied(message));
    }
    if let Err(result) = apply_area_for(service, actor, &mut filter, &rest_line, &config, sink) {
        return Some(result);
    }
    let world = actor_world(actor, server, &filter);
    let order = match direction {
        Direction::Rollback => Order::NewestFirst,
        Direction::Restore => Order::OldestFirst,
    };
    let player = actor.name().to_owned();
    let block_filter = filter.clone();
    let container_filter = filter.clone();
    let entity_filter = filter.clone();
    let item_filter = filter;
    let worker_service = Arc::clone(service);
    let (sender, receiver) = mpsc::channel();
    let worker_player = player.clone();
    std::thread::spawn(move || {
        let result = plan_rollback_rows(
            &worker_service,
            &world,
            order,
            block_filter,
            container_filter,
            entity_filter,
            item_filter,
            worker_player,
            direction,
            created,
        );
        let _ = sender.send(result);
    });
    match receiver.recv_timeout(service.planning_grace()) {
        Ok(Ok(pending)) => Some(apply_planned_move_sync(
            service, server, sink, flags, pending,
        )),
        Ok(Err(error)) => {
            sink.send_message(&format!("Query failed: {error}"));
            Some(CommandResult::Error(error))
        }
        Err(RecvTimeoutError::Timeout) => {
            let silent = flags.silent;
            CoreProtectService::guard(&service.pending_plans).push(PendingPlan {
                player,
                direction,
                receiver,
                silent,
            });
            if !silent {
                sink.send_message("Planning rollback asynchronously...");
            }
            Some(CommandResult::Ok(None))
        }
        Err(RecvTimeoutError::Disconnected) => {
            let message = "planning worker disconnected".to_owned();
            sink.send_message(&format!("Query failed: {message}"));
            Some(CommandResult::Error(message))
        }
    }
}

/// Handler body the plugin registers; kept here so the command module only owns routing.
pub fn command_handler(
    service: Arc<CoreProtectService>,
) -> Box<
    dyn Fn(
            &sunrise_plugin_sdk::command::CommandContext<'_>,
            &mut dyn ServerContext,
            &mut dyn sunrise_plugin_sdk::actor::MessageSink,
        ) -> CommandResult
        + Send
        + Sync,
> {
    Box::new(move |context, server, sink| {
        if let Some(result) =
            async_change_command(&service, context.actor, context.args, server, sink)
        {
            return result;
        }
        let actor_name = context.actor.name().to_owned();
        let player = context.actor.player_id();
        let actor_location = context.actor.location().cloned();
        let was_inspecting = service.inspector_enabled(&actor_name);
        let result = crate::commands::dispatch(&service, context.actor, context.args, server, sink);
        if context.actor.is_console() {
            return result;
        }
        let inspecting = service.inspector_enabled(&actor_name);
        if inspecting != was_inspecting {
            let location =
                actor_location.or_else(|| player.and_then(|id| player_location(server, id)));
            let pitch = if inspecting { 1.2 } else { 0.9 };
            service.emit_feedback(
                server,
                location,
                player,
                "happy_villager",
                "entity.experience_orb.pickup",
                pitch,
            );
        }
        result
    })
}

// `BlockEntityData` is part of the v3.6.0+ seam the listeners persist; reference it so the import
// stays honest if future rollback paths need it.
const _: Option<fn(&BlockEntityData, &mut sunrise_plugin_sdk::pdc::PersistentDataContainer)> =
    Some(BlockEntityData::encode_into);

/// Build a block-entity payload from a decoded snapshot, for listeners that restore containers.
pub fn block_entity_payload(
    data: &BlockEntityData,
) -> sunrise_plugin_sdk::pdc::PersistentDataContainer {
    let mut pdc = sunrise_plugin_sdk::pdc::PersistentDataContainer::new();
    data.encode_into(&mut pdc);
    pdc
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_plugin_declares_the_v50_api_and_worldedit_soft_dependency() {
        let plugin = CoreProtectPlugin::new();
        let meta = plugin.meta();
        assert_eq!(meta.name, PLUGIN_NAME);
        assert_eq!(meta.api_version, Some(ApiVersion::new(8, 0)));
        assert_eq!(meta.soft_depends, vec!["sunrise-worldedit".to_owned()]);
    }

    #[test]
    fn damage_parsing_is_anchored_to_the_key() {
        assert_eq!(parse_nbt_damage("{Damage:5}"), Some(5));
        assert_eq!(parse_nbt_damage("{Damage:5s}"), Some(5));
        assert_eq!(parse_nbt_damage("{RepairCost:3, Damage:7}"), Some(7));
        assert_eq!(
            parse_nbt_damage("{display:{Name:\"Damage:9\"},Damage:3}"),
            Some(3)
        );

        assert_eq!(parse_nbt_damage("{FooDamage:4}"), None);
        assert_eq!(parse_nbt_damage("{display:{Damage:4}}"), None);
        assert_eq!(parse_nbt_damage("{Damage:\"5\"}"), None);
        assert_eq!(parse_nbt_damage("{CustomName:'a,Damage:2'}"), None);
        assert_eq!(parse_nbt_damage("{}"), None);
        assert_eq!(parse_nbt_damage("Damaged:4"), None);
    }

    #[test]
    fn the_direct_funnel_applies_the_blacklist() {
        let service = match CoreProtectService::open_in_memory(CoreProtectConfig::default()) {
            Ok(service) => service,
            Err(error) => panic!("in-memory engine: {error}"),
        };
        *service
            .blacklist
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Blacklist::parse("Tsuki\n").0;
        let record = crate::types::MessageRecord::new(
            "Tsuki",
            "minecraft:overworld",
            Position::new(0, 64, 0),
            Action::Chat,
            "hi",
        );
        service.log_service(LogEvent::Message(record));
        assert_eq!(service.stats().pushed, 0);

        let record = crate::types::MessageRecord::new(
            "Alice",
            "minecraft:overworld",
            Position::new(0, 64, 0),
            Action::Chat,
            "hi",
        );
        service.log_service(LogEvent::Message(record));
        assert_eq!(service.stats().pushed, 1);
    }

    #[test]
    fn config_falls_back_to_the_legacy_suntps_name() {
        use std::collections::BTreeMap;
        use sunrise_plugin_sdk::config::MemoryConfigStore;

        let legacy = BTreeMap::from([(
            LEGACY_CONFIG_PATH.to_owned(),
            "[coreprotect]\nmax_radius = 42\n".to_owned(),
        )]);
        assert_eq!(
            load_config(&MemoryConfigStore::with_entries(legacy)).max_radius,
            42
        );

        let both = BTreeMap::from([
            (
                CONFIG_PATH.to_owned(),
                "[coreprotect]\nmax_radius = 7\n".to_owned(),
            ),
            (
                LEGACY_CONFIG_PATH.to_owned(),
                "[coreprotect]\nmax_radius = 42\n".to_owned(),
            ),
        ]);
        assert_eq!(
            load_config(&MemoryConfigStore::with_entries(both)).max_radius,
            7
        );
    }

    #[test]
    fn enable_and_reload_read_the_same_plugin_scoped_config() {
        use sunrise_plugin_sdk::config::{MemoryConfigStore, ScopedConfigStore};

        let host = MemoryConfigStore::new();
        // What `on_enable` and `/co reload` both do: one scoped view over the host store.
        let scoped = ScopedConfigStore::new(&host, PLUGIN_NAME);
        assert!(
            scoped
                .save_raw(CONFIG_PATH, "[coreprotect]\nmax_radius = 11\n")
                .is_ok()
        );

        assert_eq!(
            load_config(&ScopedConfigStore::new(&host, PLUGIN_NAME)).max_radius,
            11
        );
        // The host root is untouched: the two paths cannot disagree about which file they mean.
        assert_eq!(host.load_raw(CONFIG_PATH).ok().flatten(), None);
    }

    #[test]
    fn per_world_rollback_budget_overrides_the_global_value() {
        let mut config = CoreProtectConfig {
            rollback_blocks_per_tick: 64,
            ..CoreProtectConfig::default()
        };
        config.worlds.insert(
            "minecraft:the_nether".to_owned(),
            crate::config::WorldOverrides {
                rollback_blocks_per_tick: Some(7),
                ..crate::config::WorldOverrides::default()
            },
        );
        assert_eq!(rollback_budget(&config, "minecraft:the_nether"), 7);
        assert_eq!(rollback_budget(&config, "minecraft:overworld"), 64);
    }

    #[test]
    fn shutdown_clears_inspector_and_previews() {
        let service = match CoreProtectService::open_in_memory(CoreProtectConfig::default()) {
            Ok(service) => service,
            Err(error) => panic!("in-memory engine: {error}"),
        };
        assert!(service.toggle_inspector("Alice"));
        service.set_preview(PendingRollback {
            player: "Alice".to_owned(),
            direction: Direction::Rollback,
            created: unix_now(),
            blocks: Vec::new(),
            containers: Vec::new(),
            entities: Vec::new(),
            items: Vec::new(),
        });
        assert_eq!(service.preview_count(), 1);
        service.shutdown();
        assert!(!service.inspector_enabled("Alice"));
        assert_eq!(service.preview_count(), 0);
    }
}
