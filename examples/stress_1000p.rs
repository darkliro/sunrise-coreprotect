#![forbid(unsafe_code)]

use std::path::{Path, PathBuf};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rusqlite::Connection;
use sunrise_coreprotect::sdk_plugin::{CoreProtectPlugin, CoreProtectService, PLUGIN_NAME};
use sunrise_coreprotect::{
    Action, BlockRecord, ContainerRecord, CoreProtectConfig, EntityRecord, Filter, LogEvent, Order,
    Position, PushOutcome, SqliteStore, Timestamp, unix_now,
};
use sunrise_plugin_sdk::actor::{CommandActor, VecMessageSink};
use sunrise_plugin_sdk::batch::ReferenceBatchHost;
use sunrise_plugin_sdk::capabilities::{BatchOwner, HostTeardownToken};
use sunrise_plugin_sdk::identity::{PlayerId, PlayerRef, WorldId};
use sunrise_plugin_sdk::item::MaterialId;
use sunrise_plugin_sdk::live_host::LiveServerHost;
use sunrise_plugin_sdk::manager::PluginManager;
use sunrise_plugin_sdk::player::MockPlayer;
use sunrise_plugin_sdk::plugin::CommandResult;
use sunrise_plugin_sdk::prelude::*;
use sunrise_plugin_sdk::spatial::{BlockPos, Location};
use sunrise_plugin_sdk::world::{BlockState, MockWorld};

const SEED_ROWS: usize = 1_000_000;
const SEED_BATCH: usize = 5_000;
const PLAYERS: usize = 1_000;
const WORLDS: [&str; 3] = ["world", "world_nether", "world_the_end"];
const SECONDS_PER_DAY: i64 = 86_400;
const SEED_SPAN_DAYS: i64 = 60;
const SEED_AGE_GUARD_SECS: i64 = 7_200;

const BURST_RATE_PER_SEC: usize = 5_000;
const BURST_SECONDS: usize = 10;
const BURST_EVENTS: usize = BURST_RATE_PER_SEC * BURST_SECONDS;

const STAFF_QUERIES: usize = 50;
const PAGE_OFFSET: u32 = 500;
const PAGE_LIMIT: u32 = 20;

const PURGE_WORLD: &str = "world_the_end";
const PURGE_ROWS_EXPECTED: usize = 200_000;
const PURGE_OLDER_THAN_SECS: i64 = 3_600;

const ROLLBACK_TOTAL: usize = 20_000;
const ROLLBACK_PER_TICK: u32 = 1_000;

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "sunrise-coreprotect-stress-{label}-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).expect("create isolated temp data dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

#[derive(Clone, Copy, Debug)]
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

fn file_size(path: &Path) -> u64 {
    std::fs::metadata(path).map(|meta| meta.len()).unwrap_or(0)
}

fn wal_path(db: &Path) -> PathBuf {
    let mut name = db.as_os_str().to_os_string();
    name.push("-wal");
    PathBuf::from(name)
}

fn rss_kib() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").expect("read /proc/self/status");
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:")
            && let Some(value) = rest.split_whitespace().next()
        {
            return value.parse().expect("parse VmRSS");
        }
    }
    panic!("VmRSS missing from /proc/self/status");
}

fn seed_world(index: usize) -> &'static str {
    if index < 600_000 {
        WORLDS[0]
    } else if index < 800_000 {
        WORLDS[1]
    } else {
        WORLDS[2]
    }
}

fn seed_event(index: usize, oldest: Timestamp, newest: Timestamp) -> LogEvent {
    let player = format!("Player{:04}", index % PLAYERS);
    let world = seed_world(index);
    let pos = Position::new(
        (index % 1_000) as i32,
        64 + (index % 5) as i32,
        ((index / 1_000) % 1_000) as i32,
    );
    let timestamp = oldest + (index as i64 * (newest - oldest)) / (SEED_ROWS as i64 - 1);
    let kind = (index / PLAYERS + index % PLAYERS) % 10;
    match kind {
        0..=6 => {
            let place = (index / 10).is_multiple_of(2);
            let mut record = BlockRecord::new(
                player,
                world,
                pos,
                if place {
                    Action::BlockPlace
                } else {
                    Action::BlockBreak
                },
            );
            record.timestamp = timestamp;
            record.old_mat = Some(
                if place {
                    "minecraft:air"
                } else {
                    "minecraft:stone"
                }
                .to_owned(),
            );
            record.new_mat = Some(
                if place {
                    "minecraft:stone"
                } else {
                    "minecraft:air"
                }
                .to_owned(),
            );
            LogEvent::Block(record)
        }
        7..=8 => {
            let add = (index / 10).is_multiple_of(2);
            let mut record = ContainerRecord::new(
                player,
                world,
                pos,
                if add {
                    Action::ContainerAdd
                } else {
                    Action::ContainerRemove
                },
                if index.is_multiple_of(3) {
                    "minecraft:diamond"
                } else {
                    "minecraft:stone"
                },
                if add { 1 } else { -1 },
            );
            record.timestamp = timestamp;
            LogEvent::Container(record)
        }
        _ => {
            let spawn = (index / 10).is_multiple_of(2);
            let mut record = EntityRecord::new(
                player,
                world,
                pos,
                if spawn {
                    Action::EntitySpawn
                } else {
                    Action::EntityKill
                },
                if index.is_multiple_of(2) {
                    "minecraft:zombie"
                } else {
                    "minecraft:cow"
                },
            );
            record.timestamp = timestamp;
            LogEvent::Entity(record)
        }
    }
}

fn burst_event(index: usize, timestamp: Timestamp) -> LogEvent {
    let player = format!("Player{:04}", index % PLAYERS);
    let world = WORLDS[index % WORLDS.len()];
    let pos = Position::new(
        (index % 2_000) as i32,
        64 + (index % 7) as i32,
        ((index / 2_000) % 2_000) as i32,
    );
    match index % 10 {
        0..=6 => {
            let place = index % 20 < 10;
            let mut record = BlockRecord::new(
                player,
                world,
                pos,
                if place {
                    Action::BlockPlace
                } else {
                    Action::BlockBreak
                },
            );
            record.timestamp = timestamp;
            record.old_mat = Some(
                if place {
                    "minecraft:air"
                } else {
                    "minecraft:dirt"
                }
                .to_owned(),
            );
            record.new_mat = Some(
                if place {
                    "minecraft:dirt"
                } else {
                    "minecraft:air"
                }
                .to_owned(),
            );
            LogEvent::Block(record)
        }
        7..=8 => {
            let add = index.is_multiple_of(2);
            let mut record = ContainerRecord::new(
                player,
                world,
                pos,
                if add {
                    Action::ContainerAdd
                } else {
                    Action::ContainerRemove
                },
                "minecraft:stone",
                if add { 2 } else { -2 },
            );
            record.timestamp = timestamp;
            LogEvent::Container(record)
        }
        _ => {
            let spawn = index.is_multiple_of(2);
            let mut record = EntityRecord::new(
                player,
                world,
                pos,
                if spawn {
                    Action::EntitySpawn
                } else {
                    Action::EntityKill
                },
                "minecraft:zombie",
            );
            record.timestamp = timestamp;
            LogEvent::Entity(record)
        }
    }
}

struct BatchHostRig {
    inner: ReferenceBatchHost,
}

impl BatchHostRig {
    fn new() -> Self {
        Self {
            inner: ReferenceBatchHost::new(),
        }
    }

    fn live(&self) -> &LiveServerHost {
        self.inner.host()
    }

    fn live_mut(&mut self) -> &mut LiveServerHost {
        self.inner.host_mut()
    }
}

impl BatchHost for BatchHostRig {
    fn open_batch(
        &mut self,
        owner: &BatchOwner,
        region: BatchRegion,
        options: BatchOptions,
    ) -> SdkResult<Box<dyn BatchHandle>> {
        self.inner.open_batch(owner, region, options)
    }

    fn flush_batch(
        &mut self,
        owner: &BatchOwner,
        batch: Box<dyn BatchHandle>,
    ) -> SdkResult<BatchReport> {
        self.inner.flush_batch(owner, batch)
    }

    fn revoke_batches(&mut self, owner: &BatchOwner) -> usize {
        self.inner.revoke_batches(owner)
    }

    fn revoke_plugin_batches(&mut self, token: &HostTeardownToken, plugin: &str) -> usize {
        self.inner.revoke_plugin_batches(token, plugin)
    }
}

impl ServerContext for BatchHostRig {
    fn with_world(
        &mut self,
        id: &WorldId,
        f: &mut dyn FnMut(&mut dyn sunrise_plugin_sdk::world::World),
    ) -> bool {
        ServerContext::with_world(self.inner.host_mut(), id, f)
    }

    fn batch_host(&mut self) -> Option<&mut dyn BatchHost> {
        Some(self as &mut dyn BatchHost)
    }

    fn with_container_world(
        &mut self,
        id: &WorldId,
        f: &mut dyn FnMut(&mut dyn sunrise_plugin_sdk::world::ContainerWorld),
    ) -> bool {
        ServerContext::with_container_world(self.inner.host_mut(), id, f)
    }

    fn world_ids(&self) -> Vec<WorldId> {
        ServerContext::world_ids(self.inner.host())
    }

    fn chunk_world_host(
        &mut self,
    ) -> Option<&mut dyn sunrise_plugin_sdk::chunk_world::ChunkWorldHost> {
        self.inner.host_mut().chunk_world_host()
    }

    fn display_host(&mut self) -> Option<&mut dyn sunrise_plugin_sdk::display::DisplayHost> {
        self.inner.host_mut().display_host()
    }

    fn inventory_tx_host(
        &mut self,
    ) -> Option<&mut dyn sunrise_plugin_sdk::inventory_tx::InventoryTxHost> {
        self.inner.host_mut().inventory_tx_host()
    }

    fn network_host(&mut self) -> Option<&mut dyn sunrise_plugin_sdk::network::NetworkHost> {
        self.inner.host_mut().network_host()
    }

    fn custom_entity_host(
        &mut self,
    ) -> Option<&mut dyn sunrise_plugin_sdk::custom_entity::CustomEntityHost> {
        self.inner.host_mut().custom_entity_host()
    }

    fn effect_host(&mut self) -> Option<&mut dyn sunrise_plugin_sdk::effect::EffectHost> {
        self.inner.host_mut().effect_host()
    }

    fn hologram_host(&mut self) -> Option<&mut dyn sunrise_plugin_sdk::hologram::HologramHost> {
        self.inner.host_mut().hologram_host()
    }

    fn player_by_entity(
        &self,
        id: sunrise_plugin_sdk::entity::EntityId,
    ) -> Option<sunrise_plugin_sdk::identity::PlayerId> {
        self.inner.host().player_by_entity(id)
    }

    fn is_primary_thread(&self) -> bool {
        self.inner.host().is_primary_thread()
    }

    fn tick_phase(&self) -> sunrise_plugin_sdk::server::TickPhase {
        self.inner.host().tick_phase()
    }

    fn online_players(&self) -> Vec<PlayerRef> {
        ServerContext::online_players(self.inner.host())
    }

    fn with_player(
        &mut self,
        id: sunrise_plugin_sdk::identity::PlayerId,
        f: &mut dyn FnMut(&mut dyn sunrise_plugin_sdk::player::Player),
    ) -> bool {
        ServerContext::with_player(self.inner.host_mut(), id, f)
    }

    fn player_by_name(&self, name: &str) -> Option<sunrise_plugin_sdk::identity::PlayerId> {
        ServerContext::player_by_name(self.inner.host(), name)
    }

    fn online_player_ids(&self) -> Vec<sunrise_plugin_sdk::identity::PlayerId> {
        ServerContext::online_player_ids(self.inner.host())
    }

    fn offline_player(
        &self,
        id: sunrise_plugin_sdk::identity::PlayerId,
    ) -> Option<&dyn sunrise_plugin_sdk::player::OfflinePlayer> {
        self.inner.host().offline_player(id)
    }

    fn offline_player_by_name(
        &self,
        name: &str,
    ) -> Option<&dyn sunrise_plugin_sdk::player::OfflinePlayer> {
        self.inner.host().offline_player_by_name(name)
    }

    fn broadcast(&mut self, msg: &sunrise_plugin_sdk::component::Component) {
        ServerContext::broadcast(self.inner.host_mut(), msg);
    }

    fn feedback_mut(&mut self) -> &mut dyn sunrise_plugin_sdk::feedback::FeedbackSink {
        self.inner.host_mut().feedback_mut()
    }

    fn permissions(&self) -> &dyn sunrise_plugin_sdk::permission::PermissionProvider {
        self.inner.host().permissions()
    }

    fn permissions_mut(&mut self) -> &mut dyn sunrise_plugin_sdk::permission::PermissionProvider {
        self.inner.host_mut().permissions_mut()
    }

    fn config(&self) -> &dyn sunrise_plugin_sdk::config::ConfigStore {
        self.inner.host().config()
    }

    fn logger(&self) -> &dyn sunrise_plugin_sdk::lifecycle::PluginLogger {
        self.inner.host().logger()
    }

    fn data_dir(&self) -> &Path {
        self.inner.host().data_dir()
    }

    fn folia_handle(&self) -> sunrise_plugin_sdk::folia::FoliaSchedulerHandle {
        self.inner.host().folia_handle()
    }

    fn scheduler_mut(&mut self) -> &mut dyn sunrise_plugin_sdk::server::DynScheduler {
        self.inner.host_mut().scheduler_mut()
    }

    fn services(&self) -> &sunrise_plugin_sdk::plugin::ServiceRegistry {
        self.inner.host().services()
    }

    fn services_mut(&mut self) -> &mut sunrise_plugin_sdk::plugin::ServiceRegistry {
        self.inner.host_mut().services_mut()
    }

    fn scoreboard(&self) -> &sunrise_plugin_sdk::scoreboard::Scoreboard {
        self.inner.host().scoreboard()
    }

    fn scoreboard_mut(&mut self) -> &mut sunrise_plugin_sdk::scoreboard::Scoreboard {
        self.inner.host_mut().scoreboard_mut()
    }

    fn ban_list_mut(&mut self) -> &mut sunrise_plugin_sdk::admin::BanList {
        self.inner.host_mut().ban_list_mut()
    }

    fn whitelist_mut(&mut self) -> &mut sunrise_plugin_sdk::admin::Whitelist {
        self.inner.host_mut().whitelist_mut()
    }

    fn operators_mut(&mut self) -> &mut sunrise_plugin_sdk::admin::OperatorList {
        self.inner.host_mut().operators_mut()
    }

    fn register_command(
        &mut self,
        owner: sunrise_plugin_sdk::command::CommandOwner<'_>,
        spec: sunrise_plugin_sdk::command::CommandSpec,
        handler: sunrise_plugin_sdk::command::CommandHandler,
    ) -> SdkResult<()> {
        self.inner.host_mut().register_command(owner, spec, handler)
    }

    fn register_command_with_completer(
        &mut self,
        owner: sunrise_plugin_sdk::command::CommandOwner<'_>,
        spec: sunrise_plugin_sdk::command::CommandSpec,
        handler: sunrise_plugin_sdk::command::CommandHandler,
        completer: sunrise_plugin_sdk::command::TabCompleter,
    ) -> SdkResult<()> {
        self.inner
            .host_mut()
            .register_command_with_completer(owner, spec, handler, completer)
    }

    fn recipes_mut(&mut self) -> &mut sunrise_plugin_sdk::recipe::RecipeRegistry {
        self.inner.host_mut().recipes_mut()
    }

    fn event_bus(&self) -> &sunrise_plugin_sdk::event::EventBus {
        self.inner.host().event_bus()
    }

    fn event_bus_mut(&mut self) -> &mut sunrise_plugin_sdk::event::EventBus {
        self.inner.host_mut().event_bus_mut()
    }

    fn global_scheduler_mut(
        &mut self,
    ) -> &mut dyn sunrise_plugin_sdk::folia::GlobalRegionScheduler {
        self.inner.host_mut().global_scheduler_mut()
    }

    fn region_scheduler_mut(&mut self) -> &mut dyn sunrise_plugin_sdk::folia::RegionScheduler {
        self.inner.host_mut().region_scheduler_mut()
    }

    fn entity_scheduler_mut(&mut self) -> &mut dyn sunrise_plugin_sdk::folia::EntityScheduler {
        self.inner.host_mut().entity_scheduler_mut()
    }

    fn async_scheduler_mut(&mut self) -> &mut dyn sunrise_plugin_sdk::folia::AsyncScheduler {
        self.inner.host_mut().async_scheduler_mut()
    }

    fn dispatch_depth(&self) -> usize {
        self.inner.host().dispatch_depth()
    }

    fn enter_dispatch(&mut self) -> SdkResult<()> {
        self.inner.host_mut().enter_dispatch()
    }

    fn exit_dispatch(&mut self) {
        self.inner.host_mut().exit_dispatch();
    }
}

impl CommandHost for BatchHostRig {
    fn commands_mut(&mut self) -> &mut CommandDispatcher {
        CommandHost::commands_mut(self.inner.host_mut())
    }
}

impl FoliaHost for BatchHostRig {
    fn cancel_plugin(&mut self, plugin: &str) -> usize {
        FoliaHost::cancel_plugin(self.inner.host_mut(), plugin)
    }
}

impl PluginHost for BatchHostRig {
    fn cancel_plugin_tasks(&mut self, name: &str) -> usize {
        PluginHost::cancel_plugin_tasks(self.inner.host_mut(), name)
    }

    fn revoke_plugin_generations(&mut self, name: &str) {
        PluginHost::revoke_plugin_generations(self.inner.host_mut(), name);
    }
}

struct RollbackRig {
    host: BatchHostRig,
    manager: PluginManager,
    service: Arc<CoreProtectService>,
    _data_dir: TempDir,
    actor: CommandActor,
    tick_now: u64,
}

impl RollbackRig {
    fn boot(label: &str, world: WorldId) -> SdkResult<Self> {
        let data_dir = TempDir::new(label);
        let mut host = BatchHostRig::new();
        host.live_mut().server_mut().set_data_dir(data_dir.path());

        let mut mock_world = MockWorld::new(world.clone());
        for cx in 0..=12 {
            for cz in 0..=6 {
                mock_world.load_chunk(ChunkPos::new(cx, cz));
            }
        }
        host.live_mut().server_mut().add_world(mock_world);

        let player = PlayerId::new(0x5eed_0000_0000_0001);
        let location = Location::at(world, 8.5, 64.0, 8.5);
        let mut mock_player = MockPlayer::new(player, "Steve", location.clone());
        mock_player.set_op(true);
        host.live_mut().server_mut().add_player(mock_player);

        let mut manager = PluginManager::new();
        manager.register(Box::new(CoreProtectPlugin::new()))?;
        let enabled = manager.enable_all(&mut host)?;
        assert_eq!(enabled, vec![PLUGIN_NAME.to_owned()]);
        let service = host.live().services().require::<CoreProtectService>()?;
        let actor = CommandActor::player(PlayerRef::new(player, "Steve"), Some(location));
        Ok(Self {
            host,
            manager,
            service,
            _data_dir: data_dir,
            actor,
            tick_now: 0,
        })
    }

    fn tick_rollback(&mut self) {
        self.service.tick_rollback_jobs(&mut self.host);
        self.tick_now += 1;
    }

    fn dispatch(&mut self, line: &str) -> SdkResult<(CommandResult, Vec<String>)> {
        let actor = self.actor.clone();
        let dispatcher = std::mem::take(CommandHost::commands_mut(&mut self.host));
        let mut sink = VecMessageSink::new();
        let result = dispatcher.dispatch(&actor, &mut self.host, line, &mut sink);
        *CommandHost::commands_mut(&mut self.host) = dispatcher;
        result.map(|result| (result, sink.messages().to_vec()))
    }

    fn run_ok(&mut self, line: &str) -> Vec<String> {
        let (result, messages) = self.dispatch(line).expect("dispatch command");
        assert!(
            !matches!(result, CommandResult::Denied(_)),
            "{line} denied: {result:?}"
        );
        assert!(
            !matches!(result, CommandResult::Error(_)),
            "{line} failed: {result:?} {messages:?}"
        );
        messages
    }

    fn disable_all(&mut self) -> SdkResult<()> {
        self.manager.disable_all(&mut self.host)?;
        Ok(())
    }
}

fn stone() -> MaterialId {
    MaterialId::parse("minecraft:stone").expect("stone material")
}

fn count_air(host: &mut BatchHostRig, world: &WorldId, positions: &[BlockPos]) -> usize {
    let mut count = 0;
    let wrote = ServerContext::with_world(host, world, &mut |live| {
        for pos in positions {
            if live.get_block(*pos).material == MaterialId::AIR {
                count += 1;
            }
        }
    });
    assert!(wrote, "world missing: {}", world.key());
    count
}

fn main() {
    let rss_start_kib = rss_kib();

    println!("=== Stage 1: Aged DB Seeding ===");
    let seed_now = unix_now();
    let newest = seed_now - SEED_AGE_GUARD_SECS;
    let oldest = newest - SEED_SPAN_DAYS * SECONDS_PER_DAY;

    let aged_dir = TempDir::new("aged");
    let aged_db = aged_dir.path().join("coreprotect.db");
    let seed_start = Instant::now();
    let mut written = 0usize;
    {
        let mut store = SqliteStore::open(&aged_db).expect("open aged database");
        for batch_start in (0..SEED_ROWS).step_by(SEED_BATCH) {
            let batch_end = (batch_start + SEED_BATCH).min(SEED_ROWS);
            let mut events = Vec::with_capacity(batch_end - batch_start);
            for index in batch_start..batch_end {
                events.push(seed_event(index, oldest, newest));
            }
            written += store
                .insert_batch(&events)
                .expect("seed batch into aged database");
        }
        store.checkpoint().expect("checkpoint aged database");
    }
    let seed_duration = seed_start.elapsed();
    assert_eq!(written, SEED_ROWS);

    let seed_db_bytes = file_size(&aged_db);
    let seed_wal_bytes = file_size(&wal_path(&aged_db));
    let rss_after_seed_kib = rss_kib();

    println!("rows_seeded: {written}");
    println!("players: {PLAYERS}");
    println!("worlds: {}", WORLDS.join(", "));
    println!("timestamp_span_days: {SEED_SPAN_DAYS}");
    println!("seed_duration_s: {:.3}", seed_duration.as_secs_f64());
    println!("db_size_on_disk_bytes: {seed_db_bytes}");
    println!("wal_size_on_disk_bytes: {seed_wal_bytes}");
    println!(
        "rss_after_seed_mib: {:.3}",
        rss_after_seed_kib as f64 / 1024.0
    );

    let (
        db_size_before_purge,
        wal_size_before_purge,
        db_size_after_purge,
        wal_size_after_purge,
        rss_after_stage2_kib,
    ) = {
        let service = Arc::new(
            CoreProtectService::open(aged_dir.path(), CoreProtectConfig::default())
                .expect("open service on aged DB"),
        );
        let db_size_before_purge = file_size(&aged_db);
        let wal_size_before_purge = file_size(&wal_path(&aged_db));

        println!();
        println!("=== Stage 2: Concurrent 1,000-player Ingestion + Lookups + Purge ===");
        let burst_timestamp = unix_now();
        let barrier = Arc::new(Barrier::new(3));

        let query_service = Arc::clone(&service);
        let query_barrier = Arc::clone(&barrier);
        let query_handle = thread::spawn(move || {
            query_barrier.wait();
            let started = Instant::now();
            let since = burst_timestamp - 14 * SECONDS_PER_DAY;
            let mut latencies_ns = Vec::with_capacity(STAFF_QUERIES);
            let mut errors = 0usize;
            let mut busy_errors = 0usize;
            for query in 0..STAFF_QUERIES {
                let target = started + Duration::from_millis(query as u64 * 190);
                let now = Instant::now();
                if now < target {
                    thread::sleep(target - now);
                }
                let world = WORLDS[query % WORLDS.len()];
                let filter = Filter {
                    since: Some(since),
                    ..Filter::default()
                };
                let query_start = Instant::now();
                let count_result = query_service.count(world, filter.clone());
                let page_result = query_service.blocks(
                    world,
                    filter.clone(),
                    Order::NewestFirst,
                    PAGE_LIMIT,
                    PAGE_OFFSET,
                );
                let counts_result = query_service.lookup_counts(world, filter);
                latencies_ns.push(query_start.elapsed().as_nanos() as u64);
                for result in [count_result.map(|_| ()), page_result.map(|_| ())] {
                    if let Err(error) = result {
                        errors += 1;
                        let text = error.to_string().to_ascii_lowercase();
                        if text.contains("busy") || text.contains("locked") {
                            busy_errors += 1;
                        }
                    }
                }
                if let Err(error) = counts_result {
                    errors += 1;
                    let text = error.to_string().to_ascii_lowercase();
                    if text.contains("busy") || text.contains("locked") {
                        busy_errors += 1;
                    }
                }
            }
            let latencies_ms: Vec<f64> = latencies_ns
                .into_iter()
                .map(|ns| ns as f64 / 1_000_000.0)
                .collect();
            (stats(latencies_ms), errors, busy_errors)
        });

        let purge_service = Arc::clone(&service);
        let purge_barrier = Arc::clone(&barrier);
        let purge_handle = thread::spawn(move || {
            purge_barrier.wait();
            let purge_start = Instant::now();
            let result = purge_service.purge_with_filter(
                Some(PURGE_WORLD),
                None,
                Some(PURGE_OLDER_THAN_SECS),
            );
            let elapsed = purge_start.elapsed();
            match result {
                Ok(removed) => (removed, elapsed, 0usize, 0usize, None),
                Err(error) => {
                    let text = error.to_ascii_lowercase();
                    let busy = usize::from(text.contains("busy") || text.contains("locked"));
                    (0, elapsed, busy, 1, Some(error))
                }
            }
        });

        barrier.wait();
        let burst_start = Instant::now();
        let mut enqueue_latencies_ns = Vec::with_capacity(BURST_EVENTS);
        let mut queued = 0usize;
        let mut dropped = 0usize;
        let mut closed = 0usize;
        for index in 0..BURST_EVENTS {
            let target = burst_start
                + Duration::from_nanos((index as u64) * 1_000_000_000 / BURST_RATE_PER_SEC as u64);
            let now = Instant::now();
            if now < target {
                thread::sleep(target - now);
            }
            let event = burst_event(index, burst_timestamp);
            let enqueue_start = Instant::now();
            let outcome = service.log(event);
            enqueue_latencies_ns.push(enqueue_start.elapsed().as_nanos() as u64);
            match outcome {
                PushOutcome::Queued => queued += 1,
                PushOutcome::Dropped => dropped += 1,
                PushOutcome::Closed => closed += 1,
            }
        }
        let burst_elapsed = burst_start.elapsed();
        service.flush().expect("flush burst events");

        let (query_stats, query_errors, query_busy_errors) =
            query_handle.join().expect("join staff query thread");
        let (purge_rows, purge_elapsed, purge_busy_errors, purge_errors, purge_error) =
            purge_handle.join().expect("join purge thread");
        let after_flush_stats = service.stats();
        let db_size_after_purge = file_size(&aged_db);
        let wal_size_after_purge = file_size(&wal_path(&aged_db));
        let rss_after_stage2_kib = rss_kib();

        if let Some(error) = purge_error.as_ref() {
            eprintln!("purge error: {error}");
        }

        let enqueue_latencies_us: Vec<f64> = enqueue_latencies_ns
            .into_iter()
            .map(|ns| ns as f64 / 1_000.0)
            .collect();
        let enqueue_stats = stats(enqueue_latencies_us);
        let throughput = BURST_EVENTS as f64 / burst_elapsed.as_secs_f64();
        let pipeline_busy_errors = usize::from(
            after_flush_stats
                .last_error
                .as_deref()
                .is_some_and(|error| {
                    let text = error.to_ascii_lowercase();
                    text.contains("busy") || text.contains("locked")
                }),
        ) + after_flush_stats.failed_batches as usize;
        let lock_errors = purge_busy_errors + query_busy_errors + pipeline_busy_errors;

        println!("burst_events_pushed: {BURST_EVENTS}");
        println!("burst_target_rate_events_per_sec: {BURST_RATE_PER_SEC}");
        println!("burst_duration_s: {:.3}", burst_elapsed.as_secs_f64());
        println!("burst_throughput_events_per_sec: {throughput:.1}");
        println!("enqueue_queued: {queued}");
        println!("enqueue_dropped: {dropped}");
        println!("enqueue_closed: {closed}");
        println!("enqueue_latency_p50_us: {:.3}", enqueue_stats.p50);
        println!("enqueue_latency_p99_us: {:.3}", enqueue_stats.p99);
        println!("enqueue_latency_max_us: {:.3}", enqueue_stats.max);
        println!("pipeline_written: {}", after_flush_stats.written);
        println!("pipeline_suppressed: {}", after_flush_stats.suppressed);
        println!(
            "pipeline_failed_batches: {}",
            after_flush_stats.failed_batches
        );
        println!("pipeline_dropped: {}", after_flush_stats.dropped);
        println!("staff_queries: {STAFF_QUERIES}");
        println!("staff_query_errors: {query_errors}");
        println!("staff_query_latency_p50_ms: {:.3}", query_stats.p50);
        println!("staff_query_latency_p99_ms: {:.3}", query_stats.p99);
        println!("staff_query_latency_max_ms: {:.3}", query_stats.max);
        println!("purge_expected_rows: {PURGE_ROWS_EXPECTED}");
        println!("purge_rows_deleted: {purge_rows}");
        println!("purge_errors: {purge_errors}");
        println!(
            "purge_duration_ms: {:.3}",
            purge_elapsed.as_secs_f64() * 1_000.0
        );
        println!("purge_busy_lock_errors: {purge_busy_errors}");
        println!("sqlite_busy_lock_errors_total: {lock_errors}");
        println!("db_size_after_purge_bytes: {db_size_after_purge}");
        println!("wal_size_after_purge_bytes: {wal_size_after_purge}");
        println!(
            "rss_after_stage2_mib: {:.3}",
            rss_after_stage2_kib as f64 / 1024.0
        );

        assert_eq!(purge_rows, PURGE_ROWS_EXPECTED, "purge rows deleted");
        assert_eq!(lock_errors, 0, "SQLITE_BUSY/lock errors during stage 2");
        assert!(purge_error.is_none(), "purge failed");
        assert_eq!(closed, 0, "pipeline closed during burst");

        service.shutdown();
        drop(service);
        (
            db_size_before_purge,
            wal_size_before_purge,
            db_size_after_purge,
            wal_size_after_purge,
            rss_after_stage2_kib,
        )
    };

    println!();
    println!("=== Stage 3: Multi-tick Rollback under BatchHost ===");
    let world = WorldId::new("overworld").expect("world id");
    let mut rig = RollbackRig::boot("rollback", world.clone()).expect("boot rollback rig");
    {
        let handle = rig.service.config_handle();
        let mut config = handle.write().expect("config lock");
        config.rollback_blocks_per_tick = ROLLBACK_PER_TICK;
    }

    let positions: Vec<BlockPos> = (0..ROLLBACK_TOTAL)
        .map(|index| BlockPos::new((index % 200) as i32, 64, (index / 200) as i32))
        .collect();
    {
        let wrote = ServerContext::with_world(&mut rig.host, &world, &mut |live| {
            for pos in &positions {
                live.set_block(*pos, BlockState::new(stone()))
                    .expect("set rollback fixture block");
            }
        });
        assert!(wrote, "world missing: {}", world.key());
    }
    let base = unix_now().saturating_sub(3_600);
    for (index, pos) in positions.iter().enumerate() {
        let mut record = BlockRecord::new(
            "Steve",
            world.key(),
            Position::new(pos.x, pos.y, pos.z),
            Action::BlockPlace,
        );
        record.timestamp = base + index as Timestamp;
        record.old_mat = Some("minecraft:air".to_owned());
        record.new_mat = Some("minecraft:stone".to_owned());
        assert_eq!(
            rig.service.log(LogEvent::Block(record)),
            PushOutcome::Queued,
            "rollback fixture event dropped"
        );
        if (index + 1) % 2_000 == 0 {
            rig.service.flush().expect("flush rollback fixture chunk");
        }
    }
    rig.service.flush().expect("flush rollback fixture");

    let mut tick_latencies_ms = Vec::with_capacity(20);
    let command_start = Instant::now();
    let messages = rig.run_ok("/co rollback r:#global");
    tick_latencies_ms.push(command_start.elapsed().as_secs_f64() * 1_000.0);
    assert!(
        messages.iter().any(|line| line.contains("Rolled back")),
        "{messages:?}"
    );
    for _ in 1..(ROLLBACK_TOTAL / ROLLBACK_PER_TICK as usize) {
        let tick_start = Instant::now();
        rig.tick_rollback();
        tick_latencies_ms.push(tick_start.elapsed().as_secs_f64() * 1_000.0);
    }
    let rolled_back = count_air(&mut rig.host, &world, &positions);
    let tick_count = tick_latencies_ms.len();
    let rollback_stats = stats(tick_latencies_ms);

    let database = rig.service.database().to_path_buf();
    let connection = Connection::open(&database).expect("open rollback database");
    let job: (i64, i64, String) = connection
        .query_row(
            "SELECT total_rows, applied_rows, status FROM rollback_jobs \
             ORDER BY id DESC LIMIT 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .expect("read rollback job");
    let failed_jobs: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM rollback_jobs WHERE status = 'failed'",
            [],
            |row| row.get(0),
        )
        .expect("count failed rollback jobs");
    let cancelled_jobs: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM rollback_jobs WHERE status = 'cancelled'",
            [],
            |row| row.get(0),
        )
        .expect("count cancelled rollback jobs");
    let orphaned_jobs: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM rollback_jobs \
             WHERE status NOT IN ('completed', 'cancelled', 'failed')",
            [],
            |row| row.get(0),
        )
        .expect("count orphaned rollback jobs");
    drop(connection);

    let rollback_errors = failed_jobs + cancelled_jobs;
    assert_eq!(
        rolled_back, ROLLBACK_TOTAL,
        "rollback did not restore all blocks"
    );
    assert_eq!(
        job,
        (
            ROLLBACK_TOTAL as i64,
            ROLLBACK_TOTAL as i64,
            "completed".to_owned()
        )
    );
    assert_eq!(rollback_errors, 0, "rollback job failures");
    assert_eq!(orphaned_jobs, 0, "orphaned rollback jobs");
    assert_eq!(tick_count, ROLLBACK_TOTAL / ROLLBACK_PER_TICK as usize);

    rig.disable_all().expect("disable rollback rig");
    let rss_after_stage3_kib = rss_kib();

    println!("rollback_blocks: {ROLLBACK_TOTAL}");
    println!("rollback_blocks_per_tick: {ROLLBACK_PER_TICK}");
    println!("rollback_ticks: {tick_count}");
    println!("rollback_tick_latency_p50_ms: {:.3}", rollback_stats.p50);
    println!("rollback_tick_latency_p99_ms: {:.3}", rollback_stats.p99);
    println!("rollback_tick_latency_max_ms: {:.3}", rollback_stats.max);
    println!("rollback_blocks_restored: {rolled_back}");
    println!("rollback_job_status: {}", job.2);
    println!("rollback_errors: {rollback_errors}");
    println!("orphaned_rollback_jobs: {orphaned_jobs}");

    println!();
    println!("=== Stage 4: Memory & Disk Summary ===");
    let rss_start_mib = rss_start_kib as f64 / 1024.0;
    let rss_after_seed_mib = rss_after_seed_kib as f64 / 1024.0;
    let rss_after_stage2_mib = rss_after_stage2_kib as f64 / 1024.0;
    let rss_after_stage3_mib = rss_after_stage3_kib as f64 / 1024.0;
    println!("rss_start_mib: {rss_start_mib:.3}");
    println!("rss_after_seed_mib: {rss_after_seed_mib:.3}");
    println!("rss_after_stage2_mib: {rss_after_stage2_mib:.3}");
    println!("rss_after_stage3_mib: {rss_after_stage3_mib:.3}");
    println!(
        "rss_delta_start_to_stage2_mib: {:.3}",
        rss_after_stage2_mib - rss_start_mib
    );
    println!(
        "rss_delta_seed_to_stage2_mib: {:.3}",
        rss_after_stage2_mib - rss_after_seed_mib
    );
    println!(
        "rss_delta_start_to_stage3_mib: {:.3}",
        rss_after_stage3_mib - rss_start_mib
    );
    println!("db_size_before_purge_bytes: {db_size_before_purge}");
    println!("wal_size_before_purge_bytes: {wal_size_before_purge}");
    println!("db_size_after_purge_bytes: {db_size_after_purge}");
    println!("wal_size_after_purge_bytes: {wal_size_after_purge}");
}
