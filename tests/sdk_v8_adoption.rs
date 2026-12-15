//! SDK 8.x capability adoption proof through only public `PluginManager` / `LiveServerHost` APIs.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use sunrise_coreprotect::sdk_plugin::{CoreProtectPlugin, CoreProtectService, PLUGIN_NAME};
use sunrise_coreprotect::store::RollbackState;
use sunrise_plugin_sdk::actor::{CommandActor, VecMessageSink};
use sunrise_plugin_sdk::batch::ReferenceBatchHost;
use sunrise_plugin_sdk::capabilities::{BatchOwner, HostTeardownToken};
use sunrise_plugin_sdk::effect::{EffectEngine, EffectPacket};
use sunrise_plugin_sdk::entity::EquipmentSlot;
use sunrise_plugin_sdk::error::SdkResult;
use sunrise_plugin_sdk::event::dispatch_event;
use sunrise_plugin_sdk::events::block::{BlockBreakEvent, BlockPlaceEvent};
use sunrise_plugin_sdk::folia::{
    AsyncScheduler, EntityScheduler, GlobalRegionScheduler, RegionScheduler,
};
use sunrise_plugin_sdk::identity::{PlayerId, PlayerRef, WorldId};
use sunrise_plugin_sdk::item::MaterialId;
use sunrise_plugin_sdk::live_host::LiveServerHost;
use sunrise_plugin_sdk::manager::{PluginManager, PluginState};
use sunrise_plugin_sdk::player::MockPlayer;
use sunrise_plugin_sdk::plugin::CommandResult;
use sunrise_plugin_sdk::prelude::*;
use sunrise_plugin_sdk::spatial::{BlockPos, Location};
use sunrise_plugin_sdk::world::{BlockState, MockWorld, World, WorldUuid};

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
            "sunrise-coreprotect-v8-{label}-{}-{nanos}",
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

#[derive(Clone, Copy, Debug, Default)]
struct BatchStats {
    opens: usize,
    sets: usize,
    flushes: usize,
    revokes: usize,
}

struct CountingHandle {
    inner: Box<dyn BatchHandle>,
    stats: Arc<Mutex<BatchStats>>,
}

impl BatchHandle for CountingHandle {
    fn region(&self) -> &BatchRegion {
        self.inner.region()
    }

    fn len(&self) -> usize {
        self.inner.len()
    }

    fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    fn set_block(&mut self, pos: BlockPos, state: BlockState) -> SdkResult<()> {
        self.stats.lock().unwrap().sets += 1;
        self.inner.set_block(pos, state)
    }

    fn take_blocks(self: Box<Self>) -> Vec<(BlockPos, BlockState)> {
        let this = *self;
        this.inner.take_blocks()
    }
}

struct SpyBatchHost {
    inner: ReferenceBatchHost,
    stats: Arc<Mutex<BatchStats>>,
    fail_flush: bool,
    fail_flush_on: Option<usize>,
}

impl SpyBatchHost {
    fn new(stats: Arc<Mutex<BatchStats>>) -> Self {
        Self {
            inner: ReferenceBatchHost::new(),
            stats,
            fail_flush: false,
            fail_flush_on: None,
        }
    }

    fn host(&self) -> &LiveServerHost {
        self.inner.host()
    }

    fn host_mut(&mut self) -> &mut LiveServerHost {
        self.inner.host_mut()
    }
}

impl BatchHost for SpyBatchHost {
    fn open_batch(
        &mut self,
        owner: &BatchOwner,
        region: BatchRegion,
        options: BatchOptions,
    ) -> SdkResult<Box<dyn BatchHandle>> {
        self.stats.lock().unwrap().opens += 1;
        let handle =
            <ReferenceBatchHost as BatchHost>::open_batch(&mut self.inner, owner, region, options)?;
        Ok(Box::new(CountingHandle {
            inner: handle,
            stats: Arc::clone(&self.stats),
        }))
    }

    fn flush_batch(
        &mut self,
        owner: &BatchOwner,
        batch: Box<dyn BatchHandle>,
    ) -> SdkResult<BatchReport> {
        let flush = {
            let mut stats = self.stats.lock().unwrap();
            stats.flushes += 1;
            stats.flushes
        };
        if self.fail_flush || self.fail_flush_on == Some(flush) {
            drop(batch);
            return Err(SdkError::PluginError(
                "injected BatchHost flush veto".to_owned(),
            ));
        }
        <ReferenceBatchHost as BatchHost>::flush_batch(&mut self.inner, owner, batch)
    }

    fn revoke_batches(&mut self, owner: &BatchOwner) -> usize {
        self.stats.lock().unwrap().revokes += 1;
        self.inner.revoke_batches(owner)
    }

    fn revoke_plugin_batches(&mut self, token: &HostTeardownToken, plugin: &str) -> usize {
        self.inner.revoke_plugin_batches(token, plugin)
    }
}

enum Backend {
    Plain(LiveServerHost),
    Capable {
        batch: SpyBatchHost,
        effects: Option<EffectEngine>,
    },
}

/// Public-API host wrapper: a plain `LiveServerHost`, or a `ReferenceBatchHost` with an
/// optional `EffectEngine`, so one rig can exercise every capability combination.
struct TestHost {
    backend: Backend,
    batch_stats: Arc<Mutex<BatchStats>>,
}

impl TestHost {
    fn plain() -> Self {
        Self {
            backend: Backend::Plain(LiveServerHost::new()),
            batch_stats: Arc::new(Mutex::new(BatchStats::default())),
        }
    }

    fn with_capabilities(effects: bool) -> Self {
        let batch_stats = Arc::new(Mutex::new(BatchStats::default()));
        Self {
            backend: Backend::Capable {
                batch: SpyBatchHost::new(Arc::clone(&batch_stats)),
                effects: effects.then(EffectEngine::new),
            },
            batch_stats,
        }
    }

    fn live(&self) -> &LiveServerHost {
        match &self.backend {
            Backend::Plain(host) => host,
            Backend::Capable { batch, .. } => batch.host(),
        }
    }

    fn live_mut(&mut self) -> &mut LiveServerHost {
        match &mut self.backend {
            Backend::Plain(host) => host,
            Backend::Capable { batch, .. } => batch.host_mut(),
        }
    }

    fn batch_stats(&self) -> BatchStats {
        *self.batch_stats.lock().unwrap()
    }

    fn set_batch_fail_flush(&mut self, fail: bool) {
        match &mut self.backend {
            Backend::Plain(_) => panic!("plain host has no BatchHost"),
            Backend::Capable { batch, .. } => batch.fail_flush = fail,
        }
    }

    fn set_batch_fail_flush_on(&mut self, flush: Option<usize>) {
        match &mut self.backend {
            Backend::Plain(_) => panic!("plain host has no BatchHost"),
            Backend::Capable { batch, .. } => batch.fail_flush_on = flush,
        }
    }

    fn take_effect_packets(&mut self) -> Vec<EffectPacket> {
        match &mut self.backend {
            Backend::Plain(_) => Vec::new(),
            Backend::Capable { effects, .. } => effects
                .as_mut()
                .map(EffectEngine::take_packets)
                .unwrap_or_default(),
        }
    }
}

impl ServerContext for TestHost {
    fn with_world(&mut self, id: &WorldId, f: &mut dyn FnMut(&mut dyn World)) -> bool {
        ServerContext::with_world(self.live_mut(), id, f)
    }

    fn with_container_world(
        &mut self,
        id: &WorldId,
        f: &mut dyn FnMut(&mut dyn ContainerWorld),
    ) -> bool {
        ServerContext::with_container_world(self.live_mut(), id, f)
    }

    fn batch_host(&mut self) -> Option<&mut dyn BatchHost> {
        match &mut self.backend {
            Backend::Plain(_) => None,
            Backend::Capable { batch, .. } => Some(batch as &mut dyn BatchHost),
        }
    }

    fn chunk_world_host(&mut self) -> Option<&mut dyn ChunkWorldHost> {
        ServerContext::chunk_world_host(self.live_mut())
    }

    fn display_host(&mut self) -> Option<&mut dyn DisplayHost> {
        ServerContext::display_host(self.live_mut())
    }

    fn inventory_tx_host(&mut self) -> Option<&mut dyn InventoryTxHost> {
        ServerContext::inventory_tx_host(self.live_mut())
    }

    fn network_host(&mut self) -> Option<&mut dyn NetworkHost> {
        ServerContext::network_host(self.live_mut())
    }

    fn custom_entity_host(&mut self) -> Option<&mut dyn CustomEntityHost> {
        ServerContext::custom_entity_host(self.live_mut())
    }

    fn effect_host(&mut self) -> Option<&mut dyn EffectHost> {
        match &mut self.backend {
            Backend::Plain(_) => None,
            Backend::Capable { effects, .. } => effects
                .as_mut()
                .map(|effects| effects as &mut dyn EffectHost),
        }
    }

    fn hologram_host(&mut self) -> Option<&mut dyn HologramHost> {
        ServerContext::hologram_host(self.live_mut())
    }

    fn player_by_entity(&self, id: sunrise_plugin_sdk::entity::EntityId) -> Option<PlayerId> {
        ServerContext::player_by_entity(self.live(), id)
    }

    fn is_primary_thread(&self) -> bool {
        ServerContext::is_primary_thread(self.live())
    }

    fn tick_phase(&self) -> TickPhase {
        ServerContext::tick_phase(self.live())
    }

    fn world_ids(&self) -> Vec<WorldId> {
        ServerContext::world_ids(self.live())
    }

    fn online_players(&self) -> Vec<PlayerRef> {
        ServerContext::online_players(self.live())
    }

    fn with_player(&mut self, id: PlayerId, f: &mut dyn FnMut(&mut dyn Player)) -> bool {
        ServerContext::with_player(self.live_mut(), id, f)
    }

    fn player_by_name(&self, name: &str) -> Option<PlayerId> {
        ServerContext::player_by_name(self.live(), name)
    }

    fn online_player_ids(&self) -> Vec<PlayerId> {
        ServerContext::online_player_ids(self.live())
    }

    fn offline_player(&self, id: PlayerId) -> Option<&dyn OfflinePlayer> {
        ServerContext::offline_player(self.live(), id)
    }

    fn offline_player_by_name(&self, name: &str) -> Option<&dyn OfflinePlayer> {
        ServerContext::offline_player_by_name(self.live(), name)
    }

    fn broadcast(&mut self, msg: &Component) {
        ServerContext::broadcast(self.live_mut(), msg);
    }

    fn feedback_mut(&mut self) -> &mut dyn FeedbackSink {
        ServerContext::feedback_mut(self.live_mut())
    }

    fn permissions(&self) -> &dyn PermissionProvider {
        ServerContext::permissions(self.live())
    }

    fn permissions_mut(&mut self) -> &mut dyn PermissionProvider {
        ServerContext::permissions_mut(self.live_mut())
    }

    fn config(&self) -> &dyn ConfigStore {
        ServerContext::config(self.live())
    }

    fn logger(&self) -> &dyn PluginLogger {
        ServerContext::logger(self.live())
    }

    fn data_dir(&self) -> &Path {
        ServerContext::data_dir(self.live())
    }

    fn folia_handle(&self) -> FoliaSchedulerHandle {
        ServerContext::folia_handle(self.live())
    }

    fn scheduler_mut(&mut self) -> &mut dyn sunrise_plugin_sdk::server::DynScheduler {
        ServerContext::scheduler_mut(self.live_mut())
    }

    fn services(&self) -> &ServiceRegistry {
        ServerContext::services(self.live())
    }

    fn services_mut(&mut self) -> &mut ServiceRegistry {
        ServerContext::services_mut(self.live_mut())
    }

    fn scoreboard(&self) -> &Scoreboard {
        ServerContext::scoreboard(self.live())
    }

    fn scoreboard_mut(&mut self) -> &mut Scoreboard {
        ServerContext::scoreboard_mut(self.live_mut())
    }

    fn ban_list_mut(&mut self) -> &mut BanList {
        ServerContext::ban_list_mut(self.live_mut())
    }

    fn whitelist_mut(&mut self) -> &mut Whitelist {
        ServerContext::whitelist_mut(self.live_mut())
    }

    fn operators_mut(&mut self) -> &mut OperatorList {
        ServerContext::operators_mut(self.live_mut())
    }

    fn register_command(
        &mut self,
        owner: CommandOwner<'_>,
        spec: CommandSpec,
        handler: CommandHandler,
    ) -> SdkResult<()> {
        ServerContext::register_command(self.live_mut(), owner, spec, handler)
    }

    fn register_command_with_completer(
        &mut self,
        owner: CommandOwner<'_>,
        spec: CommandSpec,
        handler: CommandHandler,
        completer: TabCompleter,
    ) -> SdkResult<()> {
        ServerContext::register_command_with_completer(
            self.live_mut(),
            owner,
            spec,
            handler,
            completer,
        )
    }

    fn recipes_mut(&mut self) -> &mut RecipeRegistry {
        ServerContext::recipes_mut(self.live_mut())
    }

    fn event_bus(&self) -> &EventBus {
        ServerContext::event_bus(self.live())
    }

    fn event_bus_mut(&mut self) -> &mut EventBus {
        ServerContext::event_bus_mut(self.live_mut())
    }

    fn global_scheduler_mut(&mut self) -> &mut dyn GlobalRegionScheduler {
        ServerContext::global_scheduler_mut(self.live_mut())
    }

    fn region_scheduler_mut(&mut self) -> &mut dyn RegionScheduler {
        ServerContext::region_scheduler_mut(self.live_mut())
    }

    fn entity_scheduler_mut(&mut self) -> &mut dyn EntityScheduler {
        ServerContext::entity_scheduler_mut(self.live_mut())
    }

    fn async_scheduler_mut(&mut self) -> &mut dyn AsyncScheduler {
        ServerContext::async_scheduler_mut(self.live_mut())
    }

    fn dispatch_depth(&self) -> usize {
        ServerContext::dispatch_depth(self.live())
    }

    fn enter_dispatch(&mut self) -> SdkResult<()> {
        ServerContext::enter_dispatch(self.live_mut())
    }

    fn exit_dispatch(&mut self) {
        ServerContext::exit_dispatch(self.live_mut());
    }
}

impl CommandHost for TestHost {
    fn commands_mut(&mut self) -> &mut CommandDispatcher {
        CommandHost::commands_mut(self.live_mut())
    }
}

impl FoliaHost for TestHost {
    fn cancel_plugin(&mut self, plugin: &str) -> usize {
        FoliaHost::cancel_plugin(self.live_mut(), plugin)
    }
}

impl PluginHost for TestHost {
    fn cancel_plugin_tasks(&mut self, name: &str) -> usize {
        PluginHost::cancel_plugin_tasks(self.live_mut(), name)
    }

    fn revoke_plugin_generations(&mut self, name: &str) {
        PluginHost::revoke_plugin_generations(self.live_mut(), name);
    }
}

struct WorldSpec {
    id: WorldId,
    uuid: Option<WorldUuid>,
}

impl WorldSpec {
    fn new(id: WorldId) -> Self {
        Self { id, uuid: None }
    }

    fn with_uuid(id: WorldId, uuid: WorldUuid) -> Self {
        Self {
            id,
            uuid: Some(uuid),
        }
    }
}

struct Rig {
    host: TestHost,
    manager: PluginManager,
    service: Arc<CoreProtectService>,
    data_dir: TempDir,
    player: PlayerId,
    actor: CommandActor,
}

impl Rig {
    fn boot(label: &str, mut host: TestHost, worlds: Vec<WorldSpec>) -> SdkResult<Self> {
        assert!(!worlds.is_empty(), "a rig needs at least one world");
        let data_dir = TempDir::new(label);
        host.live_mut().server_mut().set_data_dir(data_dir.path());
        for spec in &worlds {
            let mut world = MockWorld::new(spec.id.clone());
            if let Some(uuid) = spec.uuid {
                world = world.with_uuid(uuid);
            }
            for cx in -1..=2 {
                for cz in -1..=2 {
                    world.load_chunk(ChunkPos::new(cx, cz));
                }
            }
            host.live_mut().server_mut().add_world(world);
        }

        let player = PlayerId::new(0x5eed_0000_0000_0001);
        let location = Location::at(worlds[0].id.clone(), 8.5, 64.0, 8.5);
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
            data_dir,
            player,
            actor,
        })
    }

    fn dispatch(&mut self, line: &str) -> SdkResult<(CommandResult, Vec<String>)> {
        let dispatcher = std::mem::take(CommandHost::commands_mut(&mut self.host));
        let mut sink = VecMessageSink::new();
        let result = dispatcher.dispatch(&self.actor, &mut self.host, line, &mut sink);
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

    fn set_block(&mut self, world: &WorldId, pos: BlockPos, state: BlockState) {
        let wrote = ServerContext::with_world(&mut self.host, world, &mut |live| {
            live.set_block(pos, state.clone()).expect("set block");
        });
        assert!(wrote, "world missing: {}", world.key());
    }

    fn block(&mut self, world: &WorldId, pos: BlockPos) -> BlockState {
        let mut state = BlockState::air();
        let wrote = ServerContext::with_world(&mut self.host, world, &mut |live| {
            state = live.get_block(pos);
        });
        assert!(wrote, "world missing: {}", world.key());
        state
    }

    fn place_block(&mut self, world: &WorldId, pos: BlockPos) -> SdkResult<()> {
        self.set_block(world, pos, stone_state());
        let mut event = BlockPlaceEvent {
            pos,
            world: world.clone(),
            block: stone_state(),
            replaced_state: air(),
            player: self.player,
            hand: EquipmentSlot::Hand,
            cancelled: false,
        };
        dispatch_event(&mut self.host, &mut event)?;
        Ok(())
    }

    fn break_block(&mut self, world: &WorldId, pos: BlockPos) -> SdkResult<()> {
        self.set_block(world, pos, stone_state());
        let mut event = BlockBreakEvent {
            pos,
            world: world.clone(),
            block: stone_state(),
            player: self.player,
            drop_items: true,
            exp_to_drop: 0,
            cancelled: false,
        };
        dispatch_event(&mut self.host, &mut event)?;
        self.set_block(world, pos, air());
        Ok(())
    }

    fn flush(&self) {
        self.service.flush().expect("flush the pipeline");
    }

    fn clean_state(&mut self) -> SdkResult<()> {
        assert_eq!(
            self.manager.state(PLUGIN_NAME),
            Some(&PluginState::Disabled)
        );
        assert!(self.manager.enabled_plugins().is_empty());
        assert!(self.host.live().services().is_empty(), "leaked services");
        assert_eq!(
            CommandHost::commands_mut(&mut self.host).command_count(),
            0,
            "leaked commands"
        );
        assert_eq!(
            ServerContext::event_bus(&self.host).listener_count(),
            0,
            "leaked listeners"
        );
        assert!(
            self.host.live().folia().folia_handle().is_empty(),
            "leaked Folia tasks"
        );
        assert_eq!(
            self.host
                .live_mut()
                .folia_mut()
                .cancel_all_for_plugin(PLUGIN_NAME),
            0,
            "leaked Folia tasks"
        );
        assert_eq!(
            self.host.live_mut().cancel_plugin_tasks(PLUGIN_NAME),
            0,
            "leaked scheduler tasks"
        );
        assert!(
            self.data_dir
                .path()
                .join(PLUGIN_NAME)
                .join("coreprotect.db")
                .is_file(),
            "the engine did not persist its database"
        );
        Ok(())
    }

    fn disable_all(&mut self) -> SdkResult<()> {
        self.manager.disable_all(&mut self.host)?;
        self.clean_state()
    }

    fn disable(&mut self) -> SdkResult<()> {
        self.manager.disable_plugin(PLUGIN_NAME, &mut self.host)?;
        self.clean_state()
    }

    fn re_enable(&mut self) -> SdkResult<()> {
        self.manager.enable_plugin(PLUGIN_NAME, &mut self.host)?;
        self.service = self
            .host
            .live()
            .services()
            .require::<CoreProtectService>()?;
        Ok(())
    }
}

fn stone() -> MaterialId {
    MaterialId::parse("minecraft:stone").expect("stone material")
}

fn air() -> BlockState {
    BlockState::air()
}

fn stone_state() -> BlockState {
    BlockState::new(stone())
}

#[test]
fn batch_host_adoption_rollback_and_disable_revokes_batches() -> SdkResult<()> {
    let world = WorldId::new("overworld")?;
    let mut rig = Rig::boot(
        "batch-capable",
        TestHost::with_capabilities(true),
        vec![WorldSpec::new(world.clone())],
    )?;
    assert!(ServerContext::batch_host(&mut rig.host).is_some());

    let placed = BlockPos::new(10, 64, 10);
    let broken = BlockPos::new(11, 64, 10);
    rig.place_block(&world, placed)?;
    rig.break_block(&world, broken)?;
    rig.flush();

    assert_eq!(rig.block(&world, placed).material, stone());
    assert_eq!(rig.block(&world, broken).material, MaterialId::AIR);

    let messages = rig.run_ok("/co rollback r:#global");
    assert!(
        messages.iter().any(|line| line.contains("Rolled back")),
        "{messages:?}"
    );
    assert_eq!(rig.block(&world, placed).material, MaterialId::AIR);
    assert_eq!(rig.block(&world, broken).material, stone());
    let stats = rig.host.batch_stats();
    assert!(stats.opens >= 1, "rollback bypassed BatchHost: {stats:?}");
    assert!(stats.sets >= 2, "BatchHost staged no writes: {stats:?}");
    assert!(
        stats.flushes >= 1,
        "rollback bypassed BatchHost flush: {stats:?}"
    );

    rig.disable_all()?;
    assert!(
        rig.host.batch_stats().revokes >= 1,
        "on_disable did not revoke batches"
    );

    rig.re_enable()?;
    let reenabled = BlockPos::new(12, 64, 10);
    rig.place_block(&world, reenabled)?;
    rig.flush();
    assert_eq!(rig.block(&world, reenabled).material, stone());

    let messages = rig.run_ok("/co rollback r:#global");
    assert!(
        messages.iter().any(|line| line.contains("Rolled back")),
        "{messages:?}"
    );
    assert_eq!(rig.block(&world, reenabled).material, MaterialId::AIR);

    rig.disable_all()
}

#[test]
fn batch_host_flush_error_aborts_rollback_without_direct_fallback() -> SdkResult<()> {
    let world = WorldId::new("overworld")?;
    let mut rig = Rig::boot(
        "batch-veto",
        TestHost::with_capabilities(false),
        vec![WorldSpec::new(world.clone())],
    )?;
    assert!(ServerContext::batch_host(&mut rig.host).is_some());

    let pos = BlockPos::new(14, 64, 14);
    rig.place_block(&world, pos)?;
    rig.flush();
    assert_eq!(rig.block(&world, pos).material, stone());

    rig.host.set_batch_fail_flush(true);
    let (result, messages) = rig.dispatch("/co rollback r:#global")?;
    assert!(
        matches!(result, CommandResult::Error(_)),
        "expected rollback error, got {result:?} {messages:?}"
    );
    assert!(
        messages
            .iter()
            .any(|line| line.contains("injected BatchHost flush veto")),
        "{messages:?}"
    );
    let stats = rig.host.batch_stats();
    assert!(stats.opens >= 1 && stats.flushes >= 1, "{stats:?}");
    assert_eq!(
        rig.block(&world, pos).material,
        stone(),
        "BatchHost failure fell back to apply_direct and mutated the world"
    );
    assert!(
        rig.service
            .last_rollback()
            .expect("read last rollback")
            .is_none(),
        "failed first flush left an orphaned rollback ledger row"
    );

    rig.disable_all()
}

#[test]
fn partial_multi_batch_rollback_failure_keeps_ledger_consistent() -> SdkResult<()> {
    let world = WorldId::new("overworld")?;
    let mut rig = Rig::boot(
        "batch-partial-veto",
        TestHost::with_capabilities(false),
        vec![WorldSpec::new(world.clone())],
    )?;

    let first = BlockPos::new(2, 64, 2);
    let second = BlockPos::new(18, 64, 2);
    rig.place_block(&world, first)?;
    rig.place_block(&world, second)?;
    rig.flush();
    assert_eq!(rig.block(&world, first).material, stone());
    assert_eq!(rig.block(&world, second).material, stone());

    {
        let handle = rig.service.config_handle();
        let mut config = handle.write().expect("config lock");
        config.rollback_blocks_per_tick = 1;
    }
    rig.host.set_batch_fail_flush_on(Some(2));

    let (result, messages) = rig.dispatch("/co rollback r:#global")?;
    assert!(
        matches!(result, CommandResult::Error(_)),
        "expected rollback error, got {result:?} {messages:?}"
    );
    assert!(
        messages
            .iter()
            .any(|line| line.contains("injected BatchHost flush veto")),
        "{messages:?}"
    );
    let stats = rig.host.batch_stats();
    assert_eq!(stats.flushes, 2, "{stats:?}");
    assert_eq!(rig.block(&world, first).material, MaterialId::AIR);
    assert_eq!(rig.block(&world, second).material, stone());

    let database = rig.service.database().to_path_buf();
    let connection = rusqlite::Connection::open(&database).expect("open database");
    let flag_at = |pos: BlockPos| -> i64 {
        connection
            .query_row(
                "SELECT rolled_back FROM block_logs \
                 WHERE x = ?1 AND y = ?2 AND z = ?3 ORDER BY id DESC LIMIT 1",
                rusqlite::params![pos.x, pos.y, pos.z],
                |row| row.get(0),
            )
            .expect("read block ledger flag")
    };
    assert_eq!(flag_at(first), RollbackState::RolledBack.code());
    assert_eq!(flag_at(second), RollbackState::Live.code());
    drop(connection);

    let info = rig
        .service
        .last_rollback()
        .expect("read last rollback")
        .expect("partial rollback stays undoable");
    assert_eq!(info.rows, 1);

    rig.host.set_batch_fail_flush_on(None);
    rig.run_ok("/co undo");
    assert_eq!(rig.block(&world, first).material, stone());
    assert_eq!(rig.block(&world, second).material, stone());
    assert!(
        rig.service
            .last_rollback()
            .expect("read last rollback")
            .is_none()
    );

    rig.disable_all()
}

#[test]
fn batch_host_none_fallback_still_rolls_back() -> SdkResult<()> {
    let world = WorldId::new("overworld")?;
    let mut rig = Rig::boot(
        "batch-none",
        TestHost::plain(),
        vec![WorldSpec::new(world.clone())],
    )?;
    assert!(ServerContext::batch_host(&mut rig.host).is_none());
    assert!(ServerContext::effect_host(&mut rig.host).is_none());

    let placed = BlockPos::new(10, 64, 10);
    let broken = BlockPos::new(11, 64, 10);
    rig.place_block(&world, placed)?;
    rig.break_block(&world, broken)?;
    rig.flush();

    assert_eq!(rig.block(&world, placed).material, stone());
    assert_eq!(rig.block(&world, broken).material, MaterialId::AIR);

    let messages = rig.run_ok("/co rollback r:#global");
    assert!(
        messages.iter().any(|line| line.contains("Rolled back")),
        "{messages:?}"
    );
    assert_eq!(rig.block(&world, placed).material, MaterialId::AIR);
    assert_eq!(rig.block(&world, broken).material, stone());

    rig.disable_all()
}

#[test]
fn effect_host_adoption_and_none_fallback() -> SdkResult<()> {
    run_effect_case(true)?;
    run_effect_case(false)
}

fn run_effect_case(with_effects: bool) -> SdkResult<()> {
    let label = if with_effects {
        "effect-capable"
    } else {
        "effect-none"
    };
    let world = WorldId::new("overworld")?;
    let host = if with_effects {
        TestHost::with_capabilities(true)
    } else {
        TestHost::plain()
    };
    let mut rig = Rig::boot(label, host, vec![WorldSpec::new(world.clone())])?;
    assert_eq!(
        ServerContext::effect_host(&mut rig.host).is_some(),
        with_effects
    );

    let player = rig.player;
    let pos = BlockPos::new(14, 64, 14);
    rig.place_block(&world, pos)?;
    rig.flush();

    let messages = rig.run_ok("/co inspect");
    assert!(
        messages
            .iter()
            .any(|line| line.contains("Inspector enabled")),
        "{messages:?}"
    );
    let packets = rig.host.take_effect_packets();
    if with_effects {
        assert!(
            packets.iter().any(|packet| matches!(
                packet,
                EffectPacket::Particle { owner, particle, .. }
                    if owner == PLUGIN_NAME && particle.key.key() == "happy_villager"
            )),
            "missing inspect particle packet: {packets:?}"
        );
        assert!(
            packets.iter().any(|packet| matches!(
                packet,
                EffectPacket::Sound { owner, player: target, sound }
                    if owner == PLUGIN_NAME
                        && *target == player
                        && sound.key.key() == "entity.experience_orb.pickup"
            )),
            "missing inspect sound packet: {packets:?}"
        );
    } else {
        assert!(packets.is_empty(), "unexpected effect packets: {packets:?}");
    }

    let mut hit = PlayerInteractEvent {
        player,
        world: world.clone(),
        action: InteractAction::LeftClickBlock,
        hand: EquipmentSlot::Hand,
        clicked_block: Some(pos),
        block_face: Some(BlockFace::North),
        item: None,
        use_interacted_block: EventResult::Default,
        use_item_in_hand: EventResult::Default,
    };
    dispatch_event(&mut rig.host, &mut hit)?;
    let packets = rig.host.take_effect_packets();
    if with_effects {
        assert!(
            packets.iter().any(|packet| matches!(
                packet,
                EffectPacket::Particle { owner, particle, .. }
                    if owner == PLUGIN_NAME && particle.key.key() == "end_rod"
            )),
            "missing inspect-hit particle packet: {packets:?}"
        );
        assert!(
            packets.iter().any(|packet| matches!(
                packet,
                EffectPacket::Sound { owner, player: target, sound }
                    if owner == PLUGIN_NAME
                        && *target == player
                        && sound.key.key() == "block.note_block.pling"
            )),
            "missing inspect-hit sound packet: {packets:?}"
        );
    } else {
        assert!(packets.is_empty(), "unexpected effect packets: {packets:?}");
    }

    let messages = rig.run_ok("/co inspect");
    assert!(
        messages
            .iter()
            .any(|line| line.contains("Inspector disabled")),
        "{messages:?}"
    );
    let _ = rig.host.take_effect_packets();

    let messages = rig.run_ok("/co rollback r:#global");
    assert!(
        messages.iter().any(|line| line.contains("Rolled back")),
        "{messages:?}"
    );
    assert_eq!(rig.block(&world, pos).material, MaterialId::AIR);
    let packets = rig.host.take_effect_packets();
    if with_effects {
        assert!(
            packets.iter().any(|packet| matches!(
                packet,
                EffectPacket::Particle { owner, particle, .. }
                    if owner == PLUGIN_NAME && particle.key.key() == "cloud"
            )),
            "missing rollback particle packet: {packets:?}"
        );
        assert!(
            packets.iter().any(|packet| matches!(
                packet,
                EffectPacket::Sound { owner, player: target, sound }
                    if owner == PLUGIN_NAME
                        && *target == player
                        && sound.key.key() == "entity.experience_orb.pickup"
            )),
            "missing rollback sound packet: {packets:?}"
        );
    } else {
        assert!(packets.is_empty(), "unexpected effect packets: {packets:?}");
    }

    rig.disable_all()
}

#[test]
fn world_uuid_mismatch_rejects_rollback_with_zero_writes() -> SdkResult<()> {
    let world = WorldId::new("minecraft:overworld")?;
    let original = WorldUuid::new(0x1111_2222_3333_4444);
    let replacement = WorldUuid::new(0x9999_aaaa_bbbb_cccc);
    let mut rig = Rig::boot(
        "uuid-mismatch",
        TestHost::with_capabilities(true),
        vec![WorldSpec::with_uuid(world.clone(), original)],
    )?;

    let pos = BlockPos::new(20, 64, 20);
    rig.place_block(&world, pos)?;
    rig.flush();
    assert_eq!(rig.block(&world, pos).material, stone());

    let mut replacement_world = MockWorld::new(world.clone()).with_uuid(replacement);
    replacement_world.load_chunk(pos.chunk_pos());
    rig.host
        .live_mut()
        .server_mut()
        .add_world(replacement_world);
    rig.set_block(&world, pos, stone_state());

    let (result, messages) = rig.dispatch("/co rollback r:#global")?;
    assert!(
        matches!(result, CommandResult::Error(_)),
        "expected WorldUuid mismatch rejection, got {result:?} {messages:?}"
    );
    assert!(
        messages.iter().any(|line| line.contains("UUID changed")),
        "{messages:?}"
    );
    assert_eq!(
        rig.block(&world, pos).material,
        stone(),
        "mismatched-world rollback wrote into the reloaded dimension"
    );
    let stats = rig.host.batch_stats();
    assert_eq!(
        (stats.opens, stats.sets, stats.flushes),
        (0, 0, 0),
        "mismatched rollback reached BatchHost: {stats:?}"
    );
    assert!(
        rig.service
            .last_rollback()
            .expect("read last rollback")
            .is_none(),
        "UUID mismatch left an orphaned rollback ledger row"
    );

    rig.disable_all()
}

#[test]
fn reload_lifecycle_cleans_up_owners_and_world_uuids() -> SdkResult<()> {
    let overworld = WorldId::new("minecraft:overworld")?;
    let nether = WorldId::new("minecraft:the_nether")?;
    let worlds = vec![
        WorldSpec::with_uuid(overworld.clone(), WorldUuid::new(0x1111_2222_3333_4444)),
        WorldSpec::with_uuid(nether.clone(), WorldUuid::new(0x5555_6666_7777_8888)),
    ];
    let mut rig = Rig::boot(
        "reload-lifecycle",
        TestHost::with_capabilities(true),
        worlds,
    )?;
    assert!(ServerContext::batch_host(&mut rig.host).is_some());
    assert!(ServerContext::effect_host(&mut rig.host).is_some());

    let first = BlockPos::new(1, 64, 1);
    rig.place_block(&overworld, first)?;
    rig.place_block(&nether, first)?;
    rig.flush();
    assert_eq!(rig.block(&overworld, first).material, stone());
    assert_eq!(rig.block(&nether, first).material, stone());

    let messages = rig.run_ok("/co rollback r:#global");
    assert!(
        messages.iter().any(|line| line.contains("Rolled back")),
        "{messages:?}"
    );
    assert_eq!(rig.block(&overworld, first).material, MaterialId::AIR);
    assert_eq!(rig.block(&nether, first).material, MaterialId::AIR);

    let messages = rig.run_ok("/co reload");
    assert!(
        messages.iter().any(|line| line.contains("Reloaded")),
        "{messages:?}"
    );

    rig.disable()?;

    rig.re_enable()?;
    let second = BlockPos::new(2, 64, 2);
    rig.place_block(&overworld, second)?;
    rig.place_block(&nether, second)?;
    rig.flush();
    assert_eq!(rig.block(&overworld, second).material, stone());
    assert_eq!(rig.block(&nether, second).material, stone());

    let messages = rig.run_ok("/co rollback r:#global");
    assert!(
        messages.iter().any(|line| line.contains("Rolled back")),
        "{messages:?}"
    );
    assert_eq!(rig.block(&overworld, second).material, MaterialId::AIR);
    assert_eq!(rig.block(&nether, second).material, MaterialId::AIR);

    rig.disable_all()
}
