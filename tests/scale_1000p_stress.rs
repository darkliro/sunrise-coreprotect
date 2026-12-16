//! High-scale stress coverage: 1,000-player ingestion, large filtered purge and multi-tick rollback.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::Connection;
use sunrise_coreprotect::sdk_plugin::{CoreProtectPlugin, CoreProtectService, PLUGIN_NAME};
use sunrise_coreprotect::{
    Action, BlockRecord, Filter, LogEvent, Position, PushOutcome, Timestamp, unix_now,
};
use sunrise_plugin_sdk::actor::{CommandActor, VecMessageSink};
use sunrise_plugin_sdk::identity::{PlayerId, PlayerRef, WorldId};
use sunrise_plugin_sdk::item::MaterialId;
use sunrise_plugin_sdk::live_host::LiveServerHost;
use sunrise_plugin_sdk::manager::PluginManager;
use sunrise_plugin_sdk::player::MockPlayer;
use sunrise_plugin_sdk::plugin::CommandResult;
use sunrise_plugin_sdk::prelude::*;
use sunrise_plugin_sdk::spatial::{BlockPos, Location};
use sunrise_plugin_sdk::world::{BlockState, MockWorld};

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
            "sunrise-coreprotect-scale-{label}-{}-{nanos}",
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

struct Rig {
    host: LiveServerHost,
    manager: PluginManager,
    service: Arc<CoreProtectService>,
    _data_dir: TempDir,
    actor: CommandActor,
    tick_now: u64,
}

impl Rig {
    fn boot(label: &str, world: WorldId) -> SdkResult<Self> {
        let data_dir = TempDir::new(label);
        let mut host = LiveServerHost::new();
        host.server_mut().set_data_dir(data_dir.path());

        let mut mock_world = MockWorld::new(world.clone());
        for cx in -1..=2 {
            for cz in -1..=2 {
                mock_world.load_chunk(ChunkPos::new(cx, cz));
            }
        }
        host.server_mut().add_world(mock_world);

        let player = PlayerId::new(0x5eed_0000_0000_0001);
        let location = Location::at(world, 8.5, 64.0, 8.5);
        let mut mock_player = MockPlayer::new(player, "Steve", location.clone());
        mock_player.set_op(true);
        host.server_mut().add_player(mock_player);

        let mut manager = PluginManager::new();
        manager.register(Box::new(CoreProtectPlugin::new()))?;
        let enabled = manager.enable_all(&mut host)?;
        assert_eq!(enabled, vec![PLUGIN_NAME.to_owned()]);
        let service = host.services().require::<CoreProtectService>()?;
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

    fn tick(&mut self) {
        self.tick_now += 1;
        self.host.advance_folia(1);
        let now = self.tick_now;
        self.host.tick_scheduler(now);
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

    fn disable_all(&mut self) -> SdkResult<()> {
        self.manager.disable_all(&mut self.host)?;
        Ok(())
    }
}

fn stone() -> MaterialId {
    MaterialId::parse("minecraft:stone").expect("stone material")
}

fn log_block(
    rig: &Rig,
    user: &str,
    world: &str,
    pos: Position,
    old_mat: Option<&str>,
    new_mat: Option<&str>,
    timestamp: Timestamp,
) {
    let mut record = BlockRecord::new(user, world, pos, Action::BlockPlace);
    record.timestamp = timestamp;
    record.old_mat = old_mat.map(str::to_owned);
    record.new_mat = new_mat.map(str::to_owned);
    assert_eq!(
        rig.service.log(LogEvent::Block(record)),
        PushOutcome::Queued,
        "pipeline queue rejected a stress event"
    );
}

fn rolled_back_count(rig: &mut Rig, world: &WorldId, positions: &[BlockPos]) -> usize {
    positions
        .iter()
        .filter(|pos| rig.block(world, **pos).material == MaterialId::AIR)
        .count()
}

#[test]
fn burst_1000_players_ingestion_and_sql_count() -> SdkResult<()> {
    const PLAYERS: usize = 1_000;
    const EVENTS_PER_PLAYER: usize = 12;
    const TOTAL: usize = PLAYERS * EVENTS_PER_PLAYER;
    const WORLD: &str = "overworld";

    let world = WorldId::new(WORLD)?;
    let mut rig = Rig::boot("burst-1000p", world.clone())?;
    let base = unix_now().saturating_sub(3_600);

    for player in 0..PLAYERS {
        let name = format!("StressPlayer{player:04}");
        for event in 0..EVENTS_PER_PLAYER {
            let index = player * EVENTS_PER_PLAYER + event;
            let pos = Position::new((index % 100) as i32, 64, ((index / 100) % 100) as i32);
            log_block(
                &rig,
                &name,
                WORLD,
                pos,
                Some("minecraft:air"),
                Some("minecraft:stone"),
                base + (index as Timestamp / 100),
            );
        }
    }
    rig.service.flush().expect("flush burst events");

    let database = rig.service.database().to_path_buf();
    let connection = Connection::open(&database).expect("open database read connection");
    let users: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM users WHERE name LIKE 'StressPlayer%'",
            [],
            |row| row.get(0),
        )
        .expect("count stress users");
    let blocks: i64 = connection
        .query_row("SELECT COUNT(*) FROM block_logs", [], |row| row.get(0))
        .expect("count stress block rows");
    drop(connection);
    assert_eq!(users, PLAYERS as i64);
    assert_eq!(blocks, TOTAL as i64);

    let filter = Filter {
        global: true,
        ..Filter::default()
    };
    let counts = rig
        .service
        .lookup_counts(WORLD, filter)
        .expect("lookup counts");
    assert_eq!(counts.blocks, TOTAL as i64);
    assert_eq!(counts.containers, 0);
    assert_eq!(counts.entities, 0);
    assert_eq!(counts.items, 0);
    assert_eq!(counts.messages, 0);
    assert_eq!(counts.sessions, 0);
    assert_eq!(counts.usernames, 0);
    assert_eq!(counts.total(), TOTAL as i64);

    let count_messages = rig.run_ok("/co l r:#global #count");
    assert!(
        count_messages
            .iter()
            .any(|line| line.contains(&format!("{TOTAL} block rows matched."))),
        "{count_messages:?}"
    );

    let page_messages = rig.run_ok("/co l r:#global page:50");
    assert!(
        page_messages.iter().any(|line| line.contains("Page 50/")),
        "{page_messages:?}"
    );
    assert!(
        page_messages
            .iter()
            .any(|line| line.contains(&format!("total {TOTAL}"))),
        "{page_messages:?}"
    );
    assert_eq!(
        page_messages
            .iter()
            .filter(|line| line.starts_with('['))
            .count(),
        5,
        "{page_messages:?}"
    );

    let remembered = rig.run_ok("/co page 50");
    assert!(
        remembered.iter().any(|line| line.contains("Page 50/")),
        "{remembered:?}"
    );
    assert_eq!(
        remembered
            .iter()
            .filter(|line| line.starts_with('['))
            .count(),
        5,
        "{remembered:?}"
    );

    rig.disable_all()?;
    Ok(())
}

#[test]
fn chunked_purge_deletes_across_multiple_batches_cleanly() -> SdkResult<()> {
    const MATCHING: usize = 6_500;
    const NON_MATCHING_EACH: usize = 100;
    const OLD: Timestamp = 1_000;

    let world = WorldId::new("overworld")?;
    let mut rig = Rig::boot("chunked-purge", world.clone())?;

    for index in 0..MATCHING {
        log_block(
            &rig,
            "PurgeMe",
            "overworld",
            Position::new((index % 100) as i32, 64, (index / 100) as i32),
            Some("minecraft:air"),
            Some("minecraft:stone"),
            OLD,
        );
    }
    for index in 0..NON_MATCHING_EACH {
        let pos = Position::new(index as i32, 65, 0);
        log_block(
            &rig,
            "OtherUser",
            "overworld",
            pos,
            Some("minecraft:air"),
            Some("minecraft:stone"),
            OLD,
        );
        log_block(
            &rig,
            "PurgeMe",
            "overworld",
            pos,
            Some("minecraft:air"),
            Some("minecraft:stone"),
            unix_now(),
        );
        log_block(
            &rig,
            "PurgeMe",
            "nether",
            pos,
            Some("minecraft:air"),
            Some("minecraft:stone"),
            OLD,
        );
    }
    rig.service.flush().expect("flush purge fixture");

    let removed = rig
        .service
        .purge_with_filter(Some("overworld"), Some("PurgeMe"), Some(3_600))
        .expect("purge matching old rows");
    assert_eq!(removed, MATCHING);

    let purgeme = Filter {
        users: vec!["PurgeMe".to_owned()],
        ..Filter::default()
    };
    let other = Filter {
        users: vec!["OtherUser".to_owned()],
        ..Filter::default()
    };
    assert_eq!(
        rig.service
            .count("overworld", purgeme.clone())
            .expect("count recent matching rows"),
        NON_MATCHING_EACH as i64
    );
    assert_eq!(
        rig.service
            .count("overworld", other)
            .expect("count other-user rows"),
        NON_MATCHING_EACH as i64
    );
    assert_eq!(
        rig.service
            .count("nether", purgeme)
            .expect("count other-world rows"),
        NON_MATCHING_EACH as i64
    );

    let database = rig.service.database().to_path_buf();
    let connection = Connection::open(&database).expect("open database read connection");
    let remaining: i64 = connection
        .query_row("SELECT COUNT(*) FROM block_logs", [], |row| row.get(0))
        .expect("count remaining block rows");
    drop(connection);
    assert_eq!(remaining, (NON_MATCHING_EACH * 3) as i64);

    rig.disable_all()?;
    Ok(())
}

#[test]
fn multi_tick_rollback_under_load_stays_bounded() -> SdkResult<()> {
    const TOTAL: usize = 500;
    const PER_TICK: usize = 100;

    let world = WorldId::new("overworld")?;
    let mut rig = Rig::boot("multi-tick-load", world.clone())?;
    {
        let handle = rig.service.config_handle();
        let mut config = handle.write().expect("config lock");
        config.rollback_blocks_per_tick = PER_TICK as u32;
    }

    let positions: Vec<BlockPos> = (0..TOTAL)
        .map(|index| BlockPos::new((index % 25) as i32, 64, (index / 25) as i32))
        .collect();
    let base = unix_now().saturating_sub(3_600);
    for (index, pos) in positions.iter().enumerate() {
        rig.set_block(&world, *pos, BlockState::new(stone()));
        log_block(
            &rig,
            "Steve",
            world.key(),
            Position::new(pos.x, pos.y, pos.z),
            Some("minecraft:air"),
            Some("minecraft:stone"),
            base + index as Timestamp,
        );
    }
    rig.service.flush().expect("flush rollback fixture");
    assert_eq!(rolled_back_count(&mut rig, &world, &positions), 0);

    let messages = rig.run_ok("/co rollback r:#global");
    assert!(
        messages.iter().any(|line| line.contains("Rolled back")),
        "{messages:?}"
    );

    let mut previous = rolled_back_count(&mut rig, &world, &positions);
    assert!(
        previous <= PER_TICK,
        "initial rollback applied {previous} > {PER_TICK}"
    );
    for tick in 1..=5 {
        rig.tick();
        let current = rolled_back_count(&mut rig, &world, &positions);
        assert!(
            current >= previous,
            "tick {tick} moved rollback progress backwards: {previous} -> {current}"
        );
        assert!(
            current - previous <= PER_TICK,
            "tick {tick} applied {} > {PER_TICK}",
            current - previous
        );
        previous = current;
    }
    assert_eq!(previous, TOTAL, "rollback did not finish in five ticks");

    let database = rig.service.database().to_path_buf();
    let connection = Connection::open(&database).expect("open database read connection");
    let job: (i64, i64, String) = connection
        .query_row(
            "SELECT total_rows, applied_rows, status FROM rollback_jobs \
             ORDER BY id DESC LIMIT 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .expect("read rollback job");
    assert_eq!(job, (TOTAL as i64, TOTAL as i64, "completed".to_owned()));
    let orphaned: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM rollback_jobs \
             WHERE status NOT IN ('completed', 'cancelled', 'failed')",
            [],
            |row| row.get(0),
        )
        .expect("count orphaned rollback jobs");
    drop(connection);
    assert_eq!(orphaned, 0, "orphaned rollback job rows remain");

    rig.disable_all()?;
    Ok(())
}
