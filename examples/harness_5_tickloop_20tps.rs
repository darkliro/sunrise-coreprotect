#![forbid(unsafe_code)]

use std::path::{Path, PathBuf};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::{Connection, OptionalExtension};
use sunrise_coreprotect::sdk_plugin::{CoreProtectPlugin, CoreProtectService, PLUGIN_NAME};
use sunrise_coreprotect::{
    Action, BlockRecord, ContainerRecord, EntityRecord, Filter, LogEvent, Order, Position,
    SqliteStore, Timestamp, unix_now,
};
use sunrise_plugin_sdk::actor::{CommandActor, VecMessageSink};
use sunrise_plugin_sdk::entity::EquipmentSlot;
use sunrise_plugin_sdk::event::dispatch_event;
use sunrise_plugin_sdk::events::block::{BlockBreakEvent, BlockPlaceEvent};
use sunrise_plugin_sdk::identity::{PlayerId, PlayerRef, WorldId};
use sunrise_plugin_sdk::item::MaterialId;
use sunrise_plugin_sdk::live_host::LiveServerHost;
use sunrise_plugin_sdk::manager::PluginManager;
use sunrise_plugin_sdk::player::MockPlayer;
use sunrise_plugin_sdk::plugin::CommandResult;
use sunrise_plugin_sdk::prelude::*;
use sunrise_plugin_sdk::spatial::{BlockPos, Location};
use sunrise_plugin_sdk::world::{BlockState, MockWorld};

const TEMP_ROOT: &str = "/srv/build/t3-target/sunrise-pentest";
const SEED_ROWS: usize = 1_000_000;
const SEED_BATCH: usize = 5_000;
const PLAYERS: usize = 1_000;
const WORLDS: [&str; 3] = ["world", "world_nether", "world_the_end"];
const SECONDS_PER_DAY: i64 = 86_400;
const SEED_SPAN_DAYS: i64 = 60;
const SEED_AGE_GUARD_SECS: i64 = 7_200;

const STAFF_QUERY_THREADS: usize = 3;
const STAFF_QUERY_ROUNDS: usize = 20;
const PAGE_OFFSET: u32 = 500;
const PAGE_LIMIT: u32 = 20;

const PURGE_WORLD: &str = "world";
const PURGE_ROWS_EXPECTED: usize = 100_000;

const SMALL_ROLLBACK_BLOCKS: usize = 200;
const LARGE_ROLLBACK_BLOCKS: usize = 3_000;
const ROLLBACK_PER_TICK: u32 = 500;
const ROLLBACK_WORLD: &str = "world";

const TICK_PERIOD: Duration = Duration::from_millis(50);
const EVENTS_PER_TICK: usize = 100;
const SMALL_ROLLBACK_TICK: usize = 1;
const LARGE_ROLLBACK_TICK: usize = 5;
const TICK_LOOP_TIMEOUT: Duration = Duration::from_secs(30);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new() -> Self {
        let name = format!("stress-db-h5-{}", std::process::id());
        let candidates = [
            Path::new(TEMP_ROOT).join(&name),
            std::env::temp_dir().join(&name),
        ];
        let path = candidates
            .into_iter()
            .find_map(|path| {
                let _ = std::fs::remove_dir_all(&path);
                std::fs::create_dir_all(&path).ok().map(|()| path)
            })
            .expect("create stress temp dir");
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
    p95: f64,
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
        p95: percentile(&values, 95.0),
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

fn latest_rollback_job(connection: &Connection) -> Option<(i64, String)> {
    connection
        .query_row(
            "SELECT applied_rows, status FROM rollback_jobs ORDER BY id DESC LIMIT 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .expect("read rollback job progress")
}

fn seed_world(index: usize) -> &'static str {
    WORLDS[index % WORLDS.len()]
}

fn seed_timestamp(index: usize, oldest: Timestamp, newest: Timestamp) -> Timestamp {
    oldest + (index as i64 * (newest - oldest)) / (SEED_ROWS as i64 - 1)
}

fn seed_event(index: usize, oldest: Timestamp, newest: Timestamp) -> LogEvent {
    let player = format!("Player{:04}", index % PLAYERS);
    let world = seed_world(index);
    let pos = Position::new(
        (index % 1_000) as i32,
        64 + (index % 5) as i32,
        ((index / 1_000) % 1_000) as i32,
    );
    let timestamp = seed_timestamp(index, oldest, newest);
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

struct HarnessRig {
    host: LiveServerHost,
    manager: PluginManager,
    service: Arc<CoreProtectService>,
    _dir: TempDir,
    actor: CommandActor,
    small_player: PlayerId,
    large_player: PlayerId,
    event_player: PlayerId,
}

impl HarnessRig {
    fn boot(dir: TempDir, world: WorldId) -> SdkResult<Self> {
        let mut host = LiveServerHost::new();
        host.server_mut().set_data_dir(dir.path());

        for name in WORLDS {
            let world_id = WorldId::new(name)?;
            let mut mock_world = MockWorld::new(world_id);
            for cx in 0..=12 {
                for cz in 0..=6 {
                    mock_world.load_chunk(ChunkPos::new(cx, cz));
                }
            }
            host.server_mut().add_world(mock_world);
        }

        let staff = PlayerId::new(0x5eed_0000_0000_0001);
        let small_player = PlayerId::new(0x5eed_0000_0000_0002);
        let large_player = PlayerId::new(0x5eed_0000_0000_0003);
        let event_player = PlayerId::new(0x5eed_0000_0000_0004);
        let location = Location::at(world.clone(), 8.5, 64.0, 8.5);

        let mut staff_player = MockPlayer::new(staff, "Steve", location.clone());
        staff_player.set_op(true);
        host.server_mut().add_player(staff_player);
        host.server_mut().add_player(MockPlayer::new(
            small_player,
            "SmallFixture",
            location.clone(),
        ));
        host.server_mut().add_player(MockPlayer::new(
            large_player,
            "LargeFixture",
            location.clone(),
        ));
        host.server_mut().add_player(MockPlayer::new(
            event_player,
            "EventPlayer",
            location.clone(),
        ));

        let mut manager = PluginManager::new();
        manager.register(Box::new(CoreProtectPlugin::new()))?;
        let enabled = manager.enable_all(&mut host)?;
        assert_eq!(enabled, vec![PLUGIN_NAME.to_owned()]);
        let service = host.services().require::<CoreProtectService>()?;
        let actor = CommandActor::player(PlayerRef::new(staff, "Steve"), Some(location));
        Ok(Self {
            host,
            manager,
            service,
            _dir: dir,
            actor,
            small_player,
            large_player,
            event_player,
        })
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

    fn tick_rollback(&mut self) {
        self.service.tick_rollback_jobs(&mut self.host);
    }

    fn set_block(&mut self, world: &WorldId, pos: BlockPos, state: BlockState) {
        let wrote = ServerContext::with_world(&mut self.host, world, &mut |live| {
            live.set_block(pos, state.clone())
                .expect("set fixture block");
        });
        assert!(wrote, "world missing: {}", world.key());
    }

    fn count_air(&mut self, world: &WorldId, positions: &[BlockPos]) -> usize {
        let mut count = 0;
        let wrote = ServerContext::with_world(&mut self.host, world, &mut |live| {
            for pos in positions {
                if live.get_block(*pos).material == MaterialId::AIR {
                    count += 1;
                }
            }
        });
        assert!(wrote, "world missing: {}", world.key());
        count
    }

    fn disable_all(&mut self) -> SdkResult<()> {
        self.manager.disable_all(&mut self.host)?;
        Ok(())
    }
}

fn stone() -> MaterialId {
    MaterialId::parse("minecraft:stone").expect("stone material")
}

fn stone_state() -> BlockState {
    BlockState::new(stone())
}

fn place_fixture(rig: &mut HarnessRig, world: &WorldId, player: PlayerId, positions: &[BlockPos]) {
    for pos in positions {
        rig.set_block(world, *pos, stone_state());
        let mut event = BlockPlaceEvent {
            pos: *pos,
            world: world.clone(),
            block: stone_state(),
            replaced_state: BlockState::air(),
            player,
            hand: EquipmentSlot::Hand,
            cancelled: false,
        };
        dispatch_event(&mut rig.host, &mut event).expect("dispatch fixture place event");
    }
    rig.service.flush().expect("flush rollback fixture");
}

fn main() {
    println!("=== Stage 1: Seed 1M-row aged DB on real disk ===");
    let dir = TempDir::new();
    let root_path = dir.path().to_path_buf();
    let plugin_dir = root_path.join(PLUGIN_NAME);
    std::fs::create_dir_all(&plugin_dir).expect("create plugin data dir");
    let db_path = plugin_dir.join("coreprotect.db");

    let seed_now = unix_now();
    let newest = seed_now - SEED_AGE_GUARD_SECS;
    let oldest = newest - SEED_SPAN_DAYS * SECONDS_PER_DAY;
    let purge_last_index = (PURGE_ROWS_EXPECTED - 1) * WORLDS.len();
    let purge_next_index = PURGE_ROWS_EXPECTED * WORLDS.len();
    let purge_cutoff = seed_timestamp(purge_last_index, oldest, newest) + 1;
    assert!(
        purge_cutoff < seed_timestamp(purge_next_index, oldest, newest),
        "purge cutoff is not between the 100,000th and 100,001st seeded world rows"
    );

    let seed_start = Instant::now();
    let mut written = 0usize;
    {
        let mut store = SqliteStore::open(&db_path).expect("open aged database");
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
    println!("db_path: {}", db_path.display());
    println!("rows_seeded: {written}");
    println!("players: {PLAYERS}");
    println!("worlds: {}", WORLDS.join(", "));
    println!("timestamp_span_days: {SEED_SPAN_DAYS}");
    println!("seed_duration_s: {:.3}", seed_duration.as_secs_f64());
    println!("db_size_bytes: {}", file_size(&db_path));
    println!("wal_size_bytes: {}", file_size(&wal_path(&db_path)));

    println!();
    println!("=== Stage 2: Boot plugin and insert rollback fixtures ===");
    let world = WorldId::new(ROLLBACK_WORLD).expect("rollback world id");
    let mut rig = HarnessRig::boot(dir, world.clone()).expect("boot plugin on aged DB");
    assert_eq!(
        rig.service.database(),
        db_path.as_path(),
        "plugin did not open the seeded database"
    );
    {
        let handle = rig.service.config_handle();
        let mut config = handle.write().expect("config lock");
        config.rollback_blocks_per_tick = ROLLBACK_PER_TICK;
    }

    let small_positions: Vec<BlockPos> = (0..SMALL_ROLLBACK_BLOCKS)
        .map(|index| BlockPos::new((index % 200) as i32, 64, 100 + (index / 200) as i32))
        .collect();
    let large_positions: Vec<BlockPos> = (0..LARGE_ROLLBACK_BLOCKS)
        .map(|index| BlockPos::new((index % 200) as i32, 64, (index / 200) as i32))
        .collect();
    let small_player = rig.small_player;
    let large_player = rig.large_player;
    place_fixture(&mut rig, &world, small_player, &small_positions);
    place_fixture(&mut rig, &world, large_player, &large_positions);
    {
        let connection = Connection::open(&db_path).expect("open fixture verification connection");
        let small_rows: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM block_logs WHERE user_id = \
                 (SELECT id FROM users WHERE name = 'SmallFixture')",
                [],
                |row| row.get(0),
            )
            .expect("count small fixture rows");
        let large_rows: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM block_logs WHERE user_id = \
                 (SELECT id FROM users WHERE name = 'LargeFixture')",
                [],
                |row| row.get(0),
            )
            .expect("count large fixture rows");
        assert_eq!(
            small_rows, SMALL_ROLLBACK_BLOCKS as i64,
            "small fixture row count"
        );
        assert_eq!(
            large_rows, LARGE_ROLLBACK_BLOCKS as i64,
            "large fixture row count"
        );
    }
    println!("small_rollback_fixture_rows: {SMALL_ROLLBACK_BLOCKS}");
    println!("large_rollback_fixture_rows: {LARGE_ROLLBACK_BLOCKS}");
    println!("rollback_blocks_per_tick: {ROLLBACK_PER_TICK}");

    println!();
    println!("=== Stage 3: 20 TPS tick loop with concurrent staff queries and purge ===");
    let barrier = Arc::new(Barrier::new(STAFF_QUERY_THREADS + 2));
    let mut query_handles = Vec::with_capacity(STAFF_QUERY_THREADS);
    for thread_id in 0..STAFF_QUERY_THREADS {
        let service = Arc::clone(&rig.service);
        let barrier = Arc::clone(&barrier);
        let since = oldest;
        query_handles.push(thread::spawn(move || -> (Vec<f64>, usize, usize) {
            barrier.wait();
            let mut latencies_ms = Vec::with_capacity(STAFF_QUERY_ROUNDS);
            let mut errors = 0usize;
            let mut busy_errors = 0usize;
            for round in 0..STAFF_QUERY_ROUNDS {
                let world = WORLDS[(thread_id + round) % WORLDS.len()];
                let filter = Filter {
                    since: Some(since),
                    ..Filter::default()
                };
                let started = Instant::now();
                let count_result = service.count(world, filter.clone());
                let page_result = service.blocks(
                    world,
                    filter.clone(),
                    Order::NewestFirst,
                    PAGE_LIMIT,
                    PAGE_OFFSET,
                );
                let counts_result = service.lookup_counts(world, filter);
                latencies_ms.push(started.elapsed().as_secs_f64() * 1_000.0);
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
            (latencies_ms, errors, busy_errors)
        }));
    }

    let purge_service = Arc::clone(&rig.service);
    let purge_barrier = Arc::clone(&barrier);
    let purge_handle = thread::spawn(move || -> (usize, Duration, usize, Option<String>) {
        purge_barrier.wait();
        let now = unix_now();
        let older_than_secs = now.saturating_sub(purge_cutoff);
        let started = Instant::now();
        match purge_service.purge_with_filter(Some(PURGE_WORLD), None, Some(older_than_secs)) {
            Ok(removed) => (removed, started.elapsed(), 0, None),
            Err(error) => {
                let text = error.to_ascii_lowercase();
                let busy = usize::from(text.contains("busy") || text.contains("locked"));
                (0, started.elapsed(), busy, Some(error))
            }
        }
    });

    let job_connection = Connection::open(&db_path).expect("open rollback progress connection");
    job_connection
        .busy_timeout(Duration::from_secs(5))
        .expect("set rollback progress busy timeout");
    let event_worlds: Vec<WorldId> = WORLDS
        .iter()
        .map(|name| WorldId::new(*name).expect("event world id"))
        .collect();

    barrier.wait();

    let deadline = Instant::now() + TICK_LOOP_TIMEOUT;
    let mut tick_index = 0usize;
    let mut mspt_samples_ms = Vec::new();
    let mut events_dispatched = 0usize;
    let mut listener_errors = 0usize;
    let mut small_dispatch_ms: Option<f64> = None;
    let mut large_dispatch_ms: Option<f64> = None;
    let mut small_rollback_dispatched = false;
    let mut large_rollback_completed = false;
    while !(small_rollback_dispatched && large_rollback_completed) {
        if Instant::now() >= deadline {
            break;
        }
        tick_index += 1;
        let tick_start = Instant::now();

        for offset in 0..EVENTS_PER_TICK {
            let event_index = (tick_index - 1) * EVENTS_PER_TICK + offset;
            let event_world = event_worlds[event_index % event_worlds.len()].clone();
            let pos = BlockPos::new(
                (event_index % 200) as i32,
                64 + (event_index % 5) as i32,
                ((event_index / 200) % 16) as i32,
            );
            let outcome = if event_index.is_multiple_of(2) {
                let mut event = BlockPlaceEvent {
                    pos,
                    world: event_world,
                    block: stone_state(),
                    replaced_state: BlockState::air(),
                    player: rig.event_player,
                    hand: EquipmentSlot::Hand,
                    cancelled: false,
                };
                dispatch_event(&mut rig.host, &mut event)
            } else {
                let mut event = BlockBreakEvent {
                    pos,
                    world: event_world,
                    block: stone_state(),
                    player: rig.event_player,
                    drop_items: true,
                    exp_to_drop: 0,
                    cancelled: false,
                };
                dispatch_event(&mut rig.host, &mut event)
            };
            events_dispatched += 1;
            if let Err(error) = outcome {
                listener_errors += 1;
                eprintln!("listener dispatch error: {error}");
            }
        }

        if tick_index == SMALL_ROLLBACK_TICK {
            let started = Instant::now();
            let messages = rig.run_ok("/co rollback u:SmallFixture r:#global");
            small_dispatch_ms = Some(started.elapsed().as_secs_f64() * 1_000.0);
            assert!(
                messages.iter().any(|line| {
                    let lower = line.to_ascii_lowercase();
                    lower.contains("rolled back")
                        || lower.contains("rollback")
                        || lower.contains("rolling back")
                }),
                "{messages:?}"
            );
            small_rollback_dispatched = true;
        }
        if tick_index == LARGE_ROLLBACK_TICK {
            let started = Instant::now();
            let messages = rig.run_ok("/co rollback u:LargeFixture r:#global");
            large_dispatch_ms = Some(started.elapsed().as_secs_f64() * 1_000.0);
            assert!(
                messages.iter().any(|line| {
                    let lower = line.to_ascii_lowercase();
                    lower.contains("rolled back")
                        || lower.contains("rollback")
                        || lower.contains("rolling back")
                }),
                "{messages:?}"
            );
        }

        rig.tick_rollback();
        let tick_elapsed_ms = tick_start.elapsed().as_secs_f64() * 1_000.0;
        mspt_samples_ms.push(tick_elapsed_ms);

        if large_dispatch_ms.is_some()
            && let Some((_, status)) = latest_rollback_job(&job_connection)
        {
            if status == "completed" {
                large_rollback_completed = true;
            } else if matches!(status.as_str(), "failed" | "cancelled") {
                break;
            }
        }

        if !(small_rollback_dispatched && large_rollback_completed) {
            let remaining = TICK_PERIOD.saturating_sub(tick_start.elapsed());
            if !remaining.is_zero() {
                thread::sleep(remaining);
            }
        }
    }
    rig.service.flush().expect("flush tick-loop events");

    let mut query_latencies_ms = Vec::new();
    let mut query_errors = 0usize;
    let mut query_busy_errors = 0usize;
    for handle in query_handles {
        let (latencies, errors, busy) = handle.join().expect("join staff query thread");
        query_latencies_ms.extend(latencies);
        query_errors += errors;
        query_busy_errors += busy;
    }
    let query_stats = stats(query_latencies_ms);

    let (purge_rows, purge_elapsed, purge_busy_errors, purge_error) =
        purge_handle.join().expect("join purge thread");
    let purge_errors = usize::from(purge_error.is_some());
    if let Some(error) = purge_error.as_ref() {
        eprintln!("purge error: {error}");
    }

    let pipeline_stats = rig.service.stats();
    let dropped = pipeline_stats.dropped;
    let failed_batches = pipeline_stats.failed_batches;
    let small_blocks_restored = rig.count_air(&world, &small_positions);
    let large_blocks_restored = rig.count_air(&world, &large_positions);
    let mspt_stats = stats(mspt_samples_ms.clone());

    rig.disable_all().expect("disable plugin");
    let connection = Connection::open(&db_path).expect("open rollback verification connection");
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
    let integrity: String = connection
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .expect("run PRAGMA integrity_check");
    drop(connection);

    let rollback_errors = failed_jobs as usize + cancelled_jobs as usize;
    let total_errors = listener_errors + query_errors + purge_errors + failed_batches as usize;
    let small_dispatch_ms = small_dispatch_ms.expect("small rollback was not dispatched");
    let large_dispatch_ms = large_dispatch_ms.expect("large rollback was not dispatched");

    println!("mspt_p50_ms: {:.3}", mspt_stats.p50);
    println!("mspt_p95_ms: {:.3}", mspt_stats.p95);
    println!("mspt_p99_ms: {:.3}", mspt_stats.p99);
    println!("mspt_max_ms: {:.3}", mspt_stats.max);
    println!("ticks_executed: {tick_index}");
    println!("small_dispatch_latency_ms: {small_dispatch_ms:.3}");
    println!("large_dispatch_latency_ms: {large_dispatch_ms:.3}");
    println!("small_blocks_restored: {small_blocks_restored}");
    println!("large_blocks_restored: {large_blocks_restored}");
    println!("events_dispatched: {events_dispatched}");
    println!("pipeline_pushed: {}", pipeline_stats.pushed);
    println!("pipeline_written: {}", pipeline_stats.written);
    println!("dropped: {dropped}");
    println!("failed_batches: {failed_batches}");
    println!("listener_errors: {listener_errors}");
    println!("staff_query_errors: {query_errors}");
    println!("staff_query_busy_lock_errors: {query_busy_errors}");
    println!("staff_query_latency_p50_ms: {:.3}", query_stats.p50);
    println!("staff_query_latency_p99_ms: {:.3}", query_stats.p99);
    println!("staff_query_latency_max_ms: {:.3}", query_stats.max);
    println!("purge_rows_deleted: {purge_rows}");
    println!("purge_errors: {purge_errors}");
    println!("purge_busy_lock_errors: {purge_busy_errors}");
    println!(
        "purge_duration_ms: {:.3}",
        purge_elapsed.as_secs_f64() * 1_000.0
    );
    println!("errors: {total_errors}");
    println!("rollback_job_status: {}", job.2);
    println!("rollback_errors: {rollback_errors}");
    println!("orphaned_rollback_jobs: {orphaned_jobs}");
    println!("integrity_check: {integrity}");

    assert!(
        small_rollback_dispatched,
        "small rollback was not dispatched"
    );
    assert!(
        large_rollback_completed,
        "large rollback did not reach completed within 30s: {:?}",
        latest_rollback_job(&job_connection)
    );
    assert!(
        small_dispatch_ms < 50.0,
        "small rollback command dispatch latency {small_dispatch_ms:.3}ms exceeded 50ms SLO"
    );
    assert!(
        large_dispatch_ms < 50.0,
        "large rollback command dispatch latency {large_dispatch_ms:.3}ms exceeded 50ms SLO"
    );
    assert!(!mspt_samples_ms.is_empty(), "no tick MSPT samples recorded");
    assert!(
        mspt_stats.p99 < 50.0,
        "tick MSPT p99 {:.3}ms exceeded 50ms 20 TPS SLO",
        mspt_stats.p99
    );
    assert!(
        mspt_stats.max < 50.0,
        "tick MSPT max {:.3}ms exceeded 50ms 20 TPS SLO",
        mspt_stats.max
    );
    assert_eq!(
        small_blocks_restored, SMALL_ROLLBACK_BLOCKS,
        "small rollback blocks restored"
    );
    assert_eq!(
        large_blocks_restored, LARGE_ROLLBACK_BLOCKS,
        "large rollback blocks restored"
    );
    assert_eq!(listener_errors, 0, "listener dispatch errors");
    assert_eq!(dropped, 0, "pipeline dropped events");
    assert_eq!(failed_batches, 0, "pipeline failed batches");
    assert_eq!(query_errors, 0, "staff query errors");
    assert_eq!(purge_errors, 0, "purge errors");
    assert_eq!(purge_rows, PURGE_ROWS_EXPECTED, "purge rows deleted");
    assert_eq!(
        job,
        (
            LARGE_ROLLBACK_BLOCKS as i64,
            LARGE_ROLLBACK_BLOCKS as i64,
            "completed".to_owned()
        ),
        "large rollback job final state"
    );
    assert_eq!(rollback_errors, 0, "rollback job failures");
    assert_eq!(orphaned_jobs, 0, "orphaned rollback jobs");
    assert_eq!(integrity, "ok", "PRAGMA integrity_check");

    drop(rig);
    assert!(!root_path.exists(), "temp DB directory was not cleaned up");
    println!("temp_db_cleanup: ok");
}
