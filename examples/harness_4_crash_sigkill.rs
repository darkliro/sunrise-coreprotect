#![forbid(unsafe_code)]

use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::{Connection, params};
use sunrise_coreprotect::sdk_plugin::{CoreProtectPlugin, CoreProtectService, PLUGIN_NAME};
use sunrise_coreprotect::{
    Action, BlockRecord, CoreProtectConfig, Filter, LogEvent, Order, Position, PushOutcome,
    unix_now,
};
use sunrise_plugin_sdk::identity::{PlayerId, WorldId};
use sunrise_plugin_sdk::live_host::LiveServerHost;
use sunrise_plugin_sdk::manager::PluginManager;
use sunrise_plugin_sdk::player::MockPlayer;
use sunrise_plugin_sdk::spatial::{ChunkPos, Location};
use sunrise_plugin_sdk::world::MockWorld;

const SEED_ROWS: usize = 2_000;
const SEED_BATCH: usize = 250;
const OLD_ROW_AGE_SECS: i64 = 7_200;
const RECENT_ROW_AGE_SECS: i64 = 1_800;
const PURGE_OLDER_THAN_SECS: i64 = 3_600;
const STALE_JOB_TOTAL_ROWS: i64 = 50_000;
const STALE_JOB_APPLIED_ROWS: i64 = 250;
const MARKER_USER: &str = "RecoveryProbe";
const MARKER_POS: Position = Position::new(42, 64, 42);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new() -> Self {
        let base = Path::new("/srv/build/t3-target/sunrise-pentest");
        std::fs::create_dir_all(base).expect("create stress root");
        let path = base.join(format!("stress-db-h4-{}", std::process::id()));
        if path.exists() {
            let _ = std::fs::remove_dir_all(&path);
        }
        std::fs::create_dir_all(&path).expect("create crash temp dir");
        Self { path }
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn block_event(index: usize, timestamp: i64) -> LogEvent {
    let mut record = BlockRecord::new(
        format!("Worker{}", index % 16),
        "overworld",
        Position::new(
            (index % 128) as i32,
            64 + (index % 8) as i32,
            (index / 128) as i32,
        ),
        if index.is_multiple_of(2) {
            Action::BlockPlace
        } else {
            Action::BlockBreak
        },
    );
    record.timestamp = timestamp;
    record.old_mat = Some("minecraft:air".to_owned());
    record.new_mat = Some("minecraft:stone".to_owned());
    LogEvent::Block(record)
}

fn run_worker(db_dir: &Path) -> ! {
    let plugin_data = db_dir.join(PLUGIN_NAME);
    let mut config = CoreProtectConfig {
        batch_ms: 5,
        batch_events: 64,
        ..Default::default()
    };
    config.storage.duplicate_suppression = false;
    let service = Arc::new(
        CoreProtectService::open(&plugin_data, config).expect("worker open plugin data dir"),
    );

    let now = unix_now();
    for index in 0..SEED_ROWS {
        let age = if index % 4 == 0 {
            OLD_ROW_AGE_SECS
        } else {
            RECENT_ROW_AGE_SECS
        };
        let timestamp = now - age + index as i64;
        assert_eq!(
            service.log(block_event(index, timestamp)),
            PushOutcome::Queued,
            "worker seed event dropped"
        );
        if (index + 1) % SEED_BATCH == 0 {
            service.flush().expect("worker flush seed batch");
        }
    }
    service.flush().expect("worker flush seed");

    {
        let connection = Connection::open(service.database()).expect("worker open aux connection");
        connection
            .busy_timeout(Duration::from_secs(5))
            .expect("worker busy timeout");
        connection
            .execute(
                "INSERT INTO rollback_jobs \
                 (user_id, kind, status, total_rows, applied_rows, created_at, updated_at) \
                 VALUES (NULL, 'rollback', 'running', ?1, ?2, ?3, ?3)",
                params![STALE_JOB_TOTAL_ROWS, STALE_JOB_APPLIED_ROWS, now],
            )
            .expect("worker insert running rollback job");
    }

    let (started_tx, started_rx) = mpsc::channel();
    let ingest_service = Arc::clone(&service);
    let ingest_tx = started_tx.clone();
    thread::spawn(move || {
        let mut sent = false;
        let mut counter = SEED_ROWS;
        loop {
            let timestamp = unix_now();
            for _ in 0..16 {
                let _ = ingest_service.log(block_event(counter, timestamp));
                counter = counter.wrapping_add(1);
            }
            if ingest_service.flush().is_ok() && !sent {
                sent = true;
                let _ = ingest_tx.send(());
            }
            thread::sleep(Duration::from_millis(2));
        }
    });

    let purge_service = Arc::clone(&service);
    thread::spawn(move || {
        let mut sent = false;
        loop {
            if purge_service
                .purge_with_filter(None, None, Some(PURGE_OLDER_THAN_SECS))
                .is_ok()
                && !sent
            {
                sent = true;
                let _ = started_tx.send(());
            }
            thread::sleep(Duration::from_millis(2));
        }
    });

    started_rx.recv().expect("ingest worker started");
    started_rx.recv().expect("purge worker started");
    println!("READY_MID_FLIGHT");
    std::io::stdout().flush().expect("flush worker ready line");
    let _service = service;
    loop {
        thread::park();
    }
}

fn boot_recovered_plugin(db_dir: &Path) -> (LiveServerHost, PluginManager) {
    let mut host = LiveServerHost::new();
    host.server_mut().set_data_dir(db_dir);
    let world = WorldId::new("overworld").expect("overworld id");
    let mut mock_world = MockWorld::new(world.clone());
    for cx in 0..=3 {
        for cz in 0..=3 {
            mock_world.load_chunk(ChunkPos::new(cx, cz));
        }
    }
    host.server_mut().add_world(mock_world);
    let player = PlayerId::new(0x5eed_0000_0000_0001);
    let location = Location::at(world, 8.5, 64.0, 8.5);
    let mut mock_player = MockPlayer::new(player, "Steve", location);
    mock_player.set_op(true);
    host.server_mut().add_player(mock_player);

    let mut manager = PluginManager::new();
    manager
        .register(Box::new(CoreProtectPlugin::new()))
        .expect("register recovered plugin");
    (host, manager)
}

fn count_running_jobs(connection: &Connection) -> i64 {
    connection
        .query_row(
            "SELECT COUNT(*) FROM rollback_jobs WHERE status = 'running'",
            [],
            |row| row.get(0),
        )
        .expect("count running rollback jobs")
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() == 3 && args[1] == "--worker" {
        run_worker(Path::new(&args[2]));
    }

    let dir = TempDir::new();
    let db_path = dir.path.join(PLUGIN_NAME).join("coreprotect.db");

    let mut child = Command::new(std::env::current_exe().expect("current exe"))
        .arg("--worker")
        .arg(&dir.path)
        .stdout(Stdio::piped())
        .spawn()
        .expect("spawn worker");
    let worker_pid = child.id();
    let stdout = child.stdout.take().expect("worker stdout");
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    loop {
        line.clear();
        let read = reader.read_line(&mut line).expect("read worker stdout");
        assert!(read > 0, "worker exited before READY_MID_FLIGHT");
        if line.trim() == "READY_MID_FLIGHT" {
            break;
        }
    }
    child.kill().expect("SIGKILL worker");
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        let status = child.wait().expect("wait worker");
        assert_eq!(status.signal(), Some(9), "worker was not SIGKILLed");
    }
    #[cfg(not(unix))]
    let _ = child.wait().expect("wait worker");
    drop(reader);

    let recovery_started = Instant::now();
    let connection = Connection::open(&db_path).expect("reopen crashed database");
    let integrity: String = connection
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .expect("run integrity_check");
    assert_eq!(integrity, "ok", "integrity_check failed: {integrity}");
    let rows_survived: i64 = connection
        .query_row("SELECT COUNT(*) FROM block_logs", [], |row| row.get(0))
        .expect("count surviving block rows");
    assert!(rows_survived > 0, "no rows survived the crash");
    let stale_running_before = count_running_jobs(&connection);
    assert!(
        stale_running_before >= 1,
        "expected a running rollback_jobs row before plugin boot"
    );
    let stale_lock_pid: i64 = connection
        .query_row("SELECT pid FROM database_lock WHERE id = 1", [], |row| {
            row.get(0)
        })
        .expect("read stale worker lock row");
    assert_eq!(
        stale_lock_pid,
        i64::from(worker_pid),
        "expected dead worker to own the remaining lock row"
    );
    drop(connection);

    let boot_started = Instant::now();
    let (mut host, mut manager) = boot_recovered_plugin(&dir.path);
    let enabled = manager
        .enable_all(&mut host)
        .expect("enable recovered plugin");
    let boot_recovery_ms = boot_started.elapsed().as_secs_f64() * 1_000.0;
    let total_recovery_ms = recovery_started.elapsed().as_secs_f64() * 1_000.0;
    assert_eq!(enabled, vec![PLUGIN_NAME.to_owned()]);

    let service = host
        .services()
        .require::<CoreProtectService>()
        .expect("require recovered service");
    let connection = Connection::open(&db_path).expect("open recovered database");
    let running_after = count_running_jobs(&connection);
    assert_eq!(running_after, 0, "stale running jobs survived recovery");
    let stale_jobs_recovered = stale_running_before - running_after;
    drop(connection);

    let mut fresh = BlockRecord::new(MARKER_USER, "overworld", MARKER_POS, Action::BlockPlace);
    fresh.timestamp = unix_now();
    fresh.old_mat = Some("minecraft:air".to_owned());
    fresh.new_mat = Some("minecraft:stone".to_owned());
    assert_eq!(
        service.log(LogEvent::Block(fresh)),
        PushOutcome::Queued,
        "fresh write dropped on recovered database"
    );
    service.flush().expect("flush fresh write");
    let filter = Filter {
        users: vec![MARKER_USER.to_owned()],
        ..Filter::default()
    };
    let found = service
        .blocks("overworld", filter, Order::NewestFirst, 10, 0)
        .expect("lookup fresh write");
    assert!(
        found
            .iter()
            .any(|row| row.user == MARKER_USER && row.pos == MARKER_POS),
        "fresh write not found after recovery"
    );

    manager
        .disable_all(&mut host)
        .expect("disable recovered plugin");
    assert!(
        host.services().is_empty(),
        "recovered plugin leaked services after disable"
    );
    drop(service);

    let connection = Connection::open(&db_path).expect("open database after disable");
    let final_integrity: String = connection
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .expect("final integrity_check");
    assert_eq!(final_integrity, "ok");
    assert_eq!(
        count_running_jobs(&connection),
        0,
        "running jobs reappeared after disable"
    );
    let marker_rows: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM block_logs b JOIN users u ON u.id = b.user_id \
             WHERE u.name = ?1 AND b.x = ?2 AND b.y = ?3 AND b.z = ?4",
            params![MARKER_USER, MARKER_POS.x, MARKER_POS.y, MARKER_POS.z],
            |row| row.get(0),
        )
        .expect("count fresh marker row after disable");
    assert!(marker_rows >= 1, "fresh write lost after disable");

    println!("rows_survived_crash: {rows_survived}");
    println!("boot_recovery_ms: {boot_recovery_ms:.3}");
    println!("total_recovery_ms: {total_recovery_ms:.3}");
    println!("stale_running_before: {stale_running_before}");
    println!("stale_jobs_recovered: {stale_jobs_recovered}");
    println!("integrity_check: {integrity}");
}
