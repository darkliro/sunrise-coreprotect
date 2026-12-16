#![forbid(unsafe_code)]

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Barrier, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::Connection;
use sunrise_coreprotect::{
    Action, BlockRecord, CoreProtectConfig, CoreProtectService, LogEvent, Position, PushOutcome,
    SqliteStore, Timestamp, unix_now,
};

const STRESS_ROOT: &str = "/srv/build/t3-target/sunrise-pentest";
const RAMP_RATES: [usize; 4] = [5_000, 15_000, 30_000, 50_000];
const RAMP_SECONDS: usize = 2;

const SEED_ROWS: usize = 200_000;
const SEED_BATCH: usize = 5_000;
const PURGE_ROWS: usize = 100_000;
const CONCURRENT_WRITES: usize = 20_000;
const READER_HOLD: Duration = Duration::from_secs(1);
const WAL_BOUND_BYTES: u64 = 64 * 1024 * 1024;
const PURGE_WORLD: &str = "purge_world";
const KEEP_WORLD: &str = "keep_world";

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new() -> Self {
        let path = Path::new(STRESS_ROOT).join(format!("stress-db-h2-{}", std::process::id()));
        if path.exists() {
            let _ = fs::remove_dir_all(&path);
        }
        fs::create_dir_all(&path).expect("create stress temp dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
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
    fs::metadata(path).map(|meta| meta.len()).unwrap_or(0)
}

fn wal_path(db: &Path) -> PathBuf {
    let mut name = db.as_os_str().to_os_string();
    name.push("-wal");
    PathBuf::from(name)
}

fn ramp_event(sequence: usize, timestamp: Timestamp) -> LogEvent {
    let player = format!("RampPlayer{:03}", sequence % 128);
    let world = if sequence.is_multiple_of(5) {
        "world_nether"
    } else {
        "world"
    };
    let pos = Position::new(
        (sequence % 10_000) as i32,
        64 + (sequence % 5) as i32,
        (sequence / 10_000) as i32,
    );
    let place = sequence.is_multiple_of(2);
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

fn seed_event(index: usize, timestamp: Timestamp) -> LogEvent {
    let player = format!("SeedPlayer{:03}", index % 256);
    let world = if index < PURGE_ROWS {
        PURGE_WORLD
    } else {
        KEEP_WORLD
    };
    let pos = Position::new(
        (index % 10_000) as i32,
        64 + (index % 8) as i32,
        (index / 10_000) as i32,
    );
    let place = index.is_multiple_of(2);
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

fn concurrent_event(index: usize, timestamp: Timestamp) -> LogEvent {
    let player = format!("LivePlayer{:03}", index % 64);
    let pos = Position::new(
        (index % 5_000) as i32,
        70 + (index % 6) as i32,
        50 + (index / 5_000) as i32,
    );
    let mut record = BlockRecord::new(player, KEEP_WORLD, pos, Action::BlockPlace);
    record.timestamp = timestamp;
    record.old_mat = Some("minecraft:air".to_owned());
    record.new_mat = Some("minecraft:emerald_block".to_owned());
    LogEvent::Block(record)
}

struct RampReport {
    rate: usize,
    attempted: usize,
    queued: usize,
    dropped: usize,
    closed: usize,
    written_delta: u64,
    dropped_delta: u64,
    failed_batches_delta: u64,
    producer_elapsed: Duration,
    total_elapsed: Duration,
    drain_throughput: f64,
    enqueue: Stats,
}

fn run_ramp(service: &CoreProtectService, rate: usize, sequence_base: usize) -> RampReport {
    let attempted = rate * RAMP_SECONDS;
    let before = service.stats();
    let timestamp = unix_now();
    let start = Instant::now();
    let mut latencies_us = Vec::with_capacity(attempted);
    let mut queued = 0usize;
    let mut dropped = 0usize;
    let mut closed = 0usize;

    for index in 0..attempted {
        let target = start + Duration::from_nanos((index as u64) * 1_000_000_000 / rate as u64);
        let now = Instant::now();
        if now < target {
            thread::sleep(target - now);
        }
        let event = ramp_event(sequence_base + index, timestamp);
        let enqueue_start = Instant::now();
        let outcome = service.log(event);
        latencies_us.push(enqueue_start.elapsed().as_nanos() as f64 / 1_000.0);
        match outcome {
            PushOutcome::Queued => queued += 1,
            PushOutcome::Dropped => dropped += 1,
            PushOutcome::Closed => closed += 1,
        }
    }
    let producer_elapsed = start.elapsed();
    service.flush().expect("flush ramp events");
    let total_elapsed = start.elapsed();
    let after = service.stats();
    let written_delta = after.written - before.written;
    let dropped_delta = after.dropped - before.dropped;
    let failed_batches_delta = after.failed_batches - before.failed_batches;
    let drain_throughput = written_delta as f64 / total_elapsed.as_secs_f64();

    RampReport {
        rate,
        attempted,
        queued,
        dropped,
        closed,
        written_delta,
        dropped_delta,
        failed_batches_delta,
        producer_elapsed,
        total_elapsed,
        drain_throughput,
        enqueue: stats(latencies_us),
    }
}

fn stage_ramps(dir: &TempDir) {
    println!("=== Stage 1: Ramp & True Drain Throughput ===");
    let ramp_dir = dir.path().join("ramps");
    fs::create_dir_all(&ramp_dir).expect("create ramp data dir");
    let service = CoreProtectService::open(&ramp_dir, CoreProtectConfig::default())
        .expect("open ramp service");
    let mut sequence_base = 0usize;
    let mut reports = Vec::with_capacity(RAMP_RATES.len());

    for rate in RAMP_RATES {
        let report = run_ramp(&service, rate, sequence_base);
        sequence_base += report.attempted;
        println!("ramp_rate_events_per_sec: {}", report.rate);
        println!("ramp_attempted_events: {}", report.attempted);
        println!("ramp_queued_events: {}", report.queued);
        println!("ramp_queue_dropped: {}", report.dropped);
        println!("ramp_queue_dropped_delta: {}", report.dropped_delta);
        println!("ramp_closed: {}", report.closed);
        println!("ramp_written: {}", report.written_delta);
        println!("ramp_failed_batches: {}", report.failed_batches_delta);
        println!(
            "ramp_producer_duration_s: {:.3}",
            report.producer_elapsed.as_secs_f64()
        );
        println!(
            "ramp_end_to_end_drain_duration_s: {:.3}",
            report.total_elapsed.as_secs_f64()
        );
        println!(
            "ramp_true_drain_throughput_events_per_sec: {:.1}",
            report.drain_throughput
        );
        println!("ramp_enqueue_latency_p50_us: {:.3}", report.enqueue.p50);
        println!("ramp_enqueue_latency_p99_us: {:.3}", report.enqueue.p99);
        println!("ramp_enqueue_latency_max_us: {:.3}", report.enqueue.max);
        reports.push(report);
    }

    for report in &reports {
        assert_eq!(
            report.closed, 0,
            "pipeline closed during rate {}",
            report.rate
        );
        assert_eq!(
            report.failed_batches_delta, 0,
            "failed batches during rate {}",
            report.rate
        );
        assert_eq!(
            report.written_delta, report.queued as u64,
            "written == queued after flush at rate {}",
            report.rate
        );
        if report.rate == 5_000 {
            assert_eq!(report.dropped, 0, "no drops at 5_000 events/sec");
        }
    }

    service.shutdown();
    drop(service);
}

fn stage_wal_checkpoint_starvation(dir: &TempDir) {
    println!();
    println!("=== Stage 2: Long-Lived Reader WAL Checkpoint Starvation ===");
    let wal_dir = dir.path().join("wal-reader");
    fs::create_dir_all(&wal_dir).expect("create wal-reader data dir");
    let db_path = wal_dir.join("coreprotect.db");
    let seed_start_ts = unix_now() - 7_200;
    {
        let mut store = SqliteStore::open(&db_path).expect("open seed store");
        for batch_start in (0..SEED_ROWS).step_by(SEED_BATCH) {
            let batch_end = (batch_start + SEED_BATCH).min(SEED_ROWS);
            let events: Vec<LogEvent> = (batch_start..batch_end)
                .map(|index| seed_event(index, seed_start_ts + index as Timestamp))
                .collect();
            let written = store.insert_batch(&events).expect("seed batch");
            assert_eq!(written, events.len(), "seed batch written");
        }
        store.checkpoint().expect("checkpoint seeded database");
    }

    let service = Arc::new(
        CoreProtectService::open(&wal_dir, CoreProtectConfig::default())
            .expect("open wal-reader service"),
    );
    let database = service.database().to_path_buf();
    let wal_file = wal_path(&database);
    let baseline_wal = file_size(&wal_file);
    let stats_before = service.stats();

    let (ready_tx, ready_rx) = mpsc::channel();
    let reader_database = database.clone();
    let reader_handle = thread::spawn(move || -> Result<i64, String> {
        let conn = Connection::open(&reader_database).map_err(|error| error.to_string())?;
        conn.busy_timeout(Duration::from_secs(5))
            .map_err(|error| error.to_string())?;
        conn.execute_batch("BEGIN DEFERRED")
            .map_err(|error| error.to_string())?;
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM block_logs", [], |row| row.get(0))
            .map_err(|error| error.to_string())?;
        ready_tx.send(()).map_err(|error| error.to_string())?;
        thread::sleep(READER_HOLD);
        conn.execute_batch("COMMIT")
            .map_err(|error| error.to_string())?;
        Ok(count)
    });
    ready_rx.recv().expect("reader acquired snapshot");

    let barrier = Arc::new(Barrier::new(2));
    let purge_service = Arc::clone(&service);
    let purge_barrier = Arc::clone(&barrier);
    let purge_handle = thread::spawn(move || {
        purge_barrier.wait();
        let started = Instant::now();
        let result = purge_service.purge_with_filter(Some(PURGE_WORLD), None, None);
        (result, started.elapsed())
    });

    let write_started = Instant::now();
    barrier.wait();
    let write_timestamp = unix_now();
    let mut max_wal_bytes = baseline_wal;
    let mut write_queued = 0usize;
    let mut write_dropped = 0usize;
    let mut write_closed = 0usize;
    for index in 0..CONCURRENT_WRITES {
        let target = write_started
            + Duration::from_nanos((index as u64) * 1_000_000_000 / CONCURRENT_WRITES as u64);
        let now = Instant::now();
        if now < target {
            thread::sleep(target - now);
        }
        let outcome = service.log(concurrent_event(index, write_timestamp));
        match outcome {
            PushOutcome::Queued => write_queued += 1,
            PushOutcome::Dropped => write_dropped += 1,
            PushOutcome::Closed => write_closed += 1,
        }
        if index.is_multiple_of(25) {
            max_wal_bytes = max_wal_bytes.max(file_size(&wal_file));
        }
    }
    max_wal_bytes = max_wal_bytes.max(file_size(&wal_file));
    let flush_result = service.flush();
    max_wal_bytes = max_wal_bytes.max(file_size(&wal_file));

    let (purge_result, purge_elapsed) = purge_handle.join().expect("join purge thread");
    max_wal_bytes = max_wal_bytes.max(file_size(&wal_file));
    let reader_result = reader_handle.join().expect("join reader thread");
    let stats_after = service.stats();
    let written_delta = stats_after.written - stats_before.written;

    let mut lock_busy_errors = 0usize;
    let mut purge_error: Option<String> = None;
    let mut purge_removed = 0usize;
    match purge_result {
        Ok(removed) => purge_removed = removed,
        Err(error) => {
            let text = error.to_ascii_lowercase();
            if text.contains("busy") || text.contains("locked") {
                lock_busy_errors += 1;
            }
            purge_error = Some(error);
        }
    }
    if let Err(error) = flush_result {
        let text = error.to_ascii_lowercase();
        if text.contains("busy") || text.contains("locked") {
            lock_busy_errors += 1;
        }
        purge_error.get_or_insert(error);
    }
    let reader_count = match reader_result {
        Ok(count) => count,
        Err(error) => {
            let text = error.to_ascii_lowercase();
            if text.contains("busy") || text.contains("locked") {
                lock_busy_errors += 1;
            }
            purge_error.get_or_insert(error);
            0
        }
    };
    let failed_batches = stats_after.failed_batches - stats_before.failed_batches;
    if failed_batches > 0
        && let Some(error) = stats_after.last_error.as_deref()
    {
        let text = error.to_ascii_lowercase();
        if text.contains("busy") || text.contains("locked") {
            lock_busy_errors += 1;
        }
    }

    let conn = Connection::open(&database).expect("open checkpoint connection");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("set checkpoint busy timeout");
    let (checkpoint_busy, log_frames, checkpointed_frames): (i64, i64, i64) = conn
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .expect("run wal checkpoint");
    if checkpoint_busy != 0 {
        lock_busy_errors += 1;
    }
    let wal_after_checkpoint = file_size(&wal_file);
    let integrity: String = conn
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .expect("run integrity_check");
    drop(conn);

    println!("seed_rows: {SEED_ROWS}");
    println!("purge_target_rows: {PURGE_ROWS}");
    println!("purge_rows_deleted: {purge_removed}");
    println!(
        "purge_duration_ms: {:.3}",
        purge_elapsed.as_secs_f64() * 1_000.0
    );
    println!("concurrent_writes_attempted: {CONCURRENT_WRITES}");
    println!("concurrent_writes_queued: {write_queued}");
    println!("concurrent_writes_written: {written_delta}");
    println!("concurrent_writes_dropped: {write_dropped}");
    println!("concurrent_writes_closed: {write_closed}");
    println!("reader_snapshot_rows: {reader_count}");
    println!("reader_hold_ms: {}", READER_HOLD.as_millis());
    println!("wal_baseline_bytes: {baseline_wal}");
    println!("wal_max_during_test_bytes: {max_wal_bytes}");
    println!("wal_after_checkpoint_bytes: {wal_after_checkpoint}");
    println!("checkpoint_busy: {checkpoint_busy}");
    println!("checkpoint_log_frames: {log_frames}");
    println!("checkpointed_frames: {checkpointed_frames}");
    println!("failed_batches: {failed_batches}");
    println!("last_error: {:?}", stats_after.last_error);
    println!("lock_busy_errors: {lock_busy_errors}");
    println!("integrity_check: {integrity}");
    if let Some(error) = purge_error.as_ref() {
        println!("stage_error: {error}");
    }

    assert!(purge_error.is_none(), "stage error: {purge_error:?}");
    assert_eq!(purge_removed, PURGE_ROWS, "purge rows deleted");
    assert_eq!(reader_count, SEED_ROWS as i64, "reader snapshot count");
    assert_eq!(write_dropped, 0, "concurrent writes dropped");
    assert_eq!(write_closed, 0, "pipeline closed during concurrent writes");
    assert_eq!(
        written_delta, CONCURRENT_WRITES as u64,
        "all concurrent writes persisted"
    );
    assert_eq!(failed_batches, 0, "pipeline failed batches");
    assert_eq!(lock_busy_errors, 0, "SQLITE_BUSY/lock errors");
    assert!(
        max_wal_bytes <= WAL_BOUND_BYTES,
        "WAL grew to {max_wal_bytes} bytes (bound {WAL_BOUND_BYTES})"
    );
    assert_eq!(wal_after_checkpoint, 0, "WAL truncated after checkpoint");
    assert_eq!(integrity, "ok", "PRAGMA integrity_check");

    service.shutdown();
    drop(service);
}

fn main() {
    let dir = TempDir::new();
    stage_ramps(&dir);
    stage_wal_checkpoint_starvation(&dir);
}
