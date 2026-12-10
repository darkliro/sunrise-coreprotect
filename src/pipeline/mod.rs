//! The one background thread: the tick loop pushes events and polls query answers, the worker
//! drains the bounded queue, buffers, and commits batches.
//!
//! `log` never waits: the queue is bounded and a full queue drops the event and counts it instead
//! of stalling the server. Every query is a command with its own reply channel, so the game can
//! post a lookup and read it on a later tick.

mod commands;
mod worker;

use std::error::Error;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use commands::Command;
use worker::worker_loop;

use super::query::{Filter, Order};
use super::store::{
    BlockRow, ContainerRow, EntityRow, ItemRow, MessageRow, RollbackInfo, RollbackRows,
    RollbackState, SessionRow, SqliteStore, StoreError, UsernameRow,
};
use super::types::{LogEvent, Position, RecordId, Table};

/// A result the worker computes and sends back.
pub type StoreResult<T> = Result<T, StoreError>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PipelineConfig {
    /// The bounded queue capacity. A full queue drops and counts events.
    pub queue_capacity: usize,
    /// How long an event may sit in the buffer before the worker commits it.
    pub batch_interval: Duration,
    /// The buffer size that commits immediately.
    pub batch_events: usize,
    /// How long `flush` waits for the worker.
    pub flush_timeout: Duration,
    /// Collapse identical consecutive block rows (default `true`).
    pub duplicate_suppression: bool,
}

impl Default for PipelineConfig {
    fn default() -> Self {
        Self {
            queue_capacity: 16_384,
            batch_interval: Duration::from_millis(500),
            batch_events: 1_000,
            flush_timeout: Duration::from_secs(5),
            duplicate_suppression: true,
        }
    }
}

/// What `log` did with one event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PushOutcome {
    Queued,
    /// The queue was full; the event was dropped and counted, and the server kept ticking.
    Dropped,
    /// The worker is gone.
    Closed,
}

/// The worker's counters, readable from the tick thread.
#[derive(Debug, Default)]
pub struct PipelineStats {
    pushed: AtomicU64,
    written: AtomicU64,
    dropped: AtomicU64,
    failed_batches: AtomicU64,
    /// Events dropped because the buffer kept after a failed flush passed its retention cap.
    overflowed: AtomicU64,
    /// Block rows folded into the identical row before them.
    suppressed: AtomicU64,
    /// Set by [`LogPipeline::pause`]: the worker drops `Insert` commands instead of buffering.
    paused: AtomicBool,
    /// The text of the most recent failed flush, until a flush succeeds.
    last_error: Mutex<Option<String>>,
}

impl PipelineStats {
    pub fn snapshot(&self) -> PipelineSnapshot {
        PipelineSnapshot {
            pushed: self.pushed.load(AtomicOrdering::Relaxed),
            written: self.written.load(AtomicOrdering::Relaxed),
            dropped: self.dropped.load(AtomicOrdering::Relaxed),
            failed_batches: self.failed_batches.load(AtomicOrdering::Relaxed),
            overflowed: self.overflowed.load(AtomicOrdering::Relaxed),
            suppressed: self.suppressed.load(AtomicOrdering::Relaxed),
            paused: self.paused.load(AtomicOrdering::Relaxed),
            last_error: self
                .last_error
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone(),
        }
    }

    /// Whether the consumer is paused.
    pub(super) fn paused(&self) -> bool {
        self.paused.load(AtomicOrdering::Relaxed)
    }

    /// Keep the failure text for `/co status`; the next successful flush clears it.
    pub(super) fn record_error(&self, error: &str) {
        *self
            .last_error
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(error.to_owned());
    }

    /// Clear the recorded failure after the store accepted a batch again.
    pub(super) fn record_success(&self) {
        *self
            .last_error
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PipelineSnapshot {
    pub pushed: u64,
    pub written: u64,
    pub dropped: u64,
    pub failed_batches: u64,
    pub overflowed: u64,
    pub suppressed: u64,
    pub paused: bool,
    pub last_error: Option<String>,
}

#[derive(Debug)]
pub enum PipelineError {
    /// The bounded queue was full when a command was posted.
    Full,
    /// The worker thread is gone.
    Closed,
    /// The reply did not arrive before the timeout.
    Timeout,
    Store(StoreError),
}

impl fmt::Display for PipelineError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PipelineError::Full => write!(formatter, "the coreprotect queue is full"),
            PipelineError::Closed => write!(formatter, "the coreprotect worker is gone"),
            PipelineError::Timeout => write!(formatter, "the coreprotect worker did not answer"),
            PipelineError::Store(error) => write!(formatter, "{error}"),
        }
    }
}

impl Error for PipelineError {}

impl From<StoreError> for PipelineError {
    fn from(error: StoreError) -> Self {
        PipelineError::Store(error)
    }
}

/// The handle the game keeps. Dropping it flushes the buffered events and joins the worker.
pub struct LogPipeline {
    tx: SyncSender<Command>,
    worker: Mutex<Option<JoinHandle<()>>>,
    stats: Arc<PipelineStats>,
}

impl LogPipeline {
    /// Take ownership of the store and start its worker thread.
    pub fn start(store: SqliteStore, config: PipelineConfig) -> Self {
        let (tx, rx) = mpsc::sync_channel(config.queue_capacity.max(1));
        let stats = Arc::new(PipelineStats::default());
        let worker_stats = Arc::clone(&stats);
        let worker = thread::Builder::new()
            .name("coreprotect-log".to_owned())
            .spawn(move || worker_loop(store, rx, config, worker_stats))
            .ok();
        Self {
            tx,
            worker: Mutex::new(worker),
            stats,
        }
    }

    /// Push one event. Never blocks: a full queue drops it.
    pub fn log(&self, event: LogEvent) -> PushOutcome {
        self.stats.pushed.fetch_add(1, AtomicOrdering::Relaxed);
        match self.tx.try_send(Command::Insert(event)) {
            Ok(()) => PushOutcome::Queued,
            Err(TrySendError::Full(_)) => {
                self.stats.dropped.fetch_add(1, AtomicOrdering::Relaxed);
                PushOutcome::Dropped
            }
            Err(TrySendError::Disconnected(_)) => PushOutcome::Closed,
        }
    }

    /// Stop folding new events into the log.
    ///
    /// The worker keeps draining its queue — `flush`, `stats` and `resume` still answer — and every
    /// `Insert` it receives while paused is dropped and counted in [`PipelineSnapshot::dropped`]
    /// instead of being buffered, so memory stays bounded. Events already in the buffer commit on
    /// their deadline; nothing accepted before the pause is lost. Pause stops writes, not reads: a
    /// copy of the file still needs a checkpoint first.
    pub fn pause(&self) {
        self.stats.paused.store(true, AtomicOrdering::Relaxed);
    }

    /// Buffer new events again after [`Self::pause`].
    pub fn resume(&self) {
        self.stats.paused.store(false, AtomicOrdering::Relaxed);
    }

    /// Whether the worker is dropping new events.
    pub fn paused(&self) -> bool {
        self.stats.paused()
    }

    /// Wait until every event buffered so far is committed.
    pub fn flush(&self, timeout: Duration) -> Result<(), PipelineError> {
        let (reply, received) = mpsc::sync_channel(1);
        self.send(Command::Flush(reply))?;
        match received.recv_timeout(timeout) {
            Ok(result) => result.map_err(PipelineError::Store),
            Err(RecvTimeoutError::Timeout) => Err(PipelineError::Timeout),
            Err(RecvTimeoutError::Disconnected) => Err(PipelineError::Closed),
        }
    }
    /// The history of one block, newest first. Poll the returned channel with `try_recv`.
    pub fn block_at(
        &self,
        world: &str,
        pos: Position,
        limit: u32,
        offset: u32,
    ) -> Result<Receiver<StoreResult<Vec<BlockRow>>>, PipelineError> {
        let (reply, received) = mpsc::sync_channel(1);
        self.send(Command::BlockAt {
            world: world.to_owned(),
            pos,
            limit,
            offset,
            reply,
        })?;
        Ok(received)
    }

    /// Every block row matching `filter`.
    pub fn blocks(
        &self,
        world: &str,
        filter: Filter,
        order: Order,
        limit: u32,
        offset: u32,
    ) -> Result<Receiver<StoreResult<Vec<BlockRow>>>, PipelineError> {
        let (reply, received) = mpsc::sync_channel(1);
        self.send(Command::Blocks {
            world: world.to_owned(),
            filter,
            order,
            limit,
            offset,
            reply,
        })?;
        Ok(received)
    }

    /// How many block rows match `filter`, without paging (`/co lookup #count`).
    pub fn count(
        &self,
        world: &str,
        filter: Filter,
    ) -> Result<Receiver<StoreResult<i64>>, PipelineError> {
        let (reply, received) = mpsc::sync_channel(1);
        self.send(Command::Count {
            world: world.to_owned(),
            filter,
            reply,
        })?;
        Ok(received)
    }

    /// The matching block rows per user, most active first (`/co lookup #summary`).
    pub fn summary(
        &self,
        world: &str,
        filter: Filter,
    ) -> Result<Receiver<StoreResult<Vec<(String, i64)>>>, PipelineError> {
        let (reply, received) = mpsc::sync_channel(1);
        self.send(Command::Summary {
            world: world.to_owned(),
            filter,
            reply,
        })?;
        Ok(received)
    }

    pub fn containers_at(
        &self,
        world: &str,
        pos: Position,
        limit: u32,
        offset: u32,
    ) -> Result<Receiver<StoreResult<Vec<ContainerRow>>>, PipelineError> {
        let (reply, received) = mpsc::sync_channel(1);
        self.send(Command::ContainersAt {
            world: world.to_owned(),
            pos,
            limit,
            offset,
            reply,
        })?;
        Ok(received)
    }

    /// Every container row matching `filter`, oldest first: the order a move replays them in.
    /// A move whose filter names no block action pages through this when it has no position of
    /// its own to read a container's history at.
    pub fn containers(
        &self,
        world: &str,
        filter: Filter,
        limit: u32,
        offset: u32,
    ) -> Result<Receiver<StoreResult<Vec<ContainerRow>>>, PipelineError> {
        let (reply, received) = mpsc::sync_channel(1);
        self.send(Command::Containers {
            world: world.to_owned(),
            filter,
            limit,
            offset,
            reply,
        })?;
        Ok(received)
    }

    /// Every entity row matching `filter`, oldest first: the order a rollback applies them in.
    pub fn entities(
        &self,
        world: &str,
        filter: Filter,
        limit: u32,
        offset: u32,
    ) -> Result<Receiver<StoreResult<Vec<EntityRow>>>, PipelineError> {
        let (reply, received) = mpsc::sync_channel(1);
        self.send(Command::Entities {
            world: world.to_owned(),
            filter,
            limit,
            offset,
            reply,
        })?;
        Ok(received)
    }

    pub fn entities_at(
        &self,
        world: &str,
        pos: Position,
        limit: u32,
        offset: u32,
    ) -> Result<Receiver<StoreResult<Vec<EntityRow>>>, PipelineError> {
        let (reply, received) = mpsc::sync_channel(1);
        self.send(Command::EntitiesAt {
            world: world.to_owned(),
            pos,
            limit,
            offset,
            reply,
        })?;
        Ok(received)
    }

    /// The message history of one position, newest first.
    pub fn messages_at(
        &self,
        world: &str,
        pos: Position,
        limit: u32,
        offset: u32,
    ) -> Result<Receiver<StoreResult<Vec<MessageRow>>>, PipelineError> {
        let (reply, received) = mpsc::sync_channel(1);
        self.send(Command::MessagesAt {
            world: world.to_owned(),
            pos,
            limit,
            offset,
            reply,
        })?;
        Ok(received)
    }

    /// The item movement history of one position, newest first.
    pub fn items_at(
        &self,
        world: &str,
        pos: Position,
        limit: u32,
        offset: u32,
    ) -> Result<Receiver<StoreResult<Vec<ItemRow>>>, PipelineError> {
        let (reply, received) = mpsc::sync_channel(1);
        self.send(Command::ItemsAt {
            world: world.to_owned(),
            pos,
            limit,
            offset,
            reply,
        })?;
        Ok(received)
    }

    /// Every message row matching `filter`.
    pub fn messages(
        &self,
        world: &str,
        filter: Filter,
        order: Order,
        limit: u32,
        offset: u32,
    ) -> Result<Receiver<StoreResult<Vec<MessageRow>>>, PipelineError> {
        let (reply, received) = mpsc::sync_channel(1);
        self.send(Command::Messages {
            world: world.to_owned(),
            filter,
            order,
            limit,
            offset,
            reply,
        })?;
        Ok(received)
    }

    /// Every item row matching `filter`.
    pub fn items(
        &self,
        world: &str,
        filter: Filter,
        order: Order,
        limit: u32,
        offset: u32,
    ) -> Result<Receiver<StoreResult<Vec<ItemRow>>>, PipelineError> {
        let (reply, received) = mpsc::sync_channel(1);
        self.send(Command::Items {
            world: world.to_owned(),
            filter,
            order,
            limit,
            offset,
            reply,
        })?;
        Ok(received)
    }

    /// Every session row matching `filter`.
    pub fn sessions(
        &self,
        filter: Filter,
        order: Order,
        limit: u32,
        offset: u32,
    ) -> Result<Receiver<StoreResult<Vec<SessionRow>>>, PipelineError> {
        let (reply, received) = mpsc::sync_channel(1);
        self.send(Command::Sessions {
            filter,
            order,
            limit,
            offset,
            reply,
        })?;
        Ok(received)
    }

    /// Every username row matching `filter`.
    pub fn usernames(
        &self,
        filter: Filter,
        order: Order,
        limit: u32,
        offset: u32,
    ) -> Result<Receiver<StoreResult<Vec<UsernameRow>>>, PipelineError> {
        let (reply, received) = mpsc::sync_channel(1);
        self.send(Command::Usernames {
            filter,
            order,
            limit,
            offset,
            reply,
        })?;
        Ok(received)
    }

    /// Toggle the `rolled_back` flag of the rows a rollback or restore applied.
    pub fn mark_rolled_back(
        &self,
        ids: Vec<RecordId>,
        rolled_back: bool,
    ) -> Result<Receiver<StoreResult<usize>>, PipelineError> {
        let state = if rolled_back {
            RollbackState::RolledBack
        } else {
            RollbackState::Live
        };
        self.set_rollback_state(ids, state)
    }

    /// Write the exact tri-state `rolled_back` value on the live rows: a restore uses
    /// [`RollbackState::Restored`], an undo [`RollbackState::Live`].
    pub fn set_rollback_state(
        &self,
        ids: Vec<RecordId>,
        state: RollbackState,
    ) -> Result<Receiver<StoreResult<usize>>, PipelineError> {
        let (reply, received) = mpsc::sync_channel(1);
        self.send(Command::SetRollbackState { ids, state, reply })?;
        Ok(received)
    }

    /// Record a move and return its id, for `/co undo`.
    pub fn begin_rollback(
        &self,
        user: String,
        direction: String,
    ) -> Result<Receiver<StoreResult<RecordId>>, PipelineError> {
        let (reply, received) = mpsc::sync_channel(1);
        self.send(Command::BeginRollback {
            user,
            direction,
            reply,
        })?;
        Ok(received)
    }

    /// Mirror `ids` of `table` under `rollback_id` and flag them, in one transaction.
    pub fn apply_rollback(
        &self,
        rollback_id: RecordId,
        table: Table,
        ids: Vec<RecordId>,
        rolled_back: bool,
    ) -> Result<Receiver<StoreResult<usize>>, PipelineError> {
        let state = if rolled_back {
            RollbackState::RolledBack
        } else {
            RollbackState::Live
        };
        self.apply_rollback_state(rollback_id, table, ids, state)
    }

    /// [`Self::apply_rollback`] with the exact tri-state value: a restore passes
    /// [`RollbackState::Restored`].
    pub fn apply_rollback_state(
        &self,
        rollback_id: RecordId,
        table: Table,
        ids: Vec<RecordId>,
        state: RollbackState,
    ) -> Result<Receiver<StoreResult<usize>>, PipelineError> {
        let (reply, received) = mpsc::sync_channel(1);
        self.send(Command::ApplyRollback {
            rollback_id,
            table,
            ids,
            state,
            reply,
        })?;
        Ok(received)
    }

    /// The blocks, containers and items a move touched, as they stood before it.
    pub fn rollback_rows(
        &self,
        rollback_id: RecordId,
    ) -> Result<Receiver<StoreResult<RollbackRows>>, PipelineError> {
        let (reply, received) = mpsc::sync_channel(1);
        self.send(Command::RollbackRows { rollback_id, reply })?;
        Ok(received)
    }

    /// Delete a move's mirror rows and clear the flags of the originals it copied.
    pub fn finish_undo(
        &self,
        rollback_id: RecordId,
    ) -> Result<Receiver<StoreResult<usize>>, PipelineError> {
        let (reply, received) = mpsc::sync_channel(1);
        self.send(Command::FinishUndo { rollback_id, reply })?;
        Ok(received)
    }

    /// The newest move a moderator can still undo, for `/co undo` after a restart.
    pub fn last_rollback(
        &self,
    ) -> Result<Receiver<StoreResult<Option<RollbackInfo>>>, PipelineError> {
        let (reply, received) = mpsc::sync_channel(1);
        self.send(Command::LastRollback { reply })?;
        Ok(received)
    }

    /// Delete rows older than `before`.
    pub fn purge_before(&self, before: i64) -> Result<Receiver<StoreResult<usize>>, PipelineError> {
        let (reply, received) = mpsc::sync_channel(1);
        self.send(Command::Purge { before, reply })?;
        Ok(received)
    }

    /// Compact the database after a purge: checkpoint the WAL, then `VACUUM`.
    pub fn optimize(&self) -> Result<Receiver<StoreResult<()>>, PipelineError> {
        let (reply, received) = mpsc::sync_channel(1);
        self.send(Command::Optimize { reply })?;
        Ok(received)
    }

    pub fn stats(&self) -> PipelineSnapshot {
        self.stats.snapshot()
    }

    /// Flush, stop the worker and join it. Idempotent, so an `Arc<LogPipeline>` can be stopped
    /// while listeners still hold clones.
    pub fn shutdown(&self) -> Result<(), PipelineError> {
        self.stop()
    }

    fn send(&self, command: Command) -> Result<(), PipelineError> {
        self.tx.try_send(command).map_err(|error| match error {
            TrySendError::Full(_) => PipelineError::Full,
            TrySendError::Disconnected(_) => PipelineError::Closed,
        })
    }

    fn stop(&self) -> Result<(), PipelineError> {
        let worker = self
            .worker
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        let Some(worker) = worker else {
            return Ok(());
        };
        let (reply, received) = mpsc::sync_channel(1);
        let result = match self.tx.send(Command::Shutdown(reply)) {
            Ok(()) => match received.recv_timeout(Duration::from_secs(5)) {
                Ok(result) => result.map_err(PipelineError::Store),
                Err(RecvTimeoutError::Timeout) => Err(PipelineError::Timeout),
                Err(RecvTimeoutError::Disconnected) => Err(PipelineError::Closed),
            },
            Err(_) => Err(PipelineError::Closed),
        };
        let _ = worker.join();
        result
    }
}

impl Drop for LogPipeline {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{Action, BlockRecord, MessageRecord, SessionRecord, UsernameRecord};
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

    fn temp_dir() -> std::path::PathBuf {
        let unique = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "sunrise-coreprotect-pipeline-{}-{unique}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn event(user: &str, pos: Position, old: &str, new: &str, timestamp: i64) -> LogEvent {
        let mut record = BlockRecord::new(user, "minecraft:overworld", pos, Action::BlockPlace);
        record.timestamp = timestamp;
        record.old_mat = Some(old.to_owned());
        record.new_mat = Some(new.to_owned());
        LogEvent::Block(record)
    }

    fn pipeline() -> LogPipeline {
        let store = SqliteStore::open_in_memory().unwrap();
        LogPipeline::start(
            store,
            PipelineConfig {
                queue_capacity: 64,
                batch_interval: Duration::from_millis(20),
                batch_events: 4,
                flush_timeout: Duration::from_secs(2),
                duplicate_suppression: true,
            },
        )
    }

    fn rows(receiver: Receiver<StoreResult<Vec<BlockRow>>>) -> Vec<BlockRow> {
        receiver
            .recv_timeout(Duration::from_secs(2))
            .expect("the worker answered")
            .expect("the query succeeded")
    }

    #[test]
    fn a_pushed_event_is_queryable_after_a_flush() {
        let pipeline = pipeline();
        assert_eq!(
            pipeline.log(event(
                "Alice",
                Position::new(1, 64, 1),
                "minecraft:air",
                "minecraft:stone",
                100,
            )),
            PushOutcome::Queued
        );
        pipeline.flush(Duration::from_secs(2)).unwrap();
        let found = rows(
            pipeline
                .block_at("minecraft:overworld", Position::new(1, 64, 1), 10, 0)
                .unwrap(),
        );
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].user, "Alice");
        assert_eq!(found[0].new_mat.as_deref(), Some("minecraft:stone"));
        assert_eq!(pipeline.stats().written, 1);
        pipeline.shutdown().unwrap();
    }

    #[test]
    fn a_query_flushes_the_buffer_first() {
        let pipeline = pipeline();
        pipeline.log(event(
            "Alice",
            Position::new(2, 64, 2),
            "minecraft:stone",
            "minecraft:air",
            200,
        ));
        let found = rows(
            pipeline
                .block_at("minecraft:overworld", Position::new(2, 64, 2), 10, 0)
                .unwrap(),
        );
        assert_eq!(found.len(), 1, "the query saw the uncommitted event");
        pipeline.shutdown().unwrap();
    }

    #[test]
    fn the_batch_interval_commits_without_a_query() {
        let pipeline = pipeline();
        pipeline.log(event(
            "Alice",
            Position::new(3, 64, 3),
            "minecraft:air",
            "minecraft:dirt",
            300,
        ));
        thread::sleep(Duration::from_millis(80));
        let found = rows(
            pipeline
                .block_at("minecraft:overworld", Position::new(3, 64, 3), 10, 0)
                .unwrap(),
        );
        assert_eq!(found.len(), 1);
        pipeline.shutdown().unwrap();
    }

    #[test]
    fn newest_first_is_the_default_page_order() {
        let pipeline = pipeline();
        for timestamp in [10, 20, 30] {
            pipeline.log(event(
                "Alice",
                Position::new(0, 64, 0),
                "minecraft:air",
                "minecraft:stone",
                timestamp,
            ));
        }
        let found = rows(
            pipeline
                .blocks(
                    "minecraft:overworld",
                    Filter::default(),
                    Order::NewestFirst,
                    10,
                    0,
                )
                .unwrap(),
        );
        assert_eq!(
            found.iter().map(|row| row.timestamp).collect::<Vec<_>>(),
            vec![30, 20, 10]
        );
        pipeline.shutdown().unwrap();
    }

    #[test]
    fn count_and_summary_go_through_the_worker() {
        let pipeline = pipeline();
        for timestamp in [10, 20] {
            pipeline.log(event(
                "Alice",
                Position::new(0, 64, 0),
                "minecraft:air",
                "minecraft:stone",
                timestamp,
            ));
        }
        pipeline.log(event(
            "Bob",
            Position::new(0, 64, 0),
            "minecraft:air",
            "minecraft:dirt",
            30,
        ));
        let count = pipeline
            .count("minecraft:overworld", Filter::default())
            .unwrap()
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap();
        assert_eq!(count, 3);
        let summary = pipeline
            .summary("minecraft:overworld", Filter::default())
            .unwrap()
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap();
        assert_eq!(
            summary,
            vec![("Alice".to_owned(), 2), ("Bob".to_owned(), 1)]
        );
        pipeline.shutdown().unwrap();
    }

    #[test]
    fn the_flags_are_toggled_through_the_worker() {
        let pipeline = pipeline();
        pipeline.log(event(
            "Alice",
            Position::new(4, 64, 4),
            "minecraft:air",
            "minecraft:stone",
            400,
        ));
        pipeline.flush(Duration::from_secs(2)).unwrap();
        let found = rows(
            pipeline
                .block_at("minecraft:overworld", Position::new(4, 64, 4), 10, 0)
                .unwrap(),
        );
        let id = found[0].id;
        let changed = pipeline
            .mark_rolled_back(vec![id], true)
            .unwrap()
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap();
        assert_eq!(changed, 1);
        let found = rows(
            pipeline
                .block_at("minecraft:overworld", Position::new(4, 64, 4), 10, 0)
                .unwrap(),
        );
        assert!(found[0].rolled_back);
        pipeline.shutdown().unwrap();
    }

    #[test]
    fn a_restored_state_goes_through_the_worker_and_reads_as_flagged() {
        let pipeline = pipeline();
        pipeline.log(event(
            "Alice",
            Position::new(8, 64, 8),
            "minecraft:air",
            "minecraft:stone",
            800,
        ));
        pipeline.flush(Duration::from_secs(2)).unwrap();
        let id = rows(
            pipeline
                .block_at("minecraft:overworld", Position::new(8, 64, 8), 10, 0)
                .unwrap(),
        )[0]
        .id;
        assert_eq!(
            answer(
                pipeline
                    .set_rollback_state(vec![id], RollbackState::Restored)
                    .unwrap()
            ),
            1
        );
        assert!(
            rows(
                pipeline
                    .block_at("minecraft:overworld", Position::new(8, 64, 8), 10, 0)
                    .unwrap()
            )[0]
            .rolled_back
        );
        assert_eq!(
            answer(
                pipeline
                    .set_rollback_state(vec![id], RollbackState::Live)
                    .unwrap()
            ),
            1
        );
        assert!(
            !rows(
                pipeline
                    .block_at("minecraft:overworld", Position::new(8, 64, 8), 10, 0)
                    .unwrap()
            )[0]
            .rolled_back
        );
        pipeline.shutdown().unwrap();
    }

    #[test]
    fn a_file_backed_wal_batch_flushes_cleanly() {
        let dir = temp_dir();
        let path = dir.join("logs.db");
        let store = SqliteStore::open(&path).unwrap();
        assert_eq!(store.journal_mode().unwrap().to_ascii_lowercase(), "wal");
        let pipeline = LogPipeline::start(
            store,
            PipelineConfig {
                queue_capacity: 64,
                batch_interval: Duration::from_secs(5),
                batch_events: 8,
                ..PipelineConfig::default()
            },
        );
        for step in 0..16 {
            pipeline.log(event(
                "Alice",
                Position::new(step, 64, 0),
                "minecraft:air",
                "minecraft:stone",
                1_000 + i64::from(step),
            ));
        }
        pipeline.flush(Duration::from_secs(2)).unwrap();
        assert_eq!(pipeline.stats().written, 16);
        assert_eq!(all_blocks(&pipeline).len(), 16);
        let wal = path.with_file_name(format!(
            "{}-wal",
            path.file_name().unwrap().to_string_lossy()
        ));
        assert!(wal.exists(), "the batch was committed through the WAL");
        pipeline.shutdown().unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn the_new_record_kinds_go_through_the_worker() {
        let pipeline = pipeline();
        let here = Position::new(5, 64, 5);
        let mut message =
            MessageRecord::new("Alice", "minecraft:overworld", here, Action::Chat, "hello");
        message.timestamp = 500;
        pipeline.log(LogEvent::Message(message));
        let mut login = SessionRecord::new("Alice", Action::SessionLogin);
        login.timestamp = 600;
        pipeline.log(LogEvent::Session(login));
        let mut username = UsernameRecord::new("Alice", "AliceOld", "Alice");
        username.timestamp = 700;
        pipeline.log(LogEvent::Username(username));

        let messages = pipeline
            .messages_at("minecraft:overworld", here, 10, 0)
            .unwrap()
            .recv_timeout(Duration::from_secs(2))
            .expect("the worker answered")
            .expect("the query succeeded");
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].message, "hello");

        let sessions = pipeline
            .sessions(Filter::default(), Order::NewestFirst, 10, 0)
            .unwrap()
            .recv_timeout(Duration::from_secs(2))
            .expect("the worker answered")
            .expect("the query succeeded");
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].action, Action::SessionLogin);

        let usernames = pipeline
            .usernames(Filter::default(), Order::NewestFirst, 10, 0)
            .unwrap()
            .recv_timeout(Duration::from_secs(2))
            .expect("the worker answered")
            .expect("the query succeeded");
        assert_eq!(usernames.len(), 1);
        assert_eq!(usernames[0].old_name, "AliceOld");

        pipeline.shutdown().unwrap();
    }

    fn answer<T>(receiver: Receiver<StoreResult<T>>) -> T {
        receiver
            .recv_timeout(Duration::from_secs(2))
            .expect("the worker answered")
            .expect("the command succeeded")
    }

    fn block_with(action: Action, timestamp: i64) -> LogEvent {
        let mut record = BlockRecord::new(
            "Alice",
            "minecraft:overworld",
            Position::new(9, 64, 9),
            action,
        );
        record.timestamp = timestamp;
        record.old_mat = Some("minecraft:air".to_owned());
        record.new_mat = Some("minecraft:stone".to_owned());
        LogEvent::Block(record)
    }

    fn all_blocks(pipeline: &LogPipeline) -> Vec<BlockRow> {
        answer(
            pipeline
                .blocks(
                    "minecraft:overworld",
                    Filter::default(),
                    Order::NewestFirst,
                    100,
                    0,
                )
                .unwrap(),
        )
    }

    #[test]
    fn three_identical_block_rows_insert_once_and_suppress_two() {
        let pipeline = pipeline();
        for _ in 0..3 {
            pipeline.log(block_with(Action::BlockPlace, 900));
        }
        pipeline.flush(Duration::from_secs(2)).unwrap();
        assert_eq!(all_blocks(&pipeline).len(), 1);
        let stats = pipeline.stats();
        assert_eq!(stats.written, 1);
        assert_eq!(stats.suppressed, 2);
        pipeline.shutdown().unwrap();
    }

    #[test]
    fn rows_differing_in_action_both_survive() {
        let pipeline = pipeline();
        pipeline.log(block_with(Action::BlockPlace, 901));
        pipeline.log(block_with(Action::BlockBreak, 901));
        pipeline.flush(Duration::from_secs(2)).unwrap();
        assert_eq!(all_blocks(&pipeline).len(), 2);
        assert_eq!(pipeline.stats().suppressed, 0);
        pipeline.shutdown().unwrap();
    }

    #[test]
    fn a_block_after_another_kind_survives() {
        let pipeline = pipeline();
        pipeline.log(block_with(Action::BlockPlace, 902));
        let mut login = SessionRecord::new("Alice", Action::SessionLogin);
        login.timestamp = 903;
        pipeline.log(LogEvent::Session(login));
        pipeline.log(block_with(Action::BlockPlace, 904));
        pipeline.flush(Duration::from_secs(2)).unwrap();
        assert_eq!(
            all_blocks(&pipeline).len(),
            2,
            "the fold only compares a block with the row immediately before it"
        );
        assert_eq!(pipeline.stats().suppressed, 0);
        pipeline.shutdown().unwrap();
    }

    #[test]
    fn rows_in_a_later_second_both_survive() {
        let pipeline = pipeline();
        pipeline.log(block_with(Action::BlockPlace, 905));
        pipeline.log(block_with(Action::BlockPlace, 906));
        pipeline.flush(Duration::from_secs(2)).unwrap();
        assert_eq!(
            all_blocks(&pipeline).len(),
            2,
            "timestamps are part of the comparison: only the same second folds"
        );
        assert_eq!(pipeline.stats().suppressed, 0);
        pipeline.shutdown().unwrap();
    }

    #[test]
    fn a_paused_consumer_drops_and_counts_instead_of_buffering() {
        let pipeline = pipeline();
        pipeline.pause();
        assert!(pipeline.paused());
        assert!(pipeline.stats().paused);
        for step in 0..5 {
            assert_eq!(
                pipeline.log(block_with(Action::BlockPlace, 907 + step)),
                PushOutcome::Queued
            );
        }
        pipeline.flush(Duration::from_secs(2)).unwrap();
        let stats = pipeline.stats();
        assert_eq!(stats.written, 0, "nothing reached the store");
        assert_eq!(stats.dropped, 5, "each paused insert was counted");
        assert!(all_blocks(&pipeline).is_empty());
        assert_eq!(pipeline.stats().last_error, None);

        pipeline.resume();
        assert!(!pipeline.paused());
        pipeline.log(block_with(Action::BlockPlace, 920));
        pipeline.flush(Duration::from_secs(2)).unwrap();
        assert_eq!(all_blocks(&pipeline).len(), 1);
        assert_eq!(pipeline.stats().written, 1);
        pipeline.shutdown().unwrap();
    }

    #[test]
    fn a_whole_rollback_cycle_works_through_the_worker() {
        let pipeline = pipeline();
        let here = Position::new(6, 64, 6);
        pipeline.log(event(
            "Alice",
            here,
            "minecraft:air",
            "minecraft:stone",
            800,
        ));
        pipeline.flush(Duration::from_secs(2)).unwrap();
        let id = rows(
            pipeline
                .block_at("minecraft:overworld", here, 10, 0)
                .unwrap(),
        )[0]
        .id;

        let rollback = answer(
            pipeline
                .begin_rollback("Moderator".to_owned(), "rollback".to_owned())
                .unwrap(),
        );
        assert_eq!(
            answer(
                pipeline
                    .apply_rollback(rollback, Table::Block, vec![id], true)
                    .unwrap()
            ),
            1
        );
        let mirrored = answer(pipeline.rollback_rows(rollback).unwrap());
        assert_eq!(mirrored.blocks.len(), 1);
        assert_eq!(mirrored.blocks[0].id, id);
        assert_eq!(
            mirrored.blocks[0].new_mat.as_deref(),
            Some("minecraft:stone")
        );
        let pending = answer(pipeline.last_rollback().unwrap()).expect("a pending move");
        assert_eq!(pending.id, rollback);
        assert_eq!(pending.rows, 1);

        assert_eq!(answer(pipeline.finish_undo(rollback).unwrap()), 1);
        assert_eq!(answer(pipeline.last_rollback().unwrap()), None);
        assert!(
            !rows(
                pipeline
                    .block_at("minecraft:overworld", here, 10, 0)
                    .unwrap()
            )[0]
            .rolled_back
        );
        pipeline.shutdown().unwrap();
    }
}
