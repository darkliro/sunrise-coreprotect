//! The worker thread: draining the bounded queue into timed batches and committing them.

use std::sync::Arc;
use std::sync::atomic::Ordering as AtomicOrdering;
use std::sync::mpsc::{Receiver, RecvTimeoutError, TryRecvError};
use std::time::{Duration, Instant};

use super::super::store::SqliteStore;
use super::super::types::LogEvent;
use super::commands::{Command, handle};
use super::{PipelineConfig, PipelineStats};

pub(super) fn worker_loop(
    mut store: SqliteStore,
    rx: Receiver<Command>,
    config: PipelineConfig,
    stats: Arc<PipelineStats>,
) {
    let interval = config.batch_interval.max(Duration::from_millis(1));
    let max_events = config.batch_events.max(1);
    // How many events a failed flush may keep: eight batches, within [4096, 65536].
    let cap = max_events.saturating_mul(8).clamp(4096, 65536);
    let checkpoint_every = store.checkpoint_interval();
    let heartbeat_every = store.heartbeat_interval();
    let mut next_checkpoint = checkpoint_every.map(|every| Instant::now() + every);
    let mut next_heartbeat = heartbeat_every.map(|every| Instant::now() + every);
    let mut buffer: Vec<LogEvent> = Vec::new();
    // The last row written by a flush: an event that arrives after the buffer emptied is compared
    // with it, so folding works across batch boundaries without cloning every event.
    let mut last_kept: Option<LogEvent> = None;
    let mut deadline: Option<Instant> = None;

    loop {
        // Maintenance shares the loop's wake-ups, so an idle worker still checkpoints and keeps
        // the lock heartbeat fresh (at most `interval` late).
        let now = Instant::now();
        if next_checkpoint.is_some_and(|due| now >= due) {
            // A busy checkpoint (an external database browser) is retried next tick; the rows it
            // could not truncate are already committed, so it is not a failed batch.
            let _ = store.checkpoint();
            next_checkpoint = checkpoint_every.map(|every| now + every);
        }
        if next_heartbeat.is_some_and(|due| now >= due) {
            store.heartbeat();
            next_heartbeat = heartbeat_every.map(|every| now + every);
        }

        let wait = match deadline {
            Some(deadline) => deadline.saturating_duration_since(Instant::now()),
            None => interval,
        };
        let command = if wait.is_zero() {
            match rx.try_recv() {
                Ok(command) => command,
                Err(TryRecvError::Empty) => {
                    flush_buffer(&mut store, &mut buffer, &mut last_kept, &stats, cap);
                    deadline = None;
                    continue;
                }
                Err(TryRecvError::Disconnected) => {
                    flush_buffer(&mut store, &mut buffer, &mut last_kept, &stats, cap);
                    break;
                }
            }
        } else {
            match rx.recv_timeout(wait) {
                Ok(command) => command,
                Err(RecvTimeoutError::Timeout) => {
                    flush_buffer(&mut store, &mut buffer, &mut last_kept, &stats, cap);
                    deadline = None;
                    continue;
                }
                Err(RecvTimeoutError::Disconnected) => {
                    flush_buffer(&mut store, &mut buffer, &mut last_kept, &stats, cap);
                    break;
                }
            }
        };

        match command {
            Command::Insert(event) => {
                // Paused: drop and count it, but keep draining so `flush`, `stats` and `resume`
                // still answer and the queue never backs up behind the pause.
                if stats.paused() {
                    stats.dropped.fetch_add(1, AtomicOrdering::Relaxed);
                    continue;
                }
                // Fold only block rows, and only into the row immediately before: two equal
                // container rows are two real deposits, while an identical block row (same user,
                // world, position, action, old and new data, same second) is the same write twice.
                // A row whose old data differs from its new data can never be folded into one that
                // does not: equality covers both sides.
                let previous = buffer.last().or(last_kept.as_ref());
                if config.duplicate_suppression
                    && matches!(event, LogEvent::Block(_))
                    && previous.is_some_and(|previous| same_block(previous, &event))
                {
                    stats.suppressed.fetch_add(1, AtomicOrdering::Relaxed);
                    continue;
                }
                if buffer.is_empty() {
                    deadline = Some(Instant::now() + interval);
                }
                buffer.push(event);
                if buffer.len() >= max_events {
                    flush_buffer(&mut store, &mut buffer, &mut last_kept, &stats, cap);
                    deadline = None;
                }
            }
            command => {
                flush_buffer(&mut store, &mut buffer, &mut last_kept, &stats, cap);
                deadline = None;
                if !handle(command, &mut store) {
                    break;
                }
            }
        }
    }
}

/// Whether two events are the same block row: every field including the timestamp.
///
/// The timestamp is second-resolution, so this means "the same write in the same second", which is
/// the cross-source duplicate the fold exists for; a later second is a new write and is kept.
fn same_block(previous: &LogEvent, event: &LogEvent) -> bool {
    match (previous, event) {
        (LogEvent::Block(previous), LogEvent::Block(event)) => previous == event,
        _ => false,
    }
}

/// Commit `buffer` in one transaction.
///
/// A success stamps the rows, clears the recorded error and empties the buffer. A failure keeps
/// the rows (the disk may recover) and records the reason for `/co status`, then bounds memory:
/// the buffer may retain at most `cap` events, so a persistent failure drops the **oldest** rows
/// and counts them in `overflowed` and `dropped`, instead of growing without bound until OOM.
fn flush_buffer(
    store: &mut SqliteStore,
    buffer: &mut Vec<LogEvent>,
    last_kept: &mut Option<LogEvent>,
    stats: &PipelineStats,
    cap: usize,
) {
    if buffer.is_empty() {
        return;
    }
    match store.insert_batch(buffer) {
        Ok(written) => {
            stats
                .written
                .fetch_add(written as u64, AtomicOrdering::Relaxed);
            stats.record_success();
            // Only block rows are ever compared, so only they are kept; clearing the slot when the
            // tail is another kind makes a block after it survive, which is what the fold means.
            *last_kept = buffer
                .last()
                .filter(|event| matches!(event, LogEvent::Block(_)))
                .cloned();
            buffer.clear();
        }
        Err(error) => {
            stats.failed_batches.fetch_add(1, AtomicOrdering::Relaxed);
            stats.record_error(&error.to_string());
            let overflowed = retain_capacity(buffer, cap);
            if overflowed > 0 {
                stats
                    .overflowed
                    .fetch_add(overflowed as u64, AtomicOrdering::Relaxed);
                stats
                    .dropped
                    .fetch_add(overflowed as u64, AtomicOrdering::Relaxed);
            }
        }
    }
}

/// Drop the oldest rows until `buffer` holds at most `cap` events, returning how many went.
fn retain_capacity(buffer: &mut Vec<LogEvent>, cap: usize) -> usize {
    let excess = buffer.len().saturating_sub(cap);
    if excess == 0 {
        return 0;
    }
    buffer.drain(..excess);
    excess
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{Action, BlockRecord, Position};

    fn events(count: usize) -> Vec<LogEvent> {
        (0..count)
            .map(|step| {
                let mut record = BlockRecord::new(
                    "Alice",
                    "minecraft:overworld",
                    Position::new(0, 64, 0),
                    Action::BlockPlace,
                );
                record.timestamp = step as i64;
                LogEvent::Block(record)
            })
            .collect()
    }

    fn timestamps(buffer: &[LogEvent]) -> Vec<i64> {
        buffer.iter().map(|event| event.timestamp()).collect()
    }

    #[test]
    fn a_buffer_under_the_cap_keeps_every_row_in_order() {
        let mut buffer = events(3);
        assert_eq!(retain_capacity(&mut buffer, 8), 0);
        assert_eq!(timestamps(&buffer), vec![0, 1, 2]);
    }

    #[test]
    fn a_buffer_over_the_cap_drops_the_oldest_rows() {
        let mut buffer = events(6);
        assert_eq!(retain_capacity(&mut buffer, 4), 2);
        assert_eq!(timestamps(&buffer), vec![2, 3, 4, 5]);
    }

    #[test]
    fn a_buffer_exactly_at_the_cap_drops_nothing() {
        let mut buffer = events(4);
        assert_eq!(retain_capacity(&mut buffer, 4), 0);
        assert_eq!(timestamps(&buffer), vec![0, 1, 2, 3]);
    }

    #[test]
    fn a_failure_is_recorded_until_a_success_clears_it() {
        let stats = PipelineStats::default();
        assert_eq!(stats.snapshot().last_error, None);
        stats.record_error("sqlite: disk I/O error");
        assert_eq!(
            stats.snapshot().last_error.as_deref(),
            Some("sqlite: disk I/O error")
        );
        stats.record_success();
        assert_eq!(stats.snapshot().last_error, None);
    }
}
