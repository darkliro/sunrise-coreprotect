//! Turning matching block rows into the steps a `/co rollback` or `/co restore` applies.
//!
//! The rows arrive in the direction the SQL returned them: newest first for a rollback (so a
//! block changed twice ends at its oldest state) and oldest first for a restore. Steps are then
//! grouped by chunk so the game locks each chunk once, and drained with a per-tick budget.

use std::collections::BTreeMap;

use super::store::BlockRow;
use super::types::{Position, RecordId, Timestamp};

/// Which state of each row is written back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    /// Apply the state recorded before the action.
    Rollback,
    /// Apply the state recorded after the action, undoing a rollback.
    Restore,
}

/// One block write the game will make.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RollbackStep {
    /// The `block_logs` row this step reverses, for the `rolled_back` flag.
    pub record: RecordId,
    pub timestamp: Timestamp,
    pub pos: Position,
    /// `(x >> 4, z >> 4)`, the unit the game locks.
    pub chunk: (i32, i32),
    /// The material to write; `None` is air.
    pub target: Option<String>,
    pub target_nbt: Option<String>,
}

/// The steps of one chunk, in application order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChunkBatch {
    pub chunk: (i32, i32),
    pub steps: Vec<RollbackStep>,
}

/// Every step of a rollback, chunk by chunk.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RollbackPlan {
    batches: Vec<ChunkBatch>,
}

impl RollbackPlan {
    /// Group rows by chunk, preserving their query order inside each chunk.
    pub fn from_rows(rows: &[BlockRow], direction: Direction) -> Self {
        let mut grouped: BTreeMap<(i32, i32), Vec<RollbackStep>> = BTreeMap::new();
        for row in rows {
            let (target, target_nbt) = match direction {
                Direction::Rollback => (&row.old_mat, &row.old_nbt),
                Direction::Restore => (&row.new_mat, &row.new_nbt),
            };
            grouped
                .entry(row.pos.chunk())
                .or_default()
                .push(RollbackStep {
                    record: row.id,
                    timestamp: row.timestamp,
                    pos: row.pos,
                    chunk: row.pos.chunk(),
                    target: target.clone(),
                    target_nbt: target_nbt.clone(),
                });
        }
        let batches = grouped
            .into_iter()
            .map(|(chunk, steps)| ChunkBatch { chunk, steps })
            .collect();
        Self { batches }
    }

    /// Take at most `budget` steps, without splitting a chunk when the budget can hold it whole.
    pub fn take(&mut self, budget: usize) -> Vec<RollbackStep> {
        let mut budget = budget;
        let mut taken = Vec::new();
        while budget > 0 {
            let Some(batch) = self.batches.first_mut() else {
                break;
            };
            let count = batch.steps.len().min(budget);
            taken.extend(batch.steps.drain(..count));
            budget -= count;
            if batch.steps.is_empty() {
                self.batches.remove(0);
            }
        }
        taken
    }

    pub fn is_empty(&self) -> bool {
        self.batches.is_empty()
    }

    pub fn total_steps(&self) -> usize {
        self.batches.iter().map(|batch| batch.steps.len()).sum()
    }

    pub fn chunk_count(&self) -> usize {
        self.batches.len()
    }

    /// The remaining batches, for a test or a `/co status` line.
    pub fn batches(&self) -> &[ChunkBatch] {
        &self.batches
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(id: RecordId, timestamp: Timestamp, pos: Position) -> BlockRow {
        BlockRow {
            id,
            timestamp,
            user: "Alice".to_owned(),
            world: "minecraft:overworld".to_owned(),
            pos,
            action: super::super::types::Action::BlockPlace,
            old_mat: Some(format!("old-{id}")),
            old_nbt: None,
            new_mat: Some(format!("new-{id}")),
            new_nbt: None,
            rolled_back: false,
        }
    }

    #[test]
    fn a_rollback_writes_the_old_state_and_a_restore_the_new_one() {
        let rows = vec![row(1, 10, Position::new(0, 64, 0))];
        let rollback = RollbackPlan::from_rows(&rows, Direction::Rollback);
        assert_eq!(
            rollback.batches()[0].steps[0].target.as_deref(),
            Some("old-1")
        );
        let restore = RollbackPlan::from_rows(&rows, Direction::Restore);
        assert_eq!(
            restore.batches()[0].steps[0].target.as_deref(),
            Some("new-1")
        );
    }

    #[test]
    fn steps_are_grouped_by_chunk_and_keep_their_query_order() {
        let rows = vec![
            row(1, 40, Position::new(1, 64, 1)),
            row(2, 30, Position::new(17, 64, 1)),
            row(3, 20, Position::new(2, 64, 2)),
            row(4, 10, Position::new(18, 64, 2)),
        ];
        let plan = RollbackPlan::from_rows(&rows, Direction::Rollback);
        assert_eq!(plan.chunk_count(), 2);
        assert_eq!(plan.total_steps(), 4);
        assert_eq!(plan.batches()[0].chunk, (0, 0));
        assert_eq!(
            plan.batches()[0]
                .steps
                .iter()
                .map(|step| step.record)
                .collect::<Vec<_>>(),
            vec![1, 3]
        );
        assert_eq!(plan.batches()[1].chunk, (1, 0));
    }

    #[test]
    fn a_budget_drains_in_order_and_leaves_the_rest_for_the_next_tick() {
        let rows = vec![
            row(1, 40, Position::new(1, 64, 1)),
            row(2, 30, Position::new(2, 64, 2)),
            row(3, 20, Position::new(17, 64, 1)),
        ];
        let mut plan = RollbackPlan::from_rows(&rows, Direction::Rollback);
        let first = plan.take(2);
        assert_eq!(
            first.iter().map(|step| step.record).collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert!(!plan.is_empty());
        assert_eq!(plan.total_steps(), 1);
        let second = plan.take(5);
        assert_eq!(
            second.iter().map(|step| step.record).collect::<Vec<_>>(),
            vec![3]
        );
        assert!(plan.is_empty());
    }

    #[test]
    fn a_step_keeps_its_chunk_so_the_applier_can_lock_it() {
        let rows = vec![row(1, 40, Position::new(-1, 64, 2))];
        let plan = RollbackPlan::from_rows(&rows, Direction::Rollback);
        assert_eq!(plan.batches()[0].steps[0].chunk, (-1, 0));
        assert_eq!(plan.batches()[0].steps[0].pos, Position::new(-1, 64, 2));
    }
}
