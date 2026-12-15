//! Turning matching block rows into the steps a `/co rollback` or `/co restore` applies.
//!
//! The rows arrive in the direction the SQL returned them: newest first for a rollback (so a
//! block changed twice ends at its oldest state) and oldest first for a restore. Steps are then
//! grouped by chunk so the game locks each chunk once, and drained with a per-tick budget.

use std::collections::BTreeMap;

use super::store::{BlockRow, RollbackState};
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

/// A deferred rollback or restore job draining its remaining block rows across server ticks.
#[derive(Clone, Debug)]
pub struct ActiveRollbackJob {
    pub job_id: RecordId,
    pub rollback_id: RecordId,
    pub user: String,
    pub direction: Direction,
    pub state: RollbackState,
    pub remaining_blocks: Vec<BlockRow>,
    pub total_rows: usize,
    pub applied_rows: usize,
}

impl ActiveRollbackJob {
    pub fn owned_by(&self, user: &str) -> bool {
        self.user.trim().eq_ignore_ascii_case(user.trim())
    }

    pub fn is_complete(&self) -> bool {
        self.remaining_blocks.is_empty()
    }
}

/// How long an untouched preview stays live, in seconds. A moderator who walks away should not
/// leave a stale plan that a much later `/co apply` would surprise them with.
pub const PREVIEW_TTL: Timestamp = 300;

/// A `#preview` rollback or restore waiting for the same player's `/co apply` or `/co cancel`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Preview {
    pub player: String,
    pub direction: Direction,
    pub created: Timestamp,
    pub plan: RollbackPlan,
}

impl Preview {
    pub fn new(
        player: impl Into<String>,
        direction: Direction,
        plan: RollbackPlan,
        created: Timestamp,
    ) -> Self {
        Self {
            player: player.into(),
            direction,
            created,
            plan,
        }
    }

    pub fn total_steps(&self) -> usize {
        self.plan.total_steps()
    }

    pub fn chunk_count(&self) -> usize {
        self.plan.chunk_count()
    }

    pub fn is_empty(&self) -> bool {
        self.plan.is_empty()
    }

    /// Drain at most `budget` steps this tick, exactly like [`RollbackPlan::take`].
    pub fn take(&mut self, budget: usize) -> Vec<RollbackStep> {
        self.plan.take(budget)
    }

    /// Whether the preview is older than `ttl` seconds at `now`.
    pub fn is_expired(&self, now: Timestamp, ttl: Timestamp) -> bool {
        now.saturating_sub(self.created) > ttl
    }
}

/// The previews still waiting for an apply or cancel, one per player.
///
/// The key is the player's name, compared case-insensitively, so a `/co rollback #preview` and a
/// later `/co apply` from the same player find the same plan without the command layer holding
/// any state of its own.
#[derive(Clone, Debug, Default)]
pub struct PreviewSessions {
    pending: std::collections::HashMap<String, Preview>,
}

impl PreviewSessions {
    pub fn new() -> Self {
        Self::default()
    }

    /// Open a preview for `player`, replacing and returning the one it already had.
    pub fn open(
        &mut self,
        player: &str,
        direction: Direction,
        plan: RollbackPlan,
        created: Timestamp,
    ) -> Option<Preview> {
        self.pending.insert(
            player_key(player),
            Preview::new(player, direction, plan, created),
        )
    }

    /// Take the player's preview so `/co apply` can drain it.
    pub fn take(&mut self, player: &str) -> Option<Preview> {
        self.pending.remove(&player_key(player))
    }

    /// Drop the player's preview for `/co cancel`, returning it when one was pending.
    pub fn cancel(&mut self, player: &str) -> Option<Preview> {
        self.pending.remove(&player_key(player))
    }

    pub fn peek(&self, player: &str) -> Option<&Preview> {
        self.pending.get(&player_key(player))
    }

    pub fn is_pending(&self, player: &str) -> bool {
        self.pending.contains_key(&player_key(player))
    }

    /// Remove every preview older than `ttl` at `now`, returning how many were dropped.
    pub fn prune(&mut self, now: Timestamp, ttl: Timestamp) -> usize {
        let before = self.pending.len();
        self.pending
            .retain(|_, preview| !preview.is_expired(now, ttl));
        before - self.pending.len()
    }

    pub fn len(&self) -> usize {
        self.pending.len()
    }

    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }
}

fn player_key(player: &str) -> String {
    player.trim().to_ascii_lowercase()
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

    fn plan(rows: &[BlockRow]) -> RollbackPlan {
        RollbackPlan::from_rows(rows, Direction::Rollback)
    }

    #[test]
    fn a_preview_is_scoped_to_the_player_who_opened_it() {
        let rows = vec![row(1, 10, Position::new(0, 64, 0))];
        let mut sessions = PreviewSessions::new();
        assert!(
            sessions
                .open("Alice", Direction::Rollback, plan(&rows), 100)
                .is_none()
        );
        assert!(sessions.is_pending("alice"));
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions.peek("ALICE").map(Preview::total_steps), Some(1));

        // Another player has no preview and cannot take Alice's.
        assert!(sessions.peek("Bob").is_none());
        assert!(sessions.take("Bob").is_none());
        assert!(sessions.is_pending("Alice"));
    }

    #[test]
    fn opening_again_replaces_the_players_previous_preview() {
        let first = vec![row(1, 10, Position::new(0, 64, 0))];
        let second = vec![
            row(2, 20, Position::new(1, 64, 1)),
            row(3, 30, Position::new(2, 64, 2)),
        ];
        let mut sessions = PreviewSessions::new();
        sessions.open("Alice", Direction::Rollback, plan(&first), 100);
        let replaced = sessions.open("alice", Direction::Restore, plan(&second), 200);
        assert_eq!(replaced.map(|preview| preview.total_steps()), Some(1));
        assert_eq!(sessions.len(), 1);
        assert_eq!(
            sessions
                .peek("Alice")
                .map(|preview| { (preview.direction, preview.created, preview.total_steps()) }),
            Some((Direction::Restore, 200, 2))
        );
    }

    #[test]
    fn apply_takes_the_plan_and_cancel_drops_it() {
        let rows = vec![
            row(1, 40, Position::new(1, 64, 1)),
            row(2, 30, Position::new(2, 64, 2)),
        ];
        let mut sessions = PreviewSessions::new();
        sessions.open("Alice", Direction::Rollback, plan(&rows), 100);
        let mut applied = sessions.take("alice").expect("preview for Alice");
        assert_eq!(applied.direction, Direction::Rollback);
        assert_eq!(applied.take(1).len(), 1);
        assert_eq!(applied.take(1).len(), 1);
        assert!(applied.is_empty());
        assert!(!sessions.is_pending("Alice"));

        sessions.open("Bob", Direction::Restore, plan(&rows), 100);
        let cancelled = sessions.cancel("bob");
        assert_eq!(
            cancelled.map(|preview| preview.direction),
            Some(Direction::Restore)
        );
        assert!(!sessions.is_pending("Bob"));
        assert!(sessions.cancel("Bob").is_none());
    }

    #[test]
    fn stale_previews_are_pruned_without_touching_fresh_ones() {
        let rows = vec![row(1, 10, Position::new(0, 64, 0))];
        let mut sessions = PreviewSessions::new();
        sessions.open("Alice", Direction::Rollback, plan(&rows), 100);
        sessions.open("Bob", Direction::Rollback, plan(&rows), 1_000);

        assert!(
            !sessions
                .peek("Alice")
                .expect("Alice")
                .is_expired(200, PREVIEW_TTL)
        );
        assert!(
            sessions
                .peek("Alice")
                .expect("Alice")
                .is_expired(1_001, PREVIEW_TTL)
        );

        let dropped = sessions.prune(1_001, PREVIEW_TTL);
        assert_eq!(dropped, 1);
        assert!(!sessions.is_pending("Alice"));
        assert!(sessions.is_pending("Bob"));
    }
}
