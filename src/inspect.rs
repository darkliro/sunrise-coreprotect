//! The click-driven inspector behind `/co i`.
//!
//! The command layer owns the listener: it asks [`Inspector::toggle`] on `/co i`, and on a click
//! it turns the click into an [`InspectTarget`] and reads that position through the pipeline.
//! This module is the pure part: the per-player toggle set, the position a click inspects, and
//! the `[time] user action block` lines with their page navigation.

use std::collections::HashSet;

use crate::store::BlockRow;
use crate::types::{Action, Position, Timestamp};

/// The default and maximum number of lines a page shows.
pub const DEFAULT_PAGE_SIZE: u32 = 8;
pub const MAX_PAGE_SIZE: u32 = 100;

/// Which mouse button the player used.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Click {
    /// Inspect the block the player looked at.
    Left,
    /// Inspect the block next to the clicked face, usually a container.
    Right,
}

/// The side of the clicked block a right click reaches through.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Face {
    Up,
    Down,
    North,
    South,
    East,
    West,
}

impl Face {
    /// The step from the clicked block to the one behind this face, in Minecraft's axes.
    pub const fn offset(self) -> (i32, i32, i32) {
        match self {
            Face::Up => (0, 1, 0),
            Face::Down => (0, -1, 0),
            Face::North => (0, 0, -1),
            Face::South => (0, 0, 1),
            Face::East => (1, 0, 0),
            Face::West => (-1, 0, 0),
        }
    }
}

/// Which log table the target is read from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lookup {
    /// `block_logs`, through the pipeline's `block_at`.
    Block,
    /// `container_logs`, through the pipeline's `containers_at`.
    Container,
}

/// The position and table one click inspects.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InspectTarget {
    pub position: Position,
    pub lookup: Lookup,
}

/// Turn a click into the position and table to read.
///
/// A left click inspects the clicked block itself. A right click inspects the block on the far
/// side of `face` (`pos + face`) and reads the container log there; the caller that knows the
/// block type may switch [`Lookup::Container`] back to [`Lookup::Block`] for a plain block.
pub fn inspect_target(origin: Position, click: Click, face: Face) -> InspectTarget {
    match click {
        Click::Left => InspectTarget {
            position: origin,
            lookup: Lookup::Block,
        },
        Click::Right => InspectTarget {
            position: offset(origin, face),
            lookup: Lookup::Container,
        },
    }
}

fn offset(pos: Position, face: Face) -> Position {
    let (dx, dy, dz) = face.offset();
    Position::new(
        pos.x.saturating_add(dx),
        pos.y.saturating_add(dy),
        pos.z.saturating_add(dz),
    )
}

/// The players who have `/co i` switched on, one case-insensitive name each.
#[derive(Clone, Debug, Default)]
pub struct Inspector {
    players: HashSet<String>,
}

impl Inspector {
    pub fn new() -> Self {
        Self::default()
    }

    /// Toggle `player` and return whether the inspector is now on.
    pub fn toggle(&mut self, player: &str) -> bool {
        let key = player_key(player);
        if key.is_empty() {
            return false;
        }
        if self.players.remove(&key) {
            false
        } else {
            self.players.insert(key);
            true
        }
    }

    /// Switch the inspector on, returning whether it was newly enabled.
    pub fn enable(&mut self, player: &str) -> bool {
        let key = player_key(player);
        !key.is_empty() && self.players.insert(key)
    }

    /// Switch the inspector off, returning whether it was on.
    pub fn disable(&mut self, player: &str) -> bool {
        self.players.remove(&player_key(player))
    }

    pub fn is_inspecting(&self, player: &str) -> bool {
        let key = player_key(player);
        !key.is_empty() && self.players.contains(&key)
    }

    pub fn len(&self) -> usize {
        self.players.len()
    }

    pub fn is_empty(&self) -> bool {
        self.players.is_empty()
    }

    pub fn clear(&mut self) {
        self.players.clear();
    }
}

fn player_key(player: &str) -> String {
    player.trim().to_ascii_lowercase()
}

/// The short verb an inspector line prints for `action`.
pub const fn action_label(action: Action) -> &'static str {
    match action {
        Action::BlockBreak => "broke",
        Action::BlockPlace => "placed",
        Action::BlockBucketEmpty => "emptied a bucket onto",
        Action::BlockBucketFill => "filled a bucket from",
        Action::BlockIgnite => "ignited",
        Action::BlockExplosion => "exploded",
        Action::BlockFire => "burned",
        Action::BlockPiston => "moved",
        Action::BlockGravity => "let fall",
        Action::BlockFluidFlow => "flowed over",
        Action::ContainerAdd => "added to",
        Action::ContainerRemove => "removed from",
        Action::EntityKill => "killed",
        Action::EntitySpawn => "spawned",
        Action::ItemAdd => "dropped",
        Action::ItemRemove => "picked up",
        Action::InventoryAdd => "stored",
        Action::InventoryRemove => "took",
        Action::EntityChangeBlock => "changed",
        Action::EntityPlace => "placed",
        Action::Chat => "said",
        Action::Command => "ran",
        Action::Sign => "wrote",
        Action::Click => "clicked",
        Action::SessionLogin => "logged in",
        Action::SessionLogout => "logged out",
        Action::Username => "renamed",
        Action::Unknown => "changed",
    }
}

/// `2h ago`, `5m ago`, `90s ago`: the age of a row at `now`.
pub fn humanize_age(now: Timestamp, timestamp: Timestamp) -> String {
    let seconds = now.saturating_sub(timestamp);
    if seconds <= 0 {
        return "now".to_owned();
    }
    if seconds < 60 {
        return format!("{seconds}s ago");
    }
    let minutes = seconds / 60;
    if minutes < 60 {
        return format!("{minutes}m ago");
    }
    let hours = minutes / 60;
    if hours < 24 {
        return format!("{hours}h ago");
    }
    let days = hours / 24;
    if days < 30 {
        return format!("{days}d ago");
    }
    let months = days / 30;
    if months < 12 {
        return format!("{months}mo ago");
    }
    format!("{}y ago", days / 365)
}

/// One `[time] user action block` inspector line.
pub fn format_line(
    now: Timestamp,
    timestamp: Timestamp,
    user: &str,
    action: Action,
    block: &str,
) -> String {
    format!(
        "[{}] {} {} {}",
        humanize_age(now, timestamp),
        user,
        action_label(action),
        block
    )
}

/// Format one block row; the state it became, or the one it replaced, is the block named.
pub fn format_row(row: &BlockRow, now: Timestamp) -> String {
    let block = row
        .new_mat
        .as_deref()
        .or(row.old_mat.as_deref())
        .unwrap_or("air");
    format_line(now, row.timestamp, &row.user, row.action, block)
}

/// One page of formatted lines and where it sits in the full result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PageView {
    pub page: u32,
    pub pages: u32,
    pub page_size: u32,
    pub total: usize,
    pub lines: Vec<String>,
}

impl PageView {
    pub fn has_previous(&self) -> bool {
        self.page > 1
    }

    pub fn has_next(&self) -> bool {
        self.page < self.pages
    }

    /// `Page 2/5 | prev: /co i page:1 | next: /co i page:3`, or `None` when there is one page.
    pub fn navigation(&self) -> Option<String> {
        if self.pages <= 1 {
            return None;
        }
        let mut parts = vec![format!("Page {}/{}", self.page, self.pages)];
        if self.has_previous() {
            parts.push(format!("prev: /co i page:{}", self.page - 1));
        }
        if self.has_next() {
            parts.push(format!("next: /co i page:{}", self.page + 1));
        }
        Some(parts.join(" | "))
    }
}

/// Format `rows` (already newest first) into one page, clamping `page` and `page_size`.
pub fn format_inspection(rows: &[BlockRow], now: Timestamp, page: u32, page_size: u32) -> PageView {
    let page_size = page_size.clamp(1, MAX_PAGE_SIZE);
    let total = rows.len();
    let pages = u32::try_from(total.div_ceil(page_size as usize))
        .unwrap_or(u32::MAX)
        .max(1);
    let page = page.max(1).min(pages);
    let start = (page - 1) as usize * page_size as usize;
    let end = (start + page_size as usize).min(total);
    let lines = rows
        .get(start..end)
        .unwrap_or(&[])
        .iter()
        .map(|row| format_row(row, now))
        .collect();
    PageView {
        page,
        pages,
        page_size,
        total,
        lines,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(timestamp: Timestamp, user: &str, action: Action, new: Option<&str>) -> BlockRow {
        BlockRow {
            id: 1,
            timestamp,
            user: user.to_owned(),
            world: "minecraft:overworld".to_owned(),
            pos: Position::new(0, 64, 0),
            action,
            old_mat: Some("minecraft:air".to_owned()),
            old_nbt: None,
            new_mat: new.map(str::to_owned),
            new_nbt: None,
            rolled_back: false,
        }
    }

    #[test]
    fn the_inspector_toggles_per_player_case_insensitively() {
        let mut inspector = Inspector::new();
        assert!(!inspector.is_inspecting("Alice"));
        assert!(inspector.toggle("Alice"));
        assert!(inspector.is_inspecting("alice"));
        assert!(!inspector.toggle("ALICE"));
        assert!(!inspector.is_inspecting("Alice"));

        assert!(inspector.enable("Bob"));
        assert!(!inspector.enable("bob"));
        assert!(inspector.disable("BOB"));
        assert!(!inspector.disable("Bob"));
        assert!(inspector.is_empty());

        // An empty name never becomes an inspector target.
        assert!(!inspector.toggle("  "));
        assert!(!inspector.enable(""));
    }

    #[test]
    fn a_left_click_reads_the_block_and_a_right_click_the_neighbour() {
        let origin = Position::new(10, 64, -5);
        let left = inspect_target(origin, Click::Left, Face::Up);
        assert_eq!(left.position, origin);
        assert_eq!(left.lookup, Lookup::Block);

        for (face, expected) in [
            (Face::Up, Position::new(10, 65, -5)),
            (Face::Down, Position::new(10, 63, -5)),
            (Face::North, Position::new(10, 64, -6)),
            (Face::South, Position::new(10, 64, -4)),
            (Face::East, Position::new(11, 64, -5)),
            (Face::West, Position::new(9, 64, -5)),
        ] {
            let right = inspect_target(origin, Click::Right, face);
            assert_eq!(right.position, expected, "{face:?}");
            assert_eq!(right.lookup, Lookup::Container);
        }
    }

    #[test]
    fn a_target_at_the_coordinate_edge_does_not_overflow() {
        let origin = Position::new(i32::MAX, i32::MIN, 0);
        let target = inspect_target(origin, Click::Right, Face::East);
        assert_eq!(target.position, Position::new(i32::MAX, i32::MIN, 0));
        let target = inspect_target(origin, Click::Right, Face::Up);
        assert_eq!(target.position, Position::new(i32::MAX, i32::MIN + 1, 0));
    }

    #[test]
    fn a_line_names_the_age_the_user_the_action_and_the_block() {
        let now = 1_000;
        let line = format_line(
            now,
            now - 3_600,
            "Alice",
            Action::BlockPlace,
            "minecraft:stone",
        );
        assert_eq!(line, "[1h ago] Alice placed minecraft:stone");

        let placed = row(now - 90, "Bob", Action::BlockBreak, Some("minecraft:dirt"));
        assert_eq!(
            format_row(&placed, now),
            "[1m ago] Bob broke minecraft:dirt"
        );

        // A row with no new material (broken to air) still names a block.
        let broken = row(now, "Bob", Action::BlockBreak, None);
        assert_eq!(format_row(&broken, now), "[now] Bob broke minecraft:air");
    }

    #[test]
    fn ages_step_through_seconds_minutes_hours_days_months_and_years() {
        let now = 40_000_000;
        assert_eq!(humanize_age(now, now + 10), "now");
        assert_eq!(humanize_age(now, now - 5), "5s ago");
        assert_eq!(humanize_age(now, now - 90), "1m ago");
        assert_eq!(humanize_age(now, now - 7_200), "2h ago");
        assert_eq!(humanize_age(now, now - 3 * 86_400), "3d ago");
        assert_eq!(humanize_age(now, now - 90 * 86_400), "3mo ago");
        assert_eq!(humanize_age(now, now - 800 * 86_400), "2y ago");
    }

    #[test]
    fn pagination_clamps_the_page_and_reports_navigation() {
        let now = 1_000;
        let rows: Vec<BlockRow> = (0..10)
            .map(|index| {
                row(
                    now - index,
                    "Alice",
                    Action::BlockPlace,
                    Some("minecraft:stone"),
                )
            })
            .collect();

        let first = format_inspection(&rows, now, 0, 4);
        assert_eq!(first.page, 1);
        assert_eq!(first.pages, 3);
        assert_eq!(first.total, 10);
        assert_eq!(first.lines.len(), 4);
        assert_eq!(
            first.navigation().as_deref(),
            Some("Page 1/3 | next: /co i page:2")
        );

        let middle = format_inspection(&rows, now, 2, 4);
        assert_eq!(middle.lines.len(), 4);
        assert_eq!(
            middle.navigation().as_deref(),
            Some("Page 2/3 | prev: /co i page:1 | next: /co i page:3")
        );

        let last = format_inspection(&rows, now, 99, 4);
        assert_eq!(last.page, 3);
        assert_eq!(last.lines.len(), 2);
        assert_eq!(
            last.navigation().as_deref(),
            Some("Page 3/3 | prev: /co i page:2")
        );
    }

    #[test]
    fn an_empty_or_single_page_result_has_no_navigation() {
        let view = format_inspection(&[], 1_000, 3, 0);
        assert_eq!((view.page, view.pages, view.total), (1, 1, 0));
        assert!(view.lines.is_empty());
        assert_eq!(view.navigation(), None);

        let rows = vec![row(
            900,
            "Alice",
            Action::BlockPlace,
            Some("minecraft:stone"),
        )];
        let view = format_inspection(&rows, 1_000, 1, 8);
        assert_eq!(view.pages, 1);
        assert_eq!(view.navigation(), None);
    }
}
