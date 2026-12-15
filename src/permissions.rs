//! CoreProtect permission parity over Sunrise's single op level.
//!
//! Sunrise has no permission-node registry: authorization is one `u8` per player. The faithful
//! equivalent of CoreProtect's `coreprotect.lookup.<family>` "negative permissions" is a table of
//! minimum levels ([`super::config::PermissionTable`]) resolved once per command into [`Levels`].
//!
//! Every read is gated two ways: the routed subcommand is checked against its [`Node`], and a
//! lookup additionally drops the [`Family`] tables the actor may not read. A family the user names
//! in `a:` is refused ([`apply_grants`] returns it), while an unfiltered lookup narrows to the
//! families that remain: denying `chat` never breaks a plain block lookup, as in CoreProtect.
//!
//! This module is pure: no game types and no I/O. The handler is the only boundary.

use super::config::{Node, PermissionLevel, PermissionTable};
use super::query::Filter;
use super::types::Action;

/// The level stored for a `"nobody"` key. Above any real op level, so no player reaches it; the
/// trusted server source is let through before any comparison.
const NOBODY: u8 = u8::MAX;

/// The number of configurable nodes, matching [`Node::ALL`].
const NODE_COUNT: usize = Node::ALL.len();

/// One resolved level table for a session: the staff level merged with the configured table.
///
/// Built by [`Levels::resolve`] once per command, then queried through [`Levels::allows`],
/// [`Levels::undo_level`] and [`Levels::family`]. `Copy` so no selector holds a borrow of the
/// config.
#[derive(Clone, Copy, Debug)]
pub struct Levels {
    /// The acting player's op level, or `None` for the trusted server source.
    staff: Option<u8>,
    /// The resolved level per [`Node`], in [`Node::ALL`] order.
    levels: [u8; NODE_COUNT],
}

impl Levels {
    /// Resolve the configured table against the acting player's staff level (2..=5);
    /// `None` is the trusted server source, which passes every level.
    ///
    /// An unset node inherits the staff level; an unset family inherits the resolved `lookup`
    /// level.
    pub fn resolve(table: &PermissionTable, staff: Option<u8>) -> Self {
        let base = staff.unwrap_or(0);
        let lookup = resolve_node(table, Node::Lookup, base);
        let mut levels = [0u8; NODE_COUNT];
        for node in Node::ALL {
            let level = if is_family(node) {
                match table.level_for(node) {
                    Some(PermissionLevel::Level(level)) => level,
                    Some(PermissionLevel::Nobody) => NOBODY,
                    None => lookup,
                }
            } else {
                resolve_node(table, node, base)
            };
            levels[slot(node)] = level;
        }
        Self { staff, levels }
    }

    /// Whether this session may use `node`. A `Nobody` level is refused for a player and allowed
    /// for the trusted source.
    pub fn allows(self, node: Node) -> bool {
        match self.staff {
            None => true,
            Some(staff) => staff >= self.levels[slot(node)],
        }
    }

    /// The level `/co undo` requires: `min(rollback, restore)`.
    pub fn undo_level(self) -> u8 {
        self.levels[slot(Node::Rollback)].min(self.levels[slot(Node::Restore)])
    }

    /// The lookup family level for `family` (an unset family inherits `lookup`).
    pub fn family(self, family: Family) -> u8 {
        self.levels[slot(family.config())]
    }

    /// Whether the trusted server source (console, functions, command blocks) is acting.
    pub fn trusted(self) -> bool {
        self.staff.is_none()
    }
}

/// The index of `node` in [`Node::ALL`].
///
/// This is a plain match rather than a search so the compiler refuses a new `Node` variant
/// until its slot is assigned, and so no production path can panic.
fn slot(node: Node) -> usize {
    match node {
        Node::Help => 0,
        Node::Inspect => 1,
        Node::Lookup => 2,
        Node::Near => 3,
        Node::Rollback => 4,
        Node::Restore => 5,
        Node::Purge => 6,
        Node::Reload => 7,
        Node::Status => 8,
        Node::Consumer => 9,
        Node::Give => 10,
        Node::Networking => 11,
        Node::Block => 12,
        Node::Chat => 13,
        Node::Command => 14,
        Node::Sign => 15,
        Node::Click => 16,
        Node::Container => 17,
        Node::Inventory => 18,
        Node::Item => 19,
        Node::Kill => 20,
        Node::Spawn => 21,
        Node::Session => 22,
        Node::Username => 23,
    }
}

/// Whether `node` is one of the lookup families, which inherit `lookup` when unset.
fn is_family(node: Node) -> bool {
    !matches!(
        node,
        Node::Help
            | Node::Inspect
            | Node::Lookup
            | Node::Near
            | Node::Rollback
            | Node::Restore
            | Node::Purge
            | Node::Reload
            | Node::Status
            | Node::Consumer
            | Node::Give
    )
}

/// One configured level, or the inherited base when the key is absent.
fn resolve_node(table: &PermissionTable, node: Node, base: u8) -> u8 {
    match (node, table.level_for(node)) {
        // CoreProtect's `coreprotect.give` defaults to `false` even under `*`: an unset key means
        // nobody, where every other node inherits the staff level.
        (Node::Give, None) => NOBODY,
        (_, Some(PermissionLevel::Level(level))) => level,
        (_, Some(PermissionLevel::Nobody)) => NOBODY,
        (_, None) => base,
    }
}

/// The single node `/co apply` requires for a pending preview: a restore preview needs only
/// `restore`, a rollback preview only `rollback`.
pub fn preview_node(restore: bool) -> Node {
    if restore {
        Node::Restore
    } else {
        Node::Rollback
    }
}

/// Whether a player at `staff` level may use `node`.
///
/// This is the command-layer rule shared with the plugin channel: an explicit host grant wins;
/// otherwise the level table decides, and a non-operator reaches a node only when the table names
/// it explicitly (so level-0 inheritance never silently grants an unset node).
pub fn player_allows(table: &PermissionTable, staff: u8, explicit: bool, node: Node) -> bool {
    if explicit {
        return true;
    }
    let levels = Levels::resolve(table, Some(staff));
    if staff >= 4 {
        levels.allows(node)
    } else {
        table.level_for(node).is_some() && levels.allows(node)
    }
}

/// A CoreProtect lookup family: the group the `coreprotect.lookup.<family>` child names.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Family {
    /// Break, place, bucket, ignite, explosion, fire, piston, gravity, fluid and entity block rows.
    Block,
    /// Chat messages.
    Chat,
    /// Commands a player ran.
    Command,
    /// Sign text.
    Sign,
    /// Player interactions logged as clicks.
    Click,
    /// Container rows.
    Container,
    /// Player inventory rows.
    Inventory,
    /// Dropped and picked-up items.
    Item,
    /// Entity kills.
    Kill,
    /// Entity spawns.
    Spawn,
    /// Player logins and logouts.
    Session,
    /// Username changes.
    Username,
}

/// Every action of the block family: the block-table actions plus the entity table's block rows
/// (an entity change or place is a block change in CoreProtect's lookup).
const BLOCK_ACTIONS: &[Action] = &[
    Action::BlockBreak,
    Action::BlockPlace,
    Action::BlockBucketEmpty,
    Action::BlockBucketFill,
    Action::BlockIgnite,
    Action::BlockExplosion,
    Action::BlockFire,
    Action::BlockPiston,
    Action::BlockGravity,
    Action::BlockFluidFlow,
    Action::EntityChangeBlock,
    Action::EntityPlace,
];

impl Family {
    /// Every family, in table order. [`apply_grants`] walks this list.
    pub const ALL: [Self; 12] = [
        Self::Block,
        Self::Chat,
        Self::Command,
        Self::Sign,
        Self::Click,
        Self::Container,
        Self::Inventory,
        Self::Item,
        Self::Kill,
        Self::Spawn,
        Self::Session,
        Self::Username,
    ];

    /// The CoreProtect family an action belongs to.
    ///
    /// `EntityChangeBlock` and `EntityPlace` are block rows even though they live in the entity
    /// table (CoreProtect's `lookup.block`), which is why they do not follow [`Action::table`].
    pub fn of(action: Action) -> Self {
        match action {
            Action::BlockBreak
            | Action::BlockPlace
            | Action::BlockBucketEmpty
            | Action::BlockBucketFill
            | Action::BlockIgnite
            | Action::BlockExplosion
            | Action::BlockFire
            | Action::BlockPiston
            | Action::BlockGravity
            | Action::BlockFluidFlow
            | Action::EntityChangeBlock
            | Action::EntityPlace
            | Action::Unknown => Self::Block,
            Action::Chat => Self::Chat,
            Action::Command => Self::Command,
            Action::Sign => Self::Sign,
            Action::Click => Self::Click,
            Action::ContainerAdd | Action::ContainerRemove => Self::Container,
            Action::InventoryAdd | Action::InventoryRemove => Self::Inventory,
            Action::ItemAdd | Action::ItemRemove => Self::Item,
            Action::EntityKill => Self::Kill,
            Action::EntitySpawn => Self::Spawn,
            Action::SessionLogin | Action::SessionLogout => Self::Session,
            Action::Username => Self::Username,
        }
    }

    /// The `a:` name for messages.
    pub fn keyword(self) -> &'static str {
        match self {
            Self::Block => "block",
            Self::Chat => "chat",
            Self::Command => "command",
            Self::Sign => "sign",
            Self::Click => "click",
            Self::Container => "container",
            Self::Inventory => "inventory",
            Self::Item => "item",
            Self::Kill => "kill",
            Self::Spawn => "spawn",
            Self::Session => "session",
            Self::Username => "username",
        }
    }

    /// Every action in the family. The slices are disjoint and cover every [`Action`] but
    /// [`Action::Unknown`].
    pub fn actions(self) -> &'static [Action] {
        match self {
            Self::Block => BLOCK_ACTIONS,
            Self::Chat => &[Action::Chat],
            Self::Command => &[Action::Command],
            Self::Sign => &[Action::Sign],
            Self::Click => &[Action::Click],
            Self::Container => &[Action::ContainerAdd, Action::ContainerRemove],
            Self::Inventory => &[Action::InventoryAdd, Action::InventoryRemove],
            Self::Item => &[Action::ItemAdd, Action::ItemRemove],
            Self::Kill => &[Action::EntityKill],
            Self::Spawn => &[Action::EntitySpawn],
            Self::Session => &[Action::SessionLogin, Action::SessionLogout],
            Self::Username => &[Action::Username],
        }
    }

    /// The schema's [`Node`] for this family, used to look up its configured level.
    pub fn config(self) -> Node {
        match self {
            Self::Block => Node::Block,
            Self::Chat => Node::Chat,
            Self::Command => Node::Command,
            Self::Sign => Node::Sign,
            Self::Click => Node::Click,
            Self::Container => Node::Container,
            Self::Inventory => Node::Inventory,
            Self::Item => Node::Item,
            Self::Kill => Node::Kill,
            Self::Spawn => Node::Spawn,
            Self::Session => Node::Session,
            Self::Username => Node::Username,
        }
    }
}

impl Node {
    /// The node a routed `/co` subcommand names, given the id after `coreprotect.co.`.
    ///
    /// `inspect.page` maps to `Inspect`; `undo` has no node of its own and returns `None` (the
    /// handler uses [`Levels::undo_level`] for it).
    pub fn from_id(id: &str) -> Option<Self> {
        match id {
            "help" => Some(Self::Help),
            "inspect" | "inspect.page" | "i" => Some(Self::Inspect),
            "lookup" | "l" => Some(Self::Lookup),
            "near" => Some(Self::Near),
            "rollback" | "rb" => Some(Self::Rollback),
            "restore" | "rs" => Some(Self::Restore),
            "purge" => Some(Self::Purge),
            "reload" => Some(Self::Reload),
            "status" => Some(Self::Status),
            "consumer" => Some(Self::Consumer),
            "give" => Some(Self::Give),
            _ => None,
        }
    }
}

/// Apply the actor's lookup grants to `filter`.
///
/// The trusted server source ([`None`]) passes every level. Otherwise, for each family the actor
/// may not read:
///
/// - if the user explicitly named that family in `a:`, the read is refused with the family;
/// - otherwise every action of the family joins [`Filter::excluded_actions`], which the store's
///   SQL and [`super::query`]'s row matcher already honour, so the family can never be read.
///
/// An explicit `a:!family` is not double-counted: actions already excluded stay once.
pub fn apply_grants(filter: &mut Filter, levels: Levels, actor: Option<u8>) -> Result<(), Family> {
    if actor.is_none() {
        return Ok(());
    }
    for family in Family::ALL {
        if levels.allows(family.config()) {
            continue;
        }
        let actions = family.actions();
        if filter.explicit_actions && actions.iter().any(|action| filter.actions.contains(action)) {
            return Err(family);
        }
        for action in actions {
            if !filter.excluded_actions.contains(action) {
                filter.excluded_actions.push(*action);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::parse_filter;

    const NOW: i64 = 1_700_000_000;

    fn parse_table(toml: &str) -> PermissionTable {
        toml::from_str(toml).unwrap()
    }

    #[test]
    fn every_node_maps_to_its_own_all_slot() {
        for (index, node) in Node::ALL.iter().enumerate() {
            assert_eq!(slot(*node), index, "{node:?} is in the wrong slot");
        }
    }

    #[test]
    fn player_allows_uses_the_table_and_the_non_op_explicit_rule() {
        let table = PermissionTable::default();
        assert!(player_allows(&table, 4, true, Node::Networking));
        assert!(player_allows(&table, 4, false, Node::Networking));
        assert!(!player_allows(&table, 0, false, Node::Networking));

        let table = PermissionTable {
            networking: Some(PermissionLevel::Level(3)),
            ..PermissionTable::default()
        };
        assert!(player_allows(&table, 3, false, Node::Networking));
        assert!(!player_allows(&table, 2, false, Node::Networking));
        assert!(player_allows(&table, 2, true, Node::Networking));
    }

    #[test]
    fn defaults_with_a_staff_level_of_two_allow_everything_but_give() {
        let levels = Levels::resolve(&PermissionTable::default(), Some(2));
        for node in Node::ALL {
            if node == Node::Give {
                // `give` is CoreProtect's one node whose default is false even for an operator.
                assert!(!levels.allows(node), "give is allowed by the default table");
                continue;
            }
            assert!(
                levels.allows(node),
                "{node:?} is denied by the default table"
            );
        }
        for family in Family::ALL {
            assert_eq!(levels.family(family), 2);
        }
    }

    #[test]
    fn give_is_nobody_by_default_and_the_trusted_source_keeps_it() {
        // CoreProtect's `coreprotect.give` defaults to false even under `*`.
        assert!(!Levels::resolve(&PermissionTable::default(), Some(4)).allows(Node::Give));
        assert!(Levels::resolve(&PermissionTable::default(), None).allows(Node::Give));
        // An explicit key is still honoured, so a moderator can be granted the node by level.
        let table = parse_table("give = 3\n");
        assert!(Levels::resolve(&table, Some(3)).allows(Node::Give));
        assert!(!Levels::resolve(&table, Some(2)).allows(Node::Give));
    }

    #[test]
    fn one_family_above_the_staff_level_denies_only_that_family() {
        let table = parse_table("lookup = 2\n[families]\nchat = 3\n");
        let levels = Levels::resolve(&table, Some(2));
        assert!(!levels.allows(Node::Chat));
        assert_eq!(levels.family(Family::Chat), 3);
        for family in Family::ALL {
            if family != Family::Chat {
                assert!(
                    levels.allows(family.config()),
                    "{family:?} must stay allowed"
                );
                assert_eq!(levels.family(family), 2, "{family:?} inherits lookup");
            }
        }
    }

    #[test]
    fn nobody_denies_the_node_for_a_player_and_allows_it_for_the_trusted_source() {
        let table = parse_table("help = \"nobody\"\n");
        assert!(!Levels::resolve(&table, Some(5)).allows(Node::Help));
        assert!(Levels::resolve(&table, None).allows(Node::Help));
    }

    #[test]
    fn undo_level_is_the_minimum_of_rollback_and_restore() {
        let table = parse_table("rollback = 3\nrestore = 2\n");
        assert_eq!(Levels::resolve(&table, Some(2)).undo_level(), 2);

        // A `nobody` restore leaves the rollback level in charge.
        let table = parse_table("rollback = 3\nrestore = \"nobody\"\n");
        assert_eq!(Levels::resolve(&table, Some(2)).undo_level(), 3);

        // Unset keys inherit the staff level, so an operator may undo.
        assert_eq!(
            Levels::resolve(&PermissionTable::default(), Some(2)).undo_level(),
            2
        );
    }

    #[test]
    fn an_explicit_denied_family_is_refused_by_name() {
        let table = parse_table("[families]\nchat = 3\n");
        let levels = Levels::resolve(&table, Some(2));
        let mut filter = parse_filter("a:chat", NOW).unwrap();
        assert_eq!(
            apply_grants(&mut filter, levels, Some(2)),
            Err(Family::Chat)
        );
    }

    #[test]
    fn an_unfiltered_lookup_narrows_out_a_denied_family() {
        let table = parse_table("[families]\nchat = 3\n");
        let levels = Levels::resolve(&table, Some(2));
        let mut filter = parse_filter("u:Alice", NOW).unwrap();
        assert_eq!(apply_grants(&mut filter, levels, Some(2)), Ok(()));
        assert!(filter.excluded_actions.contains(&Action::Chat));
        assert!(!filter.excluded_actions.contains(&Action::BlockBreak));
    }

    #[test]
    fn an_explicit_allowed_family_still_narrows_a_denied_one() {
        let table = parse_table("[families]\nchat = 3\n");
        let levels = Levels::resolve(&table, Some(2));
        let mut filter = parse_filter("a:block", NOW).unwrap();
        assert_eq!(apply_grants(&mut filter, levels, Some(2)), Ok(()));
        assert_eq!(filter.actions, Action::BLOCK_ACTIONS.to_vec());
        assert!(filter.excluded_actions.contains(&Action::Chat));
    }

    #[test]
    fn an_explicit_exclusion_is_not_double_counted() {
        let table = parse_table("[families]\nchat = 3\n");
        let levels = Levels::resolve(&table, Some(2));
        let mut filter = parse_filter("a:!chat", NOW).unwrap();
        assert_eq!(apply_grants(&mut filter, levels, Some(2)), Ok(()));
        assert_eq!(
            filter
                .excluded_actions
                .iter()
                .filter(|action| **action == Action::Chat)
                .count(),
            1
        );
    }

    #[test]
    fn the_trusted_source_keeps_every_family() {
        let table = parse_table("[families]\nchat = \"nobody\"\n");
        let levels = Levels::resolve(&table, None);
        let mut filter = Filter::default();
        assert_eq!(apply_grants(&mut filter, levels, None), Ok(()));
        assert!(filter.excluded_actions.is_empty());
    }

    #[test]
    fn every_action_but_unknown_has_exactly_one_family() {
        const ALL_ACTIONS: &[Action] = &[
            Action::BlockBreak,
            Action::BlockPlace,
            Action::BlockBucketEmpty,
            Action::BlockBucketFill,
            Action::BlockIgnite,
            Action::BlockExplosion,
            Action::BlockFire,
            Action::BlockPiston,
            Action::BlockGravity,
            Action::BlockFluidFlow,
            Action::ContainerAdd,
            Action::ContainerRemove,
            Action::EntityKill,
            Action::EntitySpawn,
            Action::ItemAdd,
            Action::ItemRemove,
            Action::InventoryAdd,
            Action::InventoryRemove,
            Action::EntityChangeBlock,
            Action::EntityPlace,
            Action::Chat,
            Action::Command,
            Action::Sign,
            Action::Click,
            Action::SessionLogin,
            Action::SessionLogout,
            Action::Username,
        ];

        let mut seen = Vec::new();
        for family in Family::ALL {
            for action in family.actions() {
                assert_eq!(Family::of(*action), family, "{action:?} is misfiled");
                assert!(!seen.contains(action), "{action:?} appears in two families");
                seen.push(*action);
            }
        }
        for action in ALL_ACTIONS {
            assert!(seen.contains(action), "{action:?} has no family");
        }
        assert_eq!(seen.len(), ALL_ACTIONS.len());
    }

    #[test]
    fn entity_block_rows_belong_to_the_block_family() {
        assert_eq!(Family::of(Action::EntityChangeBlock), Family::Block);
        assert_eq!(Family::of(Action::EntityPlace), Family::Block);
        assert_eq!(Family::of(Action::EntityKill), Family::Kill);
        assert_eq!(Family::of(Action::EntitySpawn), Family::Spawn);
        assert_eq!(Family::of(Action::Username), Family::Username);
    }

    #[test]
    fn every_routed_leaf_id_maps_to_its_node() {
        for (id, node) in [
            ("help", Node::Help),
            ("inspect", Node::Inspect),
            ("inspect.page", Node::Inspect),
            ("lookup", Node::Lookup),
            ("near", Node::Near),
            ("rollback", Node::Rollback),
            ("restore", Node::Restore),
            ("purge", Node::Purge),
            ("reload", Node::Reload),
            ("status", Node::Status),
            ("consumer", Node::Consumer),
            ("give", Node::Give),
        ] {
            assert_eq!(Node::from_id(id), Some(node), "{id}");
        }
        assert_eq!(Node::from_id("undo"), None);
        assert_eq!(Node::from_id("bogus"), None);
    }

    #[test]
    fn keywords_name_the_coreprotect_family() {
        assert_eq!(Family::Block.keyword(), "block");
        assert_eq!(Family::Username.keyword(), "username");
        assert_eq!(Family::Kill.keyword(), "kill");
        assert_eq!(Family::Spawn.keyword(), "spawn");
    }
    #[test]
    fn apply_preview_requires_only_its_own_direction_node() {
        assert_eq!(preview_node(false), Node::Rollback);
        assert_eq!(preview_node(true), Node::Restore);
    }
}
