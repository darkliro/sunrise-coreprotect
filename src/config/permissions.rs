//! The `[coreprotect.permissions]` table: one minimum op level per `/co` node and lookup
//! family.
//!
//! Sunrise has no permission-node registry; authorization is one `u8` per player. The faithful
//! equivalent is a table of minimum levels: a node with no key inherits
//! `anticheat.staff.permission`, and a family with no key inherits the resolved `lookup` level.
//! `"nobody"` is how a key denies everyone, and `give` means nobody when unset too, which is how
//! CoreProtect's `give: false` is expressed. A node level below 2 is refused: `/co` itself stays a
//! gamemaster command.

use std::fmt;

use serde::de::{self, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// A minimum server op level: `2` through `5`, or nobody.
///
/// TOML accepts either the integer form (`inspect = 3`) or the string `"nobody"`. Anything else,
/// including `0`, `1`, `6` and `"op"`, is a parse error naming the key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PermissionLevel {
    /// Players at this op level or above may run the node or read the family.
    Level(u8),
    /// No player may run the node or read the family. The trusted server source still can.
    Nobody,
}

impl Serialize for PermissionLevel {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Level(level) => serializer.serialize_u8(*level),
            Self::Nobody => serializer.serialize_str("nobody"),
        }
    }
}

impl<'de> Deserialize<'de> for PermissionLevel {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct LevelVisitor;

        impl Visitor<'_> for LevelVisitor {
            type Value = PermissionLevel;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a permission level 2 to 5, or the string \"nobody\"")
            }

            fn visit_u64<E: de::Error>(self, value: u64) -> Result<Self::Value, E> {
                let level = u8::try_from(value)
                    .map_err(|_| E::invalid_value(de::Unexpected::Unsigned(value), &self))?;
                if (2..=5).contains(&level) {
                    Ok(PermissionLevel::Level(level))
                } else {
                    Err(E::invalid_value(de::Unexpected::Unsigned(value), &self))
                }
            }

            fn visit_i64<E: de::Error>(self, value: i64) -> Result<Self::Value, E> {
                let level = u8::try_from(value)
                    .map_err(|_| E::invalid_value(de::Unexpected::Signed(value), &self))?;
                if (2..=5).contains(&level) {
                    Ok(PermissionLevel::Level(level))
                } else {
                    Err(E::invalid_value(de::Unexpected::Signed(value), &self))
                }
            }

            fn visit_str<E: de::Error>(self, value: &str) -> Result<Self::Value, E> {
                if value == "nobody" {
                    Ok(PermissionLevel::Nobody)
                } else {
                    Err(E::invalid_value(de::Unexpected::Str(value), &self))
                }
            }
        }

        deserializer.deserialize_any(LevelVisitor)
    }
}

/// A configurable `/co` node or lookup family.
///
/// The variants are exactly the rows of the permission table that have a key. The `/co` root is
/// fixed at gamemasters, `undo` derives `min(rollback, restore)`, and `tp` gets a variant when its
/// command lands, not before.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Node {
    /// `/co help`.
    Help,
    /// `/co inspect` and its page variant.
    Inspect,
    /// `/co lookup`.
    Lookup,
    /// `/co near`.
    Near,
    /// `/co rollback`.
    Rollback,
    /// `/co restore`.
    Restore,
    /// `/co purge`.
    Purge,
    /// `/co reload`.
    Reload,
    /// `/co status`.
    Status,
    /// `/co consumer`, the pipeline's pause/resume switch.
    Consumer,
    /// `/co give`. Unlike every other node, an unset key means nobody: CoreProtect's
    /// `coreprotect.give` defaults to `false` even for an operator under `*`.
    Give,
    /// The `coreprotect.networking` client-mod handshake, resolved like the command nodes.
    Networking,
    /// Block rows: break, place, bucket, ignite, explosion, fire, piston, gravity and fluid.
    Block,
    /// Chat messages.
    Chat,
    /// Commands a player ran.
    Command,
    /// Sign text.
    Sign,
    /// Player interactions that are logged as clicks.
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

impl Node {
    /// Every node with a config key, in table order.
    pub const ALL: [Self; 24] = [
        Self::Help,
        Self::Inspect,
        Self::Lookup,
        Self::Near,
        Self::Rollback,
        Self::Restore,
        Self::Purge,
        Self::Reload,
        Self::Status,
        Self::Consumer,
        Self::Give,
        Self::Networking,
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

    /// The key's path below `[coreprotect.permissions]`, as used in an error message.
    pub fn key(self) -> &'static str {
        match self {
            Self::Help => "help",
            Self::Inspect => "inspect",
            Self::Lookup => "lookup",
            Self::Near => "near",
            Self::Rollback => "rollback",
            Self::Restore => "restore",
            Self::Purge => "purge",
            Self::Reload => "reload",
            Self::Status => "status",
            Self::Consumer => "consumer",
            Self::Give => "give",
            Self::Networking => "networking",
            Self::Block => "families.block",
            Self::Chat => "families.chat",
            Self::Command => "families.command",
            Self::Sign => "families.sign",
            Self::Click => "families.click",
            Self::Container => "families.container",
            Self::Inventory => "families.inventory",
            Self::Item => "families.item",
            Self::Kill => "families.kill",
            Self::Spawn => "families.spawn",
            Self::Session => "families.session",
            Self::Username => "families.username",
        }
    }
}

/// The `[coreprotect.permissions.families]` table: one level per lookup family.
///
/// A family above the resolved `lookup` level is removed from an unfiltered lookup and refused
/// when the user names it in `a:`.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct FamilyTable {
    /// Block, bucket, ignite, explosion, fire, piston, gravity and fluid rows.
    pub block: Option<PermissionLevel>,
    /// Chat messages.
    pub chat: Option<PermissionLevel>,
    /// Commands a player ran.
    pub command: Option<PermissionLevel>,
    /// Sign text.
    pub sign: Option<PermissionLevel>,
    /// Player interactions.
    pub click: Option<PermissionLevel>,
    /// Container rows.
    pub container: Option<PermissionLevel>,
    /// Player inventory rows.
    pub inventory: Option<PermissionLevel>,
    /// Dropped and picked-up items.
    pub item: Option<PermissionLevel>,
    /// Entity kills.
    pub kill: Option<PermissionLevel>,
    /// Entity spawns.
    pub spawn: Option<PermissionLevel>,
    /// Player logins and logouts.
    pub session: Option<PermissionLevel>,
    /// Username changes.
    pub username: Option<PermissionLevel>,
}

/// The `[coreprotect.permissions]` table.
///
/// Every key is optional and defaults to `None`, so a file without the table behaves exactly like
/// today's staff gate.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct PermissionTable {
    /// `/co help`.
    pub help: Option<PermissionLevel>,
    /// `/co inspect`.
    pub inspect: Option<PermissionLevel>,
    /// `/co lookup`.
    pub lookup: Option<PermissionLevel>,
    /// `/co near`.
    pub near: Option<PermissionLevel>,
    /// `/co rollback`.
    pub rollback: Option<PermissionLevel>,
    /// `/co restore`.
    pub restore: Option<PermissionLevel>,
    /// `/co purge`.
    pub purge: Option<PermissionLevel>,
    /// `/co reload`.
    pub reload: Option<PermissionLevel>,
    /// `/co status`.
    pub status: Option<PermissionLevel>,
    /// `/co consumer`.
    pub consumer: Option<PermissionLevel>,
    /// `/co give`.
    pub give: Option<PermissionLevel>,
    /// The `coreprotect.networking` client-mod handshake.
    pub networking: Option<PermissionLevel>,
    /// Per-family lookup levels.
    pub families: FamilyTable,
}

impl PermissionTable {
    /// The level set for `node`, or `None` when the key is absent and the caller inherits.
    pub fn level_for(&self, node: Node) -> Option<PermissionLevel> {
        match node {
            Node::Help => self.help,
            Node::Inspect => self.inspect,
            Node::Lookup => self.lookup,
            Node::Near => self.near,
            Node::Rollback => self.rollback,
            Node::Restore => self.restore,
            Node::Purge => self.purge,
            Node::Reload => self.reload,
            Node::Status => self.status,
            Node::Consumer => self.consumer,
            Node::Give => self.give,
            Node::Networking => self.networking,
            Node::Block => self.families.block,
            Node::Chat => self.families.chat,
            Node::Command => self.families.command,
            Node::Sign => self.families.sign,
            Node::Click => self.families.click,
            Node::Container => self.families.container,
            Node::Inventory => self.families.inventory,
            Node::Item => self.families.item,
            Node::Kill => self.families.kill,
            Node::Spawn => self.families.spawn,
            Node::Session => self.families.session,
            Node::Username => self.families.username,
        }
    }

    /// Refuses a level the permission model cannot express.
    ///
    /// Deserialization already accepts only `2..=5` or `"nobody"`; this also catches a table
    /// built in code. The returned message names the offending key;
    /// [`super::CoreProtectConfig::check`] prefixes it with `coreprotect.`.
    pub fn validate(&self) -> Result<(), String> {
        for node in Node::ALL {
            if let Some(PermissionLevel::Level(level)) = self.level_for(node)
                && !(2..=5).contains(&level)
            {
                return Err(format!(
                    "permissions.{} must be 2 to 5 or \"nobody\"",
                    node.key()
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_defaults_leave_every_key_unset() {
        let table = PermissionTable::default();
        for node in Node::ALL {
            assert_eq!(table.level_for(node), None, "{node:?} has a default level");
        }
        assert!(table.validate().is_ok());
    }

    #[test]
    fn nobody_parses_for_a_node_and_a_family() {
        let table: PermissionTable =
            toml::from_str("help = \"nobody\"\n[families]\nchat = \"nobody\"\n").unwrap();
        assert_eq!(table.level_for(Node::Help), Some(PermissionLevel::Nobody));
        assert_eq!(table.level_for(Node::Chat), Some(PermissionLevel::Nobody));
    }

    #[test]
    fn only_two_through_five_and_nobody_are_accepted() {
        for level in 2..=5 {
            let table: PermissionTable = toml::from_str(&format!("inspect = {level}\n")).unwrap();
            assert_eq!(
                table.level_for(Node::Inspect),
                Some(PermissionLevel::Level(level))
            );
        }
        for level in [0, 1, 6, 7] {
            assert!(
                toml::from_str::<PermissionTable>(&format!("inspect = {level}\n")).is_err(),
                "level {level} was accepted"
            );
        }
        assert!(toml::from_str::<PermissionTable>("inspect = \"op\"\n").is_err());
    }

    #[test]
    fn level_for_returns_the_value_the_table_set() {
        let table: PermissionTable =
            toml::from_str("inspect = 3\nlookup = 2\n[families]\nblock = 4\nchat = 3\n").unwrap();
        assert_eq!(
            table.level_for(Node::Inspect),
            Some(PermissionLevel::Level(3))
        );
        assert_eq!(
            table.level_for(Node::Lookup),
            Some(PermissionLevel::Level(2))
        );
        assert_eq!(
            table.level_for(Node::Block),
            Some(PermissionLevel::Level(4))
        );
        assert_eq!(table.level_for(Node::Chat), Some(PermissionLevel::Level(3)));
        assert_eq!(table.level_for(Node::Sign), None);
    }

    #[test]
    fn a_level_built_in_code_is_refused_by_name() {
        let table = PermissionTable {
            help: Some(PermissionLevel::Level(1)),
            ..PermissionTable::default()
        };
        let error = table.validate().unwrap_err();
        assert!(error.contains("permissions.help"), "{error}");

        let table = PermissionTable {
            families: FamilyTable {
                chat: Some(PermissionLevel::Level(6)),
                ..FamilyTable::default()
            },
            ..PermissionTable::default()
        };
        let error = table.validate().unwrap_err();
        assert!(error.contains("permissions.families.chat"), "{error}");
    }

    #[test]
    fn a_level_round_trips_through_serde() {
        let table: PermissionTable =
            toml::from_str("inspect = 3\nrollback = \"nobody\"\n[families]\nchat = 2\n").unwrap();
        let text = toml::to_string(&table).unwrap();
        let parsed: PermissionTable = toml::from_str(&text).unwrap();
        assert_eq!(parsed, table);
        assert!(text.contains("nobody"), "{text}");
    }
}
