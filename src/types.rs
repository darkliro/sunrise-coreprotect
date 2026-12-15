//! The records the logging engine stores and the vocabulary its rows share.
//!
//! A record carries the names the game has (a UUID string, a level id, a block or item id); the
//! store interns them into the compact ids SQLite indexes. Timestamps are Unix seconds.

use std::time::{SystemTime, UNIX_EPOCH};

/// A player, interned as a `u32`.
pub type UserId = u32;
/// A block or item id, interned as a `u16`.
pub type MaterialId = u16;
/// A level id, interned as a `u8`.
pub type WorldId = u8;
/// A row id in one of the log tables.
pub type RecordId = i64;
/// Unix seconds.
pub type Timestamp = i64;

/// A block position in the level the record names.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Position {
    pub x: i32,
    pub y: i32,
    pub z: i32,
}

impl Position {
    pub const fn new(x: i32, y: i32, z: i32) -> Self {
        Self { x, y, z }
    }

    /// The chunk this position belongs to, as `(x >> 4, z >> 4)`.
    pub const fn chunk(self) -> (i32, i32) {
        (self.x >> 4, self.z >> 4)
    }
}

/// What a log row records. The numeric code is what SQLite stores, so it must stay stable.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(u8)]
pub enum Action {
    Unknown = 0,
    BlockBreak = 1,
    BlockPlace = 2,
    BlockBucketEmpty = 3,
    BlockBucketFill = 4,
    BlockIgnite = 5,
    BlockExplosion = 6,
    BlockFire = 7,
    BlockPiston = 8,
    BlockGravity = 9,
    BlockFluidFlow = 10,
    ContainerAdd = 11,
    ContainerRemove = 12,
    EntityKill = 13,
    EntitySpawn = 14,
    ItemAdd = 30,
    ItemRemove = 31,
    InventoryAdd = 32,
    InventoryRemove = 33,
    EntityChangeBlock = 42,
    EntityPlace = 43,
    Chat = 50,
    Command = 51,
    Sign = 52,
    Click = 53,
    SessionLogin = 60,
    SessionLogout = 61,
    Username = 62,
}

/// The log table one family of actions writes its rows to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Table {
    Block,
    Container,
    Entity,
    Message,
    Item,
    Session,
    Username,
}

/// The names CoreProtect uses for events no player caused. A `#` prefix marks any other pseudo
/// user too (`#tnt`, `#creeper`, ...), so a moderator can filter on them like on a player.
pub const PSEUDO_USERS: &[&str] = &[
    "#tnt",
    "#creeper",
    "#explosion",
    "#fire",
    "#gravity",
    "#piston",
    "#liquid",
    "#hopper",
    "#dispenser",
    "#bucket",
    "#environment",
    "#unknown",
];

/// Whether `name` names an environment event rather than a player: a leading `#` or a known
/// pseudo user, case-insensitively.
pub fn is_pseudo_user(name: &str) -> bool {
    let name = name.trim();
    name.starts_with('#')
        || PSEUDO_USERS
            .iter()
            .any(|known| known.eq_ignore_ascii_case(name))
}

impl Action {
    /// Every action CoreProtect groups as a block action: the block-changing ones, and a
    /// player's interaction with a block (a click, stored as a block row).
    pub const BLOCK_ACTIONS: [Action; 11] = [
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
        Action::Click,
    ];
    /// Every action that changes a container.
    pub const CONTAINER_ACTIONS: [Action; 2] = [Action::ContainerAdd, Action::ContainerRemove];
    /// Every action that changes an entity.
    pub const ENTITY_ACTIONS: [Action; 2] = [Action::EntityKill, Action::EntitySpawn];
    /// Every action an entity performs on a block (`#entity` bars these too).
    pub const ENTITY_BLOCK_ACTIONS: [Action; 2] = [Action::EntityChangeBlock, Action::EntityPlace];
    /// Every action a player writes into chat, a command or a sign.
    pub const MESSAGE_ACTIONS: [Action; 3] = [Action::Chat, Action::Command, Action::Sign];
    /// Every item movement a player causes outside a container.
    pub const ITEM_ACTIONS: [Action; 4] = [
        Action::ItemAdd,
        Action::ItemRemove,
        Action::InventoryAdd,
        Action::InventoryRemove,
    ];
    /// Every session or name event.
    pub const SESSION_ACTIONS: [Action; 3] = [
        Action::SessionLogin,
        Action::SessionLogout,
        Action::Username,
    ];

    pub const fn code(self) -> u8 {
        self as u8
    }

    /// The table this action's rows live in. An unknown or block action reads `block_logs`.
    pub const fn table(self) -> Table {
        match self {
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
            // An interaction stores a block row: CoreProtect keeps it with the block rows so
            // `/co i` and `a:block` see it.
            | Action::Click => Table::Block,
            Action::ContainerAdd | Action::ContainerRemove => Table::Container,
            Action::EntityKill
            | Action::EntitySpawn
            | Action::EntityChangeBlock
            | Action::EntityPlace => Table::Entity,
            Action::Chat | Action::Command | Action::Sign => Table::Message,
            Action::ItemAdd
            | Action::ItemRemove
            | Action::InventoryAdd
            | Action::InventoryRemove => Table::Item,
            Action::SessionLogin | Action::SessionLogout | Action::Username => Table::Session,
            Action::Unknown => Table::Block,
        }
    }

    pub const fn from_code(code: u8) -> Self {
        match code {
            1 => Action::BlockBreak,
            2 => Action::BlockPlace,
            3 => Action::BlockBucketEmpty,
            4 => Action::BlockBucketFill,
            5 => Action::BlockIgnite,
            6 => Action::BlockExplosion,
            7 => Action::BlockFire,
            8 => Action::BlockPiston,
            9 => Action::BlockGravity,
            10 => Action::BlockFluidFlow,
            11 => Action::ContainerAdd,
            12 => Action::ContainerRemove,
            13 => Action::EntityKill,
            14 => Action::EntitySpawn,
            30 => Action::ItemAdd,
            31 => Action::ItemRemove,
            32 => Action::InventoryAdd,
            33 => Action::InventoryRemove,
            42 => Action::EntityChangeBlock,
            43 => Action::EntityPlace,
            50 => Action::Chat,
            51 => Action::Command,
            52 => Action::Sign,
            53 => Action::Click,
            60 => Action::SessionLogin,
            61 => Action::SessionLogout,
            62 => Action::Username,
            _ => Action::Unknown,
        }
    }

    /// The stable keyword `/co` filters and chat lines use.
    pub const fn keyword(self) -> &'static str {
        match self {
            Action::Unknown => "unknown",
            Action::BlockBreak => "break",
            Action::BlockPlace => "place",
            Action::BlockBucketEmpty => "bucket_empty",
            Action::BlockBucketFill => "bucket_fill",
            Action::BlockIgnite => "ignite",
            Action::BlockExplosion => "explosion",
            Action::BlockFire => "fire",
            Action::BlockPiston => "piston",
            Action::BlockGravity => "gravity",
            Action::BlockFluidFlow => "fluid",
            Action::ContainerAdd => "container_add",
            Action::ContainerRemove => "container_remove",
            Action::EntityKill => "entity_kill",
            Action::EntitySpawn => "entity_spawn",
            Action::ItemAdd => "item_add",
            Action::ItemRemove => "item_remove",
            Action::InventoryAdd => "inventory_add",
            Action::InventoryRemove => "inventory_remove",
            Action::EntityChangeBlock => "entity_change_block",
            Action::EntityPlace => "entity_place",
            Action::Chat => "chat",
            Action::Command => "command",
            Action::Sign => "sign",
            Action::Click => "click",
            Action::SessionLogin => "session_login",
            Action::SessionLogout => "session_logout",
            Action::Username => "username",
        }
    }

    pub const fn is_block(self) -> bool {
        (self as u8) >= 1 && (self as u8) <= 10
    }

    pub const fn is_container(self) -> bool {
        matches!(self, Action::ContainerAdd | Action::ContainerRemove)
    }

    pub const fn is_entity(self) -> bool {
        matches!(
            self,
            Action::EntityKill
                | Action::EntitySpawn
                | Action::EntityChangeBlock
                | Action::EntityPlace
        )
    }

    pub const fn is_message(self) -> bool {
        matches!(self, Action::Chat | Action::Command | Action::Sign)
    }

    pub const fn is_item(self) -> bool {
        matches!(
            self,
            Action::ItemAdd | Action::ItemRemove | Action::InventoryAdd | Action::InventoryRemove
        )
    }

    pub const fn is_session(self) -> bool {
        matches!(
            self,
            Action::SessionLogin | Action::SessionLogout | Action::Username
        )
    }

    /// The actions one `a:` keyword selects, in CoreProtect's vocabulary and in ours. `block`,
    /// `container`, `entity`, `item`, `inventory` and `session` select a family; `chat`,
    /// `command`, `sign`, `click` and `username` select one action. `+`/`-` narrow a family to
    /// the additions or removals CoreProtect groups that way (`+block` is a place, a bucket empty
    /// or an ignite; `+session` a login). One action name selects just that action. `None` is an
    /// unknown keyword.
    pub fn from_keyword(keyword: &str) -> Option<Vec<Action>> {
        let word = keyword.trim().to_ascii_lowercase();
        let actions = match word.as_str() {
            "block" => Action::BLOCK_ACTIONS.to_vec(),
            "+block" => vec![
                Action::BlockPlace,
                Action::BlockBucketEmpty,
                Action::BlockIgnite,
            ],
            "-block" => vec![
                Action::BlockBreak,
                Action::BlockBucketFill,
                Action::BlockExplosion,
                Action::BlockFire,
                Action::BlockPiston,
                Action::BlockGravity,
                Action::BlockFluidFlow,
            ],
            "container" => Action::CONTAINER_ACTIONS.to_vec(),
            "+container" => vec![Action::ContainerAdd],
            "-container" => vec![Action::ContainerRemove],
            "entity" => Action::ENTITY_ACTIONS.to_vec(),
            "kill" | "entity_kill" => vec![Action::EntityKill],
            "spawn" | "entity_spawn" => vec![Action::EntitySpawn],
            "chat" => vec![Action::Chat],
            "command" => vec![Action::Command],
            "sign" => vec![Action::Sign],
            "click" => vec![Action::Click],
            "item" => vec![Action::ItemAdd, Action::ItemRemove],
            "+item" => vec![Action::ItemAdd],
            "-item" => vec![Action::ItemRemove],
            "inventory" => vec![Action::InventoryAdd, Action::InventoryRemove],
            "+inventory" => vec![Action::InventoryAdd],
            "-inventory" => vec![Action::InventoryRemove],
            "session" => vec![Action::SessionLogin, Action::SessionLogout],
            "+session" => vec![Action::SessionLogin],
            "-session" => vec![Action::SessionLogout],
            "username" => vec![Action::Username],
            "break" => vec![Action::BlockBreak],
            "place" => vec![Action::BlockPlace],
            "bucket" | "bucket_empty" => vec![Action::BlockBucketEmpty],
            "bucket_fill" => vec![Action::BlockBucketFill],
            "ignite" => vec![Action::BlockIgnite],
            "explosion" => vec![Action::BlockExplosion],
            "fire" => vec![Action::BlockFire],
            "piston" => vec![Action::BlockPiston],
            "gravity" => vec![Action::BlockGravity],
            "fluid" => vec![Action::BlockFluidFlow],
            "add" | "container_add" => vec![Action::ContainerAdd],
            "remove" | "container_remove" => vec![Action::ContainerRemove],
            _ => return None,
        };
        Some(actions)
    }
}

/// One block mutation: the state before and after the write. Missing material is air.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockRecord {
    pub timestamp: Timestamp,
    pub user: String,
    pub world: String,
    pub pos: Position,
    pub action: Action,
    pub old_mat: Option<String>,
    pub old_nbt: Option<String>,
    pub new_mat: Option<String>,
    pub new_nbt: Option<String>,
}

impl BlockRecord {
    pub fn new(
        user: impl Into<String>,
        world: impl Into<String>,
        pos: Position,
        action: Action,
    ) -> Self {
        Self {
            timestamp: unix_now(),
            user: user.into(),
            world: world.into(),
            pos,
            action,
            old_mat: None,
            old_nbt: None,
            new_mat: None,
            new_nbt: None,
        }
    }
}

/// One item movement in or out of a container. `amount` is positive when items were added and
/// negative when they were removed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContainerRecord {
    pub timestamp: Timestamp,
    pub user: String,
    pub world: String,
    pub pos: Position,
    pub action: Action,
    pub material: String,
    pub amount: i64,
    pub item_nbt: Option<String>,
    pub slot: Option<u16>,
}

impl ContainerRecord {
    pub fn new(
        user: impl Into<String>,
        world: impl Into<String>,
        pos: Position,
        action: Action,
        material: impl Into<String>,
        amount: i64,
    ) -> Self {
        Self {
            timestamp: unix_now(),
            user: user.into(),
            world: world.into(),
            pos,
            action,
            material: material.into(),
            amount,
            item_nbt: None,
            slot: None,
        }
    }
}

/// One entity removal or spawn.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EntityRecord {
    pub timestamp: Timestamp,
    pub user: String,
    pub world: String,
    pub pos: Position,
    pub action: Action,
    pub entity_type: String,
    pub entity_nbt: Option<String>,
}

impl EntityRecord {
    pub fn new(
        user: impl Into<String>,
        world: impl Into<String>,
        pos: Position,
        action: Action,
        entity_type: impl Into<String>,
    ) -> Self {
        Self {
            timestamp: unix_now(),
            user: user.into(),
            world: world.into(),
            pos,
            action,
            entity_type: entity_type.into(),
            entity_nbt: None,
        }
    }
}

/// One chat line, command or sign text a player wrote.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageRecord {
    pub timestamp: Timestamp,
    pub user: String,
    pub world: String,
    pub pos: Position,
    pub action: Action,
    pub message: String,
}

impl MessageRecord {
    pub fn new(
        user: impl Into<String>,
        world: impl Into<String>,
        pos: Position,
        action: Action,
        message: impl Into<String>,
    ) -> Self {
        Self {
            timestamp: unix_now(),
            user: user.into(),
            world: world.into(),
            pos,
            action,
            message: message.into(),
        }
    }
}

/// One item movement outside a container: a pickup, a drop or a change to the player's own
/// inventory. `amount` is positive when items were added and negative when they were removed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ItemRecord {
    pub timestamp: Timestamp,
    pub user: String,
    pub world: String,
    pub pos: Position,
    pub action: Action,
    pub material: String,
    pub amount: i64,
    pub item_nbt: Option<String>,
}

impl ItemRecord {
    pub fn new(
        user: impl Into<String>,
        world: impl Into<String>,
        pos: Position,
        action: Action,
        material: impl Into<String>,
        amount: i64,
    ) -> Self {
        Self {
            timestamp: unix_now(),
            user: user.into(),
            world: world.into(),
            pos,
            action,
            material: material.into(),
            amount,
            item_nbt: None,
        }
    }
}

/// One login or logout.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionRecord {
    pub timestamp: Timestamp,
    pub user: String,
    pub action: Action,
}

impl SessionRecord {
    pub fn new(user: impl Into<String>, action: Action) -> Self {
        Self {
            timestamp: unix_now(),
            user: user.into(),
            action,
        }
    }
}

/// One username change, from the old name to the new one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UsernameRecord {
    pub timestamp: Timestamp,
    pub user: String,
    pub old_name: String,
    pub new_name: String,
}

impl UsernameRecord {
    pub fn new(
        user: impl Into<String>,
        old_name: impl Into<String>,
        new_name: impl Into<String>,
    ) -> Self {
        Self {
            timestamp: unix_now(),
            user: user.into(),
            old_name: old_name.into(),
            new_name: new_name.into(),
        }
    }
}

/// The event the game pushes: one of the row kinds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LogEvent {
    Block(BlockRecord),
    Container(ContainerRecord),
    Entity(EntityRecord),
    Message(MessageRecord),
    Item(ItemRecord),
    Session(SessionRecord),
    Username(UsernameRecord),
}

impl LogEvent {
    pub fn timestamp(&self) -> Timestamp {
        match self {
            LogEvent::Block(record) => record.timestamp,
            LogEvent::Container(record) => record.timestamp,
            LogEvent::Entity(record) => record.timestamp,
            LogEvent::Message(record) => record.timestamp,
            LogEvent::Item(record) => record.timestamp,
            LogEvent::Session(record) => record.timestamp,
            LogEvent::Username(record) => record.timestamp,
        }
    }
}

/// The engine's clock: Unix seconds, matching `timestamp` in every table.
pub fn unix_now() -> Timestamp {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_action_names_the_table_its_rows_live_in() {
        for action in Action::BLOCK_ACTIONS {
            assert_eq!(action.table(), Table::Block, "{action:?}");
        }
        for action in Action::CONTAINER_ACTIONS {
            assert_eq!(action.table(), Table::Container, "{action:?}");
        }
        for action in Action::ENTITY_ACTIONS {
            assert_eq!(action.table(), Table::Entity, "{action:?}");
        }
        for action in Action::ENTITY_BLOCK_ACTIONS {
            assert_eq!(action.table(), Table::Entity, "{action:?}");
        }
        for action in Action::MESSAGE_ACTIONS {
            assert_eq!(action.table(), Table::Message, "{action:?}");
        }
        // An interaction is a block row (CoreProtect's `interaction`), not a message.
        assert_eq!(Action::Click.table(), Table::Block);
        assert!(!Action::Click.is_message());
        for action in Action::ITEM_ACTIONS {
            assert_eq!(action.table(), Table::Item, "{action:?}");
        }
        for action in Action::SESSION_ACTIONS {
            assert_eq!(action.table(), Table::Session, "{action:?}");
        }
        assert_eq!(Action::Unknown.table(), Table::Block);
    }

    #[test]
    fn the_new_actions_keep_coreprotects_codes() {
        for (action, code) in [
            (Action::ItemAdd, 30),
            (Action::ItemRemove, 31),
            (Action::InventoryAdd, 32),
            (Action::InventoryRemove, 33),
            (Action::EntityChangeBlock, 42),
            (Action::EntityPlace, 43),
            (Action::Chat, 50),
            (Action::Command, 51),
            (Action::Sign, 52),
            (Action::Click, 53),
            (Action::SessionLogin, 60),
            (Action::SessionLogout, 61),
            (Action::Username, 62),
        ] {
            assert_eq!(action.code(), code, "{action:?}");
            assert_eq!(Action::from_code(code), action, "{code}");
        }
    }

    #[test]
    fn the_family_helpers_claim_exactly_their_own_actions() {
        for action in Action::MESSAGE_ACTIONS {
            assert!(action.is_message(), "{action:?}");
            assert!(!action.is_item() && !action.is_session());
        }
        assert!(!Action::Click.is_message());
        for action in Action::ITEM_ACTIONS {
            assert!(action.is_item(), "{action:?}");
            assert!(!action.is_message() && !action.is_session());
        }
        for action in Action::SESSION_ACTIONS {
            assert!(action.is_session(), "{action:?}");
            assert!(!action.is_message() && !action.is_item());
        }
        assert!(!Action::BlockPlace.is_message());
    }

    #[test]
    fn an_action_keyword_selects_coreprotects_family_or_our_legacy_name() {
        assert_eq!(
            Action::from_keyword("block").as_deref(),
            Some(Action::BLOCK_ACTIONS.as_slice())
        );
        // `/co l a:block` sees interactions: CoreProtect keeps them with the block rows.
        assert!(
            Action::from_keyword("block").is_some_and(|actions| actions.contains(&Action::Click))
        );
        assert_eq!(
            Action::from_keyword("+block"),
            Some(vec![
                Action::BlockPlace,
                Action::BlockBucketEmpty,
                Action::BlockIgnite
            ])
        );
        assert_eq!(
            Action::from_keyword("-block"),
            Some(vec![
                Action::BlockBreak,
                Action::BlockBucketFill,
                Action::BlockExplosion,
                Action::BlockFire,
                Action::BlockPiston,
                Action::BlockGravity,
                Action::BlockFluidFlow,
            ])
        );
        assert_eq!(
            Action::from_keyword("container"),
            Some(Action::CONTAINER_ACTIONS.to_vec())
        );
        assert_eq!(
            Action::from_keyword("+container"),
            Some(vec![Action::ContainerAdd])
        );
        assert_eq!(
            Action::from_keyword("-container"),
            Some(vec![Action::ContainerRemove])
        );
        assert_eq!(
            Action::from_keyword("entity"),
            Some(Action::ENTITY_ACTIONS.to_vec())
        );
        assert_eq!(Action::from_keyword("kill"), Some(vec![Action::EntityKill]));
        assert_eq!(
            Action::from_keyword("spawn"),
            Some(vec![Action::EntitySpawn])
        );

        for (keyword, actions) in [
            ("chat", vec![Action::Chat]),
            ("command", vec![Action::Command]),
            ("sign", vec![Action::Sign]),
            ("click", vec![Action::Click]),
            ("item", vec![Action::ItemAdd, Action::ItemRemove]),
            ("+item", vec![Action::ItemAdd]),
            ("-item", vec![Action::ItemRemove]),
            (
                "inventory",
                vec![Action::InventoryAdd, Action::InventoryRemove],
            ),
            ("+inventory", vec![Action::InventoryAdd]),
            ("-inventory", vec![Action::InventoryRemove]),
            ("session", vec![Action::SessionLogin, Action::SessionLogout]),
            ("+session", vec![Action::SessionLogin]),
            ("-session", vec![Action::SessionLogout]),
            ("username", vec![Action::Username]),
        ] {
            assert_eq!(Action::from_keyword(keyword), Some(actions), "{keyword}");
        }

        for (keyword, action) in [
            ("break", Action::BlockBreak),
            ("place", Action::BlockPlace),
            ("bucket", Action::BlockBucketEmpty),
            ("bucket_empty", Action::BlockBucketEmpty),
            ("bucket_fill", Action::BlockBucketFill),
            ("ignite", Action::BlockIgnite),
            ("explosion", Action::BlockExplosion),
            ("fire", Action::BlockFire),
            ("piston", Action::BlockPiston),
            ("gravity", Action::BlockGravity),
            ("fluid", Action::BlockFluidFlow),
            ("add", Action::ContainerAdd),
            ("container_add", Action::ContainerAdd),
            ("remove", Action::ContainerRemove),
            ("container_remove", Action::ContainerRemove),
            ("entity_kill", Action::EntityKill),
            ("entity_spawn", Action::EntitySpawn),
        ] {
            assert_eq!(
                Action::from_keyword(keyword),
                Some(vec![action]),
                "{keyword}"
            );
        }

        assert_eq!(Action::from_keyword("teleport"), None);
    }

    #[test]
    fn environment_events_are_pseudo_users_whatever_their_case() {
        assert!(is_pseudo_user("#tnt"));
        assert!(is_pseudo_user("#anything"));
        assert!(is_pseudo_user("#Creeper"));
        for name in PSEUDO_USERS {
            assert!(is_pseudo_user(name), "{name}");
        }
        assert!(!is_pseudo_user("Alice"));
    }
}
