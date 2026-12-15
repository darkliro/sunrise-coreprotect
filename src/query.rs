//! The moderator filter syntax (`u:`, `t:`, `r:`, `a:`, `b:`, `e:`, `f:`, `c:`, `page:`) and the
//! parameterized SQL it builds.
//!
//! The grammar follows CoreProtect's `CommandArguments`: every key has its aliases, a `t:` window
//! accepts units, decimals, concatenation and a `a-b` range, and `r:` selects a radius, a whole
//! world (`#world`) or every world (`#global`). Only the SQL text and its bound values are built
//! here: the store executes them, so a value is never interpolated into the statement.

use std::error::Error;
use std::fmt;

use rusqlite::types::Value;

use super::types::{Action, Position, Table, Timestamp};

/// The newest row first (`/co rollback` and `/co i`) or the oldest first (`/co restore`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Order {
    #[default]
    NewestFirst,
    OldestFirst,
}

impl Order {
    pub const fn sql(self) -> &'static str {
        match self {
            Order::NewestFirst => "DESC",
            Order::OldestFirst => "ASC",
        }
    }
}

/// A square area around a center, as `/co r:<n>` and `/co c:<x>,<y>,<z>` mean it. `height` is the
/// optional `<n>x<h>` vertical reach; without it the radius bounds `y` too.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RadiusFilter {
    pub center: Position,
    pub radius: u32,
    pub height: Option<u32>,
}

/// The `f:` text filter on message rows: every include prefix must match and no exclude may.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MessageFilter {
    pub include: Vec<String>,
    pub exclude: Vec<String>,
}

/// The parsed filter. Empty vectors and `None` mean "no condition".
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Filter {
    pub users: Vec<String>,
    pub excluded_users: Vec<String>,
    pub since: Option<Timestamp>,
    pub until: Option<Timestamp>,
    pub radius: Option<RadiusFilter>,
    /// A `r:#world` override, or the world a `c:` coordinate names.
    pub world: Option<String>,
    /// `r:#global`: every world, so the world argument is not a condition.
    pub global: bool,
    pub actions: Vec<Action>,
    /// Whether the user wrote an explicit `a:` filter. A denied lookup family the user names here
    /// is refused instead of silently removed, while an unfiltered lookup narrows to the families
    /// the actor may read.
    pub explicit_actions: bool,
    /// Actions an `a:!name` token excludes. Inside an `a:` name a leading `+` or `-` is part of
    /// CoreProtect's own action name (`a:-block` selects the blocks broken, `a:+block` the blocks
    /// placed), never an exclusion; only the explicit `!` prefix excludes, which is our extension
    /// because CoreProtect has no action exclusion.
    pub excluded_actions: Vec<Action>,
    pub include_materials: Vec<String>,
    pub exclude_materials: Vec<String>,
    pub message_filter: MessageFilter,
    pub page: Option<u32>,
    pub rows: Option<u32>,
}

impl Filter {
    /// Put the parsed `r:` radius around the player who ran the command.
    pub fn around(mut self, center: Position) -> Self {
        if let Some(area) = self.radius.as_mut() {
            area.center = center;
        }
        self
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FilterError {
    Malformed(String),
    UnknownKey(String),
    MissingValue(String),
    BadDuration(String),
    BadRadius(String),
    BadAction(String),
    BadMessageFilter(String),
    Unsupported(&'static str),
}

impl fmt::Display for FilterError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FilterError::Malformed(token) => {
                write!(formatter, "`{token}` is not a `key:value` filter")
            }
            FilterError::UnknownKey(key) => write!(formatter, "unknown filter key `{key}`"),
            FilterError::MissingValue(key) => write!(formatter, "`{key}:` needs a value"),
            FilterError::BadDuration(value) => {
                write!(
                    formatter,
                    "`{value}` is not a duration (e.g. 30m, 2.5h, 5d2h, 1h-2h)"
                )
            }
            FilterError::BadRadius(value) => write!(formatter, "`{value}` is not a radius"),
            FilterError::BadAction(value) => write!(formatter, "`{value}` is not an action"),
            FilterError::BadMessageFilter(value) => {
                write!(
                    formatter,
                    "`{value}` is too short for a message filter (3 characters)"
                )
            }
            FilterError::Unsupported(feature) => {
                write!(formatter, "`{feature}` filters are not supported")
            }
        }
    }
}

impl Error for FilterError {}

/// The `#` command flags that change how a lookup or rollback is presented, not which rows it
/// selects. A flag is shared by every command that understands it, so `/co l #count` and
/// `/co rollback #preview` read the same [`parse_query`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Flags {
    /// `/co purge #optimize`: run `VACUUM` after the purge.
    pub optimize: bool,
    /// `/co rollback ... #preview`: open a preview a later `/co apply` or `/co cancel` drains.
    pub preview: bool,
    /// `/co l #count`: show only how many rows match.
    pub count: bool,
    /// `/co l #summary`: show per-user counts instead of rows.
    pub summary: bool,
    /// Suppress the chat acknowledgement of a command.
    pub silent: bool,
    /// Print the full filter and every matched row's detail.
    pub verbose: bool,
}

impl Flags {
    /// Mark the flag `name` (without the `#`) and report whether it was a command flag. An
    /// unknown name is a pseudo user such as `#tnt`, so it is left for the caller to place.
    fn apply(&mut self, name: &str) -> bool {
        match name.to_ascii_lowercase().as_str() {
            "optimize" => self.optimize = true,
            "preview" => self.preview = true,
            "count" => self.count = true,
            "summary" => self.summary = true,
            "silent" => self.silent = true,
            "verbose" => self.verbose = true,
            _ => return false,
        }
        true
    }
}

/// A parsed command line: the [`Filter`] plus the [`Flags`] the command layer acts on.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Query {
    pub filter: Filter,
    pub flags: Flags,
}

/// Parse only the `#` flags of a command line, for a caller that has already parsed its filter.
pub fn parse_flags(input: &str) -> Result<Flags, FilterError> {
    let mut flags = Flags::default();
    for token in input.split_whitespace() {
        if let Some(name) = token.strip_prefix('#') {
            if name.is_empty() {
                return Err(FilterError::Malformed(token.to_owned()));
            }
            flags.apply(name);
        }
    }
    Ok(flags)
}

/// Parse a whole `/co` command line: the filter and the `#` flags together.
///
/// In an `a:` value a leading `+` or `-` belongs to the CoreProtect action name: `a:-block` is
/// "blocks broken" and `a:+block` "blocks placed", not an exclusion. `a:!chat` excludes an
/// action instead; that `!` prefix is our own extension, as CoreProtect cannot exclude an action.
pub fn parse_query(input: &str, now: Timestamp) -> Result<Query, FilterError> {
    let mut filter = Filter::default();
    let mut flags = Flags::default();
    for token in input.split_whitespace() {
        if let Some(name) = token.strip_prefix('#') {
            // `#preview` is a flag; `#tnt` is a pseudo user to filter on.
            if name.is_empty() {
                return Err(FilterError::Malformed(token.to_owned()));
            }
            if flags.apply(name) {
                continue;
            }
            filter.users.push(token.to_owned());
            continue;
        }
        let Some((key, value)) = token.split_once(':') else {
            // `/co rollback Notch t:1h`: a bare word is a user, a bare number a page.
            if token.chars().all(|character| character.is_ascii_digit()) {
                continue;
            }
            filter.users.push(token.to_owned());
            continue;
        };
        if value.is_empty() {
            return Err(FilterError::MissingValue(key.to_owned()));
        }
        match key.to_ascii_lowercase().as_str() {
            "u" | "user" | "users" | "p" => apply_users(value, &mut filter),
            "t" | "time" => apply_time(value, now, &mut filter)?,
            "r" | "radius" => apply_radius(value, &mut filter)?,
            "a" | "action" => apply_actions(value, &mut filter)?,
            "i" | "include" | "b" | "block" | "blocks" | "item" | "items" | "type" => {
                for name in value.split(',') {
                    let name = name.trim();
                    if !name.is_empty() {
                        filter.include_materials.push(normalize_material(name));
                    }
                }
            }
            "e" | "exclude" => apply_exclusions(value, &mut filter),
            "f" | "filter" => apply_message_filter(value, &mut filter)?,
            "c" | "coord" | "coords" | "cord" | "cords" | "coordinate" | "coordinates"
            | "location" | "position" => apply_coords(value, &mut filter)?,
            "page" => apply_page(value, &mut filter)?,
            "rows" | "row" | "limit" => {
                filter.rows = Some(parse_count(value, value)?);
            }
            _ => return Err(FilterError::UnknownKey(key.to_owned())),
        }
    }
    Ok(Query { filter, flags })
}

/// Parse just the [`Filter`] of a command line, ignoring the `#` flags it also carries.
pub fn parse_filter(input: &str, now: Timestamp) -> Result<Filter, FilterError> {
    parse_query(input, now).map(|query| query.filter)
}

/// `u:Alice,Bob` and `u:-Eve`: comma separated names, a leading `-` excludes.
fn apply_users(value: &str, filter: &mut Filter) {
    for name in value.split(',') {
        let name = name.trim();
        if name.is_empty() {
            continue;
        }
        match name.strip_prefix('-') {
            Some(excluded) if !excluded.trim().is_empty() => {
                filter.excluded_users.push(excluded.trim().to_owned());
            }
            _ => filter.users.push(name.to_owned()),
        }
    }
}

/// `t:2h` bounds `since`; `t:1h-2h` bounds both ends of a window.
fn apply_time(value: &str, now: Timestamp, filter: &mut Filter) -> Result<(), FilterError> {
    let window = value.trim();
    match window.split_once('-') {
        Some((first, second)) => {
            let first = parse_duration(first)?;
            let second = parse_duration(second)?;
            let (older, newer) = if first >= second {
                (first, second)
            } else {
                (second, first)
            };
            filter.since = Some(now.saturating_sub(older));
            filter.until = Some(now.saturating_sub(newer));
        }
        None => filter.since = Some(now.saturating_sub(parse_duration(window)?)),
    }
    Ok(())
}

/// `r:16`, `r:16x8`, `r:#global` or `r:#world_nether`.
fn apply_radius(value: &str, filter: &mut Filter) -> Result<(), FilterError> {
    let value = value.trim();
    if let Some(name) = value.strip_prefix('#') {
        if name.eq_ignore_ascii_case("global") {
            filter.global = true;
            return Ok(());
        }
        if name.eq_ignore_ascii_case("worldedit") || name.eq_ignore_ascii_case("we") {
            return Err(FilterError::Unsupported("worldedit"));
        }
        if name.is_empty() {
            return Err(FilterError::BadRadius(value.to_owned()));
        }
        filter.world = Some(name.to_owned());
        return Ok(());
    }
    let (radius, height) = match value.split_once('x') {
        Some((radius, height)) => (radius, Some(height)),
        None => (value, None),
    };
    let radius: u32 = radius
        .parse()
        .map_err(|_| FilterError::BadRadius(value.to_owned()))?;
    let height = match height {
        Some(height) => Some(
            height
                .parse::<u32>()
                .map_err(|_| FilterError::BadRadius(value.to_owned()))?,
        ),
        None => None,
    };
    let center = filter.radius.map(|area| area.center).unwrap_or_default();
    filter.radius = Some(RadiusFilter {
        center,
        radius,
        height,
    });
    Ok(())
}

/// `a:block,+place,!chat`: a name selects its actions, a `!` name excludes the actions it selects.
///
/// A leading `+` or `-` is part of CoreProtect's action name (`-block` is "blocks broken",
/// `+block` "blocks placed", `+session` a login), so the whole token goes to
/// [`Action::from_keyword`]. Only `!` excludes, which CoreProtect has no equivalent for.
fn apply_actions(value: &str, filter: &mut Filter) -> Result<(), FilterError> {
    filter.explicit_actions = true;
    for raw in value.split(',') {
        let raw = raw.trim();
        if raw.is_empty() {
            continue;
        }
        let (excluded, keyword) = match raw.strip_prefix('!') {
            Some(keyword) => (true, keyword.trim()),
            None => (false, raw),
        };
        let actions =
            Action::from_keyword(keyword).ok_or_else(|| FilterError::BadAction(raw.to_owned()))?;
        if excluded {
            filter.excluded_actions.extend(actions);
        } else {
            filter.actions.extend(actions);
        }
    }
    Ok(())
}

/// `e:stone,-Alice`: a material is excluded, a `-` name is a user to exclude.
fn apply_exclusions(value: &str, filter: &mut Filter) {
    for raw in value.split(',') {
        let raw = raw.trim();
        if raw.is_empty() {
            continue;
        }
        match raw.strip_prefix('-') {
            Some(name) if !name.trim().is_empty() => {
                filter.excluded_users.push(name.trim().to_owned());
            }
            _ => filter.exclude_materials.push(normalize_material(raw)),
        }
    }
}

/// `f:stone,-diamond`: every item is at least three characters long.
fn apply_message_filter(value: &str, filter: &mut Filter) -> Result<(), FilterError> {
    for raw in value.split(',') {
        let raw = raw.trim();
        if raw.is_empty() {
            continue;
        }
        let (excluded, text) = match raw.strip_prefix('-') {
            Some(text) => (true, text),
            None => (false, raw),
        };
        let text = text.trim();
        if text.chars().count() < 3 {
            return Err(FilterError::BadMessageFilter(raw.to_owned()));
        }
        if excluded {
            filter.message_filter.exclude.push(text.to_owned());
        } else {
            filter.message_filter.include.push(text.to_owned());
        }
    }
    Ok(())
}

/// `c:100,64,-20`, optionally followed by `,world`.
fn apply_coords(value: &str, filter: &mut Filter) -> Result<(), FilterError> {
    let mut parts = value.split(',');
    let x = parse_coord(parts.next(), value)?;
    let y = parse_coord(parts.next(), value)?;
    let z = parse_coord(parts.next(), value)?;
    let world = parts.next();
    if parts.next().is_some() {
        return Err(FilterError::Malformed(value.to_owned()));
    }
    let area = filter.radius.unwrap_or_default();
    filter.radius = Some(RadiusFilter {
        center: Position::new(x, y, z),
        ..area
    });
    if let Some(world) = world {
        let world = world.trim();
        if world.is_empty() {
            return Err(FilterError::Malformed(value.to_owned()));
        }
        filter.world = Some(world.to_owned());
    }
    Ok(())
}

/// `page:3` and `page:3:15` (`page:rows`), like CoreProtect.
fn apply_page(value: &str, filter: &mut Filter) -> Result<(), FilterError> {
    let value = value.trim();
    match value.split_once(':') {
        Some((page, rows)) => {
            filter.page = Some(parse_count(page, value)?);
            filter.rows = Some(parse_count(rows, value)?);
        }
        None => filter.page = Some(parse_count(value, value)?),
    }
    Ok(())
}

fn parse_coord(part: Option<&str>, whole: &str) -> Result<i32, FilterError> {
    part.and_then(|part| part.trim().parse().ok())
        .ok_or_else(|| FilterError::Malformed(whole.to_owned()))
}

fn parse_count(text: &str, whole: &str) -> Result<u32, FilterError> {
    text.trim()
        .parse()
        .map_err(|_| FilterError::Malformed(whole.to_owned()))
}

/// `30s`, `2m`, `2.5h`, `5d2h`, `3mo`, `1y` or bare seconds, into seconds.
fn parse_duration(value: &str) -> Result<i64, FilterError> {
    let value = value.trim();
    let bad = || FilterError::BadDuration(value.to_owned());
    if value.is_empty() {
        return Err(bad());
    }
    let bytes = value.as_bytes();
    let mut cursor = 0;
    let mut total = 0.0f64;
    while cursor < bytes.len() {
        let start = cursor;
        while cursor < bytes.len() && (bytes[cursor].is_ascii_digit() || bytes[cursor] == b'.') {
            cursor += 1;
        }
        if cursor == start {
            return Err(bad());
        }
        let count: f64 = value[start..cursor].parse().map_err(|_| bad())?;
        let (multiplier, next) = if value[cursor..].starts_with("mo") {
            (2_592_000u64, cursor + 2)
        } else if cursor < bytes.len() {
            let multiplier = match bytes[cursor] {
                b's' => 1,
                b'm' => 60,
                b'h' => 3_600,
                b'd' => 86_400,
                b'w' => 604_800,
                b'y' => 31_536_000,
                _ => return Err(bad()),
            };
            (multiplier, cursor + 1)
        } else {
            (1, cursor)
        };
        total += count * multiplier as f64;
        cursor = next;
    }
    if !total.is_finite() || total < 0.0 || total > i64::MAX as f64 {
        return Err(bad());
    }
    Ok(total.round() as i64)
}

fn normalize_material(name: &str) -> String {
    if name.contains(':') {
        name.to_owned()
    } else {
        format!("minecraft:{name}")
    }
}

fn placeholders(count: usize) -> String {
    vec!["?"; count].join(", ")
}

/// The columns every block query selects, joined by the store.
pub(crate) const BLOCK_SELECT: &str = "SELECT b.id, b.timestamp, u.name, w.name, b.x, b.y, b.z, \
     b.action, mo.name, b.old_nbt, mn.name, b.new_nbt, b.rolled_back";

/// The tables every block query reads, with the interned names joined back in.
pub(crate) const BLOCK_FROM: &str = " FROM block_logs b \
     JOIN users u ON u.id = b.user_id \
     JOIN worlds w ON w.id = b.world_id \
     LEFT JOIN materials mo ON mo.id = b.old_mat \
     LEFT JOIN materials mn ON mn.id = b.new_mat";

/// The columns every message query selects.
pub(crate) const MESSAGE_SELECT: &str = "SELECT m.id, m.timestamp, u.name, w.name, m.x, m.y, \
     m.z, m.action, m.message, m.rolled_back";

/// The tables every message query reads.
pub(crate) const MESSAGE_FROM: &str = " FROM message_logs m \
     JOIN users u ON u.id = m.user_id \
     JOIN worlds w ON w.id = m.world_id";

/// The columns every item query selects.
pub(crate) const ITEM_SELECT: &str = "SELECT i.id, i.timestamp, u.name, w.name, i.x, i.y, \
     i.z, i.action, ma.name, i.amount, i.item_nbt, i.rolled_back";

/// The tables every item query reads.
pub(crate) const ITEM_FROM: &str = " FROM item_logs i \
     JOIN users u ON u.id = i.user_id \
     JOIN worlds w ON w.id = i.world_id \
     JOIN materials ma ON ma.id = i.material_id";

/// The columns every session query selects.
pub(crate) const SESSION_SELECT: &str = "SELECT s.id, s.timestamp, u.name, s.action, s.rolled_back";

/// The tables every session query reads: a session has no position and no world.
pub(crate) const SESSION_FROM: &str = " FROM session_logs s JOIN users u ON u.id = s.user_id";

/// The columns every username query selects.
pub(crate) const USERNAME_SELECT: &str = "SELECT n.id, n.timestamp, u.name, n.old_name, n.new_name";

/// The tables every username query reads.
pub(crate) const USERNAME_FROM: &str = " FROM username_log n JOIN users u ON u.id = n.user_id";

/// Row counts per lookup table, so a multi-table lookup can report its exact total and page
/// count without fetching every matching row.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LookupCounts {
    pub blocks: i64,
    pub containers: i64,
    pub entities: i64,
    pub items: i64,
    pub messages: i64,
    pub sessions: i64,
    pub usernames: i64,
}

impl LookupCounts {
    /// Every matching row across all lookup tables.
    pub fn total(self) -> i64 {
        self.blocks
            .saturating_add(self.containers)
            .saturating_add(self.entities)
            .saturating_add(self.items)
            .saturating_add(self.messages)
            .saturating_add(self.sessions)
            .saturating_add(self.usernames)
    }
}

/// The SQL of one filtered block query and its bound values.
#[derive(Clone, Debug, PartialEq)]
pub struct BlockSql {
    pub sql: String,
    pub params: Vec<Value>,
}

/// Build a filtered, ordered and paginated block query. `world` is bound, never formatted in.
pub fn block_query_sql(
    world: &str,
    filter: &Filter,
    order: Order,
    limit: u32,
    offset: u32,
) -> BlockSql {
    let (conditions, mut params) = conditions(world, filter);
    let direction = order.sql();
    let sql = format!(
        "{BLOCK_SELECT}{BLOCK_FROM} WHERE {} ORDER BY b.timestamp {direction}, b.id {direction} \
         LIMIT ? OFFSET ?",
        where_clause(conditions)
    );
    params.push(Value::Integer(i64::from(limit.max(1))));
    params.push(Value::Integer(i64::from(offset)));
    BlockSql { sql, params }
}

/// Build a filtered, ordered and paginated message query.
pub fn message_query_sql(
    world: &str,
    filter: &Filter,
    order: Order,
    limit: u32,
    offset: u32,
) -> BlockSql {
    let (conditions, mut params) = message_conditions(world, filter);
    let direction = order.sql();
    let sql = format!(
        "{MESSAGE_SELECT}{MESSAGE_FROM} WHERE {} ORDER BY m.timestamp {direction}, \
         m.id {direction} LIMIT ? OFFSET ?",
        where_clause(conditions)
    );
    params.push(Value::Integer(i64::from(limit.max(1))));
    params.push(Value::Integer(i64::from(offset)));
    BlockSql { sql, params }
}

/// Build a filtered, ordered and paginated item query.
pub fn item_query_sql(
    world: &str,
    filter: &Filter,
    order: Order,
    limit: u32,
    offset: u32,
) -> BlockSql {
    let (conditions, mut params) = item_conditions(world, filter);
    let direction = order.sql();
    let sql = format!(
        "{ITEM_SELECT}{ITEM_FROM} WHERE {} ORDER BY i.timestamp {direction}, i.id {direction} \
         LIMIT ? OFFSET ?",
        where_clause(conditions)
    );
    params.push(Value::Integer(i64::from(limit.max(1))));
    params.push(Value::Integer(i64::from(offset)));
    BlockSql { sql, params }
}

/// Build a filtered, ordered and paginated session query. A session has no position or world.
pub fn session_query_sql(filter: &Filter, order: Order, limit: u32, offset: u32) -> BlockSql {
    let (conditions, mut params) = session_conditions(filter);
    let direction = order.sql();
    let sql = format!(
        "{SESSION_SELECT}{SESSION_FROM} WHERE {} ORDER BY s.timestamp {direction}, \
         s.id {direction} LIMIT ? OFFSET ?",
        where_clause(conditions)
    );
    params.push(Value::Integer(i64::from(limit.max(1))));
    params.push(Value::Integer(i64::from(offset)));
    BlockSql { sql, params }
}

/// Build a filtered, ordered and paginated username query. A name change has no position or
/// world.
pub fn username_query_sql(filter: &Filter, order: Order, limit: u32, offset: u32) -> BlockSql {
    let (conditions, mut params) = username_conditions(filter);
    let direction = order.sql();
    let sql = format!(
        "{USERNAME_SELECT}{USERNAME_FROM} WHERE {} ORDER BY n.timestamp {direction}, \
         n.id {direction} LIMIT ? OFFSET ?",
        where_clause(conditions)
    );
    params.push(Value::Integer(i64::from(limit.max(1))));
    params.push(Value::Integer(i64::from(offset)));
    BlockSql { sql, params }
}

/// The `SELECT COUNT(*)` form of [`block_query_sql`]: the same rows, without order or paging.
pub fn count_sql(world: &str, filter: &Filter) -> BlockSql {
    let (conditions, params) = conditions(world, filter);
    let sql = format!(
        "SELECT COUNT(*){BLOCK_FROM} WHERE {}",
        where_clause(conditions)
    );
    BlockSql { sql, params }
}

/// The `SELECT COUNT(*)` form of [`message_query_sql`].
pub fn count_message_sql(world: &str, filter: &Filter) -> BlockSql {
    let (conditions, params) = message_conditions(world, filter);
    let sql = format!(
        "SELECT COUNT(*){MESSAGE_FROM} WHERE {}",
        where_clause(conditions)
    );
    BlockSql { sql, params }
}

/// The `SELECT COUNT(*)` form of [`item_query_sql`].
pub fn count_item_sql(world: &str, filter: &Filter) -> BlockSql {
    let (conditions, params) = item_conditions(world, filter);
    let sql = format!(
        "SELECT COUNT(*){ITEM_FROM} WHERE {}",
        where_clause(conditions)
    );
    BlockSql { sql, params }
}

/// The `SELECT COUNT(*)` form of [`session_query_sql`].
pub fn count_session_sql(filter: &Filter) -> BlockSql {
    let (conditions, params) = session_conditions(filter);
    let sql = format!(
        "SELECT COUNT(*){SESSION_FROM} WHERE {}",
        where_clause(conditions)
    );
    BlockSql { sql, params }
}

/// The `SELECT COUNT(*)` form of [`username_query_sql`].
pub fn count_username_sql(filter: &Filter) -> BlockSql {
    let (conditions, params) = username_conditions(filter);
    let sql = format!(
        "SELECT COUNT(*){USERNAME_FROM} WHERE {}",
        where_clause(conditions)
    );
    BlockSql { sql, params }
}

/// The per-user counts of [`count_sql`], for `/co lookup #summary`.
pub fn summary_sql(world: &str, filter: &Filter) -> BlockSql {
    let (conditions, params) = conditions(world, filter);
    let sql = format!(
        "SELECT u.name, COUNT(*){BLOCK_FROM} WHERE {} \
         GROUP BY u.name ORDER BY COUNT(*) DESC, u.name",
        where_clause(conditions)
    );
    BlockSql { sql, params }
}

/// The `WHERE` conditions and their bound values of a block query. `block_query_sql`,
/// `count_sql` and `summary_sql` share this one builder so their filters cannot drift apart.
fn conditions(world: &str, filter: &Filter) -> (Vec<String>, Vec<Value>) {
    let mut query = Where::default();
    push_world(&mut query, "w.name", world, filter);
    push_users(&mut query, filter);
    push_time(&mut query, "b.timestamp", filter);
    push_position(&mut query, "b.", filter);
    push_actions(&mut query, "b.action", filter, Table::Block);
    push_material_filters(&mut query, &["mo.name", "mn.name"], filter);
    query.finish()
}

fn message_conditions(world: &str, filter: &Filter) -> (Vec<String>, Vec<Value>) {
    let mut query = Where::default();
    push_world(&mut query, "w.name", world, filter);
    push_users(&mut query, filter);
    push_time(&mut query, "m.timestamp", filter);
    push_position(&mut query, "m.", filter);
    push_actions(&mut query, "m.action", filter, Table::Message);
    push_message_prefixes(&mut query, "m.message", filter);
    query.finish()
}

fn item_conditions(world: &str, filter: &Filter) -> (Vec<String>, Vec<Value>) {
    let mut query = Where::default();
    push_world(&mut query, "w.name", world, filter);
    push_users(&mut query, filter);
    push_time(&mut query, "i.timestamp", filter);
    push_position(&mut query, "i.", filter);
    push_actions(&mut query, "i.action", filter, Table::Item);
    push_material_filters(&mut query, &["ma.name"], filter);
    query.finish()
}

fn session_conditions(filter: &Filter) -> (Vec<String>, Vec<Value>) {
    let mut query = Where::default();
    push_users(&mut query, filter);
    push_time(&mut query, "s.timestamp", filter);
    push_actions(&mut query, "s.action", filter, Table::Session);
    query.finish()
}

fn username_conditions(filter: &Filter) -> (Vec<String>, Vec<Value>) {
    let mut query = Where::default();
    push_users(&mut query, filter);
    push_time(&mut query, "n.timestamp", filter);
    push_username_actions(&mut query, filter);
    query.finish()
}

/// The conditions and bound values a query accumulates, in placeholder order.
#[derive(Default)]
struct Where {
    conditions: Vec<String>,
    params: Vec<Value>,
}

impl Where {
    fn add(&mut self, condition: impl Into<String>, values: impl IntoIterator<Item = Value>) {
        self.conditions.push(condition.into());
        self.params.extend(values);
    }

    /// A condition no row can meet: the filter named a log table this query does not read.
    fn always_false(&mut self) {
        self.conditions.push("0".to_owned());
    }

    fn finish(self) -> (Vec<String>, Vec<Value>) {
        (self.conditions, self.params)
    }
}

fn push_world(query: &mut Where, column: &str, world: &str, filter: &Filter) {
    if filter.global {
        return;
    }
    let name = filter.world.as_deref().unwrap_or(world);
    query.add(format!("{column} = ?"), [Value::Text(name.to_owned())]);
}

fn push_users(query: &mut Where, filter: &Filter) {
    push_names(query, "u.name IN", &filter.users);
    push_names(query, "u.name NOT IN", &filter.excluded_users);
}

fn push_time(query: &mut Where, column: &str, filter: &Filter) {
    if let Some(since) = filter.since {
        query.add(format!("{column} >= ?"), [Value::Integer(since)]);
    }
    if let Some(until) = filter.until {
        query.add(format!("{column} <= ?"), [Value::Integer(until)]);
    }
}

fn push_position(query: &mut Where, prefix: &str, filter: &Filter) {
    let Some(area) = filter.radius else {
        return;
    };
    let radius = i64::from(area.radius);
    let height = i64::from(area.height.unwrap_or(area.radius));
    let x = i64::from(area.center.x);
    let y = i64::from(area.center.y);
    let z = i64::from(area.center.z);
    query.add(
        format!(
            "{prefix}x BETWEEN ? AND ? AND {prefix}y BETWEEN ? AND ? \
             AND {prefix}z BETWEEN ? AND ?"
        ),
        [
            Value::Integer(x - radius),
            Value::Integer(x + radius),
            Value::Integer(y - height),
            Value::Integer(y + height),
            Value::Integer(z - radius),
            Value::Integer(z + radius),
        ],
    );
}

fn push_actions(query: &mut Where, column: &str, filter: &Filter, table: Table) {
    if !filter.actions.is_empty() {
        let selected = actions_for_table(&filter.actions, table);
        if selected.is_empty() {
            query.always_false();
        } else {
            query.add(
                format!("{column} IN ({})", placeholders(selected.len())),
                selected
                    .iter()
                    .map(|action| Value::Integer(i64::from(action.code()))),
            );
        }
    }
    if !filter.excluded_actions.is_empty() {
        let excluded = actions_for_table(&filter.excluded_actions, table);
        if !excluded.is_empty() {
            query.add(
                format!("{column} NOT IN ({})", placeholders(excluded.len())),
                excluded
                    .iter()
                    .map(|action| Value::Integer(i64::from(action.code()))),
            );
        }
    }
}

/// `username_log` carries no action column, so a username query reads the filter as a presence
/// test: only `a:username` can match and excluding it matches no row.
fn push_username_actions(query: &mut Where, filter: &Filter) {
    if !filter.actions.is_empty() && !filter.actions.contains(&Action::Username) {
        query.always_false();
    }
    if filter.excluded_actions.contains(&Action::Username) {
        query.always_false();
    }
}

/// The actions of `actions` whose rows this log table holds. The session log keeps the two login
/// events and `username_log` keeps [`Action::Username`] alone, which is why that one action is
/// tested by name rather than through [`Action::table`].
fn actions_for_table(actions: &[Action], table: Table) -> Vec<Action> {
    actions
        .iter()
        .copied()
        .filter(|action| match table {
            Table::Session => matches!(action, Action::SessionLogin | Action::SessionLogout),
            Table::Username => *action == Action::Username,
            table => action.table() == table,
        })
        .collect()
}

fn push_material_filters(query: &mut Where, columns: &[&str], filter: &Filter) {
    if !filter.include_materials.is_empty() {
        let count = filter.include_materials.len();
        let clauses: Vec<String> = columns
            .iter()
            .map(|column| format!("{column} IN ({})", placeholders(count)))
            .collect();
        let mut params = Vec::with_capacity(count * columns.len());
        for _ in columns {
            params.extend(filter.include_materials.iter().cloned().map(Value::Text));
        }
        query.add(format!("({})", clauses.join(" OR ")), params);
    }
    if !filter.exclude_materials.is_empty() {
        let count = filter.exclude_materials.len();
        let clauses: Vec<String> = columns
            .iter()
            .map(|column| format!("COALESCE({column}, '') NOT IN ({})", placeholders(count)))
            .collect();
        let mut params = Vec::with_capacity(count * columns.len());
        for _ in columns {
            params.extend(filter.exclude_materials.iter().cloned().map(Value::Text));
        }
        query.add(format!("({})", clauses.join(" AND ")), params);
    }
}

/// An `f:` prefix as a `LIKE` pattern: the prefix's own `%`, `_` and `\` are escaped with the
/// query's `ESCAPE '\'`, so they match themselves, and one `%` is appended for the tail.
fn like_prefix(prefix: &str) -> String {
    let mut pattern = String::with_capacity(prefix.len() + 1);
    for character in prefix.chars() {
        if matches!(character, '\\' | '%' | '_') {
            pattern.push('\\');
        }
        pattern.push(character);
    }
    pattern.push('%');
    pattern
}

fn push_message_prefixes(query: &mut Where, column: &str, filter: &Filter) {
    for prefix in &filter.message_filter.include {
        query.add(
            format!("{column} LIKE ? ESCAPE '\\'"),
            [Value::Text(like_prefix(prefix))],
        );
    }
    for prefix in &filter.message_filter.exclude {
        query.add(
            format!("{column} NOT LIKE ? ESCAPE '\\'"),
            [Value::Text(like_prefix(prefix))],
        );
    }
}

fn push_names(query: &mut Where, column: &str, names: &[String]) {
    if names.is_empty() {
        return;
    }
    query.add(
        format!("{column} ({})", placeholders(names.len())),
        names.iter().cloned().map(Value::Text),
    );
}

fn where_clause(conditions: Vec<String>) -> String {
    if conditions.is_empty() {
        "1 = 1".to_owned()
    } else {
        conditions.join(" AND ")
    }
}

/// The user filter is a name, not an id, so a moderator can type a UUID or a name the store has
/// not seen yet without an interning round trip on the command thread.
pub type UserQuery = Vec<String>;

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: Timestamp = 1_700_000_000;

    #[test]
    fn every_filter_key_lands_in_its_own_field() {
        let filter = parse_filter(
            "u:Alice,Bob t:2h r:16 a:+block,-container,!chat b:stone,dirt e:bedrock",
            NOW,
        )
        .unwrap();
        assert_eq!(filter.users, vec!["Alice".to_owned(), "Bob".to_owned()]);
        assert_eq!(filter.since, Some(NOW - 2 * 60 * 60));
        assert_eq!(
            filter.radius,
            Some(RadiusFilter {
                center: Position::default(),
                radius: 16,
                height: None,
            })
        );
        assert_eq!(
            filter.actions,
            vec![
                Action::BlockPlace,
                Action::BlockBucketEmpty,
                Action::BlockIgnite,
                Action::ContainerRemove
            ]
        );
        assert_eq!(filter.excluded_actions, vec![Action::Chat]);
        assert_eq!(
            filter.include_materials,
            vec!["minecraft:stone".to_owned(), "minecraft:dirt".to_owned()]
        );
        assert_eq!(
            filter.exclude_materials,
            vec!["minecraft:bedrock".to_owned()]
        );
        assert_eq!(filter.message_filter, MessageFilter::default());
        assert_eq!((filter.page, filter.rows), (None, None));
    }

    #[test]
    fn action_signs_pick_coreprotect_subsets_and_only_a_bang_excludes() {
        let broken = parse_filter("a:-block", NOW).unwrap();
        assert_eq!(
            broken.actions,
            vec![
                Action::BlockBreak,
                Action::BlockBucketFill,
                Action::BlockExplosion,
                Action::BlockFire,
                Action::BlockPiston,
                Action::BlockGravity,
                Action::BlockFluidFlow,
            ]
        );
        assert!(broken.excluded_actions.is_empty());

        let placed = parse_filter("a:+block", NOW).unwrap();
        assert_eq!(
            placed.actions,
            vec![
                Action::BlockPlace,
                Action::BlockBucketEmpty,
                Action::BlockIgnite
            ]
        );
        assert!(placed.excluded_actions.is_empty());

        assert_eq!(
            parse_filter("a:-item", NOW).unwrap().actions,
            vec![Action::ItemRemove]
        );
        assert_eq!(
            parse_filter("a:+session", NOW).unwrap().actions,
            vec![Action::SessionLogin]
        );

        let quiet = parse_filter("a:!chat", NOW).unwrap();
        assert!(quiet.actions.is_empty());
        assert_eq!(quiet.excluded_actions, vec![Action::Chat]);
    }

    #[test]
    fn an_action_token_marks_the_filter_explicit() {
        // A denial may silently narrow an unfiltered lookup but must refuse a family the user
        // named, so the parser records that an `a:` was written at all.
        assert!(!Filter::default().explicit_actions);
        assert!(parse_filter("a:chat", NOW).unwrap().explicit_actions);
        assert!(parse_filter("a:!chat", NOW).unwrap().explicit_actions);
        assert!(!parse_filter("u:Alice t:1h", NOW).unwrap().explicit_actions);
    }

    #[test]
    fn user_aliases_read_and_a_minus_name_excludes() {
        let filter = parse_filter("user:Alice u:Bob users:-Eve", NOW).unwrap();
        assert_eq!(filter.users, vec!["Alice".to_owned(), "Bob".to_owned()]);
        assert_eq!(filter.excluded_users, vec!["Eve".to_owned()]);
    }

    #[test]
    fn durations_accept_units_decimals_concatenation_and_bare_seconds() {
        for (text, seconds) in [
            ("30s", 30),
            ("2m", 120),
            ("3h", 10_800),
            ("4d", 345_600),
            ("1w", 604_800),
            ("45", 45),
            ("2.5h", 9_000),
            ("5d2h", 439_200),
            ("3mo", 7_776_000),
            ("1y", 31_536_000),
        ] {
            let filter = parse_filter(&format!("t:{text}"), NOW).unwrap();
            assert_eq!(filter.since, Some(NOW - seconds), "{text}");
        }
    }

    #[test]
    fn a_time_window_sets_both_ends() {
        let filter = parse_filter("t:1h-2h", NOW).unwrap();
        assert_eq!(filter.since, Some(NOW - 2 * 60 * 60));
        assert_eq!(filter.until, Some(NOW - 60 * 60));
    }

    #[test]
    fn a_bare_name_is_a_user_and_hashtags_and_page_numbers_are_ignored() {
        let filter = parse_filter("Notch t:1h #preview #count 2", NOW).unwrap();
        assert_eq!(filter.users, vec!["Notch".to_owned()]);
        assert_eq!(filter.since, Some(NOW - 3_600));
        assert_eq!(filter.page, None);
        assert!(filter.actions.is_empty());
    }

    #[test]
    fn a_radius_can_carry_a_height_a_global_scope_or_a_world() {
        let filter = parse_filter("r:50x10", NOW).unwrap();
        assert_eq!(
            filter.radius,
            Some(RadiusFilter {
                center: Position::default(),
                radius: 50,
                height: Some(10),
            })
        );

        let filter = parse_filter("r:#global", NOW).unwrap();
        assert!(filter.global);
        assert_eq!(filter.radius, None);
        assert_eq!(filter.world, None);

        let filter = parse_filter("r:#world_nether", NOW).unwrap();
        assert!(!filter.global);
        assert_eq!(filter.world.as_deref(), Some("world_nether"));

        assert_eq!(
            parse_filter("r:#worldedit", NOW),
            Err(FilterError::Unsupported("worldedit"))
        );
        assert!(matches!(
            parse_filter("r:wide", NOW),
            Err(FilterError::BadRadius(_))
        ));
        assert!(matches!(
            parse_filter("r:8xwide", NOW),
            Err(FilterError::BadRadius(_))
        ));
    }

    #[test]
    fn a_coordinate_sets_the_center_and_keeps_the_radius() {
        let filter = parse_filter("c:100,64,-20,minecraft:overworld r:8", NOW).unwrap();
        let area = filter.radius.unwrap();
        assert_eq!(area.center, Position::new(100, 64, -20));
        assert_eq!(area.radius, 8);
        assert_eq!(filter.world.as_deref(), Some("minecraft:overworld"));

        let filter = parse_filter("r:8 c:1,2,3", NOW).unwrap();
        let area = filter.radius.unwrap();
        assert_eq!(area.center, Position::new(1, 2, 3));
        assert_eq!(area.radius, 8);
    }

    #[test]
    fn page_rows_materials_and_the_message_filter_have_their_own_fields() {
        let filter = parse_filter(
            "page:3 rows:15 f:stone,-diamond e:bedrock,-Alice i:dirt",
            NOW,
        )
        .unwrap();
        assert_eq!(filter.page, Some(3));
        assert_eq!(filter.rows, Some(15));
        assert_eq!(filter.message_filter.include, vec!["stone".to_owned()]);
        assert_eq!(filter.message_filter.exclude, vec!["diamond".to_owned()]);
        assert_eq!(
            filter.exclude_materials,
            vec!["minecraft:bedrock".to_owned()]
        );
        assert_eq!(filter.excluded_users, vec!["Alice".to_owned()]);
        assert_eq!(filter.include_materials, vec!["minecraft:dirt".to_owned()]);

        let filter = parse_filter("page:2:10", NOW).unwrap();
        assert_eq!((filter.page, filter.rows), (Some(2), Some(10)));

        assert!(matches!(
            parse_filter("f:ab", NOW),
            Err(FilterError::BadMessageFilter(_))
        ));
    }

    #[test]
    fn an_unknown_key_a_bad_duration_and_a_bad_action_are_refused() {
        assert_eq!(
            parse_filter("z:1", NOW),
            Err(FilterError::UnknownKey("z".to_owned()))
        );
        assert!(matches!(
            parse_filter("t:soon", NOW),
            Err(FilterError::BadDuration(_))
        ));
        assert!(matches!(
            parse_filter("a:teleport", NOW),
            Err(FilterError::BadAction(_))
        ));
        assert_eq!(
            parse_filter("a:-teleport", NOW),
            Err(FilterError::BadAction("-teleport".to_owned()))
        );
        assert_eq!(
            parse_filter("u:", NOW),
            Err(FilterError::MissingValue("u".to_owned()))
        );
    }

    #[test]
    fn the_sql_binds_every_value_in_order_and_never_formats_one_in() {
        let filter = parse_filter("u:Alice t:1h r:4 a:break b:stone", NOW).unwrap();
        let built = block_query_sql("minecraft:overworld", &filter, Order::NewestFirst, 50, 100);
        assert!(built.sql.contains("ORDER BY b.timestamp DESC, b.id DESC"));
        assert!(built.sql.contains("LIMIT ? OFFSET ?"));
        assert!(!built.sql.contains("Alice"));
        assert!(!built.sql.contains("minecraft:overworld"));
        assert_eq!(
            built.params[0],
            Value::Text("minecraft:overworld".to_owned())
        );
        assert_eq!(built.params[1], Value::Text("Alice".to_owned()));
        assert_eq!(built.params[2], Value::Integer(NOW - 3_600));
        assert_eq!(built.params.last(), Some(&Value::Integer(100)));
        assert_eq!(
            built.params.get(built.params.len() - 2),
            Some(&Value::Integer(50))
        );
    }

    #[test]
    fn count_and_summary_share_the_query_conditions() {
        let filter = parse_filter("u:Alice u:-Bob t:1h a:+block e:-Eve", NOW).unwrap();
        let query = block_query_sql("minecraft:overworld", &filter, Order::NewestFirst, 10, 20);
        let count = count_sql("minecraft:overworld", &filter);
        let summary = summary_sql("minecraft:overworld", &filter);

        assert!(count.sql.starts_with("SELECT COUNT(*) FROM block_logs"));
        assert!(
            summary
                .sql
                .starts_with("SELECT u.name, COUNT(*) FROM block_logs")
        );
        assert!(summary.sql.contains("GROUP BY u.name"));
        assert!(count.sql.contains("u.name NOT IN (?"));
        assert!(count.sql.contains("b.timestamp >= ?"));
        assert_eq!(
            count.params.as_slice(),
            &query.params[..count.params.len()],
            "the same filter binds the same values"
        );
        assert_eq!(summary.params, count.params);
    }

    #[test]
    fn a_global_filter_drops_the_world_condition() {
        let filter = parse_filter("r:#global", NOW).unwrap();
        let count = count_sql("minecraft:overworld", &filter);
        assert!(!count.sql.contains("w.name = ?"));
        assert!(count.params.is_empty());
    }

    #[test]
    fn a_world_override_is_bound_instead_of_the_argument() {
        let filter = parse_filter("r:#world_nether", NOW).unwrap();
        let built = block_query_sql("minecraft:overworld", &filter, Order::NewestFirst, 1, 0);
        assert_eq!(built.params[0], Value::Text("world_nether".to_owned()));
    }

    #[test]
    fn a_height_narrows_the_vertical_range() {
        let filter = parse_filter("c:0,64,0 r:4x1", NOW).unwrap();
        let built = block_query_sql("minecraft:overworld", &filter, Order::NewestFirst, 1, 0);
        assert!(built.sql.contains("b.y BETWEEN ? AND ?"));
        assert_eq!(built.params[3], Value::Integer(63));
        assert_eq!(built.params[4], Value::Integer(65));
    }

    #[test]
    fn an_empty_filter_still_scopes_the_query_to_its_world() {
        let built = block_query_sql(
            "minecraft:the_nether",
            &Filter::default(),
            Order::OldestFirst,
            1,
            0,
        );
        assert!(built.sql.contains("WHERE w.name = ?"));
        assert!(built.sql.contains("ORDER BY b.timestamp ASC"));
        assert_eq!(built.params.len(), 3);
    }

    #[test]
    fn command_flags_are_parsed_apart_from_the_filter() {
        let query = parse_query(
            "u:Alice t:1h #optimize #preview #count #summary #silent #verbose",
            NOW,
        )
        .unwrap();
        assert_eq!(query.filter.users, vec!["Alice".to_owned()]);
        assert_eq!(query.filter.since, Some(NOW - 3_600));
        assert_eq!(
            query.flags,
            Flags {
                optimize: true,
                preview: true,
                count: true,
                summary: true,
                silent: true,
                verbose: true,
            }
        );
        // The filter-only entry point drops the flags but keeps the filter.
        let filter = parse_filter("u:Alice #preview #count", NOW).unwrap();
        assert_eq!(filter.users, vec!["Alice".to_owned()]);
    }

    #[test]
    fn parse_flags_reads_flags_whatever_their_case_and_ignores_the_rest() {
        let flags = parse_flags("u:Alice #COUNT t:1h #Verbose Notch").unwrap();
        assert_eq!(
            flags,
            Flags {
                count: true,
                verbose: true,
                ..Flags::default()
            }
        );
        assert_eq!(parse_flags("u:Alice t:1h"), Ok(Flags::default()));
    }

    #[test]
    fn a_pseudo_user_is_a_user_filter_not_a_command_flag() {
        let query = parse_query("u:#tnt #preview", NOW).unwrap();
        assert_eq!(query.filter.users, vec!["#tnt".to_owned()]);
        assert!(query.flags.preview);

        let query = parse_query("#creeper", NOW).unwrap();
        assert_eq!(query.filter.users, vec!["#creeper".to_owned()]);
        assert_eq!(query.flags, Flags::default());
    }

    #[test]
    fn an_empty_hashtag_is_malformed() {
        assert!(matches!(
            parse_query("# t:1h", NOW),
            Err(FilterError::Malformed(_))
        ));
        assert!(matches!(parse_flags("#"), Err(FilterError::Malformed(_))));
    }

    #[test]
    fn durations_accept_decimals_concatenated_units_and_ranges() {
        let filter = parse_filter("t:1.5h", NOW).unwrap();
        assert_eq!(filter.since, Some(NOW - 5_400));
        assert_eq!(filter.until, None);

        let filter = parse_filter("t:5d2h", NOW).unwrap();
        assert_eq!(filter.since, Some(NOW - (5 * 86_400 + 2 * 3_600)));

        let filter = parse_filter("t:1h15m30s", NOW).unwrap();
        assert_eq!(filter.since, Some(NOW - (3_600 + 15 * 60 + 30)));

        let filter = parse_filter("t:90", NOW).unwrap();
        assert_eq!(filter.since, Some(NOW - 90));

        let filter = parse_filter("t:1.5h-3h", NOW).unwrap();
        assert_eq!(filter.since, Some(NOW - 3 * 3_600));
        assert_eq!(filter.until, Some(NOW - 5_400));
    }

    #[test]
    fn every_key_alias_lands_in_the_same_field() {
        for key in ["u", "user", "users", "p"] {
            let filter = parse_filter(&format!("{key}:Alice"), NOW).unwrap();
            assert_eq!(filter.users, vec!["Alice".to_owned()], "{key}");
        }
        for key in [
            "i", "include", "b", "block", "blocks", "item", "items", "type",
        ] {
            let filter = parse_filter(&format!("{key}:stone"), NOW).unwrap();
            assert_eq!(
                filter.include_materials,
                vec!["minecraft:stone".to_owned()],
                "{key}"
            );
        }
        for key in ["e", "exclude"] {
            let filter = parse_filter(&format!("{key}:stone"), NOW).unwrap();
            assert_eq!(
                filter.exclude_materials,
                vec!["minecraft:stone".to_owned()],
                "{key}"
            );
        }
        for key in ["a", "action"] {
            let filter = parse_filter(&format!("{key}:break"), NOW).unwrap();
            assert_eq!(filter.actions, vec![Action::BlockBreak], "{key}");
        }
        for key in ["r", "radius"] {
            let filter = parse_filter(&format!("{key}:8"), NOW).unwrap();
            assert_eq!(filter.radius.map(|area| area.radius), Some(8), "{key}");
        }
        for key in ["t", "time"] {
            let filter = parse_filter(&format!("{key}:2h"), NOW).unwrap();
            assert_eq!(filter.since, Some(NOW - 7_200), "{key}");
        }
    }
    #[test]
    fn large_pages_are_not_clamped_to_one_thousand() {
        let filter = Filter::default();
        let built = block_query_sql("minecraft:overworld", &filter, Order::NewestFirst, 5_000, 0);
        assert_eq!(built.params.last(), Some(&Value::Integer(0)));
        assert_eq!(
            built.params.get(built.params.len() - 2),
            Some(&Value::Integer(5_000))
        );
        let message = message_query_sql(
            "minecraft:overworld",
            &filter,
            Order::NewestFirst,
            2_500,
            50,
        );
        assert_eq!(
            message.params.get(message.params.len() - 2),
            Some(&Value::Integer(2_500))
        );
    }

    #[test]
    fn lookup_counts_total_every_table() {
        let counts = LookupCounts {
            blocks: 3,
            containers: 2,
            entities: 1,
            items: 4,
            messages: 5,
            sessions: 6,
            usernames: 7,
        };
        assert_eq!(counts.total(), 28);
    }

    #[test]
    fn every_lookup_table_has_a_count_sql() {
        let filter = parse_filter("u:Alice t:1h", NOW).unwrap();
        for (sql, table) in [
            (count_sql("minecraft:overworld", &filter).sql, "block_logs"),
            (
                count_message_sql("minecraft:overworld", &filter).sql,
                "message_logs",
            ),
            (
                count_item_sql("minecraft:overworld", &filter).sql,
                "item_logs",
            ),
            (count_session_sql(&filter).sql, "session_logs"),
            (count_username_sql(&filter).sql, "username_log"),
        ] {
            assert!(sql.starts_with("SELECT COUNT(*)"), "{sql}");
            assert!(sql.contains(table), "{sql}");
            assert!(sql.contains("WHERE"), "{sql}");
        }
    }
}
