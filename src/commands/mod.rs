//! `/co` command routing: the 15 CoreProtect 22.4 subcommands plus the
//! `network-debug` extension, all wired to [`CoreProtectService`].
//!
//! The pure engine owns the SQL and plans; this module only parses the line, checks the
//! moderator level, and turns the result into chat lines. World writes for a rollback live in
//! [`CoreProtectService::apply_move`], so the command handler never touches a world directly.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use sunrise_plugin_sdk::actor::{CommandActor, MessageSink};
use sunrise_plugin_sdk::config::ScopedConfigStore;
use sunrise_plugin_sdk::error::SdkResult;
use sunrise_plugin_sdk::manager::PluginContext;
use sunrise_plugin_sdk::plugin::CommandResult;
use sunrise_plugin_sdk::server::ServerContext;
use sunrise_plugin_sdk::spatial::Location;

use crate::config::Node;
use crate::inspect::{DEFAULT_PAGE_SIZE, MAX_PAGE_SIZE, action_label, humanize_age};
use crate::permissions::{Family, Levels, apply_grants, preview_node};
use crate::query::{Filter, Flags, Order, RadiusFilter, parse_flags, parse_query};
use crate::rollback::Direction;
use crate::sdk_plugin::{
    CoreProtectPlugin, CoreProtectService, PLUGIN_NAME, PendingRollback, actor_world,
    command_handler, command_spec, reload_config,
};
use crate::store::{BlockRow, ContainerRow, EntityRow, ItemRow, MessageRow};
use crate::types::{Action, Position, Timestamp, unix_now};

/// The `/co` aliases this dispatcher understands.
pub const ALIASES: &[(&str, &str)] = &[
    ("help", "help"),
    ("inspect", "inspect"),
    ("i", "inspect"),
    ("lookup", "lookup"),
    ("l", "lookup"),
    ("rollback", "rollback"),
    ("rb", "rollback"),
    ("restore", "restore"),
    ("rs", "restore"),
    ("undo", "undo"),
    ("apply", "apply"),
    ("cancel", "cancel"),
    ("import", "import"),
    ("purge", "purge"),
    ("pg", "purge"),
    ("near", "near"),
    ("status", "status"),
    ("reload", "reload"),
    ("consumer", "consumer"),
    ("teleport", "teleport"),
    ("tp", "teleport"),
    ("page", "page"),
    ("network-debug", "network-debug"),
];

/// The subcommands `/co help` lists.
pub const SUBCOMMANDS: &[(&str, &str)] = &[
    ("help", "show this list"),
    ("inspect, i", "toggle the click inspector"),
    (
        "lookup, l",
        "search the logs (<filters:filters> [#count:flag] [#summary:flag])",
    ),
    (
        "rollback, rb",
        "undo matching block changes (<filters:filters> [#preview:flag])",
    ),
    (
        "restore, rs",
        "re-apply matching block changes (<filters:filters> [#preview:flag])",
    ),
    (
        "undo [u:player] [#silent:flag] [#verbose:flag]",
        "undo your last rollback or restore",
    ),
    ("apply", "apply your pending preview"),
    (
        "cancel",
        "cancel your pending preview or active rollback job",
    ),
    ("import <path:path>", "import a Java CoreProtect database"),
    (
        "purge, pg",
        "delete rows matching [filters:filters] [#optimize:flag]",
    ),
    ("near", "list players within [radius:number]"),
    ("status", "show the engine and pipeline state"),
    ("reload", "re-read [coreprotect] and blacklist.txt"),
    (
        "consumer",
        "pause, resume, flush or inspect the log consumer",
    ),
    (
        "teleport, tp",
        "teleport to [world:world] <x:number> <y:number> <z:number>",
    ),
    ("page", "re-show page <page:number> of your last lookup"),
    ("network-debug", "show or toggle SQLite network debugging"),
];

/// Register the `/co` tree on the plugin context.
pub fn register(ctx: &mut PluginContext<'_>, service: Arc<CoreProtectService>) -> SdkResult<()> {
    ctx.register_command(command_spec(), command_handler(service))
}

/// The handler the plugin registers; also the seam tests call directly.
pub fn dispatch(
    service: &CoreProtectService,
    actor: &CommandActor,
    args: &[String],
    server: &mut dyn ServerContext,
    sink: &mut dyn MessageSink,
) -> CommandResult {
    let line = args.join(" ");
    let mut tokens = line.split_whitespace();
    let raw = tokens.next().unwrap_or("help");
    let rest: Vec<&str> = tokens.collect();
    let rest_line = rest.join(" ");
    let sub = normalize(raw);

    match sub {
        "help" => {
            if let Err(result) = require(service, actor, server, Node::Help) {
                return result;
            }
            reply(sink, "CoreProtect 22.4 (Sunrise) - /co");
            for (name, description) in SUBCOMMANDS {
                reply(sink, &format!("  /co {name} - {description}"));
            }
            CommandResult::Ok(None)
        }
        "inspect" => inspect(service, actor, server, sink, &rest_line),
        "lookup" => lookup(service, actor, server, sink, &rest_line),
        "rollback" => change(
            service,
            actor,
            server,
            sink,
            &rest_line,
            Direction::Rollback,
        ),
        "restore" => change(service, actor, server, sink, &rest_line, Direction::Restore),
        "undo" => undo(service, actor, server, sink, &rest_line),
        "apply" => apply(service, actor, server, sink, &rest_line),
        "cancel" => cancel(service, actor, server, sink, &rest_line),
        "import" => import_db(service, actor, server, sink, &rest_line),
        "purge" => purge(service, actor, server, sink, &rest_line),
        "near" => near(service, actor, server, sink, &rest_line),
        "status" => status(service, actor, server, sink),
        "reload" => reload(service, actor, server, sink),
        "consumer" => consumer(service, actor, server, sink, &rest_line),
        "teleport" => teleport(service, actor, server, sink, &rest_line),
        "page" => page(service, actor, server, sink, &rest_line),
        "network-debug" => network_debug(service, actor, server, sink, &rest_line),
        _ => {
            reply(
                sink,
                &format!("Unknown /co subcommand `{raw}`; try /co help"),
            );
            CommandResult::Usage("/co <subcommand:choice> [arguments:arguments]".to_owned())
        }
    }
}

fn normalize(raw: &str) -> &'static str {
    let lower = raw.to_ascii_lowercase();
    ALIASES
        .iter()
        .find(|(name, _)| *name == lower)
        .map(|(_, canonical)| *canonical)
        .unwrap_or("")
}

fn reply(sink: &mut dyn MessageSink, message: &str) {
    sink.send_message(message);
}

fn reply_lines(sink: &mut dyn MessageSink, lines: &[String]) {
    for line in lines {
        sink.send_message(line);
    }
}

fn staff_level(actor: &CommandActor, server: &mut dyn ServerContext) -> Option<u8> {
    let id = actor.player_id()?;
    let mut op = false;
    server.with_player(id, &mut |player| op = player.is_op());
    Some(if op { 4 } else { 0 })
}

fn permitted(
    service: &CoreProtectService,
    actor: &CommandActor,
    server: &mut dyn ServerContext,
    node: Node,
) -> bool {
    if actor.is_console() {
        return true;
    }
    let permission = format!("coreprotect.{}", node.key());
    if actor.has_permission(server.permissions(), &permission) {
        return true;
    }
    let config = service.config();
    let staff = staff_level(actor, server);
    let levels = Levels::resolve(&config.permissions, staff);
    match staff {
        // An operator keeps the level-table fallback, so a configured minimum still applies.
        Some(level) if level >= 4 => levels.allows(node),
        // A non-operator reaches a node only when the table names it explicitly. Without the
        // check, the level-0 inheritance would silently grant every unset subcommand.
        Some(_) => config.permissions.level_for(node).is_some() && levels.allows(node),
        None => false,
    }
}

fn require(
    service: &CoreProtectService,
    actor: &CommandActor,
    server: &mut dyn ServerContext,
    node: Node,
) -> Result<(), CommandResult> {
    if permitted(service, actor, server, node) {
        Ok(())
    } else {
        Err(CommandResult::Denied(format!(
            "You do not have permission to run /co {}",
            node.key()
        )))
    }
}

fn require_undo(
    service: &CoreProtectService,
    actor: &CommandActor,
    server: &mut dyn ServerContext,
) -> Result<(), CommandResult> {
    if permitted(service, actor, server, Node::Rollback)
        && permitted(service, actor, server, Node::Restore)
    {
        Ok(())
    } else {
        Err(CommandResult::Denied(
            "You need both rollback and restore permission to undo".to_owned(),
        ))
    }
}

// -- inspect ---------------------------------------------------------------

fn inspect(
    service: &CoreProtectService,
    actor: &CommandActor,
    server: &mut dyn ServerContext,
    sink: &mut dyn MessageSink,
    rest: &str,
) -> CommandResult {
    if let Err(result) = require(service, actor, server, Node::Inspect) {
        return result;
    }
    let parsed = match parse_query(rest, unix_now()) {
        Ok(parsed) => parsed,
        Err(error) => {
            reply(sink, &format!("Bad filter: {error}"));
            return CommandResult::Usage("/co inspect [page:number]".to_owned());
        }
    };
    if let Some(page) = parsed.filter.page {
        let rows = rows_for(service);
        match service.page(actor.name(), page, rows) {
            Some((page, pages, lines)) => {
                reply(sink, &format!("Inspector page {page}/{pages}"));
                reply_lines(sink, &lines);
            }
            None => reply(sink, "No inspection to page; click a block first."),
        }
        return CommandResult::Ok(None);
    }
    let enabled = service.toggle_inspector(actor.name());
    reply(
        sink,
        if enabled {
            "Inspector enabled; left-click a block to inspect it, right-click a container."
        } else {
            "Inspector disabled."
        },
    );
    CommandResult::Ok(None)
}

// -- lookup ----------------------------------------------------------------

fn lookup(
    service: &CoreProtectService,
    actor: &CommandActor,
    server: &mut dyn ServerContext,
    sink: &mut dyn MessageSink,
    rest: &str,
) -> CommandResult {
    if let Err(result) = require(service, actor, server, Node::Lookup) {
        return result;
    }
    let now = unix_now();
    let parsed = match parse_query(rest, now) {
        Ok(parsed) => parsed,
        Err(error) => {
            reply(sink, &format!("Bad filter: {error}"));
            return CommandResult::Usage(
                "/co lookup <filters:filters> [#count:flag] [#summary:flag]".to_owned(),
            );
        }
    };
    let flags = parsed.flags;
    let mut filter = parsed.filter;
    if let Err(result) = grant(service, actor, server, &mut filter) {
        return result;
    }
    if let Err(result) = apply_area(service, actor, &mut filter, rest, sink, false) {
        return result;
    }
    let world = actor_world(actor, server, &filter);
    let config = service.config();
    let rows = rows_for(service);

    if flags.count {
        match service.count(&world, filter) {
            Ok(count) => reply(sink, &format!("{count} block rows matched.")),
            Err(error) => reply(sink, &format!("Lookup failed: {error}")),
        }
        return CommandResult::Ok(None);
    }
    if flags.summary {
        match service.summary(&world, filter) {
            Ok(entries) if entries.is_empty() => reply(sink, "No rows matched."),
            Ok(entries) => {
                reply(sink, "Block rows per user:");
                for (user, count) in entries.into_iter().take(10) {
                    reply(sink, &format!("  {user}: {count}"));
                }
            }
            Err(error) => reply(sink, &format!("Lookup failed: {error}")),
        }
        return CommandResult::Ok(None);
    }

    let page = filter.page.unwrap_or(1).max(1);
    let rows = filter
        .rows
        .map(|requested| requested.clamp(1, MAX_PAGE_SIZE))
        .unwrap_or(rows);
    let counts = match service.lookup_counts(&world, filter.clone()) {
        Ok(counts) => counts,
        Err(error) => {
            reply(sink, &format!("Lookup failed: {error}"));
            return CommandResult::Error(error.to_string());
        }
    };
    let total = counts.total().max(0) as usize;
    let pages = total.div_ceil(rows as usize).max(1) as u32;
    if page > pages {
        if !flags.silent {
            reply(
                sink,
                &format!("No rows matched on page {page} (total {total}, {pages} page(s))."),
            );
        }
        return CommandResult::Ok(None);
    }
    let window = page.saturating_mul(rows);
    match collect(&world, &filter, service, window, flags.verbose) {
        Ok(mut lines) => {
            lines.sort_by_key(|(timestamp, _)| std::cmp::Reverse(*timestamp));
            let texts: Vec<String> = lines.into_iter().map(|(_, text)| text).collect();
            let start = (page as usize - 1) * rows as usize;
            let end = (start + rows as usize).min(texts.len());
            let slice = texts.get(start..end).unwrap_or(&[]);
            if slice.is_empty() {
                if !flags.silent {
                    reply(sink, "No rows matched.");
                }
            } else {
                reply_lines(sink, slice);
                if pages > 1 && !flags.silent {
                    reply(
                        sink,
                        &format!(
                            "Page {}/{pages} | total {total} | prev: /co l page:{} | next: /co l page:{}",
                            page.min(pages),
                            page.saturating_sub(1).max(1),
                            (page + 1).min(pages)
                        ),
                    );
                }
                service.remember_page(actor.name(), texts);
            }
            let _ = config;
            let _ = counts;
            CommandResult::Ok(None)
        }
        Err(error) => {
            reply(sink, &format!("Lookup failed: {error}"));
            CommandResult::Error(error)
        }
    }
}

fn collect(
    world: &str,
    filter: &Filter,
    service: &CoreProtectService,
    limit: u32,
    verbose: bool,
) -> Result<Vec<(Timestamp, String)>, String> {
    let now = unix_now();
    let mut lines: Vec<(Timestamp, String)> = Vec::new();
    let clone = filter.clone();
    for row in service
        .blocks(world, clone, Order::NewestFirst, limit, 0)
        .map_err(|error| error.to_string())?
    {
        lines.push((row.timestamp, block_line(&row, now, verbose)));
    }
    let clone = filter.clone();
    for row in service
        .containers(world, clone, limit, 0)
        .map_err(|error| error.to_string())?
    {
        lines.push((row.timestamp, container_line(&row, now, verbose)));
    }
    let clone = filter.clone();
    for row in service
        .entities(world, clone, limit, 0)
        .map_err(|error| error.to_string())?
    {
        lines.push((row.timestamp, entity_line(&row, now, verbose)));
    }
    let clone = filter.clone();
    for row in service
        .items(world, clone, Order::NewestFirst, limit, 0)
        .map_err(|error| error.to_string())?
    {
        lines.push((row.timestamp, item_line(&row, now, verbose)));
    }
    let clone = filter.clone();
    for row in service
        .messages(world, clone, Order::NewestFirst, limit, 0)
        .map_err(|error| error.to_string())?
    {
        lines.push((row.timestamp, message_line(&row, now, verbose)));
    }
    let clone = filter.clone();
    for row in service
        .sessions(clone, Order::NewestFirst, limit, 0)
        .map_err(|error| error.to_string())?
    {
        let verb = match row.action {
            Action::SessionLogin => "logged in",
            Action::SessionLogout => "logged out",
            _ => action_label(row.action),
        };
        let mut text = format!("[{}] {} {verb}", humanize_age(now, row.timestamp), row.user);
        if verbose {
            text.push_str(&format!(
                " [id={} action={}]",
                row.id,
                action_label(row.action)
            ));
        }
        lines.push((row.timestamp, text));
    }
    let clone = filter.clone();
    for row in service
        .usernames(clone, Order::NewestFirst, limit, 0)
        .map_err(|error| error.to_string())?
    {
        let mut text = format!(
            "[{}] {} renamed from {} to {}",
            humanize_age(now, row.timestamp),
            row.user,
            row.old_name,
            row.new_name
        );
        if verbose {
            text.push_str(&format!(" [id={}]", row.id));
        }
        lines.push((row.timestamp, text));
    }
    Ok(lines)
}

fn block_line(row: &BlockRow, now: Timestamp, verbose: bool) -> String {
    let block = row
        .new_mat
        .as_deref()
        .or(row.old_mat.as_deref())
        .unwrap_or("air");
    let mut text = format!(
        "[{}] {} {} {} {}",
        humanize_age(now, row.timestamp),
        row.user,
        action_label(row.action),
        block,
        coords(row.pos)
    );
    if verbose {
        text.push_str(&format!(
            " [id={} world={} pos={},{},{} old={} new={} rolled_back={}]",
            row.id,
            row.world,
            row.pos.x,
            row.pos.y,
            row.pos.z,
            row.old_mat.as_deref().unwrap_or("-"),
            row.new_mat.as_deref().unwrap_or("-"),
            row.rolled_back
        ));
    }
    text
}

fn container_line(row: &ContainerRow, now: Timestamp, verbose: bool) -> String {
    let mut text = format!(
        "[{}] {} {} {} x{} {}",
        humanize_age(now, row.timestamp),
        row.user,
        action_label(row.action),
        row.material,
        row.amount.abs(),
        coords(row.pos)
    );
    if verbose {
        text.push_str(&format!(
            " [id={} world={} pos={},{},{} slot_nbt={} rolled_back={}]",
            row.id,
            row.world,
            row.pos.x,
            row.pos.y,
            row.pos.z,
            row.item_nbt.as_deref().unwrap_or("-"),
            row.rolled_back
        ));
    }
    text
}

fn entity_line(row: &EntityRow, now: Timestamp, verbose: bool) -> String {
    let mut text = format!(
        "[{}] {} {} {} {}",
        humanize_age(now, row.timestamp),
        row.user,
        action_label(row.action),
        row.entity_type,
        coords(row.pos)
    );
    if verbose {
        text.push_str(&format!(
            " [id={} world={} pos={},{},{} nbt={} rolled_back={}]",
            row.id,
            row.world,
            row.pos.x,
            row.pos.y,
            row.pos.z,
            row.entity_nbt.as_deref().unwrap_or("-"),
            row.rolled_back
        ));
    }
    text
}

fn item_line(row: &ItemRow, now: Timestamp, verbose: bool) -> String {
    let mut text = format!(
        "[{}] {} {} {} x{} {}",
        humanize_age(now, row.timestamp),
        row.user,
        action_label(row.action),
        row.material,
        row.amount.abs(),
        coords(row.pos)
    );
    if verbose {
        text.push_str(&format!(
            " [id={} world={} pos={},{},{} nbt={} rolled_back={}]",
            row.id,
            row.world,
            row.pos.x,
            row.pos.y,
            row.pos.z,
            row.item_nbt.as_deref().unwrap_or("-"),
            row.rolled_back
        ));
    }
    text
}

fn message_line(row: &MessageRow, now: Timestamp, verbose: bool) -> String {
    let mut text = format!(
        "[{}] {} {}: {}",
        humanize_age(now, row.timestamp),
        row.user,
        action_label(row.action),
        row.message
    );
    if verbose {
        text.push_str(&format!(
            " [id={} world={} pos={},{},{} rolled_back={}]",
            row.id, row.world, row.pos.x, row.pos.y, row.pos.z, row.rolled_back
        ));
    }
    text
}

fn coords(pos: Position) -> String {
    format!("({}, {}, {})", pos.x, pos.y, pos.z)
}

fn rows_for(service: &CoreProtectService) -> u32 {
    service.config().lookup_rows.clamp(1, MAX_PAGE_SIZE)
}

/// Read every matching row, one 1,000-row page at a time.
///
/// A move must never stop at the first page: CoreProtect rolls back every row the filter matched.
fn query_all<T>(
    mut fetch: impl FnMut(u32, u32) -> Result<Vec<T>, crate::store::StoreError>,
) -> Result<Vec<T>, String> {
    const PAGE: u32 = 1_000;
    let mut all = Vec::new();
    let mut offset = 0u32;
    loop {
        let batch = fetch(PAGE, offset).map_err(|error| error.to_string())?;
        let count = u32::try_from(batch.len()).unwrap_or(u32::MAX);
        all.extend(batch);
        if count < PAGE {
            return Ok(all);
        }
        offset = offset.saturating_add(count);
    }
}

/// Refuse an explicit radius above the cap, then apply `default_radius` when the command wants
/// it. `/co lookup` passes `apply_default = false`: without `r:` CoreProtect 22.x searches every
/// block instead of narrowing to the player's default reach.
fn apply_area(
    service: &CoreProtectService,
    actor: &CommandActor,
    filter: &mut Filter,
    rest: &str,
    sink: &mut dyn MessageSink,
    apply_default: bool,
) -> Result<(), CommandResult> {
    let config = service.config();
    let explicit = rest.split_whitespace().any(|token| {
        let lower = token.to_ascii_lowercase();
        lower.starts_with("r:") || lower.starts_with("radius:")
    });
    if explicit {
        if let Some(area) = filter.radius
            && config.max_radius > 0
            && area.radius > config.max_radius
        {
            reply(
                sink,
                &format!(
                    "Radius {} exceeds the configured maximum of {}.",
                    area.radius, config.max_radius
                ),
            );
            return Err(CommandResult::Usage(
                "/co lookup|rollback|restore <filters:filters> (radius at most the configured maximum)"
                    .to_owned(),
            ));
        }
        return Ok(());
    }
    if !apply_default {
        // A bare `c:` centre does not bound lookup either; only an explicit `r:` does.
        filter.radius = None;
        return Ok(());
    }
    if filter.global {
        return Ok(());
    }
    if let Some(area) = filter.radius.as_mut() {
        // `c:` gave a center without `r:`; keep the center and use the default reach.
        area.radius = config.default_radius;
        return Ok(());
    }
    let Some(location) = actor.location() else {
        return Ok(());
    };
    let pos = location.block_pos();
    filter.radius = Some(RadiusFilter {
        center: Position::new(pos.x, pos.y, pos.z),
        radius: config.default_radius,
        height: None,
    });
    Ok(())
}

fn grant(
    service: &CoreProtectService,
    actor: &CommandActor,
    server: &mut dyn ServerContext,
    filter: &mut Filter,
) -> Result<(), CommandResult> {
    let config = service.config();
    let staff = staff_level(actor, server);
    let levels = Levels::resolve(&config.permissions, staff);
    match apply_grants(filter, levels, staff) {
        Ok(()) => Ok(()),
        Err(family) => Err(CommandResult::Denied(format!(
            "You do not have permission to read the {} family",
            family.keyword()
        ))),
    }
}

// -- rollback / restore ----------------------------------------------------

fn change(
    service: &CoreProtectService,
    actor: &CommandActor,
    server: &mut dyn ServerContext,
    sink: &mut dyn MessageSink,
    rest: &str,
    direction: Direction,
) -> CommandResult {
    let node = match direction {
        Direction::Rollback => Node::Rollback,
        Direction::Restore => Node::Restore,
    };
    if let Err(result) = require(service, actor, server, node) {
        return result;
    }
    let now = unix_now();
    let parsed = match parse_query(rest, now) {
        Ok(parsed) => parsed,
        Err(error) => {
            reply(sink, &format!("Bad filter: {error}"));
            return CommandResult::Usage(
                "/co rollback|restore <filters:filters> [#preview:flag]".to_owned(),
            );
        }
    };
    let flags: Flags = parsed.flags;
    let mut filter = parsed.filter;
    if let Err(result) = grant(service, actor, server, &mut filter) {
        return result;
    }
    if let Err(result) = apply_area(service, actor, &mut filter, rest, sink, true) {
        return result;
    }
    let world = actor_world(actor, server, &filter);
    let order = match direction {
        Direction::Rollback => Order::NewestFirst,
        Direction::Restore => Order::OldestFirst,
    };
    let block_filter = filter.clone();
    let container_filter = filter.clone();
    let entity_filter = filter.clone();
    let item_filter = filter;
    let blocks = query_all(|limit, offset| {
        service.blocks(&world, block_filter.clone(), order, limit, offset)
    });
    let containers = query_all(|limit, offset| {
        service.containers(&world, container_filter.clone(), limit, offset)
    });
    let entities =
        query_all(|limit, offset| service.entities(&world, entity_filter.clone(), limit, offset));
    let items =
        query_all(|limit, offset| service.items(&world, item_filter.clone(), order, limit, offset));
    let (blocks, containers, entities, items) = match (blocks, containers, entities, items) {
        (Ok(blocks), Ok(containers), Ok(entities), Ok(items)) => {
            (blocks, containers, entities, items)
        }
        (Err(error), _, _, _)
        | (_, Err(error), _, _)
        | (_, _, Err(error), _)
        | (_, _, _, Err(error)) => {
            reply(sink, &format!("Query failed: {error}"));
            return CommandResult::Error(error);
        }
    };
    let pending = PendingRollback {
        player: actor.name().to_owned(),
        direction,
        created: now,
        blocks,
        containers,
        entities,
        items,
    };
    if pending.total_rows() == 0 {
        reply(sink, "No rows matched.");
        return CommandResult::Ok(None);
    }
    if flags.preview {
        let (rows, seconds) = (pending.total_rows(), crate::rollback::PREVIEW_TTL);
        let config = service.config();
        let per_tick = usize::try_from(config.rollback_blocks_per_tick)
            .unwrap_or(usize::MAX)
            .max(1);
        let ticks = rows.div_ceil(per_tick);
        let mut worlds = BTreeSet::new();
        for row in &pending.blocks {
            worlds.insert(row.world.as_str());
        }
        for row in &pending.containers {
            worlds.insert(row.world.as_str());
        }
        for row in &pending.entities {
            worlds.insert(row.world.as_str());
        }
        for row in &pending.items {
            worlds.insert(row.world.as_str());
        }
        let blocks = pending.blocks.len();
        let containers = pending.containers.len();
        let entities = pending.entities.len();
        let items = pending.items.len();
        let world_count = worlds.len();
        let now = unix_now();
        let verbose_lines: Vec<String> = if flags.verbose {
            let mut detail = Vec::new();
            detail.extend(pending.blocks.iter().map(|row| block_line(row, now, true)));
            detail.extend(
                pending
                    .containers
                    .iter()
                    .map(|row| container_line(row, now, true)),
            );
            detail.extend(
                pending
                    .entities
                    .iter()
                    .map(|row| entity_line(row, now, true)),
            );
            detail.extend(pending.items.iter().map(|row| item_line(row, now, true)));
            detail
        } else {
            Vec::new()
        };
        service.set_preview(pending);
        if !flags.silent {
            reply(
                sink,
                &format!(
                    "Previewing {rows} row(s): blocks={blocks}, containers={containers}, entities={entities}, items={items}, worlds={world_count}, estimated ticks={ticks} ({per_tick} rows/tick); run /co apply within {seconds}s or /co cancel."
                ),
            );
        }
        if flags.verbose {
            reply_lines(sink, &verbose_lines);
        }
        return CommandResult::Ok(None);
    }
    let (id, counts) = match service.apply_move(
        server,
        actor.name(),
        direction,
        &pending.blocks,
        &pending.containers,
        &pending.entities,
        &pending.items,
    ) {
        Ok(result) => result,
        Err(error) => {
            reply(sink, &format!("Apply failed: {error}"));
            return CommandResult::Error(error);
        }
    };
    let verb = match direction {
        Direction::Rollback => "Rolled back",
        Direction::Restore => "Restored",
    };
    let partial = if counts.failed() > 0 {
        format!(
            " WARNING: applied {} of {} row(s); the rest could not be written.",
            counts.total(),
            counts.attempted
        )
    } else {
        String::new()
    };
    if !flags.silent {
        reply(
            sink,
            &format!(
                "{verb} {} row(s) in {} chunk(s) [rollback #{id}]: {} block(s), {} container(s), {} entity(ies), {} item(s). Use /co undo within the session to revert.{partial}",
                counts.total(),
                counts.chunks,
                counts.blocks,
                counts.containers,
                counts.entities,
                counts.items
            ),
        );
    }
    CommandResult::Ok(None)
}

fn apply(
    service: &CoreProtectService,
    actor: &CommandActor,
    server: &mut dyn ServerContext,
    sink: &mut dyn MessageSink,
    rest: &str,
) -> CommandResult {
    let flags = parse_flags(rest).unwrap_or_default();
    let Some(pending) = service.take_preview(actor.name()) else {
        reply(
            sink,
            "No pending preview (or it expired); run /co rollback #preview first.",
        );
        return CommandResult::Ok(None);
    };
    let node = preview_node(pending.direction == Direction::Restore);
    if let Err(result) = require(service, actor, server, node) {
        service.set_preview(pending);
        return result;
    }
    match service.apply_move(
        server,
        actor.name(),
        pending.direction,
        &pending.blocks,
        &pending.containers,
        &pending.entities,
        &pending.items,
    ) {
        Ok((id, counts)) => {
            let verb = match pending.direction {
                Direction::Rollback => "Rolled back",
                Direction::Restore => "Restored",
            };
            let partial = if counts.failed() > 0 {
                format!(
                    " WARNING: applied {} of {} row(s); the rest could not be written.",
                    counts.total(),
                    counts.attempted
                )
            } else {
                String::new()
            };
            if !flags.silent {
                reply(
                    sink,
                    &format!(
                        "{verb} {} row(s) in {} chunk(s) [rollback #{id}].{partial}",
                        counts.total(),
                        counts.chunks
                    ),
                );
            }
        }
        Err(error) => {
            // The move never committed; leave the preview in place so the moderator can retry.
            service.set_preview(pending);
            reply(sink, &format!("Apply failed: {error}"));
            return CommandResult::Error(error);
        }
    }
    CommandResult::Ok(None)
}

fn cancel(
    service: &CoreProtectService,
    actor: &CommandActor,
    _server: &mut dyn ServerContext,
    sink: &mut dyn MessageSink,
    rest: &str,
) -> CommandResult {
    let flags = parse_flags(rest).unwrap_or_default();
    let preview_cancelled = service.cancel_preview(actor.name());
    match service.cancel_active_rollback(actor.name()) {
        Ok(jobs_cancelled) => {
            if preview_cancelled || jobs_cancelled > 0 {
                if !flags.silent {
                    let mut parts = Vec::new();
                    if preview_cancelled {
                        parts.push("pending preview cancelled".to_owned());
                    }
                    if jobs_cancelled > 0 {
                        parts.push(format!("{jobs_cancelled} active rollback job(s) cancelled"));
                    }
                    reply(sink, &format!("Cancelled: {}.", parts.join(", ")));
                }
            } else {
                reply(sink, "No pending preview or active rollback to cancel.");
            }
            CommandResult::Ok(None)
        }
        Err(error) => {
            if preview_cancelled && !flags.silent {
                reply(sink, "Pending preview cancelled.");
            }
            reply(sink, &format!("Cancel failed: {error}"));
            CommandResult::Error(error)
        }
    }
}

fn undo(
    service: &CoreProtectService,
    actor: &CommandActor,
    server: &mut dyn ServerContext,
    sink: &mut dyn MessageSink,
    rest: &str,
) -> CommandResult {
    if let Err(result) = require_undo(service, actor, server) {
        return result;
    }
    let now = unix_now();
    let (flags, filter) = match parse_query(rest, now) {
        Ok(parsed) => (parsed.flags, parsed.filter),
        Err(error) => {
            reply(sink, &format!("Bad filter: {error}"));
            return CommandResult::Usage(
                "/co undo [u:player] [#silent:flag] [#verbose:flag]".to_owned(),
            );
        }
    };
    let explicit_user = filter
        .users
        .first()
        .filter(|name| !name.is_empty())
        .cloned();
    let target: Option<String> = if explicit_user.is_some() {
        explicit_user
    } else if actor.is_console() {
        None
    } else {
        Some(actor.name().to_owned())
    };
    match service.undo_last_for_user(server, target.as_deref()) {
        Ok(Some((info, counts))) => {
            if counts.failed() > 0 {
                reply(
                    sink,
                    &format!(
                        "Undo of rollback #{} incomplete: applied {} of {} row(s); the move stays pending, run /co undo again to finish.",
                        info.id,
                        counts.total(),
                        counts.attempted
                    ),
                );
                return CommandResult::Error("undo incomplete".to_owned());
            }
            if !flags.silent {
                reply(
                    sink,
                    &format!(
                        "Undid rollback #{} ({} by {}): {} row(s) in {} chunk(s).",
                        info.id,
                        info.direction,
                        info.user,
                        counts.total(),
                        counts.chunks
                    ),
                );
            }
            CommandResult::Ok(None)
        }
        Ok(None) => {
            let message = match target.as_deref() {
                Some(user) => format!("There is no rollback by {user} left to undo."),
                None => "There is no rollback left to undo.".to_owned(),
            };
            reply(sink, &message);
            CommandResult::Ok(None)
        }
        Err(error) => {
            reply(sink, &format!("Undo failed: {error}"));
            CommandResult::Error(error)
        }
    }
}

// -- purge / near / status -------------------------------------------------

fn purge(
    service: &CoreProtectService,
    actor: &CommandActor,
    server: &mut dyn ServerContext,
    sink: &mut dyn MessageSink,
    rest: &str,
) -> CommandResult {
    if let Err(result) = require(service, actor, server, Node::Purge) {
        return result;
    }
    let now = unix_now();
    let mut optimize = false;
    let mut tokens: Vec<String> = Vec::new();
    for token in rest.split_whitespace() {
        if token.eq_ignore_ascii_case("#optimize") {
            optimize = true;
            continue;
        }
        if !token.contains(':') && parse_duration(token).is_some() {
            tokens.push(format!("t:{token}"));
        } else {
            tokens.push(token.to_owned());
        }
    }
    if tokens.is_empty() {
        reply(sink, "Usage: /co purge [filters:filters] [#optimize:flag]");
        return CommandResult::Usage("/co purge [filters:filters] [#optimize:flag]".to_owned());
    }
    let parsed = match parse_query(&tokens.join(" "), now) {
        Ok(parsed) => parsed,
        Err(error) => {
            reply(sink, &format!("Bad filter: {error}"));
            return CommandResult::Usage("/co purge [filters:filters] [#optimize:flag]".to_owned());
        }
    };
    let flags = parsed.flags;
    optimize = optimize || flags.optimize;
    let filter = parsed.filter;
    if !filter.excluded_users.is_empty() || filter.users.len() > 1 {
        reply(
            sink,
            "Purge accepts at most one `u:user` filter and no excluded users.",
        );
        return CommandResult::Usage("/co purge [filters:filters] [#optimize:flag]".to_owned());
    }
    if filter.until.is_some() || filter.radius.is_some() {
        reply(
            sink,
            "Purge supports r:#world, u:user and t:duration filters (no radius/window end).",
        );
        return CommandResult::Usage(
            "/co purge [t:duration] [u:player] [r:world] [#optimize:flag]".to_owned(),
        );
    }
    let world = if filter.global {
        None
    } else {
        filter.world.as_deref()
    };
    let user = filter.users.first().map(String::as_str);
    let older_than_secs = filter.since.map(|since| now.saturating_sub(since).max(0));
    let mut detail = Vec::new();
    if let Some(world) = world {
        detail.push(format!("world {world}"));
    }
    if let Some(user) = user {
        detail.push(format!("user {user}"));
    }
    if let Some(seconds) = older_than_secs {
        detail.push(format!("older than {seconds}s"));
    }
    let detail = if detail.is_empty() {
        "all rows".to_owned()
    } else {
        detail.join(", ")
    };
    match service.purge_with_filter(world, user, older_than_secs) {
        Ok(rows) => {
            if optimize {
                match service.optimize() {
                    Ok(()) => {
                        if !flags.silent {
                            reply(
                                sink,
                                &format!(
                                    "Purged {rows} row(s) matching {detail}; database compacted (VACUUM)."
                                ),
                            );
                        }
                    }
                    Err(error) => {
                        reply(
                            sink,
                            &format!("Purged {rows} row(s), but compaction failed: {error}"),
                        );
                        return CommandResult::Error(error);
                    }
                }
            } else if !flags.silent {
                reply(sink, &format!("Purged {rows} row(s) matching {detail}."));
            }
            CommandResult::Ok(None)
        }
        Err(error) => {
            reply(sink, &format!("Purge failed: {error}"));
            CommandResult::Error(error.to_string())
        }
    }
}

fn import_db(
    service: &CoreProtectService,
    actor: &CommandActor,
    server: &mut dyn ServerContext,
    sink: &mut dyn MessageSink,
    rest: &str,
) -> CommandResult {
    let allowed = permitted(service, actor, server, Node::Purge)
        || actor.has_permission(server.permissions(), "coreprotect.admin");
    if !allowed {
        return CommandResult::Denied(
            "You need coreprotect.purge (or admin) permission to import".to_owned(),
        );
    }
    let flags = parse_flags(rest).unwrap_or_default();
    let raw = rest
        .split_whitespace()
        .filter(|token| !token.starts_with('#'))
        .collect::<Vec<_>>()
        .join(" ");
    let path = raw.trim().trim_matches('"').trim_matches('\'');
    if path.is_empty() {
        reply(sink, "Usage: /co import <path:path>");
        return CommandResult::Usage("/co import <path:path>".to_owned());
    }
    match service.import_java_db(Path::new(path)) {
        Ok(stats) => {
            if !flags.silent {
                reply(
                    sink,
                    &format!(
                        "Imported Java CoreProtect database: worlds={}, users={}, materials={}, blocks={}, containers={}.",
                        stats.worlds, stats.users, stats.materials, stats.blocks, stats.containers
                    ),
                );
            }
            CommandResult::Ok(None)
        }
        Err(error) => {
            reply(sink, &format!("Import failed: {error}"));
            CommandResult::Error(error)
        }
    }
}

fn near(
    service: &CoreProtectService,
    actor: &CommandActor,
    server: &mut dyn ServerContext,
    sink: &mut dyn MessageSink,
    rest: &str,
) -> CommandResult {
    if let Err(result) = require(service, actor, server, Node::Near) {
        return result;
    }
    let config = service.config();
    let radius = rest
        .split_whitespace()
        .next()
        .and_then(|token| token.trim_start_matches("r:").parse::<u32>().ok())
        .unwrap_or(config.default_radius);
    let radius = if config.max_radius == 0 {
        radius
    } else {
        radius.min(config.max_radius)
    };
    let Some(origin) = actor.location().cloned() else {
        reply(sink, "Only a player can run /co near.");
        return CommandResult::Ok(None);
    };
    let players = server.online_players();
    let mut found: Vec<(f64, String)> = Vec::new();
    for player in players {
        let mut location = None;
        server.with_player(player.id, &mut |view| location = Some(view.location()));
        let Some(location) = location else {
            continue;
        };
        if location.world != origin.world {
            continue;
        }
        let dx = location.x - origin.x;
        let dy = location.y - origin.y;
        let dz = location.z - origin.z;
        let distance = (dx * dx + dy * dy + dz * dz).sqrt();
        if distance <= f64::from(radius) {
            found.push((distance, player.name.clone()));
        }
    }
    found.sort_by(|left, right| left.0.total_cmp(&right.0));
    if found.is_empty() {
        reply(sink, &format!("No players within {radius} blocks."));
    } else {
        reply(sink, &format!("Players within {radius} blocks:"));
        for (distance, name) in found {
            reply(sink, &format!("  {name} - {distance:.1}m"));
        }
    }
    CommandResult::Ok(None)
}

fn status(
    service: &CoreProtectService,
    actor: &CommandActor,
    server: &mut dyn ServerContext,
    sink: &mut dyn MessageSink,
) -> CommandResult {
    if let Err(result) = require(service, actor, server, Node::Status) {
        return result;
    }
    let stats = service.stats();
    let config = service.config();
    reply(sink, "CoreProtect status");
    reply(sink, &format!("  version: {}", env!("CARGO_PKG_VERSION")));
    reply(
        sink,
        &format!("  database: {}", service.database().display()),
    );
    reply(sink, &format!("  consumer paused: {}", stats.paused));
    reply(
        sink,
        &format!(
            "  pushed: {} | written: {} | dropped: {} | suppressed: {}",
            stats.pushed, stats.written, stats.dropped, stats.suppressed
        ),
    );
    reply(
        sink,
        &format!(
            "  failed batches: {} | overflowed: {} | pending previews: {}",
            stats.failed_batches,
            stats.overflowed,
            service.preview_count()
        ),
    );
    if let Some(error) = stats.last_error {
        reply(sink, &format!("  last error: {error}"));
    }
    reply(
        sink,
        &format!(
            "  lookup rows: {} | default radius: {} | rollback entities: {}",
            config.lookup_rows, config.default_radius, config.rollback_entities
        ),
    );
    CommandResult::Ok(None)
}

fn reload(
    service: &CoreProtectService,
    actor: &CommandActor,
    server: &mut dyn ServerContext,
    sink: &mut dyn MessageSink,
) -> CommandResult {
    if let Err(result) = require(service, actor, server, Node::Reload) {
        return result;
    }
    // Read through the same namespace `on_enable` wrote to: scoped, not the host-shared store.
    let scoped = ScopedConfigStore::new(server.config(), PLUGIN_NAME);
    match reload_config(&scoped, service) {
        Ok(config) => {
            reply(
                sink,
                &format!(
                    "Reloaded [coreprotect]: enabled={}, lookup_rows={}, default_radius={}.",
                    config.enabled, config.lookup_rows, config.default_radius
                ),
            );
            CommandResult::Ok(None)
        }
        Err(error) => {
            reply(sink, &format!("Reload failed: {error}"));
            CommandResult::Error(error)
        }
    }
}

fn consumer(
    service: &CoreProtectService,
    actor: &CommandActor,
    server: &mut dyn ServerContext,
    sink: &mut dyn MessageSink,
    rest: &str,
) -> CommandResult {
    if let Err(result) = require(service, actor, server, Node::Consumer) {
        return result;
    }
    let action = rest.split_whitespace().next().unwrap_or("status");
    match action.to_ascii_lowercase().as_str() {
        "pause" => {
            service.set_paused(true);
            reply(
                sink,
                "Log consumer paused; new events are dropped and counted.",
            );
        }
        "resume" => {
            service.set_paused(false);
            reply(sink, "Log consumer resumed.");
        }
        "flush" => match service.flush() {
            Ok(()) => reply(sink, "Log consumer flushed."),
            Err(error) => {
                reply(sink, &format!("Flush failed: {error}"));
                return CommandResult::Error(error);
            }
        },
        _ => {
            let stats = service.stats();
            reply(
                sink,
                &format!(
                    "Consumer {} | queue pushed={} written={} dropped={} failed={}",
                    if stats.paused { "paused" } else { "running" },
                    stats.pushed,
                    stats.written,
                    stats.dropped,
                    stats.failed_batches
                ),
            );
        }
    }
    CommandResult::Ok(None)
}

fn teleport(
    service: &CoreProtectService,
    actor: &CommandActor,
    server: &mut dyn ServerContext,
    sink: &mut dyn MessageSink,
    rest: &str,
) -> CommandResult {
    if let Err(result) = require(service, actor, server, Node::Lookup) {
        return result;
    }
    let Some(player_id) = actor.player_id() else {
        reply(sink, "Only a player can teleport.");
        return CommandResult::Ok(None);
    };
    let tokens: Vec<&str> = rest.split_whitespace().collect();
    let origin = actor.location().cloned();
    let (world, coords) = match tokens.as_slice() {
        [x, y, z] => {
            let Some(origin) = origin else {
                reply(sink, "No world context; name the world explicitly.");
                return CommandResult::Ok(None);
            };
            (origin.world.clone(), (*x, *y, *z))
        }
        [world, x, y, z] => match sunrise_plugin_sdk::identity::WorldId::new(*world) {
            Ok(world) => (world, (*x, *y, *z)),
            Err(error) => {
                reply(sink, &format!("Bad world: {error}"));
                return CommandResult::Usage(
                    "/co tp [world:world] <x:number> <y:number> <z:number>".to_owned(),
                );
            }
        },
        _ => {
            reply(
                sink,
                "Usage: /co tp [world:world] <x:number> <y:number> <z:number>",
            );
            return CommandResult::Usage(
                "/co tp [world:world] <x:number> <y:number> <z:number>".to_owned(),
            );
        }
    };
    let (Ok(x), Ok(y), Ok(z)) = (coords.0.parse(), coords.1.parse(), coords.2.parse()) else {
        reply(sink, "Coordinates must be numbers.");
        return CommandResult::Usage(
            "/co tp [world:world] <x:number> <y:number> <z:number>".to_owned(),
        );
    };
    let mut moved = false;
    server.with_player(player_id, &mut |player| {
        moved = player
            .teleport(Location::at(world.clone(), x, y, z))
            .is_ok();
    });
    if moved {
        reply(sink, &format!("Teleported to {x}, {y}, {z}."));
        CommandResult::Ok(None)
    } else {
        reply(sink, "Teleport failed; the world may not be loaded.");
        CommandResult::Error("teleport failed".to_owned())
    }
}

fn page(
    service: &CoreProtectService,
    actor: &CommandActor,
    server: &mut dyn ServerContext,
    sink: &mut dyn MessageSink,
    rest: &str,
) -> CommandResult {
    if let Err(result) = require(service, actor, server, Node::Lookup) {
        return result;
    }
    let page = rest
        .split_whitespace()
        .next()
        .map(|token| token.trim_start_matches("page:"))
        .and_then(|value| value.parse::<u32>().ok())
        .unwrap_or(1);
    match service.page(actor.name(), page, rows_for(service)) {
        Some((page, pages, lines)) => {
            reply(sink, &format!("Page {page}/{pages}"));
            reply_lines(sink, &lines);
            CommandResult::Ok(None)
        }
        None => {
            reply(sink, "No lookup to page; run /co lookup first.");
            CommandResult::Ok(None)
        }
    }
}

fn network_debug(
    service: &CoreProtectService,
    actor: &CommandActor,
    server: &mut dyn ServerContext,
    sink: &mut dyn MessageSink,
    rest: &str,
) -> CommandResult {
    if let Err(result) = require(service, actor, server, Node::Status) {
        return result;
    }
    match rest
        .split_whitespace()
        .next()
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("on") => {
            service.set_network_debug(true);
            reply(
                sink,
                "Network debugging enabled (SQLite build: no network traffic).",
            );
        }
        Some("off") => {
            service.set_network_debug(false);
            reply(sink, "Network debugging disabled.");
        }
        _ => reply(
            sink,
            &format!(
                "Network debugging is {}; this build is SQLite-only, so there is no remote traffic to trace. Use /co network-debug on|off.",
                if service.network_debug() { "on" } else { "off" }
            ),
        ),
    }
    CommandResult::Ok(None)
}

/// Parse a CP duration such as `30m`, `2.5h`, `5d2h`, `3mo` or `1w`.
fn parse_duration(input: &str) -> Option<i64> {
    let input = input.trim();
    if input.is_empty() {
        return None;
    }
    let bytes = input.as_bytes();
    let mut cursor = 0;
    let mut total = 0.0_f64;
    while cursor < bytes.len() {
        let start = cursor;
        while cursor < bytes.len() && (bytes[cursor].is_ascii_digit() || bytes[cursor] == b'.') {
            cursor += 1;
        }
        if cursor == start {
            return None;
        }
        let value: f64 = input[start..cursor].parse().ok()?;
        // `mo` must be tested before the single-letter `m`, as in query.rs.
        let (multiplier, next) = if input[cursor..].starts_with("mo") {
            (2_592_000.0, cursor + 2)
        } else if cursor < bytes.len() {
            let multiplier = match bytes[cursor].to_ascii_lowercase() {
                b's' => 1.0,
                b'm' => 60.0,
                b'h' => 3_600.0,
                b'd' => 86_400.0,
                b'w' => 604_800.0,
                b'y' => 31_536_000.0,
                _ => return None,
            };
            (multiplier, cursor + 1)
        } else {
            // A trailing bare number is a count of seconds, as CP accepts.
            (1.0, cursor)
        };
        total += value * multiplier;
        cursor = next;
    }
    if !total.is_finite() || total <= 0.0 {
        return None;
    }
    Some(total.round() as i64)
}

#[allow(dead_code)]
fn family_keyword(family: Family) -> &'static str {
    family.keyword()
}

#[allow(dead_code)]
fn default_page_size() -> u32 {
    DEFAULT_PAGE_SIZE
}

/// The plugin descriptor is re-exported for callers that only import this module.
pub type Plugin = CoreProtectPlugin;

#[cfg(test)]
mod tests {
    use super::*;
    use sunrise_plugin_sdk::actor::VecMessageSink;
    use sunrise_plugin_sdk::live_host::LiveServerHost;

    fn service() -> CoreProtectService {
        match CoreProtectService::open_in_memory(crate::config::CoreProtectConfig::default()) {
            Ok(service) => service,
            Err(error) => panic!("in-memory engine: {error}"),
        }
    }

    fn run(service: &CoreProtectService, line: &str) -> (CommandResult, Vec<String>) {
        let mut server = LiveServerHost::new();
        let actor = CommandActor::console();
        let mut sink = VecMessageSink::new();
        let result = dispatch(service, &actor, &[line.to_owned()], &mut server, &mut sink);
        (result, sink.0)
    }

    #[test]
    fn help_and_status_render() {
        let service = service();
        let (result, lines) = run(&service, "help");
        assert!(result.is_ok());
        assert!(lines.iter().any(|line| line.contains("rollback")));
        let (result, lines) = run(&service, "status");
        assert!(result.is_ok());
        assert!(lines.iter().any(|line| line.contains("database")));
    }

    #[test]
    fn an_unknown_subcommand_returns_usage() {
        let service = service();
        let (result, _) = run(&service, "bogus");
        assert!(matches!(result, CommandResult::Usage(_)));
    }

    #[test]
    fn inspect_toggles_and_pages() {
        let service = service();
        let (_, lines) = run(&service, "inspect");
        assert!(lines.join(" ").contains("enabled"));
        let (_, lines) = run(&service, "inspect");
        assert!(lines.join(" ").contains("disabled"));
    }

    #[test]
    fn rollback_writes_the_old_block() {
        use crate::types::{BlockRecord, LogEvent};
        use sunrise_plugin_sdk::identity::WorldId;
        use sunrise_plugin_sdk::item::MaterialId;
        use sunrise_plugin_sdk::spatial::BlockPos;
        use sunrise_plugin_sdk::world::{BlockState, MockWorld, World};

        let service = service();
        let world_id = match WorldId::new("minecraft:overworld") {
            Ok(world) => world,
            Err(error) => panic!("world id: {error}"),
        };
        let pos = BlockPos::new(1, 64, 1);
        let stone = match MaterialId::minecraft("stone") {
            Ok(material) => material,
            Err(error) => panic!("material: {error}"),
        };
        let air = match MaterialId::minecraft("air") {
            Ok(material) => material,
            Err(error) => panic!("material: {error}"),
        };
        let mut world = MockWorld::new(world_id.clone());
        if let Err(error) = world.set_block(pos, BlockState::new(stone)) {
            panic!("seed world: {error}");
        }
        let mut host = LiveServerHost::new();
        host.server_mut().add_world(world);

        let mut record = BlockRecord::new(
            "Alice",
            "minecraft:overworld",
            Position::new(1, 64, 1),
            Action::BlockPlace,
        );
        record.old_mat = Some("minecraft:air".to_owned());
        record.new_mat = Some("minecraft:stone".to_owned());
        service.log(LogEvent::Block(record));
        if let Err(error) = service.flush() {
            panic!("flush: {error}");
        }

        let actor = CommandActor::console();
        let mut sink = VecMessageSink::new();
        let result = dispatch(
            &service,
            &actor,
            &["rollback".to_owned()],
            &mut host,
            &mut sink,
        );
        assert!(result.is_ok(), "{:?}", sink.0);

        let mut found = None;
        host.with_world(&world_id, &mut |live| {
            found = Some(live.get_block(pos).material)
        });
        assert_eq!(found, Some(air));
    }

    #[test]
    fn durations_follow_coreprotect() {
        assert_eq!(parse_duration("30m"), Some(1_800));
        assert_eq!(parse_duration("1h"), Some(3_600));
        assert_eq!(parse_duration("5d2h"), Some(5 * 86_400 + 7_200));
        assert_eq!(parse_duration("90"), Some(90));
        assert_eq!(parse_duration("nope"), None);
    }
}
