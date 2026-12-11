//! `/co` command routing: the 15 CoreProtect 22.4 subcommands plus the
//! `network-debug` extension, all wired to [`CoreProtectService`].
//!
//! The pure engine owns the SQL and plans; this module only parses the line, checks the
//! moderator level, and turns the result into chat lines. World writes for a rollback live in
//! [`CoreProtectService::apply_move`], so the command handler never touches a world directly.

use std::sync::Arc;

use sunrise_plugin_sdk::actor::{CommandActor, MessageSink};
use sunrise_plugin_sdk::command::CommandContext;
use sunrise_plugin_sdk::error::SdkResult;
use sunrise_plugin_sdk::manager::PluginContext;
use sunrise_plugin_sdk::plugin::CommandResult;
use sunrise_plugin_sdk::server::ServerContext;
use sunrise_plugin_sdk::spatial::Location;

use crate::config::Node;
use crate::inspect::{DEFAULT_PAGE_SIZE, MAX_PAGE_SIZE, action_label, humanize_age};
use crate::permissions::{Family, Levels, apply_grants};
use crate::query::{Filter, Flags, Order, RadiusFilter, parse_query};
use crate::rollback::Direction;
use crate::sdk_plugin::{
    CoreProtectPlugin, CoreProtectService, PendingRollback, actor_world, command_handler,
    command_spec, reload_config,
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
    ("lookup, l", "search the logs (<filters> [#count|#summary])"),
    (
        "rollback, rb",
        "undo matching block changes (<filters> [#preview])",
    ),
    (
        "restore, rs",
        "re-apply matching block changes (<filters> [#preview])",
    ),
    ("undo", "undo the last rollback or restore"),
    ("apply", "apply your pending preview"),
    ("cancel", "drop your pending preview"),
    ("purge, pg", "delete rows older than <duration>"),
    ("near", "list players within [radius]"),
    ("status", "show the engine and pipeline state"),
    ("reload", "re-read [coreprotect] and blacklist.txt"),
    (
        "consumer",
        "pause, resume, flush or inspect the log consumer",
    ),
    ("teleport, tp", "teleport to [world] <x> <y> <z>"),
    ("page", "re-show page <n> of your last lookup"),
    ("network-debug", "show or toggle SQLite network debugging"),
];

/// Register the `/co` tree on the plugin context.
pub fn register(ctx: &mut PluginContext<'_>, service: Arc<CoreProtectService>) -> SdkResult<()> {
    ctx.register_command(command_spec(), command_handler(service))
}

/// The handler the plugin registers; also the seam tests call directly.
pub fn dispatch(
    service: &CoreProtectService,
    context: &CommandContext<'_>,
    server: &mut dyn ServerContext,
    sink: &mut dyn MessageSink,
) -> CommandResult {
    let line = context.args.join(" ");
    let mut tokens = line.split_whitespace();
    let raw = tokens.next().unwrap_or("help");
    let rest: Vec<&str> = tokens.collect();
    let rest_line = rest.join(" ");
    let sub = normalize(raw);

    match sub {
        "help" => {
            if let Err(result) = require(service, context.actor, server, Node::Help) {
                return result;
            }
            reply(sink, "CoreProtect 22.4 (Sunrise) - /co");
            for (name, description) in SUBCOMMANDS {
                reply(sink, &format!("  /co {name} - {description}"));
            }
            CommandResult::Ok(None)
        }
        "inspect" => inspect(service, context.actor, server, sink, &rest_line),
        "lookup" => lookup(service, context.actor, server, sink, &rest_line),
        "rollback" => change(
            service,
            context.actor,
            server,
            sink,
            &rest_line,
            Direction::Rollback,
        ),
        "restore" => change(
            service,
            context.actor,
            server,
            sink,
            &rest_line,
            Direction::Restore,
        ),
        "undo" => undo(service, context.actor, server, sink),
        "apply" => apply(service, context.actor, server, sink),
        "cancel" => cancel(service, context.actor, server, sink),
        "purge" => purge(service, context.actor, server, sink, &rest_line),
        "near" => near(service, context.actor, server, sink, &rest_line),
        "status" => status(service, context.actor, server, sink),
        "reload" => reload(service, context.actor, server, sink),
        "consumer" => consumer(service, context.actor, server, sink, &rest_line),
        "teleport" => teleport(service, context.actor, server, sink, &rest_line),
        "page" => page(service, context.actor, server, sink, &rest_line),
        "network-debug" => network_debug(service, context.actor, server, sink, &rest_line),
        _ => {
            reply(
                sink,
                &format!("Unknown /co subcommand `{raw}`; try /co help"),
            );
            CommandResult::Usage("/co <help|inspect|lookup|rollback|restore|undo|apply|cancel|purge|near|status|reload|consumer|teleport|page|network-debug> [args...]".to_owned())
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
            return CommandResult::Usage("/co inspect [page:<n>]".to_owned());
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
            return CommandResult::Usage("/co lookup <filters> [#count|#summary]".to_owned());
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
    let window = page.saturating_mul(rows).min(1_000);
    match collect(&world, &filter, service, window) {
        Ok(mut lines) => {
            lines.sort_by_key(|(timestamp, _)| std::cmp::Reverse(*timestamp));
            let texts: Vec<String> = lines.into_iter().map(|(_, text)| text).collect();
            let start = (page as usize - 1) * rows as usize;
            let end = (start + rows as usize).min(texts.len());
            let slice = texts.get(start..end).unwrap_or(&[]);
            if slice.is_empty() {
                reply(sink, "No rows matched.");
            } else {
                reply_lines(sink, slice);
                let total = texts.len();
                let pages = total.div_ceil(rows as usize).max(1);
                if pages > 1 {
                    reply(
                        sink,
                        &format!(
                            "Page {}/{pages} | prev: /co l page:{} | next: /co l page:{}",
                            page.min(pages as u32),
                            page.saturating_sub(1).max(1),
                            (page + 1).min(pages as u32)
                        ),
                    );
                }
                service.remember_page(actor.name(), texts);
            }
            let _ = config;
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
) -> Result<Vec<(Timestamp, String)>, String> {
    let now = unix_now();
    let mut lines: Vec<(Timestamp, String)> = Vec::new();
    let clone = filter.clone();
    for row in service
        .blocks(world, clone, Order::NewestFirst, limit, 0)
        .map_err(|error| error.to_string())?
    {
        lines.push((row.timestamp, block_line(&row, now)));
    }
    let clone = filter.clone();
    for row in service
        .containers(world, clone, limit, 0)
        .map_err(|error| error.to_string())?
    {
        lines.push((row.timestamp, container_line(&row, now)));
    }
    let clone = filter.clone();
    for row in service
        .entities(world, clone, limit, 0)
        .map_err(|error| error.to_string())?
    {
        lines.push((row.timestamp, entity_line(&row, now)));
    }
    let clone = filter.clone();
    for row in service
        .items(world, clone, Order::NewestFirst, limit, 0)
        .map_err(|error| error.to_string())?
    {
        lines.push((row.timestamp, item_line(&row, now)));
    }
    let clone = filter.clone();
    for row in service
        .messages(world, clone, Order::NewestFirst, limit, 0)
        .map_err(|error| error.to_string())?
    {
        lines.push((row.timestamp, message_line(&row, now)));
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
        lines.push((
            row.timestamp,
            format!("[{}] {} {verb}", humanize_age(now, row.timestamp), row.user),
        ));
    }
    let clone = filter.clone();
    for row in service
        .usernames(clone, Order::NewestFirst, limit, 0)
        .map_err(|error| error.to_string())?
    {
        lines.push((
            row.timestamp,
            format!(
                "[{}] {} renamed from {} to {}",
                humanize_age(now, row.timestamp),
                row.user,
                row.old_name,
                row.new_name
            ),
        ));
    }
    Ok(lines)
}

fn block_line(row: &BlockRow, now: Timestamp) -> String {
    let block = row
        .new_mat
        .as_deref()
        .or(row.old_mat.as_deref())
        .unwrap_or("air");
    format!(
        "[{}] {} {} {} {}",
        humanize_age(now, row.timestamp),
        row.user,
        action_label(row.action),
        block,
        coords(row.pos)
    )
}

fn container_line(row: &ContainerRow, now: Timestamp) -> String {
    format!(
        "[{}] {} {} {} x{} {}",
        humanize_age(now, row.timestamp),
        row.user,
        action_label(row.action),
        row.material,
        row.amount.abs(),
        coords(row.pos)
    )
}

fn entity_line(row: &EntityRow, now: Timestamp) -> String {
    format!(
        "[{}] {} {} {} {}",
        humanize_age(now, row.timestamp),
        row.user,
        action_label(row.action),
        row.entity_type,
        coords(row.pos)
    )
}

fn item_line(row: &ItemRow, now: Timestamp) -> String {
    format!(
        "[{}] {} {} {} x{} {}",
        humanize_age(now, row.timestamp),
        row.user,
        action_label(row.action),
        row.material,
        row.amount.abs(),
        coords(row.pos)
    )
}

fn message_line(row: &MessageRow, now: Timestamp) -> String {
    format!(
        "[{}] {} {}: {}",
        humanize_age(now, row.timestamp),
        row.user,
        action_label(row.action),
        row.message
    )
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
                "/co lookup|rollback|restore ... (radius at most the configured maximum)"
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
            return CommandResult::Usage("/co rollback|restore <filters> [#preview]".to_owned());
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
        service.set_preview(pending);
        reply(
            sink,
            &format!(
                "Previewing {} row(s); run /co apply within {seconds}s or /co cancel.",
                rows
            ),
        );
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
    CommandResult::Ok(None)
}

fn apply(
    service: &CoreProtectService,
    actor: &CommandActor,
    server: &mut dyn ServerContext,
    sink: &mut dyn MessageSink,
) -> CommandResult {
    if let Err(result) = require_undo(service, actor, server) {
        return result;
    }
    let Some(pending) = service.take_preview(actor.name()) else {
        reply(
            sink,
            "No pending preview (or it expired); run /co rollback #preview first.",
        );
        return CommandResult::Ok(None);
    };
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
            reply(
                sink,
                &format!(
                    "{verb} {} row(s) in {} chunk(s) [rollback #{id}].{partial}",
                    counts.total(),
                    counts.chunks
                ),
            );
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
) -> CommandResult {
    if service.cancel_preview(actor.name()) {
        reply(sink, "Pending preview cancelled.");
    } else {
        reply(sink, "No pending preview to cancel.");
    }
    CommandResult::Ok(None)
}

fn undo(
    service: &CoreProtectService,
    actor: &CommandActor,
    server: &mut dyn ServerContext,
    sink: &mut dyn MessageSink,
) -> CommandResult {
    if let Err(result) = require_undo(service, actor, server) {
        return result;
    }
    match service.undo_last(server) {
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
            CommandResult::Ok(None)
        }
        Ok(None) => {
            reply(sink, "There is no rollback left to undo.");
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
    let mut optimize = false;
    let mut duration = None;
    for token in rest.split_whitespace() {
        if token.eq_ignore_ascii_case("#optimize") {
            optimize = true;
            continue;
        }
        let value = token.strip_prefix("t:").unwrap_or(token);
        duration = parse_duration(value);
        if duration.is_none() {
            reply(
                sink,
                &format!("`{token}` is not a duration (e.g. 30d, 12h)."),
            );
            return CommandResult::Usage("/co purge <duration> [#optimize]".to_owned());
        }
    }
    let Some(seconds) = duration else {
        reply(sink, "Usage: /co purge <duration> [#optimize]");
        return CommandResult::Usage("/co purge <duration> [#optimize]".to_owned());
    };
    let before = unix_now().saturating_sub(seconds);
    match service.purge_before(before) {
        Ok(rows) => {
            if optimize {
                match service.optimize() {
                    Ok(()) => reply(
                        sink,
                        &format!(
                            "Purged {rows} row(s) older than {seconds}s; database compacted (VACUUM)."
                        ),
                    ),
                    Err(error) => {
                        reply(
                            sink,
                            &format!("Purged {rows} row(s), but compaction failed: {error}"),
                        );
                        return CommandResult::Error(error);
                    }
                }
            } else {
                reply(
                    sink,
                    &format!("Purged {rows} row(s) older than {seconds}s."),
                );
            }
            CommandResult::Ok(None)
        }
        Err(error) => {
            reply(sink, &format!("Purge failed: {error}"));
            CommandResult::Error(error.to_string())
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
    match reload_config(server.config(), service) {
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
                return CommandResult::Usage("/co tp [world] <x> <y> <z>".to_owned());
            }
        },
        _ => {
            reply(sink, "Usage: /co tp [world] <x> <y> <z>");
            return CommandResult::Usage("/co tp [world] <x> <y> <z>".to_owned());
        }
    };
    let (Ok(x), Ok(y), Ok(z)) = (coords.0.parse(), coords.1.parse(), coords.2.parse()) else {
        reply(sink, "Coordinates must be numbers.");
        return CommandResult::Usage("/co tp [world] <x> <y> <z>".to_owned());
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
        let context = CommandContext {
            actor: &actor,
            label: "co",
            args: &[line.to_owned()],
        };
        let result = dispatch(service, &context, &mut server, &mut sink);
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
        let context = CommandContext {
            actor: &actor,
            label: "co",
            args: &["rollback".to_owned()],
        };
        let result = dispatch(&service, &context, &mut host, &mut sink);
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
