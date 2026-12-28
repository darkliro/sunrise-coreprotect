//! Player listeners: sessions, chat, deaths and the click-driven inspector.

use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use sunrise_plugin_sdk::events::player::{
    AsyncChatEvent, InteractAction, PlayerCommandPreprocessEvent, PlayerDeathEvent,
    PlayerDropItemEvent, PlayerInteractEntityEvent, PlayerInteractEvent, PlayerItemBreakEvent,
    PlayerJoinEvent, PlayerPickupArrowEvent, PlayerQuitEvent, PlayerTakeLecternBookEvent,
};
use sunrise_plugin_sdk::prelude::*;

use super::containers::{OpenContainers, flush_player_containers};
use super::{
    actor_name, block_at, block_material, entity_snapshot, item_nbt, log, player_place, position,
    toggles,
};
use crate::config::CoreProtectConfig;
use crate::inspect::{
    Click, DEFAULT_PAGE_SIZE, Face, Lookup, format_inspection, format_row, inspect_target,
};
use crate::pipeline::LogPipeline;
use crate::store::{BlockRow, ContainerRow};
use crate::types::{
    Action, BlockRecord, ContainerRecord, EntityRecord, ItemRecord, LogEvent, MessageRecord,
    Position, SessionRecord, unix_now,
};

const QUERY_WAIT: Duration = Duration::from_millis(100);
/// History rows read for one click, so `/co i page:n` can page past the first screen.
const INSPECTION_LIMIT: u32 = 1_000;

pub(crate) fn register(
    ctx: &mut PluginContext<'_>,
    pipeline: Arc<LogPipeline>,
    inspector: Arc<Mutex<crate::inspect::Inspector>>,
    config: Arc<RwLock<CoreProtectConfig>>,
    open: Arc<Mutex<OpenContainers>>,
) {
    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe::<PlayerJoinEvent>(EventPriority::Monitor, move |event, server| {
            if !toggles(&config).player_sessions {
                return;
            }
            let user = actor_name(server, Some(event.player), None, "#unknown");
            log(
                server,
                &pipeline,
                LogEvent::Session(SessionRecord::new(user, Action::SessionLogin)),
            );
        });
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        let open = Arc::clone(&open);
        ctx.subscribe::<PlayerQuitEvent>(EventPriority::Monitor, move |event, server| {
            // Flush any open-container diff before dropping the snapshot on disconnect.
            flush_player_containers(server, &pipeline, event.player, &open);
            if !toggles(&config).player_sessions {
                return;
            }
            let user = actor_name(server, Some(event.player), None, "#unknown");
            log(
                server,
                &pipeline,
                LogEvent::Session(SessionRecord::new(user, Action::SessionLogout)),
            );
        });
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe::<AsyncChatEvent>(EventPriority::Monitor, move |event, server| {
            if !toggles(&config).player_messages {
                return;
            }
            let user = actor_name(server, Some(event.player), None, "#unknown");
            let (world, pos) = player_place(server, event.player);
            let record = MessageRecord::new(
                user,
                world,
                pos,
                Action::Chat,
                event.message.to_plain_text(),
            );
            log(server, &pipeline, LogEvent::Message(record));
        });
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe::<PlayerDeathEvent>(EventPriority::Monitor, move |event, server| {
            if !toggles(&config).entity_kills {
                return;
            }
            let user = actor_name(server, Some(event.player), None, "#unknown");
            let (world, pos) = player_place(server, event.player);
            let record =
                EntityRecord::new(user, world, pos, Action::EntityKill, "minecraft:player");
            log(server, &pipeline, LogEvent::Entity(record));
        });
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let inspector = Arc::clone(&inspector);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<PlayerInteractEvent>(
            EventPriority::High,
            true,
            move |event, server| {
                handle_interact(event, server, &pipeline, &inspector, &config);
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<PlayerCommandPreprocessEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).player_commands {
                    return;
                }
                let user = actor_name(server, Some(event.player), None, "#unknown");
                let (world, pos) = player_place(server, event.player);
                let record =
                    MessageRecord::new(user, world, pos, Action::Command, event.message.clone());
                log(server, &pipeline, LogEvent::Message(record));
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<PlayerDropItemEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                let toggles = toggles(&config);
                if !(toggles.item_transactions && toggles.item_drops) {
                    return;
                }
                let user = actor_name(server, Some(event.player), None, "#unknown");
                let (world, pos) = player_place(server, event.player);
                let mut record = ItemRecord::new(
                    user,
                    world,
                    pos,
                    Action::ItemRemove,
                    event.item.material.to_string(),
                    -i64::from(event.item.amount),
                );
                record.item_nbt = item_nbt(&event.item);
                log(server, &pipeline, LogEvent::Item(record));
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        ctx.subscribe_cancellable::<PlayerInteractEntityEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                let Some((world, kind, pos, _)) = entity_snapshot(server, event.entity) else {
                    return;
                };
                let user = actor_name(server, Some(event.player), None, "#unknown");
                let mut record = BlockRecord::new(user, world.key().to_owned(), pos, Action::Click);
                record.new_mat = Some(kind);
                log(server, &pipeline, LogEvent::Block(record));
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe::<PlayerItemBreakEvent>(EventPriority::Monitor, move |event, server| {
            if !toggles(&config).item_transactions {
                return;
            }
            let user = actor_name(server, Some(event.player), None, "#unknown");
            let (world, pos) = player_place(server, event.player);
            let mut record = ItemRecord::new(
                user,
                world,
                pos,
                Action::ItemRemove,
                event.item.material.to_string(),
                -1,
            );
            record.item_nbt = item_nbt(&event.item);
            log(server, &pipeline, LogEvent::Item(record));
        });
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<PlayerPickupArrowEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                let toggles = toggles(&config);
                if !(toggles.item_transactions && toggles.item_pickups) {
                    return;
                }
                let user = actor_name(server, Some(event.player), None, "#unknown");
                let (world, pos) = player_place(server, event.player);
                let mut record = ItemRecord::new(
                    user,
                    world,
                    pos,
                    Action::ItemAdd,
                    event.item.material.to_string(),
                    i64::from(event.item.amount),
                );
                record.item_nbt = item_nbt(&event.item);
                log(server, &pipeline, LogEvent::Item(record));
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<PlayerTakeLecternBookEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).item_transactions {
                    return;
                }
                let user = actor_name(server, Some(event.player), None, "#unknown");
                let mut record = ContainerRecord::new(
                    user,
                    event.world.key().to_owned(),
                    position(event.pos),
                    Action::ContainerRemove,
                    event.book.material.to_string(),
                    -i64::from(event.book.amount),
                );
                record.item_nbt = item_nbt(&event.book);
                log(server, &pipeline, LogEvent::Container(record));
            },
        );
    }
}

fn handle_interact(
    event: &mut PlayerInteractEvent,
    server: &mut dyn ServerContext,
    pipeline: &LogPipeline,
    inspector: &Mutex<crate::inspect::Inspector>,
    config: &RwLock<CoreProtectConfig>,
) {
    let click = match event.action {
        InteractAction::LeftClickBlock => Click::Left,
        InteractAction::RightClickBlock => Click::Right,
        _ => return,
    };
    let Some(clicked) = event.clicked_block else {
        return;
    };
    let Some(face) = event.block_face.and_then(face_of) else {
        return;
    };
    let player = event.player;
    let user = actor_name(server, Some(player), None, "#unknown");
    let inspecting = inspector
        .lock()
        .map(|inspector| inspector.is_inspecting(&user))
        .unwrap_or(false);
    let world = event.world.key().to_owned();

    if inspecting {
        event.set_cancelled(true);
        let target = inspect_target(position(clicked), click, face);
        let page_size = config
            .read()
            .map(|config| config.lookup_rows)
            .unwrap_or(DEFAULT_PAGE_SIZE);
        let rows = match target.lookup {
            Lookup::Block => query_blocks(pipeline, &world, target.position, INSPECTION_LIMIT),
            Lookup::Container => {
                match query_containers(pipeline, &world, target.position, INSPECTION_LIMIT) {
                    Some(rows) if !rows.is_empty() => {
                        Some(rows.into_iter().map(container_row).collect())
                    }
                    // A right click on a plain block has no container history. Show that block's
                    // block history instead, falling back to the clicked block when the face
                    // position is empty too.
                    _ => query_blocks(pipeline, &world, target.position, INSPECTION_LIMIT)
                        .filter(|rows| !rows.is_empty())
                        .or_else(|| {
                            query_blocks(pipeline, &world, position(clicked), INSPECTION_LIMIT)
                        }),
                }
            }
        };
        send_inspection(server, player, &user, rows, page_size);
        return;
    }

    let old = block_at(server, &event.world, clicked).map(|state| block_material(&state));
    let mut record = BlockRecord::new(user, world, position(clicked), Action::Click);
    record.old_mat = old;
    record.new_mat = record.old_mat.clone();
    log(server, pipeline, LogEvent::Block(record));
}

fn query_blocks(
    pipeline: &LogPipeline,
    world: &str,
    pos: Position,
    limit: u32,
) -> Option<Vec<BlockRow>> {
    pipeline
        .block_at(world, pos, limit, 0)
        .ok()
        .and_then(|received| received.recv_timeout(QUERY_WAIT).ok())
        .and_then(|result| result.ok())
}

fn query_containers(
    pipeline: &LogPipeline,
    world: &str,
    pos: Position,
    limit: u32,
) -> Option<Vec<ContainerRow>> {
    pipeline
        .containers_at(world, pos, limit, 0)
        .ok()
        .and_then(|received| received.recv_timeout(QUERY_WAIT).ok())
        .and_then(|result| result.ok())
}

fn face_of(face: BlockFace) -> Option<Face> {
    match face {
        BlockFace::Up => Some(Face::Up),
        BlockFace::Down => Some(Face::Down),
        BlockFace::North => Some(Face::North),
        BlockFace::South => Some(Face::South),
        BlockFace::East => Some(Face::East),
        BlockFace::West => Some(Face::West),
        _ => None,
    }
}

fn container_row(row: ContainerRow) -> BlockRow {
    let (old_mat, new_mat) = if row.amount < 0 {
        (Some(row.material.clone()), None)
    } else {
        (None, Some(row.material.clone()))
    };
    BlockRow {
        id: row.id,
        timestamp: row.timestamp,
        user: row.user,
        world: row.world,
        pos: row.pos,
        action: row.action,
        old_mat,
        old_nbt: row.item_nbt.clone(),
        new_mat,
        new_nbt: row.item_nbt,
        rolled_back: row.rolled_back,
    }
}

fn send_inspection(
    server: &mut dyn ServerContext,
    player: PlayerId,
    user: &str,
    rows: Option<Vec<BlockRow>>,
    page_size: u32,
) {
    let now = unix_now();
    let lines = match rows {
        Some(rows) => {
            // Cache the whole history under the player so `/co i page:n` and `/co page n` page the
            // inspection instead of whichever lookup ran last.
            if let Some(service) = server
                .services()
                .get::<crate::sdk_plugin::CoreProtectService>()
            {
                let all = rows.iter().map(|row| format_row(row, now)).collect();
                service.remember_page(user, all);
            }
            let view = format_inspection(&rows, now, 1, page_size);
            let navigation = view.navigation();
            let mut lines = view.lines;
            if let Some(navigation) = navigation {
                lines.push(navigation);
            }
            lines
        }
        None => Vec::new(),
    };
    let lines = if lines.is_empty() {
        vec!["CoreProtect: no data found.".to_owned()]
    } else {
        lines
    };
    server.with_player(player, &mut |view| {
        for line in &lines {
            view.send_component(&Component::text(line.clone()));
        }
    });
}
