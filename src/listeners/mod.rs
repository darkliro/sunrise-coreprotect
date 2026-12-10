//! The event listeners that turn game callbacks into log rows.
//!
//! Every listener reads the logging toggles once per call and pushes through the pipeline, so a
//! silenced family costs one lock read rather than a formatted record.

pub mod blocks;
pub mod containers;
pub mod entities;
pub mod player;

use std::sync::{Arc, Mutex, RwLock};

use sunrise_plugin_sdk::prelude::*;

use crate::blacklist::BlacklistEntry;
use crate::config::{CoreProtectConfig, LoggingToggles};
use crate::inspect::Inspector;
use crate::pipeline::LogPipeline;
use crate::sdk_plugin::CoreProtectService;
use crate::types::{Action, LogEvent, Position};

/// Registers every listener family on `ctx`.
pub fn register_listeners(
    ctx: &mut PluginContext<'_>,
    pipeline: Arc<LogPipeline>,
    inspector: Arc<Mutex<Inspector>>,
    config: Arc<RwLock<CoreProtectConfig>>,
) -> SdkResult<()> {
    let open = Arc::new(Mutex::new(containers::OpenContainers::default()));
    blocks::register(ctx, Arc::clone(&pipeline), Arc::clone(&config));
    player::register(
        ctx,
        Arc::clone(&pipeline),
        inspector,
        Arc::clone(&config),
        Arc::clone(&open),
    );
    containers::register(ctx, Arc::clone(&pipeline), Arc::clone(&config), open);
    entities::register(ctx, pipeline, config);
    Ok(())
}

/// Push one event, unless the server's loaded `blacklist.txt` silences it.
///
/// Every listener funnels its records through here so a blacklisted player, pseudo-user,
/// material or command is dropped before it reaches the queue. A host without the service (the
/// listener tests) logs everything.
pub(crate) fn log(server: &dyn ServerContext, pipeline: &LogPipeline, event: LogEvent) {
    if blacklisted(server, &event) {
        return;
    }
    pipeline.log(event);
}

fn blacklisted(server: &dyn ServerContext, event: &LogEvent) -> bool {
    let Some(service) = server.services().get::<CoreProtectService>() else {
        return false;
    };
    let (action, id, user, command) = match event {
        LogEvent::Block(record) => (
            record.action,
            record
                .new_mat
                .as_deref()
                .or(record.old_mat.as_deref())
                .unwrap_or(""),
            record.user.as_str(),
            None,
        ),
        LogEvent::Container(record) => (
            record.action,
            record.material.as_str(),
            record.user.as_str(),
            None,
        ),
        LogEvent::Entity(record) => (
            record.action,
            record.entity_type.as_str(),
            record.user.as_str(),
            None,
        ),
        LogEvent::Message(record) => (
            record.action,
            "",
            record.user.as_str(),
            (record.action == Action::Command).then_some(record.message.as_str()),
        ),
        LogEvent::Item(record) => (
            record.action,
            record.material.as_str(),
            record.user.as_str(),
            None,
        ),
        LogEvent::Session(record) => (record.action, "", record.user.as_str(), None),
        LogEvent::Username(record) => (Action::Username, "", record.new_name.as_str(), None),
    };
    service.is_blacklisted(&BlacklistEntry {
        action,
        id,
        user,
        command,
        renamed: false,
    })
}

/// The logging switches as they stand now; a poisoned lock falls back to the defaults.
pub(crate) fn toggles(config: &RwLock<CoreProtectConfig>) -> LoggingToggles {
    config
        .read()
        .map(|config| config.logging)
        .unwrap_or_default()
}

/// The player's name, or the UUID string when the player is no longer online.
pub(crate) fn player_name(server: &mut dyn ServerContext, player: PlayerId) -> String {
    let mut name = None;
    server.with_player(player, &mut |view| name = Some(view.name().to_owned()));
    name.unwrap_or_else(|| player.to_string())
}

/// The player's world and block position, or empty values when the player is gone.
pub(crate) fn player_place(server: &mut dyn ServerContext, player: PlayerId) -> (String, Position) {
    let mut place = None;
    server.with_player(player, &mut |view| {
        let location = view.location();
        place = Some((location.world.to_string(), location_position(&location)));
    });
    place.unwrap_or_default()
}

/// The online player standing on `pos` in `world`, if any.
///
/// Entity-first events (damage, pickups, food) carry only an `EntityId`; this resolves the
/// player actor so those rows are attributed to a name instead of a bare `#entity`.
pub(crate) fn player_at(
    server: &mut dyn ServerContext,
    world: &WorldId,
    pos: BlockPos,
) -> Option<PlayerId> {
    let mut found = None;
    for id in server.online_player_ids() {
        server.with_player(id, &mut |view| {
            if found.is_none() {
                let location = view.location();
                if location.world == *world && location_position(&location) == position(pos) {
                    found = Some(id);
                }
            }
        });
        if found.is_some() {
            break;
        }
    }
    found
}

/// One entity's world, kind, position and host-native persistent data.
pub(crate) fn entity_snapshot(
    server: &mut dyn ServerContext,
    id: EntityId,
) -> Option<(WorldId, String, Position, Option<Vec<u8>>)> {
    for world_id in server.world_ids() {
        let mut found = None;
        server.with_world(&world_id, &mut |world| {
            world.with_entity(id, &mut |entity| {
                found = Some((
                    entity.kind().to_string(),
                    location_position(&entity.location()),
                    entity.persistent_data().map(|data| data.to_vec()),
                ));
            });
        });
        if let Some((kind, position, data)) = found {
            return Some((world_id, kind, position, data));
        }
    }
    None
}

/// The block state at `pos`, or `None` when the world is not loaded.
pub(crate) fn block_at(
    server: &mut dyn ServerContext,
    world: &WorldId,
    pos: BlockPos,
) -> Option<BlockState> {
    let mut state = None;
    server.with_world(world, &mut |view| state = Some(view.get_block(pos)));
    state
}

pub(crate) fn position(pos: BlockPos) -> Position {
    Position::new(pos.x, pos.y, pos.z)
}

pub(crate) fn location_position(location: &Location) -> Position {
    Position::new(
        location.x.floor() as i32,
        location.y.floor() as i32,
        location.z.floor() as i32,
    )
}

pub(crate) fn block_material(state: &BlockState) -> String {
    state.material.to_string()
}

/// Hex encoding for the opaque bytes an entity carries, so they fit the text `entity_nbt` column.
pub(crate) fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(DIGITS[(byte >> 4) as usize] as char);
        out.push(DIGITS[(byte & 0x0f) as usize] as char);
    }
    out
}

/// The inverse of [`hex`]; `None` when the text is not an even run of hex digits.
pub(crate) fn unhex(text: &str) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(2) {
        return None;
    }
    let digits = text.as_bytes();
    let mut out = Vec::with_capacity(digits.len() / 2);
    for pair in digits.as_chunks::<2>().0 {
        let high = hex_digit(pair[0])?;
        let low = hex_digit(pair[1])?;
        out.push((high << 4) | low);
    }
    Some(out)
}

fn hex_digit(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}
