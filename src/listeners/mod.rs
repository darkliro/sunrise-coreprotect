//! The event listeners that turn game callbacks into log rows.
//!
//! Every listener reads the logging toggles once per call and pushes through the pipeline, so a
//! silenced family costs one lock read rather than a formatted record.

pub mod blocks;
pub mod channel;
pub mod containers;
pub mod entities;
pub mod player;
pub mod world;

use std::sync::{Arc, Mutex, RwLock};

use sunrise_plugin_sdk::pdc::{PdcValue, PersistentDataContainer};
use sunrise_plugin_sdk::prelude::*;

use crate::config::{CoreProtectConfig, LoggingToggles};
use crate::pipeline::LogPipeline;
use crate::sdk_plugin::CoreProtectService;
use crate::types::{LogEvent, Position};

/// Registers every listener family on `ctx` from the one shared service handle.
pub fn register_listeners(
    ctx: &mut PluginContext<'_>,
    service: Arc<CoreProtectService>,
) -> SdkResult<()> {
    let pipeline = service.pipeline();
    let config = service.config_handle();
    let open = Arc::new(Mutex::new(containers::OpenContainers::default()));
    blocks::register(ctx, Arc::clone(&service));
    player::register(
        ctx,
        Arc::clone(&pipeline),
        service.inspector_handle(),
        Arc::clone(&config),
        Arc::clone(&open),
    );
    containers::register(ctx, Arc::clone(&pipeline), Arc::clone(&config), open);
    entities::register(ctx, Arc::clone(&pipeline), Arc::clone(&config));
    channel::register(ctx, service.plugin_channels(), Arc::clone(&config));
    world::register(ctx, service.populated_chunks());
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
    service.drops_event(event)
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

/// The host's recorded provenance for `entity`, or the current action when none is attached.
fn provenance_for(
    server: &mut dyn ServerContext,
    entity: Option<EntityId>,
) -> Option<ActorProvenance> {
    let host = server.actor_provenance_host()?;
    if let Some(entity) = entity
        && let Some(provenance) = host.entity_provenance(entity)
    {
        return Some(provenance);
    }
    host.current_provenance()
}

/// Resolve the host provenance to the user column, or `None` when the host records none.
pub(crate) fn provenance_user(
    server: &mut dyn ServerContext,
    entity: Option<EntityId>,
) -> Option<String> {
    let provenance = provenance_for(server, entity)?;
    Some(render_provenance(server, provenance, 0))
}

fn render_provenance(
    server: &mut dyn ServerContext,
    provenance: ActorProvenance,
    depth: usize,
) -> String {
    match &provenance.actor {
        ActionSource::Player(player) => player_name(server, *player),
        ActionSource::Entity(entity) => {
            if depth < 2
                && let Some(nested) = provenance_for(server, Some(*entity))
                && nested.actor != provenance.actor
            {
                return render_provenance(server, nested, depth + 1);
            }
            entity_snapshot(server, *entity)
                .map(|(_, kind, _, _)| kind)
                .unwrap_or_else(|| "#entity".to_owned())
        }
        ActionSource::Plugin(name) => plugin_actor_name(name),
        ActionSource::Block { .. } => "#block".to_owned(),
        ActionSource::Server => "#server".to_owned(),
        ActionSource::Unknown => "#unknown".to_owned(),
        _ => "#unknown".to_owned(),
    }
}

fn plugin_actor_name(name: &str) -> String {
    if let Some(fake) = name.strip_prefix("fake_player:")
        && !fake.is_empty()
    {
        return fake.to_owned();
    }
    if let Some(machine) = name.strip_prefix("machine:")
        && !machine.is_empty()
    {
        return if machine.starts_with('#') {
            machine.to_owned()
        } else {
            format!("#{machine}")
        };
    }
    if name.starts_with('#') {
        name.to_owned()
    } else {
        format!("#{name}")
    }
}

/// Pick the actor label: host provenance first, then the event's player, then the legacy pseudo-user.
pub(crate) fn actor_name(
    server: &mut dyn ServerContext,
    player: Option<PlayerId>,
    entity: Option<EntityId>,
    fallback: &str,
) -> String {
    if let Some(user) = provenance_user(server, entity) {
        return user;
    }
    match player {
        Some(player) => player_name(server, player),
        None => fallback.to_owned(),
    }
}

/// The player's world and block position, or empty values when the player is gone.
pub(crate) fn player_place(server: &mut dyn ServerContext, player: PlayerId) -> (String, Position) {
    let mut place = None;
    server.with_player(player, &mut |view| {
        let location = view.location();
        place = Some((
            location.world.key().to_owned(),
            location_position(&location),
        ));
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

/// The item metadata snapshot `restoration_stack()` consumes: `{Damage:<n>,custom_data:{...},
/// raw_components_hex:"..."}`.
///
/// The raw NBT bytes keep modded components lossless while the outer fields remain readable for
/// legacy rows. `None` when the stack carries no damage, custom data or raw components.
pub(crate) fn item_nbt(item: &ItemStack) -> Option<String> {
    let damage = item.components.damage;
    let custom = &item.components.custom_data;
    let raw = if item.raw_components.is_empty() {
        None
    } else {
        item.raw_components.to_bytes().ok().map(|bytes| hex(&bytes))
    };
    if damage.is_none() && custom.is_empty() && raw.is_none() {
        return None;
    }
    let mut out = String::from("{");
    let mut first = true;
    if let Some(damage) = damage {
        out.push_str("Damage:");
        out.push_str(&damage.to_string());
        first = false;
    }
    if !custom.is_empty() {
        if !first {
            out.push(',');
        }
        out.push_str("custom_data:");
        out.push_str(&container_text(custom));
        first = false;
    }
    if let Some(raw) = raw {
        if !first {
            out.push(',');
        }
        out.push_str("raw_components_hex:\"");
        out.push_str(&raw);
        out.push('"');
    }
    out.push('}');
    Some(out)
}

fn container_text(container: &PersistentDataContainer) -> String {
    let mut out = String::from("{");
    for (index, key) in container.keys().enumerate() {
        if index > 0 {
            out.push(',');
        }
        out.push_str(&key.to_string());
        out.push(':');
        if let Some(value) = container.get(key) {
            out.push_str(&value_text(value));
        }
    }
    out.push('}');
    out
}

fn value_text(value: &PdcValue) -> String {
    match value {
        PdcValue::Byte(value) => format!("{value}b"),
        PdcValue::Short(value) => format!("{value}s"),
        PdcValue::Int(value) => value.to_string(),
        PdcValue::Long(value) => format!("{value}L"),
        PdcValue::Float(value) => format!("{value}f"),
        PdcValue::Double(value) => value.to_string(),
        PdcValue::String(value) => {
            let mut escaped = String::with_capacity(value.len() + 2);
            escaped.push('"');
            for character in value.chars() {
                match character {
                    '\\' => escaped.push_str("\\\\"),
                    '"' => escaped.push_str("\\\""),
                    other => escaped.push(other),
                }
            }
            escaped.push('"');
            escaped
        }
        PdcValue::ByteArray(values) => {
            format!(
                "[B;{}]",
                join_values(values.iter().map(|value| value.to_string()))
            )
        }
        PdcValue::IntArray(values) => {
            format!(
                "[I;{}]",
                join_values(values.iter().map(|value| value.to_string()))
            )
        }
        PdcValue::LongArray(values) => {
            format!(
                "[L;{}]",
                join_values(values.iter().map(|value| format!("{value}L")))
            )
        }
        PdcValue::Container(container) => container_text(container),
        // `PdcValue` is `#[non_exhaustive]`: a tag variant this build does not know must still show
        // up in the ledger column rather than silently rendering as an empty value.
        _ => "<unsupported>".to_owned(),
    }
}

fn join_values(values: impl Iterator<Item = String>) -> String {
    values.collect::<Vec<_>>().join(",")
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
