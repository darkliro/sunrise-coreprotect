//! Entity listeners: spawns, kills, damage attribution, pickups and hanging entities.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

use sunrise_plugin_sdk::events::entity::{
    CreatureSpawnEvent, EntityChangeBlockEvent, EntityDamageByBlockEvent,
    EntityDamageByEntityEvent, EntityDeathEvent, EntityExplodeEvent, EntityPickupItemEvent,
    FoodLevelChangeEvent, ProjectileLaunchEvent,
};
use sunrise_plugin_sdk::events::misc::{HangingBreakCause, HangingBreakEvent, HangingPlaceEvent};
use sunrise_plugin_sdk::prelude::*;

use super::{
    block_at, block_material, entity_snapshot, hex, location_position, player_at, player_name,
    position, toggles,
};
use crate::config::CoreProtectConfig;
use crate::pipeline::LogPipeline;
use crate::types::{Action, BlockRecord, EntityRecord, ItemRecord, LogEvent, Position};

/// Who caused a damage event, resolved at death time so the kill row names the actor.
#[derive(Clone, Copy)]
enum Killer {
    Player(PlayerId),
    Entity(EntityId),
    Environment,
}

pub(crate) fn register(
    ctx: &mut PluginContext<'_>,
    pipeline: Arc<LogPipeline>,
    config: Arc<RwLock<CoreProtectConfig>>,
) {
    let killers: Arc<Mutex<HashMap<EntityId, Killer>>> = Arc::new(Mutex::new(HashMap::new()));

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<EntityChangeBlockEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                let toggles = toggles(&config);
                let changed_to_air = event.to.material == MaterialId::AIR;
                if changed_to_air {
                    if !toggles.block_break {
                        return;
                    }
                } else if !toggles.block_place {
                    return;
                }
                let old =
                    block_at(server, &event.world, event.pos).map(|state| block_material(&state));
                let mut record = BlockRecord::new(
                    "#entity",
                    event.world.to_string(),
                    position(event.pos),
                    Action::EntityChangeBlock,
                );
                record.old_mat = old;
                record.new_mat = Some(event.to.material.to_string());
                pipeline.log(LogEvent::Block(record));
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<EntityExplodeEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                let toggles = toggles(&config);
                if !toggles.explosions {
                    return;
                }
                let world = event.location.world.clone();
                let snapshot = entity_snapshot(server, event.entity_id);
                if toggles.exclude_tnt
                    && snapshot
                        .as_ref()
                        .is_some_and(|(_, kind, _, _)| kind == "minecraft:tnt")
                {
                    return;
                }
                let mut positions = event.blocks.clone();
                if positions.is_empty() {
                    let origin = location_position(&event.location);
                    positions.push(BlockPos::new(origin.x, origin.y, origin.z));
                }
                for pos in positions {
                    let old = block_at(server, &world, pos).map(|state| block_material(&state));
                    let mut record = BlockRecord::new(
                        "#explosion",
                        world.to_string(),
                        position(pos),
                        Action::BlockExplosion,
                    );
                    record.old_mat = old;
                    pipeline.log(LogEvent::Block(record));
                }
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<CreatureSpawnEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).entity_kills {
                    return;
                }
                let snapshot = entity_snapshot(server, event.entity_id);
                let pos = snapshot
                    .as_ref()
                    .map(|(_, _, pos, _)| *pos)
                    .unwrap_or_else(|| location_position(&event.location));
                let mut record = EntityRecord::new(
                    "#spawn",
                    event.location.world.to_string(),
                    pos,
                    Action::EntitySpawn,
                    event.entity_type.to_string(),
                );
                record.entity_nbt = snapshot
                    .as_ref()
                    .and_then(|(_, _, _, data)| data.as_deref().map(hex));
                pipeline.log(LogEvent::Entity(record));
            },
        );
    }

    {
        let killers = Arc::clone(&killers);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<EntityDamageByEntityEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).entity_kills || event.final_damage <= 0.0 {
                    return;
                }
                let killer = actor_for(server, event.damager_id)
                    .map(Killer::Player)
                    .unwrap_or(Killer::Entity(event.damager_id));
                if let Ok(mut killers) = killers.lock() {
                    killers.insert(event.entity_id, killer);
                }
            },
        );
    }

    {
        let killers = Arc::clone(&killers);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<EntityDamageByBlockEvent>(
            EventPriority::Monitor,
            true,
            move |event, _server| {
                if !toggles(&config).entity_kills || event.final_damage <= 0.0 {
                    return;
                }
                if let Ok(mut killers) = killers.lock() {
                    killers.insert(event.entity_id, Killer::Environment);
                }
            },
        );
    }

    {
        let killers = Arc::clone(&killers);
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<EntityDeathEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).entity_kills {
                    return;
                }
                let killer = killers
                    .lock()
                    .ok()
                    .and_then(|mut killers| killers.remove(&event.entity_id));
                let snapshot = entity_snapshot(server, event.entity_id);
                let (world, pos, kind, data) = match snapshot {
                    Some((world, kind, pos, data)) => (world.to_string(), pos, kind, data),
                    None => (
                        String::new(),
                        Position::default(),
                        event.entity_type.to_string(),
                        None,
                    ),
                };
                let user = killer_name(server, killer);
                let mut record = EntityRecord::new(user, world, pos, Action::EntityKill, kind);
                record.entity_nbt = data.as_deref().map(hex);
                pipeline.log(LogEvent::Entity(record));
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<EntityPickupItemEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                let toggles = toggles(&config);
                if !(toggles.item_transactions && toggles.item_pickups) {
                    return;
                }
                let Some((world, pos)) = entity_place(server, event.item_entity_id)
                    .or_else(|| entity_place(server, event.entity_id))
                else {
                    return;
                };
                let user = player_at(server, &world, pos)
                    .map(|player| player_name(server, player))
                    .unwrap_or_else(|| "#entity".to_owned());
                let record = ItemRecord::new(
                    user,
                    world.to_string(),
                    position(pos),
                    Action::ItemAdd,
                    event.item.material.to_string(),
                    i64::from(event.item.amount),
                );
                pipeline.log(LogEvent::Item(record));
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<FoodLevelChangeEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).item_transactions {
                    return;
                }
                let Some(item) = event.item.as_ref() else {
                    return;
                };
                let Some((world, pos)) = entity_place(server, event.entity_id) else {
                    return;
                };
                let user = player_at(server, &world, pos)
                    .map(|player| player_name(server, player))
                    .unwrap_or_else(|| "#entity".to_owned());
                let record = ItemRecord::new(
                    user,
                    world.to_string(),
                    position(pos),
                    Action::ItemRemove,
                    item.material.to_string(),
                    -i64::from(item.amount),
                );
                pipeline.log(LogEvent::Item(record));
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<ProjectileLaunchEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).entity_kills {
                    return;
                }
                let Some((world, kind, pos, data)) = entity_snapshot(server, event.entity_id)
                else {
                    return;
                };
                let user = event
                    .shooter
                    .and_then(|shooter| actor_for(server, shooter))
                    .map(|player| player_name(server, player))
                    .unwrap_or_else(|| "#entity".to_owned());
                let mut record =
                    EntityRecord::new(user, world.to_string(), pos, Action::EntitySpawn, kind);
                record.entity_nbt = data.as_deref().map(hex);
                pipeline.log(LogEvent::Entity(record));
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<HangingPlaceEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).block_place {
                    return;
                }
                let user = event
                    .player
                    .map(|player| player_name(server, player))
                    .unwrap_or_else(|| "#entity".to_owned());
                let mut record = BlockRecord::new(
                    user,
                    event.world.to_string(),
                    position(event.block),
                    Action::BlockPlace,
                );
                record.new_mat = entity_kind(server, event.entity);
                pipeline.log(LogEvent::Block(record));
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<HangingBreakEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                let toggles = toggles(&config);
                if matches!(event.cause, HangingBreakCause::Entity) {
                    if !toggles.block_break {
                        return;
                    }
                } else if !toggles.natural_break {
                    return;
                }
                let user = event
                    .remover
                    .and_then(|remover| actor_for(server, remover))
                    .map(|player| player_name(server, player))
                    .unwrap_or_else(|| "#environment".to_owned());
                let mut record = BlockRecord::new(
                    user,
                    event.location.world.to_string(),
                    location_position(&event.location),
                    Action::BlockBreak,
                );
                record.old_mat = entity_kind(server, event.entity);
                pipeline.log(LogEvent::Block(record));
            },
        );
    }
}

/// The world and block position of a live entity.
fn entity_place(server: &mut dyn ServerContext, id: EntityId) -> Option<(WorldId, BlockPos)> {
    entity_snapshot(server, id)
        .map(|(world, _, pos, _)| (world, BlockPos::new(pos.x, pos.y, pos.z)))
}

/// The online player standing on an entity's position, if any.
fn actor_for(server: &mut dyn ServerContext, id: EntityId) -> Option<PlayerId> {
    let (world, pos) = entity_place(server, id)?;
    player_at(server, &world, pos)
}

/// The entity kind, used as the hanging material.
fn entity_kind(server: &mut dyn ServerContext, id: EntityId) -> Option<String> {
    entity_snapshot(server, id).map(|(_, kind, _, _)| kind)
}

fn killer_name(server: &mut dyn ServerContext, killer: Option<Killer>) -> String {
    match killer {
        Some(Killer::Player(player)) => player_name(server, player),
        Some(Killer::Entity(entity)) => {
            entity_kind(server, entity).unwrap_or_else(|| "#entity".to_owned())
        }
        Some(Killer::Environment) => "#environment".to_owned(),
        None => "#entity".to_owned(),
    }
}
