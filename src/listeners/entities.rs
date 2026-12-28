//! Entity listeners: spawns, kills, damage attribution, pickups and hanging entities.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use sunrise_plugin_sdk::events::entity::{
    CreatureSpawnEvent, EntityChangeBlockEvent, EntityDamageByBlockEvent,
    EntityDamageByEntityEvent, EntityDeathEvent, EntityExplodeEvent, EntityPickupItemEvent,
    FoodLevelChangeEvent, ProjectileLaunchEvent,
};
use sunrise_plugin_sdk::events::misc::{HangingBreakCause, HangingBreakEvent, HangingPlaceEvent};
use sunrise_plugin_sdk::prelude::*;

use super::{
    actor_name, block_at, block_material, entity_snapshot, hex, item_nbt, location_position, log,
    player_at, player_name, position, provenance_user, toggles,
};
use crate::config::CoreProtectConfig;
use crate::pipeline::LogPipeline;
use crate::types::{Action, BlockRecord, EntityRecord, ItemRecord, LogEvent, Position};

/// Prefix marking an `entity_nbt` value that carries only the entity's UUID.
pub(crate) const ENTITY_UUID_PREFIX: &str = "uuid:";

/// Who caused a damage event, resolved at death time so the kill row names the actor.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Killer {
    Player(PlayerId),
    Entity(EntityId),
    Named(String),
    Environment,
}

/// How long a damage record is kept while waiting for the matching death.
const KILLER_TTL: Duration = Duration::from_secs(60);
/// Sweep the damage map after this many inserts even when it stays small.
const KILLER_SWEEP_EVERY: usize = 64;
/// Sweep immediately when the map grows past this, so a busy fight cannot balloon it.
const KILLER_MAX: usize = 1024;

/// Damage attribution waiting for an entity to die.
///
/// A mob that takes damage and never dies would otherwise leave its entry behind forever, so
/// entries expire after [`KILLER_TTL`] and the map is swept periodically and when it grows large.
struct Killers {
    entries: HashMap<EntityId, (Killer, Instant)>,
    inserts: usize,
}

impl Killers {
    fn new() -> Self {
        Self {
            entries: HashMap::new(),
            inserts: 0,
        }
    }

    fn record(&mut self, id: EntityId, killer: Killer, now: Instant) {
        self.entries.insert(id, (killer, now));
        self.inserts += 1;
        if self.entries.len() > KILLER_MAX || self.inserts >= KILLER_SWEEP_EVERY {
            self.sweep(now);
        }
    }

    fn take(&mut self, id: EntityId) -> Option<Killer> {
        self.entries.remove(&id).map(|(killer, _)| killer)
    }

    fn sweep(&mut self, now: Instant) {
        self.entries
            .retain(|_, (_, seen)| now.saturating_duration_since(*seen) < KILLER_TTL);
        self.inserts = 0;
    }
}

pub(crate) fn register(
    ctx: &mut PluginContext<'_>,
    pipeline: Arc<LogPipeline>,
    config: Arc<RwLock<CoreProtectConfig>>,
) {
    let killers: Arc<Mutex<Killers>> = Arc::new(Mutex::new(Killers::new()));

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
                let user = actor_name(server, None, Some(event.entity_id), "#entity");
                let mut record = BlockRecord::new(
                    user,
                    event.world.key().to_owned(),
                    position(event.pos),
                    Action::EntityChangeBlock,
                );
                record.old_mat = old;
                record.new_mat = Some(event.to.material.to_string());
                log(server, &pipeline, LogEvent::Block(record));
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
                let kind = snapshot.as_ref().map(|(_, kind, _, _)| kind.as_str());
                if toggles.exclude_tnt && kind == Some("minecraft:tnt") {
                    return;
                }
                let user = provenance_user(server, Some(event.entity_id)).unwrap_or_else(|| {
                    match kind {
                        Some("minecraft:tnt") => "#tnt",
                        Some("minecraft:creeper") => "#creeper",
                        _ => "#explosion",
                    }
                    .to_owned()
                });
                let mut positions = event.blocks.clone();
                if positions.is_empty() {
                    let origin = location_position(&event.location);
                    positions.push(BlockPos::new(origin.x, origin.y, origin.z));
                }
                for pos in positions {
                    let old = block_at(server, &world, pos).map(|state| block_material(&state));
                    let mut record = BlockRecord::new(
                        user.clone(),
                        world.key().to_owned(),
                        position(pos),
                        Action::BlockExplosion,
                    );
                    record.old_mat = old;
                    log(server, &pipeline, LogEvent::Block(record));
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
                let (pos, data) = match snapshot {
                    Some((_, _, pos, data)) => (pos, data),
                    None => (location_position(&event.location), None),
                };
                let user = actor_name(server, None, Some(event.entity_id), "#spawn");
                let mut record = EntityRecord::new(
                    user,
                    event.location.world.key().to_owned(),
                    pos,
                    Action::EntitySpawn,
                    event.entity_type.to_string(),
                );
                record.entity_nbt = entity_nbt(server, event.entity_id, data);
                log(server, &pipeline, LogEvent::Entity(record));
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
                let killer = match provenance_user(server, Some(event.damager_id)) {
                    Some(user) => Killer::Named(user),
                    None => actor_for(server, event.damager_id)
                        .map(Killer::Player)
                        .unwrap_or(Killer::Entity(event.damager_id)),
                };
                if let Ok(mut killers) = killers.lock() {
                    killers.record(event.entity_id, killer, Instant::now());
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
            move |event, server| {
                if !toggles(&config).entity_kills || event.final_damage <= 0.0 {
                    return;
                }
                let killer = provenance_user(server, None)
                    .map(Killer::Named)
                    .unwrap_or(Killer::Environment);
                if let Ok(mut killers) = killers.lock() {
                    killers.record(event.entity_id, killer, Instant::now());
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
                    .and_then(|mut killers| killers.take(event.entity_id));
                let snapshot = entity_snapshot(server, event.entity_id);
                let (world, pos, kind, data) = match snapshot {
                    Some((world, kind, pos, data)) => (world.key().to_owned(), pos, kind, data),
                    None => (
                        String::new(),
                        Position::default(),
                        event.entity_type.to_string(),
                        None,
                    ),
                };
                let user = killer_name(server, killer);
                let mut record = EntityRecord::new(user, world, pos, Action::EntityKill, kind);
                record.entity_nbt = entity_nbt(server, event.entity_id, data);
                log(server, &pipeline, LogEvent::Entity(record));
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
                let user = provenance_user(server, Some(event.entity_id))
                    .or_else(|| {
                        player_at(server, &world, pos).map(|player| player_name(server, player))
                    })
                    .unwrap_or_else(|| "#entity".to_owned());
                let mut record = ItemRecord::new(
                    user,
                    world.key().to_owned(),
                    position(pos),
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
                let user = provenance_user(server, Some(event.entity_id))
                    .or_else(|| {
                        player_at(server, &world, pos).map(|player| player_name(server, player))
                    })
                    .unwrap_or_else(|| "#entity".to_owned());
                let record = ItemRecord::new(
                    user,
                    world.key().to_owned(),
                    position(pos),
                    Action::ItemRemove,
                    item.material.to_string(),
                    -i64::from(item.amount),
                );
                log(server, &pipeline, LogEvent::Item(record));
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
                let user = provenance_user(server, event.shooter)
                    .or_else(|| {
                        event
                            .shooter
                            .and_then(|shooter| actor_for(server, shooter))
                            .map(|player| player_name(server, player))
                    })
                    .unwrap_or_else(|| "#entity".to_owned());
                let mut record =
                    EntityRecord::new(user, world.key().to_owned(), pos, Action::EntitySpawn, kind);
                record.entity_nbt = entity_nbt(server, event.entity_id, data);
                log(server, &pipeline, LogEvent::Entity(record));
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
                let user = actor_name(server, event.player, None, "#entity");
                let mut record = BlockRecord::new(
                    user,
                    event.world.key().to_owned(),
                    position(event.block),
                    Action::BlockPlace,
                );
                record.new_mat = entity_kind(server, event.entity);
                log(server, &pipeline, LogEvent::Block(record));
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
                let user = provenance_user(server, event.remover)
                    .or_else(|| {
                        event
                            .remover
                            .and_then(|remover| actor_for(server, remover))
                            .map(|player| player_name(server, player))
                    })
                    .unwrap_or_else(|| "#environment".to_owned());
                let mut record = BlockRecord::new(
                    user,
                    event.location.world.key().to_owned(),
                    location_position(&event.location),
                    Action::BlockBreak,
                );
                record.old_mat = entity_kind(server, event.entity);
                log(server, &pipeline, LogEvent::Block(record));
            },
        );
    }
}

/// Encode host-native persistent data verbatim, falling back to the live entity UUID.
fn entity_nbt(
    server: &mut dyn ServerContext,
    id: EntityId,
    data: Option<Vec<u8>>,
) -> Option<String> {
    if let Some(data) = data {
        return Some(hex(&data));
    }
    let mut uuid = None;
    for world_id in server.world_ids() {
        server.with_world(&world_id, &mut |world| {
            world.with_entity(id, &mut |entity| {
                uuid = Some(entity.entity_uuid().to_string());
            });
        });
        if uuid.is_some() {
            break;
        }
    }
    uuid.map(|uuid| format!("{ENTITY_UUID_PREFIX}{uuid}"))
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
        Some(Killer::Named(name)) => name,
        Some(Killer::Environment) => "#environment".to_owned(),
        None => "#entity".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stale_killer_attributions_are_swept_periodically() {
        let mut killers = Killers::new();
        let now = Instant::now();
        let stale_at = now
            .checked_sub(KILLER_TTL + Duration::from_secs(1))
            .expect("the test clock is past the TTL");
        killers.record(EntityId::new(1), Killer::Environment, stale_at);
        for id in 0..KILLER_SWEEP_EVERY as u64 {
            killers.record(EntityId::new(id + 2), Killer::Environment, now);
        }
        assert_eq!(
            killers.entries.len(),
            KILLER_SWEEP_EVERY,
            "the stale entry is gone and the fresh ones stay"
        );
        assert!(killers.take(EntityId::new(1)).is_none());
        assert_eq!(
            killers.take(EntityId::new(2)),
            Some(Killer::Environment),
            "a death still reads its attribution"
        );
    }

    #[test]
    fn taking_a_killer_removes_it() {
        let mut killers = Killers::new();
        let now = Instant::now();
        killers.record(EntityId::new(1), Killer::Entity(EntityId::new(2)), now);
        assert_eq!(
            killers.take(EntityId::new(1)),
            Some(Killer::Entity(EntityId::new(2)))
        );
        assert!(killers.take(EntityId::new(1)).is_none());
    }
}
