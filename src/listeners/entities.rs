//! Entity listeners: block changes, explosions and deaths, with the entity's persistent data.

use std::sync::{Arc, RwLock};

use sunrise_plugin_sdk::events::entity::{
    EntityChangeBlockEvent, EntityDeathEvent, EntityExplodeEvent,
};
use sunrise_plugin_sdk::prelude::*;

use super::{block_at, block_material, entity_snapshot, hex, location_position, position, toggles};
use crate::config::CoreProtectConfig;
use crate::pipeline::LogPipeline;
use crate::types::{Action, BlockRecord, EntityRecord, LogEvent, Position};

pub(crate) fn register(
    ctx: &mut PluginContext<'_>,
    pipeline: Arc<LogPipeline>,
    config: Arc<RwLock<CoreProtectConfig>>,
) {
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
        ctx.subscribe_cancellable::<EntityDeathEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).entity_kills {
                    return;
                }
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
                let mut record = EntityRecord::new("#entity", world, pos, Action::EntityKill, kind);
                record.entity_nbt = data.as_deref().map(hex);
                pipeline.log(LogEvent::Entity(record));
            },
        );
    }
}
