//! Blocker listeners: the block mutations and the environment changes around them.

use std::sync::{Arc, RwLock};

use sunrise_plugin_sdk::events::block::{
    BlockBreakEvent, BlockBurnEvent, BlockDispenseEvent, BlockExplodeEvent, BlockFadeEvent,
    BlockFertilizeEvent, BlockFormEvent, BlockFromToEvent, BlockGrowEvent, BlockIgniteEvent,
    BlockPistonExtendEvent, BlockPistonRetractEvent, BlockPlaceEvent, BlockSpreadEvent,
    CampfireStartEvent, LeavesDecayEvent, SignChangeEvent,
};
use sunrise_plugin_sdk::events::player::{PlayerBucketEmptyEvent, PlayerBucketFillEvent};
use sunrise_plugin_sdk::events::world::{PortalCreateEvent, PortalCreateReason};
use sunrise_plugin_sdk::prelude::*;

use super::{block_at, block_material, log, player_name, position, toggles};
use crate::config::CoreProtectConfig;
use crate::pipeline::LogPipeline;
use crate::types::{Action, BlockRecord, ContainerRecord, ItemRecord, LogEvent, MessageRecord};

pub(crate) fn register(
    ctx: &mut PluginContext<'_>,
    pipeline: Arc<LogPipeline>,
    config: Arc<RwLock<CoreProtectConfig>>,
) {
    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<BlockBreakEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).block_break {
                    return;
                }
                let user = player_name(server, event.player);
                let mut record = BlockRecord::new(
                    user,
                    event.world.to_string(),
                    position(event.pos),
                    Action::BlockBreak,
                );
                record.old_mat = Some(block_material(&event.block));
                log(server, &pipeline, LogEvent::Block(record));
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<BlockPlaceEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).block_place {
                    return;
                }
                let user = player_name(server, event.player);
                let mut record = BlockRecord::new(
                    user,
                    event.world.to_string(),
                    position(event.pos),
                    Action::BlockPlace,
                );
                record.old_mat = Some(block_material(&event.replaced_state));
                record.new_mat = Some(block_material(&event.block));
                log(server, &pipeline, LogEvent::Block(record));
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<BlockBurnEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).block_burn {
                    return;
                }
                let mut record = BlockRecord::new(
                    "#fire",
                    event.world.to_string(),
                    position(event.pos),
                    Action::BlockFire,
                );
                record.old_mat = Some(block_material(&event.block));
                log(server, &pipeline, LogEvent::Block(record));
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<BlockIgniteEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).block_ignite {
                    return;
                }
                let user = if event.igniting_entity.is_some() {
                    "#entity"
                } else {
                    "#fire"
                };
                let mut record = BlockRecord::new(
                    user,
                    event.world.to_string(),
                    position(event.pos),
                    Action::BlockIgnite,
                );
                record.new_mat = Some(block_material(&event.block));
                log(server, &pipeline, LogEvent::Block(record));
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<BlockExplodeEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).explosions {
                    return;
                }
                let user = explosion_user(&block_material(&event.block));
                let mut positions = Vec::new();
                for pos in &event.affected_blocks {
                    if !positions.contains(pos) {
                        positions.push(*pos);
                    }
                }
                if positions.is_empty() {
                    positions.push(event.pos);
                }
                for pos in positions {
                    let old =
                        block_at(server, &event.world, pos).map(|state| block_material(&state));
                    let mut record = BlockRecord::new(
                        user,
                        event.world.to_string(),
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
        ctx.subscribe_cancellable::<BlockGrowEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).tree_growth {
                    return;
                }
                let mut record = BlockRecord::new(
                    "#environment",
                    event.world.to_string(),
                    position(event.pos),
                    Action::BlockPlace,
                );
                record.old_mat = Some(block_material(&event.old_state));
                record.new_mat = Some(block_material(&event.new_state));
                log(server, &pipeline, LogEvent::Block(record));
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<BlockSpreadEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                let material = block_material(&event.new_state);
                let toggles = toggles(&config);
                if !spread_permitted(&toggles, &material) {
                    return;
                }
                let old =
                    block_at(server, &event.world, event.pos).map(|state| block_material(&state));
                let mut record = BlockRecord::new(
                    "#environment",
                    event.world.to_string(),
                    position(event.pos),
                    Action::BlockPlace,
                );
                record.old_mat = old;
                record.new_mat = Some(material);
                log(server, &pipeline, LogEvent::Block(record));
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<BlockFadeEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).natural_break {
                    return;
                }
                let mut record = BlockRecord::new(
                    "#environment",
                    event.world.to_string(),
                    position(event.pos),
                    Action::BlockBreak,
                );
                record.old_mat = Some(block_material(&event.old_state));
                record.new_mat = Some(block_material(&event.new_state));
                log(server, &pipeline, LogEvent::Block(record));
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<BlockPistonExtendEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).pistons {
                    return;
                }
                log_piston(
                    server,
                    &event.world,
                    &event.blocks,
                    event.direction,
                    1,
                    &pipeline,
                );
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<BlockPistonRetractEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).pistons {
                    return;
                }
                log_piston(
                    server,
                    &event.world,
                    &event.blocks,
                    event.direction,
                    -1,
                    &pipeline,
                );
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<BlockFromToEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                let toggles = toggles(&config);
                let material = block_material(&event.block);
                if !flow_permitted(&toggles, &material) {
                    return;
                }
                let user = fluid_user(&material);
                let mut from = BlockRecord::new(
                    user,
                    event.world.to_string(),
                    position(event.from),
                    Action::BlockFluidFlow,
                );
                from.old_mat = Some(material.clone());
                log(server, &pipeline, LogEvent::Block(from));

                let old =
                    block_at(server, &event.world, event.to).map(|state| block_material(&state));
                let mut to = BlockRecord::new(
                    user,
                    event.world.to_string(),
                    position(event.to),
                    Action::BlockFluidFlow,
                );
                to.old_mat = old;
                to.new_mat = Some(material);
                log(server, &pipeline, LogEvent::Block(to));
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<SignChangeEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).sign_text {
                    return;
                }
                let user = player_name(server, event.player);
                let message = event
                    .lines
                    .iter()
                    .map(Component::to_plain_text)
                    .collect::<Vec<_>>()
                    .join("\n");
                let record = MessageRecord::new(
                    user,
                    event.world.to_string(),
                    position(event.pos),
                    Action::Sign,
                    message,
                );
                log(server, &pipeline, LogEvent::Message(record));
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<LeavesDecayEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                let toggles = toggles(&config);
                if !(toggles.leaf_decay && toggles.natural_break) {
                    return;
                }
                let mut record = BlockRecord::new(
                    "#environment",
                    event.world.to_string(),
                    position(event.pos),
                    Action::BlockBreak,
                );
                record.old_mat = Some(block_material(&event.block));
                log(server, &pipeline, LogEvent::Block(record));
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<BlockDispenseEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).dispensers || event.item.amount == 0 {
                    return;
                }
                let record = ContainerRecord::new(
                    "#dispenser",
                    event.world.to_string(),
                    position(event.pos),
                    Action::ContainerRemove,
                    event.item.material.to_string(),
                    -i64::from(event.item.amount),
                );
                log(server, &pipeline, LogEvent::Container(record));
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<PlayerBucketEmptyEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).buckets {
                    return;
                }
                let target = adjacent(event.block, event.block_face);
                let mut record = BlockRecord::new(
                    player_name(server, event.player),
                    event.world.to_string(),
                    position(target),
                    Action::BlockBucketEmpty,
                );
                record.old_mat =
                    block_at(server, &event.world, target).map(|state| block_material(&state));
                record.new_mat = Some(fluid_of(&event.bucket.material.to_string()));
                log(server, &pipeline, LogEvent::Block(record));
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<PlayerBucketFillEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).buckets {
                    return;
                }
                let mut record = BlockRecord::new(
                    player_name(server, event.player),
                    event.world.to_string(),
                    position(event.block),
                    Action::BlockBucketFill,
                );
                record.old_mat =
                    block_at(server, &event.world, event.block).map(|state| block_material(&state));
                record.new_mat = Some(MaterialId::AIR.to_string());
                log(server, &pipeline, LogEvent::Block(record));
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<PortalCreateEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).portals {
                    return;
                }
                let material = match event.reason {
                    PortalCreateReason::EndPlatform => "minecraft:end_portal",
                    _ => "minecraft:nether_portal",
                };
                for &pos in &event.blocks {
                    let old =
                        block_at(server, &event.world, pos).map(|state| block_material(&state));
                    let mut record = BlockRecord::new(
                        "#environment",
                        event.world.to_string(),
                        position(pos),
                        Action::BlockPlace,
                    );
                    record.old_mat = old;
                    record.new_mat = Some(material.to_owned());
                    log(server, &pipeline, LogEvent::Block(record));
                }
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<BlockFertilizeEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                let toggles = toggles(&config);
                if !toggles.block_place {
                    return;
                }
                let clicked = block_material(&event.block);
                if clicked.contains("sapling") && !toggles.tree_growth {
                    return;
                }
                if clicked.contains("mushroom") && !toggles.mushroom_growth {
                    return;
                }
                let user = event
                    .player
                    .map(|player| player_name(server, player))
                    .unwrap_or_else(|| "#bonemeal".to_owned());
                for (pos, state) in &event.blocks {
                    let mut record = BlockRecord::new(
                        user.clone(),
                        event.world.to_string(),
                        position(*pos),
                        Action::BlockPlace,
                    );
                    record.old_mat =
                        block_at(server, &event.world, *pos).map(|state| block_material(&state));
                    record.new_mat = Some(block_material(state));
                    log(server, &pipeline, LogEvent::Block(record));
                }
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<BlockFormEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).liquid_tracking {
                    return;
                }
                let old = block_material(&event.old_state);
                let new = block_material(&event.new_state);
                let formed = new.ends_with(":obsidian")
                    || new.ends_with(":cobblestone")
                    || (old.ends_with("_concrete_powder") && new.ends_with("_concrete"));
                if !formed {
                    return;
                }
                let mut record = BlockRecord::new(
                    "#liquid",
                    event.world.to_string(),
                    position(event.pos),
                    Action::BlockPlace,
                );
                record.old_mat = Some(old);
                record.new_mat = Some(new);
                log(server, &pipeline, LogEvent::Block(record));
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<CampfireStartEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                let toggles = toggles(&config);
                if !(toggles.item_transactions && toggles.item_drops) {
                    return;
                }
                let Some(player) = event.player else {
                    return;
                };
                let user = player_name(server, player);
                let mut record = ItemRecord::new(
                    user,
                    event.world.to_string(),
                    position(event.pos),
                    Action::ItemRemove,
                    event.source.material.to_string(),
                    -1,
                );
                record.item_nbt = super::item_nbt(&event.source);
                log(server, &pipeline, LogEvent::Item(record));
            },
        );
    }
}

/// The block a face click writes into.
fn adjacent(pos: BlockPos, face: BlockFace) -> BlockPos {
    let (dx, dy, dz) = face.offset();
    BlockPos::new(pos.x + dx, pos.y + dy, pos.z + dz)
}

/// `minecraft:water_bucket` names the fluid `minecraft:water` it empties.
fn fluid_of(bucket: &str) -> String {
    bucket
        .strip_suffix("_bucket")
        .map(str::to_owned)
        .unwrap_or_else(|| bucket.to_owned())
}

fn log_piston(
    server: &mut dyn ServerContext,
    world: &WorldId,
    blocks: &[BlockPos],
    direction: BlockFace,
    step: i32,
    pipeline: &LogPipeline,
) {
    let (dx, dy, dz) = direction.offset();
    for &pos in blocks {
        let Some(old) = block_at(server, world, pos) else {
            continue;
        };
        let destination = BlockPos::new(pos.x + dx * step, pos.y + dy * step, pos.z + dz * step);
        let new = block_at(server, world, destination).map(|state| block_material(&state));
        let mut record = BlockRecord::new(
            "#piston",
            world.to_string(),
            position(pos),
            Action::BlockPiston,
        );
        record.old_mat = Some(block_material(&old));
        record.new_mat = new;
        log(server, pipeline, LogEvent::Block(record));
    }
}

fn spread_permitted(toggles: &crate::config::LoggingToggles, material: &str) -> bool {
    if material.contains("water") || material.contains("lava") {
        return flow_permitted(toggles, material);
    }
    if material.contains("vine") {
        return toggles.vine_growth;
    }
    if material.contains("mushroom") {
        return toggles.mushroom_growth;
    }
    if material.contains("sculk") {
        return toggles.sculk_spread;
    }
    toggles.tree_growth || toggles.block_place
}

fn flow_permitted(toggles: &crate::config::LoggingToggles, material: &str) -> bool {
    if !toggles.liquid_tracking {
        return false;
    }
    if material.contains("lava") {
        return toggles.lava_flow;
    }
    if material.contains("water") {
        return toggles.water_flow;
    }
    false
}

/// The pseudo-user a block explosion is attributed to: TNT keeps its own name, everything else
/// (beds, respawn anchors, ...) is a generic explosion.
fn explosion_user(material: &str) -> &'static str {
    if material.contains("tnt") {
        "#tnt"
    } else {
        "#explosion"
    }
}

/// The pseudo-user a fluid flow is attributed to.
fn fluid_user(material: &str) -> &'static str {
    if material.contains("lava") {
        "#lava"
    } else if material.contains("water") {
        "#water"
    } else {
        "#liquid"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explosions_and_liquids_name_their_pseudo_user() {
        assert_eq!(explosion_user("minecraft:tnt"), "#tnt");
        assert_eq!(explosion_user("minecraft:respawn_anchor"), "#explosion");
        assert_eq!(fluid_user("minecraft:lava"), "#lava");
        assert_eq!(fluid_user("minecraft:water"), "#water");
        assert_eq!(fluid_user("minecraft:milk"), "#liquid");
    }
}
