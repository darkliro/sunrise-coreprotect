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

use super::{actor_name, block_at, block_material, log, position, provenance_user, toggles};
use crate::config::{CoreProtectConfig, LoggingToggles};
use crate::sdk_plugin::CoreProtectService;
use crate::types::{Action, BlockRecord, ContainerRecord, ItemRecord, LogEvent, MessageRecord};

pub(crate) fn register(ctx: &mut PluginContext<'_>, service: Arc<CoreProtectService>) {
    let pipeline = service.pipeline();
    let config = service.config_handle();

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
                let user = actor_name(server, Some(event.player), None, "#unknown");
                let mut record = BlockRecord::new(
                    user,
                    event.world.key().to_owned(),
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
                let user = actor_name(server, Some(event.player), None, "#unknown");
                let mut record = BlockRecord::new(
                    user,
                    event.world.key().to_owned(),
                    position(event.pos),
                    Action::BlockPlace,
                );
                record.old_mat = Some(block_material(&event.replaced_state));
                record.new_mat = Some(block_material(&event.block));
                log(server, &pipeline, LogEvent::Block(record));
            },
        );
    }

    subscribe_level(
        ctx,
        Arc::clone(&config),
        Arc::clone(&service),
        on_block_burn,
    );
    subscribe_level(
        ctx,
        Arc::clone(&config),
        Arc::clone(&service),
        on_block_ignite,
    );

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
                let user = provenance_user(server, None)
                    .unwrap_or_else(|| explosion_user(&block_material(&event.block)).to_owned());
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
                        user.clone(),
                        event.world.key().to_owned(),
                        position(pos),
                        Action::BlockExplosion,
                    );
                    record.old_mat = old;
                    log(server, &pipeline, LogEvent::Block(record));
                }
            },
        );
    }

    subscribe_level(
        ctx,
        Arc::clone(&config),
        Arc::clone(&service),
        on_block_grow,
    );
    subscribe_level(
        ctx,
        Arc::clone(&config),
        Arc::clone(&service),
        on_block_spread,
    );
    subscribe_level(
        ctx,
        Arc::clone(&config),
        Arc::clone(&service),
        on_block_fade,
    );
    subscribe_level(
        ctx,
        Arc::clone(&config),
        Arc::clone(&service),
        on_piston_extend,
    );
    subscribe_level(
        ctx,
        Arc::clone(&config),
        Arc::clone(&service),
        on_piston_retract,
    );
    subscribe_level(
        ctx,
        Arc::clone(&config),
        Arc::clone(&service),
        on_block_from_to,
    );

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
                let user = actor_name(server, Some(event.player), None, "#unknown");
                let message = event
                    .lines
                    .iter()
                    .map(Component::to_plain_text)
                    .collect::<Vec<_>>()
                    .join("\n");
                let record = MessageRecord::new(
                    user,
                    event.world.key().to_owned(),
                    position(event.pos),
                    Action::Sign,
                    message,
                );
                log(server, &pipeline, LogEvent::Message(record));
            },
        );
    }

    subscribe_level(
        ctx,
        Arc::clone(&config),
        Arc::clone(&service),
        on_leaves_decay,
    );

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
                let user = actor_name(server, None, None, "#dispenser");
                let record = ContainerRecord::new(
                    user,
                    event.world.key().to_owned(),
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
                    actor_name(server, Some(event.player), None, "#unknown"),
                    event.world.key().to_owned(),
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
                    actor_name(server, Some(event.player), None, "#unknown"),
                    event.world.key().to_owned(),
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
                let user = actor_name(server, None, event.entity, "#environment");
                for &pos in &event.blocks {
                    let old =
                        block_at(server, &event.world, pos).map(|state| block_material(&state));
                    let mut record = BlockRecord::new(
                        user.clone(),
                        event.world.key().to_owned(),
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
                let user = actor_name(server, event.player, None, "#bonemeal");
                for (pos, state) in &event.blocks {
                    let mut record = BlockRecord::new(
                        user.clone(),
                        event.world.key().to_owned(),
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

    subscribe_level(
        ctx,
        Arc::clone(&config),
        Arc::clone(&service),
        on_block_form,
    );

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<CampfireStartEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).item_transactions {
                    return;
                }
                let Some(player) = event.player else {
                    return;
                };
                let user = actor_name(server, Some(player), None, "#environment");
                let mut record = ItemRecord::new(
                    user,
                    event.world.key().to_owned(),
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

type LevelHandler<E> = fn(&E, &dyn LevelContext, &LoggingToggles, &CoreProtectService);

/// Level handlers only see a `LevelContext`, so they push through the service's blacklist-aware
/// funnel rather than the `ServerContext` one.
fn subscribe_level<E: Cancellable + 'static>(
    ctx: &mut PluginContext<'_>,
    config: Arc<RwLock<CoreProtectConfig>>,
    service: Arc<CoreProtectService>,
    handler: LevelHandler<E>,
) {
    ctx.subscribe_level_cancellable::<E>(EventPriority::Monitor, true, move |event, level| {
        let toggles = toggles(&config);
        handler(event, level, &toggles, &service);
    });
}

fn on_block_burn(
    event: &BlockBurnEvent,
    level: &dyn LevelContext,
    toggles: &LoggingToggles,
    service: &CoreProtectService,
) {
    if !toggles.block_burn {
        return;
    }
    let mut record = BlockRecord::new(
        "#fire",
        level.world_id().key().to_owned(),
        position(event.pos),
        Action::BlockFire,
    );
    record.old_mat = Some(block_material(&event.block));
    service.log_service(LogEvent::Block(record));
}

fn on_block_ignite(
    event: &BlockIgniteEvent,
    level: &dyn LevelContext,
    toggles: &LoggingToggles,
    service: &CoreProtectService,
) {
    if !toggles.block_ignite {
        return;
    }
    let user = if event.igniting_entity.is_some() {
        "#entity"
    } else {
        "#fire"
    };
    let mut record = BlockRecord::new(
        user,
        level.world_id().key().to_owned(),
        position(event.pos),
        Action::BlockIgnite,
    );
    record.new_mat = Some(block_material(&event.block));
    service.log_service(LogEvent::Block(record));
}

fn on_block_grow(
    event: &BlockGrowEvent,
    level: &dyn LevelContext,
    toggles: &LoggingToggles,
    service: &CoreProtectService,
) {
    if !toggles.tree_growth {
        return;
    }
    let mut record = BlockRecord::new(
        "#environment",
        level.world_id().key().to_owned(),
        position(event.pos),
        Action::BlockPlace,
    );
    record.old_mat = Some(block_material(&event.old_state));
    record.new_mat = Some(block_material(&event.new_state));
    service.log_service(LogEvent::Block(record));
}

fn on_block_spread(
    event: &BlockSpreadEvent,
    level: &dyn LevelContext,
    toggles: &LoggingToggles,
    service: &CoreProtectService,
) {
    let material = block_material(&event.new_state);
    if !spread_permitted(toggles, &material) {
        return;
    }
    let old = level.block(event.pos).map(|state| block_material(&state));
    let mut record = BlockRecord::new(
        "#environment",
        level.world_id().key().to_owned(),
        position(event.pos),
        Action::BlockPlace,
    );
    record.old_mat = old;
    record.new_mat = Some(material);
    service.log_service(LogEvent::Block(record));
}

fn on_block_fade(
    event: &BlockFadeEvent,
    level: &dyn LevelContext,
    toggles: &LoggingToggles,
    service: &CoreProtectService,
) {
    if !toggles.natural_break {
        return;
    }
    let mut record = BlockRecord::new(
        "#environment",
        level.world_id().key().to_owned(),
        position(event.pos),
        Action::BlockBreak,
    );
    record.old_mat = Some(block_material(&event.old_state));
    record.new_mat = Some(block_material(&event.new_state));
    service.log_service(LogEvent::Block(record));
}

fn on_piston_extend(
    event: &BlockPistonExtendEvent,
    level: &dyn LevelContext,
    toggles: &LoggingToggles,
    service: &CoreProtectService,
) {
    if !toggles.pistons {
        return;
    }
    log_piston(level, service, &event.blocks, event.direction, 1);
}

fn on_piston_retract(
    event: &BlockPistonRetractEvent,
    level: &dyn LevelContext,
    toggles: &LoggingToggles,
    service: &CoreProtectService,
) {
    if !toggles.pistons {
        return;
    }
    log_piston(level, service, &event.blocks, event.direction, -1);
}

fn on_block_from_to(
    event: &BlockFromToEvent,
    level: &dyn LevelContext,
    toggles: &LoggingToggles,
    service: &CoreProtectService,
) {
    let material = block_material(&event.block);
    if !flow_permitted(toggles, &material) {
        return;
    }
    let old = level.block(event.to).map(|state| block_material(&state));
    // A water/lava meeting converts through `on_block_form`, which logs the one true row.
    let meets_other_fluid = old
        .as_deref()
        .is_some_and(|old| old != material && (old.contains("water") || old.contains("lava")));
    if meets_other_fluid {
        return;
    }
    let mut to = BlockRecord::new(
        fluid_user(&material),
        level.world_id().key().to_owned(),
        position(event.to),
        Action::BlockFluidFlow,
    );
    to.old_mat = old;
    to.new_mat = Some(material);
    service.log_service(LogEvent::Block(to));
}

fn on_leaves_decay(
    event: &LeavesDecayEvent,
    level: &dyn LevelContext,
    toggles: &LoggingToggles,
    service: &CoreProtectService,
) {
    if !(toggles.leaf_decay && toggles.natural_break) {
        return;
    }
    let mut record = BlockRecord::new(
        "#environment",
        level.world_id().key().to_owned(),
        position(event.pos),
        Action::BlockBreak,
    );
    record.old_mat = Some(block_material(&event.block));
    service.log_service(LogEvent::Block(record));
}

fn on_block_form(
    event: &BlockFormEvent,
    level: &dyn LevelContext,
    toggles: &LoggingToggles,
    service: &CoreProtectService,
) {
    if !toggles.liquid_tracking {
        return;
    }
    let old = block_material(&event.old_state);
    let new = block_material(&event.new_state);
    let fluid_contact =
        (old.ends_with(":water") || old.ends_with(":lava")) && new.ends_with(":stone");
    let formed = new.ends_with(":obsidian")
        || new.ends_with(":cobblestone")
        || fluid_contact
        || (old.ends_with("_concrete_powder") && new.ends_with("_concrete"));
    if !formed {
        return;
    }
    let mut record = BlockRecord::new(
        "#liquid",
        level.world_id().key().to_owned(),
        position(event.pos),
        Action::BlockPlace,
    );
    record.old_mat = Some(old);
    record.new_mat = Some(new);
    service.log_service(LogEvent::Block(record));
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
    level: &dyn LevelContext,
    service: &CoreProtectService,
    blocks: &[BlockPos],
    direction: BlockFace,
    step: i32,
) {
    let (dx, dy, dz) = direction.offset();
    let world = level.world_id().key().to_owned();
    for &pos in blocks {
        let Some(old) = level.block(pos) else {
            continue;
        };
        let destination = BlockPos::new(pos.x + dx * step, pos.y + dy * step, pos.z + dz * step);
        let new = level.block(destination).map(|state| block_material(&state));
        let mut record =
            BlockRecord::new("#piston", world.clone(), position(pos), Action::BlockPiston);
        record.old_mat = Some(block_material(&old));
        record.new_mat = new;
        service.log_service(LogEvent::Block(record));
    }
}

fn spread_permitted(toggles: &LoggingToggles, material: &str) -> bool {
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

fn flow_permitted(toggles: &LoggingToggles, material: &str) -> bool {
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
    use std::collections::HashMap;
    use std::sync::mpsc::RecvTimeoutError;
    use std::time::Duration;

    use sunrise_plugin_sdk::level::dispatch_level_event;

    use super::*;
    use crate::query::{Filter, Order};
    use crate::store::BlockRow;

    const WORLD: &str = "minecraft:overworld";

    struct TestLevel {
        world: WorldId,
        blocks: HashMap<BlockPos, BlockState>,
    }

    impl TestLevel {
        fn new() -> Self {
            Self {
                world: WorldId::new(WORLD).expect("a valid world id"),
                blocks: HashMap::new(),
            }
        }

        fn with(mut self, pos: (i32, i32, i32), material: &str) -> Self {
            self.blocks
                .insert(BlockPos::new(pos.0, pos.1, pos.2), state(material));
            self
        }
    }

    impl LevelContext for TestLevel {
        fn world_id(&self) -> &WorldId {
            &self.world
        }
        fn block(&self, pos: BlockPos) -> Option<BlockState> {
            self.blocks.get(&pos).cloned()
        }
        fn is_chunk_loaded(&self, _pos: BlockPos) -> bool {
            true
        }
        fn highest_block_y(&self, _x: i32, _z: i32) -> i32 {
            64
        }
        fn time(&self) -> i64 {
            6_000
        }
        fn full_time(&self) -> i64 {
            12_000
        }
        fn weather(&self) -> WeatherState {
            WeatherState::Clear { duration_ticks: 0 }
        }
        fn difficulty(&self) -> Difficulty {
            Difficulty::Normal
        }
        fn game_rule(&self, _rule: &str) -> Option<GameRuleValue> {
            None
        }
        fn world_border(&self) -> Option<WorldBorder> {
            None
        }
        fn biome(&self, _pos: BlockPos) -> Option<&str> {
            None
        }
    }

    fn state(material: &str) -> BlockState {
        BlockState::new(MaterialId::minecraft(material).expect("a valid material id"))
    }

    fn service() -> CoreProtectService {
        CoreProtectService::open_in_memory(CoreProtectConfig::default())
            .expect("an in-memory service")
    }

    fn rows(service: &CoreProtectService) -> Vec<BlockRow> {
        service
            .pipeline()
            .flush(Duration::from_secs(5))
            .expect("flush the level rows");
        let received = service
            .pipeline()
            .blocks(WORLD, Filter::default(), Order::OldestFirst, 32, 0)
            .expect("post the block query");
        match received.recv_timeout(Duration::from_secs(5)) {
            Ok(rows) => rows.expect("the store returned rows"),
            Err(RecvTimeoutError::Timeout) => panic!("block query timed out"),
            Err(RecvTimeoutError::Disconnected) => panic!("block query worker disconnected"),
        }
    }

    fn row_at(rows: &[BlockRow], pos: (i32, i32, i32)) -> &BlockRow {
        let pos = position(BlockPos::new(pos.0, pos.1, pos.2));
        rows.iter()
            .find(|row| row.pos == pos)
            .unwrap_or_else(|| panic!("no row at {pos:?}"))
    }

    #[test]
    fn explosions_and_liquids_name_their_pseudo_user() {
        assert_eq!(explosion_user("minecraft:tnt"), "#tnt");
        assert_eq!(explosion_user("minecraft:respawn_anchor"), "#explosion");
        assert_eq!(fluid_user("minecraft:lava"), "#lava");
        assert_eq!(fluid_user("minecraft:water"), "#water");
        assert_eq!(fluid_user("minecraft:milk"), "#liquid");
    }

    #[test]
    fn burn_and_ignite_log_fire_and_entity_rows() {
        let service = service();
        let level = TestLevel::new();

        on_block_burn(
            &BlockBurnEvent {
                pos: BlockPos::new(1, 64, 1),
                world: level.world_id().clone(),
                block: state("oak_planks"),
                igniting_block: None,
                cancelled: false,
            },
            &level,
            &LoggingToggles::default(),
            &service,
        );
        on_block_ignite(
            &BlockIgniteEvent {
                pos: BlockPos::new(2, 64, 2),
                world: level.world_id().clone(),
                block: state("fire"),
                igniting_block: None,
                igniting_entity: Some(EntityId::new(7)),
                cancelled: false,
            },
            &level,
            &LoggingToggles::default(),
            &service,
        );

        let rows = rows(&service);
        assert_eq!(rows.len(), 2);

        let burn = row_at(&rows, (1, 64, 1));
        assert_eq!(burn.user, "#fire");
        assert_eq!(burn.action, Action::BlockFire);
        assert_eq!(burn.old_mat.as_deref(), Some("minecraft:oak_planks"));
        assert_eq!(burn.new_mat, None);

        let ignite = row_at(&rows, (2, 64, 2));
        assert_eq!(ignite.user, "#entity");
        assert_eq!(ignite.action, Action::BlockIgnite);
        assert_eq!(ignite.old_mat, None);
        assert_eq!(ignite.new_mat.as_deref(), Some("minecraft:fire"));
    }

    #[test]
    fn growth_fade_and_leaf_decay_log_environment_rows() {
        let service = service();
        let level = TestLevel::new();

        on_block_grow(
            &BlockGrowEvent {
                pos: BlockPos::new(3, 64, 3),
                world: level.world_id().clone(),
                old_state: state("oak_sapling"),
                new_state: state("oak_log"),
                cancelled: false,
            },
            &level,
            &LoggingToggles::default(),
            &service,
        );
        on_block_fade(
            &BlockFadeEvent {
                pos: BlockPos::new(4, 64, 4),
                world: level.world_id().clone(),
                old_state: state("snow"),
                new_state: state("air"),
                cancelled: false,
            },
            &level,
            &LoggingToggles::default(),
            &service,
        );
        on_leaves_decay(
            &LeavesDecayEvent {
                pos: BlockPos::new(5, 64, 5),
                world: level.world_id().clone(),
                block: state("oak_leaves"),
                cancelled: false,
            },
            &level,
            &LoggingToggles::default(),
            &service,
        );

        let rows = rows(&service);
        assert_eq!(rows.len(), 3);

        let grow = row_at(&rows, (3, 64, 3));
        assert_eq!(grow.user, "#environment");
        assert_eq!(grow.action, Action::BlockPlace);
        assert_eq!(grow.old_mat.as_deref(), Some("minecraft:oak_sapling"));
        assert_eq!(grow.new_mat.as_deref(), Some("minecraft:oak_log"));

        let fade = row_at(&rows, (4, 64, 4));
        assert_eq!(fade.user, "#environment");
        assert_eq!(fade.action, Action::BlockBreak);
        assert_eq!(fade.old_mat.as_deref(), Some("minecraft:snow"));
        assert_eq!(fade.new_mat.as_deref(), Some("minecraft:air"));

        let leaves = row_at(&rows, (5, 64, 5));
        assert_eq!(leaves.user, "#environment");
        assert_eq!(leaves.action, Action::BlockBreak);
        assert_eq!(leaves.old_mat.as_deref(), Some("minecraft:oak_leaves"));
        assert_eq!(leaves.new_mat, None);
    }

    #[test]
    fn spread_and_form_log_the_state_before_and_after() {
        let service = service();
        let level = TestLevel::new().with((6, 64, 6), "dirt");

        on_block_spread(
            &BlockSpreadEvent {
                source: BlockPos::new(7, 64, 7),
                pos: BlockPos::new(6, 64, 6),
                world: level.world_id().clone(),
                new_state: state("grass_block"),
                cancelled: false,
            },
            &level,
            &LoggingToggles::default(),
            &service,
        );
        on_block_form(
            &BlockFormEvent {
                pos: BlockPos::new(8, 64, 8),
                world: level.world_id().clone(),
                old_state: state("white_concrete_powder"),
                new_state: state("white_concrete"),
                cancelled: false,
            },
            &level,
            &LoggingToggles::default(),
            &service,
        );

        let rows = rows(&service);
        assert_eq!(rows.len(), 2);

        let spread = row_at(&rows, (6, 64, 6));
        assert_eq!(spread.user, "#environment");
        assert_eq!(spread.action, Action::BlockPlace);
        assert_eq!(spread.old_mat.as_deref(), Some("minecraft:dirt"));
        assert_eq!(spread.new_mat.as_deref(), Some("minecraft:grass_block"));

        let form = row_at(&rows, (8, 64, 8));
        assert_eq!(form.user, "#liquid");
        assert_eq!(form.action, Action::BlockPlace);
        assert_eq!(
            form.old_mat.as_deref(),
            Some("minecraft:white_concrete_powder")
        );
        assert_eq!(form.new_mat.as_deref(), Some("minecraft:white_concrete"));
    }

    #[test]
    fn fluid_flow_logs_the_destination_once_through_the_level() {
        let service = service();
        let level = TestLevel::new()
            .with((9, 64, 9), "water")
            .with((10, 64, 10), "air");

        on_block_from_to(
            &BlockFromToEvent {
                from: BlockPos::new(9, 64, 9),
                to: BlockPos::new(10, 64, 10),
                world: level.world_id().clone(),
                block: state("water"),
                face: BlockFace::East,
                cancelled: false,
            },
            &level,
            &LoggingToggles::default(),
            &service,
        );

        let rows = rows(&service);
        assert_eq!(
            rows.len(),
            1,
            "the source keeps its state; only the arrival is a row"
        );

        let to = row_at(&rows, (10, 64, 10));
        assert_eq!(to.user, "#water");
        assert_eq!(to.action, Action::BlockFluidFlow);
        assert_eq!(to.old_mat.as_deref(), Some("minecraft:air"));
        assert_eq!(to.new_mat.as_deref(), Some("minecraft:water"));
    }

    #[test]
    fn lava_meeting_water_logs_one_form_row() {
        let service = service();
        let level = TestLevel::new().with((20, 64, 20), "water");

        on_block_from_to(
            &BlockFromToEvent {
                from: BlockPos::new(20, 65, 20),
                to: BlockPos::new(20, 64, 20),
                world: level.world_id().clone(),
                block: state("lava"),
                face: BlockFace::Down,
                cancelled: false,
            },
            &level,
            &LoggingToggles::default(),
            &service,
        );
        on_block_form(
            &BlockFormEvent {
                pos: BlockPos::new(20, 64, 20),
                world: level.world_id().clone(),
                old_state: state("water"),
                new_state: state("stone"),
                cancelled: false,
            },
            &level,
            &LoggingToggles::default(),
            &service,
        );

        let rows = rows(&service);
        assert_eq!(
            rows.len(),
            1,
            "a conversion is one row, not flow(from) + flow(to) + form"
        );

        let stone = row_at(&rows, (20, 64, 20));
        assert_eq!(stone.user, "#liquid");
        assert_eq!(stone.action, Action::BlockPlace);
        assert_eq!(stone.old_mat.as_deref(), Some("minecraft:water"));
        assert_eq!(stone.new_mat.as_deref(), Some("minecraft:stone"));
    }

    #[test]
    fn pistons_log_the_block_and_its_destination() {
        let service = service();
        let level = TestLevel::new()
            .with((11, 64, 11), "stone")
            .with((12, 64, 11), "air")
            .with((13, 64, 11), "stone")
            .with((14, 64, 11), "air");

        on_piston_extend(
            &BlockPistonExtendEvent {
                pos: BlockPos::new(11, 64, 11),
                world: level.world_id().clone(),
                direction: BlockFace::East,
                blocks: vec![BlockPos::new(11, 64, 11)],
                is_sticky: false,
                cancelled: false,
            },
            &level,
            &LoggingToggles::default(),
            &service,
        );
        on_piston_retract(
            &BlockPistonRetractEvent {
                pos: BlockPos::new(14, 64, 11),
                world: level.world_id().clone(),
                direction: BlockFace::East,
                blocks: vec![BlockPos::new(13, 64, 11)],
                is_sticky: true,
                cancelled: false,
            },
            &level,
            &LoggingToggles::default(),
            &service,
        );

        let rows = rows(&service);
        assert_eq!(rows.len(), 2);

        let extend = row_at(&rows, (11, 64, 11));
        assert_eq!(extend.user, "#piston");
        assert_eq!(extend.action, Action::BlockPiston);
        assert_eq!(extend.old_mat.as_deref(), Some("minecraft:stone"));
        assert_eq!(extend.new_mat.as_deref(), Some("minecraft:air"));

        let retract = row_at(&rows, (13, 64, 11));
        assert_eq!(retract.user, "#piston");
        assert_eq!(retract.action, Action::BlockPiston);
        assert_eq!(retract.old_mat.as_deref(), Some("minecraft:stone"));
        assert_eq!(retract.new_mat.as_deref(), Some("minecraft:air"));
    }

    #[test]
    fn subscribed_level_listener_logs_but_leaves_a_vetoed_event_cancelled() {
        let service = Arc::new(service());
        let mut host = LiveServerHost::new();
        {
            let mut ctx = host.plugin_context("CoreProtect");
            register(&mut ctx, Arc::clone(&service));
        }
        let bus = host.event_bus().clone();
        let mut level = TestLevel::new();

        let mut live = BlockBurnEvent {
            pos: BlockPos::new(20, 64, 20),
            world: level.world_id().clone(),
            block: state("oak_log"),
            igniting_block: None,
            cancelled: false,
        };
        dispatch_level_event(&bus, &mut level, &mut live).expect("dispatch the live event");

        let logged = rows(&service);
        assert_eq!(logged.len(), 1);
        let burn = row_at(&logged, (20, 64, 20));
        assert_eq!(burn.user, "#fire");
        assert_eq!(burn.action, Action::BlockFire);
        assert_eq!(burn.old_mat.as_deref(), Some("minecraft:oak_log"));

        let mut vetoed = BlockBurnEvent {
            pos: BlockPos::new(21, 64, 20),
            world: level.world_id().clone(),
            block: state("oak_log"),
            igniting_block: None,
            cancelled: true,
        };
        dispatch_level_event(&bus, &mut level, &mut vetoed).expect("dispatch the vetoed event");
        assert!(vetoed.cancelled, "the listener must not lift the veto");
        assert_eq!(
            rows(&service).len(),
            1,
            "a vetoed event must not reach the log"
        );
    }
}
