//! End-to-end fidelity proof for `sunrise-coreprotect` on `sunrise-plugin-sdk`.
//!
//! Every case runs through the real `PluginManager` + `LiveServerHost`: live events are
//! dispatched on the bus, the pipeline flushes to SQLite, `/co` commands mutate the world, and
//! `disable_all` must leave the host with no service, command, listener or Folia task.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use sunrise_coreprotect::query::{Filter, Order};
use sunrise_coreprotect::sdk_plugin::{CoreProtectPlugin, CoreProtectService, PLUGIN_NAME};
use sunrise_plugin_sdk::actor::{CommandActor, VecMessageSink};
use sunrise_plugin_sdk::block_data::BlockFace;
use sunrise_plugin_sdk::entity::{EntityId, EquipmentSlot, SpawnReason};
use sunrise_plugin_sdk::error::SdkResult;
use sunrise_plugin_sdk::event::{Cancellable, dispatch_event, dispatch_event_observe};
use sunrise_plugin_sdk::events::block::{
    BlockBreakEvent, BlockFertilizeEvent, BlockFormEvent, BlockPlaceEvent, CampfireStartEvent,
};
use sunrise_plugin_sdk::events::entity::{
    CreatureSpawnEvent, EntityDeathEvent, EntityPickupItemEvent, FoodLevelChangeEvent,
    ProjectileLaunchEvent,
};
use sunrise_plugin_sdk::events::inventory::{
    CraftItemEvent, InventoryClickEvent, InventoryCloseEvent, InventoryMoveItemEvent,
    InventoryOpenEvent,
};
use sunrise_plugin_sdk::events::misc::{HangingBreakCause, HangingBreakEvent, HangingPlaceEvent};
use sunrise_plugin_sdk::events::player::{
    InteractAction, PlayerBucketEmptyEvent, PlayerBucketFillEvent, PlayerCommandPreprocessEvent,
    PlayerDropItemEvent, PlayerInteractEntityEvent, PlayerInteractEvent, PlayerItemBreakEvent,
    PlayerPickupArrowEvent, PlayerQuitEvent, PlayerTakeLecternBookEvent, PluginMessageEvent,
};
use sunrise_plugin_sdk::events::world::{
    ChunkPopulateEvent, PortalCreateEvent, PortalCreateReason,
};
use sunrise_plugin_sdk::identity::{InventoryId, PlayerId, PlayerRef, WorldId};
use sunrise_plugin_sdk::inventory::{
    ClickType, Inventory, InventoryAction, InventoryHolder, InventoryKind, InventorySection,
};
use sunrise_plugin_sdk::item::{ItemStack, MaterialId};
use sunrise_plugin_sdk::live_host::LiveServerHost;
use sunrise_plugin_sdk::manager::{PluginManager, PluginState};
use sunrise_plugin_sdk::pdc::{NamespacedKey, PdcValue};
use sunrise_plugin_sdk::permission::{MapPermissionProvider, Tristate};
use sunrise_plugin_sdk::player::MockPlayer;
use sunrise_plugin_sdk::plugin::CommandResult;
use sunrise_plugin_sdk::prelude::*;
use sunrise_plugin_sdk::spatial::{BlockPos, ChunkPos, Location, Vec3};
use sunrise_plugin_sdk::world::{BlockState, MockWorld};

use sunrise_coreprotect::listeners::channel::{self, ChannelMessage, InfoPayload};
use sunrise_coreprotect::types::{Action, BlockRecord, LogEvent, Position};

struct ParityLevel(WorldId);

impl LevelContext for ParityLevel {
    fn world_id(&self) -> &WorldId {
        &self.0
    }
    fn block(&self, _pos: BlockPos) -> Option<BlockState> {
        None
    }
    fn is_chunk_loaded(&self, _pos: BlockPos) -> bool {
        false
    }
    fn highest_block_y(&self, _x: i32, _z: i32) -> i32 {
        64
    }
    fn time(&self) -> i64 {
        0
    }
    fn full_time(&self) -> i64 {
        0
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

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "sunrise-coreprotect-fidelity-{label}-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).expect("create isolated temp data dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

struct Rig {
    service: Arc<CoreProtectService>,
    manager: PluginManager,
    host: LiveServerHost,
    data_dir: TempDir,
    world: WorldId,
    player: PlayerId,
    actor: CommandActor,
}

impl Rig {
    fn new(label: &str) -> SdkResult<Self> {
        Self::with_containers(label, Vec::new())
    }

    fn with_containers(label: &str, containers: Vec<(BlockPos, Inventory)>) -> SdkResult<Self> {
        Self::build(label, containers, None)
    }

    fn with_blacklist(label: &str, contents: &str) -> SdkResult<Self> {
        Self::build(label, Vec::new(), Some(contents))
    }

    fn build(
        label: &str,
        containers: Vec<(BlockPos, Inventory)>,
        blacklist: Option<&str>,
    ) -> SdkResult<Self> {
        let data_dir = TempDir::new(label);
        if let Some(contents) = blacklist {
            let plugin_dir = data_dir.path().join(PLUGIN_NAME);
            std::fs::create_dir_all(&plugin_dir).expect("create plugin data dir");
            std::fs::write(plugin_dir.join("blacklist.txt"), contents)
                .expect("write blacklist before on_enable");
        }
        let mut manager = PluginManager::new();
        manager.register(Box::new(CoreProtectPlugin::new()))?;

        let mut host = LiveServerHost::new();
        host.server_mut().set_data_dir(data_dir.path());
        let world = WorldId::new("overworld")?;
        let mut mock_world = MockWorld::new(world.clone());
        for (pos, inventory) in containers {
            mock_world.set_container(pos, inventory);
        }
        host.server_mut().add_world(mock_world);

        let player = PlayerId::new(0x5eed_0000_0000_0001);
        let location = Location::at(world.clone(), 8.5, 64.0, 8.5);
        let mut mock_player = MockPlayer::new(player, "Steve", location.clone());
        mock_player.set_op(true);
        host.server_mut().add_player(mock_player);

        let enabled = manager.enable_all(&mut host)?;
        assert_eq!(enabled, vec![PLUGIN_NAME.to_owned()]);

        let service = host.services().require::<CoreProtectService>()?;
        let actor = CommandActor::player(PlayerRef::new(player, "Steve"), Some(location));
        Ok(Self {
            service,
            manager,
            host,
            data_dir,
            world,
            player,
            actor,
        })
    }

    fn dispatch(&mut self, line: &str) -> SdkResult<(CommandResult, Vec<String>)> {
        let dispatcher = std::mem::take(self.host.commands_mut());
        let mut sink = VecMessageSink::new();
        let result = dispatcher.dispatch(&self.actor, &mut self.host, line, &mut sink);
        *self.host.commands_mut() = dispatcher;
        result.map(|result| (result, sink.messages().to_vec()))
    }

    fn set_op(&mut self, op: bool) {
        self.host
            .server_mut()
            .with_player(self.player, &mut |player| {
                player.set_op(op);
            });
    }

    fn allow(&mut self, nodes: &[&str]) {
        let mut permissions = MapPermissionProvider::new();
        for node in nodes {
            permissions.set(self.player, *node, Tristate::True);
        }
        self.host
            .server_mut()
            .set_permission_provider(Box::new(permissions));
    }

    fn run_ok(&mut self, line: &str) -> Vec<String> {
        let (result, messages) = self.dispatch(line).expect("dispatch command");
        assert!(
            !matches!(result, CommandResult::Denied(_)),
            "{line} denied: {result:?}"
        );
        assert!(
            !matches!(result, CommandResult::Error(_)),
            "{line} failed: {result:?} {messages:?}"
        );
        messages
    }

    fn set_block(&mut self, pos: BlockPos, state: BlockState) {
        self.host
            .server_mut()
            .with_world(&self.world, &mut |world| {
                world.set_block(pos, state.clone()).expect("set block");
            });
    }

    fn block(&mut self, pos: BlockPos) -> BlockState {
        let mut state = BlockState::air();
        self.host
            .server_mut()
            .with_world(&self.world, &mut |world| {
                state = world.get_block(pos);
            });
        state
    }

    fn set_container(&mut self, pos: BlockPos, inventory: Inventory) {
        self.host
            .server_mut()
            .with_container_world(&self.world, &mut |view| {
                view.with_container(pos, &mut |live| *live = inventory.clone());
            });
    }

    fn container_count(&mut self, pos: BlockPos, material: &MaterialId) -> u32 {
        let mut count = 0;
        self.host
            .server_mut()
            .with_container_world(&self.world, &mut |view| {
                view.with_container(pos, &mut |inventory| {
                    for slot in 0..inventory.size() {
                        if let Ok(Some(item)) = inventory.get(slot)
                            && item.material == *material
                        {
                            count += u32::from(item.amount);
                        }
                    }
                });
            });
        count
    }

    fn container_slot(&mut self, pos: BlockPos, slot: usize) -> Option<ItemStack> {
        let mut item = None;
        self.host
            .server_mut()
            .with_container_world(&self.world, &mut |view| {
                view.with_container(pos, &mut |inventory| {
                    item = inventory.get(slot).ok().flatten().cloned();
                });
            });
        item
    }

    fn spawn_with_data(&mut self, kind: &str, pos: BlockPos, data: Vec<u8>) -> SdkResult<EntityId> {
        let location = Location::at(
            self.world.clone(),
            f64::from(pos.x) + 0.5,
            f64::from(pos.y),
            f64::from(pos.z) + 0.5,
        );
        let mut spawned = None;
        self.host
            .server_mut()
            .with_world(&self.world, &mut |world| {
                spawned = world
                    .spawn_entity_with_data(kind, location.clone(), Some(data.clone()))
                    .ok();
            });
        spawned.ok_or_else(|| {
            sunrise_plugin_sdk::error::SdkError::PluginError("spawn failed".to_owned())
        })
    }

    fn remove_entity(&mut self, id: EntityId) {
        self.host
            .server_mut()
            .with_world(&self.world, &mut |world| {
                world.remove_entity(id);
            });
    }

    fn entity_kinds(&mut self, pos: BlockPos) -> Vec<String> {
        let bounds = sunrise_plugin_sdk::world_services::BoundingBox::new(
            BlockPos::new(pos.x - 1, pos.y - 1, pos.z - 1),
            BlockPos::new(pos.x + 1, pos.y + 1, pos.z + 1),
        );
        let mut kinds = Vec::new();
        self.host
            .server_mut()
            .with_world(&self.world, &mut |world| {
                kinds = world
                    .entities_in_box(&bounds)
                    .into_iter()
                    .map(|entity| entity.kind.to_string())
                    .collect();
            });
        kinds
    }

    fn persistent_data(&mut self) -> Option<Vec<u8>> {
        let mut data = None;
        self.host
            .server_mut()
            .with_world(&self.world, &mut |world| {
                let bounds = sunrise_plugin_sdk::world_services::BoundingBox::new(
                    BlockPos::new(0, 0, 0),
                    BlockPos::new(32, 128, 32),
                );
                let ids: Vec<EntityId> = world
                    .entities_in_box(&bounds)
                    .into_iter()
                    .map(|entity| EntityId::new(entity.id))
                    .collect();
                for id in ids {
                    world.with_entity(id, &mut |entity| {
                        data = entity.persistent_data().map(|bytes| bytes.to_vec());
                    });
                }
            });
        data
    }

    fn flush(&self) {
        self.service.flush().expect("flush the pipeline");
    }

    fn teardown(&mut self) -> SdkResult<()> {
        self.manager.disable_all(&mut self.host)?;
        assert_eq!(
            self.manager.state(PLUGIN_NAME),
            Some(&PluginState::Disabled)
        );
        assert!(self.manager.enabled_plugins().is_empty());
        assert!(self.host.services().is_empty(), "leaked services");
        assert_eq!(self.host.commands().command_count(), 0, "leaked commands");
        assert_eq!(
            self.host.event_bus().listener_count(),
            0,
            "leaked listeners"
        );
        assert!(
            self.host.folia().folia_handle().is_empty(),
            "leaked Folia tasks"
        );
        assert_eq!(
            self.host.folia_mut().cancel_all_for_plugin(PLUGIN_NAME),
            0,
            "leaked Folia tasks"
        );
        assert_eq!(
            self.host.cancel_plugin_tasks(PLUGIN_NAME),
            0,
            "leaked scheduler tasks"
        );
        assert!(
            self.data_dir
                .path()
                .join(PLUGIN_NAME)
                .join("coreprotect.db")
                .is_file(),
            "the engine did not persist its database"
        );
        Ok(())
    }
}

fn stone() -> MaterialId {
    MaterialId::parse("minecraft:stone").expect("stone material")
}

fn air() -> BlockState {
    BlockState::air()
}

fn stone_state() -> BlockState {
    BlockState::new(stone())
}

fn place_event(world: &WorldId, pos: BlockPos, player: PlayerId) -> BlockPlaceEvent {
    BlockPlaceEvent {
        pos,
        world: world.clone(),
        block: stone_state(),
        replaced_state: air(),
        player,
        hand: EquipmentSlot::Hand,
        cancelled: false,
    }
}

fn break_event(world: &WorldId, pos: BlockPos, player: PlayerId) -> BlockBreakEvent {
    BlockBreakEvent {
        pos,
        world: world.clone(),
        block: stone_state(),
        player,
        drop_items: true,
        exp_to_drop: 0,
        cancelled: false,
    }
}

#[test]
fn live_block_events_roll_back_undo_and_restore() -> SdkResult<()> {
    let mut rig = Rig::new("blocks")?;
    let placed = BlockPos::new(10, 64, 10);
    let broken = BlockPos::new(11, 64, 10);

    rig.set_block(placed, stone_state());
    let mut place = place_event(&rig.world, placed, rig.player);
    dispatch_event(&mut rig.host, &mut place)?;

    rig.set_block(broken, stone_state());
    let mut break_event = break_event(&rig.world, broken, rig.player);
    dispatch_event(&mut rig.host, &mut break_event)?;
    rig.set_block(broken, air());
    rig.flush();

    assert_eq!(rig.block(placed).material, stone());
    assert_eq!(rig.block(broken).material, MaterialId::AIR);

    let messages = rig.run_ok("/co rollback r:#global");
    assert!(
        messages.iter().any(|line| line.contains("Rolled back")),
        "{messages:?}"
    );
    assert_eq!(rig.block(placed).material, MaterialId::AIR);
    assert_eq!(rig.block(broken).material, stone());

    let messages = rig.run_ok("/co undo");
    assert!(
        messages.iter().any(|line| line.contains("Undid rollback")),
        "{messages:?}"
    );
    assert_eq!(rig.block(placed).material, stone());
    assert_eq!(rig.block(broken).material, MaterialId::AIR);

    let messages = rig.run_ok("/co restore");
    assert!(
        messages.iter().any(|line| line.contains("Restored")),
        "{messages:?}"
    );
    assert_eq!(rig.block(placed).material, stone());
    assert_eq!(rig.block(broken).material, MaterialId::AIR);

    rig.teardown()
}

#[test]
fn live_container_clicks_and_open_close_roll_back() -> SdkResult<()> {
    let clicked = BlockPos::new(20, 64, 20);
    let closed = BlockPos::new(21, 64, 20);
    let diamond = MaterialId::parse("minecraft:diamond")?;
    let chest = |amount: u8| -> SdkResult<Inventory> {
        let mut inventory = Inventory::new(InventoryKind::Chest(3));
        inventory.set(0, Some(ItemStack::new(diamond.clone(), amount)?))?;
        Ok(inventory)
    };
    let mut rig = Rig::with_containers(
        "containers",
        vec![(clicked, chest(3)?), (closed, chest(3)?)],
    )?;

    // A live click that places one diamond: the world reflects four, the listener logs +1.
    rig.set_container(clicked, {
        let mut inventory = Inventory::new(InventoryKind::Chest(3));
        inventory.set(0, Some(ItemStack::new(diamond.clone(), 4)?))?;
        inventory
    });
    let mut click = InventoryClickEvent {
        player: rig.player,
        inventory_id: InventoryId::new(1),
        inventory_kind: InventoryKind::Chest(3),
        holder: Some(InventoryHolder::Block {
            world: rig.world.clone(),
            pos: clicked,
        }),
        title: None,
        clicked_section: Some(InventorySection::Top),
        slot: 0,
        raw_slot: 0,
        click: ClickType::Left,
        action: InventoryAction::PlaceOne,
        current_item: Some(ItemStack::new(diamond.clone(), 1)?),
        cursor: Some(ItemStack::new(diamond.clone(), 1)?),
        hotbar_button: None,
        cancelled: false,
    };
    dispatch_event(&mut rig.host, &mut click)?;

    // A live open/close that leaves one extra diamond logs the same +1 diff.
    let mut open = InventoryOpenEvent {
        player: rig.player,
        inventory_id: InventoryId::new(2),
        inventory_kind: InventoryKind::Chest(3),
        holder: Some(InventoryHolder::Block {
            world: rig.world.clone(),
            pos: closed,
        }),
        cancelled: false,
    };
    dispatch_event(&mut rig.host, &mut open)?;
    rig.set_container(closed, {
        let mut inventory = Inventory::new(InventoryKind::Chest(3));
        inventory.set(0, Some(ItemStack::new(diamond.clone(), 4)?))?;
        inventory
    });
    let mut close = InventoryCloseEvent {
        player: rig.player,
        inventory_id: InventoryId::new(2),
        inventory_kind: InventoryKind::Chest(3),
        holder: Some(InventoryHolder::Block {
            world: rig.world.clone(),
            pos: closed,
        }),
    };
    dispatch_event_observe(&mut rig.host, &mut close)?;
    rig.flush();

    assert_eq!(rig.container_count(clicked, &diamond), 4);
    assert_eq!(rig.container_count(closed, &diamond), 4);

    let messages = rig.run_ok("/co rollback r:#global");
    assert!(
        messages.iter().any(|line| line.contains("Rolled back")),
        "{messages:?}"
    );
    assert_eq!(rig.container_count(clicked, &diamond), 3);
    assert_eq!(rig.container_count(closed, &diamond), 3);

    rig.teardown()
}

#[test]
fn lookup_without_an_explicit_radius_is_global() -> SdkResult<()> {
    let mut rig = Rig::new("lookup-global")?;
    let far = BlockPos::new(500, 64, 500);
    rig.set_block(far, stone_state());
    let mut place = place_event(&rig.world, far, rig.player);
    dispatch_event(&mut rig.host, &mut place)?;
    rig.flush();

    // CoreProtect 22.x: without `r:` the lookup is not narrowed to the player's default reach.
    let messages = rig.run_ok("/co l u:Steve t:1h");
    assert!(
        messages.iter().any(|line| line.contains("(500, 64, 500)")),
        "{messages:?}"
    );

    // An explicit `r:` still bounds the search around the player.
    let messages = rig.run_ok("/co l u:Steve t:1h r:5");
    assert!(
        !messages.iter().any(|line| line.contains("(500, 64, 500)")),
        "{messages:?}"
    );

    rig.teardown()
}

#[test]
fn container_rollback_restores_item_nbt_and_damage() -> SdkResult<()> {
    let pos = BlockPos::new(22, 64, 20);
    let diamond = MaterialId::parse("minecraft:diamond")?;
    let mut stack = ItemStack::new(diamond.clone(), 1)?.with_damage(7);
    stack.components.custom_data.set(
        NamespacedKey::new("test", "marker")?,
        PdcValue::String("kept".to_owned()),
    );
    let mut inventory = Inventory::new(InventoryKind::Chest(3));
    inventory.set(0, Some(stack))?;
    let mut rig = Rig::with_containers("container-nbt", vec![(pos, inventory)])?;

    // The open/close diff sees the item leave; the removed row must carry its metadata.
    let mut open = InventoryOpenEvent {
        player: rig.player,
        inventory_id: InventoryId::new(7),
        inventory_kind: InventoryKind::Chest(3),
        holder: Some(InventoryHolder::Block {
            world: rig.world.clone(),
            pos,
        }),
        cancelled: false,
    };
    dispatch_event(&mut rig.host, &mut open)?;
    rig.set_container(pos, Inventory::new(InventoryKind::Chest(3)));
    let mut close = InventoryCloseEvent {
        player: rig.player,
        inventory_id: InventoryId::new(7),
        inventory_kind: InventoryKind::Chest(3),
        holder: Some(InventoryHolder::Block {
            world: rig.world.clone(),
            pos,
        }),
    };
    dispatch_event_observe(&mut rig.host, &mut close)?;
    rig.flush();
    assert_eq!(rig.container_count(pos, &diamond), 0);

    rig.run_ok("/co rollback r:#global");
    assert_eq!(rig.container_count(pos, &diamond), 1);

    let restored = rig.container_slot(pos, 0).expect("restored stack");
    assert_eq!(restored.components.damage, Some(7));
    let key = NamespacedKey::new("coreprotect", "item_nbt")?;
    let nbt = restored
        .components
        .custom_data
        .get_string(&key)
        .expect("item payload survives the rollback");
    assert!(nbt.contains("Damage:7"), "{nbt}");
    assert!(nbt.contains("test:marker"), "{nbt}");

    rig.teardown()
}

#[test]
fn modded_raw_components_and_custom_container_rollback_round_trip() -> SdkResult<()> {
    let pos = BlockPos::new(22, 64, 25);
    let material = MaterialId::parse("gregtech:unstable_ingot")?;
    let mut raw = NbtCompound::new();
    raw.insert("gregtech:charge", NbtValue::Int(7));
    raw.insert("custom:flag", NbtValue::String("live".to_owned()));
    let mut nested = NbtCompound::new();
    nested.insert("tier", NbtValue::Short(4));
    raw.insert("gregtech:data", NbtValue::Compound(nested));
    let stack = ItemStack::new(material.clone(), 1)?.with_raw_components(raw.clone());
    let mut inventory = Inventory::new(InventoryKind::Custom { size: 120 });
    inventory.set(119, Some(stack))?;
    let mut rig = Rig::with_containers("custom-raw-nbt", vec![(pos, inventory)])?;

    let mut open = InventoryOpenEvent {
        player: rig.player,
        inventory_id: InventoryId::new(8),
        inventory_kind: InventoryKind::Custom { size: 120 },
        holder: Some(InventoryHolder::Block {
            world: rig.world.clone(),
            pos,
        }),
        cancelled: false,
    };
    dispatch_event(&mut rig.host, &mut open)?;
    rig.set_container(pos, Inventory::new(InventoryKind::Custom { size: 120 }));
    let mut close = InventoryCloseEvent {
        player: rig.player,
        inventory_id: InventoryId::new(8),
        inventory_kind: InventoryKind::Custom { size: 120 },
        holder: Some(InventoryHolder::Block {
            world: rig.world.clone(),
            pos,
        }),
    };
    dispatch_event_observe(&mut rig.host, &mut close)?;
    rig.flush();
    assert!(rig.container_slot(pos, 119).is_none());

    rig.run_ok("/co rollback r:#global");
    let restored = rig.container_slot(pos, 119).ok_or_else(|| {
        sunrise_plugin_sdk::error::SdkError::PluginError("slot 119 lost".to_owned())
    })?;
    assert_eq!(restored.material, material);
    assert_eq!(restored.raw_components, raw);
    assert_eq!(restored.raw_components.get_int("gregtech:charge"), Some(7));

    rig.teardown()
}

#[test]
fn live_entity_death_rolls_back_with_persistent_data() -> SdkResult<()> {
    let mut rig = Rig::new("entities")?;
    let pos = BlockPos::new(30, 64, 30);
    let payload = vec![0x01, 0x02, 0xfe, 0xff];
    let zombie = NamespacedKey::minecraft("zombie")?;
    let entity = rig.spawn_with_data("minecraft:zombie", pos, payload.clone())?;
    assert_eq!(rig.entity_kinds(pos), vec![zombie.to_string()]);

    let mut death = EntityDeathEvent {
        entity_id: entity,
        entity_type: zombie.clone(),
        drops: Vec::new(),
        dropped_exp: 0,
        cancelled: false,
    };
    dispatch_event(&mut rig.host, &mut death)?;
    rig.remove_entity(entity);
    rig.flush();
    assert!(rig.entity_kinds(pos).is_empty());

    let messages = rig.run_ok("/co rollback r:#global");
    assert!(
        messages.iter().any(|line| line.contains("Rolled back")),
        "{messages:?}"
    );
    assert_eq!(rig.entity_kinds(pos), vec![zombie.to_string()]);
    assert_eq!(rig.persistent_data(), Some(payload));

    rig.teardown()
}

#[test]
fn inspector_cancels_the_click_and_sends_the_history() -> SdkResult<()> {
    let mut rig = Rig::new("inspector")?;
    let pos = BlockPos::new(40, 64, 40);
    rig.set_block(pos, stone_state());
    let mut place = place_event(&rig.world, pos, rig.player);
    dispatch_event(&mut rig.host, &mut place)?;
    rig.flush();

    let messages = rig.run_ok("/co i");
    assert!(
        messages
            .iter()
            .any(|line| line.contains("Inspector enabled")),
        "{messages:?}"
    );
    assert!(rig.service.inspector_enabled("Steve"));

    let mut interact = PlayerInteractEvent {
        player: rig.player,
        world: rig.world.clone(),
        action: InteractAction::LeftClickBlock,
        hand: EquipmentSlot::Hand,
        clicked_block: Some(pos),
        block_face: Some(BlockFace::Up),
        item: None,
        use_interacted_block: EventResult::Default,
        use_item_in_hand: EventResult::Default,
    };
    dispatch_event(&mut rig.host, &mut interact)?;
    assert!(
        interact.is_cancelled(),
        "the inspector must cancel the click"
    );

    let sent: Vec<String> = rig
        .host
        .server()
        .mock_player(rig.player)
        .expect("Steve is online")
        .sent_components()
        .iter()
        .map(|component| component.to_plain_text())
        .collect();
    assert!(
        sent.iter()
            .any(|line| line.contains("Steve") && line.contains("stone")),
        "inspector history missing: {sent:?}"
    );

    rig.teardown()
}

#[test]
fn preview_can_be_cancelled_or_applied() -> SdkResult<()> {
    let mut rig = Rig::new("preview")?;
    let pos = BlockPos::new(50, 64, 50);
    rig.set_block(pos, stone_state());
    let mut place = place_event(&rig.world, pos, rig.player);
    dispatch_event(&mut rig.host, &mut place)?;
    rig.flush();

    let messages = rig.run_ok("/co rb #preview r:#global");
    assert!(
        messages.iter().any(|line| line.contains("Previewing")),
        "{messages:?}"
    );
    let messages = rig.run_ok("/co cancel");
    assert!(
        messages.iter().any(|line| line.contains("cancelled")),
        "{messages:?}"
    );
    assert_eq!(rig.block(pos).material, stone());

    let messages = rig.run_ok("/co rb #preview r:#global");
    assert!(
        messages.iter().any(|line| line.contains("Previewing")),
        "{messages:?}"
    );
    let messages = rig.run_ok("/co apply");
    assert!(
        messages.iter().any(|line| line.contains("Rolled back")),
        "{messages:?}"
    );
    assert_eq!(rig.block(pos).material, MaterialId::AIR);

    rig.teardown()
}

#[test]
fn new_listener_families_log_rows() -> SdkResult<()> {
    let mut rig = Rig::new("new-listeners")?;
    let world = rig.world.clone();
    let player = rig.player;
    let diamond = MaterialId::parse("minecraft:diamond")?;
    let water_bucket = ItemStack::new(MaterialId::parse("minecraft:water_bucket")?, 1)?;

    let mut empty = PlayerBucketEmptyEvent {
        player,
        world: world.clone(),
        block: BlockPos::new(0, 64, 0),
        block_face: BlockFace::Up,
        bucket: water_bucket.clone(),
        item_stack: None,
        hand: EquipmentSlot::Hand,
        cancelled: false,
    };
    dispatch_event(&mut rig.host, &mut empty)?;

    let mut fill = PlayerBucketFillEvent {
        player,
        world: world.clone(),
        block: BlockPos::new(1, 64, 0),
        block_face: BlockFace::Up,
        bucket: water_bucket,
        item_stack: None,
        hand: EquipmentSlot::Hand,
        cancelled: false,
    };
    dispatch_event(&mut rig.host, &mut fill)?;

    let mut portal = PortalCreateEvent::new(
        world.clone(),
        vec![BlockPos::new(2, 64, 0)],
        PortalCreateReason::Fire,
        None,
    );
    dispatch_event(&mut rig.host, &mut portal)?;

    let mut command = PlayerCommandPreprocessEvent {
        player,
        message: "/home".to_owned(),
        cancelled: false,
    };
    dispatch_event(&mut rig.host, &mut command)?;

    let mut drop = PlayerDropItemEvent {
        player,
        item: ItemStack::new(diamond.clone(), 2)?,
        cancelled: false,
    };
    dispatch_event(&mut rig.host, &mut drop)?;

    let mut craft = CraftItemEvent {
        player,
        recipe_key: NamespacedKey::minecraft("iron_sword")?,
        result: Some(ItemStack::new(
            MaterialId::parse("minecraft:iron_sword")?,
            1,
        )?),
        click: ClickType::Left,
        action: InventoryAction::PickupAll,
        cancelled: false,
    };
    dispatch_event(&mut rig.host, &mut craft)?;

    let zombie = NamespacedKey::minecraft("zombie")?;
    let spawned = rig.spawn_with_data("minecraft:zombie", BlockPos::new(5, 64, 0), Vec::new())?;
    let mut creature = CreatureSpawnEvent {
        entity_id: spawned,
        entity_type: zombie.clone(),
        location: Location::at(world.clone(), 5.5, 64.0, 0.5),
        spawn_reason: SpawnReason::Natural,
        cancelled: false,
    };
    dispatch_event(&mut rig.host, &mut creature)?;

    let painting =
        rig.spawn_with_data("minecraft:painting", BlockPos::new(6, 64, 0), Vec::new())?;
    let mut place = HangingPlaceEvent::new(
        painting,
        Some(player),
        BlockPos::new(6, 64, 0),
        world.clone(),
    );
    dispatch_event(&mut rig.host, &mut place)?;

    let broken_painting =
        rig.spawn_with_data("minecraft:painting", BlockPos::new(7, 64, 0), Vec::new())?;
    let mut hanging_break = HangingBreakEvent::new(
        broken_painting,
        Location::at(world.clone(), 7.5, 64.0, 0.5),
        HangingBreakCause::Default,
        None,
    );
    dispatch_event(&mut rig.host, &mut hanging_break)?;

    let arrow = rig.spawn_with_data("minecraft:arrow", BlockPos::new(9, 64, 0), Vec::new())?;
    let mut launch = ProjectileLaunchEvent {
        entity_id: arrow,
        shooter: None,
        velocity: Vec3::new(0.0, 0.5, 1.0),
        cancelled: false,
    };
    dispatch_event(&mut rig.host, &mut launch)?;

    let item_entity =
        rig.spawn_with_data("minecraft:item", BlockPos::new(10, 64, 0), Vec::new())?;
    let mut pickup = EntityPickupItemEvent {
        entity_id: EntityId::new(999_999),
        item_entity_id: item_entity,
        item: ItemStack::new(diamond.clone(), 1)?,
        remaining: 0,
        cancelled: false,
    };
    dispatch_event(&mut rig.host, &mut pickup)?;

    // A player-shaped entity on Steve's block lets the food listener resolve Steve by position.
    let player_entity =
        rig.spawn_with_data("minecraft:player", BlockPos::new(8, 64, 8), Vec::new())?;
    let mut food = FoodLevelChangeEvent {
        entity_id: player_entity,
        food_level: 20,
        item: Some(ItemStack::new(MaterialId::parse("minecraft:bread")?, 1)?),
        cancelled: false,
    };
    dispatch_event(&mut rig.host, &mut food)?;

    let mut interact = PlayerInteractEntityEvent {
        player,
        entity: spawned,
        hand: EquipmentSlot::Hand,
        cancelled: false,
    };
    dispatch_event(&mut rig.host, &mut interact)?;

    rig.flush();

    let world_name = world.to_string();
    let blocks = rig
        .service
        .blocks(&world_name, Filter::default(), Order::NewestFirst, 100, 0)
        .expect("read block rows");
    let block = |pos: BlockPos, action: Action| {
        blocks
            .iter()
            .find(|row| row.pos == Position::new(pos.x, pos.y, pos.z) && row.action == action)
    };

    let empty_row = block(BlockPos::new(0, 65, 0), Action::BlockBucketEmpty)
        .expect("bucket empty row at the face target");
    assert_eq!(empty_row.new_mat.as_deref(), Some("minecraft:water"));
    assert!(block(BlockPos::new(1, 64, 0), Action::BlockBucketFill).is_some());
    let portal_row = block(BlockPos::new(2, 64, 0), Action::BlockPlace).expect("portal row");
    assert_eq!(
        portal_row.new_mat.as_deref(),
        Some("minecraft:nether_portal")
    );
    assert!(block(BlockPos::new(6, 64, 0), Action::BlockPlace).is_some());
    let broken = block(BlockPos::new(7, 64, 0), Action::BlockBreak).expect("hanging break row");
    assert_eq!(broken.old_mat.as_deref(), Some("minecraft:painting"));
    let click = block(BlockPos::new(5, 64, 0), Action::Click).expect("entity click row");
    assert_eq!(click.new_mat.as_deref(), Some("minecraft:zombie"));

    let containers = rig
        .service
        .containers(&world_name, Filter::default(), 100, 0)
        .expect("read container rows");
    assert!(containers.iter().any(|row| {
        row.action == Action::ContainerRemove
            && row.material == "minecraft:iron_sword"
            && row.amount == -1
    }));

    let entities = rig
        .service
        .entities(&world_name, Filter::default(), 100, 0)
        .expect("read entity rows");
    assert!(
        entities.iter().any(|row| {
            row.action == Action::EntitySpawn && row.entity_type == "minecraft:zombie"
        })
    );
    assert!(
        entities.iter().any(|row| {
            row.action == Action::EntitySpawn && row.entity_type == "minecraft:arrow"
        })
    );

    let items = rig
        .service
        .items(&world_name, Filter::default(), Order::NewestFirst, 100, 0)
        .expect("read item rows");
    assert!(
        items
            .iter()
            .any(|row| row.material == "minecraft:diamond" && row.amount == -2)
    );
    assert!(
        items
            .iter()
            .any(|row| row.material == "minecraft:diamond" && row.amount == 1)
    );
    assert!(
        items.iter().any(|row| row.material == "minecraft:bread"
            && row.amount == -1
            && row.user == "Steve")
    );

    let messages = rig
        .service
        .messages(&world_name, Filter::default(), Order::NewestFirst, 100, 0)
        .expect("read message rows");
    assert!(
        messages
            .iter()
            .any(|row| row.action == Action::Command && row.message == "/home")
    );

    rig.teardown()
}

#[test]
fn new_listener_toggles_silence_their_families() -> SdkResult<()> {
    let mut rig = Rig::new("new-listener-toggles")?;
    let world = rig.world.clone();
    let player = rig.player;
    {
        let handle = rig.service.config_handle();
        let mut config = handle.write().expect("config lock");
        config.logging.buckets = false;
        config.logging.item_drops = false;
    }

    let water_bucket = ItemStack::new(MaterialId::parse("minecraft:water_bucket")?, 1)?;
    let mut empty = PlayerBucketEmptyEvent {
        player,
        world: world.clone(),
        block: BlockPos::new(0, 64, 0),
        block_face: BlockFace::Up,
        bucket: water_bucket,
        item_stack: None,
        hand: EquipmentSlot::Hand,
        cancelled: false,
    };
    dispatch_event(&mut rig.host, &mut empty)?;
    let mut drop = PlayerDropItemEvent {
        player,
        item: ItemStack::new(MaterialId::parse("minecraft:diamond")?, 2)?,
        cancelled: false,
    };
    dispatch_event(&mut rig.host, &mut drop)?;
    // Campfires are gated by item-transactions, not item-drops.
    let mut campfire = CampfireStartEvent {
        pos: BlockPos::new(2, 64, 0),
        world: world.clone(),
        source: ItemStack::new(MaterialId::parse("minecraft:oak_log")?, 1)?,
        player: Some(player),
        cancelled: false,
    };
    dispatch_event(&mut rig.host, &mut campfire)?;
    rig.flush();

    let blocks = rig
        .service
        .block_at(world.as_ref(), Position::new(0, 65, 0), 10, 0)
        .expect("read block rows");
    assert!(blocks.is_empty(), "bucket toggle did not silence the row");
    let items = rig
        .service
        .items(world.as_ref(), Filter::default(), Order::NewestFirst, 10, 0)
        .expect("read item rows");
    assert!(
        items.iter().all(|row| row.material != "minecraft:diamond"),
        "item-drop toggle did not silence the row"
    );
    assert!(
        items
            .iter()
            .any(|row| row.material == "minecraft:oak_log" && row.amount == -1),
        "item-drops also silenced the campfire row"
    );

    rig.teardown()
}

#[test]
fn non_op_helper_needs_explicit_nodes_for_each_subcommand() -> SdkResult<()> {
    let mut rig = Rig::new("permissions")?;
    rig.set_op(false);
    rig.allow(&["coreprotect.inspect", "coreprotect.lookup"]);

    let messages = rig.run_ok("/co l");
    assert!(
        messages.iter().any(|line| line.contains("No rows matched")),
        "{messages:?}"
    );

    let (result, messages) = rig.dispatch("/co i")?;
    assert!(result.is_ok(), "{result:?} {messages:?}");
    assert!(rig.service.inspector_enabled("Steve"));
    assert!(
        messages
            .iter()
            .any(|line| line.contains("Inspector enabled")),
        "{messages:?}"
    );

    let (result, messages) = rig.dispatch("/co rb")?;
    assert!(
        matches!(result, CommandResult::Denied(_)),
        "non-op rollback was allowed: {result:?} {messages:?}"
    );
    let (result, messages) = rig.dispatch("/co purge t:1s")?;
    assert!(
        matches!(result, CommandResult::Denied(_)),
        "non-op purge was allowed: {result:?} {messages:?}"
    );

    rig.teardown()
}

#[test]
fn blacklist_loaded_on_enable_skips_logging() -> SdkResult<()> {
    let mut rig = Rig::with_blacklist("blacklist-enable", "Steve\n")?;
    let pos = BlockPos::new(12, 64, 12);
    rig.set_block(pos, stone_state());
    let mut place = place_event(&rig.world, pos, rig.player);
    dispatch_event(&mut rig.host, &mut place)?;
    rig.flush();

    let world = rig.world.to_string();
    let blocks = rig
        .service
        .blocks(&world, Filter::default(), Order::NewestFirst, 100, 0)
        .expect("read block rows");
    assert!(
        blocks.is_empty(),
        "blacklist.txt was not loaded during on_enable: {blocks:?}"
    );

    rig.teardown()
}

#[test]
fn purge_optimize_compacts_the_database() -> SdkResult<()> {
    let mut rig = Rig::new("purge-optimize")?;
    let database = rig.service.database().to_path_buf();
    assert!(database.is_file(), "database missing before purge");

    let messages = rig.run_ok("/co purge t:1s #optimize");
    assert!(
        messages.iter().any(|line| line.contains("compacted")),
        "{messages:?}"
    );
    assert!(database.is_file(), "optimize removed the database");

    rig.teardown()
}

#[test]
fn rollback_applies_every_row_past_the_thousand_row_page() -> SdkResult<()> {
    let mut rig = Rig::new("bulk-rollback")?;
    let mut positions = Vec::new();
    'fill: for y in 60..=63 {
        for x in 0..=18 {
            for z in 0..=18 {
                positions.push(BlockPos::new(x, y, z));
                if positions.len() == 1_050 {
                    break 'fill;
                }
            }
        }
    }
    assert_eq!(positions.len(), 1_050);

    let world = rig.world.to_string();
    for pos in &positions {
        rig.set_block(*pos, stone_state());
        let mut record = BlockRecord::new(
            "Steve",
            world.clone(),
            Position::new(pos.x, pos.y, pos.z),
            Action::BlockPlace,
        );
        record.old_mat = Some("minecraft:air".to_owned());
        record.new_mat = Some("minecraft:stone".to_owned());
        rig.service.log(LogEvent::Block(record));
    }
    rig.flush();

    let messages = rig.run_ok("/co rollback r:#global");
    assert!(
        messages.iter().any(|line| line.contains("1050 row(s)")),
        "rollback stopped at the page cap: {messages:?}"
    );
    for pos in positions.iter().step_by(137) {
        assert_eq!(
            rig.block(*pos).material,
            MaterialId::AIR,
            "row at {pos:?} was not rolled back"
        );
    }

    rig.teardown()
}

#[test]
fn rollback_query_errors_are_reported_instead_of_partially_rolled_back() -> SdkResult<()> {
    let mut rig = Rig::new("rollback-error")?;
    let pos = BlockPos::new(60, 64, 60);
    rig.set_block(pos, stone_state());
    let mut place = place_event(&rig.world, pos, rig.player);
    dispatch_event(&mut rig.host, &mut place)?;
    rig.flush();

    // Break one table behind the engine's back: the blocks query still works, the container
    // query fails, and the command must refuse the whole rollback.
    let database = rig.service.database().to_path_buf();
    let connection = rusqlite::Connection::open(&database).expect("open database");
    connection
        .execute_batch("DROP TABLE container_logs")
        .expect("drop container_logs");
    drop(connection);

    let (result, messages) = rig.dispatch("/co rollback").expect("dispatch command");
    assert!(
        matches!(result, CommandResult::Error(_)),
        "rollback succeeded on a broken database: {result:?} {messages:?}"
    );
    assert_eq!(
        rig.block(pos).material,
        stone(),
        "partial rollback wrote the world"
    );

    rig.teardown()
}

fn push_utf(out: &mut Vec<u8>, value: &str) {
    let len = u16::try_from(value.len()).unwrap_or(u16::MAX);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(&value.as_bytes()[..usize::from(len)]);
}

#[test]
fn listener_parity_55_families_log_their_rows() -> SdkResult<()> {
    let mut rig = Rig::new("listener-parity-55")?;
    let world = rig.world.clone();
    let player = rig.player;

    let wheat = BlockState::new(MaterialId::parse("minecraft:wheat")?);
    let mut fertilize = BlockFertilizeEvent {
        pos: BlockPos::new(10, 63, 10),
        world: world.clone(),
        block: wheat.clone(),
        player: Some(player),
        item: Some(ItemStack::new(
            MaterialId::parse("minecraft:bone_meal")?,
            1,
        )?),
        blocks: vec![(BlockPos::new(10, 64, 10), wheat)],
        cancelled: false,
    };
    dispatch_event(&mut rig.host, &mut fertilize)?;

    let mut form = BlockFormEvent {
        pos: BlockPos::new(11, 64, 10),
        world: world.clone(),
        old_state: BlockState::new(MaterialId::parse("minecraft:lava")?),
        new_state: BlockState::new(MaterialId::parse("minecraft:cobblestone")?),
        cancelled: false,
    };
    let mut level = ParityLevel(world.clone());
    dispatch_level_event(rig.host.event_bus(), &mut level, &mut form)?;

    let mut campfire = CampfireStartEvent {
        pos: BlockPos::new(12, 64, 10),
        world: world.clone(),
        source: ItemStack::new(MaterialId::parse("minecraft:oak_log")?, 1)?,
        player: Some(player),
        cancelled: false,
    };
    dispatch_event(&mut rig.host, &mut campfire)?;

    let hopper_pos = BlockPos::new(20, 64, 10);
    let chest_pos = BlockPos::new(20, 64, 11);
    let hopper_holder = Some(InventoryHolder::Block {
        world: world.clone(),
        pos: hopper_pos,
    });
    let chest_holder = Some(InventoryHolder::Block {
        world: world.clone(),
        pos: chest_pos,
    });
    let moved = ItemStack::new(MaterialId::parse("minecraft:iron_ingot")?, 3)?;

    let mut push = InventoryMoveItemEvent {
        world: world.clone(),
        source_kind: InventoryKind::Hopper,
        destination_kind: InventoryKind::Chest(3),
        item: moved.clone(),
        source_holder: hopper_holder.clone(),
        destination_holder: chest_holder.clone(),
        source_slot: Some(0),
        destination_slot: Some(2),
        cancelled: false,
    };
    dispatch_event(&mut rig.host, &mut push)?;

    let mut pull = InventoryMoveItemEvent {
        world: world.clone(),
        source_kind: InventoryKind::Chest(3),
        destination_kind: InventoryKind::Hopper,
        item: moved.clone(),
        source_holder: chest_holder,
        destination_holder: hopper_holder.clone(),
        source_slot: Some(2),
        destination_slot: Some(0),
        cancelled: false,
    };
    dispatch_event(&mut rig.host, &mut pull)?;

    // A hopper->hopper move must be logged exactly once, not by both listeners.
    let next_hopper_pos = BlockPos::new(21, 64, 10);
    let next_hopper_holder = Some(InventoryHolder::Block {
        world: world.clone(),
        pos: next_hopper_pos,
    });
    let mut hopper_to_hopper = InventoryMoveItemEvent {
        world: world.clone(),
        source_kind: InventoryKind::Hopper,
        destination_kind: InventoryKind::Hopper,
        item: moved,
        source_holder: hopper_holder,
        destination_holder: next_hopper_holder,
        source_slot: Some(0),
        destination_slot: Some(0),
        cancelled: false,
    };
    dispatch_event(&mut rig.host, &mut hopper_to_hopper)?;

    let mut item_break = PlayerItemBreakEvent {
        player,
        item: ItemStack::new(MaterialId::parse("minecraft:diamond_pickaxe")?, 1)?,
    };
    dispatch_event_observe(&mut rig.host, &mut item_break)?;

    let mut arrow_pickup = PlayerPickupArrowEvent {
        player,
        arrow: EntityId::new(4242),
        item: ItemStack::new(MaterialId::parse("minecraft:arrow")?, 2)?,
        cancelled: false,
    };
    dispatch_event(&mut rig.host, &mut arrow_pickup)?;

    let lectern_pos = BlockPos::new(13, 64, 10);
    let mut lectern = PlayerTakeLecternBookEvent {
        player,
        world: world.clone(),
        pos: lectern_pos,
        book: ItemStack::new(MaterialId::parse("minecraft:writable_book")?, 1)?,
        cancelled: false,
    };
    dispatch_event(&mut rig.host, &mut lectern)?;

    let chunk = ChunkPos::new(3, -4);
    let mut populate = ChunkPopulateEvent::new(world.clone(), chunk);
    dispatch_level_event(rig.host.event_bus(), &mut level, &mut populate)?;

    let mut handshake_data = Vec::new();
    push_utf(&mut handshake_data, "1.0.0");
    push_utf(&mut handshake_data, "coreprotect");
    handshake_data.extend_from_slice(&1i32.to_be_bytes());
    let mut handshake = PluginMessageEvent {
        player,
        channel: channel::HANDSHAKE_CHANNEL.to_owned(),
        data: handshake_data,
    };
    dispatch_event_observe(&mut rig.host, &mut handshake)?;

    let mut wrong_version = PluginMessageEvent {
        player,
        channel: channel::HANDSHAKE_CHANNEL.to_owned(),
        data: vec![0, 1, b'x', 0, 0, 0, 2],
    };
    dispatch_event_observe(&mut rig.host, &mut wrong_version)?;

    rig.flush();

    let world_name = world.to_string();
    let blocks = rig
        .service
        .blocks(&world_name, Filter::default(), Order::NewestFirst, 100, 0)
        .expect("read block rows");
    let block = |pos: BlockPos, action: Action| {
        blocks
            .iter()
            .find(|row| row.pos == Position::new(pos.x, pos.y, pos.z) && row.action == action)
    };
    let grown = block(BlockPos::new(10, 64, 10), Action::BlockPlace).expect("fertilize row");
    assert_eq!(grown.new_mat.as_deref(), Some("minecraft:wheat"));
    assert_eq!(grown.user, "Steve");
    let formed = block(BlockPos::new(11, 64, 10), Action::BlockPlace).expect("form row");
    assert_eq!(formed.new_mat.as_deref(), Some("minecraft:cobblestone"));
    assert_eq!(formed.user, "#liquid");

    let containers = rig
        .service
        .containers(&world_name, Filter::default(), 100, 0)
        .expect("read container rows");
    let container = |pos: BlockPos, action: Action, amount: i64| {
        containers.iter().any(|row| {
            row.pos == Position::new(pos.x, pos.y, pos.z)
                && row.action == action
                && row.amount == amount
                && row.material == "minecraft:iron_ingot"
        })
    };
    assert!(container(hopper_pos, Action::ContainerRemove, -3));
    assert!(container(chest_pos, Action::ContainerAdd, 3));
    assert!(container(chest_pos, Action::ContainerRemove, -3));
    assert!(container(hopper_pos, Action::ContainerAdd, 3));
    let at = |pos: BlockPos, action: Action, amount: i64| {
        containers
            .iter()
            .filter(|row| {
                row.pos == Position::new(pos.x, pos.y, pos.z)
                    && row.action == action
                    && row.amount == amount
                    && row.material == "minecraft:iron_ingot"
            })
            .count()
    };
    assert_eq!(
        at(hopper_pos, Action::ContainerRemove, -3),
        2,
        "the push and the hopper->hopper source remove should each be logged once"
    );
    assert_eq!(
        at(next_hopper_pos, Action::ContainerAdd, 3),
        1,
        "a hopper->hopper move must not be double-logged"
    );
    assert!(containers.iter().any(|row| {
        row.pos == Position::new(lectern_pos.x, lectern_pos.y, lectern_pos.z)
            && row.action == Action::ContainerRemove
            && row.material == "minecraft:writable_book"
            && row.amount == -1
    }));

    let items = rig
        .service
        .items(&world_name, Filter::default(), Order::NewestFirst, 100, 0)
        .expect("read item rows");
    assert!(items.iter().any(|row| {
        row.material == "minecraft:oak_log" && row.amount == -1 && row.user == "Steve"
    }));
    assert!(items.iter().any(|row| {
        row.material == "minecraft:diamond_pickaxe" && row.amount == -1 && row.user == "Steve"
    }));
    assert!(items.iter().any(|row| {
        row.material == "minecraft:arrow" && row.amount == 2 && row.user == "Steve"
    }));

    let populated = rig.service.populated_chunks();
    let populated = populated.lock().expect("population lock");
    assert!(populated.is_populated(&world, chunk));
    assert!(populated.populated_at(&world, chunk).is_some());
    drop(populated);

    let channels = rig.service.plugin_channels();
    assert!(
        channels
            .lock()
            .map(|channels| channels.is_registered(player))
            .unwrap_or(false),
        "handshake did not register the client"
    );
    let sent = channel::send(
        &mut rig.host,
        &channels,
        player,
        &ChannelMessage::Info(InfoPayload {
            time_ago: 1,
            phrase: "a:login".to_owned(),
            user: "Steve".to_owned(),
            amount: 1,
            x: 0,
            y: 64,
            z: 0,
            world: "overworld".to_owned(),
        }),
    )?;
    assert!(sent, "registered client received no payload");
    assert!(
        rig.host
            .server()
            .plugin_messages()
            .iter()
            .any(|(_, channel_name, _)| channel_name == channel::DATA_CHANNEL)
    );

    let mut quit = PlayerQuitEvent {
        player,
        quit_message: None,
    };
    dispatch_event_observe(&mut rig.host, &mut quit)?;
    assert!(
        !channels
            .lock()
            .map(|channels| channels.is_registered(player))
            .unwrap_or(true),
        "quit left the channel registration behind"
    );

    rig.teardown()
}
