//! Container listeners: the click log, plus the open/close diff against a container snapshot.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, RwLock};

use sunrise_plugin_sdk::events::inventory::{
    CraftItemEvent, InventoryClickEvent, InventoryCloseEvent, InventoryMoveItemEvent,
    InventoryOpenEvent,
};
use sunrise_plugin_sdk::events::player::PlayerArmorStandManipulateEvent;
use sunrise_plugin_sdk::inventory::InventoryAction;
use sunrise_plugin_sdk::prelude::*;

use super::{entity_snapshot, item_nbt, log, player_name, player_place, position, toggles};
use crate::config::CoreProtectConfig;
use crate::pipeline::LogPipeline;
use crate::types::{Action, ContainerRecord, LogEvent};

#[derive(Clone)]
struct OpenContainer {
    world: WorldId,
    pos: BlockPos,
    totals: BTreeMap<String, SnapshotStack>,
}

#[derive(Default)]
pub(crate) struct OpenContainers {
    entries: std::collections::HashMap<PlayerId, OpenContainer>,
}

impl OpenContainers {
    /// Drop a player's snapshot, e.g. when they quit before closing the container.
    pub(crate) fn forget(&mut self, player: PlayerId) -> bool {
        self.entries.remove(&player).is_some()
    }
}

pub(crate) fn register(
    ctx: &mut PluginContext<'_>,
    pipeline: Arc<LogPipeline>,
    config: Arc<RwLock<CoreProtectConfig>>,
    open: Arc<Mutex<OpenContainers>>,
) {
    {
        let open = Arc::clone(&open);
        let config = Arc::clone(&config);
        ctx.subscribe::<InventoryOpenEvent>(EventPriority::Monitor, move |event, server| {
            if !toggles(&config).container_transactions {
                return;
            }
            let Some(InventoryHolder::Block { world, pos }) = event.holder.clone() else {
                return;
            };
            let totals = snapshot(server, &world, pos);
            if let Ok(mut open) = open.lock() {
                open.entries
                    .insert(event.player, OpenContainer { world, pos, totals });
            }
        });
    }

    {
        let open = Arc::clone(&open);
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe::<InventoryCloseEvent>(EventPriority::Monitor, move |event, server| {
            if !toggles(&config).container_transactions {
                return;
            }
            let session = open
                .lock()
                .ok()
                .and_then(|mut open| open.entries.remove(&event.player));
            let Some(session) = session else {
                return;
            };
            let after = snapshot(server, &session.world, session.pos);
            let user = player_name(server, event.player);
            log_diff(
                server,
                &pipeline,
                &user,
                &session.world,
                session.pos,
                &session.totals,
                &after,
            );
        });
    }

    {
        let open = Arc::clone(&open);
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<InventoryClickEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).container_transactions {
                    return;
                }
                let Some(InventoryHolder::Block { world, pos }) = event.holder.clone() else {
                    return;
                };
                let tracked = open
                    .lock()
                    .map(|open| open.entries.contains_key(&event.player))
                    .unwrap_or(false);
                if tracked {
                    return;
                }
                let from_top = matches!(event.clicked_section, Some(InventorySection::Top));
                let (action, item) = match event.action {
                    InventoryAction::PickupAll
                    | InventoryAction::PickupSome
                    | InventoryAction::PickupHalf
                    | InventoryAction::PickupOne
                    | InventoryAction::DropAllSlot
                    | InventoryAction::DropOneSlot => {
                        (Action::ContainerRemove, event.current_item.as_ref())
                    }
                    InventoryAction::PlaceAll
                    | InventoryAction::PlaceSome
                    | InventoryAction::PlaceOne
                    | InventoryAction::SwapWithCursor => (
                        Action::ContainerAdd,
                        event.cursor.as_ref().or(event.current_item.as_ref()),
                    ),
                    InventoryAction::MoveToOtherInventory | InventoryAction::HotbarSwap => {
                        if from_top {
                            (Action::ContainerRemove, event.current_item.as_ref())
                        } else {
                            (Action::ContainerAdd, event.current_item.as_ref())
                        }
                    }
                    _ => return,
                };
                let Some(item) = item.filter(|item| item.amount > 0) else {
                    return;
                };
                let user = player_name(server, event.player);
                let amount = i64::from(item.amount);
                let amount = if action == Action::ContainerRemove {
                    -amount
                } else {
                    amount
                };
                let mut record = ContainerRecord::new(
                    user,
                    world.key().to_owned(),
                    position(pos),
                    action,
                    item.material.to_string(),
                    amount,
                );
                record.item_nbt = item_nbt(item);
                log(server, &pipeline, LogEvent::Container(record));
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<CraftItemEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).item_transactions {
                    return;
                }
                let Some(result) = event.result.as_ref() else {
                    return;
                };
                let user = player_name(server, event.player);
                let (world, pos) = player_place(server, event.player);
                let mut record = ContainerRecord::new(
                    user,
                    world,
                    pos,
                    Action::ContainerRemove,
                    result.material.to_string(),
                    -i64::from(result.amount),
                );
                record.item_nbt = item_nbt(result);
                log(server, &pipeline, LogEvent::Container(record));
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<PlayerArmorStandManipulateEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).container_transactions {
                    return;
                }
                let Some((world, _, pos, _)) = entity_snapshot(server, event.armor_stand) else {
                    return;
                };
                let user = player_name(server, event.player);
                if let Some(item) = event.player_item.as_ref().filter(|item| item.amount > 0) {
                    let mut record = ContainerRecord::new(
                        user.clone(),
                        world.key().to_owned(),
                        pos,
                        Action::ContainerAdd,
                        item.material.to_string(),
                        i64::from(item.amount),
                    );
                    record.item_nbt = item_nbt(item);
                    log(server, &pipeline, LogEvent::Container(record));
                }
                if let Some(item) = event
                    .armor_stand_item
                    .as_ref()
                    .filter(|item| item.amount > 0)
                {
                    let mut record = ContainerRecord::new(
                        user,
                        world.key().to_owned(),
                        pos,
                        Action::ContainerRemove,
                        item.material.to_string(),
                        -i64::from(item.amount),
                    );
                    record.item_nbt = item_nbt(item);
                    log(server, &pipeline, LogEvent::Container(record));
                }
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<InventoryMoveItemEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).hopper_transactions {
                    return;
                }
                // A source hopper covers chest->hopper pulls and hopper->hopper moves. The push
                // listener skips a hopper source so a hopper->hopper event is logged once here.
                if !matches!(event.source_kind, InventoryKind::Hopper) {
                    return;
                }
                log_hopper_move(
                    server,
                    &pipeline,
                    "#hopper",
                    &event.source_holder,
                    &event.destination_holder,
                    &event.item,
                );
            },
        );
    }

    {
        let pipeline = Arc::clone(&pipeline);
        let config = Arc::clone(&config);
        ctx.subscribe_cancellable::<InventoryMoveItemEvent>(
            EventPriority::Monitor,
            true,
            move |event, server| {
                if !toggles(&config).hopper_transactions {
                    return;
                }
                if !matches!(event.destination_kind, InventoryKind::Hopper)
                    || matches!(event.source_kind, InventoryKind::Hopper)
                {
                    return;
                }
                log_hopper_move(
                    server,
                    &pipeline,
                    "#hopper",
                    &event.source_holder,
                    &event.destination_holder,
                    &event.item,
                );
            },
        );
    }
}

/// Logs the two sides of a hopper move: the removal at the source block and the addition at the
/// destination block. Entity and custom holders have no locateable position and are skipped.
fn log_hopper_move(
    server: &mut dyn ServerContext,
    pipeline: &LogPipeline,
    user: &str,
    source: &Option<InventoryHolder>,
    destination: &Option<InventoryHolder>,
    item: &ItemStack,
) {
    if let Some(InventoryHolder::Block { world, pos }) = source {
        let mut record = ContainerRecord::new(
            user,
            world.key().to_owned(),
            position(*pos),
            Action::ContainerRemove,
            item.material.to_string(),
            -i64::from(item.amount),
        );
        record.item_nbt = item_nbt(item);
        log(server, pipeline, LogEvent::Container(record));
    }
    if let Some(InventoryHolder::Block { world, pos }) = destination {
        let mut record = ContainerRecord::new(
            user,
            world.key().to_owned(),
            position(*pos),
            Action::ContainerAdd,
            item.material.to_string(),
            i64::from(item.amount),
        );
        record.item_nbt = item_nbt(item);
        log(server, pipeline, LogEvent::Container(record));
    }
}

/// One material's running total and the item metadata of its most recent stack, so a diff can
/// carry `item_nbt` when the snapshot is the side that still has the item.
#[derive(Clone, Default)]
struct SnapshotStack {
    count: i64,
    nbt: Option<String>,
}

fn snapshot(
    server: &mut dyn ServerContext,
    world: &WorldId,
    pos: BlockPos,
) -> BTreeMap<String, SnapshotStack> {
    let mut totals: BTreeMap<String, SnapshotStack> = BTreeMap::new();
    server.with_container_world(world, &mut |view| {
        view.with_container(pos, &mut |inventory| {
            for slot in 0..inventory.size() {
                if let Ok(Some(item)) = inventory.get(slot) {
                    let entry = totals.entry(item.material.to_string()).or_default();
                    entry.count += i64::from(item.amount);
                    if let Some(nbt) = item_nbt(item) {
                        entry.nbt = Some(nbt);
                    }
                }
            }
        });
    });
    totals
}

fn log_diff(
    server: &dyn ServerContext,
    pipeline: &LogPipeline,
    user: &str,
    world: &WorldId,
    pos: BlockPos,
    before: &BTreeMap<String, SnapshotStack>,
    after: &BTreeMap<String, SnapshotStack>,
) {
    let materials: BTreeSet<&String> = before.keys().chain(after.keys()).collect();
    for material in materials {
        let previous = before.get(material).map(|stack| stack.count).unwrap_or(0);
        let current = after.get(material).map(|stack| stack.count).unwrap_or(0);
        let delta = current - previous;
        if delta == 0 {
            continue;
        }
        let action = if delta > 0 {
            Action::ContainerAdd
        } else {
            Action::ContainerRemove
        };
        let side = if delta > 0 { after } else { before };
        let mut record = ContainerRecord::new(
            user,
            world.key().to_owned(),
            position(pos),
            action,
            material.clone(),
            delta,
        );
        record.item_nbt = side.get(material).and_then(|stack| stack.nbt.clone());
        log(server, pipeline, LogEvent::Container(record));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn forgetting_a_quitting_player_drops_the_snapshot() {
        let player = PlayerId::new(7);
        let mut open = OpenContainers::default();
        open.entries.insert(
            player,
            OpenContainer {
                world: WorldId::new("minecraft:overworld").unwrap(),
                pos: BlockPos::new(0, 64, 0),
                totals: BTreeMap::new(),
            },
        );
        assert!(open.forget(player));
        assert!(open.entries.is_empty());
        assert!(!open.forget(player), "a second quit finds nothing to drop");
    }
}
