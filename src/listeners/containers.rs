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

use super::{actor_name, entity_snapshot, item_nbt, log, player_place, position, toggles};
use crate::config::CoreProtectConfig;
use crate::pipeline::LogPipeline;
use crate::types::{Action, ContainerRecord, LogEvent};

#[derive(Clone)]
struct OpenContainer {
    world: WorldId,
    pos: BlockPos,
    totals: BTreeMap<SlotKey, i64>,
}

#[derive(Default)]
pub(crate) struct OpenContainers {
    entries: std::collections::HashMap<PlayerId, OpenContainer>,
}

impl OpenContainers {
    fn take(&mut self, player: PlayerId) -> Option<OpenContainer> {
        self.entries.remove(&player)
    }
}

/// Flush a player's open-container snapshot, e.g. on quit before the close event arrives.
pub(crate) fn flush_player_containers(
    server: &mut dyn ServerContext,
    pipeline: &LogPipeline,
    player_uuid: PlayerId,
    open: &Mutex<OpenContainers>,
) {
    let session = open.lock().ok().and_then(|mut open| open.take(player_uuid));
    let Some(session) = session else {
        return;
    };
    let after = snapshot(server, &session.world, session.pos);
    let user = actor_name(server, Some(player_uuid), None, "#unknown");
    log_diff(
        server,
        pipeline,
        &user,
        &session.world,
        session.pos,
        &session.totals,
        &after,
    );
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
            flush_player_containers(server, &pipeline, event.player, &open);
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
                let user = actor_name(server, Some(event.player), None, "#unknown");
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
                let user = actor_name(server, Some(event.player), None, "#unknown");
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
                let user = actor_name(server, Some(event.player), None, "#unknown");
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
                let user = actor_name(server, None, None, "#hopper");
                log_hopper_move(
                    server,
                    &pipeline,
                    &user,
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
                let user = actor_name(server, None, None, "#hopper");
                log_hopper_move(
                    server,
                    &pipeline,
                    &user,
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

/// One slot's stack identity: material plus metadata, so distinct stacks never merge.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct SlotKey {
    slot: usize,
    material: String,
    nbt: Option<String>,
}

fn snapshot(
    server: &mut dyn ServerContext,
    world: &WorldId,
    pos: BlockPos,
) -> BTreeMap<SlotKey, i64> {
    let mut totals: BTreeMap<SlotKey, i64> = BTreeMap::new();
    server.with_container_world(world, &mut |view| {
        view.with_container(pos, &mut |inventory| {
            for slot in 0..inventory.size() {
                if let Ok(Some(item)) = inventory.get(slot)
                    && item.amount > 0
                {
                    let key = SlotKey {
                        slot,
                        material: item.material.to_string(),
                        nbt: item_nbt(item),
                    };
                    totals.insert(key, i64::from(item.amount));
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
    before: &BTreeMap<SlotKey, i64>,
    after: &BTreeMap<SlotKey, i64>,
) {
    let keys: BTreeSet<&SlotKey> = before.keys().chain(after.keys()).collect();
    for key in keys {
        let previous = before.get(key).copied().unwrap_or(0);
        let current = after.get(key).copied().unwrap_or(0);
        let delta = current - previous;
        if delta == 0 {
            continue;
        }
        let action = if delta > 0 {
            Action::ContainerAdd
        } else {
            Action::ContainerRemove
        };
        let mut record = ContainerRecord::new(
            user,
            world.key().to_owned(),
            position(pos),
            action,
            key.material.clone(),
            delta,
        );
        record.item_nbt = key.nbt.clone();
        record.slot = u16::try_from(key.slot).ok();
        log(server, pipeline, LogEvent::Container(record));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn taking_a_quitting_player_drops_the_snapshot() {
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
        assert!(open.take(player).is_some());
        assert!(open.entries.is_empty());
        assert!(
            open.take(player).is_none(),
            "a second quit finds nothing to drop"
        );
    }
}
