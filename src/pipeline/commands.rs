//! The worker's command vocabulary and the dispatcher that runs it against the store.

use std::sync::mpsc::SyncSender;

use super::super::query::{Filter, Order};
use super::super::store::{
    BlockRow, ContainerRow, EntityRow, ItemRow, MessageRow, RollbackInfo, RollbackRows,
    RollbackState, SessionRow, SqliteStore, UsernameRow,
};
use super::super::types::{LogEvent, Position, RecordId, Table};
use super::StoreResult;

pub(super) enum Command {
    Insert(LogEvent),
    Flush(SyncSender<StoreResult<()>>),
    BlockAt {
        world: String,
        pos: Position,
        limit: u32,
        offset: u32,
        reply: SyncSender<StoreResult<Vec<BlockRow>>>,
    },
    Blocks {
        world: String,
        filter: Filter,
        order: Order,
        limit: u32,
        offset: u32,
        reply: SyncSender<StoreResult<Vec<BlockRow>>>,
    },
    Count {
        world: String,
        filter: Filter,
        reply: SyncSender<StoreResult<i64>>,
    },
    Summary {
        world: String,
        filter: Filter,
        reply: SyncSender<StoreResult<Vec<(String, i64)>>>,
    },
    ContainersAt {
        world: String,
        pos: Position,
        limit: u32,
        offset: u32,
        reply: SyncSender<StoreResult<Vec<ContainerRow>>>,
    },
    EntitiesAt {
        world: String,
        pos: Position,
        limit: u32,
        offset: u32,
        reply: SyncSender<StoreResult<Vec<EntityRow>>>,
    },
    MessagesAt {
        world: String,
        pos: Position,
        limit: u32,
        offset: u32,
        reply: SyncSender<StoreResult<Vec<MessageRow>>>,
    },
    ItemsAt {
        world: String,
        pos: Position,
        limit: u32,
        offset: u32,
        reply: SyncSender<StoreResult<Vec<ItemRow>>>,
    },
    Messages {
        world: String,
        filter: Filter,
        order: Order,
        limit: u32,
        offset: u32,
        reply: SyncSender<StoreResult<Vec<MessageRow>>>,
    },
    Items {
        world: String,
        filter: Filter,
        order: Order,
        limit: u32,
        offset: u32,
        reply: SyncSender<StoreResult<Vec<ItemRow>>>,
    },
    Containers {
        world: String,
        filter: Filter,
        limit: u32,
        offset: u32,
        reply: SyncSender<StoreResult<Vec<ContainerRow>>>,
    },
    Entities {
        world: String,
        filter: Filter,
        limit: u32,
        offset: u32,
        reply: SyncSender<StoreResult<Vec<EntityRow>>>,
    },
    Sessions {
        filter: Filter,
        order: Order,
        limit: u32,
        offset: u32,
        reply: SyncSender<StoreResult<Vec<SessionRow>>>,
    },
    Usernames {
        filter: Filter,
        order: Order,
        limit: u32,
        offset: u32,
        reply: SyncSender<StoreResult<Vec<UsernameRow>>>,
    },
    SetRollbackState {
        ids: Vec<RecordId>,
        state: RollbackState,
        reply: SyncSender<StoreResult<usize>>,
    },
    BeginRollback {
        user: String,
        direction: String,
        reply: SyncSender<StoreResult<RecordId>>,
    },
    ApplyRollback {
        rollback_id: RecordId,
        table: Table,
        ids: Vec<RecordId>,
        state: RollbackState,
        reply: SyncSender<StoreResult<usize>>,
    },
    RollbackRows {
        rollback_id: RecordId,
        reply: SyncSender<StoreResult<RollbackRows>>,
    },
    FinishUndo {
        rollback_id: RecordId,
        reply: SyncSender<StoreResult<usize>>,
    },
    LastRollback {
        reply: SyncSender<StoreResult<Option<RollbackInfo>>>,
    },
    Purge {
        before: i64,
        reply: SyncSender<StoreResult<usize>>,
    },
    Optimize {
        reply: SyncSender<StoreResult<()>>,
    },
    Shutdown(SyncSender<StoreResult<()>>),
}

pub(super) fn handle(command: Command, store: &mut SqliteStore) -> bool {
    match command {
        Command::Flush(reply) => {
            let _ = reply.send(Ok(()));
            true
        }
        Command::BlockAt {
            world,
            pos,
            limit,
            offset,
            reply,
        } => {
            let _ = reply.send(store.block_at(&world, pos, limit, offset));
            true
        }
        Command::Blocks {
            world,
            filter,
            order,
            limit,
            offset,
            reply,
        } => {
            let _ = reply.send(store.query_blocks(&world, &filter, order, limit, offset));
            true
        }
        Command::Count {
            world,
            filter,
            reply,
        } => {
            let _ = reply.send(store.count_blocks(&world, &filter));
            true
        }
        Command::Summary {
            world,
            filter,
            reply,
        } => {
            let _ = reply.send(store.summarize_blocks(&world, &filter));
            true
        }
        Command::ContainersAt {
            world,
            pos,
            limit,
            offset,
            reply,
        } => {
            let _ = reply.send(store.containers_at(&world, pos, limit, offset));
            true
        }
        Command::EntitiesAt {
            world,
            pos,
            limit,
            offset,
            reply,
        } => {
            let _ = reply.send(store.entities_at(&world, pos, limit, offset));
            true
        }
        Command::MessagesAt {
            world,
            pos,
            limit,
            offset,
            reply,
        } => {
            let _ = reply.send(store.messages_at(&world, pos, limit, offset));
            true
        }
        Command::ItemsAt {
            world,
            pos,
            limit,
            offset,
            reply,
        } => {
            let _ = reply.send(store.items_at(&world, pos, limit, offset));
            true
        }
        Command::Messages {
            world,
            filter,
            order,
            limit,
            offset,
            reply,
        } => {
            let _ = reply.send(store.query_messages(&world, &filter, order, limit, offset));
            true
        }
        Command::Items {
            world,
            filter,
            order,
            limit,
            offset,
            reply,
        } => {
            let _ = reply.send(store.query_items(&world, &filter, order, limit, offset));
            true
        }
        Command::Containers {
            world,
            filter,
            limit,
            offset,
            reply,
        } => {
            let _ = reply.send(store.query_containers(&filter, &world, offset, limit));
            true
        }
        Command::Entities {
            world,
            filter,
            limit,
            offset,
            reply,
        } => {
            let _ = reply.send(store.query_entities(&filter, &world, offset, limit));
            true
        }
        Command::Sessions {
            filter,
            order,
            limit,
            offset,
            reply,
        } => {
            let _ = reply.send(store.query_sessions(&filter, order, limit, offset));
            true
        }
        Command::Usernames {
            filter,
            order,
            limit,
            offset,
            reply,
        } => {
            let _ = reply.send(store.query_usernames(&filter, order, limit, offset));
            true
        }
        Command::SetRollbackState { ids, state, reply } => {
            let _ = reply.send(store.set_rollback_state(&ids, state));
            true
        }
        Command::BeginRollback {
            user,
            direction,
            reply,
        } => {
            let _ = reply.send(store.begin_rollback(&user, &direction));
            true
        }
        Command::ApplyRollback {
            rollback_id,
            table,
            ids,
            state,
            reply,
        } => {
            let _ = reply.send(store.apply_rollback_state(rollback_id, table, &ids, state));
            true
        }
        Command::RollbackRows { rollback_id, reply } => {
            let _ = reply.send(store.rollback_rows(rollback_id));
            true
        }
        Command::FinishUndo { rollback_id, reply } => {
            let _ = reply.send(store.finish_undo(rollback_id));
            true
        }
        Command::LastRollback { reply } => {
            let _ = reply.send(store.last_rollback());
            true
        }
        Command::Purge { before, reply } => {
            let _ = reply.send(store.purge_before(before));
            true
        }
        Command::Optimize { reply } => {
            let _ = reply.send(store.optimize());
            true
        }
        Command::Shutdown(reply) => {
            let _ = reply.send(Ok(()));
            false
        }
        Command::Insert(_) => true,
    }
}
