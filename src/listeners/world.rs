//! World listeners: chunk population timestamps.
//!
//! CoreProtect's `ChunkPopulateListener` writes no rows. It remembers when a chunk finished
//! generating so unknown-block logging does not attribute terrain that existed before the server
//! started. This crate keeps the same in-memory map; nothing is persisted.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use sunrise_plugin_sdk::events::world::ChunkPopulateEvent;
use sunrise_plugin_sdk::prelude::*;
use sunrise_plugin_sdk::spatial::ChunkPos;

use crate::types::Timestamp;

/// When each populated chunk was first seen, keyed by world and chunk.
#[derive(Default)]
pub struct PopulatedChunks {
    chunks: HashMap<(WorldId, ChunkPos), Timestamp>,
}

impl PopulatedChunks {
    /// Records `world`/`chunk` at `now`, returning `true` the first time it is seen.
    pub fn record(&mut self, world: WorldId, chunk: ChunkPos, now: Timestamp) -> bool {
        let key = (world, chunk);
        if self.chunks.contains_key(&key) {
            return false;
        }
        self.chunks.insert(key, now);
        true
    }

    /// Whether this world's chunk has been marked populated.
    pub fn is_populated(&self, world: &WorldId, chunk: ChunkPos) -> bool {
        self.chunks.contains_key(&(world.clone(), chunk))
    }

    /// The population timestamp for one chunk.
    pub fn populated_at(&self, world: &WorldId, chunk: ChunkPos) -> Option<Timestamp> {
        self.chunks.get(&(world.clone(), chunk)).copied()
    }

    pub fn len(&self) -> usize {
        self.chunks.len()
    }

    pub fn is_empty(&self) -> bool {
        self.chunks.is_empty()
    }
}

pub(crate) fn register(ctx: &mut PluginContext<'_>, populated: Arc<Mutex<PopulatedChunks>>) {
    ctx.subscribe::<ChunkPopulateEvent>(EventPriority::Monitor, move |event, _server| {
        if let Ok(mut populated) = populated.lock() {
            populated.record(event.world.clone(), event.chunk, crate::types::unix_now());
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_only_the_first_population() {
        let Ok(world) = WorldId::new("minecraft:overworld") else {
            return;
        };
        let chunk = ChunkPos::new(1, -2);
        let mut populated = PopulatedChunks::default();
        assert!(populated.record(world.clone(), chunk, 10));
        assert!(!populated.record(world.clone(), chunk, 20));
        assert!(populated.is_populated(&world, chunk));
        assert_eq!(populated.populated_at(&world, chunk), Some(10));
        assert_eq!(populated.len(), 1);
    }
}
