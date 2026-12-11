//! The `[coreprotect]` section of `coreprotect.toml`.
//!
//! The section is split by ownership so each part can grow without moving the others:
//!
//! - the logger's own limits are [`CoreProtectConfig`]'s fields;
//! - [`logging`] holds the per-family switches;
//! - [`storage`] holds the SQLite file's open-time keys;
//! - [`worlds`] holds the per-dimension overrides;
//! - [`permissions`] holds the minimum op level per `/co` node and lookup family.
//!
//! Every table refuses an unknown key, so a typo cannot silently turn a feature off.

pub mod logging;
pub mod permissions;
pub mod storage;
pub mod worlds;

use std::collections::BTreeMap;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::pipeline::PipelineConfig;

pub use logging::{EnvFamily, LoggingToggles};
pub use permissions::{FamilyTable, Node, PermissionLevel, PermissionTable};
pub use storage::StorageConfig;
pub use worlds::WorldOverrides;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct CoreProtectConfig {
    /// Whether the engine records, inspects and rolls back. Off by default.
    pub enabled: bool,
    /// The SQLite file, relative to the world root.
    pub database: String,
    /// A `blacklist.txt` path; relative paths resolve against the world root. Entries in it are not
    /// logged, and `/co reload` re-reads it. CoreProtect's `blacklist.txt`.
    pub blacklist: Option<String>,
    /// How long the worker may buffer before committing a batch.
    pub batch_ms: u64,
    /// The batch size that flushes immediately.
    pub batch_events: usize,
    /// The bounded queue between the tick loop and the worker. A full queue drops events and
    /// counts them instead of stalling the server.
    pub queue_capacity: usize,
    /// Whether a generic environment write at a position that an explicit player action already
    /// explained in the same tick is dropped instead of logged. On by default, so a break and the
    /// fall it causes read as one row, not two.
    pub skip_generic_data: bool,
    /// The hard cap on environmental rows one level's drain pushes per tick; the rest wait for a
    /// later tick.
    pub log_blocks_per_tick: u32,
    /// The per-tick write budget of a `/co rollback` or `/co restore`.
    pub rollback_blocks_per_tick: u32,
    /// The `r:` radius a `/co` command uses when it names none.
    pub default_radius: u32,
    /// The largest `r:` radius a moderator may request; `0` means unlimited.
    pub max_radius: u32,
    /// Whether `/co rollback` and `/co restore` spawn or remove entities. CoreProtect's
    /// `rollback-entities`.
    pub rollback_entities: bool,
    /// How many rows one `/co lookup` page shows.
    pub lookup_rows: u32,
    /// Whether `/co` prints clickable chat components (page numbers, coordinate links) instead of
    /// plain text. CoreProtect's `command-ui`.
    pub command_ui: bool,
    /// A duration such as `30d`; when set, rows older than it are purged on startup.
    pub auto_purge: Option<String>,
    /// The `[coreprotect.logging]` switches, one per event family.
    pub logging: LoggingToggles,
    /// The `[coreprotect.storage]` open-time switches.
    pub storage: StorageConfig,
    /// The `[coreprotect.worlds."<dimension id>"]` overrides, keyed by dimension id.
    pub worlds: BTreeMap<String, WorldOverrides>,
    /// The `[coreprotect.permissions]` table: minimum levels per node and lookup family.
    pub permissions: PermissionTable,
}

impl Default for CoreProtectConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            database: "coreprotect/coreprotect.db".to_owned(),
            blacklist: None,
            batch_ms: 500,
            batch_events: 1_000,
            queue_capacity: 16_384,
            skip_generic_data: true,
            log_blocks_per_tick: 2_048,
            rollback_blocks_per_tick: 5_000,
            default_radius: 10,
            max_radius: 100,
            rollback_entities: true,
            lookup_rows: 5,
            command_ui: true,
            auto_purge: None,
            logging: LoggingToggles::default(),
            storage: StorageConfig::default(),
            worlds: BTreeMap::new(),
            permissions: PermissionTable::default(),
        }
    }
}

impl CoreProtectConfig {
    pub fn check(&self) -> Result<(), String> {
        if self.database.trim().is_empty() {
            return Err("coreprotect.database must name a file".to_owned());
        }
        if self
            .blacklist
            .as_deref()
            .is_some_and(|path| path.trim().is_empty())
        {
            return Err("coreprotect.blacklist must name a file when set".to_owned());
        }
        if self.batch_ms == 0 {
            return Err("coreprotect.batch_ms must be at least 1".to_owned());
        }
        if self.batch_events == 0 {
            return Err("coreprotect.batch_events must be at least 1".to_owned());
        }
        if self.queue_capacity == 0 {
            return Err("coreprotect.queue_capacity must be at least 1".to_owned());
        }
        if self.log_blocks_per_tick == 0 {
            return Err("coreprotect.log_blocks_per_tick must be at least 1".to_owned());
        }
        if self.rollback_blocks_per_tick == 0 {
            return Err("coreprotect.rollback_blocks_per_tick must be at least 1".to_owned());
        }
        // CoreProtect clamps a lookup page to 1..=15 rows; refuse a file that asks for another
        // shape rather than silently changing what an operator wrote.
        if !(1..=15).contains(&self.lookup_rows) {
            return Err("coreprotect.lookup_rows must be 1 to 15".to_owned());
        }
        self.logging
            .validate()
            .map_err(|error| format!("coreprotect.{error}"))?;
        self.storage
            .validate()
            .map_err(|error| format!("coreprotect.{error}"))?;
        for (world, overrides) in &self.worlds {
            overrides
                .validate(world)
                .map_err(|error| format!("coreprotect.{error}"))?;
        }
        self.permissions
            .validate()
            .map_err(|error| format!("coreprotect.{error}"))?;
        Ok(())
    }

    pub fn pipeline_config(&self) -> PipelineConfig {
        PipelineConfig {
            queue_capacity: self.queue_capacity,
            batch_interval: Duration::from_millis(self.batch_ms),
            batch_events: self.batch_events,
            flush_timeout: Duration::from_secs(5),
            duplicate_suppression: self.storage.duplicate_suppression,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_limits_default_to_coreprotects_and_a_page_is_one_to_fifteen() {
        let config = CoreProtectConfig::default();
        assert_eq!(config.default_radius, 10);
        assert_eq!(config.max_radius, 100);
        assert_eq!(config.lookup_rows, 5);
        assert!(config.command_ui);
        assert!(config.rollback_entities);
        assert_eq!(config.auto_purge, None);
        assert!(config.check().is_ok());

        let mut config = CoreProtectConfig {
            lookup_rows: 0,
            ..CoreProtectConfig::default()
        };
        assert!(config.check().is_err());
        config.lookup_rows = 16;
        assert!(config.check().is_err());
        config.lookup_rows = 15;
        assert!(config.check().is_ok());

        // `max_radius = 0` is unlimited, so it is never refused.
        config.max_radius = 0;
        assert!(config.check().is_ok());
    }

    #[test]
    fn the_new_sections_default_to_coreprotects_values() {
        let config = CoreProtectConfig::default();
        assert!(config.logging.block_place);
        assert!(config.logging.fire_extinguish);
        assert!(!config.logging.exclude_tnt);
        assert!(!config.logging.verbose);
        assert!(!config.storage.disable_wal);
        assert_eq!(config.storage.checkpoint_seconds, 300);
        assert!(config.storage.database_lock);
        assert!(config.storage.duplicate_suppression);
        assert!(!config.storage.optimize_on_purge);
        assert!(config.worlds.is_empty());
        for node in Node::ALL {
            assert_eq!(config.permissions.level_for(node), None);
        }
    }

    #[test]
    fn a_misspelled_key_is_refused_at_both_levels() {
        assert!(toml::from_str::<CoreProtectConfig>("enabled = true\nloggingg = true\n").is_err());
        assert!(
            toml::from_str::<CoreProtectConfig>("enabled = true\n[logging]\nblock_place = false\n")
                .is_ok()
        );
        assert!(
            toml::from_str::<CoreProtectConfig>("enabled = true\n[logging]\nblock-place = false\n")
                .is_err()
        );
    }

    #[test]
    fn the_new_sections_parse() {
        let config: CoreProtectConfig = toml::from_str(
            "enabled = true\n\
             [logging]\n\
             block_break = false\n\
             [storage]\n\
             checkpoint_seconds = 0\n\
             [worlds.\"minecraft:the_nether\"]\n\
             enabled = false\n\
             block_place = false\n\
             [permissions]\n\
             inspect = 3\n\
             [permissions.families]\n\
             chat = \"nobody\"\n",
        )
        .unwrap();
        assert!(!config.logging.block_break);
        assert!(config.logging.block_place);
        assert_eq!(config.storage.checkpoint_seconds, 0);
        let nether = &config.worlds["minecraft:the_nether"];
        assert_eq!(nether.enabled, Some(false));
        assert_eq!(nether.block_place, Some(false));
        assert_eq!(
            config.permissions.level_for(Node::Inspect),
            Some(PermissionLevel::Level(3))
        );
        assert_eq!(
            config.permissions.level_for(Node::Chat),
            Some(PermissionLevel::Nobody)
        );
        assert!(config.check().is_ok());
    }

    #[test]
    fn check_names_the_bad_section_key() {
        let mut config = CoreProtectConfig::default();
        config.storage.checkpoint_seconds = 29;
        let error = config.check().unwrap_err();
        assert!(
            error.contains("coreprotect.storage.checkpoint_seconds"),
            "{error}"
        );

        let mut config = CoreProtectConfig::default();
        config
            .worlds
            .insert("nether".to_owned(), WorldOverrides::default());
        let error = config.check().unwrap_err();
        assert!(error.contains("coreprotect.worlds.\"nether\""), "{error}");

        let mut config = CoreProtectConfig::default();
        config.permissions.help = Some(PermissionLevel::Level(1));
        let error = config.check().unwrap_err();
        assert!(error.contains("coreprotect.permissions.help"), "{error}");
    }
}
