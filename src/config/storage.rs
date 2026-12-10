//! The `[coreprotect.storage]` table: the SQLite file's operational switches.
//!
//! These keys are read when the store is opened, so `/co reload` cannot change them while the
//! pipeline is running. The defaults keep a fresh install on WAL, checkpoint it every five
//! minutes, refuse a second server on the same file, and fold repeated block rows.

use serde::{Deserialize, Serialize};

/// The `[coreprotect.storage]` table.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct StorageConfig {
    /// Open the file with a rollback journal instead of WAL. WAL is faster and the default; the
    /// rollback journal is the escape hatch for a filesystem whose `-shm` mmap does not work.
    pub disable_wal: bool,
    /// Seconds between `wal_checkpoint(TRUNCATE)` calls on the worker thread. `0` turns the
    /// checkpoint off; otherwise 30 is the minimum, so a file cannot be checkpointed every tick.
    pub checkpoint_seconds: u32,
    /// Refuse to open a file another live process has locked. The lock is one row in the
    /// database, so the refusal can name the process, host and age.
    pub database_lock: bool,
    /// Drop a block row identical to the previous row written in the same second. Container and
    /// item rows are never folded: two equal deposits are two real transactions.
    pub duplicate_suppression: bool,
    /// Run `VACUUM` after an explicit `/co purge #optimize`. Automatic vacuum is never run: it
    /// holds the write lock for the whole copy.
    pub optimize_on_purge: bool,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            disable_wal: false,
            checkpoint_seconds: 300,
            database_lock: true,
            duplicate_suppression: true,
            optimize_on_purge: false,
        }
    }
}

impl StorageConfig {
    /// Refuses a checkpoint interval the worker cannot honour.
    ///
    /// The returned message names the offending key; [`super::CoreProtectConfig::check`]
    /// prefixes it with `coreprotect.`.
    pub fn validate(&self) -> Result<(), String> {
        if self.checkpoint_seconds != 0 && self.checkpoint_seconds < 30 {
            return Err(
                "storage.checkpoint_seconds must be 0 (off) or at least 30 seconds".to_owned(),
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_defaults_keep_wal_and_its_operations() {
        let storage = StorageConfig::default();
        assert!(!storage.disable_wal);
        assert_eq!(storage.checkpoint_seconds, 300);
        assert!(storage.database_lock);
        assert!(storage.duplicate_suppression);
        assert!(!storage.optimize_on_purge);
        assert!(storage.validate().is_ok());
    }

    #[test]
    fn zero_turns_the_checkpoint_off_and_thirty_is_the_minimum() {
        let off = StorageConfig {
            checkpoint_seconds: 0,
            ..StorageConfig::default()
        };
        assert!(off.validate().is_ok());

        let too_short = StorageConfig {
            checkpoint_seconds: 29,
            ..StorageConfig::default()
        };
        let error = too_short.validate().unwrap_err();
        assert!(error.contains("storage.checkpoint_seconds"), "{error}");

        let minimum = StorageConfig {
            checkpoint_seconds: 30,
            ..StorageConfig::default()
        };
        assert!(minimum.validate().is_ok());
    }
}
