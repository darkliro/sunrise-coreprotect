//! The `[coreprotect.worlds."<dimension id>"]` tables: per-level logging overrides.
//!
//! The keys are dimension ids such as `minecraft:the_nether`, never CoreProtect's folder
//! names. A set field wins over the global [`super::LoggingToggles`]; an absent field
//! inherits it. Process-wide keys (the database, batch sizes, radii) are refused by
//! [`serde`] because they cannot differ per level.

use serde::{Deserialize, Serialize};

use super::LoggingToggles;

/// One `[coreprotect.worlds."<dimension id>"]` table.
///
/// Every field is optional: `None` inherits the global value. [`Self::resolve`] merges the
/// logging switches; the remaining knobs are read by the level-rules resolver.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct WorldOverrides {
    /// Overrides the global logger switch for this level; `None` inherits it.
    pub enabled: Option<bool>,
    /// Overrides the global [`super::CoreProtectConfig::skip_generic_data`]; `None` inherits it.
    pub skip_generic_data: Option<bool>,
    /// Overrides the global environmental row budget for this level; `None` inherits it.
    pub log_blocks_per_tick: Option<u32>,
    /// Overrides the global rollback/restore per-tick budget for this level; `None` inherits it.
    pub rollback_blocks_per_tick: Option<u32>,
    /// Overrides the global [`LoggingToggles::block_place`] switch; `None` inherits it.
    pub block_place: Option<bool>,
    /// Overrides the global [`LoggingToggles::block_break`] switch; `None` inherits it.
    pub block_break: Option<bool>,
    /// Overrides the global [`LoggingToggles::buckets`] switch; `None` inherits it.
    pub buckets: Option<bool>,
    /// Overrides the global [`LoggingToggles::block_ignite`] switch; `None` inherits it.
    pub block_ignite: Option<bool>,
    /// Overrides the global [`LoggingToggles::block_burn`] switch; `None` inherits it.
    pub block_burn: Option<bool>,
    /// Overrides the global [`LoggingToggles::fire_extinguish`] switch; `None` inherits it.
    pub fire_extinguish: Option<bool>,
    /// Overrides the global [`LoggingToggles::explosions`] switch; `None` inherits it.
    pub explosions: Option<bool>,
    /// Overrides the global [`LoggingToggles::exclude_tnt`] switch; `None` inherits it.
    pub exclude_tnt: Option<bool>,
    /// Overrides the global [`LoggingToggles::pistons`] switch; `None` inherits it.
    pub pistons: Option<bool>,
    /// Overrides the global [`LoggingToggles::dispensers`] switch; `None` inherits it.
    pub dispensers: Option<bool>,
    /// Overrides the global [`LoggingToggles::hopper_transactions`] switch; `None` inherits it.
    pub hopper_transactions: Option<bool>,
    /// Overrides the global [`LoggingToggles::container_transactions`] switch; `None` inherits it.
    pub container_transactions: Option<bool>,
    /// Overrides the global [`LoggingToggles::item_transactions`] switch; `None` inherits it.
    pub item_transactions: Option<bool>,
    /// Overrides the global [`LoggingToggles::item_drops`] switch; `None` inherits it.
    pub item_drops: Option<bool>,
    /// Overrides the global [`LoggingToggles::item_pickups`] switch; `None` inherits it.
    pub item_pickups: Option<bool>,
    /// Overrides the global [`LoggingToggles::entity_kills`] switch; `None` inherits it.
    pub entity_kills: Option<bool>,
    /// Overrides the global [`LoggingToggles::sign_text`] switch; `None` inherits it.
    pub sign_text: Option<bool>,
    /// Overrides the global [`LoggingToggles::player_messages`] switch; `None` inherits it.
    pub player_messages: Option<bool>,
    /// Overrides the global [`LoggingToggles::player_commands`] switch; `None` inherits it.
    pub player_commands: Option<bool>,
    /// Overrides the global [`LoggingToggles::player_sessions`] switch; `None` inherits it.
    pub player_sessions: Option<bool>,
    /// Overrides the global [`LoggingToggles::water_flow`] switch; `None` inherits it.
    pub water_flow: Option<bool>,
    /// Overrides the global [`LoggingToggles::lava_flow`] switch; `None` inherits it.
    pub lava_flow: Option<bool>,
    /// Overrides the global [`LoggingToggles::liquid_tracking`] switch; `None` inherits it.
    pub liquid_tracking: Option<bool>,
    /// Overrides the global [`LoggingToggles::natural_break`] switch; `None` inherits it.
    pub natural_break: Option<bool>,
    /// Overrides the global [`LoggingToggles::leaf_decay`] switch; `None` inherits it.
    pub leaf_decay: Option<bool>,
    /// Overrides the global [`LoggingToggles::tree_growth`] switch; `None` inherits it.
    pub tree_growth: Option<bool>,
    /// Overrides the global [`LoggingToggles::vine_growth`] switch; `None` inherits it.
    pub vine_growth: Option<bool>,
    /// Overrides the global [`LoggingToggles::mushroom_growth`] switch; `None` inherits it.
    pub mushroom_growth: Option<bool>,
    /// Overrides the global [`LoggingToggles::sculk_spread`] switch; `None` inherits it.
    pub sculk_spread: Option<bool>,
    /// Overrides the global [`LoggingToggles::portals`] switch; `None` inherits it.
    pub portals: Option<bool>,
    /// Overrides the global [`LoggingToggles::verbose`] switch; `None` inherits it.
    pub verbose: Option<bool>,
}

impl WorldOverrides {
    /// Merges this level's set logging switches over `base`.
    ///
    /// Only the logging table is merged; `enabled`, `skip_generic_data` and the per-tick
    /// budgets stay in this struct for the level-rules resolver to read.
    pub fn resolve(&self, base: &LoggingToggles) -> LoggingToggles {
        LoggingToggles {
            block_place: self.block_place.unwrap_or(base.block_place),
            block_break: self.block_break.unwrap_or(base.block_break),
            buckets: self.buckets.unwrap_or(base.buckets),
            block_ignite: self.block_ignite.unwrap_or(base.block_ignite),
            block_burn: self.block_burn.unwrap_or(base.block_burn),
            fire_extinguish: self.fire_extinguish.unwrap_or(base.fire_extinguish),
            explosions: self.explosions.unwrap_or(base.explosions),
            exclude_tnt: self.exclude_tnt.unwrap_or(base.exclude_tnt),
            pistons: self.pistons.unwrap_or(base.pistons),
            dispensers: self.dispensers.unwrap_or(base.dispensers),
            hopper_transactions: self.hopper_transactions.unwrap_or(base.hopper_transactions),
            container_transactions: self
                .container_transactions
                .unwrap_or(base.container_transactions),
            item_transactions: self.item_transactions.unwrap_or(base.item_transactions),
            item_drops: self.item_drops.unwrap_or(base.item_drops),
            item_pickups: self.item_pickups.unwrap_or(base.item_pickups),
            entity_kills: self.entity_kills.unwrap_or(base.entity_kills),
            sign_text: self.sign_text.unwrap_or(base.sign_text),
            player_messages: self.player_messages.unwrap_or(base.player_messages),
            player_commands: self.player_commands.unwrap_or(base.player_commands),
            player_sessions: self.player_sessions.unwrap_or(base.player_sessions),
            water_flow: self.water_flow.unwrap_or(base.water_flow),
            lava_flow: self.lava_flow.unwrap_or(base.lava_flow),
            liquid_tracking: self.liquid_tracking.unwrap_or(base.liquid_tracking),
            natural_break: self.natural_break.unwrap_or(base.natural_break),
            leaf_decay: self.leaf_decay.unwrap_or(base.leaf_decay),
            tree_growth: self.tree_growth.unwrap_or(base.tree_growth),
            vine_growth: self.vine_growth.unwrap_or(base.vine_growth),
            mushroom_growth: self.mushroom_growth.unwrap_or(base.mushroom_growth),
            sculk_spread: self.sculk_spread.unwrap_or(base.sculk_spread),
            portals: self.portals.unwrap_or(base.portals),
            verbose: self.verbose.unwrap_or(base.verbose),
        }
    }

    /// Refuses an override that cannot work for `world`.
    ///
    /// The key must be a dimension id with a non-empty namespace and path, so
    /// `world_nether` cannot silently match nothing. The returned message names the key;
    /// [`super::CoreProtectConfig::check`] prefixes it with `coreprotect.`.
    pub fn validate(&self, world: &str) -> Result<(), String> {
        let (namespace, path) = world.split_once(':').ok_or_else(|| {
            format!("worlds.\"{world}\" must be a dimension id such as minecraft:the_nether")
        })?;
        if namespace.is_empty() || path.is_empty() {
            return Err(format!(
                "worlds.\"{world}\" must have a non-empty namespace and path"
            ));
        }
        if self.log_blocks_per_tick == Some(0) {
            return Err(format!(
                "worlds.\"{world}\".log_blocks_per_tick must be at least 1"
            ));
        }
        if self.rollback_blocks_per_tick == Some(0) {
            return Err(format!(
                "worlds.\"{world}\".rollback_blocks_per_tick must be at least 1"
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_empty_override_returns_the_base() {
        let base = LoggingToggles::default();
        assert_eq!(WorldOverrides::default().resolve(&base), base);
    }

    #[test]
    fn one_field_overrides_only_that_field() {
        let base = LoggingToggles::default();
        let overrides = WorldOverrides {
            block_place: Some(false),
            ..WorldOverrides::default()
        };
        assert_eq!(
            overrides.resolve(&base),
            LoggingToggles {
                block_place: false,
                ..base
            }
        );
    }

    #[test]
    fn an_unknown_key_is_refused() {
        assert!(toml::from_str::<WorldOverrides>("log_blocks = true").is_err());
        assert!(toml::from_str::<WorldOverrides>("block_place = false").is_ok());
    }

    #[test]
    fn a_key_without_a_dimension_id_is_refused() {
        let overrides = WorldOverrides::default();
        let error = overrides.validate("world_nether").unwrap_err();
        assert!(error.contains("worlds.\"world_nether\""), "{error}");
        assert!(overrides.validate("minecraft:the_nether").is_ok());
        assert!(overrides.validate("minecraft:").is_err());
    }

    #[test]
    fn a_zero_per_world_budget_is_refused() {
        let overrides = WorldOverrides {
            log_blocks_per_tick: Some(0),
            ..WorldOverrides::default()
        };
        let error = overrides.validate("minecraft:overworld").unwrap_err();
        assert!(error.contains("log_blocks_per_tick"), "{error}");
    }
}
