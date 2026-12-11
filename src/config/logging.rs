//! The `[coreprotect.logging]` table: one switch per event family.
//!
//! A switch silences its family without turning the logger off. Guards are read once per
//! hook call from the server's [`super::CoreProtectConfig`], so a silenced family costs one
//! byte and allocates nothing.

use serde::{Deserialize, Serialize};

/// One family the environment drain can classify a generic block write as.
///
/// [`LoggingToggles::permits`] maps every variant to the switch that silences it. `Water`
/// and `Lava` also honour the `liquid_tracking` master switch.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum EnvFamily {
    Water,
    Lava,
    Portal,
    Leaves,
    Tree,
    Vine,
    Mushroom,
    Sculk,
    Fire,
    Burn,
    Extinguish,
    Gravity,
    Piston,
    Other,
}

/// The `[coreprotect.logging]` table.
///
/// Every event family is on by default, matching CoreProtect, except `exclude_tnt` and
/// `verbose`. The struct is [`Copy`] so the drain reads the toggles once per level per
/// tick and then tests one local byte per row.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct LoggingToggles {
    /// Log blocks a player or entity places. When off, a placement is not recorded and cannot be
    /// rolled back.
    pub block_place: bool,
    /// Log blocks a player or entity breaks. When off, no break rows are written; this also
    /// silences the gravity family.
    pub block_break: bool,
    /// Log fluid picked up or emptied with a bucket. When off, the change only shows as an
    /// environment flow.
    pub buckets: bool,
    /// Log a player or dispenser lighting a fire. When off, fire spreading still appears as an
    /// environment row.
    pub block_ignite: bool,
    /// Log a block consumed by fire. When off, burned blocks disappear silently.
    pub block_burn: bool,
    /// Log fire going out naturally. When off, the change falls through to the generic
    /// natural-break row.
    pub fire_extinguish: bool,
    /// Log blocks destroyed by an explosion. When off, no blast rows are written at all.
    pub explosions: bool,
    /// Do not log blocks destroyed by TNT blasts. Off by default, so TNT is logged like any other
    /// explosion.
    pub exclude_tnt: bool,
    /// Log blocks moved by a piston. When off, piston movement is unlogged.
    pub pistons: bool,
    /// Log items a dispenser drops or uses. When off, no `#dispenser` rows are written.
    pub dispensers: bool,
    /// Log items moved by hoppers between block inventories. Hopper minecarts and other entity
    /// holders are not supported yet. When off, no `#hopper` rows are written.
    pub hopper_transactions: bool,
    /// Log container contents when a container closes. When off, the diff and its snapshot cost are
    /// skipped.
    pub container_transactions: bool,
    /// Master switch for dropped and picked-up items. When off, neither half is logged.
    pub item_transactions: bool,
    /// Log a player dropping an item. When off, drops are silent while pickups still log.
    pub item_drops: bool,
    /// Log a player picking up an item. When off, pickups are silent while drops still log.
    pub item_pickups: bool,
    /// Log a mob or player kill. When off, `a:kill` lookups return nothing.
    pub entity_kills: bool,
    /// Log text written on a sign. When off, sign text is never stored.
    pub sign_text: bool,
    /// Log chat messages. When off, chat text is never stored.
    pub player_messages: bool,
    /// Log commands a player runs. When off, no command history is kept.
    pub player_commands: bool,
    /// Log player logins and logouts. When off, playtime cannot be reconstructed.
    pub player_sessions: bool,
    /// Log water spreading. When off, water changes are unlogged unless another family claims them.
    pub water_flow: bool,
    /// Log lava spreading. When off, lava changes are unlogged unless another family claims them.
    pub lava_flow: bool,
    /// Master switch for both flow toggles. When off, water and lava flow are both unlogged even if
    /// their own keys are on.
    pub liquid_tracking: bool,
    /// Log the generic natural-change tail: fading, melting and plant removal. When off, these
    /// changes are unlogged.
    pub natural_break: bool,
    /// Log leaves decaying. When off, decay falls through to the generic natural-break row.
    pub leaf_decay: bool,
    /// Log a tree or log growing. When off, grown blocks are unlogged.
    pub tree_growth: bool,
    /// Log vines spreading. When off, vine growth is unlogged.
    pub vine_growth: bool,
    /// Log mushrooms growing. When off, mushroom growth is unlogged.
    pub mushroom_growth: bool,
    /// Log sculk spreading. When off, sculk farms stop filling the database.
    pub sculk_spread: bool,
    /// Log portal blocks created or removed. When off, portal changes are unlogged.
    pub portals: bool,
    /// Print every logged row to the console as well as the database. Off by default.
    pub verbose: bool,
}

impl Default for LoggingToggles {
    fn default() -> Self {
        Self {
            block_place: true,
            block_break: true,
            buckets: true,
            block_ignite: true,
            block_burn: true,
            fire_extinguish: true,
            explosions: true,
            exclude_tnt: false,
            pistons: true,
            dispensers: true,
            hopper_transactions: true,
            container_transactions: true,
            item_transactions: true,
            item_drops: true,
            item_pickups: true,
            entity_kills: true,
            sign_text: true,
            player_messages: true,
            player_commands: true,
            player_sessions: true,
            water_flow: true,
            lava_flow: true,
            liquid_tracking: true,
            natural_break: true,
            leaf_decay: true,
            tree_growth: true,
            vine_growth: true,
            mushroom_growth: true,
            sculk_spread: true,
            portals: true,
            verbose: false,
        }
    }
}

impl LoggingToggles {
    /// Whether a family may be recorded.
    ///
    /// `Water` and `Lava` require `liquid_tracking` as well as their own flow switch, so one
    /// key silences both fluids. `Gravity` is a break row (a falling block leaves air), so it
    /// follows `block_break`; `Other` is the fade/melt/decay tail and follows `natural_break`,
    /// which a leaf fade also needs even when `leaf_decay` is on. Every other family has one
    /// switch of its own.
    pub fn permits(self, family: EnvFamily) -> bool {
        match family {
            EnvFamily::Water => self.liquid_tracking && self.water_flow,
            EnvFamily::Lava => self.liquid_tracking && self.lava_flow,
            EnvFamily::Portal => self.portals,
            EnvFamily::Leaves => self.leaf_decay && self.natural_break,
            EnvFamily::Tree => self.tree_growth,
            EnvFamily::Vine => self.vine_growth,
            EnvFamily::Mushroom => self.mushroom_growth,
            EnvFamily::Sculk => self.sculk_spread,
            EnvFamily::Fire => self.block_ignite,
            EnvFamily::Burn => self.block_burn,
            EnvFamily::Extinguish => self.fire_extinguish,
            EnvFamily::Gravity => self.block_break,
            EnvFamily::Piston => self.pistons,
            EnvFamily::Other => self.natural_break,
        }
    }

    /// Refuses a table that cannot work at runtime.
    ///
    /// There is no invalid combination: silencing every family during maintenance is a
    /// legitimate configuration. The method exists so [`super::CoreProtectConfig::check`]
    /// validates every section the same way.
    pub fn validate(&self) -> Result<(), String> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_defaults_log_every_family() {
        let toggles = LoggingToggles::default();
        assert!(toggles.block_place);
        assert!(toggles.block_break);
        assert!(toggles.block_burn);
        assert!(toggles.fire_extinguish);
        assert!(toggles.water_flow);
        assert!(!toggles.exclude_tnt);
        assert!(!toggles.verbose);
        for family in every_family() {
            assert!(toggles.permits(family), "{family:?} is off by default");
        }
    }

    #[test]
    fn every_family_has_its_own_switch() {
        for (family, disable) in own_switch() {
            let mut toggles = LoggingToggles::default();
            disable(&mut toggles);
            assert!(!toggles.permits(family), "{family:?} stays permitted");
            for (other, _) in own_switch() {
                // `Leaves` also needs the `natural_break` tail, so silencing `Other` silences it.
                if other != family && !(family == EnvFamily::Other && other == EnvFamily::Leaves) {
                    assert!(
                        toggles.permits(other),
                        "disabling {family:?} also silenced {other:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn liquid_tracking_is_the_master_switch_for_both_flows() {
        let toggles = LoggingToggles {
            liquid_tracking: false,
            ..LoggingToggles::default()
        };
        assert!(!toggles.permits(EnvFamily::Water));
        assert!(!toggles.permits(EnvFamily::Lava));
        assert!(toggles.permits(EnvFamily::Other));
    }

    #[test]
    fn water_flow_silences_water_alone() {
        let toggles = LoggingToggles {
            water_flow: false,
            ..LoggingToggles::default()
        };
        assert!(!toggles.permits(EnvFamily::Water));
        assert!(toggles.permits(EnvFamily::Lava));
    }

    #[test]
    fn lava_flow_silences_lava_alone() {
        let toggles = LoggingToggles {
            lava_flow: false,
            ..LoggingToggles::default()
        };
        assert!(!toggles.permits(EnvFamily::Lava));
        assert!(toggles.permits(EnvFamily::Water));
    }

    #[test]
    fn leaves_need_both_leaf_decay_and_the_natural_break_tail() {
        let no_decay = LoggingToggles {
            leaf_decay: false,
            ..LoggingToggles::default()
        };
        assert!(!no_decay.permits(EnvFamily::Leaves));
        assert!(no_decay.permits(EnvFamily::Other));

        let no_tail = LoggingToggles {
            natural_break: false,
            ..LoggingToggles::default()
        };
        assert!(!no_tail.permits(EnvFamily::Leaves));
        assert!(!no_tail.permits(EnvFamily::Other));
    }

    #[test]
    fn fire_extinguish_does_not_gate_a_burn() {
        let toggles = LoggingToggles {
            fire_extinguish: false,
            ..LoggingToggles::default()
        };
        assert!(!toggles.permits(EnvFamily::Extinguish));
        assert!(toggles.permits(EnvFamily::Burn));
        assert!(toggles.permits(EnvFamily::Fire));
    }

    fn every_family() -> Vec<EnvFamily> {
        own_switch().iter().map(|(family, _)| *family).collect()
    }

    fn own_switch() -> Vec<(EnvFamily, fn(&mut LoggingToggles))> {
        vec![
            (EnvFamily::Water, |toggles| toggles.water_flow = false),
            (EnvFamily::Lava, |toggles| toggles.lava_flow = false),
            (EnvFamily::Portal, |toggles| toggles.portals = false),
            (EnvFamily::Leaves, |toggles| toggles.leaf_decay = false),
            (EnvFamily::Tree, |toggles| toggles.tree_growth = false),
            (EnvFamily::Vine, |toggles| toggles.vine_growth = false),
            (EnvFamily::Mushroom, |toggles| {
                toggles.mushroom_growth = false
            }),
            (EnvFamily::Sculk, |toggles| toggles.sculk_spread = false),
            (EnvFamily::Fire, |toggles| toggles.block_ignite = false),
            (EnvFamily::Burn, |toggles| toggles.block_burn = false),
            (EnvFamily::Extinguish, |toggles| {
                toggles.fire_extinguish = false
            }),
            (EnvFamily::Gravity, |toggles| toggles.block_break = false),
            (EnvFamily::Piston, |toggles| toggles.pistons = false),
            (EnvFamily::Other, |toggles| toggles.natural_break = false),
        ]
    }
}
