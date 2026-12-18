//! Conservative, anti-cheat-safe gameplay, growth build & Steam export policy for Dungekon Online.
//!
//! Pure deterministic planners operating on `DkoLedger` + `NetClientState` + `CachedPriceSnapshot`:
//! 1. Always enables auto-advance (`adv=true`, `auto=true`) and automatically advances across
//!    difficulty tiers (`Normal -> Dusk -> Bloodmoon -> Endless`) as soon as each gate unlocks.
//! 2. Invests gold into the account-wide Life Tree (`ls0` Campfire -> `ls6` Overflow Bags ->
//!    lowest-cost unlocked nodes for MF/XP/GF/salvage/bag capacity).
//! 3. Spends Lv70+ Zenith (`paragon`) points in high-DPS priority: `aspd(50) -> crit(to 70% cap)
//!    -> critdmg(100) -> main` (STR gives +1% dmg & +1 armor for Knight).
//! 4. Crafts higher-tier gems (`gem_craft`) and sockets best-in-slot gems (`gem_set`) into equipped
//!    Lv30+ gear.
//! 5. Scores equipment by real combat DPS + survivability + farming stats (`mf_bp`, `xp_bp`),
//!    equips strict upgrades while NEVER auto-equipping `steam_tradable` gear (e.g. KON / blanks).
//! 6. Temporarily wears low-rarity non-binding Rare Charms (`rar <= 2`) in empty Charm slots for
//!    free stats (removable anytime via `bless_unequip`), preserving Legendary/Mythic/Primal Charms.
//! 7. Salvages non-tradable clutter when bag approaches capacity (including strictly inferior
//!    non-Shiny, non-tradable `rar == 2` rares in Dusk/Bloodmoon/Endless so loot never stalls).
//! 8. Selects Steam export candidates (`auction_upload`) strictly Fail-Closed.

use crate::telemetry::CachedPriceSnapshot;
use dko_protocol::constants::AUCTION_MAX;
use dko_protocol::NetClientState;
use dko_sim::items;
use dko_sim::tables::{
    class_dmg_types, class_primary, class_weapons, enemy_levels, gem_info, rare_stage_bp,
    stage_needs_key, stage_waves, stage_xp, tables, xp_level_pct, CAP_CRIT_BP, DEPTHS_PER_ZONE,
    GEM_CRAFT_COUNT, GEM_CRAFT_GOLD, LIFE_KEYS, LIFE_PACK_FIRST, MAX_LEVEL, MINI_DEPTH,
    ZONE_COUNT,
};
use dko_sim::DkoLedger;
use serde_json::{json, Value};
use std::collections::BTreeMap;

pub const PRICE_SNAPSHOT_MAX_AGE_MS: u64 = 24 * 3600 * 1000;
const MAX_LOCAL_INTENTS_PER_WINDOW: usize = 16;
const MAX_SALVAGE_PER_WINDOW: usize = 8;
const MAX_BAG_HYGIENE_PER_WINDOW: usize = 8;
const INV_STASH_TRIGGER_FREE_SLOTS: usize = 20;
const INV_TARGET_FREE_SLOTS: usize = 12;
const STASH_TREASURE_RESERVE_SLOTS: usize = 6;
#[cfg(test)]
const DEFAULT_MIN_KEEP_SIGIL_MINOR: i64 = 10;
const MAX_LIFE_NODES_PER_WINDOW: usize = 2;
const MAX_TALENT_POINTS_PER_WINDOW: usize = 2;
const AUTO_POTION_PCT: i64 = 65;
/// Max monster level lead above hero level allowed during Normal leveling (`diff == 0`).
/// Keeps Knights in high-density 0-death sweet spots (D4/D6/D7) instead of suiciding +6..+9 levels ahead.
const MAX_NORMAL_OVERLEVEL_GAP: i64 = 4;
/// Minimum level to brew free herb elixirs (`Defs.ELIXIR_MIN_LEVEL`).
const ELIXIR_MIN_LEVEL: i64 = 10;

/// Per-account adaptive stage-farming memory.
/// Tracks deaths on specific `(diff, zone, depth)` stages so a single death immediately backs off
/// to the highest empirical `XP/tick` D4/D6/D7 farm stage until the hero levels up or upgrades gear.
#[derive(Debug, Clone, Default)]
pub struct StageFarmTracker {
    prev_deaths: Option<i64>,
    /// `(diff, zone, depth)` -> `(unblock_hero_lvl, unblock_equip_power)`
    blocked_stages: BTreeMap<(i64, i64, i64), (i64, i64)>,
}

impl StageFarmTracker {
    pub fn record_observation(
        &mut self,
        diff: i64,
        zone: i64,
        depth: i64,
        hero_lvl: i64,
        equip_power: i64,
        total_deaths: i64,
    ) -> bool {
        let died_now = self.prev_deaths.is_some_and(|prev| total_deaths > prev);
        self.prev_deaths = Some(total_deaths);
        if died_now && zone >= 1 && depth >= 1 {
            let unblock_pow = equip_power.saturating_add((equip_power / 6).max(500));
            self.blocked_stages
                .insert((diff, zone, depth), (hero_lvl + 1, unblock_pow));
        }
        died_now
    }

    pub fn is_blocked(
        &self,
        diff: i64,
        zone: i64,
        depth: i64,
        hero_lvl: i64,
        equip_power: i64,
    ) -> bool {
        self.blocked_stages
            .get(&(diff, zone, depth))
            .is_some_and(|&(req_lvl, req_pow)| hero_lvl < req_lvl && equip_power < req_pow)
    }
}

fn total_equip_power(ledger: &DkoLedger, hero_cls: &str, hero_lvl: i64) -> i64 {
    ledger.st["hero"]["equip"]
        .as_object()
        .map(|m| {
            m.values()
                .filter(|v| v.is_object())
                .map(|it| {
                    if weapon_matches_class(it, hero_cls) {
                        item_score(it, hero_cls, hero_lvl).max(0)
                    } else {
                        0
                    }
                })
                .sum()
        })
        .unwrap_or(0)
}

fn highest_unlocked_stage(ledger: &DkoLedger, diff: i64) -> (i64, i64) {
    for z in (1..=ZONE_COUNT).rev() {
        let ud = ledger.unlocked_val(diff, z);
        if ud > 0 {
            return (z, ud.min(DEPTHS_PER_ZONE));
        }
    }
    (1, 1)
}

/// Computes the target `(zone, depth, want_adv)` using empirical clear times (`st["rec"]`)
/// and the D4 (Mini-Boss, key generator + 60% HP / 100% XP) <-> D7 (Boss, 3% Charm / 5% PetStone / peak XP)
/// loop discovered in official 0.53.172 engine benchmarks.
fn choose_adaptive_stage_target(
    ledger: &DkoLedger,
    tracker: &StageFarmTracker,
    diff: i64,
    hero_lvl: i64,
    equip_power: i64,
) -> (i64, i64, bool) {
    let cur_z = ledger.st["zone"].as_i64().unwrap_or(1).clamp(1, ZONE_COUNT);
    let cur_d = ledger.st["depth"]
        .as_i64()
        .unwrap_or(1)
        .clamp(1, DEPTHS_PER_ZONE);
    let phase = ledger.phase();
    let in_paid_key_run =
        stage_needs_key(cur_z, cur_d) && matches!(phase, "travel" | "fight");
    let keys = ledger.keys(diff);
    let (hi_z, hi_d) = highest_unlocked_stage(ledger, diff);
    let hi_unbeat = ledger.stage_clears(hi_z, hi_d, diff) == 0;
    let has_more_to_unlock =
        hi_unbeat || !(hi_z == ZONE_COUNT && hi_d == DEPTHS_PER_ZONE);

    // 1. Check if we can safely push the frontier stage to unlock new zones/depths.
    if has_more_to_unlock {
        let hi_lv1 = enemy_levels(hi_z, hi_d, diff)[1];
        let level_ok = diff > 0
            || (hi_z == 1 && hi_d <= MINI_DEPTH)
            || hi_lv1 <= hero_lvl + MAX_NORMAL_OVERLEVEL_GAP;
        if level_ok && !tracker.is_blocked(diff, hi_z, hi_d, hero_lvl, equip_power) {
            // If we already spent the boss key on entry and are actively fighting/traveling
            // inside the frontier D7 stage, NEVER yank the hero back to D4 mid-run.
            if !stage_needs_key(hi_z, hi_d)
                || keys >= 1
                || (in_paid_key_run && cur_z == hi_z && cur_d == hi_d)
            {
                return (hi_z, hi_d, true);
            }
            // Frontier is a key-gated D7 Boss with 0 keys (and we are NOT mid-run inside it):
            // farm same-zone D4 Mini to get 1 key first.
            if ledger.unlocked_val(diff, hi_z) >= MINI_DEPTH
                && !tracker.is_blocked(diff, hi_z, MINI_DEPTH, hero_lvl, equip_power)
            {
                let d4_lv1 = enemy_levels(hi_z, MINI_DEPTH, diff)[1];
                let d4_lvl_ok = diff > 0 || d4_lv1 <= hero_lvl + MAX_NORMAL_OVERLEVEL_GAP;
                if d4_lvl_ok {
                    return (hi_z, MINI_DEPTH, true);
                }
            }
        }
    }

    // 2. Otherwise farm the highest-throughput unlocked stage (D7 Boss with keys <-> D4 Mini for keys / D6 dense pack).
    let mut best: Option<(f64, i64, i64)> = None;
    let mut fallback: Option<(f64, i64, i64)> = None;

    for z in 1..=ZONE_COUNT {
        let ud = ledger.unlocked_val(diff, z).min(DEPTHS_PER_ZONE);
        for d in 1..=ud {
            let paid_here = in_paid_key_run && z == cur_z && d == cur_d;
            if stage_needs_key(z, d) && keys < 1 && !paid_here {
                continue;
            }
            let blocked = tracker.is_blocked(diff, z, d, hero_lvl, equip_power);
            let lv1 = enemy_levels(z, d, diff)[1];
            if diff == 0 && lv1 > hero_lvl + MAX_NORMAL_OVERLEVEL_GAP {
                continue;
            }
            let best_ticks = ledger.stage_best(z, d, diff);
            let est_ticks = if best_ticks > 0 {
                let raw = best_ticks as f64;
                // Cap stale early-progression clear records once the hero catches up to monster level,
                // so a slow first-clear record never permanently traps higher zones behind lower ones.
                if diff == 0 && hero_lvl >= lv1 {
                    raw.min((stage_waves(z, d) * 55) as f64)
                } else {
                    raw
                }
            } else {
                (stage_waves(z, d) * 42) as f64
            }
            .max(100.0);

            let mut rate = if diff == 0 && hero_lvl < MAX_LEVEL {
                let xpct = xp_level_pct(hero_lvl, lv1);
                if xpct <= 0 {
                    continue;
                }
                let sxp = (stage_xp(z, d, 0) as f64) * (xpct as f64) / 100.0;
                sxp / est_ticks
            } else {
                // Lv70 / Nightmare / Inferno: optimize rare_stage_bp + Boss/Mini drop cadence per tick.
                let rbp = rare_stage_bp(z, d) as f64;
                rbp / est_ticks
            };

            // D4 <-> D7 closed-loop synergy:
            // - D7 Boss gives peak XP/min + 3% Charm + 5% PetStone + 6000+ PPM Sigil (consumes 1 key).
            // - When keys < 2 and same-zone D7 is unlocked & eligible, clearing D4 (Mini-Boss) unlocks a
            //   paired D4+D7 cycle: evaluate D4 at the true amortized 2-run rate `(val_d4 + val_d7) / (t_d4 + t_d7)`.
            if d == DEPTHS_PER_ZONE && (keys >= 1 || paid_here) {
                rate *= 1.25;
            } else if d == MINI_DEPTH
                && ud >= DEPTHS_PER_ZONE
                && keys < 2
                && !tracker.is_blocked(diff, z, DEPTHS_PER_ZONE, hero_lvl, equip_power)
                && (diff > 0
                    || enemy_levels(z, DEPTHS_PER_ZONE, 0)[1]
                        <= hero_lvl + MAX_NORMAL_OVERLEVEL_GAP)
            {
                let d7_best = ledger.stage_best(z, DEPTHS_PER_ZONE, diff);
                let d7_ticks = if d7_best > 0 {
                    d7_best as f64
                } else {
                    (stage_waves(z, DEPTHS_PER_ZONE) * 44) as f64
                }
                .max(100.0);
                let d7_val = if diff == 0 && hero_lvl < MAX_LEVEL {
                    let d7_lv1 = enemy_levels(z, DEPTHS_PER_ZONE, 0)[1];
                    let d7_xpct = xp_level_pct(hero_lvl, d7_lv1);
                    (stage_xp(z, DEPTHS_PER_ZONE, 0) as f64) * (d7_xpct as f64) / 100.0
                } else {
                    rare_stage_bp(z, DEPTHS_PER_ZONE) as f64 * 1.35
                };
                let d4_val = rate * est_ticks;
                let pair_rate = (d4_val + d7_val) / (est_ticks + d7_ticks);
                rate = rate.max(pair_rate);
            } else if d == MINI_DEPTH && diff > 0 {
                rate *= 1.20;
            }

            if !blocked {
                let allow_primary = diff > 0
                    || hero_lvl >= MAX_LEVEL
                    || xp_level_pct(hero_lvl, lv1) > 35;
                if allow_primary {
                    if best.is_none_or(|(b, _, _)| rate > b) {
                        best = Some((rate, z, d));
                    }
                } else if fallback.is_none_or(|(b, _, _)| rate > b) {
                    fallback = Some((rate, z, d));
                }
            } else if fallback.is_none_or(|(b, _, _)| rate * 0.1 > b) {
                fallback = Some((rate * 0.1, z, d));
            }
        }
    }

    if let Some((_, z, d)) = best.or(fallback) {
        (z, d, false)
    } else {
        (cur_z, cur_d, false)
    }
}

fn elixir_active(ledger: &DkoLedger) -> bool {
    let Some(el) = ledger.st.get("elixir").and_then(Value::as_object) else {
        return false;
    };
    let id = el.get("id").and_then(Value::as_str).unwrap_or("");
    if id.is_empty() {
        return false;
    }
    let end_t = el.get("t").and_then(Value::as_i64).unwrap_or(0);
    end_t > ledger.tick()
}

fn mat_count(ledger: &DkoLedger, key: &str) -> i64 {
    ledger.st["mats"]
        .get(key)
        .and_then(Value::as_i64)
        .unwrap_or(0)
}

/// Plans a free-herb elixir (`insight` +5% XP while leveling, `plunder` +5% MF at Lv70+)
/// strictly after reserving all herbs needed for the next potion upgrade tier.
fn plan_free_elixir_brew(
    ledger: &DkoLedger,
    hero_lvl: i64,
    pot_tier: i64,
    potion_upgraded_this_window: bool,
) -> Option<Value> {
    if hero_lvl < ELIXIR_MIN_LEVEL || potion_upgraded_this_window || elixir_active(ledger) {
        return None;
    }
    let next_pot_tier = (pot_tier + 1) as usize;
    let reserve_for = |herb: &str| -> i64 {
        if next_pot_tier < POTION_UPGRADE_TIERS.len() {
            POTION_UPGRADE_TIERS[next_pot_tier]
                .1
                .iter()
                .find(|&&(k, _)| k == herb)
                .map(|&(_, n)| n)
                .unwrap_or(0)
        } else {
            0
        }
    };

    let avail_br = (mat_count(ledger, "bloodroot") - reserve_for("bloodroot")).max(0);
    if hero_lvl < MAX_LEVEL {
        // `insight` (+5% XP, 0 gold): dur=2 (8h: 60 br), dur=1 (3h: 25 br), dur=0 (1h: 10 br).
        for &(dur, need_br) in &[(2i64, 60i64), (1, 25), (0, 10)] {
            if avail_br >= need_br {
                return Some(json!({ "a": "brew", "id": "insight", "dur": dur }));
            }
        }
    } else {
        // Lv70+: `plunder` (+5% MF, 0 gold): base 6 bloodroot, 4 moonpetal, 3 duskcap.
        // dur=2 (600%): 36/24/18; dur=1 (250%): 15/10/8; dur=0 (100%): 6/4/3.
        let avail_mp = (mat_count(ledger, "moonpetal") - reserve_for("moonpetal")).max(0);
        let avail_dc = (mat_count(ledger, "duskcap") - reserve_for("duskcap")).max(0);
        for &(dur, need_br, need_mp, need_dc) in &[(2i64, 36i64, 24i64, 18i64), (1, 15, 10, 8), (0, 6, 4, 3)] {
            if avail_br >= need_br && avail_mp >= need_mp && avail_dc >= need_dc {
                return Some(json!({ "a": "brew", "id": "plunder", "dur": dur }));
            }
        }
    }
    None
}

/// Constellation board unlock point requirements (`Defs.STAR_SLOT_REQ`).
const STAR_SLOT_REQ: [i64; 4] = [0, 15, 30, 50];
/// Knight constellation board progression:
/// Slot 0 (base): `titan` (Lv1 survival+HP + free +25% HP special `sp_titan_0`)
/// Slot 1 (subclass @ 15 pts): `conqueror_berserker` (ASPD/CritDMG/DMG/HP)
/// Slot 2 (subclass @ 30 pts): `conqueror_warcaller` (Strong/DMG/Armor/CDR)
/// Slot 3 (subclass @ 50 pts): `titan_juggernaut` (Bloodmoon/Endless DR/Armor/HP)
const KNIGHT_STAR_BOARDS: [&str; 4] = [
    "titan",
    "conqueror_berserker",
    "conqueror_warcaller",
    "titan_juggernaut",
];

/// Ordered Knight constellation talent allocation: `(node_id, board_id, board_req_pts, target_rank, is_free_special)`.
const KNIGHT_TALENT_PLAN: &[(&str, &str, i64, i64, bool)] = &[
    // Slot 0: titan (15 pts + free special sp_titan_0 = +25% HP)
    ("st_titan_0_0", "titan", 0, 3, false),
    ("st_titan_0_2", "titan", 0, 3, false),
    ("st_titan_1_0", "titan", 3, 3, false),
    ("st_titan_1_2", "titan", 3, 3, false),
    ("st_titan_2_1", "titan", 6, 2, false),
    ("st_titan_3_0", "titan", 9, 1, false),
    ("sp_titan_0", "titan", 15, 1, true),
    // Slot 1: conqueror_berserker (15 pts -> total 30)
    ("st_conqueror_berserker_0_0", "conqueror_berserker", 0, 3, false),
    ("st_conqueror_berserker_0_1", "conqueror_berserker", 0, 2, false),
    ("st_conqueror_berserker_0_2", "conqueror_berserker", 0, 3, false),
    ("st_conqueror_berserker_1_0", "conqueror_berserker", 3, 3, false),
    ("st_conqueror_berserker_2_0", "conqueror_berserker", 6, 3, false),
    ("st_conqueror_berserker_2_2", "conqueror_berserker", 6, 1, false),
    // Slot 2: conqueror_warcaller (20 pts -> total 50)
    ("st_conqueror_warcaller_0_0", "conqueror_warcaller", 0, 3, false),
    ("st_conqueror_warcaller_0_1", "conqueror_warcaller", 0, 2, false),
    ("st_conqueror_warcaller_0_2", "conqueror_warcaller", 0, 3, false),
    ("st_conqueror_warcaller_1_0", "conqueror_warcaller", 3, 3, false),
    ("st_conqueror_warcaller_1_2", "conqueror_warcaller", 3, 3, false),
    ("st_conqueror_warcaller_2_0", "conqueror_warcaller", 6, 3, false),
    ("st_conqueror_warcaller_2_2", "conqueror_warcaller", 6, 3, false),
    // Slot 3: titan_juggernaut (20 pts -> total 70)
    ("st_titan_juggernaut_0_0", "titan_juggernaut", 0, 3, false),
    ("st_titan_juggernaut_0_1", "titan_juggernaut", 0, 2, false),
    ("st_titan_juggernaut_0_2", "titan_juggernaut", 0, 3, false),
    ("st_titan_juggernaut_1_0", "titan_juggernaut", 3, 3, false),
    ("st_titan_juggernaut_2_0", "titan_juggernaut", 6, 3, false),
    ("st_titan_juggernaut_2_2", "titan_juggernaut", 6, 3, false),
    ("st_titan_juggernaut_3_2", "titan_juggernaut", 9, 3, false),
];

/// Potion tier unlock level & herb mat requirements (`Defs.POTIONS` / `Defs.POTION_HERBS`).
const POTION_UPGRADE_TIERS: &[(i64, &[(&str, i64)])] = &[
    (1, &[]),
    (5, &[("bloodroot", 6)]),
    (15, &[("bloodroot", 12)]),
    (25, &[("bloodroot", 16), ("moonpetal", 5)]),
    (35, &[("bloodroot", 20), ("moonpetal", 10)]),
    (45, &[("bloodroot", 24), ("moonpetal", 14), ("duskcap", 4)]),
    (55, &[("bloodroot", 28), ("moonpetal", 18), ("duskcap", 8)]),
    (65, &[("bloodroot", 32), ("moonpetal", 22), ("duskcap", 14)]),
];

/// Knight `ironclad` Ascendancy node unlock progression (`Defs.ASC_LVL`).
const KNIGHT_IRONCLAD_NODES: &[(i64, &str)] = &[
    (20, "as_ironclad_1"),
    (30, "as_ironclad_2"),
    (40, "as_ironclad_3"),
    (55, "as_ironclad_4"),
    (70, "as_ironclad_5"),
];

fn weapon_matches_class(item: &Value, hero_cls: &str) -> bool {
    let slot = items::slot_base(item.get("slot").and_then(Value::as_str).unwrap_or(""));
    if slot != "weapon" {
        return true;
    }
    let wtype = item.get("wtype").and_then(Value::as_str).unwrap_or("");
    wtype.is_empty() || class_weapons(hero_cls).contains(&wtype)
}

fn emergency_basic_for_wtype(wtype: &str) -> Option<&'static str> {
    match wtype {
        "sword" | "greatsword" | "mace" | "spear" => Some("k_hew"),
        "bow" => Some("r_quick"),
        "staff" | "wand" => Some("m_cinder"),
        "dagger" => Some("a_fang"),
        "knuckle" => Some("mk_fist"),
        _ => None,
    }
}

fn desired_knight_skill_for_slot(slot: usize, hero_lvl: i64) -> Option<&'static str> {
    match slot {
        1 if hero_lvl >= 48 => Some("k_oath"),
        1 if hero_lvl >= 32 => Some("k_tempest"),
        1 if hero_lvl >= 18 => Some("k_tremor"),
        1 if hero_lvl >= 5 => Some("k_split"),
        2 if hero_lvl >= 38 => Some("k_stand"),
        2 if hero_lvl >= 10 => Some("k_aegis"),
        3 if hero_lvl >= 46 => Some("k_exec"),
        3 if hero_lvl >= 20 => Some("k_banner"),
        _ => None,
    }
}

fn current_slotted_skill(ledger: &DkoLedger, slot: usize) -> Option<&str> {
    ledger.st["hero"]["gems"]
        .as_array()
        .and_then(|arr| arr.get(slot))
        .and_then(|s| s.get("g"))
        .and_then(|g| g.get("sg"))
        .and_then(Value::as_str)
}

fn board_prefix_for_node(node_id: &str) -> &str {
    for &b in &[
        "conqueror_berserker",
        "conqueror_warcaller",
        "titan_juggernaut",
        "titan",
    ] {
        if node_id.starts_with(&format!("st_{b}_")) || node_id.starts_with(&format!("sp_{b}_")) {
            return b;
        }
    }
    ""
}

/// Scores a piece of equipment by real combat throughput + survivability + farming value (`mf_bp` / `xp_bp`).
pub(crate) fn item_score(item: &Value, hero_cls: &str, hero_lvl: i64) -> i64 {
    let slot = items::slot_base(item.get("slot").and_then(Value::as_str).unwrap_or(""));
    let ilvl = items::item_level(item);
    let rar = item.get("rar").and_then(Value::as_i64).unwrap_or(0);
    let shiny = i64::from(items::is_shiny(item));
    let primary_attr = class_primary(hero_cls);
    let allowed_elems = class_dmg_types(hero_cls);

    // Base score anchors item progression even when stats map is minimal.
    let mut score = ilvl.saturating_mul(12) + rar.saturating_mul(40) + shiny.saturating_mul(250);

    // Weapon base DPS dominates early-to-endgame kill cadence (`wdmg * wspd / 100`).
    if slot == "weapon" {
        let wdmg = items::stat_of(item, "wdmg").max(1);
        let wspd = items::stat_of(item, "wspd").max(80);
        score = score.saturating_add((wdmg.saturating_mul(wspd) / 100).saturating_mul(180));
    }

    if let Some(stats) = item.get("stats").and_then(Value::as_object) {
        for key in stats.keys() {
            let v = items::stat_of(item, key);
            if v <= 0 {
                continue;
            }
            let add = match key.as_str() {
                "wdmg" | "wspd" => 0, // already accounted in weapon DPS term
                "main" => v.saturating_mul(90),
                k if k == primary_attr => v.saturating_mul(90),
                "dmg_flat" => v.saturating_mul(140),
                "dmg_bp" => v.saturating_mul(18) / 10,
                "aspd_bp" => v.saturating_mul(22) / 10,
                "crit_bp" => v.saturating_mul(24) / 10,
                "critdmg_bp" => v.saturating_mul(12) / 10,
                "boss_bp" => v.saturating_mul(10) / 10,
                "basic_bp" | "strong_bp" | "special_bp" => v.saturating_mul(8) / 10,
                "hp" => v.saturating_mul(8),
                "hp_bp" => v.saturating_mul(12) / 10,
                "armor" => v.saturating_mul(5),
                "armor_bp" | "mres_bp" => v.saturating_mul(8) / 10,
                "mres" => v.saturating_mul(4),
                "dr_bp" | "bigdr_bp" => v.saturating_mul(25) / 10,
                "dodge_bp" => v.saturating_mul(10) / 10,
                "loh" | "lok" | "regen" => v.saturating_mul(6),
                "mf_bp" => v.saturating_mul(20) / 10, // Farming priority: multiplies tradable drop weights
                "xp_bp" => {
                    if hero_lvl < MAX_LEVEL {
                        v.saturating_mul(16) / 10
                    } else {
                        v.saturating_mul(5) / 10
                    }
                }
                "gf_bp" => v.saturating_mul(4) / 10,
                k if k.starts_with("dmg_") && k.ends_with("_bp") => {
                    let elem = &k[4..k.len() - 3];
                    if allowed_elems.contains(&elem) {
                        v.saturating_mul(12) / 10
                    } else {
                        0
                    }
                }
                _ => v / 10,
            };
            score = score.saturating_add(add);
        }
    }

    // Open or filled sockets add meaningful Lv30+ power.
    if let Some(soc) = item.get("soc").and_then(Value::as_array) {
        score = score.saturating_add((soc.len() as i64).saturating_mul(180));
    }
    score
}

fn charm_score(item: &Value, hero_cls: &str, hero_lvl: i64) -> i64 {
    let bid = item.get("bl").and_then(Value::as_str).unwrap_or("");
    let Some(bd) = tables().blessings.get(bid) else {
        return -1;
    };
    if !bd.cls.is_empty() && bd.cls != hero_cls {
        return -1;
    }
    let mut score = 10i64;
    for (k, v) in &bd.mods {
        let add = match k.as_str() {
            "mf_bp" => v.saturating_mul(3),
            "dmg_bp" | "aspd_bp" | "crit_bp" | "boss_bp" => v.saturating_mul(2),
            "xp_bp" => {
                if hero_lvl < MAX_LEVEL {
                    v.saturating_mul(2)
                } else {
                    *v
                }
            }
            "hp_bp" | "dr_bp" | "armor_bp" => *v,
            _ => v / 2,
        };
        score = score.saturating_add(add);
    }
    score
}

fn preferred_gem_types(hero_cls: &str, slot: &str) -> &'static [&'static str] {
    let base = items::slot_base(slot);
    if base == "weapon" {
        match hero_cls {
            "knight" | "monk" => &["diamond", "ruby", "amethyst", "topaz", "emerald", "sapphire"],
            "ranger" | "assassin" => {
                &["diamond", "emerald", "ruby", "amethyst", "topaz", "sapphire"]
            }
            _ => &["ruby", "sapphire", "topaz", "amethyst", "diamond", "emerald"],
        }
    } else if matches!(base, "ring" | "necklace") {
        &["diamond", "ruby", "sapphire", "topaz", "emerald", "amethyst"]
    } else {
        match hero_cls {
            "knight" | "monk" => &["ruby", "sapphire", "diamond", "emerald", "topaz", "amethyst"],
            "ranger" | "assassin" => {
                &["topaz", "sapphire", "diamond", "ruby", "emerald", "amethyst"]
            }
            _ => &["amethyst", "sapphire", "diamond", "ruby", "topaz", "emerald"],
        }
    }
}

fn pick_best_gem_for_slot(ledger: &DkoLedger, hero_cls: &str, slot: &str) -> Option<String> {
    let order = preferred_gem_types(hero_cls, slot);
    // Prefer highest tier available first, then class/slot type priority.
    for tier in (1..=6).rev() {
        for &ty in order {
            let gid = format!("{ty}{tier}");
            if ledger.gem_count(&gid) > 0 {
                return Some(gid);
            }
        }
    }
    None
}

fn current_slot_min_score(
    equip_obj: Option<&serde_json::Map<String, Value>>,
    slot: &str,
    hero_cls: &str,
    hero_lvl: i64,
) -> i64 {
    let base = items::slot_base(slot);
    if base == "ring" {
        let s1 = equip_obj
            .and_then(|m| m.get("ring"))
            .filter(|v| v.is_object())
            .map(|it| item_score(it, hero_cls, hero_lvl))
            .unwrap_or(-1);
        let s2 = equip_obj
            .and_then(|m| m.get("ring2"))
            .filter(|v| v.is_object())
            .map(|it| item_score(it, hero_cls, hero_lvl))
            .unwrap_or(-1);
        s1.min(s2)
    } else {
        equip_obj
            .and_then(|m| m.get(base))
            .filter(|v| v.is_object())
            .map(|it| {
                if !weapon_matches_class(it, hero_cls) {
                    // Incompatible off-class weapon disables class skills (`weapon_fits == false`):
                    // score it as -1 so ANY valid class weapon immediately replaces it.
                    -1
                } else {
                    item_score(it, hero_cls, hero_lvl)
                }
            })
            .unwrap_or(-1)
    }
}

/// Convenience wrapper for stateless tests without persistent death-cooldown tracking.
#[cfg(test)]
pub fn plan_maintenance_intents(ledger: &DkoLedger) -> Vec<Value> {
    let mut tracker = StageFarmTracker::default();
    plan_maintenance_intents_with_tracker(ledger, &mut tracker)
}

/// Plans a small, human-paced batch of deterministic local client intents (`auto`, `adv`, `goto`,
/// `endless`, `brew`, `life`, `paragon`, `gem_craft`, `gem_set`, `salvage`, `take`, `equip`,
/// `bless_equip`) to execute before the next combat window.
#[cfg(test)]
pub fn plan_maintenance_intents_with_tracker(
    ledger: &DkoLedger,
    tracker: &mut StageFarmTracker,
) -> Vec<Value> {
    plan_maintenance_intents_with_prices(
        ledger,
        tracker,
        None,
        DEFAULT_MIN_KEEP_SIGIL_MINOR,
        1,
    )
}

/// Same as `plan_maintenance_intents_with_tracker`, enriched with live Steam Market prices so
/// high-value Legendary Sigils (`>= min_keep_sigil_minor`) are preserved over 3c clutter.
pub fn plan_maintenance_intents_with_prices(
    ledger: &DkoLedger,
    tracker: &mut StageFarmTracker,
    price_snap: Option<&CachedPriceSnapshot>,
    min_keep_sigil_minor: i64,
    expected_currency: u32,
) -> Vec<Value> {
    let mut intents = Vec::new();
    let hero_cls = ledger.st["hero"]["cls"].as_str().unwrap_or("knight");
    let hero_lvl = ledger.st["hero"]["lvl"].as_i64().unwrap_or(1);
    let mut gold = ledger.st["hero"]["gold"].as_i64().unwrap_or(0);
    let phase = ledger.phase();
    let diff = ledger.difficulty();
    let cur_z = ledger.st["zone"].as_i64().unwrap_or(1).clamp(1, ZONE_COUNT);
    let cur_d = ledger.st["depth"]
        .as_i64()
        .unwrap_or(1)
        .clamp(1, DEPTHS_PER_ZONE);
    let wave = ledger.st["wave"].as_i64().unwrap_or(0);
    let total_deaths = ledger.st["stats"]["deaths"].as_i64().unwrap_or(0);
    let equip_power = total_equip_power(ledger, hero_cls, hero_lvl);
    let died_now =
        tracker.record_observation(diff, cur_z, cur_d, hero_lvl, equip_power, total_deaths);

    // 0. Always ensure Auto-Rerun (`auto=true`) is active so farming stages never idle.
    let adv_on = ledger.st.get("adv").and_then(Value::as_bool).unwrap_or(false);
    let auto_on = ledger.st.get("auto").and_then(Value::as_bool).unwrap_or(false);
    let adv_hold = ledger.st.get("adv_hold").and_then(Value::as_i64).unwrap_or(0);
    let mut adv_emitted = false;
    let mut power_upgraded = false;
    if !auto_on {
        intents.push(json!({ "a": "auto", "on": true }));
    }

    // 0b. Raise auto-potion threshold to 65% and upgrade potion tier whenever free herbs allow.
    let pot_at = ledger.st.get("pot_at").and_then(Value::as_i64).unwrap_or(50);
    if pot_at < AUTO_POTION_PCT && intents.len() < MAX_LOCAL_INTENTS_PER_WINDOW {
        intents.push(json!({ "a": "potion_at", "pct": AUTO_POTION_PCT }));
    }
    let pot_tier = ledger.st.get("pot_tier").and_then(Value::as_i64).unwrap_or(0);
    let mut potion_upgraded = false;
    let next_pot_tier = (pot_tier + 1) as usize;
    if next_pot_tier < POTION_UPGRADE_TIERS.len() && intents.len() < MAX_LOCAL_INTENTS_PER_WINDOW {
        let (req_lvl, herbs) = POTION_UPGRADE_TIERS[next_pot_tier];
        let has_herbs = herbs.iter().all(|&(mat_key, need)| {
            ledger.st["mats"]
                .get(mat_key)
                .and_then(Value::as_i64)
                .unwrap_or(0)
                >= need
        });
        if hero_lvl >= req_lvl && has_herbs {
            intents.push(json!({ "a": "potion_up" }));
            power_upgraded = true;
            potion_upgraded = true;
        }
    }

    // 0c. Constellation Talent Boards (`star_slot`) & Talent Points (`skill`) for Knight.
    //     Unlocks at Lv1 (`STAR_SLOT_REQ[0] == 0`), giving immediate +HP/+DR/+Armor/+DMG.
    if hero_cls == "knight" && intents.len() < MAX_LOCAL_INTENTS_PER_WINDOW {
        let sk_map = ledger.st["hero"]["sk"].as_object();
        let mut total_spent: i64 = 0;
        let mut board_pts: std::collections::BTreeMap<&str, i64> = std::collections::BTreeMap::new();
        if let Some(m) = sk_map {
            for (k, v) in m {
                if k.starts_with("sp_") {
                    continue; // Free specials do not consume talent points
                }
                let r = v.as_i64().unwrap_or(0).max(0);
                total_spent += r;
                let b = board_prefix_for_node(k);
                if !b.is_empty() {
                    *board_pts.entry(b).or_insert(0) += r;
                }
            }
        }
        let mut slotted_boards: Vec<String> = ledger.st["hero"]["stars"]
            .as_array()
            .map(|a| {
                a.iter()
                    .map(|v| v.as_str().unwrap_or("").to_string())
                    .collect()
            })
            .unwrap_or_else(|| vec![String::new(); 4]);
        while slotted_boards.len() < 4 {
            slotted_boards.push(String::new());
        }
        for (idx, &want_board) in KNIGHT_STAR_BOARDS.iter().enumerate() {
            if intents.len() >= MAX_LOCAL_INTENTS_PER_WINDOW {
                break;
            }
            if total_spent >= STAR_SLOT_REQ[idx]
                && slotted_boards[idx].is_empty()
                && !slotted_boards.iter().any(|b| b == want_board)
            {
                intents.push(json!({ "a": "star_slot", "idx": idx as i64, "to": want_board }));
                slotted_boards[idx] = want_board.to_string();
                break; // Slot one board per window
            }
        }

        let mut free_sk = (hero_lvl - total_spent).max(0);
        let mut planned_sk = 0usize;
        let mut local_ranks: std::collections::BTreeMap<&str, i64> = std::collections::BTreeMap::new();
        for &(node_id, board_id, req_pts, target_rank, is_special) in KNIGHT_TALENT_PLAN {
            if planned_sk >= MAX_TALENT_POINTS_PER_WINDOW
                || intents.len() >= MAX_LOCAL_INTENTS_PER_WINDOW
            {
                break;
            }
            if !slotted_boards.iter().any(|b| b == board_id) {
                continue;
            }
            let base_rank = sk_map
                .and_then(|m| m.get(node_id))
                .and_then(Value::as_i64)
                .unwrap_or(0);
            let cur_rank = base_rank + local_ranks.get(node_id).copied().unwrap_or(0);
            if cur_rank >= target_rank {
                continue;
            }
            let b_pts = board_pts.get(board_id).copied().unwrap_or(0);
            if b_pts < req_pts {
                continue;
            }
            if !is_special && free_sk < 1 {
                continue;
            }
            intents.push(json!({ "a": "skill", "id": node_id }));
            *local_ranks.entry(node_id).or_insert(0) += 1;
            if !is_special {
                free_sk -= 1;
                *board_pts.entry(board_id).or_insert(0) += 1;
            }
            planned_sk += 1;
            power_upgraded = true;
        }
    }

    // 0d. Active Knight Skill Stones (`stone_get` with `slot`, unlocks at Lv5 / Lv10 / Lv20).
    //     Also self-heals Slot 0 if a hero somehow holds an off-class weapon (e.g. bow/staff/dagger/knuckle)
    //     with no class weapon in bag: temporarily slots the matching Lv1 basic skill until a Knight weapon
    //     drops, then restores `k_hew` immediately once a valid Knight weapon is equipped.
    if hero_cls == "knight" && intents.len() < MAX_LOCAL_INTENTS_PER_WINDOW {
        let cur_wep = ledger.st["hero"]["equip"]
            .get("weapon")
            .filter(|v| v.is_object());
        let cur_wtype = cur_wep
            .and_then(|w| w.get("wtype"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let has_valid_knight_wep_in_inv = ledger.st["inv"]
            .as_array()
            .is_some_and(|arr| {
                arr.iter().any(|it| {
                    items::slot_base(it.get("slot").and_then(Value::as_str).unwrap_or(""))
                        == "weapon"
                        && weapon_matches_class(it, hero_cls)
                        && items::equip_error(it, hero_cls, hero_lvl).is_empty()
                        && !items::steam_tradable(it)
                })
            });
        let want_slot0 = if cur_wep.is_some_and(|w| !weapon_matches_class(w, hero_cls))
            && !has_valid_knight_wep_in_inv
        {
            emergency_basic_for_wtype(cur_wtype)
        } else {
            Some("k_hew")
        };
        let mut stone_planned = false;
        if let Some(want0) = want_slot0 {
            if current_slotted_skill(ledger, 0) != Some(want0) {
                intents.push(json!({ "a": "stone_get", "id": want0, "slot": 0i64 }));
                power_upgraded = true;
                stone_planned = true;
            }
        }
        if !stone_planned {
            for slot in [1usize, 2, 3] {
                if let Some(want_skill) = desired_knight_skill_for_slot(slot, hero_lvl) {
                    if current_slotted_skill(ledger, slot) != Some(want_skill) {
                        intents
                            .push(json!({ "a": "stone_get", "id": want_skill, "slot": slot as i64 }));
                        power_upgraded = true;
                        break; // One skill slot update per window
                    }
                }
            }
        }
    }

    // 0e. Knight Ascendancy (`ironclad` at Lv10+, nodes at Lv20/30/40/55/70).
    if hero_cls == "knight" && hero_lvl >= 10 && intents.len() < MAX_LOCAL_INTENTS_PER_WINDOW {
        let cur_asc = ledger.st["hero"]["asc"].as_str().unwrap_or("");
        if cur_asc.is_empty() {
            intents.push(json!({ "a": "asc", "to": "ironclad" }));
            power_upgraded = true;
        } else if cur_asc == "ironclad" {
            let owned_an: Vec<&str> = ledger.st["hero"]["an"]
                .as_array()
                .map(|a| a.iter().filter_map(Value::as_str).collect())
                .unwrap_or_default();
            for &(req_lvl, node_id) in KNIGHT_IRONCLAD_NODES {
                if hero_lvl >= req_lvl && !owned_an.contains(&node_id) {
                    intents.push(json!({ "a": "asc_node", "id": node_id, "on": true }));
                    power_upgraded = true;
                    break;
                }
            }
        }
    }

    // 1. Automatic difficulty progression, Endless transition, and adaptive D4/D6/D7 stage farming.
    let mut transitioned_tier = false;
    if intents.len() < MAX_LOCAL_INTENTS_PER_WINDOW
        && !ledger.is_uber()
        && matches!(phase, "travel" | "done" | "nokey")
    {
        if !ledger.is_endless() && ledger.endless_open() {
            let target = ledger.endless_pick_max().max(1);
            intents.push(json!({ "a": "endless", "n": target }));
            transitioned_tier = true;
        } else if !ledger.is_endless()
            && diff < 2
            && ledger.diff_open(diff + 1)
            && !tracker.is_blocked(diff + 1, 1, 1, hero_lvl, equip_power)
        {
            intents.push(json!({
                "a": "goto",
                "zone": 1,
                "depth": 1,
                "diff": diff + 1
            }));
            transitioned_tier = true;
        }
    }

    let cur_lv1 = enemy_levels(cur_z, cur_d, diff)[1];
    let cur_overleveled =
        diff == 0 && !ledger.is_endless() && cur_lv1 > hero_lvl + MAX_NORMAL_OVERLEVEL_GAP + 1;
    let cur_blocked = tracker.is_blocked(diff, cur_z, cur_d, hero_lvl, equip_power);
    let cur_missing_key = ledger.key_blocked();
    let in_paid_key_run = stage_needs_key(cur_z, cur_d)
        && matches!(phase, "travel" | "fight")
        && !died_now
        && !cur_overleveled
        && !cur_blocked;
    let mut want_adv_final = true;

    if !transitioned_tier && !ledger.is_uber() && !ledger.is_endless() {
        let (tgt_z, tgt_d, want_adv) =
            choose_adaptive_stage_target(ledger, tracker, diff, hero_lvl, equip_power);
        want_adv_final = want_adv;
        if adv_on != want_adv && intents.len() < MAX_LOCAL_INTENTS_PER_WINDOW {
            intents.push(json!({ "a": "adv", "on": want_adv }));
            adv_emitted = true;
        }
        let need_goto = tgt_z != cur_z || tgt_d != cur_d;
        // Never abort an active paid D7 Boss run to retreat back to an earlier depth in the same zone
        // (keys are deducted on entry inside `_restart_depth`, so `keys == 0` mid-run is completely normal).
        let aborting_paid_key_retreat =
            in_paid_key_run && (tgt_z < cur_z || (tgt_z == cur_z && tgt_d < cur_d));
        let safe_switch = !aborting_paid_key_retreat
            && (died_now
                || matches!(phase, "done" | "dead" | "nokey")
                || wave <= 1
                || cur_overleveled
                || cur_blocked
                || cur_missing_key);
        if need_goto && safe_switch && intents.len() < MAX_LOCAL_INTENTS_PER_WINDOW {
            intents.push(json!({
                "a": "goto",
                "zone": tgt_z,
                "depth": tgt_d,
                "diff": diff
            }));
        }
    } else if !transitioned_tier && ledger.is_endless() && !adv_on && intents.len() < MAX_LOCAL_INTENTS_PER_WINDOW {
        intents.push(json!({ "a": "adv", "on": true }));
        adv_emitted = true;
    }

    // 1b. Free-herb elixir (`insight` +5% XP while leveling, `plunder` +5% MF at Lv70+)
    //     strictly on safe zero-death farm stages after reserving potion upgrade herbs.
    if intents.len() < MAX_LOCAL_INTENTS_PER_WINDOW
        && !died_now
        && phase != "dead"
        && !cur_blocked
        && !cur_overleveled
    {
        if let Some(brew_intent) =
            plan_free_elixir_brew(ledger, hero_lvl, pot_tier, potion_upgraded)
        {
            intents.push(brew_intent);
        }
    }

    // 2. Account-wide Life Tree investment: `ls0` (Campfire) -> `ls6` (Overflow Bags) -> cheapest unlocked.
    let mut life_planned = 0usize;
    let t = tables();
    let mut planned_life_ids: Vec<&str> = Vec::new();
    while life_planned < MAX_LIFE_NODES_PER_WINDOW && intents.len() < MAX_LOCAL_INTENTS_PER_WINDOW {
        let mut pick: Option<(&str, i64)> = None;
        for &priority_id in ["ls0", LIFE_PACK_FIRST].iter() {
            if !planned_life_ids.contains(&priority_id)
                && ledger.life_error(priority_id).is_empty()
                && t.life_nodes.get(priority_id).is_some_and(|n| gold >= n.cost)
            {
                pick = Some((priority_id, t.life_nodes[priority_id].cost));
                break;
            }
        }
        if pick.is_none() {
            // Pick the lowest-cost currently learnable node so MF/XP/GF/Pack nodes unlock ASAP.
            for &id in &LIFE_KEYS {
                if planned_life_ids.contains(&id) || !ledger.life_error(id).is_empty() {
                    continue;
                }
                if let Some(node) = t.life_nodes.get(id) {
                    if gold >= node.cost && pick.is_none_or(|(_, c)| node.cost < c) {
                        pick = Some((id, node.cost));
                    }
                }
            }
        }
        let Some((id, cost)) = pick else {
            break;
        };
        gold -= cost;
        planned_life_ids.push(id);
        intents.push(json!({ "a": "life", "id": id }));
        life_planned += 1;
    }

    // 3. Lv70+ Zenith (`paragon`) allocation: aspd(50) -> crit(to 70% cap) -> critdmg(100) -> main.
    let free_pg = ledger.paragon_points_free();
    if free_pg > 0 && intents.len() < MAX_LOCAL_INTENTS_PER_WINDOW {
        let aspd_need = (50 - ledger.paragon_rank("aspd")).max(0);
        let crit_gap_bp = (CAP_CRIT_BP - ledger.hs.crit_bp).max(0);
        let crit_need = (crit_gap_bp + 9) / 10; // +10 bp per point
        let critdmg_need = (100 - ledger.paragon_rank("critdmg")).max(0);
        let (pg_key, pg_n) = if aspd_need > 0 {
            ("aspd", free_pg.min(aspd_need))
        } else if crit_need > 0 {
            ("crit", free_pg.min(crit_need))
        } else if critdmg_need > 0 {
            ("critdmg", free_pg.min(critdmg_need))
        } else {
            ("main", free_pg)
        };
        if pg_n > 0 && ledger.paragon_error(pg_key, pg_n).is_empty() {
            intents.push(json!({ "a": "paragon", "id": pg_key, "n": pg_n }));
        }
    }

    // 4. Gem crafting (10 -> 1 next tier when gold has 3x buffer) & socketing into equipped gear.
    if intents.len() < MAX_LOCAL_INTENTS_PER_WINDOW {
        if let Some(gems_map) = ledger.st["gems"].as_object() {
            let mut craft_pick: Option<(String, i64)> = None;
            for (gid, cnt_v) in gems_map {
                let cnt = cnt_v.as_i64().unwrap_or(0);
                if cnt < GEM_CRAFT_COUNT {
                    continue;
                }
                if let Some((ty, tier)) = gem_info(gid) {
                    if tier < 6 {
                        let cost = GEM_CRAFT_GOLD[(tier - 1) as usize];
                        if gold >= cost.saturating_mul(3) {
                            craft_pick = Some((format!("{ty}{}", tier + 1), cost));
                            break;
                        }
                    }
                }
            }
            if let Some((target_gem, _cost)) = craft_pick {
                intents.push(json!({ "a": "gem_craft", "gem": target_gem, "n": 1 }));
            }
        }
    }
    if intents.len() < MAX_LOCAL_INTENTS_PER_WINDOW {
        if let Some(equip_obj) = ledger.st["hero"]["equip"].as_object() {
            for slot in ["weapon", "chest", "pants", "helm", "necklace", "ring", "ring2"] {
                let Some(item) = equip_obj.get(slot).filter(|v| v.is_object()) else {
                    continue;
                };
                if items::corrupted(item) || items::free_socket(item).is_none() {
                    continue;
                }
                if let Some(best_gem) = pick_best_gem_for_slot(ledger, hero_cls, slot) {
                    intents.push(json!({ "a": "gem_set", "slot": slot, "gem": best_gem }));
                    break; // One socket per window keeps pacing organic.
                }
            }
        }
    }

    let inv_cap = ledger.inv_cap();
    let inv = ledger.st["inv"].as_array().cloned().unwrap_or_default();
    let loot = ledger.st["loot"].as_array().cloned().unwrap_or_default();
    let equip_obj = ledger.st["hero"]["equip"].as_object();
    let mut inv_len = inv.len();

    // 5. Equip strictly better non-tradable gear upgrades from `inv` FIRST (highest delta, 1 per window),
    //    so proactive auto-salvage below never touches an incoming upgrade.
    let mut equipped_upgrade_id: Option<i64> = None;
    if intents.len() < MAX_LOCAL_INTENTS_PER_WINDOW {
        let mut best_upgrade: Option<(i64, i64)> = None; // (delta, item_id)
        for item in &inv {
            let slot = item.get("slot").and_then(Value::as_str).unwrap_or("");
            if !items::is_gear_slot(slot) {
                continue;
            }
            if !items::equip_error(item, hero_cls, hero_lvl).is_empty() {
                continue;
            }
            // Never auto-equip off-class weapons (e.g. bow/staff/wand/dagger/knuckle on a Knight):
            // `Sim.weapon_fits()` disables all class abilities if `wtype` mismatches!
            if !weapon_matches_class(item, hero_cls) {
                continue;
            }
            // Never auto-equip Steam-tradable assets (e.g. Kon / Mythic blanks): preserve them
            // intact in inventory for valuation / Steam export.
            if items::steam_tradable(item) {
                continue;
            }
            let cur_score = current_slot_min_score(equip_obj, slot, hero_cls, hero_lvl);
            let delta = item_score(item, hero_cls, hero_lvl) - cur_score;
            if delta > 0 {
                if let Some(id) = item.get("id").and_then(Value::as_i64) {
                    if best_upgrade.is_none_or(|(best_d, _)| delta > best_d) {
                        best_upgrade = Some((delta, id));
                    }
                }
            }
        }
        if let Some((_, id)) = best_upgrade {
            intents.push(json!({ "a": "equip", "id": id }));
            equipped_upgrade_id = Some(id);
            power_upgraded = true;
        }
    }

    // 6. Proactive auto-salvage EVERY window (keeps bag clean instead of waiting until 85% full):
    //    - Strictly protects locked, tradable, steam_tradable, fixed, Kon, blank, sigil-bound,
    //      upgraded (`up > 0`), Legendary+ (`rar >= 3`), the upgrade scheduled in Step 5, and
    //      usable/future valid upgrades. Low-rarity Shiny (`sh: true`) & GA gear are NOT kept.
    //    - Pass 1: Common/Uncommon (`rar <= 1`) inferior or off-class gear.
    //    - Pass 2: `rar == 2` Rare gear that is off-class or strictly inferior (`<= current_slot_min_score`).
    //    - Pass 3 (pressure fallback when free slots < 8): salvage remaining non-protected `rar <= 2`
    //      gear (including higher-req_lvl future blues) lowest-score first until >= 12 free slots.
    let mut handled_ids: Vec<i64> = Vec::new();
    if let Some(id) = equipped_upgrade_id {
        handled_ids.push(id);
    }
    let salvage_budget = if inv_len.saturating_add(8) > inv_cap {
        MAX_SALVAGE_PER_WINDOW.max(12)
    } else {
        MAX_SALVAGE_PER_WINDOW
    };
    let is_salvageable_gear = |item: &Value| -> bool {
        let locked = item.get("lock").and_then(Value::as_bool).unwrap_or(false);
        let up = item.get("up").and_then(Value::as_i64).unwrap_or(0);
        let slot = item.get("slot").and_then(Value::as_str).unwrap_or("");
        !locked
            && up == 0
            && items::bound_sigil(item).is_empty()
            && items::is_gear_slot(slot)
            && !items::steam_tradable(item)
            && !items::tradable(item)
            && !items::is_fixed(item)
            && !items::is_kon(item)
            && !items::is_blank(item)
    };
    {
        let mut salvaged_count = 0usize;
        for pass in 0..2 {
            for item in &inv {
                if intents.len() >= MAX_LOCAL_INTENTS_PER_WINDOW
                    || salvaged_count >= salvage_budget
                {
                    break;
                }
                let Some(id) = item.get("id").and_then(Value::as_i64) else {
                    continue;
                };
                if handled_ids.contains(&id) || !is_salvageable_gear(item) {
                    continue;
                }
                let rar = item.get("rar").and_then(Value::as_i64).unwrap_or(0);
                let slot = item.get("slot").and_then(Value::as_str).unwrap_or("");
                let req_lvl = item.get("ilvl").and_then(Value::as_i64).unwrap_or(0);
                let cur_score = current_slot_min_score(equip_obj, slot, hero_cls, hero_lvl);
                let is_inferior_or_offclass = !weapon_matches_class(item, hero_cls)
                    || item_score(item, hero_cls, hero_lvl) <= cur_score;
                let ok_this_pass = if pass == 0 {
                    rar <= 1 && (is_inferior_or_offclass || req_lvl <= hero_lvl)
                } else {
                    rar == 2
                        && (!weapon_matches_class(item, hero_cls)
                            || (req_lvl <= hero_lvl && is_inferior_or_offclass))
                };
                if ok_this_pass {
                    intents.push(json!({ "a": "salvage", "id": id }));
                    handled_ids.push(id);
                    salvaged_count += 1;
                    inv_len = inv_len.saturating_sub(1);
                }
            }
        }
        // Pass 3: pressure fallback when bag has < 8 free slots.
        if inv_len.saturating_add(8) > inv_cap
            && intents.len() < MAX_LOCAL_INTENTS_PER_WINDOW
            && salvaged_count < salvage_budget
        {
            let mut extra: Vec<(i64, i64, i64)> = inv
                .iter()
                .filter_map(|item| {
                    let id = item.get("id").and_then(Value::as_i64)?;
                    if handled_ids.contains(&id) || !is_salvageable_gear(item) {
                        return None;
                    }
                    let rar = item.get("rar").and_then(Value::as_i64).unwrap_or(0);
                    if rar > 2 {
                        return None;
                    }
                    Some((rar, item_score(item, hero_cls, hero_lvl), id))
                })
                .collect();
            extra.sort_by_key(|&(rar, sc, id)| (rar, sc, id));
            for (_rar, _sc, id) in extra {
                if inv_len.saturating_add(12) <= inv_cap
                    || intents.len() >= MAX_LOCAL_INTENTS_PER_WINDOW
                    || salvaged_count >= salvage_budget
                {
                    break;
                }
                intents.push(json!({ "a": "salvage", "id": id }));
                handled_ids.push(id);
                salvaged_count += 1;
                inv_len = inv_len.saturating_sub(1);
            }
        }
    }

    // 6a. Temporarily wear low-rarity non-binding Rare Charms (`rar <= 2`) in empty unlocked Charm slots
    //     BEFORE selling surplus blue charms in Step 6b. Never auto-wear Legendary+ Charms (`rar >= 3`).
    let open_bless = ledger.bless_slots();
    let mut empty_bless_slots = ledger.st["hero"]["bless"]
        .as_array()
        .map(|arr| arr.iter().take(open_bless).filter(|v| v.is_null()).count())
        .unwrap_or(0);
    if open_bless > 0 && empty_bless_slots > 0 && intents.len() < MAX_LOCAL_INTENTS_PER_WINDOW {
        let mut best_charm: Option<(i64, i64)> = None;
        for item in &inv {
            if !items::is_bless(item) {
                continue;
            }
            let Some(id) = item.get("id").and_then(Value::as_i64) else {
                continue;
            };
            if handled_ids.contains(&id) {
                continue;
            }
            let rar = item.get("rar").and_then(Value::as_i64).unwrap_or(0);
            let locked = item.get("lock").and_then(Value::as_bool).unwrap_or(false);
            if rar > 2 || locked {
                continue;
            }
            let bid = item.get("bl").and_then(Value::as_str).unwrap_or("");
            if bid.is_empty() || ledger.bless_slot_of(bid).is_some() {
                continue;
            }
            let sc = charm_score(item, hero_cls, hero_lvl);
            if sc > 0 && best_charm.is_none_or(|(best_s, _)| sc > best_s) {
                best_charm = Some((sc, id));
            }
        }
        if let Some((_, id)) = best_charm {
            intents.push(json!({ "a": "bless_equip", "id": id }));
            handled_ids.push(id);
            empty_bless_slots = empty_bless_slots.saturating_sub(1);
            inv_len = inv_len.saturating_sub(1);
        }
    }

    // 6b. Bag & free-stash hygiene (prevents 40/40 bag lockup & `loot` overflow drop loss):
    //     1) Open low-tier pouches (`rar <= 3`, e.g. 3c 25k/100k gold bags) for gold/mats; keep `rar >= 4` pouches.
    //     2) Sell surplus blue charms (`bless`, `rar <= 2`) once all unlocked charm slots are filled.
    //     3) Stash high-value assets into free 40-slot stash (Stones/Pets/Mythics/KON/LegCharms/HighPouches first;
    //        reserve 6 stash slots so common 3c sigils can never crowd out treasures).
    //     4) Fallback: if free bag slots < 12, sell lowest-value common `rar == 3` Legendary Sigils
    //        (strictly protecting `rar >= 4` sigils and any sigil priced `>= min_keep_sigil_minor`).
    {
        let mut hygiene_count = 0usize;
        let lookup_sigil_price = |item: &Value| -> Option<i64> {
            let snap = price_snap?;
            if let Some(name) = item
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                if let Some(p) = snap.lookup_lowest_minor(
                    name,
                    dko_protocol::constants::DKO_STEAM_APP_ID,
                    expected_currency,
                    PRICE_SNAPSHOT_MAX_AGE_MS,
                ) {
                    return Some(p);
                }
            }
            let sig = item.get("sig").and_then(Value::as_str).unwrap_or("").trim();
            if sig.is_empty() {
                return None;
            }
            let title = sig
                .split('_')
                .filter(|w| !w.is_empty())
                .map(|w| {
                    let mut chars = w.chars();
                    match chars.next() {
                        Some(first) => format!("{}{}", first.to_uppercase(), chars.as_str()),
                        None => String::new(),
                    }
                })
                .collect::<Vec<_>>()
                .join(" ");
            let hash_name = format!("{title} Sigil");
            snap.lookup_lowest_minor(
                &hash_name,
                dko_protocol::constants::DKO_STEAM_APP_ID,
                expected_currency,
                PRICE_SNAPSHOT_MAX_AGE_MS,
            )
        };

        // 6b-1: Open low-tier (`rar <= 3`) pouches in `inv` (3c market clutter -> instant gold/mats).
        for item in &inv {
            if intents.len() >= MAX_LOCAL_INTENTS_PER_WINDOW
                || hygiene_count >= MAX_BAG_HYGIENE_PER_WINDOW
            {
                break;
            }
            let Some(id) = item.get("id").and_then(Value::as_i64) else {
                continue;
            };
            if handled_ids.contains(&id) || !items::is_pouch(item) {
                continue;
            }
            let rar = item.get("rar").and_then(Value::as_i64).unwrap_or(0);
            if rar <= 3 && ledger.pouch_can_open(item) {
                intents.push(json!({ "a": "pouch_open", "id": id }));
                handled_ids.push(id);
                hygiene_count += 1;
                inv_len = inv_len.saturating_sub(1);
            }
        }

        // 6b-2: Sell surplus Rare Charms (`rar <= 2`) when no unlocked Charm slot is empty.
        if empty_bless_slots == 0 {
            for item in &inv {
                if intents.len() >= MAX_LOCAL_INTENTS_PER_WINDOW
                    || hygiene_count >= MAX_BAG_HYGIENE_PER_WINDOW
                {
                    break;
                }
                let Some(id) = item.get("id").and_then(Value::as_i64) else {
                    continue;
                };
                if handled_ids.contains(&id) || !items::is_bless(item) {
                    continue;
                }
                let rar = item.get("rar").and_then(Value::as_i64).unwrap_or(0);
                let locked = item.get("lock").and_then(Value::as_bool).unwrap_or(false);
                if rar <= 2 && !locked {
                    intents.push(json!({ "a": "sell", "id": id }));
                    handled_ids.push(id);
                    hygiene_count += 1;
                    inv_len = inv_len.saturating_sub(1);
                }
            }
        }

        // 6b-3: Stash high-value assets into free general stash (priority tier DESC) whenever
        //       bag free space drops below `INV_STASH_TRIGGER_FREE_SLOTS` (20 free slots),
        //       keeping light bags untouched for Steam export while preventing 40/40 lockup.
        let mut stash_free = ledger.stash_cap().saturating_sub(ledger.stash_gear_len());
        if inv_cap.saturating_sub(inv_len) < INV_STASH_TRIGGER_FREE_SLOTS
            && stash_free > 0
            && intents.len() < MAX_LOCAL_INTENTS_PER_WINDOW
            && hygiene_count < MAX_BAG_HYGIENE_PER_WINDOW
        {
            let mut stash_cands: Vec<(u8, i64, i64)> = Vec::new(); // (tier, price_or_rar, id)
            for item in &inv {
                let Some(id) = item.get("id").and_then(Value::as_i64) else {
                    continue;
                };
                if handled_ids.contains(&id)
                    || item.get("lock").and_then(Value::as_bool).unwrap_or(false)
                {
                    continue;
                }
                let rar = item.get("rar").and_then(Value::as_i64).unwrap_or(0);
                let gq = item.get("gq").and_then(Value::as_i64).unwrap_or(0);
                let ancient = item.get("ancient").and_then(Value::as_bool).unwrap_or(false);
                let tier = if items::is_support(item)
                    || (items::is_stone(item) && gq > 0)
                    || items::is_minion(item)
                    || rar >= 4
                    || ancient
                    || items::is_blank(item)
                {
                    4
                } else if (items::is_bless(item) && rar >= 3)
                    || items::is_kon(item)
                    || (items::is_pouch(item) && rar >= 4)
                {
                    3
                } else if items::is_sigil(item) && rar == 3 {
                    let p = lookup_sigil_price(item).unwrap_or(0);
                    if min_keep_sigil_minor > 0 && p >= min_keep_sigil_minor {
                        2
                    } else {
                        1
                    }
                } else {
                    0
                };
                if tier > 0 {
                    let score = if items::is_sigil(item) {
                        lookup_sigil_price(item).unwrap_or(rar)
                    } else {
                        rar
                    };
                    stash_cands.push((tier, score, id));
                }
            }
            stash_cands.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)).then_with(|| a.2.cmp(&b.2)));
            for (tier, _score, id) in stash_cands {
                if inv_cap.saturating_sub(inv_len) >= INV_STASH_TRIGGER_FREE_SLOTS
                    || intents.len() >= MAX_LOCAL_INTENTS_PER_WINDOW
                    || hygiene_count >= MAX_BAG_HYGIENE_PER_WINDOW
                    || stash_free == 0
                {
                    break;
                }
                // Reserve emergency stash slots for Tier 2..=4 treasures so 3c sigils cannot fill stash.
                if tier == 1 && stash_free <= STASH_TREASURE_RESERVE_SLOTS {
                    continue;
                }
                intents.push(json!({ "a": "stash", "id": id }));
                handled_ids.push(id);
                hygiene_count += 1;
                stash_free = stash_free.saturating_sub(1);
                inv_len = inv_len.saturating_sub(1);
            }
        }

        // 6b-4: Fallback sell lowest-value common `rar == 3` Legendary Sigils when bag free slots < 12.
        if inv_cap.saturating_sub(inv_len) < INV_TARGET_FREE_SLOTS
            && intents.len() < MAX_LOCAL_INTENTS_PER_WINDOW
            && hygiene_count < MAX_BAG_HYGIENE_PER_WINDOW
        {
            let mut sigil_sell_cands: Vec<(i64, i64)> = Vec::new(); // (est_price, id)
            for item in &inv {
                let Some(id) = item.get("id").and_then(Value::as_i64) else {
                    continue;
                };
                if handled_ids.contains(&id)
                    || !items::is_sigil(item)
                    || item.get("lock").and_then(Value::as_bool).unwrap_or(false)
                {
                    continue;
                }
                let rar = item.get("rar").and_then(Value::as_i64).unwrap_or(0);
                if rar != 3 {
                    continue; // Strictly never sell Mythic/Primal (`rar >= 4`) sigils.
                }
                let est = lookup_sigil_price(item);
                if min_keep_sigil_minor > 0 && est.is_some_and(|p| p >= min_keep_sigil_minor) {
                    continue; // Protect valuable Legendary Sigils (`>= 10c`).
                }
                sigil_sell_cands.push((est.unwrap_or(i64::MAX), id));
            }
            sigil_sell_cands.sort_by_key(|&(p, id)| (p, id));
            for (_p, id) in sigil_sell_cands {
                if inv_cap.saturating_sub(inv_len) >= INV_TARGET_FREE_SLOTS
                    || intents.len() >= MAX_LOCAL_INTENTS_PER_WINDOW
                    || hygiene_count >= MAX_BAG_HYGIENE_PER_WINDOW
                {
                    break;
                }
                intents.push(json!({ "a": "sell", "id": id }));
                handled_ids.push(id);
                hygiene_count += 1;
                inv_len = inv_len.saturating_sub(1);
            }
        }
    }

    // 7. Pick up loot drops (steam_tradable & higher rarity first) while bag has space.
    if !loot.is_empty() && inv_len < inv_cap {
        let mut sorted_loot = loot;
        sorted_loot.sort_by(|a, b| {
            let ta = items::steam_tradable(a);
            let tb = items::steam_tradable(b);
            let ra = a.get("rar").and_then(Value::as_i64).unwrap_or(0);
            let rb = b.get("rar").and_then(Value::as_i64).unwrap_or(0);
            tb.cmp(&ta).then_with(|| rb.cmp(&ra))
        });
        for item in &sorted_loot {
            if intents.len() >= MAX_LOCAL_INTENTS_PER_WINDOW || inv_len >= inv_cap {
                break;
            }
            if let Some(id) = item.get("id").and_then(Value::as_i64) {
                intents.push(json!({ "a": "take", "id": id }));
                inv_len += 1;
            }
        }
    }

    // 7b. Break out of stale retreat locks (`adv_hold`) once the hero receives a real power-up
    //     or has out-leveled Z1-D1 (`Lv >= 3` stuck with `adv_hold >= 4`), only when pushing (`want_adv_final`).
    if want_adv_final && !adv_emitted && adv_hold > 0 && intents.len() < MAX_LOCAL_INTENTS_PER_WINDOW
    {
        if power_upgraded || (cur_z == 1 && cur_d == 1 && hero_lvl >= 3 && adv_hold >= 4) {
            intents.push(json!({ "a": "adv", "on": true }));
        }
    }

    intents
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExportCandidate {
    pub item_id: i64,
    pub market_hash_name: String,
    pub rarity: i64,
    pub est_lowest_minor: Option<i64>,
}

/// Selects at most ONE high-value Steam-tradable item from `inv` for `POST /op` (`auction_upload`).
///
/// Fail-Closed guards:
/// - Requires `shop_market_license == true` and `market_enabled == true`.
/// - Checks `auction.list.len() < AUCTION_MAX - 2` headroom.
/// - Requires `items::steam_tradable(item)`, `!locked`, and `nc.hold_left_secs == 0`.
/// - When `min_export_value_minor > 0`, requires a fresh price hit >= floor in `price_snap`.
#[allow(clippy::too_many_arguments)]
pub fn select_steam_export_candidate(
    ledger: &DkoLedger,
    nc: &NetClientState,
    now_unix_s: i64,
    market_enabled: bool,
    shop_market_license: bool,
    min_export_value_minor: i64,
    expected_currency: u32,
    price_snap: &CachedPriceSnapshot,
) -> Option<ExportCandidate> {
    if !market_enabled || !shop_market_license {
        return None;
    }
    let active_list_len = ledger.st["auction"]["list"]
        .as_array()
        .map(Vec::len)
        .unwrap_or(0);
    if active_list_len >= AUCTION_MAX.saturating_sub(2) {
        return None;
    }

    let inv = ledger.st["inv"].as_array()?;
    let mut best: Option<ExportCandidate> = None;

    for item in inv {
        let Some(item_id) = item.get("id").and_then(Value::as_i64) else {
            continue;
        };
        if item.get("lock").and_then(Value::as_bool).unwrap_or(false) {
            continue;
        }
        if !items::steam_tradable(item) {
            continue;
        }
        if nc.hold_left_secs(&item_id.to_string(), now_unix_s) > 0 {
            continue;
        }
        let name = item
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| items::game_id(item));
        let rarity = item.get("rar").and_then(Value::as_i64).unwrap_or(0);
        let est_lowest_minor = price_snap.lookup_lowest_minor(
            &name,
            dko_protocol::constants::DKO_STEAM_APP_ID,
            expected_currency,
            PRICE_SNAPSHOT_MAX_AGE_MS,
        );
        if min_export_value_minor > 0 {
            match est_lowest_minor {
                Some(v) if v >= min_export_value_minor => {}
                _ => continue,
            }
        }
        let cand = ExportCandidate {
            item_id,
            market_hash_name: name,
            rarity,
            est_lowest_minor,
        };
        let better = match &best {
            None => true,
            Some(prev) => {
                (cand.est_lowest_minor.unwrap_or(0), cand.rarity)
                    > (prev.est_lowest_minor.unwrap_or(0), prev.rarity)
            }
        };
        if better {
            best = Some(cand);
        }
    }

    best
}

/// Extracts `(iid, optional_name)` pairs from `state["auction"]["list"]` for SteamHub market handoff.
pub fn extract_auction_list_iids(state: &Value) -> Vec<(String, Option<String>)> {
    let mut out = Vec::new();
    let Some(list) = state
        .get("auction")
        .and_then(|a| a.get("list"))
        .and_then(Value::as_array)
    else {
        return out;
    };
    for entry in list {
        let Some(iid) = entry
            .get("iid")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let hash_name = entry
            .get("item")
            .and_then(|it| it.get("name"))
            .and_then(Value::as_str)
            .or_else(|| entry.get("name").and_then(Value::as_str))
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        out.push((iid.to_string(), hash_name));
    }
    out
}

/// Inspects `AuthSessionResponse.shop` to determine `(stars, has_market_license)`.
/// Supports both Godot's `ShopData` schema (`market: 1` / `sup: 1`) and nested `unlocks` schema.
pub fn parse_shop_license(shop: &Value) -> (i64, bool) {
    let inner = shop
        .get("shop")
        .filter(|v| v.is_object())
        .unwrap_or(shop);
    let stars = inner
        .get("stars")
        .and_then(dko_protocol::json_as_i64)
        .unwrap_or(0);
    let flag_on = |v: Option<&Value>| {
        v.is_some_and(|x| {
            x.as_bool().unwrap_or(false) || dko_protocol::json_as_i64(x).unwrap_or(0) > 0
        })
    };
    let unlocks = inner.get("unlocks");
    let has_market = flag_on(inner.get("market"))
        || flag_on(inner.get("sup"))
        || flag_on(unlocks.and_then(|u| u.get("market")))
        || flag_on(unlocks.and_then(|u| u.get("supporter")));
    (stars, has_market)
}
