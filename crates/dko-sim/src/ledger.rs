//! Deterministic Dungekon Online Ledger Economy Engine (`Sim` ledger replay mode).
//!
//! Matches `core/sim.gdc` (`ledger_at`, `claim`, `_spawn_wave`, `_make_enemy`, `_kill`,
//! `_wave_loot`, `_wave_cleared`, `_gain_xp`, `_add_gold`, `_ability_xp`, `_best_kill`,
//! `_hero_die`, `_revive`, `_advance`, `_restart_depth`, and `apply_intent`) bit-for-bit
//! against the Godot 4.6.2 reference runtime.

use crate::items;
use crate::tables::{
    self, ability_xp_need, champ_bp, class_atk_ms, class_boss_bp, class_dmg_pct, class_dodge_bp,
    class_guard_bp, class_primary, comp_bonus_bp, diff_pct, drop_table, early_xp_pct, elixir_mods,
    endless_dmg_pct, endless_hp_pct, endless_il_bonus, endless_zd, enemy_dmg, enemy_hp,
    enemy_levels, gem_bonus, gem_info, life_pre, lunge_pct, mat_drop_mult, mob_xp, paragon_max,
    paragon_stat, paragon_xp_need, pouch_content, salvage_base, shop_empty, stage,
    stage_item_level, stage_needs_key, stage_norm_pct, stage_waves, tables, trait_def, traits_at,
    xp_level_sixths, xp_need, ABILITY_SLOTS, ADV_DEATHS, ADV_HOLD, ALL_MATS, ANCIENT_BP,
    ANCIENT_MIN_LEVEL, BASE_MANA, BEST_KILLS, BLESS_SLOT_LEVELS, BOSS_DMG_PCT, BOSS_HP_PCT,
    BULK_BTN_MAX_RAR, BULK_SELL_MAX_RAR, CAP_BIGDR_BP, CAP_CDR_BP, CAP_CRIT_BP, CAP_DODGE_BP,
    CAP_MCR_BP, CAP_POTCD_BP, CAP_RES_BP, CAP_REVIVE_BP, CHAMP_DMG_PCT, CHAMP_HP_PCT,
    CHAMP_MIN_LEVEL, CHAMP_SIZE_PCT, CHAMP_XP_MULT, CHARM_STASH, COLUMN_DM, CORRUPT_CHAMP_HP_PCT,
    CORRUPT_STAT_PCT, DEAD_MIN_TICKS, DEAD_TICKS, DEPTHS_PER_ZONE, DEX_CRITRES, DIFFICULTIES,
    ELITE_DMG_PCT, ELITE_HP_MULT, ENDLESS_DIFF, ENDLESS_GOLD_MULT_PCT, ENDLESS_HP_CAP,
    ENDLESS_LEG_MULT, ENDLESS_MAX, ENDLESS_XP_PCT, ENEMY_READY, EQUIP_SLOTS, FLAME_TAZ,
    GEAR_DROP_PCT, GEM_CRAFT_COUNT, GEM_CRAFT_GOLD, HERO_CRITDMG_BP, HERO_CRIT_BP, HERO_DODGE_BP,
    HERO_HP, HERO_HP_PER_LEVEL, HERO_PRIMARY, HIT_SPREAD_PM, INTENT_N_MAX, INV_BASE, INV_CAP,
    LANES, LIFE_KEYS, LIFE_PACK_FIRST, LOOT_CAP, LOOT_CAP_MAX, LUNGE_ELITE_PCT, MAIL_ITEMS,
    MAIL_KEEP, MAT_DROPS, MAX_ABILITY_LEVEL, MAX_LEVEL, MINI_DEPTH, MIN_LEGENDARY_LEVEL,
    NBOSS_PCT, OWN_CLASS_BP, PARAGON_POINTS, PET_MAX_STARS, PET_STONE, POTION_AT_DEFAULT,
    POTION_BASE, RARE_DROP_PCT, RARE_ONLY_MULT_BP, RAR_DIVINE, RAR_LEGENDARY, RAR_MYTHIC, RAR_RARE,
    RERUN_TICKS, SALVAGE_SIGIL_FLAME, SALVAGE_TAZ_Q, SALVAGE_UP_TAZ, SHINY_BP, SHINY_MIN_IL,
    SIGIL_STASH, SKILL_STONE_DROPS, SLOTS, SLOT_KINDS, SMALL_TAZ, SMALL_TAZ_MAX, SPAWN_DIST,
    STASH_PAGE, STONE_SLOT_LVL, STONE_SOCKETS, STONE_SUP_LVL, STONE_SUP_OWN_PCT,
    STONE_SUP_PPM_BOSS, STONE_SUP_PPM_MINI, THROW_PCT, TICK_MS, TRAVEL_TICKS, VERSION,
    WAVE_BETWEEN_MS, WAVE_INITIAL_MS, WAVE_RANDOM_MS, XP_PENALTY_LEVELS, ZONE_COUNT,
};
use dko_protocol::{
    econ_digest, econ_hash, econ_parts, extract_transient, mix32, sim_ints, DRng, RESEED_TICKS,
};
const DRNG_MASK: u32 = 0xFFFF_FFFF;
const RESEED_TICKS_I64: i64 = RESEED_TICKS as i64;
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;

pub const ACCOUNT_KEYS: [&str; 17] = [
    "mats",
    "gems",
    "shards",
    "keys",
    "stash",
    "life",
    "mail",
    "mail_n",
    "auction",
    "next_id",
    "lseed",
    "ukill",
    "skins",
    "minions",
    "pet_pity",
    "stash_names",
    "shop",
];

fn as_i64(v: Option<&Value>) -> i64 {
    match v {
        Some(Value::Number(n)) => n
            .as_i64()
            .or_else(|| n.as_u64().map(|u| u as i64))
            .or_else(|| n.as_f64().map(|f| f as i64))
            .unwrap_or(0),
        Some(Value::Bool(b)) => i64::from(*b),
        _ => 0,
    }
}

fn as_bool(v: Option<&Value>) -> bool {
    match v {
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(_)) => as_i64(v) != 0,
        _ => false,
    }
}

fn as_str(v: Option<&Value>) -> &str {
    v.and_then(Value::as_str).unwrap_or("")
}

pub fn life_seed_from(n: i64) -> i64 {
    let v = ((n as u64)
        .wrapping_mul(2654435761)
        .wrapping_add(524114809)
        & 0x7FFF_FFFF) as i64;
    v.max(1)
}

pub fn empty_gems() -> Value {
    let mut out = Vec::with_capacity(ABILITY_SLOTS);
    for _ in 0..ABILITY_SLOTS {
        let socks = vec![Value::Null; STONE_SOCKETS];
        out.push(json!({"g": null, "s": socks}));
    }
    Value::Array(out)
}

pub fn locked_difficulties() -> Value {
    let mut out = Vec::new();
    for _ in 1..DIFFICULTIES.len() {
        out.push(Value::Array(vec![json!(0); ZONE_COUNT as usize]));
    }
    Value::Array(out)
}

pub fn account_empty() -> Value {
    json!({
        "gold": 0,
        "mats": {},
        "gems": {},
        "shards": {},
        "keys": [0, 0, 0],
        "stash": [],
        "life": {},
        "lseed": 0,
        "mail": [],
        "mail_n": 1,
        "auction": {"list": [], "recv": [], "n": 1},
        "next_id": 1,
        "ukill": {},
        "skins": {},
        "minions": {},
        "pet_pity": 0,
        "stash_names": [],
        "shop": shop_empty(),
        "steam": {"n": 1, "items": []}
    })
}

/// Port of `Sim.new_state(seed_value, cls, hero_name)`.
pub fn new_state(seed_value: u32, cls: &str, hero_name: &str) -> Value {
    let mut unlocked = vec![json!(0); ZONE_COUNT as usize];
    unlocked[0] = json!(1);
    let sv = u64::from(seed_value);
    let rng = sv & u64::from(DRNG_MASK);
    let rng2 = sv.wrapping_mul(2654435761).wrapping_add(12345) & u64::from(DRNG_MASK);
    let rng3 = sv.wrapping_mul(40503).wrapping_add(977) & u64::from(DRNG_MASK);

    let mut weapon = items::starter_weapon(cls);
    weapon["id"] = json!(1);
    let mut gems = empty_gems();
    let mut next_id = 2i64;
    if let Some(start_sk) = tables().skill_start.get(cls) {
        let mut g = items::make_stone(start_sk, 1, 0);
        g["id"] = json!(2);
        gems[0]["g"] = g;
        next_id = 3;
    }

    let mut m = Map::new();
    m.insert("v".into(), json!(VERSION));
    m.insert("rng".into(), json!(rng));
    m.insert("rng2".into(), json!(rng2));
    m.insert("rng3".into(), json!(rng3));
    m.insert("tick".into(), json!(0));
    m.insert("next_id".into(), json!(next_id));
    m.insert("minions".into(), json!({}));
    m.insert("minion".into(), json!(""));
    m.insert("pet_pity".into(), json!(0));
    m.insert(
        "hero".into(),
        json!({
            "cls": cls,
            "name": hero_name,
            "lvl": 1,
            "xp": 0,
            "hp": 1,
            "gold": 0,
            "plvl": 0,
            "pxp": 0,
            "pg": {},
            "equip": {"weapon": weapon},
            "sk": {},
            "tv": 3,
            "ab": {"slots": [], "xp": {}, "lv": {}},
            "bless": [null, null, null, null],
            "gems": gems
        }),
    );
    m.insert("inv".into(), json!([]));
    m.insert("stash".into(), json!([]));
    m.insert("zone".into(), json!(1));
    m.insert("depth".into(), json!(1));
    m.insert("wave".into(), json!(0));
    m.insert("unlocked".into(), Value::Array(unlocked));
    m.insert("diff".into(), json!(0));
    m.insert("unl2".into(), locked_difficulties());
    m.insert("auto".into(), json!(true));
    m.insert("sellf".into(), json!([false, false, false, false]));
    m.insert("sellk".into(), json!({"on": true, "il": 0, "stats": [], "tier": 5}));
    m.insert("sellx".into(), json!(false));
    m.insert("salv".into(), json!(false));
    m.insert("mats".into(), json!({}));
    m.insert("loot".into(), json!([]));
    m.insert("life".into(), json!({}));
    m.insert("lseed".into(), json!(0));
    m.insert("phase".into(), json!("travel"));
    m.insert("phase_t".into(), json!(TRAVEL_TICKS));
    m.insert("wt".into(), json!(WAVE_INITIAL_MS));
    m.insert("enemies".into(), json!([]));
    m.insert("h_ch".into(), json!(0));
    m.insert("deaths_row".into(), json!(0));
    m.insert("mana".into(), json!(0));
    m.insert("cd".into(), json!({}));
    m.insert("gcd".into(), json!(0));
    m.insert("lock".into(), json!(0));
    m.insert("potions".into(), json!(POTION_BASE));
    m.insert("pot_cd".into(), json!(0));
    m.insert("hfx".into(), json!({}));
    m.insert("ezones".into(), json!([]));
    m.insert("elw".into(), json!([]));
    m.insert("pot_tier".into(), json!(0));
    m.insert("pot_at".into(), json!(POTION_AT_DEFAULT));
    m.insert("pot_hot".into(), json!(0));
    m.insert("pot_tick".into(), json!(0));
    m.insert("elixir".into(), json!({}));
    m.insert("keys".into(), json!([0, 0, 0]));
    m.insert("xpf".into(), json!(0));
    m.insert("enc".into(), json!("normal"));
    m.insert("buffs".into(), json!({}));
    m.insert("sh".into(), json!({}));
    m.insert("shield".into(), json!(0));
    m.insert("chan".into(), json!({}));
    m.insert("zones".into(), json!([]));
    m.insert("sum".into(), json!({}));
    m.insert("twin".into(), json!(0));
    m.insert("nth".into(), json!({}));
    m.insert("tc".into(), json!({}));
    m.insert(
        "stats".into(),
        json!({"kills": 0, "deaths": 0, "items": 0, "gold": 0, "bosses": 0, "xp": 0}),
    );
    m.insert("gems".into(), json!({}));
    m.insert("cor".into(), json!(0));
    m.insert("shards".into(), json!({}));
    m.insert("best".into(), json!({}));
    m.insert("rec".into(), json!({}));
    m.insert("run".into(), json!({"t0": 0, "gold": 0, "xp": 0, "items": 0, "kills": 0}));
    m.insert("last".into(), json!({}));
    m.insert("mail".into(), json!([]));
    m.insert("mail_n".into(), json!(1));
    m.insert("auction".into(), json!({"list": [], "recv": [], "n": 1}));
    Value::Object(m)
}

/// Port of `Account.inject_new(acct, state)`.
pub fn account_inject_new(acct: &mut Value, state: &mut Value) {
    let mut first = as_i64(acct.get("next_id"));
    if let Some(equip) = state["hero"]["equip"].as_object_mut() {
        for (_slot, item) in equip.iter_mut() {
            if item.is_object() {
                item["id"] = json!(first);
                first += 1;
            }
        }
    }
    acct["next_id"] = json!(first);
    if as_i64(acct.get("lseed")) == 0 {
        let rng = as_i64(state.get("rng")).max(1);
        acct["lseed"] = json!(life_seed_from(rng));
    }
    account_inject(acct, state);
}

/// Port of `Account.inject(acct, state)`.
pub fn account_inject(acct: &mut Value, state: &mut Value) {
    let base = account_empty();
    for k in ACCOUNT_KEYS {
        if acct.get(k).is_none() {
            acct[k] = base[k].clone();
        }
        state[k] = acct[k].clone();
    }
    state["hero"]["gold"] = json!(as_i64(acct.get("gold")));
}

#[derive(Debug, Clone, Default)]
pub struct HeroStats {
    pub max_hp: i64,
    pub max_mana: i64,
    pub primary: i64,
    pub atk: i64,
    pub hit: i64,
    pub dmg_bp: i64,
    pub dmg_min: i64,
    pub dmg_max: i64,
    pub wspd: i64,
    pub aspd_bp: i64,
    pub aspd: i64,
    pub atk_need: i64,
    pub crit_bp: i64,
    pub critdmg_bp: i64,
    pub armor: i64,
    pub mres: i64,
    pub dodge_bp: i64,
    pub dr_bp: i64,
    pub gf_bp: i64,
    pub mf_bp: i64,
    pub xp_bp: i64,
    pub drop_bp: i64,
    pub boss_bp: i64,
    pub potions: i64,
    pub potion_bp: i64,
    pub revive_bp: i64,
    pub cdr_bp: i64,
    pub mcr_bp: i64,
    pub potcd_bp: i64,
    pub bigdr_bp: i64,
    pub critres_bp: i64,
}

#[derive(Debug, Clone)]
pub struct DkoLedger {
    pub st: Value,
    pub hs: HeroStats,
    pub lf: BTreeMap<String, i64>,
    pub rng: DRng,
    pub rng2: DRng,
    pub rng3: DRng,
    pub rare_mode: String,
    pub ledger: bool,
    pub lt: i64,
    pub dead_at: i64,
    pub rv_at: i64,
    pub win: i64,
    pub now: i64,
    pub drop_cap: bool,
    pub stone_drops: bool,
    pub stone_ppm_mult: i64,
    pub champions: bool,
    pub cap_level: i64,
    pub cap_zone: i64,
    pub cap_diff: i64,
    pub equip_order: Vec<String>,
    pub last_upgrade: Option<Value>,
    pub found_trade: Vec<i64>,
    pub events: Vec<Value>,
}

impl DkoLedger {
    /// Creates a brand-new online character matching `Sim.new_state` + `Account.inject_new` + `Sim.new`.
    pub fn new_character(seed: u32, cls: &str, name: &str) -> Self {
        let mut st = new_state(seed, cls, name);
        let mut acct = account_empty();
        account_inject_new(&mut acct, &mut st);
        Self::from_state(st)
    }

    /// Loads any existing state JSON (e.g. from `/auth/session` or `/state`) in online ledger mode.
    pub fn from_state(state: Value) -> Self {
        let mut s = Self {
            st: Value::Null,
            hs: HeroStats::default(),
            lf: BTreeMap::new(),
            rng: DRng::new(1),
            rng2: DRng::new(1),
            rng3: DRng::new(1),
            rare_mode: "client".to_string(),
            ledger: true,
            lt: 0,
            dead_at: -1,
            rv_at: -1_000_000,
            win: -1,
            now: 0,
            drop_cap: true,
            stone_drops: true,
            stone_ppm_mult: 1,
            champions: true,
            cap_level: MAX_LEVEL,
            cap_zone: ZONE_COUNT,
            cap_diff: (DIFFICULTIES.len() as i64) - 1,
            equip_order: Vec::new(),
            last_upgrade: None,
            found_trade: Vec::new(),
            events: Vec::new(),
        };
        s.load_state(state);
        s
    }

    pub fn load_state(&mut self, state: Value) {
        self.st = sim_ints(&state);
        let st = self.st.as_object_mut().expect("state must be object");

        // Ensure default top-level fields matching Sim.load_state
        let defaults: [(&str, Value); 36] = [
            ("life", json!({})),
            ("stash", json!([])),
            ("mana", json!(0)),
            ("shield", json!(0)),
            ("pot_cd", json!(0)),
            ("twin", json!(0)),
            ("cd", json!({})),
            ("buffs", json!({})),
            ("sh", json!({})),
            ("chan", json!({})),
            ("sum", json!({})),
            ("nth", json!({})),
            ("tc", json!({})),
            ("zones", json!([])),
            ("shards", json!({})),
            ("cor", json!(0)),
            ("potions", json!(POTION_BASE)),
            ("pot_tier", json!(0)),
            ("pot_hot", json!(0)),
            ("pot_tick", json!(0)),
            ("xpf", json!(0)),
            ("pot_at", json!(POTION_AT_DEFAULT)),
            ("elixir", json!({})),
            ("best", json!({})),
            ("keys", json!([0, 0, 0])),
            ("enc", json!("normal")),
            ("uber", json!("")),
            ("urec", json!({})),
            ("endless", json!(0)),
            ("eb", json!(0)),
            ("ukill", json!({})),
            ("skins", json!({})),
            ("gcd", json!(0)),
            ("lock", json!(0)),
            ("wt", json!(0)),
            ("hfx", json!({})),
        ];
        for (k, v) in defaults {
            st.entry(k).or_insert(v);
        }
        st.entry("ezones").or_insert_with(|| json!([]));
        st.entry("elw").or_insert_with(|| json!([]));
        st.entry("mats").or_insert_with(|| json!({}));
        st.entry("gems").or_insert_with(|| json!({}));
        st.entry("diff").or_insert_with(|| json!(0));
        st.entry("unl2").or_insert_with(locked_difficulties);
        st.entry("sellx").or_insert_with(|| json!(false));
        st.entry("salv").or_insert_with(|| json!(false));
        st.entry("minions").or_insert_with(|| json!({}));
        st.entry("minion").or_insert_with(|| json!(""));
        st.entry("pet_pity").or_insert_with(|| json!(0));
        st.entry("sbag").or_insert_with(|| json!([]));
        st.entry("mail").or_insert_with(|| json!([]));
        st.entry("mail_n").or_insert_with(|| json!(1));
        st.entry("auction")
            .or_insert_with(|| json!({"list": [], "recv": [], "n": 1}));
        st.entry("loot").or_insert_with(|| json!([]));
        st.entry("rec").or_insert_with(|| json!({}));
        st.entry("last").or_insert_with(|| json!({}));
        st.entry("v").or_insert_with(|| json!(VERSION));
        st.entry("lseed").or_insert_with(|| json!(0));
        if as_i64(st.get("lseed")) == 0 {
            let r = as_i64(st.get("rng")).max(1);
            st.insert("lseed".into(), json!(life_seed_from(r)));
        }

        if let Some(hero) = st.get_mut("hero").and_then(Value::as_object_mut) {
            hero.entry("sk").or_insert_with(|| json!({}));
            hero.entry("ab")
                .or_insert_with(|| json!({"slots": [], "xp": {}, "lv": {}}));
            hero.entry("bless")
                .or_insert_with(|| json!([null, null, null, null]));
            hero.entry("name").or_insert_with(|| json!(""));
            hero.entry("skin").or_insert_with(|| json!(""));
            hero.entry("plvl").or_insert_with(|| json!(0));
            hero.entry("pxp").or_insert_with(|| json!(0));
            hero.entry("pg").or_insert_with(|| json!({}));
            hero.entry("an").or_insert_with(|| json!([]));
            hero.entry("stars")
                .or_insert_with(|| json!(["", "", "", ""]));
            hero.entry("gems").or_insert_with(empty_gems);
        }

        if let Some(stats) = st.get_mut("stats").and_then(Value::as_object_mut) {
            stats.entry("xp").or_insert_with(|| json!(0));
        }

        if !st.get("sellf").is_some_and(Value::is_array) {
            st.insert("sellf".into(), json!([false, false, false, false]));
        } else if let Some(sf) = st.get_mut("sellf").and_then(Value::as_array_mut) {
            while sf.len() < 4 {
                sf.push(json!(false));
            }
        }
        if !st.get("sellk").is_some_and(Value::is_object) {
            st.insert(
                "sellk".into(),
                json!({"on": true, "il": 0, "stats": [], "tier": 5, "rules": []}),
            );
        } else if let Some(sk) = st.get_mut("sellk").and_then(Value::as_object_mut) {
            sk.entry("il").or_insert_with(|| json!(0));
            sk.entry("tier").or_insert_with(|| json!(5));
            sk.entry("stats").or_insert_with(|| json!([]));
            sk.entry("on").or_insert_with(|| json!(true));
            if !sk.get("rules").is_some_and(Value::is_array) {
                sk.insert("rules".into(), json!([]));
                sk.insert("stats".into(), json!([]));
            }
        }

        let rng_v = as_i64(st.get("rng")) as u32;
        self.rng.set_u32(rng_v);
        if st.get("rng2").is_none() {
            let r2 = (u64::from(rng_v).wrapping_mul(2654435761).wrapping_add(12345)
                & u64::from(DRNG_MASK)) as u32;
            st.insert("rng2".into(), json!(u64::from(r2)));
        }
        self.rng2.set_u32(as_i64(st.get("rng2")) as u32);
        if st.get("rng3").is_none() {
            let r3 = (u64::from(rng_v).wrapping_mul(40503).wrapping_add(977)
                & u64::from(DRNG_MASK)) as u32;
            st.insert("rng3".into(), json!(u64::from(r3)));
        }
        self.rng3.set_u32(as_i64(st.get("rng3")) as u32);

        let tick = as_i64(st.get("tick"));
        // Exact Godot integer division (toward zero): (0 + 150 - 1) / 150 - 1 = 0 - 1 = -1.
        self.win = (tick + RESEED_TICKS_I64 - 1) / RESEED_TICKS_I64 - 1;
        self.lt = tick;

        // Track equip order (preserving EQUIP_SLOTS order if multiple slots present).
        self.equip_order.clear();
        if let Some(eq) = self.st["hero"]["equip"].as_object() {
            for slot in EQUIP_SLOTS {
                if eq.contains_key(slot) {
                    self.equip_order.push(slot.to_string());
                }
            }
        }

        self.auto_slot();
        self.recompute();

        if self.st.get("run").is_none() {
            self.run_start();
        }
        if as_i64(self.st["hero"].get("hp")) <= 1 && as_i64(self.st.get("tick")) == 0 {
            self.st["hero"]["hp"] = json!(self.hs.max_hp);
        }
    }

    /// Synchronizes `st["rng"]`, `st["rng2"]`, `st["rng3"]` from live RNG objects.
    pub fn sync_rng_fields(&mut self) {
        self.st["rng"] = json!(u64::from(self.rng.s));
        self.st["rng2"] = json!(u64::from(self.rng2.s));
        self.st["rng3"] = json!(u64::from(self.rng3.s));
    }

    pub fn econ_digest(&self) -> Result<String, String> {
        let refs: Vec<&str> = self.equip_order.iter().map(String::as_str).collect();
        econ_digest(&self.st, self.rng2.s, Some(&refs))
    }

    pub fn econ_hash(&self) -> Result<String, String> {
        econ_hash(&self.st, self.rng2.s)
    }

    pub fn econ_parts(&self) -> Result<BTreeMap<String, u32>, String> {
        econ_parts(&self.st, self.rng2.s)
    }

    pub fn transient(&self) -> Result<Value, String> {
        extract_transient(&self.st, self.rng.s, self.rng3.s)
    }

    pub fn tick(&self) -> i64 {
        as_i64(self.st.get("tick"))
    }

    pub fn phase(&self) -> &str {
        as_str(self.st.get("phase"))
    }

    pub fn difficulty(&self) -> i64 {
        as_i64(self.st.get("diff"))
    }

    pub fn is_uber(&self) -> bool {
        !as_str(self.st.get("uber")).is_empty()
    }

    pub fn is_endless(&self) -> bool {
        as_i64(self.st.get("endless")) > 0 && !self.is_uber()
    }

    pub fn corrupted(&self) -> bool {
        as_i64(self.st.get("cor")) > 0
    }

    pub fn lfv(&self, key: &str) -> i64 {
        *self.lf.get(key).unwrap_or(&0)
    }

    pub fn mat(&self, id: &str) -> i64 {
        as_i64(self.st["mats"].get(id))
    }

    pub fn inv_cap(&self) -> usize {
        (INV_BASE + self.lfv("inv_slots").max(0) as usize).min(INV_CAP)
    }

    pub fn loot_cap(&self) -> usize {
        (LOOT_CAP + self.lfv("cap").max(0) as usize).min(LOOT_CAP_MAX)
    }

    pub fn max_potions(&self) -> i64 {
        (POTION_BASE + self.hs.potions).max(0)
    }

    pub fn keys(&self, d: i64) -> i64 {
        let idx = if d < 0 { self.difficulty() } else { d }.clamp(0, 2) as usize;
        as_i64(self.st["keys"].get(idx))
    }

    pub fn cur_needs_key(&self) -> bool {
        !self.is_uber()
            && !self.is_endless()
            && stage_needs_key(as_i64(self.st.get("zone")), as_i64(self.st.get("depth")))
    }

    pub fn key_blocked(&self) -> bool {
        self.cur_needs_key()
            && self.keys(-1) < 1
            && matches!(self.phase(), "done" | "nokey")
    }

    pub fn cur_waves(&self) -> i64 {
        if self.is_uber() {
            1
        } else {
            stage_waves(as_i64(self.st.get("zone")), as_i64(self.st.get("depth")))
        }
    }

    pub fn dead_ticks(&self) -> i64 {
        let mut t = DEAD_TICKS - self.lfv("revive_ticks");
        if self.hs.revive_bp > 0 {
            t = t * (10000 - self.hs.revive_bp) / 10000;
        }
        t.max(DEAD_MIN_TICKS)
    }

    fn elixir_id(&self) -> &str {
        let id = as_str(self.st["elixir"].get("id"));
        if !id.is_empty() && !elixir_mods(id).is_empty() {
            id
        } else {
            ""
        }
    }

    fn elixir_check(&mut self) {
        let has_elixir = self
            .st
            .get("elixir")
            .and_then(Value::as_object)
            .is_some_and(|m| !m.is_empty());
        if has_elixir && self.tick() >= as_i64(self.st["elixir"].get("t")) {
            self.elixir_end("time");
        }
    }

    fn elixir_end(&mut self, why: &str) {
        let id = as_str(self.st["elixir"].get("id")).to_string();
        if id.is_empty() {
            return;
        }
        self.st["elixir"] = json!({});
        self.recompute();
        self.events
            .push(json!({"e": "elixir", "id": id, "on": false, "why": why}));
    }

    /// Port of `Sim.ledger_at(tick)` with `seed_fn(window_index) -> u32`.
    pub fn ledger_at<F>(&mut self, tick: i64, mut seed_fn: F)
    where
        F: FnMut(i64) -> Option<u32>,
    {
        self.st["tick"] = json!(tick);
        self.elixir_check();
        let w = if tick >= 1 {
            (tick - 1) / RESEED_TICKS_I64
        } else {
            -1
        };
        if w != self.win {
            self.win = w;
            if w >= 0 {
                if let Some(sv) = seed_fn(w) {
                    if sv != 0 {
                        self.rng2.set_u32(mix32(sv ^ 2654435769));
                    }
                }
            }
        }
    }

    /// Port of `Sim.claim(c)` — returns `""` on success or rejection code string.
    pub fn claim(&mut self, c: &Value) -> &'static str {
        let Some(arr) = c.as_array() else {
            return "form";
        };
        if arr.is_empty() || arr.len() > 2 {
            return "form";
        }
        let Some(tag) = arr[0].as_str() else {
            return "form";
        };
        if arr.len() == 2 && !arr[1].is_i64() && !arr[1].is_u64() {
            return "form";
        }
        if self.is_uber() {
            return "uber";
        }

        let tick = self.tick();
        let phase = self.phase().to_string();

        match tag {
            "sp" => {
                if arr.len() != 1 || phase != "travel" {
                    return "phase";
                }
                let need_ms = if as_i64(self.st.get("wave")) == 0 {
                    WAVE_INITIAL_MS
                } else {
                    WAVE_BETWEEN_MS - WAVE_RANDOM_MS
                };
                if tick - self.lt < need_ms / TICK_MS {
                    return "early";
                }
                self.spawn_wave();
                self.st["phase"] = json!("fight");
                self.rv_at = -1_000_000;
            }
            "k" => {
                if arr.len() != 2 || !(phase == "fight" || (phase == "dead" && tick == self.lt)) {
                    return "phase";
                }
                let idx = as_i64(arr.get(1));
                let len = self
                    .st
                    .get("enemies")
                    .and_then(Value::as_array)
                    .map_or(0, Vec::len) as i64;
                if idx < 0 || idx >= len {
                    return "index";
                }
                if as_bool(self.st["enemies"][idx as usize].get("dead")) {
                    return "twice";
                }
                self.st["enemies"][idx as usize]["hp"] = json!(0);
                self.st["enemies"][idx as usize]["dead"] = json!(true);
                self.kill(idx as usize);
            }
            "rv" => {
                if arr.len() != 2 || phase != "fight" {
                    return "phase";
                }
                let idx = as_i64(arr.get(1));
                let enemies = self.st["enemies"].as_array().cloned().unwrap_or_default();
                if idx < 0 || idx >= enemies.len() as i64 {
                    return "index";
                }
                let o = &enemies[idx as usize];
                let t = tables();
                let mut reviver = false;
                let mut rv_cd = 0i64;
                for b in &enemies {
                    if !as_bool(b.get("dead")) {
                        if let Some(ab) = b.get("ab").and_then(Value::as_array) {
                            for aid in ab.iter().filter_map(Value::as_str) {
                                if let Some(ed) = t.eabil.get(aid) {
                                    if ed.revive {
                                        reviver = true;
                                        rv_cd = if rv_cd == 0 {
                                            ed.cd
                                        } else {
                                            rv_cd.min(ed.cd)
                                        };
                                    }
                                }
                            }
                        }
                    }
                }
                if !reviver
                    || as_i64(o.get("hp")) > 0
                    || as_bool(o.get("boss"))
                    || as_bool(o.get("mini"))
                {
                    return "revive";
                }
                if tick != self.rv_at && tick - self.rv_at < rv_cd / TICK_MS - 2 {
                    return "early";
                }
                self.rv_at = tick;
                let mhp = as_i64(self.st["enemies"][idx as usize].get("mhp"));
                self.st["enemies"][idx as usize]["hp"] = json!(mhp);
                self.st["enemies"][idx as usize]["dead"] = json!(false);
                self.st["enemies"][idx as usize]["rev"] = json!(true);
            }
            "wc" => {
                let alive = self.alive_count();
                let empty = self
                    .st
                    .get("enemies")
                    .and_then(Value::as_array)
                    .is_none_or(Vec::is_empty);
                if arr.len() != 1 || phase != "fight" || empty || alive != 0 {
                    return "phase";
                }
                self.wave_cleared();
            }
            "hd" => {
                if arr.len() != 1 || phase == "dead" {
                    return "phase";
                }
                self.hero_die("");
            }
            "hr" => {
                if arr.len() != 1 || phase != "dead" {
                    return "phase";
                }
                let since = tick
                    - if self.dead_at >= 0 && self.dead_at <= tick {
                        self.dead_at
                    } else {
                        self.lt
                    };
                if since < DEAD_MIN_TICKS - 2 {
                    return "early";
                }
                self.revive();
            }
            "rr" => {
                if arr.len() != 1
                    || phase != "done"
                    || !as_bool(self.st.get("auto"))
                    || (self.key_blocked() && !self.advance_ok())
                {
                    return "phase";
                }
                if tick - self.lt < RERUN_TICKS {
                    return "early";
                }
                self.advance();
                self.restart_depth(true);
            }
            _ => return "form",
        }
        ""
    }

    fn alive_count(&self) -> usize {
        self.st
            .get("enemies")
            .and_then(Value::as_array)
            .map_or(0, |arr| {
                arr.iter()
                    .filter(|e| as_i64(e.get("hp")) > 0 && !as_bool(e.get("dead")))
                    .count()
            })
    }

    fn spawn_wave(&mut self) {
        let mut wr = if self.rare_mode == "local" {
            self.rng
        } else {
            DRng::new(i64::from(mix32(self.rng2.next() ^ 5744613)))
        };
        self.lt = self.tick();
        self.st["wf"] = json!([self.hs.mf_bp, self.hs.gf_bp, self.hs.xp_bp]);

        let zone = as_i64(self.st.get("zone"));
        let depth = as_i64(self.st.get("depth"));
        let stg = stage(zone, depth);
        let lvls = if self.is_endless() {
            enemy_levels(ZONE_COUNT, DEPTHS_PER_ZONE, ENDLESS_DIFF)
        } else {
            enemy_levels(zone, depth, self.difficulty())
        };
        let top = lvls[1];

        let wave = as_i64(self.st.get("wave")) + 1;
        self.st["wave"] = json!(wave);
        let has_boss = !stg.boss.is_empty();
        let total = stg.enc;

        if wave == 1 {
            let mut elw = Vec::new();
            let elite_bp = stg.elite_bp + self.lfv("elite_bp");
            if elite_bp > 0 {
                let end_w = total - if has_boss { 1 } else { 0 };
                for w in 1..=end_w {
                    if wr.chance_bp(elite_bp) {
                        elw.push(json!(w));
                    }
                }
            }
            self.st["elw"] = Value::Array(elw);
        }

        let last = wave >= total && has_boss;
        let mut kind = "normal";
        let entries: &[(String, i64, i64)] = if last {
            kind = if stg.mini { "mini" } else { "boss" };
            &stg.boss
        } else {
            let weights: Vec<i64> = stg.pool.iter().map(|p| p.0).collect();
            let picked = wr.weighted(&weights);
            &stg.pool[picked].1
        };

        let is_elite_wave = self
            .st
            .get("elw")
            .and_then(Value::as_array)
            .is_some_and(|arr| arr.iter().any(|v| as_i64(Some(v)) == wave));
        if is_elite_wave {
            kind = "elite";
        }
        if self.corrupted() && wave >= total {
            kind = "elite";
        }

        let mut rows: BTreeMap<i64, Vec<&str>> = BTreeMap::new();
        for (mob, count, row) in entries {
            let entry = rows.entry(*row).or_default();
            for _ in 0..*count {
                entry.push(mob.as_str());
            }
        }

        let t = tables();
        let mut list: Vec<Value> = Vec::new();
        let mut col_off = 0i64;
        for (row, mobs) in rows {
            let lanes = pick_lanes(mobs.len(), &mut wr);
            for (i, mob) in mobs.iter().enumerate() {
                let lead = if last { t.mobs[*mob].lead } else { 0 };
                let lvl = if kind != "normal" {
                    top
                } else {
                    wr.range_i(lvls[0], top)
                };
                let mut e = self.make_enemy(mob, lvl, list.len() as i64, row, kind == "elite", lead);
                let lane = lanes[i % lanes.len()];
                let dist = SPAWN_DIST
                    + (col_off + (i as i64) / (lanes.len() as i64)) * COLUMN_DM
                    + wr.range_i(-1, 1);
                e["lane"] = json!(lane);
                e["dist"] = json!(dist);
                e["big"] = json!(kind != "normal");
                list.push(e);
            }
            let l_len = lanes.len() as i64;
            col_off += (mobs.len() as i64 + l_len - 1) / l_len;
        }

        if kind == "normal"
            && self.champions
            && top >= CHAMP_MIN_LEVEL
            && !list.is_empty()
            && !(self.corrupted() && wave >= total)
            && wr.chance_bp(champ_bp(top, self.difficulty()))
        {
            let ci = wr.range_i(0, (list.len() as i64) - 1) as usize;
            let tr_pool = traits_at(top);
            let tr_id = *wr.pick(&tr_pool).unwrap();
            make_champion(&mut list[ci], tr_id, top);
        }

        if self.corrupted() && wave >= total && !list.is_empty() {
            let mut cb = 0usize;
            for i in 0..list.len() {
                let rank = if as_bool(list[i].get("boss")) {
                    2
                } else if as_bool(list[i].get("mini")) {
                    1
                } else {
                    0
                };
                let best_rank = if as_bool(list[cb].get("boss")) {
                    2
                } else if as_bool(list[cb].get("mini")) {
                    1
                } else {
                    0
                };
                if rank > best_rank
                    || (rank == best_rank
                        && as_i64(list[i].get("mhp")) > as_i64(list[cb].get("mhp")))
                {
                    cb = i;
                }
            }
            list[cb]["cb"] = json!(true);
            if !has_boss {
                let hp = as_i64(list[cb].get("hp")) * CORRUPT_CHAMP_HP_PCT / 100;
                list[cb]["hp"] = json!(hp);
                list[cb]["mhp"] = json!(hp);
                let sz = as_i64(list[cb].get("size")) * 12 / 10;
                list[cb]["size"] = json!(sz);
            }
        }

        if self.rare_mode == "local" {
            self.rng = wr;
        }

        self.st["enemies"] = Value::Array(list);
        self.st["enc"] = json!(kind);
        self.st["ezones"] = json!([]);
        self.st["wl"] = json!(false);
        self.events.push(json!({"e": "spawn"}));
    }

    fn make_enemy(
        &self,
        mob_type: &str,
        lvl: i64,
        index: i64,
        row: i64,
        elite: bool,
        lead: i64,
    ) -> Value {
        let t = tables();
        let d = &t.mobs[mob_type];
        let diff = self.difficulty();
        let sz = if self.is_endless() {
            ZONE_COUNT
        } else {
            as_i64(self.st.get("zone"))
        };
        let sd = if self.is_endless() {
            DEPTHS_PER_ZONE
        } else {
            as_i64(self.st.get("depth"))
        };
        let mut hp = enemy_hp(mob_type, lvl, diff) * diff_pct(diff, 0, sz, sd) / 100;
        let mut dmg = enemy_dmg(mob_type, lvl, diff) * diff_pct(diff, 1, sz, sd) / 100;
        let mut xp = mob_xp(mob_type, lvl, diff);

        if diff > 0 && d.lead == 0 {
            let z = as_i64(self.st.get("zone"));
            let dep = as_i64(self.st.get("depth"));
            let n_hp = stage_norm_pct(z, dep, 0);
            hp = (hp * n_hp / 100).max(1);
            dmg = (dmg * stage_norm_pct(z, dep, 1) / 100).max(1);
            xp = (xp * n_hp / 100).max(1);
        }
        if elite {
            hp *= ELITE_HP_MULT;
            dmg = dmg * ELITE_DMG_PCT / 100;
        }
        if lead > 0 {
            let hp_p = if diff == 0 { BOSS_HP_PCT } else { NBOSS_PCT[0] };
            let dmg_p = if diff == 0 { BOSS_DMG_PCT } else { NBOSS_PCT[1] };
            hp = (hp * hp_p / 100).max(1);
            dmg = (dmg * dmg_p / 100).max(1);
        }
        if self.corrupted() {
            hp = (hp * CORRUPT_STAT_PCT / 100).max(1);
            dmg = (dmg * CORRUPT_STAT_PCT / 100).max(1);
        }
        let mut aspd = d.aspd;
        let mut mv = d.mv;
        if self.is_endless() {
            let en = as_i64(self.st.get("endless"));
            hp = ((hp as f64) * (endless_hp_pct(en) as f64) / 100.0) as i64;
            hp = hp.max(1);
            dmg = ((dmg as f64) * (endless_dmg_pct(en) as f64) / 100.0) as i64;
            dmg = dmg.max(1);
            xp = (xp * ENDLESS_XP_PCT / 100).max(1);
            for m_id in endless_mods(en) {
                if let Some(tr) = trait_def(m_id) {
                    hp = (hp * tr.hp / 100).max(1);
                    dmg = (dmg * tr.dmg / 100).max(1);
                    aspd = aspd * tr.aspd / 100;
                    mv = mv * tr.mv / 100;
                }
            }
            hp = hp.min(ENDLESS_HP_CAP);
        }

        let ab = self.extra_abil(d, lead, elite, lvl, index, row);
        json!({
            "t": mob_type,
            "boss": lead == 2,
            "mini": lead == 1,
            "elite": elite,
            "lvl": lvl,
            "hp": hp,
            "mhp": hp,
            "dmg": dmg,
            "dmin": (dmg * 9 / 10).max(1),
            "dmax": (dmg * 11 / 10).max(1),
            "armor": 0,
            "mres": 0,
            "aspd": aspd,
            "ch": ENEMY_READY,
            "ab": ab,
            "cds": {},
            "lock": 0,
            "ph": -1,
            "bf": {},
            "dist": SPAWN_DIST,
            "lane": 0,
            "size": d.size * if elite { 11 } else { 10 } / 10,
            "sp": d.sp,
            "ranged": d.ranged,
            "dt": d.dt,
            "mvp": mv,
            "crit": d.crit_bp,
            "critdmg": d.critdmg_bp,
            "dodge": d.dodge_bp,
            "xp": xp,
            "big": false,
            "cor": self.corrupted()
        })
    }

    fn extra_abil(
        &self,
        d: &tables::MobDef,
        lead: i64,
        elite: bool,
        lvl: i64,
        index: i64,
        row: i64,
    ) -> Vec<String> {
        let mut ab = d.abil.clone();
        if self.is_uber() {
            return ab;
        }
        let t = tables();
        let first_range = ab
            .first()
            .and_then(|aid| t.eabil.get(aid))
            .map_or(0, |a| a.range);
        let mut reach = 0i64;
        for aid in &ab {
            if let Some(a) = t.eabil.get(aid) {
                reach = reach.max(a.range);
            }
        }
        let diff = self.difficulty();
        let zone = as_i64(self.st.get("zone"));
        let depth = as_i64(self.st.get("depth"));
        let roll = (lvl * 31 + index * 17 + row * 7 + zone * 13 + depth * 5 + diff * 11) % 100;
        if lead > 0 {
            if reach < 60 {
                ab.push(if d.dt == "physical" {
                    "DkBossHurl".to_string()
                } else {
                    "DkBossBolt".to_string()
                });
            }
            if first_range < 30 {
                ab.push("DkLunge".to_string());
            }
            return ab;
        }
        if first_range >= 30 {
            return ab;
        }
        let lunge = lunge_pct(diff, zone) + if elite { LUNGE_ELITE_PCT } else { 0 };
        if roll < lunge {
            ab.push("DkLunge".to_string());
        } else if diff > 0 && roll >= 100 - THROW_PCT[diff.clamp(0, 2) as usize] {
            ab.push("DkThrow".to_string());
        }
        ab
    }

    fn find_stat(&self, key: &str, idx: usize) -> i64 {
        let mut v = match key {
            "mf_bp" => self.hs.mf_bp,
            "gf_bp" => self.hs.gf_bp,
            "xp_bp" => self.hs.xp_bp,
            _ => 0,
        };
        if matches!(self.phase(), "fight" | "dead") {
            if let Some(wf) = self.st.get("wf").and_then(Value::as_array) {
                if wf.len() == 3 {
                    v = v.min(as_i64(wf.get(idx)));
                }
            }
        }
        v
    }

    fn kill(&mut self, idx: usize) {
        let e = self.st["enemies"][idx].clone();
        let lvl = as_i64(e.get("lvl"));
        let diff = self.difficulty().clamp(0, 2) as usize;
        let df = DIFFICULTIES[diff];
        let h_lvl = as_i64(self.st["hero"].get("lvl"));
        let sixths = xp_level_sixths(h_lvl, lvl);
        let e_xp = e.get("xp").and_then(Value::as_i64).unwrap_or(1);
        let xp_num = (e_xp as i128)
            * (sixths as i128)
            * ((10000 + self.find_stat("xp_bp", 2) + comp_bonus_bp(self.st.get("shop"), "xp"))
                as i128)
            * (df.xp_pct as i128)
            * (early_xp_pct(h_lvl) as i128);
        let xp_den = (XP_PENALTY_LEVELS as i128) * 10000 * 100 * 100;
        let mut q = xp_num / xp_den;
        let r2 = (xp_num % xp_den) * 2;
        if r2 > xp_den || (r2 == xp_den && q % 2 == 1) {
            q += 1;
        }
        let mut xp = (q as i64).max(1);
        let is_rev = as_bool(e.get("rev"));
        if is_rev {
            xp = 0;
        }
        let is_boss = as_bool(e.get("boss"));
        let is_mini = as_bool(e.get("mini"));
        let is_elite = as_bool(e.get("elite"));
        if is_boss {
            let b = as_i64(self.st["stats"].get("bosses")) + 1;
            self.st["stats"]["bosses"] = json!(b);
        }

        let again = is_rev;
        if !again {
            self.ability_xp();
            let k = as_i64(self.st["stats"].get("kills")) + 1;
            self.st["stats"]["kills"] = json!(k);
            let mob_t = as_str(e.get("t")).to_string();
            self.best_kill(&mob_t);
            self.events.push(json!({
                "e": "die",
                "i": idx,
                "xp": xp,
                "boss": is_boss,
                "elite": is_elite,
                "mini": is_mini
            }));
        }

        // Material & support-stone drops (active in both client and local modes!)
        if !again {
            let mkind = if is_boss {
                "boss"
            } else if is_mini {
                "mini"
            } else if is_elite {
                "elite"
            } else {
                "normal"
            };
            let kills = as_i64(self.st["stats"].get("kills")) as u64;
            let idx_u = idx as u64;
            let mseed_in = kills
                .wrapping_mul(2246822519)
                .wrapping_add(idx_u.wrapping_mul(3266489917))
                .wrapping_add(1296127059) as u32;
            let mut mroll = DRng::new(i64::from(mix32(self.rng2.s ^ mix32(mseed_in))));
            let mmult = mat_drop_mult(mkind);
            for (mid, min_lvl, ppm) in MAT_DROPS {
                if lvl >= min_lvl && mroll.range_i(1, 1_000_000) <= ppm * mmult {
                    self.add_mat(mid, 1);
                    self.events
                        .push(json!({"e": "mat", "i": idx, "id": mid, "n": 1}));
                }
            }

            let sseed_in = kills
                .wrapping_mul(2654435769)
                .wrapping_add(idx_u.wrapping_mul(2246822507))
                .wrapping_add(1398034254) as u32;
            let mut sroll = DRng::new(i64::from(mix32(self.rng2.s ^ mix32(sseed_in))));
            let _ = SKILL_STONE_DROPS;
            let supp = if is_boss {
                STONE_SUP_PPM_BOSS
            } else if is_mini {
                STONE_SUP_PPM_MINI
            } else {
                0
            };
            if self.stone_drops
                && supp > 0
                && lvl >= STONE_SUP_LVL
                && sroll.range_i(1, 1_000_000) <= supp * self.stone_ppm_mult
            {
                let sup_id = self.roll_support(&mut sroll, lvl);
                if !sup_id.is_empty() {
                    let sstone = self.new_item(items::make_stone(&sup_id, 1, 0));
                    let sn = as_i64(self.st["stats"].get("stones")) + 1;
                    self.st["stats"]["stones"] = json!(sn);
                    self.rare_find(sstone, idx as i64, false);
                    self.events
                        .push(json!({"e": "stone", "i": idx, "id": sup_id, "gq": 0}));
                }
            }
        }

        // _loot_begin()
        let keep = if self.rare_mode == "local" {
            None
        } else {
            let prev_rng = self.rng;
            let one = DRng::new(i64::from(mix32(self.rng2.next())));
            let prev_rng2 = self.rng2;
            self.rng = one;
            self.rng2 = one;
            Some((prev_rng, prev_rng2))
        };

        let wave_done = self
            .st
            .get("enemies")
            .and_then(Value::as_array)
            .is_some_and(|arr| {
                arr.iter().all(|other| {
                    if self.rare_mode == "local" {
                        as_i64(other.get("hp")) <= 0
                    } else {
                        as_bool(other.get("dead"))
                    }
                })
            });
        if wave_done && !as_bool(self.st.get("wl")) {
            self.st["wl"] = json!(true);
            self.wave_loot(idx);
        }

        // _loot_end()
        if let Some((prev_rng, prev_rng2)) = keep {
            self.rng = prev_rng;
            self.rng2 = prev_rng2;
        }

        if xp > 0 {
            self.gain_xp(xp);
        }
    }

    fn roll_support(&self, r: &mut DRng, lvl: i64) -> String {
        let t = tables();
        let mut own: Vec<&str> = Vec::new();
        if let Some(slots) = self.st["hero"]["ab"]["slots"].as_array() {
            for s in slots.iter().filter_map(Value::as_str) {
                if let Some(ab) = t.skills.get(s) {
                    for sp in &ab.sups {
                        own.push(sp.as_str());
                    }
                }
            }
        }
        if !own.is_empty() && r.range_i(1, 100) <= STONE_SUP_OWN_PCT {
            let pick = r.range_i(0, (own.len() as i64) - 1) as usize;
            return own[pick].to_string();
        }
        let mut ids: Vec<&str> = Vec::new();
        let eff_lvl = lvl.max(STONE_SUP_LVL);
        for sp in &t.sup_order {
            if t.supports.get(sp).is_some_and(|d| d.lvl <= eff_lvl) {
                ids.push(sp.as_str());
            }
        }
        if ids.is_empty() {
            String::new()
        } else {
            let pick = r.range_i(0, (ids.len() as i64) - 1) as usize;
            ids[pick].to_string()
        }
    }

    fn wave_loot(&mut self, idx: usize) {
        let diff = self.difficulty().clamp(0, 2) as usize;
        let df = DIFFICULTIES[diff];
        let kind = as_str(self.st.get("enc")).to_string();
        let mut lvl = 1i64;
        if let Some(enemies) = self.st.get("enemies").and_then(Value::as_array) {
            for e in enemies {
                lvl = lvl.max(as_i64(e.get("lvl")));
            }
        }
        let drop = drop_table(&kind);

        if kind == "mini" {
            let cur_k = self.keys(-1) + 1;
            self.st["keys"][diff] = json!(cur_k);
            let rk = as_i64(self.st["run"].get("keys")) + 1;
            self.st["run"]["keys"] = json!(rk);
            self.events.push(json!({"e": "key", "i": idx, "n": 1}));
        }

        let pot_bp = (drop.potion_bp * (10000 + self.hs.potion_bp) / 10000).min(10000);
        let cur_pots = as_i64(self.st.get("potions"));
        let max_pots = self.max_potions();
        let pot_hit = if self.rare_mode != "local" {
            self.rng.chance_bp(pot_bp)
        } else {
            cur_pots < max_pots && self.rng.chance_bp(pot_bp)
        };
        if pot_hit && cur_pots < max_pots {
            self.st["potions"] = json!(cur_pots + 1);
            self.events.push(json!({"e": "potdrop", "i": idx}));
        }

        if self.rng.chance_bp(drop.gold_bp) {
            let last_lvl = as_i64(self.st["enemies"][idx].get("lvl"));
            let map_lvl = stage(
                as_i64(self.st.get("zone")),
                as_i64(self.st.get("depth")),
            )
            .lvl[0];
            let roll = self.rng.range_i(last_lvl * 800, last_lvl * 1200);
            let num = (drop.gold_mult as i128)
                * (roll as i128)
                * ((10000 + df.gold_bp * map_lvl) as i128);
            let den: i128 = 1000 * 10000;
            let mut gold = ((num + den / 2) / den) as i64;
            gold = gold * df.gold_pct / 100;
            if self.is_endless() {
                gold = gold * ENDLESS_GOLD_MULT_PCT / 100;
            }
            let added = self.add_gold(gold.max(1), true);
            self.events
                .push(json!({"e": "gold", "i": idx, "n": added}));
        }

        let mut rolls = drop.rolls;
        let weights = self.loot_weights_at(&kind, lvl, self.difficulty());
        if self.rare_mode != "local" && matches!(kind.as_str(), "boss" | "mini") {
            return;
        }
        if kind != "normal" && self.lfv("bossdrop_bp") > 0 {
            let bd = self.lfv("bossdrop_bp");
            rolls += bd / 10000;
            if bd % 10000 > 0 && self.rng.chance_bp(bd % 10000) {
                rolls += 1;
            }
        }
        rolls = rolls.min(1);
        for _ in 0..rolls {
            let pick = self.rng.weighted(&weights);
            if pick == 0 {
                continue;
            }
            let rar = (pick as i64) - 1;
            self.drop_item(idx as i64, lvl, rar, "", "", &[]);
        }
    }

    pub fn loot_weights_at(&self, kind: &str, lvl: i64, diff: i64) -> [i64; 5] {
        let drop = drop_table(kind);
        let t = (lvl - 1).clamp(0, MAX_LEVEL - 1);
        let mut w = [0i64; 5];
        for i in 0..5 {
            w[i] = drop.min[i] + (drop.max[i] - drop.min[i]) * t / (MAX_LEVEL - 1);
        }
        if lvl < MIN_LEGENDARY_LEVEL {
            w[3] += w[4];
            w[4] = 0;
        }
        let before = w[1] + w[2] + w[3] + w[4];
        let d_idx = diff.clamp(0, 2) as usize;
        let more = 10000 + self.hs.drop_bp + DIFFICULTIES[d_idx].loot_bp * lvl;
        w[1] = w[1] * more / 10000;
        let mf = self.find_stat("mf_bp", 0);
        for wi in &mut w[2..=4] {
            *wi = *wi * more / 10000 * (10000 + mf) / 10000;
        }
        w[0] = (w[0] - (w[1] + w[2] + w[3] + w[4] - before)).max(0);
        if diff >= 1 {
            let gone = w[1] + w[2];
            let add3 = w[3] * (RARE_ONLY_MULT_BP - 10000) / 10000;
            w[0] = (w[0] + gone - add3).max(0);
            w[1] = 0;
            w[2] = 0;
            w[3] += add3;
        }
        if self.is_endless() && diff == ENDLESS_DIFF {
            w[1] = 0;
            w[2] = 0;
            w[3] = (w[3] + w[4]) * ENDLESS_LEG_MULT;
            w[4] *= ENDLESS_LEG_MULT;
        }
        w[3] += w[4] * 7 / 10;
        w[0] += w[4] - w[4] * 7 / 10;
        w[4] = 0;
        let mut cut = 0i64;
        for i in 1..=3 {
            let pct = if i == 3 { RARE_DROP_PCT } else { GEAR_DROP_PCT };
            let keep = w[i] * pct / 100;
            cut += w[i] - keep;
            w[i] = keep;
        }
        w[0] += cut;
        w
    }

    fn drop_sigil(&mut self, idx: i64, sid: &str) {
        let mut sg = items::make_sigil(sid);
        let nid = as_i64(self.st.get("next_id"));
        sg["id"] = json!(nid);
        self.st["next_id"] = json!(nid + 1);
        self.st["stats"]["items"] = json!(as_i64(self.st["stats"].get("items")) + 1);
        let t = as_i64(sg.get("rar"));
        let sk = if t == RAR_LEGENDARY {
            "leg"
        } else if t == RAR_MYTHIC {
            "myth"
        } else {
            "div"
        };
        self.st["stats"][sk] = json!(as_i64(self.st["stats"].get(sk)) + 1);
        let to_stash = self.auto_stash(&sg);
        if !to_stash {
            if self.st["loot"].as_array().unwrap().len() < self.loot_cap() {
                self.st["loot"].as_array_mut().unwrap().push(sg.clone());
            } else if self.st["inv"].as_array().unwrap().len() < self.inv_cap() {
                self.st["inv"].as_array_mut().unwrap().push(sg.clone());
            } else {
                self.events.push(json!({
                    "e": "loot", "i": idx, "item": sg, "sold": false, "salv": false, "lost": true
                }));
                return;
            }
        }
        self.found_trade.push(nid);
        self.events.push(json!({
            "e": "loot", "i": idx, "item": sg, "sold": false, "salv": false, "auto": false, "stash": to_stash
        }));
    }

    fn drop_item(
        &mut self,
        idx: i64,
        lvl: i64,
        mut rar: i64,
        mut uq_id: &str,
        mut forced: &str,
        origin: &[i64],
    ) {
        let cls = as_str(self.st["hero"].get("cls")).to_string();
        let h_lvl = as_i64(self.st["hero"].get("lvl"));
        let (o_zone, o_depth, o_diff) = if origin.len() == 3 {
            (origin[0], origin[1], origin[2])
        } else {
            (
                as_i64(self.st.get("zone")),
                as_i64(self.st.get("depth")),
                self.difficulty(),
            )
        };
        let ancient_bp = if lvl >= ANCIENT_MIN_LEVEL {
            (ANCIENT_BP * (100 + self.lfv("anc_pct")) / 100).min(10000)
        } else {
            0
        };
        let own_bp = (OWN_CLASS_BP + self.lfv("own_bp")).min(9500);
        let mut top_il = stage_item_level(o_zone, o_depth, o_diff);
        if self.is_endless() && top_il > 0 {
            top_il += endless_il_bonus(as_i64(self.st.get("endless")));
        }

        if rar >= RAR_LEGENDARY {
            let s_tier = rar.min(RAR_DIVINE);
            if uq_id == "sig" {
                let s_cls = if self.rng2.chance_bp(own_bp) {
                    cls.as_str()
                } else {
                    ""
                };
                let s_id = items::roll_sigil(&mut self.rng2, s_tier, s_cls, "", lvl);
                if !s_id.is_empty() {
                    self.drop_sigil(idx, &s_id);
                    return;
                }
            }
            rar = RAR_RARE;
            uq_id = "";
            forced = "";
        }

        let item_lvl = if top_il > 0 {
            MAX_LEVEL
        } else {
            let rolled = lvl - self.rng.range_i(0, 2);
            let capped = if self.drop_cap {
                rolled.min(h_lvl)
            } else {
                rolled.min(MAX_LEVEL)
            };
            capped.clamp(1, MAX_LEVEL)
        };

        let mut item = items::generate(
            &mut self.rng,
            item_lvl,
            rar,
            &cls,
            "",
            "?",
            ancient_bp,
            own_bp,
            0,
            top_il,
            uq_id,
        );
        if as_i64(item.get("rar")) == RAR_RARE
            && item.get("uq").is_none()
            && items::item_level(&item) >= SHINY_MIN_IL
            && self.rng2.range_i(1, 10000) <= SHINY_BP
        {
            item["sh"] = json!(true);
        }
        items::roll_sockets(&mut self.rng2, &mut item);
        if o_diff > 0 {
            item["dq"] = json!(o_diff);
        }
        let nid = as_i64(self.st.get("next_id"));
        item["id"] = json!(nid);
        self.st["next_id"] = json!(nid + 1);
        self.st["stats"]["items"] = json!(as_i64(self.st["stats"].get("items")) + 1);
        let irar = as_i64(item.get("rar"));
        if irar >= RAR_LEGENDARY {
            self.st["stats"]["leg"] = json!(as_i64(self.st["stats"].get("leg")) + 1);
        }
        if irar == RAR_MYTHIC {
            self.st["stats"]["myth"] = json!(as_i64(self.st["stats"].get("myth")) + 1);
        }
        if irar >= RAR_DIVINE {
            self.st["stats"]["div"] = json!(as_i64(self.st["stats"].get("div")) + 1);
        }

        let filters = self.lfv("f_autosell") > 0;
        let mut sold = filters
            && rar <= RAR_LEGENDARY
            && as_bool(self.st["sellf"].get(rar.max(0) as usize));
        if sold
            && (irar >= RAR_MYTHIC
                || as_bool(item.get("aby"))
                || items::is_kon(&item)
                || !items::bulk_ok(&item))
        {
            sold = false;
        }
        let auto_sold = sold;
        let salvaged = sold && as_bool(self.st.get("salv")) && self.lfv("f_salvage") > 0;
        if !sold {
            if self.st["loot"].as_array().unwrap().len() < self.loot_cap() {
                self.st["loot"].as_array_mut().unwrap().push(item.clone());
            } else if self.lfv("f_fill") > 0
                && self.st["inv"].as_array().unwrap().len() < self.inv_cap()
            {
                self.st["inv"].as_array_mut().unwrap().push(item.clone());
            } else if (!forced.is_empty() || irar >= RAR_MYTHIC)
                && self.st["inv"].as_array().unwrap().len() < self.inv_cap()
            {
                self.st["inv"].as_array_mut().unwrap().push(item.clone());
            } else {
                sold = true;
            }
        }
        if salvaged {
            let yield_m = self.salvage_yield(&item);
            for (k, v) in yield_m {
                self.add_mat(&k, v);
            }
        } else if sold {
            let price = self.sell_price(&item);
            self.add_gold(price, false);
        } else if items::tradable(&item) {
            self.found_trade.push(nid);
        }
        self.events.push(json!({
            "e": "loot", "i": idx, "item": item, "sold": sold, "salv": salvaged, "auto": auto_sold
        }));
    }

    fn new_item(&mut self, mut item: Value) -> Value {
        let nid = as_i64(self.st.get("next_id"));
        item["id"] = json!(nid);
        self.st["next_id"] = json!(nid + 1);
        if items::is_blank(&item) {
            let seed = ((nid as u64).wrapping_mul(2654435761)
                .wrapping_add(as_i64(item.get("rar")) as u64)) as u32;
            let mut r = DRng::new(i64::from(mix32(seed)));
            let bslot = items::slot_base(as_str(item.get("slot")));
            let bcls = if bslot == "weapon" {
                as_str(item.get("cls"))
            } else {
                ""
            };
            let sid = items::roll_sigil(&mut r, as_i64(item.get("rar")), bcls, bslot, MAX_LEVEL);
            if !sid.is_empty() {
                let mut sg = items::make_sigil(&sid);
                sg["id"] = json!(nid);
                return sg;
            }
        }
        item
    }

    fn charm_open(&self) -> bool {
        self.charm_pages() > 0
    }

    fn charm_pages(&self) -> usize {
        as_i64(self.st["shop"].get("charm")).clamp(0, 10) as usize
    }

    fn sigil_open(&self) -> bool {
        self.sigil_pages() > 0
    }

    fn sigil_pages(&self) -> usize {
        as_i64(self.st["shop"].get("sigil")).clamp(0, 10) as usize
    }

    pub fn stash_cap(&self) -> usize {
        let extra = as_i64(self.st["shop"].get("pages")).clamp(0, 9) as usize;
        (1 + extra) * STASH_PAGE
    }

    fn stash_kind(item: &Value) -> &'static str {
        if as_str(item.get("sw")) == "g" {
            return "gear";
        }
        if items::is_bless(item) {
            "charm"
        } else if items::is_sigil(item) {
            "sigil"
        } else {
            "gear"
        }
    }

    pub fn stash_gear_len(&self) -> usize {
        self.st["stash"].as_array().map_or(0, |a| {
            a.iter()
                .filter(|x| Self::stash_kind(x) == "gear")
                .count()
        })
    }

    pub fn pouch_can_open(&self, item: &Value) -> bool {
        if !items::is_pouch(item) || as_bool(item.get("lock")) {
            return false;
        }
        let pid = as_str(item.get("pouch"));
        let Some((mat_id, amount)) = pouch_content(pid) else {
            return false;
        };
        !(mat_id == SMALL_TAZ && self.mat(SMALL_TAZ) + amount > SMALL_TAZ_MAX)
    }

    fn stash_room(&self, item: &Value) -> bool {
        let stash = self.st["stash"].as_array();
        match Self::stash_kind(item) {
            "charm" => {
                let n = stash.map_or(0, |a| a.iter().filter(|x| items::is_bless(x)).count());
                self.charm_open() && n < self.charm_pages() * CHARM_STASH
            }
            "sigil" => {
                let n = stash.map_or(0, |a| a.iter().filter(|x| Self::stash_kind(x) == "sigil").count());
                n < self.sigil_pages() * SIGIL_STASH
            }
            _ => {
                let n = stash.map_or(0, |a| a.iter().filter(|x| Self::stash_kind(x) == "gear").count());
                n < self.stash_cap()
            }
        }
    }

    fn auto_stash(&mut self, item: &Value) -> bool {
        let kind = if items::is_sigil(item) && self.sigil_open() {
            "sigil"
        } else if items::is_bless(item) && self.charm_open() {
            "charm"
        } else {
            ""
        };
        if kind.is_empty() {
            return false;
        }
        let on = self
            .st
            .get("astash")
            .and_then(Value::as_object)
            .and_then(|o| o.get(kind))
            .and_then(Value::as_bool)
            .unwrap_or(true);
        if !on || !self.stash_room(item) {
            return false;
        }
        self.st["stash"].as_array_mut().unwrap().push(item.clone());
        if !self.st.get("stash_new").is_some_and(Value::is_object) {
            self.st["stash_new"] = json!({});
        }
        let cur = as_i64(self.st["stash_new"].get(kind));
        self.st["stash_new"][kind] = json!((cur + 1).min(9999));
        true
    }

    fn rare_find(&mut self, item: Value, idx: i64, mail_ok: bool) {
        if items::is_bless(&item) && self.auto_stash(&item) {
            self.found_trade.push(as_i64(item.get("id")));
            self.events.push(json!({
                "e": "loot", "i": idx, "item": item, "sold": false, "salv": false, "stash": true
            }));
            return;
        }
        let mut placed = true;
        if items::is_minion(&item)
            || items::is_kon(&item)
            || items::is_stone(&item)
            || items::is_pouch(&item)
        {
            if self.st["loot"].as_array().unwrap().len() < self.loot_cap() {
                self.st["loot"].as_array_mut().unwrap().push(item.clone());
            } else if self.lfv("f_fill") > 0
                && self.st["inv"].as_array().unwrap().len() < self.inv_cap()
            {
                self.st["inv"].as_array_mut().unwrap().push(item.clone());
            } else {
                placed = false;
            }
        } else if self.st["inv"].as_array().unwrap().len() < self.inv_cap() {
            self.st["inv"].as_array_mut().unwrap().push(item.clone());
        } else if self.st["loot"].as_array().unwrap().len() < self.loot_cap() {
            self.st["loot"].as_array_mut().unwrap().push(item.clone());
        } else {
            placed = false;
        }
        if placed && items::tradable(&item) {
            self.found_trade.push(as_i64(item.get("id")));
        }
        if !placed && items::is_pouch(&item) {
            if mail_ok {
                self.send_mail("system", "mail_pouch_full", vec![], vec![item.clone()], 0);
                self.events.push(json!({
                    "e": "loot", "i": idx, "item": item, "sold": false, "salv": false, "mail": true
                }));
            } else {
                self.events.push(json!({
                    "e": "loot", "i": idx, "item": item, "sold": false, "salv": false, "lost": true
                }));
            }
            return;
        }
        if !placed {
            let price = self.sell_price(&item);
            self.add_gold(price, false);
        }
        self.events.push(json!({
            "e": "loot", "i": idx, "item": item, "sold": !placed, "salv": false
        }));
    }

    fn send_mail(&mut self, from: &str, sub: &str, arg: Vec<Value>, items_v: Vec<Value>, gold: i64) {
        let mid = as_i64(self.st.get("mail_n"));
        let m = json!({
            "id": mid,
            "from": from,
            "sub": sub,
            "arg": arg,
            "at": self.now,
            "items": items_v,
            "gold": gold,
            "done": 0
        });
        self.st["mail_n"] = json!(mid + 1);
        self.st["mail"].as_array_mut().unwrap().push(m);
        self.events.push(json!({"e": "mail", "id": mid}));
    }

    fn add_gold(&mut self, mut n: i64, with_bonus: bool) -> i64 {
        if with_bonus {
            n = n
                * (10000
                    + self.find_stat("gf_bp", 1)
                    + comp_bonus_bp(self.st.get("shop"), "gold"))
                / 10000;
        }
        let hg = as_i64(self.st["hero"].get("gold")) + n;
        let sg = as_i64(self.st["stats"].get("gold")) + n;
        self.st["hero"]["gold"] = json!(hg);
        self.st["stats"]["gold"] = json!(sg);
        n
    }

    fn add_mat(&mut self, id: &str, delta: i64) {
        let mut nv = self.mat(id) + delta;
        if id == SMALL_TAZ {
            nv = nv.min(SMALL_TAZ_MAX);
        }
        self.st["mats"][id] = json!(nv);
    }

    fn sell_price(&self, item: &Value) -> i64 {
        items::sell_price_base(item) * (100 + self.lfv("sell_pct")) / 100
    }

    fn salvage_yield(&self, item: &Value) -> BTreeMap<String, i64> {
        let il = items::item_level(item);
        let mut rar = as_i64(item.get("rar"));
        let sig = !items::bound_sigil(item).is_empty();
        if sig || SLOTS.contains(&as_str(item.get("slot"))) {
            rar = rar.min(RAR_RARE);
        }
        let mut out = salvage_base(rar, il);
        if rar >= RAR_RARE {
            *out.entry(SMALL_TAZ.to_string()).or_insert(0) +=
                il * il * SALVAGE_TAZ_Q / 1_000_000;
        }
        let up = as_i64(item.get("up"));
        if up > 0 {
            *out.entry(SMALL_TAZ.to_string()).or_insert(0) += up * SALVAGE_UP_TAZ;
        }
        if sig {
            *out.entry(FLAME_TAZ.to_string()).or_insert(0) += SALVAGE_SIGIL_FLAME;
        }
        out
    }

    fn gain_xp(&mut self, mut xp: i64) {
        self.st["stats"]["xp"] = json!(as_i64(self.st["stats"].get("xp")) + xp);
        let top = self.cap_level.min(MAX_LEVEL);
        if as_i64(self.st["hero"].get("lvl")) < MAX_LEVEL {
            if as_i64(self.st["hero"].get("lvl")) >= top {
                self.st["hero"]["xp"] = json!(0);
                return;
            }
            self.st["hero"]["xp"] = json!(as_i64(self.st["hero"].get("xp")) + xp);
            while as_i64(self.st["hero"].get("lvl")) < top {
                let cur_lvl = as_i64(self.st["hero"].get("lvl"));
                let need = xp_need(cur_lvl);
                let cur_xp = as_i64(self.st["hero"].get("xp"));
                if cur_xp < need {
                    break;
                }
                self.st["hero"]["xp"] = json!(cur_xp - need);
                self.st["hero"]["lvl"] = json!(cur_lvl + 1);
                self.auto_slot();
                self.recompute();
                self.st["hero"]["hp"] = json!(self.hs.max_hp);
                self.st["mana"] = json!(self.hs.max_mana);
                self.st["potions"] = json!(self.max_potions());
                self.events.push(json!({"e": "lvl", "lvl": cur_lvl + 1}));
                self.check_gates();
            }
            if as_i64(self.st["hero"].get("lvl")) < MAX_LEVEL {
                if as_i64(self.st["hero"].get("lvl")) >= top {
                    self.st["hero"]["xp"] = json!(0);
                }
                return;
            }
            xp = as_i64(self.st["hero"].get("xp"));
            self.st["hero"]["xp"] = json!(0);
        }
        let mut pxp = as_i64(self.st["hero"].get("pxp")) + xp;
        let mut plvl = as_i64(self.st["hero"].get("plvl"));
        while pxp >= paragon_xp_need(plvl) {
            pxp -= paragon_xp_need(plvl);
            plvl += 1;
            self.events.push(json!({"e": "plvl", "lvl": plvl}));
        }
        self.st["hero"]["pxp"] = json!(pxp);
        self.st["hero"]["plvl"] = json!(plvl);
    }

    fn ability_xp(&mut self) {
        let mut up = false;
        let slots: Vec<String> = self.st["hero"]["ab"]["slots"]
            .as_array()
            .map(|a| a.iter().map(|v| as_str(Some(v)).to_string()).collect())
            .unwrap_or_default();
        if let Some(gems) = self.st["hero"]["gems"].as_array_mut() {
            for (i, slot_obj) in gems.iter_mut().enumerate() {
                if slots.get(i).is_none_or(String::is_empty) {
                    continue;
                }
                let Some(g) = slot_obj.get_mut("g").filter(|v| v.is_object()) else {
                    continue;
                };
                if !items::is_support(g) {
                    let gl = as_i64(g.get("gl"));
                    if gl < MAX_ABILITY_LEVEL {
                        let gx = as_i64(g.get("gx")) + 1;
                        if gx >= ability_xp_need(gl) {
                            g["gx"] = json!(0);
                            g["gl"] = json!(gl + 1);
                            up = true;
                        } else {
                            g["gx"] = json!(gx);
                        }
                    }
                }
                if let Some(socks) = slot_obj.get_mut("s").and_then(Value::as_array_mut) {
                    for s in socks.iter_mut().take(STONE_SOCKETS) {
                        if s.is_object() && !items::is_support(s) {
                            let gl = as_i64(s.get("gl"));
                            if gl < MAX_ABILITY_LEVEL {
                                let gx = as_i64(s.get("gx")) + 1;
                                if gx >= ability_xp_need(gl) {
                                    s["gx"] = json!(0);
                                    s["gl"] = json!(gl + 1);
                                    up = true;
                                } else {
                                    s["gx"] = json!(gx);
                                }
                            }
                        }
                    }
                }
            }
        }
        if up {
            self.recompute();
        }
    }

    fn best_kill(&mut self, mob_type: &str) {
        let t = tables();
        let Some(m) = t.mobs.get(mob_type) else {
            return;
        };
        if !self.st.get("best").is_some_and(Value::is_object) {
            self.st["best"] = json!({});
        }
        let n = as_i64(self.st["best"].get(mob_type)) + 1;
        self.st["best"][mob_type] = json!(n);
        if n == 1 {
            self.events.push(json!({"e": "best_new", "t": mob_type}));
        }
        let need = BEST_KILLS[m.lead.clamp(0, 2) as usize];
        if n == need {
            self.events.push(json!({"e": "best_done", "t": mob_type}));
            self.recompute();
        }
    }

    fn best_mods(&self) -> Vec<(&'static str, i64)> {
        let mut sum: BTreeMap<&'static str, i64> = BTreeMap::new();
        let Some(best) = self.st.get("best").and_then(Value::as_object) else {
            return Vec::new();
        };
        let t = tables();
        for (mob_type, cnt_v) in best {
            let Some(m) = t.mobs.get(mob_type) else {
                continue;
            };
            let lead = m.lead.clamp(0, 2) as usize;
            let need = BEST_KILLS[lead];
            if need <= 0 || as_i64(Some(cnt_v)) < need {
                continue;
            }
            match lead {
                0 => {
                    *sum.entry("gf_bp").or_insert(0) += 200;
                    *sum.entry("xp_bp").or_insert(0) += 100;
                }
                1 => {
                    *sum.entry("mf_bp").or_insert(0) += 300;
                }
                _ => {
                    *sum.entry("dmg_bp").or_insert(0) += 200;
                    *sum.entry("hp_bp").or_insert(0) += 200;
                }
            }
        }
        sum.into_iter().collect()
    }

    fn wave_cleared(&mut self) {
        self.lt = self.tick();
        self.st["enemies"] = json!([]);
        self.st["ezones"] = json!([]);
        self.st["chan"] = json!({});
        self.st["zones"] = json!([]);
        self.st["phase"] = json!("travel");
        self.st["phase_t"] = json!(TRAVEL_TICKS);
        let wt_off = self
            .rng
            .range_i(-WAVE_RANDOM_MS / 100, WAVE_RANDOM_MS / 100)
            * 100;
        self.st["wt"] = json!((WAVE_BETWEEN_MS + wt_off).max(0));

        if as_i64(self.st.get("wave")) < self.cur_waves() {
            self.events.push(json!({"e": "wave"}));
            return;
        }
        if self.is_endless() {
            self.endless_done();
            return;
        }

        let zone = as_i64(self.st.get("zone"));
        let depth = as_i64(self.st.get("depth"));
        self.st["wave"] = json!(0);
        self.st["deaths_row"] = json!(0);
        if self.st.get("adv_at").is_some() && zone * 10 + depth >= as_i64(self.st.get("adv_at")) {
            self.st.as_object_mut().unwrap().remove("adv_at");
            self.st["adv_fail"] = json!(0);
        }
        if self.lfv("f_recover") > 0 {
            self.st["hero"]["hp"] = json!(self.hs.max_hp);
        }

        let diff = self.difficulty();
        if depth < DEPTHS_PER_ZONE {
            let cur_u = self.unlocked_val(diff, zone);
            self.set_unlocked_val(diff, zone, cur_u.max(depth + 1));
        }

        let key = self.rec_key(zone, depth, -1);
        let prev = self.st["rec"].get(&key).and_then(Value::as_array).cloned();
        let prev_n = prev.as_ref().map_or(0, |a| as_i64(a.first()));
        let prev_best = prev.as_ref().map_or(0, |a| as_i64(a.get(1)));
        let first = prev_n == 0;
        let took = self.tick() - as_i64(self.st["run"].get("t0"));
        let best = prev_best == 0 || took < prev_best;
        self.st["rec"][&key] = json!([prev_n + 1, if best { took } else { prev_best }]);

        if depth == DEPTHS_PER_ZONE {
            self.check_gates();
        }
        let s = self.st["stats"].clone();
        let run = self.st["run"].clone();
        self.st["last"] = json!({
            "t": took,
            "gold": as_i64(s.get("gold")) - as_i64(run.get("gold")),
            "xp": as_i64(s.get("xp")) - as_i64(run.get("xp")),
            "items": as_i64(s.get("items")) - as_i64(run.get("items")),
            "kills": as_i64(s.get("kills")) - as_i64(run.get("kills")),
            "first": first,
            "best": best && !first,
            "n": prev_n + 1,
            "keys": as_i64(run.get("keys")),
            "cor": self.corrupted(),
            "shard": as_str(run.get("shard"))
        });
        if self.corrupted() {
            self.st["stats"]["cor"] = json!(as_i64(self.st["stats"].get("cor")) + 1);
            self.st["cor"] = json!(0);
            self.events.push(json!({"e": "cleansed"}));
        }
        self.events.push(json!({
            "e": "depth", "zone": zone, "depth": depth, "first": first, "best": best && !first
        }));
        self.st["phase"] = json!("done");
        self.st["phase_t"] = json!(RERUN_TICKS);
        if self.key_blocked() {
            self.events.push(json!({"e": "nokey"}));
        }
    }

    fn endless_done(&mut self) {
        let n = as_i64(self.st.get("endless"));
        self.st["wave"] = json!(0);
        self.st["deaths_row"] = json!(0);
        if self.lfv("f_recover") > 0 {
            self.st["hero"]["hp"] = json!(self.hs.max_hp);
        }
        let first = n > as_i64(self.st.get("eb"));
        if first {
            self.st["eb"] = json!(n);
        }
        let took = self.tick() - as_i64(self.st["run"].get("t0"));
        let s = self.st["stats"].clone();
        let run = self.st["run"].clone();
        self.st["last"] = json!({
            "t": took,
            "gold": as_i64(s.get("gold")) - as_i64(run.get("gold")),
            "xp": as_i64(s.get("xp")) - as_i64(run.get("xp")),
            "items": as_i64(s.get("items")) - as_i64(run.get("items")),
            "kills": as_i64(s.get("kills")) - as_i64(run.get("kills")),
            "first": first,
            "best": false,
            "n": 1,
            "keys": as_i64(run.get("keys")),
            "cor": false,
            "shard": "",
            "en": n
        });
        self.st["phase"] = json!("done");
        self.st["phase_t"] = json!(RERUN_TICKS);
    }

    fn rec_key(&self, zone: i64, depth: i64, d: i64) -> String {
        let diff = if d < 0 { self.difficulty() } else { d };
        if diff == 0 {
            format!("{zone}-{depth}")
        } else {
            format!("d{diff}:{zone}-{depth}")
        }
    }

    pub fn stage_clears(&self, zone: i64, depth: i64, d: i64) -> i64 {
        let k = self.rec_key(zone, depth, d);
        self.st["rec"]
            .get(&k)
            .and_then(Value::as_array)
            .and_then(|a| a.first())
            .map_or(0, |v| as_i64(Some(v)))
    }

    pub fn stage_best(&self, zone: i64, depth: i64, d: i64) -> i64 {
        let k = self.rec_key(zone, depth, d);
        self.st["rec"]
            .get(&k)
            .and_then(Value::as_array)
            .and_then(|a| a.get(1))
            .map_or(0, |v| as_i64(Some(v)))
    }

    pub fn unlocked_val(&self, diff: i64, zone: i64) -> i64 {
        let z_idx = (zone - 1).clamp(0, ZONE_COUNT - 1) as usize;
        if diff == 0 {
            as_i64(self.st["unlocked"].get(z_idx))
        } else {
            as_i64(self.st["unl2"][(diff - 1) as usize].get(z_idx))
        }
    }

    fn set_unlocked_val(&mut self, diff: i64, zone: i64, val: i64) {
        let z_idx = (zone - 1).clamp(0, ZONE_COUNT - 1) as usize;
        if diff == 0 {
            self.st["unlocked"][z_idx] = json!(val);
        } else {
            self.st["unl2"][(diff - 1) as usize][z_idx] = json!(val);
        }
    }

    pub fn diff_open(&self, d: i64) -> bool {
        if d > self.cap_diff {
            return false;
        }
        d == 0 || (d > 0 && d < DIFFICULTIES.len() as i64 && self.unlocked_val(d, 1) > 0)
    }

    pub fn endless_open(&self) -> bool {
        self.cap_zone >= ZONE_COUNT
            && self.stage_clears(ZONE_COUNT, DEPTHS_PER_ZONE, ENDLESS_DIFF) > 0
    }

    pub fn endless_best(&self) -> i64 {
        as_i64(self.st.get("eb"))
    }

    pub fn endless_pick_max(&self) -> i64 {
        ENDLESS_MAX.min(self.endless_best() + 1)
    }

    fn endless_set(&mut self, n: i64) {
        let zd = endless_zd(n);
        self.st["endless"] = json!(n);
        self.st["diff"] = json!(ENDLESS_DIFF);
        self.st["zone"] = json!(zd[0]);
        self.st["depth"] = json!(zd[1]);
    }

    pub fn life_level(&self, id: &str) -> i64 {
        as_i64(self.st["life"].get(id))
    }

    pub fn life_error(&self, id: &str) -> &'static str {
        let Some(node) = tables().life_nodes.get(id) else {
            return "unknown";
        };
        if self.life_level(id) >= node.max {
            return "max_level";
        }
        let pre = life_pre(id);
        if !pre.is_empty() && self.life_level(pre) < 1 {
            return "need_skill";
        }
        if as_i64(self.st["hero"].get("gold")) < node.cost {
            return "no_gold";
        }
        ""
    }

    pub fn paragon_rank(&self, key: &str) -> i64 {
        as_i64(self.st["hero"]["pg"].get(key))
    }

    pub fn paragon_points_spent(&self) -> i64 {
        self.st["hero"]["pg"]
            .as_object()
            .map_or(0, |m| m.values().map(|v| as_i64(Some(v))).sum())
    }

    pub fn paragon_points_free(&self) -> i64 {
        as_i64(self.st["hero"].get("plvl")) * PARAGON_POINTS - self.paragon_points_spent()
    }

    pub fn paragon_error(&self, key: &str, n: i64) -> &'static str {
        let Some(cap) = paragon_max(key) else {
            return "unknown";
        };
        if n < 1 {
            return "unknown";
        }
        if cap > 0 && self.paragon_rank(key) + n > cap {
            return "max_level";
        }
        if self.paragon_points_free() < n {
            return "no_points";
        }
        ""
    }

    pub fn gem_count(&self, id: &str) -> i64 {
        as_i64(self.st["gems"].get(id))
    }

    fn add_gem(&mut self, id: &str, n: i64) {
        let left = self.gem_count(id) + n;
        if let Some(m) = self.st["gems"].as_object_mut() {
            if left > 0 {
                m.insert(id.to_string(), json!(left));
            } else {
                m.remove(id);
            }
        }
    }

    pub fn bless_slots(&self) -> usize {
        let h_lvl = as_i64(self.st["hero"].get("lvl"));
        BLESS_SLOT_LEVELS.iter().filter(|&&req| h_lvl >= req).count()
    }

    pub fn bless_slot_of(&self, bid: &str) -> Option<usize> {
        let arr = self.st["hero"]["bless"].as_array()?;
        for (i, v) in arr.iter().enumerate() {
            if v.is_object() && as_str(v.get("bl")) == bid {
                return Some(i);
            }
        }
        None
    }

    fn reset_transient(&mut self) {
        self.st["buffs"] = json!({});
        self.st["sh"] = json!({});
        self.st["sum"] = json!({});
        self.st["hfx"] = json!({});
        self.st["twin"] = json!(0);
        self.st["shield"] = json!(0);
        self.st["cd"] = json!({});
        self.st["gcd"] = json!(0);
        self.st["lock"] = json!(0);
        self.st["h_ch"] = json!(0);
        self.st["nth"] = json!({});
        self.st["tc"] = json!({});
        self.st["pot_cd"] = json!(0);
        self.st["pot_hot"] = json!(0);
        self.st["pot_tick"] = json!(0);
        self.st["ezones"] = json!([]);
        self.st["chan"] = json!({});
        self.st["zones"] = json!([]);
        if let Some(obj) = self.st.as_object_mut() {
            for k in ["pot_acc", "tr_acc", "hrun", "slain"] {
                obj.remove(k);
            }
        }
        self.recompute();
        self.st["hero"]["hp"] = json!(self.hs.max_hp);
    }

    fn check_gates(&mut self) {
        for d in 0..(DIFFICULTIES.len() as i64) {
            if !self.diff_open(d) {
                continue;
            }
            for z in 1..ZONE_COUNT.min(self.cap_zone) {
                if self.unlocked_val(d, z + 1) < 1 && self.stage_clears(z, DEPTHS_PER_ZONE, d) > 0
                {
                    self.set_unlocked_val(d, z + 1, 1);
                    self.events.push(json!({"e": "unlock", "zone": z + 1, "d": d}));
                }
            }
            if d + 1 <= self.cap_diff
                && d + 1 < DIFFICULTIES.len() as i64
                && !self.diff_open(d + 1)
                && self.stage_clears(ZONE_COUNT, DEPTHS_PER_ZONE, d) > 0
            {
                self.set_unlocked_val(d + 1, 1, 1);
                self.events.push(json!({"e": "diff", "d": d + 1}));
            }
        }
    }

    fn stage_after(&self) -> Option<(i64, i64)> {
        let mut nz = as_i64(self.st.get("zone"));
        let mut nd = as_i64(self.st.get("depth")) + 1;
        if nd > DEPTHS_PER_ZONE {
            nz += 1;
            nd = 1;
        }
        if nz > ZONE_COUNT || nd > self.unlocked_val(self.difficulty(), nz) {
            return None;
        }
        Some((nz, nd))
    }

    fn advance_ok(&self) -> bool {
        if self.is_uber() {
            return false;
        }
        if self.is_endless() {
            return as_bool(self.st.get("adv"))
                && as_i64(self.st.get("adv_hold")) <= 0
                && as_i64(self.st.get("endless")) < (as_i64(self.st.get("eb")) + 1).min(2000);
        }
        let z = as_i64(self.st.get("zone"));
        let d = as_i64(self.st.get("depth"));
        let adv = as_bool(self.st.get("adv"));
        if !adv || as_i64(self.st.get("adv_hold")) > 0 {
            if !(adv && stage_needs_key(z, d) && self.keys(-1) < 1) {
                return false;
            }
        }
        if let Some((nz, nd)) = self.stage_after() {
            if !(stage_needs_key(nz, nd) && self.keys(-1) < 1) {
                return true;
            }
        }
        let needs_here = stage_needs_key(z, d) && self.keys(-1) < 1;
        let needs_next = self
            .stage_after()
            .is_some_and(|(nz, nd)| stage_needs_key(nz, nd) && self.keys(-1) < 1);
        (needs_here || needs_next)
            && d != MINI_DEPTH
            && self.unlocked_val(self.difficulty(), z) >= MINI_DEPTH
    }

    fn advance(&mut self) {
        if !as_bool(self.st.get("adv")) {
            return;
        }
        if !self.advance_ok() {
            let hold = as_i64(self.st.get("adv_hold"));
            if hold > 0 {
                self.st["adv_hold"] = json!(hold - 1);
            }
            return;
        }
        if as_i64(self.st.get("adv_hold")) > 0 {
            self.st["adv_hold"] = json!(0);
        }
        if self.is_endless() {
            let next_en = as_i64(self.st.get("endless")) + 1;
            let zd = endless_zd(next_en);
            self.st["endless"] = json!(next_en);
            self.st["diff"] = json!(ENDLESS_DIFF);
            self.st["zone"] = json!(zd[0]);
            self.st["depth"] = json!(zd[1]);
            self.st["deaths_row"] = json!(0);
            return;
        }
        let (tz, td) = match self.stage_after() {
            Some((nz, nd)) if !(stage_needs_key(nz, nd) && self.keys(-1) < 1) => (nz, nd),
            _ => (as_i64(self.st.get("zone")), MINI_DEPTH),
        };
        self.st["zone"] = json!(tz);
        self.st["depth"] = json!(td);
        self.st["deaths_row"] = json!(0);
    }

    fn retreat(&mut self) {
        if !as_bool(self.st.get("adv")) || !as_bool(self.st.get("auto")) {
            return;
        }
        let deaths_row = as_i64(self.st.get("deaths_row"));
        if self.is_endless() {
            let en = as_i64(self.st.get("endless"));
            if deaths_row < ADV_DEATHS || en <= 1 {
                return;
            }
            let zd = endless_zd(en - 1);
            self.st["endless"] = json!(en - 1);
            self.st["diff"] = json!(ENDLESS_DIFF);
            self.st["zone"] = json!(zd[0]);
            self.st["depth"] = json!(zd[1]);
            let f = (as_i64(self.st.get("adv_fail")) + 1).min(ADV_HOLD.len() as i64);
            self.st["adv_fail"] = json!(f);
            self.st["adv_hold"] = json!(ADV_HOLD[(f - 1) as usize]);
            self.st["deaths_row"] = json!(0);
            return;
        }
        let z = as_i64(self.st.get("zone"));
        let d = as_i64(self.st.get("depth"));
        if stage_needs_key(z, d)
            && self.keys(-1) < 1
            && self.unlocked_val(self.difficulty(), z) >= MINI_DEPTH
        {
            self.st["depth"] = json!(MINI_DEPTH);
        } else if deaths_row >= ADV_DEATHS && (d > 1 || z > 1) {
            if d > 1 {
                self.st["depth"] = json!(d - 1);
            } else {
                self.st["zone"] = json!(z - 1);
                self.st["depth"] = json!(DEPTHS_PER_ZONE - 1);
            }
            let f = (as_i64(self.st.get("adv_fail")) + 1).min(ADV_HOLD.len() as i64);
            self.st["adv_fail"] = json!(f);
            self.st["adv_hold"] = json!(ADV_HOLD[(f - 1) as usize]);
            self.st["adv_at"] = json!(z * 10 + d);
        } else {
            return;
        }
        self.st["deaths_row"] = json!(0);
    }

    fn hero_die(&mut self, by: &str) {
        if self.phase() == "dead" {
            return;
        }
        self.lt = self.tick();
        self.dead_at = self.lt;
        self.st["slain"] = json!(by);
        self.st["hero"]["hp"] = json!(0);
        self.st["phase"] = json!("dead");
        self.st["phase_t"] = json!(self.dead_ticks());
        self.st["hfx"] = json!({});
        self.st["ezones"] = json!([]);
        self.st["stats"]["deaths"] = json!(as_i64(self.st["stats"].get("deaths")) + 1);
        self.st["deaths_row"] = json!(as_i64(self.st.get("deaths_row")) + 1);
        self.elixir_end("death");
    }

    fn revive(&mut self) {
        self.st["hero"]["hp"] = json!(self.hs.max_hp);
        self.st["mana"] = json!(self.hs.max_mana);
        self.st["buffs"] = json!({});
        self.st["sh"] = json!({});
        self.st["sum"] = json!({});
        self.st["hfx"] = json!({});
        self.st["twin"] = json!(0);
        self.retreat();
        self.restart_depth(false);
        self.events.push(json!({"e": "revive"}));
    }

    fn run_start(&mut self) {
        let s = self.st["stats"].clone();
        self.st["run"] = json!({
            "t0": self.tick(),
            "gold": as_i64(s.get("gold")),
            "xp": as_i64(s.get("xp")),
            "items": as_i64(s.get("items")),
            "kills": as_i64(s.get("kills")),
            "keys": 0
        });
    }

    fn restart_depth(&mut self, _roll_corruption: bool) {
        self.lt = self.tick();
        self.st["cor"] = json!(0);
        self.st["potions"] = json!(self.max_potions());
        let z = as_i64(self.st.get("zone"));
        if self.cur_needs_key()
            && self.keys(-1) < 1
            && self.unlocked_val(self.difficulty(), z) >= MINI_DEPTH
        {
            self.st["depth"] = json!(MINI_DEPTH);
            self.st["deaths_row"] = json!(0);
            self.events.push(json!({"e": "nokey_back"}));
        }
        if self.cur_needs_key() {
            if self.keys(-1) < 1 {
                self.st["enemies"] = json!([]);
                self.st["ezones"] = json!([]);
                self.st["wave"] = json!(0);
                self.st["phase"] = json!("nokey");
                self.st["phase_t"] = json!(0);
                self.st["h_ch"] = json!(0);
                self.st["lock"] = json!(0);
                self.st["gcd"] = json!(0);
                self.st["chan"] = json!({});
                self.st["zones"] = json!([]);
                self.events.push(json!({"e": "nokey"}));
                return;
            }
            let d = self.difficulty().clamp(0, 2) as usize;
            let k = self.keys(-1) - 1;
            self.st["keys"][d] = json!(k);
            self.events.push(json!({"e": "keyuse"}));
        }
        self.st["enemies"] = json!([]);
        self.st["ezones"] = json!([]);
        self.st["wave"] = json!(0);
        self.st["phase"] = json!("travel");
        self.st["phase_t"] = json!(TRAVEL_TICKS);
        self.st["wt"] = json!(WAVE_INITIAL_MS);
        self.st["h_ch"] = json!(0);
        self.st["lock"] = json!(0);
        self.st["gcd"] = json!(0);
        self.st["chan"] = json!({});
        self.st["zones"] = json!([]);
        self.run_start();
    }

    fn auto_slot(&mut self) {
        let h_lvl = as_i64(self.st["hero"].get("lvl"));
        let t = tables();
        let mut slots = Vec::with_capacity(ABILITY_SLOTS);
        for i in 0..ABILITY_SLOTS {
            let mut id = String::new();
            if let Some(g) = self.st["hero"]["gems"]
                .get(i)
                .and_then(|s| s.get("g"))
                .filter(|v| v.is_object())
            {
                let sid = as_str(g.get("sg"));
                if let Some(ab) = t.skills.get(sid) {
                    if h_lvl >= ab.lvl && h_lvl >= STONE_SLOT_LVL[i] && ab.kind == SLOT_KINDS[i] {
                        id = sid.to_string();
                    }
                }
            }
            slots.push(Value::String(id));
        }
        self.st["hero"]["ab"]["slots"] = Value::Array(slots.clone());
        self.st["hero"]["ab"]["sync"] = Value::Array(slots);
    }

    fn life_fx_source<'a>(id: &'a str, seed_n: i64) -> &'a str {
        let t = tables();
        let Some(base) = t.life_nodes.get(id) else {
            return id;
        };
        if base.kind == "camp" {
            return id;
        }
        if seed_n == 0 {
            let mut fill0 = "";
            for &k in &LIFE_KEYS {
                if t.life_nodes.get(k).is_some_and(|n| n.stat == "f_fill") {
                    fill0 = k;
                }
            }
            if id == LIFE_PACK_FIRST && !fill0.is_empty() {
                return fill0;
            }
            if id == fill0 {
                return LIFE_PACK_FIRST;
            }
            return id;
        }
        let mut mix: BTreeMap<&str, &str> = BTreeMap::new();
        for kind in ["small", "notable"] {
            let mut ids: Vec<&str> = Vec::new();
            for &k in &LIFE_KEYS {
                if t.life_nodes.get(k).is_some_and(|n| n.kind == kind) {
                    ids.push(k);
                }
            }
            let mut src = ids.clone();
            let offset = if kind == "small" { 0 } else { 7919 };
            let mut r = DRng::new(seed_n + offset);
            for i in (1..src.len()).rev() {
                let j = r.range_i(0, i as i64) as usize;
                src.swap(i, j);
            }
            for i in 0..ids.len() {
                mix.insert(ids[i], src[i]);
            }
        }
        let fill_key = mix
            .iter()
            .find(|&(&k, &v)| {
                k != LIFE_PACK_FIRST && t.life_nodes.get(v).is_some_and(|n| n.stat == "f_fill")
            })
            .map(|(&k, _)| k);
        if let Some(fk) = fill_key {
            if let (Some(&first_val), Some(&fk_val)) = (mix.get(LIFE_PACK_FIRST), mix.get(fk)) {
                mix.insert(LIFE_PACK_FIRST, fk_val);
                mix.insert(fk, first_val);
            }
        }
        mix.get(id).copied().unwrap_or(id)
    }

    fn life_recalc(&mut self) {
        self.lf.clear();
        self.lf.insert("f_autosell".to_string(), 1);
        self.lf.insert("f_salvage".to_string(), 1);
        let t = tables();
        let lseed = as_i64(self.st.get("lseed"));
        if let Some(life) = self.st.get("life").and_then(Value::as_object) {
            for (id, lv) in life {
                if !t.life_nodes.contains_key(id) {
                    continue;
                }
                let n = as_i64(Some(lv));
                if n <= 0 {
                    continue;
                }
                let src_id = Self::life_fx_source(id, lseed);
                if let Some(node) = t.life_nodes.get(src_id) {
                    if node.live && !node.stat.is_empty() {
                        *self.lf.entry(node.stat.clone()).or_insert(0) += node.per * n;
                    }
                }
            }
        }
    }

    pub fn recompute(&mut self) {
        self.auto_slot();
        self.life_recalc();
        self.hs = self.compute_stats();
        let cur_hp = as_i64(self.st["hero"].get("hp"));
        self.st["hero"]["hp"] = json!(cur_hp.min(self.hs.max_hp));
        if self.st.get("mana").is_some() {
            let cur_m = as_i64(self.st.get("mana"));
            self.st["mana"] = json!(cur_m.min(self.hs.max_mana));
        }
        if self.st.get("potions").is_some() {
            let cur_p = as_i64(self.st.get("potions"));
            self.st["potions"] = json!(cur_p.min(self.max_potions()));
        }
    }

    fn compute_stats(&self) -> HeroStats {
        let t = tables();
        let h = &self.st["hero"];
        let cls = as_str(h.get("cls"));
        let lvl = as_i64(h.get("lvl"));
        let primary_attr = class_primary(cls);

        let mut tot: BTreeMap<String, i64> = BTreeMap::new();
        let mut fx_seen: BTreeMap<String, bool> = BTreeMap::new();
        let mut add_stat = |k: &str, v: i64| {
            let key = if k == "main" { primary_attr } else { k };
            *tot.entry(key.to_string()).or_insert(0) += v;
        };

        if let Some(equip) = h.get("equip").and_then(Value::as_object) {
            for slot in EQUIP_SLOTS {
                let Some(item) = equip.get(slot).filter(|v| v.is_object()) else {
                    continue;
                };
                let fkey = items::effect_key(item);
                let fx_twice = !fkey.is_empty() && fx_seen.contains_key(&fkey);
                if !fkey.is_empty() {
                    fx_seen.insert(fkey, true);
                }
                if let Some(stats) = item.get("stats").and_then(Value::as_object) {
                    for k in stats.keys() {
                        add_stat(k, items::stat_of(item, k));
                    }
                }
                if items::is_kon(item) {
                    if let Some(kd) = t.kon_items.get(as_str(item.get("kon"))) {
                        for (mk, mv) in &kd.sec {
                            add_stat(mk, *mv);
                        }
                    }
                }
                if !fx_twice {
                    if let Some(u) = t.uniques.get(as_str(item.get("uq"))) {
                        for (mk, mv) in &u.mods {
                            add_stat(mk, *mv);
                        }
                    }
                }
                if let Some(soc) = item.get("soc").and_then(Value::as_array) {
                    for g in soc.iter().filter_map(Value::as_str) {
                        if let Some((gk, gv)) = gem_bonus(g, slot) {
                            add_stat(gk, gv);
                        }
                    }
                }
                let bsg = items::bound_sigil(item);
                if !bsg.is_empty() {
                    if let Some(sd) = t.sigils.get(bsg) {
                        for (mk, mv) in &sd.mods {
                            add_stat(mk, *mv);
                        }
                    }
                }
            }
        }

        let cur_minion = as_str(self.st.get("minion"));
        if !cur_minion.is_empty() {
            if let Some(md) = t.minions.get(cur_minion) {
                for (mk, mv) in &md.mods {
                    add_stat(mk, *mv);
                }
            }
        }

        if let Some(bless_arr) = h.get("bless").and_then(Value::as_array) {
            for bl in bless_arr.iter().filter(|v| v.is_object()) {
                if let Some(bd) = t.blessings.get(as_str(bl.get("bl"))) {
                    for (mk, mv) in &bd.mods {
                        add_stat(mk, *mv);
                    }
                }
            }
        }

        for &(ek, ev) in elixir_mods(self.elixir_id()) {
            add_stat(ek, ev);
        }

        for (bk, bv) in self.best_mods() {
            add_stat(bk, bv);
        }

        for k in ["gf_bp", "mf_bp", "xp_bp", "hp_bp", "dmg_bp"] {
            if let Some(&lv) = self.lf.get(k) {
                add_stat(k, lv);
            }
        }

        if let Some(pg) = h.get("pg").and_then(Value::as_object) {
            for (k, v) in pg {
                if let Some((stat, per)) = paragon_stat(k) {
                    add_stat(stat, as_i64(Some(v)) * per);
                }
            }
        }

        let get = |k: &str| *tot.get(k).unwrap_or(&0);
        let max_mana = BASE_MANA + get("mana");
        let primary = (HERO_PRIMARY + get(primary_attr)) * (10000 + get("primary_bp")) / 10000;
        let max_hp = ((HERO_HP + HERO_HP_PER_LEVEL * (lvl - 1) + get("hp"))
            * (10000 + get("hp_bp").max(-9000))
            / 10000)
            .max(1);
        let atk = tot.get("wdmg").copied().unwrap_or(1) + get("dmg_flat");
        let hit = (atk * (100 + primary) / 100 * class_dmg_pct(cls, lvl) / 100).max(1);
        let dmg_bp = get("dmg_bp");
        let shown = hit * (10000 + dmg_bp) / 10000;
        let dmg_min = (shown * (1000 - HIT_SPREAD_PM) / 1000).max(1);
        let dmg_max = (shown * (1000 + HIT_SPREAD_PM) / 1000).max(dmg_min);
        let wspd = tot.get("wspd").copied().unwrap_or(100);
        let aspd_bp = get("aspd_bp");
        let aspd = ((10000 + aspd_bp) * wspd / 100).max(1000);
        let atk_need = class_atk_ms(cls) * 100;
        let crit_bp = (HERO_CRIT_BP + get("crit_bp")).clamp(0, CAP_CRIT_BP);
        let critdmg_bp = HERO_CRITDMG_BP + get("critdmg_bp");
        let a_str = if primary_attr == "str" {
            primary
        } else {
            get("str")
        };
        let a_int = if primary_attr == "int" {
            primary
        } else {
            get("int")
        };
        let a_dex = if primary_attr == "dex" {
            primary
        } else {
            get("dex")
        };
        let armor = (get("armor") + a_str) * (10000 + get("armor_bp")) / 10000;
        let mres = (get("mres") + a_int) * (10000 + get("mres_bp")) / 10000;
        let dodge_bp =
            (HERO_DODGE_BP + class_dodge_bp(cls) + get("dodge_bp")).clamp(0, CAP_DODGE_BP);
        let dr_bp = get("dr_bp") + class_guard_bp(cls, lvl);
        let cdr_bp = get("cdr_bp").clamp(0, CAP_CDR_BP);
        let mcr_bp = get("mcr_bp").min(CAP_MCR_BP);
        let critres_bp = (get("critres_bp")
            + if a_dex > 0 {
                a_dex * 10000 / (a_dex + DEX_CRITRES)
            } else {
                0
            })
        .min(CAP_RES_BP);

        HeroStats {
            max_hp,
            max_mana,
            primary,
            atk,
            hit,
            dmg_bp,
            dmg_min,
            dmg_max,
            wspd,
            aspd_bp,
            aspd,
            atk_need,
            crit_bp,
            critdmg_bp,
            armor,
            mres,
            dodge_bp,
            dr_bp,
            gf_bp: get("gf_bp"),
            mf_bp: get("mf_bp"),
            xp_bp: get("xp_bp"),
            drop_bp: self.lfv("drop_bp"),
            boss_bp: get("boss_bp") + class_boss_bp(cls),
            potions: get("potions"),
            potion_bp: get("potion_bp") + self.lfv("potion_bp"),
            revive_bp: get("revive_bp").min(CAP_REVIVE_BP),
            cdr_bp,
            mcr_bp,
            potcd_bp: get("potcd_bp").min(CAP_POTCD_BP),
            bigdr_bp: get("bigdr_bp").min(CAP_BIGDR_BP),
            critres_bp,
        }
    }

    fn act_rng(&self, it: &Value) -> DRng {
        if self.rare_mode == "client" {
            DRng::new(i64::from(mix32(as_i64(it.get("roll")).max(1) as u32)))
        } else {
            self.rng
        }
    }

    fn inv_index(&self, id: i64) -> Option<usize> {
        self.st["inv"]
            .as_array()?
            .iter()
            .position(|it| as_i64(it.get("id")) == id)
    }

    fn find_intent_item_mut(&mut self, it: &Value) -> Option<&mut Value> {
        if let Some(id_v) = it.get("id") {
            let id = as_i64(Some(id_v));
            let in_equip = self.st["hero"]["equip"]
                .as_object()
                .and_then(|eq| {
                    eq.iter()
                        .find(|(_, v)| v.is_object() && as_i64(v.get("id")) == id)
                        .map(|(k, _)| k.clone())
                });
            if let Some(slot) = in_equip {
                return self.st["hero"]["equip"].get_mut(&slot);
            }
            if let Some(idx) = self.inv_index(id) {
                return self.st["inv"].as_array_mut()?.get_mut(idx);
            }
            return None;
        }
        let slot = as_str(it.get("slot")).to_string();
        self.st["hero"]["equip"]
            .get_mut(&slot)
            .filter(|v| v.is_object())
    }

    fn give_bless(&mut self, bid: &str, idx: i64) {
        let item = self.new_item(items::make_bless(bid));
        self.st["stats"]["bless"] = json!(as_i64(self.st["stats"].get("bless")) + 1);
        self.st["run"]["bless"] = json!(as_i64(self.st["run"].get("bless")) + 1);
        let rar = as_i64(item.get("rar"));
        let n_ev = self.events.len();
        self.rare_find(item, idx, false);
        let stashed = self.events[n_ev..]
            .iter()
            .any(|e| as_bool(e.get("stash")));
        self.events.push(json!({
            "e": "bless", "i": idx, "id": bid, "rar": rar, "stash": stashed
        }));
    }

    fn give_kon(&mut self, kid: &str, idx: i64) {
        let item = self.new_item(items::make_kon(kid));
        self.st["stats"]["kon"] = json!(as_i64(self.st["stats"].get("kon")) + 1);
        self.rare_find(item, idx, false);
        self.events.push(json!({"e": "kon", "i": idx, "id": kid}));
    }

    fn give_pouch(&mut self, pid: &str, idx: i64, mail_ok: bool) {
        let item = self.new_item(items::make_pouch(pid));
        self.st["stats"]["pouches"] = json!(as_i64(self.st["stats"].get("pouches")) + 1);
        let rar = as_i64(item.get("rar"));
        let n_ev = self.events.len();
        self.rare_find(item, idx, mail_ok);
        if self.events[n_ev..].iter().any(|e| as_bool(e.get("lost"))) {
            return;
        }
        self.events
            .push(json!({"e": "pouch", "i": idx, "id": pid, "rar": rar}));
    }

    fn grant_minion(&mut self, mid: &str, idx: i64) {
        let item = self.new_item(items::make_minion(mid));
        self.st["stats"]["minions"] = json!(as_i64(self.st["stats"].get("minions")) + 1);
        self.rare_find(item, idx, false);
        self.events
            .push(json!({"e": "minion", "i": idx, "id": mid}));
    }

    fn grant_item(
        &mut self,
        rar: i64,
        lvl: i64,
        seed_v: u32,
        uq_id: &str,
        abyssal: bool,
        origin: &[i64],
    ) {
        let prev_rng = self.rng;
        let prev_rng2 = self.rng2;
        let one = DRng::new(i64::from(mix32(seed_v)));
        self.rng = one;
        self.rng2 = one;
        self.drop_item(
            -1,
            lvl.clamp(1, 999),
            rar.clamp(0, RAR_DIVINE),
            uq_id,
            if abyssal { "aby" } else { "top" },
            origin,
        );
        self.rng = prev_rng;
        self.rng2 = prev_rng2;
    }

    fn parse_origin(text: &str) -> Vec<i64> {
        let p: Vec<&str> = text.split('.').collect();
        if p.len() != 3 {
            return Vec::new();
        }
        let (Ok(z), Ok(d), Ok(df)) = (p[0].parse::<i64>(), p[1].parse::<i64>(), p[2].parse::<i64>())
        else {
            return Vec::new();
        };
        if z < 1
            || z > ZONE_COUNT
            || d < 1
            || d > DEPTHS_PER_ZONE
            || df < 0
            || df >= DIFFICULTIES.len() as i64
        {
            return Vec::new();
        }
        vec![z, d, df]
    }

    /// Port of `Sim.apply_intent(it)` covering packets, upgrades, gear/loot/stage automation,
    /// and market/mail state transitions. Returns `""` on success or an error code string.
    pub fn apply_intent(&mut self, it: &Value) -> String {
        let action = as_str(it.get("a"));
        match action {
            "packet" => self.apply_packet(it),
            "upgrade" => self.apply_upgrade(it),
            "equip" | "bless_equip" => self.apply_equip(it),
            "unequip" => {
                let slot = as_str(it.get("slot")).to_string();
                let Some(item) = self.st["hero"]["equip"].get(&slot).filter(|v| v.is_object()).cloned() else {
                    return "no_item".into();
                };
                if self.st["inv"].as_array().unwrap().len() >= self.inv_cap() {
                    return "inv_full".into();
                }
                self.st["inv"].as_array_mut().unwrap().push(item);
                self.st["hero"]["equip"].as_object_mut().unwrap().remove(&slot);
                self.equip_order.retain(|s| s != &slot);
                self.recompute();
                String::new()
            }
            "bless_unequip" => {
                let slot = as_i64(it.get("slot"));
                if slot < 0 || slot >= BLESS_SLOT_LEVELS.len() as i64 {
                    return "no_item".into();
                }
                let Some(item) = self.st["hero"]["bless"]
                    .get(slot as usize)
                    .filter(|v| v.is_object())
                    .cloned()
                else {
                    return "no_item".into();
                };
                if self.st["inv"].as_array().unwrap().len() >= self.inv_cap() {
                    return "inv_full".into();
                }
                self.st["inv"].as_array_mut().unwrap().push(item);
                self.st["hero"]["bless"][slot as usize] = Value::Null;
                self.recompute();
                String::new()
            }
            "sell" => {
                let id = as_i64(it.get("id"));
                let Some(idx) = self.inv_index(id) else {
                    return "no_item".into();
                };
                let item = self.st["inv"][idx].clone();
                if as_bool(item.get("lock")) {
                    return "item_locked".into();
                }
                if items::is_pouch(&item) {
                    return "pouch_no_sell".into();
                }
                let price = self.sell_price(&item);
                self.add_gold(price, false);
                self.st["inv"].as_array_mut().unwrap().remove(idx);
                String::new()
            }
            "sell_all" => {
                let max_rar = as_i64(it.get("max_rar")).clamp(0, BULK_BTN_MAX_RAR);
                let inv = self.st["inv"].as_array().cloned().unwrap_or_default();
                let mut keep = Vec::new();
                for item in inv {
                    if as_i64(item.get("rar")) <= max_rar
                        && !as_bool(item.get("lock"))
                        && !items::is_fixed(&item)
                        && !items::tradable(&item)
                        && items::bulk_ok(&item)
                    {
                        let p = self.sell_price(&item);
                        self.add_gold(p, false);
                    } else {
                        keep.push(item);
                    }
                }
                self.st["inv"] = Value::Array(keep);
                String::new()
            }
            "salvage" => {
                let id = as_i64(it.get("id"));
                for list_key in ["inv", "loot"] {
                    let pos = self.st[list_key]
                        .as_array()
                        .and_then(|a| a.iter().position(|x| as_i64(x.get("id")) == id));
                    if let Some(i) = pos {
                        let item = self.st[list_key][i].clone();
                        if as_bool(item.get("lock")) {
                            return "item_locked".into();
                        }
                        if items::is_fixed(&item) {
                            return "bless_fixed".into();
                        }
                        if items::is_kon(&item) {
                            return "kon_fixed".into();
                        }
                        if items::is_blank(&item) {
                            return if as_i64(item.get("rar")) == RAR_DIVINE {
                                "divine_unknown"
                            } else {
                                "mythic_unknown"
                            }
                            .into();
                        }
                        let y = self.salvage_yield(&item);
                        for (mk, mv) in y {
                            self.add_mat(&mk, mv);
                        }
                        self.st[list_key].as_array_mut().unwrap().remove(i);
                        return String::new();
                    }
                }
                "no_item".into()
            }
            "salvage_all" => {
                let max_rar = as_i64(it.get("max_rar")).clamp(0, BULK_BTN_MAX_RAR);
                let inv = self.st["inv"].as_array().cloned().unwrap_or_default();
                let mut keep = Vec::new();
                let mut n = 0usize;
                for item in inv {
                    if as_i64(item.get("rar")) <= max_rar
                        && !as_bool(item.get("lock"))
                        && !items::is_fixed(&item)
                        && !items::is_kon(&item)
                        && items::bulk_ok(&item)
                    {
                        let y = self.salvage_yield(&item);
                        for (mk, mv) in y {
                            self.add_mat(&mk, mv);
                        }
                        n += 1;
                    } else {
                        keep.push(item);
                    }
                }
                self.st["inv"] = Value::Array(keep);
                if n > 0 { String::new() } else { "no_item".into() }
            }
            "take" => {
                let id = as_i64(it.get("id"));
                let pos = self.st["loot"]
                    .as_array()
                    .and_then(|a| a.iter().position(|x| as_i64(x.get("id")) == id));
                let Some(i) = pos else {
                    return "no_item".into();
                };
                if self.st["inv"].as_array().unwrap().len() >= self.inv_cap() {
                    return "inv_full".into();
                }
                let item = self.st["loot"].as_array_mut().unwrap().remove(i);
                self.st["inv"].as_array_mut().unwrap().push(item);
                String::new()
            }
            "take_all" => {
                let cap = self.inv_cap();
                while !self.st["loot"].as_array().unwrap().is_empty()
                    && self.st["inv"].as_array().unwrap().len() < cap
                {
                    let item = self.st["loot"].as_array_mut().unwrap().remove(0);
                    self.st["inv"].as_array_mut().unwrap().push(item);
                }
                if self.st["loot"].as_array().unwrap().is_empty() {
                    String::new()
                } else {
                    "inv_full".into()
                }
            }
            "loot_sell_all" => {
                let loot = self.st["loot"].as_array().cloned().unwrap_or_default();
                let mut keep = Vec::new();
                for item in loot {
                    if as_i64(item.get("rar")) > BULK_SELL_MAX_RAR
                        || as_bool(item.get("lock"))
                        || items::is_fixed(&item)
                        || items::tradable(&item)
                    {
                        keep.push(item);
                    } else {
                        let p = self.sell_price(&item);
                        self.add_gold(p, false);
                    }
                }
                self.st["loot"] = Value::Array(keep);
                String::new()
            }
            "loot_salvage_all" => {
                let loot = self.st["loot"].as_array().cloned().unwrap_or_default();
                let mut keep = Vec::new();
                let mut ns = 0usize;
                for item in loot {
                    if as_i64(item.get("rar")) > BULK_SELL_MAX_RAR
                        || as_bool(item.get("lock"))
                        || items::is_fixed(&item)
                        || items::tradable(&item)
                        || items::is_kon(&item)
                        || !SLOTS.contains(&as_str(item.get("slot")))
                        || !items::bulk_ok(&item)
                    {
                        keep.push(item);
                    } else {
                        let y = self.salvage_yield(&item);
                        for (mk, mv) in y {
                            self.add_mat(&mk, mv);
                        }
                        ns += 1;
                    }
                }
                self.st["loot"] = Value::Array(keep);
                if ns > 0 { String::new() } else { "no_item".into() }
            }
            "goto" => {
                let z = as_i64(it.get("zone"));
                let d = as_i64(it.get("depth"));
                let dd = it
                    .get("diff")
                    .map_or(self.difficulty(), |v| as_i64(Some(v)));
                if !self.diff_open(dd)
                    || z > self.cap_zone
                    || z < 1
                    || z > ZONE_COUNT
                    || d < 1
                    || d > self.unlocked_val(dd, z)
                {
                    return "locked".into();
                }
                if stage_needs_key(z, d) && self.keys(dd) < 1 {
                    return "no_key".into();
                }
                self.st["diff"] = json!(dd);
                self.st["zone"] = json!(z);
                self.st["depth"] = json!(d);
                self.st["deaths_row"] = json!(0);
                self.st["uber"] = json!("");
                self.st["endless"] = json!(0);
                if self.phase() != "dead" {
                    self.restart_depth(true);
                }
                String::new()
            }
            "adv" => {
                let on = it.get("on").and_then(Value::as_bool).unwrap_or(true);
                self.st["adv"] = json!(on);
                self.st["adv_hold"] = json!(0);
                self.st["adv_fail"] = json!(0);
                self.st.as_object_mut().unwrap().remove("adv_at");
                if on && !as_bool(self.st.get("auto")) {
                    self.st["auto"] = json!(true);
                }
                if self.phase() == "done" {
                    self.st["phase_t"] = json!(RERUN_TICKS);
                    self.lt = self.tick();
                }
                String::new()
            }
            "auto" => {
                let on = it.get("on").and_then(Value::as_bool).unwrap_or(true);
                self.st["auto"] = json!(on);
                if !on {
                    self.st["adv"] = json!(false);
                }
                if self.phase() == "done" {
                    self.st["phase_t"] = json!(RERUN_TICKS);
                    self.lt = self.tick();
                }
                String::new()
            }
            "rerun" => {
                if self.phase() == "dead" {
                    return "dead".into();
                }
                if self.cur_needs_key() && self.keys(-1) < 1 {
                    return "no_key".into();
                }
                self.restart_depth(true);
                String::new()
            }
            "life" => {
                let id = as_str(it.get("id")).to_string();
                let err = self.life_error(&id);
                if !err.is_empty() {
                    return err.into();
                }
                let cost = tables().life_nodes[&id].cost;
                let hg = as_i64(self.st["hero"].get("gold")) - cost;
                self.st["hero"]["gold"] = json!(hg);
                let next_lv = self.life_level(&id) + 1;
                self.st["life"][&id] = json!(next_lv);
                self.recompute();
                String::new()
            }
            "paragon" => {
                let key = as_str(it.get("id")).to_string();
                let mut n = it.get("n").map_or(1, |v| as_i64(Some(v))).max(1);
                if let Some(cap) = paragon_max(&key) {
                    n = n.min(self.paragon_points_free());
                    if cap > 0 {
                        n = n.min(cap - self.paragon_rank(&key));
                    }
                    if n < 1 {
                        return if cap > 0 && self.paragon_rank(&key) >= cap {
                            "max_level"
                        } else {
                            "no_points"
                        }
                        .into();
                    }
                }
                let err = self.paragon_error(&key, n);
                if !err.is_empty() {
                    return err.into();
                }
                let next_rank = self.paragon_rank(&key) + n;
                self.st["hero"]["pg"][&key] = json!(next_rank);
                self.recompute();
                String::new()
            }
            "paragon_reset" => {
                if self.paragon_points_spent() == 0 {
                    return "no_points".into();
                }
                self.st["hero"]["pg"] = json!({});
                self.recompute();
                String::new()
            }
            "endless" => {
                if !self.endless_open() {
                    return "locked".into();
                }
                let en = as_i64(it.get("n"));
                if en <= 0 {
                    if !self.is_endless() {
                        return String::new();
                    }
                    let back = self
                        .st
                        .get("ef")
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_else(|| vec![json!(ZONE_COUNT), json!(DEPTHS_PER_ZONE), json!(ENDLESS_DIFF)]);
                    let bz = back.first().map_or(ZONE_COUNT, |v| as_i64(Some(v))).clamp(1, ZONE_COUNT);
                    let bd = back.get(1).map_or(DEPTHS_PER_ZONE, |v| as_i64(Some(v))).clamp(1, DEPTHS_PER_ZONE);
                    let bdf = back
                        .get(2)
                        .map_or(ENDLESS_DIFF, |v| as_i64(Some(v)))
                        .clamp(0, (DIFFICULTIES.len() as i64) - 1);
                    self.st["endless"] = json!(0);
                    self.st["diff"] = json!(bdf);
                    self.st["zone"] = json!(bz);
                    self.st["depth"] = json!(bd);
                } else {
                    if en > self.endless_pick_max() {
                        return "locked".into();
                    }
                    if !self.is_endless() {
                        self.st["ef"] = json!([
                            as_i64(self.st.get("zone")),
                            as_i64(self.st.get("depth")),
                            self.difficulty()
                        ]);
                    }
                    self.st["uber"] = json!("");
                    self.endless_set(en);
                }
                self.st["deaths_row"] = json!(0);
                self.st["adv_hold"] = json!(0);
                self.st["adv_fail"] = json!(0);
                self.st.as_object_mut().unwrap().remove("adv_at");
                if self.phase() == "dead" {
                    return String::new();
                }
                self.reset_transient();
                self.restart_depth(true);
                String::new()
            }
            "gem_set" => {
                let g_id = as_str(it.get("gem")).to_string();
                if gem_info(&g_id).is_none() || self.gem_count(&g_id) < 1 {
                    return "no_gem".into();
                }
                let Some(item_mut) = self.find_intent_item_mut(it) else {
                    return "no_item".into();
                };
                if items::corrupted(item_mut) {
                    return "corrupted".into();
                }
                let Some(free) = items::free_socket(item_mut) else {
                    return "no_socket".into();
                };
                item_mut["soc"][free] = json!(g_id);
                self.add_gem(&g_id, -1);
                self.recompute();
                String::new()
            }
            "gem_craft" => {
                let c_id = as_str(it.get("gem")).to_string();
                let c_n = it
                    .get("n")
                    .map_or(1, |v| as_i64(Some(v)))
                    .clamp(1, INTENT_N_MAX);
                let Some((ty, tier)) = gem_info(&c_id) else {
                    return "unknown".into();
                };
                if tier < 2 {
                    return "unknown".into();
                }
                let c_from = format!("{ty}{}", tier - 1);
                if self.gem_count(&c_from) < GEM_CRAFT_COUNT * c_n {
                    return "no_gem".into();
                }
                let c_gold = GEM_CRAFT_GOLD[(tier - 2) as usize] * c_n;
                let hg = as_i64(self.st["hero"].get("gold"));
                if hg < c_gold {
                    return "no_gold".into();
                }
                self.st["hero"]["gold"] = json!(hg - c_gold);
                self.add_gem(&c_from, -(GEM_CRAFT_COUNT * c_n));
                self.add_gem(&c_id, c_n);
                String::new()
            }
            "stash" => {
                let id = as_i64(it.get("id"));
                let Some(idx) = self.inv_index(id) else {
                    return "no_item".into();
                };
                let mut item = self.st["inv"][idx].clone();
                if self.stash_gear_len() >= self.stash_cap() {
                    return "stash_full".into();
                }
                if items::is_bless(&item) || items::is_sigil(&item) {
                    item["sw"] = json!("g");
                } else if let Some(obj) = item.as_object_mut() {
                    obj.remove("sw");
                }
                self.st["stash"].as_array_mut().unwrap().push(item);
                self.st["inv"].as_array_mut().unwrap().remove(idx);
                String::new()
            }
            "pouch_open" => {
                let id = as_i64(it.get("id"));
                for list_key in ["inv", "loot", "stash"] {
                    let pos = self.st[list_key]
                        .as_array()
                        .and_then(|a| a.iter().position(|x| as_i64(x.get("id")) == id));
                    if let Some(i) = pos {
                        let pitem = self.st[list_key][i].clone();
                        if !items::is_pouch(&pitem) {
                            return "no_item".into();
                        }
                        if as_bool(pitem.get("lock")) {
                            return "item_locked".into();
                        }
                        let pid = as_str(pitem.get("pouch")).to_string();
                        let Some((mat_id, amount)) = pouch_content(&pid) else {
                            return "no_item".into();
                        };
                        if mat_id == SMALL_TAZ && self.mat(SMALL_TAZ) + amount > SMALL_TAZ_MAX {
                            return "pouch_taz_full".into();
                        }
                        self.st[list_key].as_array_mut().unwrap().remove(i);
                        if mat_id == "gold" {
                            let hg = as_i64(self.st["hero"].get("gold")) + amount;
                            self.st["hero"]["gold"] = json!(hg);
                        } else {
                            self.add_mat(mat_id, amount);
                        }
                        self.st["stats"]["pouch_open"] =
                            json!(as_i64(self.st["stats"].get("pouch_open")) + 1);
                        return String::new();
                    }
                }
                "no_item".into()
            }
            "minion_use" => {
                let id = as_i64(it.get("id"));
                for list_key in ["inv", "loot", "stash"] {
                    let pos = self.st[list_key]
                        .as_array()
                        .and_then(|a| a.iter().position(|x| as_i64(x.get("id")) == id));
                    if let Some(i) = pos {
                        let mitem = self.st[list_key][i].clone();
                        if !items::is_minion(&mitem) {
                            return "no_item".into();
                        }
                        let mid = as_str(mitem.get("mn")).to_string();
                        if !tables().minions.contains_key(&mid) {
                            return "no_item".into();
                        }
                        let cur = as_i64(self.st["minions"].get(&mid));
                        if cur >= PET_MAX_STARS {
                            return "minion_max".into();
                        }
                        self.st[list_key].as_array_mut().unwrap().remove(i);
                        self.st["minions"][&mid] = json!((cur + 1).min(PET_MAX_STARS));
                        if as_str(self.st.get("minion")).is_empty() {
                            self.st["minion"] = json!(mid);
                        }
                        self.recompute();
                        return String::new();
                    }
                }
                "no_item".into()
            }
            "mail_claim" => {
                let id = as_i64(it.get("id"));
                let pos = self.st["mail"]
                    .as_array()
                    .and_then(|a| a.iter().position(|m| as_i64(m.get("id")) == id));
                let Some(mi) = pos else {
                    return "no_mail".into();
                };
                if as_i64(self.st["mail"][mi].get("done")) != 0 {
                    return "mail_claimed".into();
                }
                let items_in = self.st["mail"][mi]["items"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default();
                let gold = as_i64(self.st["mail"][mi].get("gold"));
                if self.st["inv"].as_array().unwrap().len() + items_in.len() > self.inv_cap() {
                    return "mail_space".into();
                }
                for item in items_in {
                    self.st["inv"].as_array_mut().unwrap().push(item);
                }
                if gold > 0 {
                    self.add_gold(gold, false);
                }
                let done_at = it.get("now").map_or(self.now, |v| as_i64(Some(v))).max(1);
                self.st["mail"][mi]["done"] = json!(done_at);
                // Prune old claimed mails beyond MAIL_KEEP
                let mail_arr = self.st["mail"].as_array_mut().unwrap();
                let mut done_n = mail_arr
                    .iter()
                    .filter(|m| as_i64(m.get("done")) != 0)
                    .count();
                let mut k = 0usize;
                while done_n > MAIL_KEEP && k < mail_arr.len() {
                    if as_i64(mail_arr[k].get("done")) != 0 && as_i64(mail_arr[k].get("id")) != id {
                        mail_arr.remove(k);
                        done_n -= 1;
                    } else {
                        k += 1;
                    }
                }
                String::new()
            }
            "auction_upload" => {
                let id = as_i64(it.get("id"));
                let Some(idx) = self.inv_index(id) else {
                    return "no_item".into();
                };
                let item = self.st["inv"][idx].clone();
                if as_bool(item.get("lock")) {
                    return "item_locked".into();
                }
                let gid = items::game_id(&item);
                if !items::steam_tradable(&item) || gid.is_empty() {
                    return "not_tradable".into();
                }
                self.st["inv"].as_array_mut().unwrap().remove(idx);
                let lid = as_i64(self.st["auction"].get("n"));
                let at = it.get("now").map_or(self.now, |v| as_i64(Some(v)));
                self.st["auction"]["list"].as_array_mut().unwrap().push(json!({
                    "lid": lid,
                    "gid": gid,
                    "item": item,
                    "at": at,
                    "iid": ""
                }));
                self.st["auction"]["n"] = json!(lid + 1);
                String::new()
            }
            "auction_confirm" => {
                let lid = as_i64(it.get("lid"));
                let iid = as_str(it.get("iid")).to_string();
                if iid.is_empty() {
                    return "auction_gone".into();
                }
                if let Some(list) = self.st["auction"]["list"].as_array_mut() {
                    if let Some(entry) = list.iter_mut().find(|l| as_i64(l.get("lid")) == lid) {
                        entry["iid"] = json!(iid);
                        return String::new();
                    }
                }
                "auction_gone".into()
            }
            "auction_fail" => {
                let lid = as_i64(it.get("lid"));
                let pos = self.st["auction"]["list"]
                    .as_array()
                    .and_then(|a| a.iter().position(|l| as_i64(l.get("lid")) == lid));
                let Some(i) = pos else {
                    return "auction_gone".into();
                };
                if !as_str(self.st["auction"]["list"][i].get("iid")).is_empty() {
                    return "auction_gone".into();
                }
                let entry = self.st["auction"]["list"].as_array_mut().unwrap().remove(i);
                self.send_mail("auction", "mail_upload_failed", vec![], vec![entry["item"].clone()], 0);
                String::new()
            }
            "steam_sync" => {
                let mut have: BTreeMap<String, String> = BTreeMap::new();
                if let Some(inv_arr) = it.get("inv").and_then(Value::as_array) {
                    for x in inv_arr {
                        have.insert(
                            as_str(x.get("iid")).to_string(),
                            as_str(x.get("gid")).to_string(),
                        );
                    }
                }
                let mut mine: BTreeMap<String, bool> = BTreeMap::new();
                let list = self.st["auction"]["list"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default();
                let mut keep_l = Vec::new();
                for l in list {
                    let iid = as_str(l.get("iid")).to_string();
                    if !iid.is_empty() && !have.contains_key(&iid) {
                        continue;
                    }
                    mine.insert(iid, true);
                    keep_l.push(l);
                }
                self.st["auction"]["list"] = Value::Array(keep_l);
                let mut recv = Vec::new();
                for (iid, gid) in have {
                    if !mine.contains_key(&iid) && items::from_game_id(&gid).is_some() {
                        recv.push(json!({"iid": iid, "gid": gid}));
                    }
                }
                self.st["auction"]["recv"] = Value::Array(recv);
                String::new()
            }
            _ => "unknown".into(),
        }
    }

    fn apply_packet(&mut self, it: &Value) -> String {
        let gids = it
            .get("gids")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let mut to_mail: Vec<Value> = Vec::new();
        let t = tables();

        for gid_v in gids {
            let gid = as_str(Some(&gid_v));
            let parts: Vec<&str> = gid.split(':').collect();
            if parts.len() == 3 && parts[0] == "mail" {
                let inner = format!("{}:{}", parts[1], parts[2]);
                if let Some(m_item) = items::from_game_id(&inner) {
                    let ni = self.new_item(m_item);
                    to_mail.push(ni);
                }
                continue;
            }
            if !self.st.get("shop").is_some_and(Value::is_object) {
                self.st["shop"] = shop_empty();
            }
            if !self.st.get("skins").is_some_and(Value::is_object) {
                self.st["skins"] = json!({});
            }
            if parts.len() == 2 && parts[0] == "stars" {
                if let Ok(n) = parts[1].parse::<i64>() {
                    let cur = as_i64(self.st["shop"].get("stars"));
                    self.st["shop"]["stars"] = json!((cur + n.clamp(1, 100_000)).min(1_000_000));
                }
                continue;
            }
            if parts.len() == 2 && parts[0] == "gold" {
                if let Ok(n) = parts[1].parse::<i64>() {
                    let cur = as_i64(self.st["hero"].get("gold"));
                    self.st["hero"]["gold"] = json!(cur + n.clamp(1, 1_000_000_000));
                }
                continue;
            }
            if let Some(unlock_id) = gid.strip_prefix("unlock:") {
                match unlock_id {
                    "market" => self.st["shop"]["market"] = json!(1),
                    "charm" => {
                        let cur = as_i64(self.st["shop"].get("charm"));
                        self.st["shop"]["charm"] = json!((cur + 1).min(10));
                    }
                    "sigil" => {
                        let cur = as_i64(self.st["shop"].get("sigil"));
                        self.st["shop"]["sigil"] = json!((cur + 1).min(10));
                    }
                    "page" => {
                        let cur = as_i64(self.st["shop"].get("pages"));
                        self.st["shop"]["pages"] = json!((cur + 1).min(9));
                    }
                    _ => {}
                }
                continue;
            }
            if parts.len() == 3 && parts[0] == "mats" && ALL_MATS.contains(&parts[1]) {
                if let Ok(n) = parts[2].parse::<i64>() {
                    let gm = n.clamp(1, 99999);
                    self.add_mat(parts[1], gm);
                    self.events
                        .push(json!({"e": "mat", "i": -1, "id": parts[1], "n": gm}));
                }
            } else if parts.len() == 2 && parts[0] == "petstone" {
                self.add_mat(PET_STONE, 1);
                self.events
                    .push(json!({"e": "mat", "i": -1, "id": PET_STONE, "n": 1}));
            } else if parts.len() == 2 && parts[0] == "minion" && t.minions.contains_key(parts[1]) {
                self.grant_minion(parts[1], -1);
            } else if parts.len() == 2 && parts[0] == "bless" && t.blessings.contains_key(parts[1])
            {
                self.give_bless(parts[1], -1);
            } else if parts.len() == 2 && parts[0] == "kon" && t.kon_items.contains_key(parts[1]) {
                self.give_kon(parts[1], -1);
            } else if parts.len() == 2 && parts[0] == "pouch" && pouch_content(parts[1]).is_some() {
                self.give_pouch(parts[1], -1, false);
            } else if parts.len() == 2 && parts[0] == "sigil" && t.sigils.contains_key(parts[1]) {
                let sg_item = self.new_item(items::make_sigil(parts[1]));
                if self.st["inv"].as_array().unwrap().len() < self.inv_cap() {
                    self.st["inv"].as_array_mut().unwrap().push(sg_item);
                } else {
                    to_mail.push(sg_item);
                }
            } else if parts.len() >= 4 && parts[0] == "item" {
                if let (Ok(rar), Ok(lvl), Ok(seed_v)) = (
                    parts[1].parse::<i64>(),
                    parts[2].parse::<i64>(),
                    parts[3].parse::<u32>(),
                ) {
                    let uq = parts.get(4).copied().unwrap_or("");
                    let origin = parts
                        .get(5)
                        .map_or_else(Vec::new, |s| Self::parse_origin(s));
                    self.grant_item(rar, lvl, seed_v, uq, false, &origin);
                }
            } else if parts.len() >= 3 && parts[0] == "aby" {
                if let (Ok(lvl), Ok(seed_v)) = (parts[1].parse::<i64>(), parts[2].parse::<u32>()) {
                    let origin = parts
                        .get(3)
                        .map_or_else(Vec::new, |s| Self::parse_origin(s));
                    self.grant_item(RAR_LEGENDARY, lvl, seed_v, "", true, &origin);
                }
            }
        }

        while !to_mail.is_empty() {
            let chunk: Vec<Value> = to_mail
                .drain(..MAIL_ITEMS.min(to_mail.len()))
                .collect();
            self.send_mail("system", "mail_returned", vec![], chunk, 0);
        }
        String::new()
    }

    fn apply_upgrade(&mut self, it: &Value) -> String {
        if self.rare_mode == "client" && it.get("roll").is_none() {
            return "need_roll".into();
        }
        let mut r = self.act_rng(it);
        let flame_have = self.mat(FLAME_TAZ);
        let (item_id, u_cost, u_chance, u_err) = {
            let Some(u_item) = self.find_intent_item_mut(it) else {
                return "no_item".into();
            };
            (
                as_i64(u_item.get("id")),
                items::upgrade_cost(u_item),
                items::upgrade_chance(u_item),
                items::upgrade_error(u_item),
            )
        };
        if !u_err.is_empty() {
            return u_err.into();
        }
        if flame_have < u_cost {
            return "no_flame".into();
        }
        self.st["mats"][FLAME_TAZ] = json!(flame_have - u_cost);
        let u_ok = r.range_i(1, 100) <= u_chance;
        let new_up = {
            let u_item = self.find_intent_item_mut(it).expect("item still exists");
            if u_ok {
                let up = as_i64(u_item.get("up")) + 1;
                u_item["up"] = json!(up);
                let fn_v = as_i64(u_item.get("fn")) + 1;
                u_item["fn"] = json!(fn_v);
            }
            as_i64(u_item.get("up"))
        };
        self.last_upgrade = Some(json!({"id": item_id, "ok": u_ok, "up": new_up}));
        self.st["stats"]["upg_try"] = json!(as_i64(self.st["stats"].get("upg_try")) + 1);
        self.recompute();
        self.events
            .push(json!({"e": "upgraded", "id": item_id, "ok": u_ok, "up": new_up}));
        String::new()
    }

    fn apply_equip(&mut self, it: &Value) -> String {
        let id = as_i64(it.get("id"));
        let Some(idx) = self.inv_index(id) else {
            return "no_item".into();
        };
        let item = self.st["inv"][idx].clone();
        if items::is_bless(&item) {
            let mut b_to = it.get("to").map_or(-1, |v| as_i64(Some(v)));
            let h_lvl = as_i64(self.st["hero"].get("lvl"));
            let open_slots = BLESS_SLOT_LEVELS.iter().filter(|&&req| h_lvl >= req).count() as i64;
            if open_slots <= 0 {
                return "bless_level".into();
            }
            let bid = as_str(item.get("bl"));
            let Some(bd) = tables().blessings.get(bid) else {
                return "no_item".into();
            };
            let cls = as_str(self.st["hero"].get("cls"));
            if !bd.cls.is_empty() && bd.cls != cls {
                return "bless_class".into();
            }
            if let Some(at) = self.bless_slot_of(bid) {
                if b_to < 0 || at as i64 != b_to {
                    return "bless_same".into();
                }
            }
            if b_to < 0 {
                for bi in 0..open_slots {
                    if self.st["hero"]["bless"][bi as usize].is_null() {
                        b_to = bi;
                        break;
                    }
                }
                if b_to < 0 {
                    return "bless_full".into();
                }
            }
            if b_to >= open_slots {
                return "bless_locked".into();
            }
            self.st["inv"].as_array_mut().unwrap().remove(idx);
            let old = self.st["hero"]["bless"][b_to as usize].clone();
            if old.is_object() {
                self.st["inv"].as_array_mut().unwrap().insert(idx, old);
            }
            self.st["hero"]["bless"][b_to as usize] = item;
            self.recompute();
            return String::new();
        }
        if as_str(it.get("a")) == "bless_equip" {
            return "no_item".into();
        }
        if items::is_minion(&item) {
            return "minion_item".into();
        }
        if items::is_pouch(&item) {
            return self.apply_intent(&json!({"a": "pouch_open", "id": id}));
        }
        if items::is_sigil(&item) {
            return "sigil_equip".into();
        }
        let cls = as_str(self.st["hero"].get("cls")).to_string();
        let h_lvl = as_i64(self.st["hero"].get("lvl"));
        let err = items::equip_error(&item, &cls, h_lvl);
        if !err.is_empty() {
            return err.into();
        }
        let base_slot = items::slot_base(as_str(item.get("slot"))).to_string();
        let req_to = as_str(it.get("to"));
        let slot = if base_slot == "ring" {
            if req_to == "ring" || req_to == "ring2" {
                req_to.to_string()
            } else if self.st["hero"]["equip"]
                .get("ring")
                .is_none_or(Value::is_null)
            {
                "ring".to_string()
            } else {
                "ring2".to_string()
            }
        } else {
            base_slot
        };
        let e_key = items::effect_key(&item);
        if !e_key.is_empty() {
            for other in EQUIP_SLOTS {
                if other != slot {
                    if let Some(worn) = self.st["hero"]["equip"].get(other).filter(|v| v.is_object())
                    {
                        if items::effect_key(worn) == e_key {
                            return "same_unique".into();
                        }
                    }
                }
            }
        }
        self.st["inv"].as_array_mut().unwrap().remove(idx);
        let old = self.st["hero"]["equip"].get(&slot).cloned();
        if let Some(old_it) = old.filter(Value::is_object) {
            self.st["inv"].as_array_mut().unwrap().insert(idx, old_it);
        }
        self.st["hero"]["equip"][&slot] = item;
        if !self.equip_order.contains(&slot) {
            self.equip_order.push(slot);
        }
        self.recompute();
        String::new()
    }
}

fn pick_lanes(k: usize, wr: &mut DRng) -> Vec<i64> {
    let n = LANES;
    if k <= 1 {
        return vec![n / 2];
    }
    let mut all: Vec<i64> = (0..n).collect();
    if k == 2 {
        let a = wr.range_i(0, n - 1);
        let opts: Vec<i64> = (0..n).filter(|&i| (i - a).abs() > 1).collect();
        let b = *wr.pick(&opts).unwrap();
        return vec![a, b];
    }
    for i in (1..(n as usize)).rev() {
        let j = wr.range_i(0, i as i64) as usize;
        all.swap(i, j);
    }
    all.truncate(k.min(n as usize));
    all
}

fn make_champion(e: &mut Value, trait_id: &str, lvl: i64) {
    let Some(tr) = trait_def(trait_id) else {
        return;
    };
    let hp = (as_i64(e.get("mhp")) * CHAMP_HP_PCT / 100 * tr.hp / 100).max(1);
    let dmg = (as_i64(e.get("dmg")) * CHAMP_DMG_PCT / 100 * tr.dmg / 100).max(1);
    e["tr"] = json!(trait_id);
    e["lvl"] = json!(lvl);
    e["hp"] = json!(hp);
    e["mhp"] = json!(hp);
    e["dmg"] = json!(dmg);
    e["dmin"] = json!((dmg * 9 / 10).max(1));
    e["dmax"] = json!((dmg * 11 / 10).max(1));
    e["aspd"] = json!(as_i64(e.get("aspd")) * tr.aspd / 100);
    e["mvp"] = json!(as_i64(e.get("mvp")) * tr.mv / 100);
    e["size"] = json!(as_i64(e.get("size")) * CHAMP_SIZE_PCT / 100);
    e["xp"] = json!(as_i64(e.get("xp")) * CHAMP_XP_MULT);
    e["big"] = json!(true);
}

fn endless_mods(n: i64) -> Vec<&'static str> {
    if n <= 0 {
        return Vec::new();
    }
    let count = if n >= 1400 {
        5
    } else if n >= 700 {
        4
    } else if n >= 150 {
        3
    } else if n >= 50 {
        2
    } else {
        1
    };
    let seed = ((n as u64).wrapping_mul(7919).wrapping_add(104729)) as u32;
    let mut r = DRng::new(i64::from(mix32(seed)));
    let mut pool = vec!["swift", "brutal", "ironhide", "leeching", "enraged", "warded"];
    let mut out = Vec::with_capacity(count);
    for _ in 0..count.min(pool.len()) {
        let j = r.range_i(0, (pool.len() as i64) - 1) as usize;
        out.push(pool.remove(j));
    }
    out
}

/// Helper to build a JSON claim array `["sp"]` / `["k", idx]` / `["wc"]` / etc.
pub fn claim_sp() -> Value {
    json!(["sp"])
}

pub fn claim_k(idx: usize) -> Value {
    json!(["k", idx as i64])
}

pub fn claim_wc() -> Value {
    json!(["wc"])
}

pub fn claim_rr() -> Value {
    json!(["rr"])
}

pub fn claim_hd() -> Value {
    json!(["hd"])
}

pub fn claim_hr() -> Value {
    json!(["hr"])
}

/// Replay a sequence of `(tick, claim)` tuples through `DkoLedger`, stopping at `to_tick`.
pub fn replay_segment<F>(
    ledger: &mut DkoLedger,
    claims: &[(i64, Value)],
    to_tick: i64,
    mut seed_fn: F,
) -> Result<(), String>
where
    F: FnMut(i64) -> Option<u32>,
{
    for (tick, c) in claims {
        ledger.ledger_at(*tick, &mut seed_fn);
        let err = ledger.claim(c);
        if !err.is_empty() {
            return Err(format!("claim {c} at tick {tick} rejected: {err}"));
        }
    }
    ledger.ledger_at(to_tick, &mut seed_fn);
    Ok(())
}

/// Utility to convert `serde_json::Map` cleanly when needed.
pub fn ensure_map(v: &mut Value) -> &mut Map<String, Value> {
    if !v.is_object() {
        *v = Value::Object(Map::new());
    }
    v.as_object_mut().unwrap()
}
