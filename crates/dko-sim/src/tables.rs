//! Static gameplay tables and exact integer math ported from Dungekon Online
//! (`Defs`, `DeskData`, `ForgeData`, `GemData`, `EndlessData`, `ShopData`, `CompData`).

use serde::Deserialize;
use std::collections::BTreeMap;
use std::sync::OnceLock;

pub const VERSION: i64 = 14;
pub const TICKS_PER_SEC: i64 = 10;
pub const TICK_MS: i64 = 100;
pub const DEPTHS_PER_ZONE: i64 = 7;
pub const ZONE_COUNT: i64 = 10;
pub const MINI_DEPTH: i64 = 4;
pub const MAX_LEVEL: i64 = 70;
pub const INV_BASE: usize = 40;
pub const INV_CAP: usize = 60;
pub const LOOT_CAP: usize = 14;
pub const LOOT_CAP_MAX: usize = 26;
pub const MAX_UPGRADE: i64 = 12;
pub const UPG_PCT: i64 = 5;
pub const UPG_CHANCE_PCT: [i64; 12] = [100, 90, 80, 70, 60, 45, 40, 40, 30, 20, 20, 20];
pub const UPG_FLAME: [i64; 12] = [1, 2, 4, 5, 7, 10, 15, 18, 22, 26, 30, 35];

pub const LANES: i64 = 5;
pub const SPAWN_DIST: i64 = 200;
pub const COLUMN_DM: i64 = 10;
pub const HERO_MOVE_DM: i64 = 30;
pub const HERO_SIZE_DM: i64 = 3;
pub const HERO_HP: i64 = 100;
pub const HERO_HP_PER_LEVEL: i64 = 16;
pub const HERO_PRIMARY: i64 = 10;
pub const HERO_CRIT_BP: i64 = 500;
pub const HERO_CRITDMG_BP: i64 = 15000;
pub const HERO_DODGE_BP: i64 = 500;
pub const BASE_MANA: i64 = 100;
pub const GLOBAL_COOLDOWN_MS: i64 = 750;
pub const DEATH_DELAY_MS: i64 = 1500;
pub const REVIVE_MS: i64 = 8000;
pub const DEAD_TICKS: i64 = (DEATH_DELAY_MS + REVIVE_MS) / TICK_MS;
pub const DEAD_MIN_TICKS: i64 = (DEATH_DELAY_MS + 1000) / TICK_MS;
pub const TRAVEL_TICKS: i64 = 16;
pub const RERUN_TICKS: i64 = 40;
pub const WAVE_INITIAL_MS: i64 = 2000;
pub const WAVE_BETWEEN_MS: i64 = 2500;
pub const WAVE_RANDOM_MS: i64 = 300;
pub const POTION_BASE: i64 = 3;
pub const POTION_AT_DEFAULT: i64 = 50;

pub const ABILITY_SLOTS: usize = 4;
pub const STONE_SOCKETS: usize = 1;
pub const STONE_SLOT_LVL: [i64; 4] = [1, 5, 10, 20];
pub const SLOT_KINDS: [&str; 4] = ["basic", "strong", "special", "special"];
pub const MAX_ABILITY_LEVEL: i64 = 20;
pub const ABILITY_XP_BASE: i64 = 135;
pub const SKILL_STONE_DROPS: bool = false;
pub const STONE_SUP_LVL: i64 = 40;
pub const STONE_SUP_PPM_MINI: i64 = 2000;
pub const STONE_SUP_PPM_BOSS: i64 = 2500;
pub const STONE_SUP_OWN_PCT: i64 = 40;
pub const STONE_SELL: i64 = 40;

pub const BULK_SELL_MAX_RAR: i64 = 2;
pub const BULK_BTN_MAX_RAR: i64 = 2;
pub const RARE_ONLY_MULT_BP: i64 = 15000;
pub const GEAR_DROP_PCT: i64 = 75;
pub const RARE_DROP_PCT: i64 = 65;

pub const RAR_COMMON: i64 = 0;
pub const RAR_UNCOMMON: i64 = 1;
pub const RAR_RARE: i64 = 2;
pub const RAR_LEGENDARY: i64 = 3;
pub const RAR_MYTHIC: i64 = 4;
pub const RAR_DIVINE: i64 = 5;

pub const SLOTS: [&str; 10] = [
    "weapon",
    "helm",
    "shoulders",
    "chest",
    "gloves",
    "belt",
    "pants",
    "boots",
    "necklace",
    "ring",
];
pub const EQUIP_SLOTS: [&str; 11] = [
    "weapon",
    "helm",
    "shoulders",
    "chest",
    "gloves",
    "belt",
    "pants",
    "boots",
    "necklace",
    "ring",
    "ring2",
];
pub const SLOT_WEIGHTS: [i64; 10] = [10; 10];
pub const CLASS_KEYS: [&str; 6] = [
    "knight",
    "ranger",
    "mage",
    "assassin",
    "monk",
    "elementalist",
];
pub const DMG_TYPES: [&str; 6] = ["physical", "fire", "cold", "lightning", "poison", "arcane"];

pub const RARITY_PRIMARY: [i64; 6] = [1, 2, 4, 4, 4, 4];
pub const RARITY_SECONDARY: [i64; 6] = [0, 0, 3, 1, 2, 3];
pub const RARITY_BONUS_PCT: [i64; 6] = [20, 40, 50, 60, 60, 90];
pub const GREATER_MAX: [i64; 6] = [0, 0, 0, 0, 1, 4];
pub const GREATER_BP: [i64; 6] = [0, 0, 0, 0, 1500, 2500];
pub const GREATER_PCT: i64 = 150;
pub const VARIATION_MIN_PM: i64 = 850;
pub const VARIATION_MAX_PM: i64 = 1150;
pub const ITEM_LEVELS_PER_LEVEL: i64 = 10;
pub const WEAPON_SPEED_MIN: i64 = 80;
pub const WEAPON_SPEED_MAX: i64 = 120;
pub const WEAPON_DMG_FLAT: i64 = 5;
pub const HIT_SPREAD_PM: i64 = 100;
pub const ANCIENT_BP: i64 = 1000;
pub const ANCIENT_MIN_LEVEL: i64 = 70;
pub const MIN_LEGENDARY_LEVEL: i64 = 10;
pub const OWN_CLASS_BP: i64 = 7000;
pub const DIFF_ITEM_LEVEL: [[i64; 2]; 3] = [[0, 0], [800, 900], [900, 1000]];
pub const DIFF_ITEM_LEVEL_SPREAD: i64 = 10;
pub const WEAPON_ICONS: i64 = 24;
pub const LEGEND_NAMES: i64 = 8;
pub const CAPPED_STAT_IL: i64 = 1000;
pub const EDMG_WEIGHT: i64 = 2;

pub const BLESS_MIN_LEVEL: i64 = 10;
pub const BLESS_SLOT_LEVELS: [i64; 4] = [10, 40, 55, 70];
pub const BLESS_SELL: [i64; 6] = [0, 0, 2000, 10000, 50000, 250000];
pub const KON_SELL: i64 = 250;
pub const MINION_SELL: [i64; 4] = [0, 25, 100, 10000];
pub const PET_STONE: &str = "pet_stone";
pub const PET_MAX_STARS: i64 = 5;
pub const SMALL_TAZ: &str = "small_taz";
pub const FLAME_TAZ: &str = "dawnflame";
pub const SMALL_TAZ_MAX: i64 = 99999;
pub const ALL_MATS: [&str; 9] = [
    "ash",
    "small_taz",
    "dawnflame",
    "bloodroot",
    "moonpetal",
    "duskcap",
    "pet_stone",
    "tool_reroll",
    "tool_unbind",
];
pub const MAT_DROPS: [(&str, i64, i64); 6] = [
    ("bloodroot", 1, 20000),
    ("moonpetal", 20, 12500),
    ("duskcap", 45, 7500),
    ("ash", 1, 8000),
    ("small_taz", 1, 100000),
    ("dawnflame", 20, 120),
];

pub const ELITE_HP_MULT: i64 = 3;
pub const ELITE_DMG_PCT: i64 = 150;
pub const BOSS_HP_PCT: i64 = 60;
pub const BOSS_DMG_PCT: i64 = 80;
pub const NBOSS_PCT: [i64; 2] = [40, 50];
pub const CORRUPT_STAT_PCT: i64 = 120;
pub const CORRUPT_CHAMP_HP_PCT: i64 = 200;
pub const CHAMP_MIN_LEVEL: i64 = 30;
pub const CHAMP_HP_PCT: i64 = 220;
pub const CHAMP_DMG_PCT: i64 = 120;
pub const CHAMP_XP_MULT: i64 = 3;
pub const CHAMP_SIZE_PCT: i64 = 118;
pub const CHAMP_BP: [[i64; 2]; 3] = [[800, 1800], [2000, 2000], [2300, 2300]];
pub const LUNGE_PCT: [i64; 3] = [0, 35, 50];
pub const LUNGE_ELITE_PCT: i64 = 30;
pub const THROW_PCT: [i64; 3] = [0, 20, 30];
pub const ENEMY_READY: i64 = 1_000_000;

pub const XP_RATE_PCT: i64 = 62;
pub const XP_PENALTY_LEVELS: i64 = 10;
pub const XP_EASE: [(i64, i64); 3] = [(50, 100), (60, 68), (70, 44)];
pub const ENEMY_HP_EASE: [(i64, i64); 6] = [
    (10, 72),
    (20, 76),
    (30, 78),
    (45, 92),
    (60, 124),
    (70, 260),
];
pub const ENEMY_DMG_EASE: [(i64, i64); 6] = [
    (10, 62),
    (20, 68),
    (30, 70),
    (45, 96),
    (60, 122),
    (70, 175),
];

pub const RAMP_HP_1: [i64; 11] = [
    1350, 1500, 1665, 1855, 2065, 2300, 2560, 2840, 3165, 3515, 3915,
];
pub const RAMP_DMG_1: [i64; 11] = [285, 305, 330, 360, 385, 410, 440, 475, 515, 555, 590];
pub const RAMP_HP_2: [i64; 11] = [
    4320, 5265, 6480, 7900, 9650, 11800, 14200, 17550, 21600, 26300, 32400,
];
pub const RAMP_DMG_2: [i64; 11] = [625, 695, 775, 860, 955, 1065, 1185, 1300, 1495, 1625, 1820];
pub const UPG_DIFF_HP: [[i64; 2]; 3] = [[100, 100], [150, 400], [400, 800]];

pub const BEST_KILLS: [i64; 3] = [1000, 500, 200];
pub const PARAGON_KNOTS: [(i64, i64); 8] = [
    (1, 56063),
    (10, 63212),
    (20, 184023),
    (50, 242191),
    (200, 242191),
    (300, 568377),
    (400, 779240),
    (475, 1745254),
];
pub const PARAGON_GROWTH: i64 = 12880;
pub const PARAGON_REF: i64 = 50000;

pub const FORGE_TIERS: i64 = 5;
pub const FORGE_TIER_BANDS: [[i64; 2]; 6] = [
    [1150, 1150],
    [1100, 1150],
    [1040, 1099],
    [970, 1039],
    [910, 969],
    [850, 909],
];
pub const FORGE_TIER_MIN_IL: [i64; 6] = [0, 500, 350, 200, 80, 0];
pub const FORGE_TIER_WEIGHTS: [i64; 6] = [0, 6, 14, 30, 30, 20];
pub const SHINY_MIN_IL: i64 = 520;
pub const SHINY_BP: i64 = 300;
pub const SALVAGE_TAZ_Q: i64 = 8;
pub const SALVAGE_UP_TAZ: i64 = 2;
pub const SALVAGE_SIGIL_FLAME: i64 = 1;

pub const MIN_SOCKET_LEVEL: i64 = 30;
pub const ENDLESS_DIFF: i64 = 2;
pub const ENDLESS_MAX: i64 = 2000;
pub const ENDLESS_LEG_MULT: i64 = 3;
pub const ENDLESS_GOLD_MULT_PCT: i64 = 200;
pub const ENDLESS_XP_PCT: i64 = 150;
pub const ENDLESS_HP_CAP: i64 = 600_000_000_000_000;
pub const ENDLESS_IL_PER_STAGE: i64 = 3;
pub const ENDLESS_LATE_FROM: i64 = 300;
pub const ENDLESS_IL_LATE_PER_STAGE: i64 = 1;
pub const PARAGON_POINTS: i64 = 1;
pub const GEM_CRAFT_COUNT: i64 = 10;
pub const GEM_CRAFT_GOLD: [i64; 5] = [300, 1300, 5500, 23000, 100000];
pub const INTENT_N_MAX: i64 = 100_000;
pub const LIFE_PACK_FIRST: &str = "ls6";
pub const LIFE_KEYS: [&str; 71] = [
    "ls0", "ls1", "ls2", "ls3", "ls4", "ls5", "ls6", "ls7", "ls10", "ls11", "ls13", "ls14",
    "ls15", "ls16", "ls17", "ls18", "ls19", "ls20", "ls21", "ls22", "ls23", "ls24", "ls25",
    "ls26", "ls27", "ls28", "ls32", "ls33", "ls34", "ls35", "ls36", "ls37", "ls38", "ls39",
    "ls40", "ls41", "ls42", "ls43", "ls47", "ls48", "ls49", "ls50", "ls51", "ls52", "ls53",
    "ls54", "ls55", "ls56", "ls57", "ls59", "ls60", "ls61", "ls62", "ls63", "ls64", "ls65",
    "ls68", "ls69", "ls70", "ls71", "ls72", "ls73", "ls74", "ls75", "ls76", "ls77", "ls80",
    "ls81", "ls82", "ls83", "ls84",
];

pub fn life_pre(id: &str) -> &'static str {
    match id {
        "ls0" => "",
        "ls1" | "ls2" | "ls3" | "ls4" | "ls6" => "ls0",
        "ls5" => "ls4",
        "ls7" => "ls6",
        "ls10" => "ls1",
        "ls11" => "ls3",
        "ls13" => "ls54",
        "ls14" => "ls2",
        "ls15" | "ls21" => "ls14",
        "ls16" | "ls20" => "ls10",
        "ls17" => "ls57",
        "ls18" | "ls23" => "ls11",
        "ls19" => "ls36",
        "ls22" => "ls35",
        "ls24" | "ls43" => "ls15",
        "ls25" => "ls23",
        "ls26" => "ls61",
        "ls27" | "ls48" => "ls16",
        "ls28" | "ls33" => "ls5",
        "ls32" => "ls26",
        "ls34" | "ls49" => "ls28",
        "ls35" | "ls37" => "ls7",
        "ls36" => "ls24",
        "ls38" => "ls37",
        "ls39" => "ls50",
        "ls40" => "ls48",
        "ls41" => "ls64",
        "ls42" => "ls33",
        "ls47" | "ls76" => "ls13",
        "ls50" => "ls52",
        "ls51" => "ls49",
        "ls52" | "ls56" => "ls25",
        "ls53" => "ls55",
        "ls54" => "ls22",
        "ls55" => "ls21",
        "ls57" => "ls18",
        "ls59" => "ls20",
        "ls60" => "ls32",
        "ls61" => "ls43",
        "ls62" => "ls53",
        "ls63" => "ls40",
        "ls64" => "ls34",
        "ls65" => "ls42",
        "ls68" => "ls47",
        "ls69" => "ls41",
        "ls70" => "ls51",
        "ls71" => "ls17",
        "ls72" => "ls27",
        "ls73" => "ls76",
        "ls74" => "ls60",
        "ls75" => "ls19",
        "ls77" => "ls69",
        "ls80" => "ls77",
        "ls81" => "ls63",
        "ls82" => "ls68",
        "ls83" => "ls70",
        "ls84" => "ls72",
        _ => "",
    }
}
pub const MAIL_ITEMS: usize = 10;
pub const MAIL_KEEP: usize = 20;
pub const STASH_PAGE: usize = 40;
pub const CHARM_STASH: usize = 50;
pub const SIGIL_STASH: usize = 50;
pub const ADV_DEATHS: i64 = 3;
pub const ADV_HOLD: [i64; 3] = [5, 10, 20];

pub const GUARD_FROM_LEVEL: i64 = 50;
pub const CAP_CRIT_BP: i64 = 7000;
pub const CAP_DODGE_BP: i64 = 4500;
pub const CAP_CDR_BP: i64 = 8500;
pub const CAP_RES_BP: i64 = 10000;
pub const CAP_MCR_BP: i64 = 8500;
pub const CAP_REVIVE_BP: i64 = 6000;
pub const CAP_POTCD_BP: i64 = 5000;
pub const CAP_BIGDR_BP: i64 = 4000;
pub const DEX_CRITRES: i64 = 1500;

#[derive(Debug, Clone, Copy)]
pub struct DiffDef {
    pub hp_pct: i64,
    pub dmg_pct: i64,
    pub xp_pct: i64,
    pub loot_bp: i64,
    pub gold_bp: i64,
    pub gold_pct: i64,
}

pub const DIFFICULTIES: [DiffDef; 3] = [
    DiffDef {
        hp_pct: 100,
        dmg_pct: 100,
        xp_pct: 100,
        loot_bp: 0,
        gold_bp: 0,
        gold_pct: 100,
    },
    DiffDef {
        hp_pct: 350,
        dmg_pct: 135,
        xp_pct: 150,
        loot_bp: 50,
        gold_bp: 50,
        gold_pct: 116,
    },
    DiffDef {
        hp_pct: 600,
        dmg_pct: 180,
        xp_pct: 200,
        loot_bp: 100,
        gold_bp: 100,
        gold_pct: 118,
    },
];

#[derive(Debug, Clone, Copy)]
pub struct DropTable {
    pub potion_bp: i64,
    pub gold_bp: i64,
    pub gold_mult: i64,
    pub rolls: i64,
    pub min: [i64; 5],
    pub max: [i64; 5],
}

pub fn drop_table(kind: &str) -> DropTable {
    match kind {
        "elite" => DropTable {
            potion_bp: 10000,
            gold_bp: 10000,
            gold_mult: 2,
            rolls: 1,
            min: [0, 6950, 2300, 650, 100],
            max: [1500, 1500, 4000, 2900, 100],
        },
        "mini" => DropTable {
            potion_bp: 10000,
            gold_bp: 10000,
            gold_mult: 4,
            rolls: 1,
            min: [3520, 3380, 2250, 700, 150],
            max: [2500, 1000, 3550, 2800, 150],
        },
        "boss" => DropTable {
            potion_bp: 10000,
            gold_bp: 10000,
            gold_mult: 5,
            rolls: 1,
            min: [0, 6000, 3000, 800, 200],
            max: [0, 1200, 4500, 4100, 200],
        },
        _ => DropTable {
            potion_bp: 3000,
            gold_bp: 3000,
            gold_mult: 2,
            rolls: 1,
            min: [8710, 900, 300, 60, 30],
            max: [9580, 80, 180, 130, 30],
        },
    }
}

pub fn mat_drop_mult(kind: &str) -> i64 {
    match kind {
        "elite" => 3,
        "mini" | "boss" => 12,
        _ => 1,
    }
}

pub fn class_primary(cls: &str) -> &'static str {
    match cls {
        "knight" | "monk" => "str",
        "ranger" | "assassin" => "dex",
        "mage" | "elementalist" => "int",
        _ => "str",
    }
}

pub fn class_ranged(cls: &str) -> bool {
    matches!(cls, "ranger" | "mage" | "elementalist")
}

pub fn class_atk_ms(cls: &str) -> i64 {
    if cls == "monk" { 1150 } else { 1000 }
}

pub fn class_weapons(cls: &str) -> &'static [&'static str] {
    match cls {
        "knight" => &["sword", "greatsword", "mace", "spear"],
        "ranger" => &["bow"],
        "mage" | "elementalist" => &["staff", "wand"],
        "assassin" => &["dagger"],
        "monk" => &["knuckle"],
        _ => &["sword"],
    }
}

pub fn class_dmg_types(cls: &str) -> &'static [&'static str] {
    match cls {
        "knight" => &["physical", "fire"],
        "ranger" => &["physical", "poison", "fire"],
        "mage" => &["fire", "cold", "lightning"],
        "assassin" => &["physical", "poison"],
        "monk" => &["physical"],
        "elementalist" => &["fire", "cold", "lightning", "poison"],
        _ => &["physical"],
    }
}

pub fn class_guard_bp(cls: &str, lvl: i64) -> i64 {
    let (base, last) = match cls {
        "knight" => (3400, 4000),
        "ranger" => (2200, 3600),
        "mage" => (1000, 1900),
        "assassin" => (3800, 7000),
        "monk" => (3400, 4400),
        "elementalist" => (1800, 3300),
        _ => (0, 0),
    };
    base + (last - base) * (lvl - GUARD_FROM_LEVEL).clamp(0, MAX_LEVEL - GUARD_FROM_LEVEL)
        / (MAX_LEVEL - GUARD_FROM_LEVEL)
}

pub fn class_dmg_pct(cls: &str, lvl: i64) -> i64 {
    let (base, last) = match cls {
        "knight" => (205, 230),
        "ranger" => (112, 128),
        "mage" => (98, 134),
        "assassin" => (188, 228),
        "monk" => (110, 138),
        "elementalist" => (126, 145),
        _ => (100, 100),
    };
    base + (last - base) * (lvl - GUARD_FROM_LEVEL).clamp(0, MAX_LEVEL - GUARD_FROM_LEVEL)
        / (MAX_LEVEL - GUARD_FROM_LEVEL)
}

pub fn class_dodge_bp(cls: &str) -> i64 {
    if cls == "assassin" { 1500 } else { 0 }
}

pub fn class_boss_bp(cls: &str) -> i64 {
    match cls {
        "ranger" => 2500,
        "mage" => 2000,
        "elementalist" => 3500,
        _ => 0,
    }
}

pub fn legend_icon_count(wtype: &str) -> i64 {
    match wtype {
        "bow" | "greatsword" | "sword" => 18,
        "dagger" => 23,
        _ => 24,
    }
}

pub fn gear_icons(slot: &str, cls: &str) -> &'static [&'static str] {
    match slot {
        "helm" => match cls {
            "knight" => &["C_Elm03", "sk_barbute", "sk_crosshelm", "C_Elm04"],
            "ranger" => &["C_Elm01", "sk_leatherhelm", "sk_hood"],
            "mage" => &["C_Hat01", "C_Hat02"],
            "assassin" => &["sk_hood", "C_Elm01", "sk_leatherhelm"],
            "monk" => &["C_Hat01", "sk_hood", "C_Elm01"],
            "elementalist" => &["C_Hat02", "C_Hat01"],
            _ => &["C_Elm03"],
        },
        "chest" => match cls {
            "knight" => &[
                "sk_ironarmor",
                "A_Armor04",
                "sk_steelarmor",
                "A_Armour02",
                "sk_platearmor",
                "A_Armor05",
                "A_Armour03",
            ],
            "ranger" => &["A_Armour01", "sk_leatherarmor", "sk_greentunic"],
            "mage" => &["A_Clothing01", "A_Clothing02", "sk_bluetunic"],
            "assassin" => &["sk_leatherarmor", "A_Armour01", "sk_greentunic"],
            "monk" => &["A_Clothing02", "A_Clothing01", "sk_greentunic"],
            "elementalist" => &["A_Clothing02", "sk_bluetunic", "A_Clothing01"],
            _ => &["A_Armour01"],
        },
        "boots" => match cls {
            "knight" => &["A_Shoes04", "sk_steelboots", "A_Shoes05"],
            "ranger" => &["A_Shoes01", "sk_leatherboots", "A_Shoes03"],
            "mage" => &["A_Shoes02", "A_Shoes06", "A_Shoes07"],
            "assassin" => &["sk_leatherboots", "A_Shoes01", "A_Shoes03"],
            "monk" => &["A_Shoes02", "A_Shoes01", "sk_leatherboots"],
            "elementalist" => &["A_Shoes06", "A_Shoes02", "A_Shoes07"],
            _ => &["A_Shoes01"],
        },
        "gloves" => match cls {
            "knight" => &[
                "sk_glove_m_0",
                "sk_glove_m_1",
                "sk_glove_m_2",
                "sk_glove_m_3",
                "sk_glove_m_4",
            ],
            _ => &[
                "sk_glove_l_0",
                "sk_glove_l_1",
                "sk_glove_l_2",
                "sk_glove_l_3",
                "sk_glove_l_4",
            ],
        },
        "shoulders" => &[
            "sk_cloak_1",
            "sk_cloak_0",
            "sk_cloak_3",
            "sk_cloak_2",
            "sk_cloak_4",
        ],
        "belt" => &[
            "sk_belt_0",
            "sk_belt_1",
            "sk_belt_3",
            "sk_belt_2",
            "sk_belt_4",
        ],
        "pants" => match cls {
            "knight" => &[
                "sk_trousers_0",
                "sk_trousers_1",
                "sk_trousers_3",
                "sk_trousers_2",
                "sk_trousers_4",
            ],
            _ => &[
                "sk_shorts_0",
                "sk_shorts_1",
                "sk_trousers_0",
                "sk_shorts_3",
                "sk_shorts_2",
                "sk_shorts_4",
            ],
        },
        "ring" => &["Ac_Ring01", "sk_ring", "Ac_Ring02", "sk_diamondring"],
        "necklace" => &[
            "sk_beads",
            "sk_tribal",
            "Ac_Necklace01",
            "Ac_Necklace02",
            "Ac_Necklace03",
            "sk_goldnecklace",
            "Ac_Necklace04",
            "Ac_Necklace05",
            "Ac_Necklace06",
            "Ac_Necklace07",
            "Ac_Necklace08",
            "Ac_Medal01",
            "Ac_Medal02",
            "Ac_Medal03",
            "Ac_Medal04",
        ],
        _ => &["Ac_Ring01"],
    }
}

pub fn item_stat_def(key: &str) -> Option<(i64, bool)> {
    // Returns (weight, is_bp)
    let pair = match key {
        "main" => (50000, false),
        "dmg_flat" => (30000, false),
        "crit_bp" => (45, true),
        "critdmg_bp" => (600, true),
        "aspd_bp" => (150, true),
        "hp" => (450000, false),
        "armor" => (500000, false),
        "mres" => (500000, false),
        "loh" => (20000, false),
        "lok" => (60000, false),
        "cdr_bp" => (60, true),
        "mana" => (50000, false),
        "gf_bp" => (200, true),
        "mf_bp" => (200, true),
        "potion_bp" => (200, true),
        "dodge_bp" => (25, true),
        "edmg" => (800, true),
        "vs_healthy_bp" | "vs_injured_bp" | "vs_slowed_bp" | "boss_bp" | "vs_stunned_bp"
        | "vs_bleed_bp" | "vs_poison_bp" | "vs_burn_bp" | "vs_static_bp" | "vuln_bp"
        | "dot_bp" => (1000, true),
        "basic_bp" | "strong_bp" | "vs_distant_bp" => (700, true),
        "special_bp" => (800, true),
        "mok" => (10000, false),
        "regen" => (20000, false),
        "mcr_bp" | "potcd_bp" => (70, true),
        "thorns" => (100000, false),
        "xp_bp" | "hp_bp" | "armor_bp" | "critres_bp" | "shield_bp" | "potheal_bp" => (200, true),
        "res_poison_bp" | "res_physical_bp" | "res_fire_bp" | "res_cold_bp"
        | "res_lightning_bp" | "res_arcane_bp" | "move_bp" => (100, true),
        "dmg_bp" => (400, true),
        "manaregen" => (3000, false),
        "heal_bp" | "mres_bp" => (150, true),
        "thorns_bp" | "minion_bp" => (300, true),
        "dr_bp" => (30, true),
        "revive_bp" => (120, true),
        "lodge" => (64000, false),
        "bigdr_bp" => (50, true),
        "moc" => (4000, false),
        _ => return None,
    };
    Some(pair)
}

pub fn is_capped_stat_key(key: &str) -> bool {
    matches!(
        key,
        "crit_bp"
            | "dodge_bp"
            | "cdr_bp"
            | "mcr_bp"
            | "dr_bp"
            | "bigdr_bp"
            | "potcd_bp"
            | "revive_bp"
            | "critres_bp"
            | "res_physical_bp"
            | "res_fire_bp"
            | "res_cold_bp"
            | "res_lightning_bp"
            | "res_poison_bp"
            | "res_arcane_bp"
    )
}

pub const WEAPON_PRIMARY_POOL: [&str; 20] = [
    "main",
    "dmg_flat",
    "critdmg_bp",
    "aspd_bp",
    "basic_bp",
    "strong_bp",
    "special_bp",
    "edmg",
    "vs_healthy_bp",
    "vs_injured_bp",
    "vs_slowed_bp",
    "vs_stunned_bp",
    "boss_bp",
    "vs_bleed_bp",
    "vs_distant_bp",
    "vs_poison_bp",
    "dot_bp",
    "vs_burn_bp",
    "vs_static_bp",
    "vuln_bp",
];

pub const NON_WEAPON_PRIMARY_POOL: [&str; 33] = [
    "main",
    "dmg_flat",
    "critdmg_bp",
    "aspd_bp",
    "basic_bp",
    "strong_bp",
    "special_bp",
    "edmg",
    "vs_healthy_bp",
    "vs_injured_bp",
    "vs_slowed_bp",
    "vs_stunned_bp",
    "boss_bp",
    "vs_bleed_bp",
    "vs_distant_bp",
    "vs_poison_bp",
    "dot_bp",
    "vs_burn_bp",
    "vs_static_bp",
    "vuln_bp",
    "hp",
    "mana",
    "cdr_bp",
    "mres",
    "dodge_bp",
    "armor_bp",
    "thorns",
    "hp_bp",
    "mcr_bp",
    "critres_bp",
    "potions",
    "crit_bp",
    "dmg_bp",
];

pub const SECONDARY_POOL: [&str; 28] = [
    "loh",
    "lok",
    "mok",
    "moc",
    "minion_bp",
    "manaregen",
    "regen",
    "mf_bp",
    "gf_bp",
    "potion_bp",
    "xp_bp",
    "revive_bp",
    "dr_bp",
    "shield_bp",
    "thorns_bp",
    "mres_bp",
    "heal_bp",
    "move_bp",
    "lodge",
    "potcd_bp",
    "potheal_bp",
    "bigdr_bp",
    "res_physical_bp",
    "res_fire_bp",
    "res_cold_bp",
    "res_lightning_bp",
    "res_poison_bp",
    "res_arcane_bp",
];

pub const SECONDARY_FALLBACK: [&str; 4] = ["xp_bp", "gf_bp", "mf_bp", "potion_bp"];

pub fn slot_fixed_stats(slot: &str) -> &'static [&'static str] {
    match slot {
        "weapon" => &["wdmg"],
        "helm" | "chest" | "pants" | "boots" | "gloves" | "shoulders" => &["armor"],
        _ => &[],
    }
}

pub fn slot_primary_pool(slot: &str) -> &'static [&'static str] {
    if slot == "weapon" {
        &WEAPON_PRIMARY_POOL
    } else {
        &NON_WEAPON_PRIMARY_POOL
    }
}

pub fn slot_max_sockets(slot: &str) -> i64 {
    match slot {
        "weapon" => 3,
        "chest" | "pants" => 2,
        "helm" | "ring" | "necklace" => 1,
        _ => 0,
    }
}

#[derive(Debug, Clone, Copy)]
pub struct TraitDef {
    pub id: &'static str,
    pub from: i64,
    pub hp: i64,
    pub dmg: i64,
    pub aspd: i64,
    pub mv: i64,
}

pub const TRAITS: [TraitDef; 6] = [
    TraitDef {
        id: "swift",
        from: 30,
        hp: 100,
        dmg: 100,
        aspd: 135,
        mv: 135,
    },
    TraitDef {
        id: "brutal",
        from: 30,
        hp: 100,
        dmg: 130,
        aspd: 100,
        mv: 100,
    },
    TraitDef {
        id: "ironhide",
        from: 30,
        hp: 150,
        dmg: 100,
        aspd: 100,
        mv: 100,
    },
    TraitDef {
        id: "leeching",
        from: 40,
        hp: 100,
        dmg: 100,
        aspd: 100,
        mv: 100,
    },
    TraitDef {
        id: "enraged",
        from: 40,
        hp: 100,
        dmg: 100,
        aspd: 100,
        mv: 100,
    },
    TraitDef {
        id: "warded",
        from: 50,
        hp: 100,
        dmg: 100,
        aspd: 100,
        mv: 100,
    },
];

pub fn trait_def(id: &str) -> Option<TraitDef> {
    TRAITS.iter().copied().find(|t| t.id == id)
}

pub fn traits_at(lvl: i64) -> Vec<&'static str> {
    TRAITS
        .iter()
        .filter(|t| lvl >= t.from)
        .map(|t| t.id)
        .collect()
}

pub fn pouch_rar(pid: &str) -> Option<i64> {
    match pid {
        "small_500" => Some(2),
        "small_1000" | "flame_3" | "flame_6" | "gold_25k" => Some(3),
        "small_5000" | "flame_9" | "gold_100k" | "gold_500k" | "pet_5" => Some(4),
        "flame_15" | "gold_1m" | "pet_10" => Some(5),
        _ => None,
    }
}

pub fn pouch_content(pid: &str) -> Option<(&'static str, i64)> {
    match pid {
        "small_500" => Some((SMALL_TAZ, 500)),
        "small_1000" => Some((SMALL_TAZ, 1000)),
        "small_5000" => Some((SMALL_TAZ, 5000)),
        "flame_3" => Some((FLAME_TAZ, 3)),
        "flame_6" => Some((FLAME_TAZ, 6)),
        "flame_9" => Some((FLAME_TAZ, 9)),
        "flame_15" => Some((FLAME_TAZ, 15)),
        "gold_25k" => Some(("gold", 25000)),
        "gold_100k" => Some(("gold", 100000)),
        "gold_500k" => Some(("gold", 500000)),
        "gold_1m" => Some(("gold", 1000000)),
        "pet_5" => Some((PET_STONE, 5)),
        "pet_10" => Some((PET_STONE, 10)),
        _ => None,
    }
}

pub fn comp_bonus_bp(shop: Option<&serde_json::Value>, kind: &str) -> i64 {
    let Some(comp) = shop
        .and_then(serde_json::Value::as_object)
        .and_then(|s| s.get("comp"))
        .and_then(serde_json::Value::as_object)
    else {
        return 0;
    };
    let mut n = 0;
    if kind == "gold" && comp.contains_key("finch") {
        n += 500;
    }
    if kind == "xp" && comp.contains_key("owl") {
        n += 500;
    }
    if kind == "offline" && comp.contains_key("moth") {
        n += 1000;
    }
    n
}

pub fn elixir_mods(id: &str) -> &'static [(&'static str, i64)] {
    match id {
        "insight" => &[("xp_bp", 500)],
        "fortune" => &[("gf_bp", 1000)],
        "plunder" => &[("mf_bp", 500)],
        "vigor" => &[("hp_bp", 500)],
        "wrath" => &[("dmg_bp", 400)],
        "swiftness" => &[("move_bp", 600)],
        "ward_fire" => &[("res_fire_bp", 1000)],
        "ward_cold" => &[("res_cold_bp", 1000)],
        "ward_lightning" => &[("res_lightning_bp", 1000)],
        "ward_poison" => &[("res_poison_bp", 1000)],
        "ward_arcane" => &[("res_arcane_bp", 1000)],
        "ward_physical" => &[("res_physical_bp", 600)],
        _ => &[],
    }
}

pub fn gem_bonus(gem: &str, slot: &str) -> Option<(&'static str, i64)> {
    let kind = if slot == "weapon" {
        0
    } else if matches!(slot, "ring" | "ring2" | "necklace") {
        2
    } else {
        1
    };
    let (w, a, c) = match gem {
        "ruby1" => (("dmg_fire_bp", 1000), ("str", 5), ("res_fire_bp", 500)),
        "ruby2" => (("dmg_fire_bp", 1500), ("str", 10), ("res_fire_bp", 700)),
        "ruby3" => (("dmg_fire_bp", 2000), ("str", 15), ("res_fire_bp", 900)),
        "ruby4" => (("dmg_fire_bp", 2500), ("str", 20), ("res_fire_bp", 1100)),
        "ruby5" => (("dmg_fire_bp", 3500), ("str", 25), ("res_fire_bp", 1300)),
        "ruby6" => (("dmg_fire_bp", 5000), ("str", 30), ("res_fire_bp", 1500)),
        "sapphire1" => (("dmg_cold_bp", 1000), ("hp_bp", 500), ("res_cold_bp", 500)),
        "sapphire2" => (("dmg_cold_bp", 1500), ("hp_bp", 800), ("res_cold_bp", 700)),
        "sapphire3" => (("dmg_cold_bp", 2000), ("hp_bp", 1000), ("res_cold_bp", 900)),
        "sapphire4" => (("dmg_cold_bp", 2500), ("hp_bp", 1200), ("res_cold_bp", 1100)),
        "sapphire5" => (("dmg_cold_bp", 3500), ("hp_bp", 1500), ("res_cold_bp", 1300)),
        "sapphire6" => (("dmg_cold_bp", 5000), ("hp_bp", 1800), ("res_cold_bp", 1500)),
        "emerald1" => (("dmg_poison_bp", 1000), ("armor_thorns_bp", 300), ("res_poison_bp", 500)),
        "emerald2" => (("dmg_poison_bp", 1500), ("armor_thorns_bp", 500), ("res_poison_bp", 700)),
        "emerald3" => (("dmg_poison_bp", 2000), ("armor_thorns_bp", 700), ("res_poison_bp", 900)),
        "emerald4" => (("dmg_poison_bp", 2500), ("armor_thorns_bp", 900), ("res_poison_bp", 1100)),
        "emerald5" => (("dmg_poison_bp", 3500), ("armor_thorns_bp", 1200), ("res_poison_bp", 1300)),
        "emerald6" => (("dmg_poison_bp", 5000), ("armor_thorns_bp", 1500), ("res_poison_bp", 1500)),
        "topaz1" => (("dmg_lightning_bp", 1000), ("dex", 5), ("res_lightning_bp", 500)),
        "topaz2" => (("dmg_lightning_bp", 1500), ("dex", 10), ("res_lightning_bp", 700)),
        "topaz3" => (("dmg_lightning_bp", 2000), ("dex", 15), ("res_lightning_bp", 900)),
        "topaz4" => (("dmg_lightning_bp", 2500), ("dex", 20), ("res_lightning_bp", 1100)),
        "topaz5" => (("dmg_lightning_bp", 3500), ("dex", 25), ("res_lightning_bp", 1300)),
        "topaz6" => (("dmg_lightning_bp", 5000), ("dex", 30), ("res_lightning_bp", 1500)),
        "diamond1" => (("dmg_physical_bp", 1000), ("cdr_bp", 100), ("res_physical_bp", 400)),
        "diamond2" => (("dmg_physical_bp", 1500), ("cdr_bp", 150), ("res_physical_bp", 550)),
        "diamond3" => (("dmg_physical_bp", 2000), ("cdr_bp", 200), ("res_physical_bp", 700)),
        "diamond4" => (("dmg_physical_bp", 2500), ("cdr_bp", 250), ("res_physical_bp", 850)),
        "diamond5" => (("dmg_physical_bp", 3500), ("cdr_bp", 300), ("res_physical_bp", 1000)),
        "diamond6" => (("dmg_physical_bp", 5000), ("cdr_bp", 400), ("res_physical_bp", 1150)),
        "amethyst1" => (("critdmg_bp", 2000), ("int", 5), ("res_arcane_bp", 500)),
        "amethyst2" => (("critdmg_bp", 3000), ("int", 10), ("res_arcane_bp", 700)),
        "amethyst3" => (("critdmg_bp", 4000), ("int", 15), ("res_arcane_bp", 900)),
        "amethyst4" => (("critdmg_bp", 5000), ("int", 20), ("res_arcane_bp", 1100)),
        "amethyst5" => (("critdmg_bp", 7000), ("int", 25), ("res_arcane_bp", 1300)),
        "amethyst6" => (("critdmg_bp", 10000), ("int", 30), ("res_arcane_bp", 1500)),
        _ => return None,
    };
    Some(match kind {
        0 => w,
        1 => a,
        _ => c,
    })
}

pub fn gem_info(gem: &str) -> Option<(&'static str, i64)> {
    for ty in ["ruby", "sapphire", "emerald", "topaz", "diamond", "amethyst"] {
        if let Some(rest) = gem.strip_prefix(ty) {
            if let Ok(tier) = rest.parse::<i64>() {
                if (1..=6).contains(&tier) {
                    return Some((ty, tier));
                }
            }
        }
    }
    None
}

pub fn paragon_stat(key: &str) -> Option<(&'static str, i64)> {
    Some(match key {
        "main" => ("main", 1),
        "move" => ("move_bp", 50),
        "mana" => ("mana", 2),
        "crit" => ("crit_bp", 10),
        "critdmg" => ("critdmg_bp", 200),
        "aspd" => ("aspd_bp", 40),
        "cdr" => ("cdr_bp", 20),
        "armor" => ("armor_bp", 100),
        "mres" => ("mres_bp", 100),
        "hp" => ("hp_bp", 50),
        "regen" => ("regen_mhp_bp", 5),
        "loh" => ("loh_mhp_bp", 1),
        "potion" => ("potion_bp", 500),
        _ => return None,
    })
}

pub fn paragon_max(key: &str) -> Option<i64> {
    Some(match key {
        "main" | "crit" | "critdmg" | "armor" | "mres" | "hp" | "potion" => 0,
        "move" | "mana" | "aspd" | "cdr" | "regen" => 50,
        "loh" => 25,
        _ => return None,
    })
}

#[derive(Debug, Clone, Deserialize)]
pub struct StageDef {
    pub enc: i64,
    pub key: bool,
    pub lvl: [i64; 2],
    pub elite_bp: i64,
    pub mini: bool,
    pub pool: Vec<(i64, Vec<(String, i64, i64)>)>,
    pub boss: Vec<(String, i64, i64)>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MobDef {
    pub hp: i64,
    pub hd_hp: i64,
    #[serde(default)]
    pub xp_hp: Option<i64>,
    pub dmg: i64,
    pub hd_dmg: i64,
    pub aspd: i64,
    #[serde(rename = "move")]
    pub mv: i64,
    pub size: i64,
    pub sp: i64,
    pub ranged: bool,
    pub dt: String,
    pub crit_bp: i64,
    pub critdmg_bp: i64,
    pub dodge_bp: i64,
    pub lead: i64,
    pub abil: Vec<String>,
    #[serde(default)]
    pub drop: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct EabilDef {
    pub range: i64,
    pub cd: i64,
    pub revive: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct UniqueDef {
    pub slot: String,
    pub rar: i64,
    #[serde(default)]
    pub wtype: Option<String>,
    #[serde(default)]
    pub mods: Vec<(String, i64)>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct LegendPool {
    pub min: i64,
    pub cls: BTreeMap<String, Vec<(String, i64, Vec<(String, i64)>)>>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SkillDef {
    pub kind: String,
    pub lvl: i64,
    pub fam: String,
    #[serde(default)]
    pub sups: Vec<String>,
    #[serde(default)]
    pub cd: i64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SupportDef {
    pub lvl: i64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct BlessDef {
    pub rar: i64,
    pub cls: String,
    #[serde(default)]
    pub mods: Vec<(String, i64)>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct KonDef {
    pub slot: String,
    #[serde(default)]
    pub sec: Vec<(String, i64)>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MinionDef {
    pub rar: i64,
    pub trade: bool,
    #[serde(default)]
    pub mods: Vec<(String, i64)>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SigilDef {
    pub t: i64,
    pub slot: String,
    #[serde(default)]
    pub cls: Vec<String>,
    #[serde(default = "default_one")]
    pub min: i64,
    #[serde(default)]
    pub fx: String,
    #[serde(default)]
    pub mods: Vec<(String, i64)>,
}

fn default_one() -> i64 {
    1
}

#[derive(Debug, Clone, Deserialize)]
pub struct LifeNodeDef {
    pub cost: i64,
    pub stat: String,
    pub per: i64,
    pub max: i64,
    pub kind: String,
    pub live: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct GameTables {
    pub build: String,
    pub hp_growth: Vec<i64>,
    pub dmg_growth: Vec<i64>,
    pub xp_to_next: Vec<i64>,
    pub stages: Vec<StageDef>,
    pub mobs: BTreeMap<String, MobDef>,
    pub eabil: BTreeMap<String, EabilDef>,
    pub uniques: BTreeMap<String, UniqueDef>,
    pub legend_pools: Vec<LegendPool>,
    pub mythic_pool: BTreeMap<String, Vec<(String, i64)>>,
    pub divine_pool: BTreeMap<String, Vec<(String, i64)>>,
    pub skill_start: BTreeMap<String, String>,
    pub skill_order: Vec<String>,
    pub sup_order: Vec<String>,
    pub skills: BTreeMap<String, SkillDef>,
    pub supports: BTreeMap<String, SupportDef>,
    pub bless_order: Vec<String>,
    pub blessings: BTreeMap<String, BlessDef>,
    pub kon_order: Vec<String>,
    pub kon_items: BTreeMap<String, KonDef>,
    pub minions: BTreeMap<String, MinionDef>,
    pub sigil_order: Vec<String>,
    pub sigils: BTreeMap<String, SigilDef>,
    pub divine_weapon_types: BTreeMap<String, String>,
    pub class_status: BTreeMap<String, Vec<String>>,
    pub status_kinds: BTreeMap<String, String>,
    pub life_nodes: BTreeMap<String, LifeNodeDef>,
}

static TABLES: OnceLock<GameTables> = OnceLock::new();
static NORM_CACHE: OnceLock<Vec<[i64; 2]>> = OnceLock::new();

pub fn tables() -> &'static GameTables {
    TABLES.get_or_init(|| {
        serde_json::from_str(include_str!("../data/tables.json"))
            .expect("embedded dko-sim tables.json must parse")
    })
}

pub fn round_div(num: i64, den: i64) -> i64 {
    (num + den / 2) / den
}

pub fn round_even(num: i64, den: i64) -> i64 {
    let mut q = num / den;
    let r2 = (num % den) * 2;
    if r2 > den || (r2 == den && q % 2 == 1) {
        q += 1;
    }
    q
}

pub fn stage(zone: i64, depth: i64) -> &'static StageDef {
    let t = tables();
    let idx = ((zone - 1) * DEPTHS_PER_ZONE + depth - 1).clamp(0, (t.stages.len() as i64) - 1);
    &t.stages[idx as usize]
}

pub fn stage_waves(zone: i64, depth: i64) -> i64 {
    stage(zone, depth).enc
}

pub fn stage_needs_key(zone: i64, depth: i64) -> bool {
    stage(zone, depth).key
}

pub fn enemy_levels(zone: i64, depth: i64, diff: i64) -> [i64; 2] {
    if diff > 0 {
        [MAX_LEVEL, MAX_LEVEL]
    } else {
        stage(zone, depth).lvl
    }
}

pub fn stage_item_level(zone: i64, depth: i64, diff: i64) -> i64 {
    if diff <= 0 {
        return 0;
    }
    let r = DIFF_ITEM_LEVEL[diff.clamp(1, 2) as usize];
    let lvl = stage(zone, depth).lvl[0].clamp(1, MAX_LEVEL);
    r[0] + round_div((r[1] - r[0]) * (lvl - 1), MAX_LEVEL - 1)
}

pub fn enemy_ease(pts: &[(i64, i64)], lvl: i64, diff: i64) -> i64 {
    if diff >= 1 {
        return 100;
    }
    let mut pct = pts[pts.len() - 1].1;
    if lvl <= pts[0].0 {
        pct = pts[0].1;
    } else {
        for i in 1..pts.len() {
            let a = pts[i - 1];
            let b = pts[i];
            if lvl <= b.0 {
                pct = a.1 + (b.1 - a.1) * (lvl - a.0) / (b.0 - a.0);
                break;
            }
        }
    }
    pct
}

pub fn early_xp_pct(hero_lvl: i64) -> i64 {
    if hero_lvl < MAX_LEVEL {
        (XP_RATE_PCT * enemy_ease(&XP_EASE, hero_lvl, 0) / 100).max(1)
    } else {
        100
    }
}

pub fn xp_level_sixths(hero_lvl: i64, enemy_lvl: i64) -> i64 {
    (XP_PENALTY_LEVELS - (hero_lvl - enemy_lvl)).clamp(0, XP_PENALTY_LEVELS)
}

pub fn xp_level_pct(hero_lvl: i64, enemy_lvl: i64) -> i64 {
    xp_level_sixths(hero_lvl, enemy_lvl) * 100 / XP_PENALTY_LEVELS
}

pub fn mob_base(m: &MobDef, is_hp: bool, diff: i64) -> i64 {
    if is_hp {
        if diff > 0 && m.hd_hp > 0 {
            m.hd_hp
        } else {
            m.hp
        }
    } else if diff > 0 && m.hd_dmg > 0 {
        m.hd_dmg
    } else {
        m.dmg
    }
}

pub fn enemy_hp(mob: &str, lvl: i64, diff: i64) -> i64 {
    let t = tables();
    let m = &t.mobs[mob];
    let g = t.hp_growth[lvl.clamp(1, MAX_LEVEL) as usize];
    (mob_base(m, true, diff) * g / 1000 * enemy_ease(&ENEMY_HP_EASE, lvl, diff) / 100).max(1)
}

pub fn enemy_dmg(mob: &str, lvl: i64, diff: i64) -> i64 {
    let t = tables();
    let m = &t.mobs[mob];
    let g = t.dmg_growth[lvl.clamp(1, MAX_LEVEL) as usize];
    (mob_base(m, false, diff) * g / 1000 * enemy_ease(&ENEMY_DMG_EASE, lvl, diff) / 100).max(1)
}

pub fn mob_xp10(mob: &str, lvl: i64, diff: i64) -> i64 {
    let m = &tables().mobs[mob];
    let base = if diff > 0 && m.hd_hp > 0 {
        m.hd_hp
    } else {
        m.xp_hp.unwrap_or(m.hp)
    };
    base * (9 + lvl)
}

pub fn mob_xp(mob: &str, lvl: i64, diff: i64) -> i64 {
    round_even(mob_xp10(mob, lvl, diff), 10).max(1)
}

/// Exact port of `Defs.stage_xp(zone, depth, diff)` from official DKO `core/defs.gd`.
pub fn stage_xp(zone: i64, depth: i64, diff: i64) -> i64 {
    let s = stage(zone, depth);
    let lvls = enemy_levels(zone, depth, diff);
    let normal = s.enc - if s.boss.is_empty() { 0 } else { 1 };
    let mut wsum = 0i64;
    let mut total = 0i64;
    for (w, group) in &s.pool {
        wsum += *w;
        for (mob, cnt, _row) in group {
            total += (mob_xp10(mob, lvls[0], diff) + mob_xp10(mob, lvls[1], diff)) * (*cnt) * (*w);
        }
    }
    let mut xp10 = total * normal / (wsum * 2).max(1);
    for (mob, cnt, _row) in &s.boss {
        xp10 += mob_xp10(mob, lvls[1], diff) * (*cnt);
    }
    let d_idx = diff.clamp(0, (DIFFICULTIES.len() as i64) - 1) as usize;
    ((xp10 + 5) / 10) * DIFFICULTIES[d_idx].xp_pct / 100
}

pub fn upg_hp_pct(diff: i64, zone: i64, depth: i64) -> i64 {
    if diff <= 0 || diff >= UPG_DIFF_HP.len() as i64 {
        return 100;
    }
    let a = UPG_DIFF_HP[diff as usize][0] as f64;
    let b = UPG_DIFF_HP[diff as usize][1] as f64;
    let last = ZONE_COUNT * DEPTHS_PER_ZONE - 1;
    let idx = ((zone - 1) * DEPTHS_PER_ZONE + depth - 1).clamp(0, last);
    (a * (b / a).powf((idx as f64) / (last as f64))).round() as i64
}

pub fn diff_pct_base(diff: i64, what: usize, zone: i64, depth: i64) -> i64 {
    if diff <= 0 {
        return if what == 0 {
            DIFFICULTIES[0].hp_pct
        } else {
            DIFFICULTIES[0].dmg_pct
        };
    }
    let pts: &[i64; 11] = match (diff, what) {
        (1, 0) => &RAMP_HP_1,
        (1, _) => &RAMP_DMG_1,
        (_, 0) => &RAMP_HP_2,
        (_, _) => &RAMP_DMG_2,
    };
    let z = zone.clamp(1, (pts.len() as i64) - 1) as usize;
    let d = depth.clamp(1, DEPTHS_PER_ZONE);
    pts[z - 1] + (pts[z] - pts[z - 1]) * (d - 1) / DEPTHS_PER_ZONE
}

pub fn diff_pct(diff: i64, what: usize, zone: i64, depth: i64) -> i64 {
    if diff > 0 && what == 0 {
        diff_pct_base(diff, what, zone, depth) * upg_hp_pct(diff, zone, depth) / 100
    } else {
        diff_pct_base(diff, what, zone, depth)
    }
}

pub fn stage_mobs(zone: i64, depth: i64) -> Vec<String> {
    let mut out = Vec::new();
    for (_w, group) in &stage(zone, depth).pool {
        for (mob, _cnt, _row) in group {
            if !out.contains(mob) {
                out.push(mob.clone());
            }
        }
    }
    out
}

pub fn stage_norm_pct(zone: i64, depth: i64, what: usize) -> i64 {
    let cache = NORM_CACHE.get_or_init(|| {
        let t = tables();
        let mut avgs = Vec::with_capacity((ZONE_COUNT * DEPTHS_PER_ZONE) as usize);
        for z in 1..=ZONE_COUNT {
            for d in 1..=DEPTHS_PER_ZONE {
                let mut hp = 0i64;
                let mut dmg = 0i64;
                let mut n = 0i64;
                for mob in stage_mobs(z, d) {
                    let m = &t.mobs[&mob];
                    if m.lead > 0 {
                        continue;
                    }
                    hp += mob_base(m, true, 1);
                    dmg += mob_base(m, false, 1) * m.aspd / 10;
                    n += 1;
                }
                avgs.push([hp * 100 / n.max(1), dmg * 100 / n.max(1)]);
            }
        }
        let mut ref_hp = 0i64;
        let mut ref_dmg = 0i64;
        for d in 0..(DEPTHS_PER_ZONE as usize) {
            ref_hp += avgs[avgs.len() - 1 - d][0];
            ref_dmg += avgs[avgs.len() - 1 - d][1];
        }
        avgs.into_iter()
            .map(|a| {
                [
                    ref_hp * 100 / DEPTHS_PER_ZONE / a[0].max(1),
                    ref_dmg * 100 / DEPTHS_PER_ZONE / a[1].max(1),
                ]
            })
            .collect()
    });
    let idx = ((zone - 1) * DEPTHS_PER_ZONE + depth - 1).clamp(0, (cache.len() as i64) - 1);
    cache[idx as usize][what]
}

pub fn lunge_pct(diff: i64, zone: i64) -> i64 {
    if diff > 0 {
        LUNGE_PCT[diff.clamp(0, 2) as usize]
    } else {
        ((zone - 2) * 4).clamp(0, 30)
    }
}

pub fn champ_bp(lvl: i64, diff: i64) -> i64 {
    if lvl < CHAMP_MIN_LEVEL {
        return 0;
    }
    let r = CHAMP_BP[diff.clamp(0, 2) as usize];
    r[0] + (r[1] - r[0]) * (lvl - CHAMP_MIN_LEVEL).clamp(0, MAX_LEVEL - CHAMP_MIN_LEVEL)
        / (MAX_LEVEL - CHAMP_MIN_LEVEL)
}

pub fn xp_need(lvl: i64) -> i64 {
    let t = tables();
    t.xp_to_next[lvl.clamp(1, MAX_LEVEL - 1) as usize]
}

pub fn paragon_xp_need(plvl: i64) -> i64 {
    let n = plvl + 1;
    let last = PARAGON_KNOTS[PARAGON_KNOTS.len() - 1];
    let mut mobs = PARAGON_KNOTS[0].1;
    if n >= last.0 {
        mobs = last.1 + (n - last.0) * PARAGON_GROWTH;
    } else {
        for i in 1..PARAGON_KNOTS.len() {
            let a = PARAGON_KNOTS[i - 1];
            let b = PARAGON_KNOTS[i];
            if n <= b.0 {
                mobs = a.1 + (b.1 - a.1) * (n - a.0).max(0) / (b.0 - a.0);
                break;
            }
        }
    }
    xp_need(MAX_LEVEL - 1) * mobs / PARAGON_REF
}

pub fn ability_xp_need(level: i64) -> i64 {
    let mut v = ABILITY_XP_BASE * 1000;
    for _ in 1..level {
        v = v * 13 / 10;
    }
    round_even(v, 1000)
}

pub fn rare_stage_bp(zone: i64, depth: i64) -> i64 {
    let last = ZONE_COUNT * DEPTHS_PER_ZONE - 1;
    let idx = ((zone - 1) * DEPTHS_PER_ZONE + depth - 1).clamp(0, last);
    4000 + (10000 - 4000) * idx / last
}

pub fn stat_allowed(key: &str, cls: &str) -> bool {
    let t = tables();
    let Some(can) = t.class_status.get(cls) else {
        return true;
    };
    if let Some(rest) = key.strip_prefix("dmg_").and_then(|s| s.strip_suffix("_bp")) {
        if DMG_TYPES.contains(&rest) {
            return class_dmg_types(cls).contains(&rest);
        }
    }
    if key == "vs_distant_bp" {
        return class_ranged(cls);
    }
    let needs: &[&str] = match key {
        "vs_burn_bp" => &["burn"],
        "vs_bleed_bp" => &["bleed", "rupture"],
        "vs_poison_bp" => &["poison"],
        "vs_static_bp" => &["static"],
        "vuln_bp" => &["vulnerable"],
        "vs_slowed_bp" => &["kind:slow", "kind:root"],
        "vs_stunned_bp" => &["kind:cc"],
        "dot_bp" => &["kind:dot"],
        _ => return true,
    };
    for &need in needs {
        if let Some(kind) = need.strip_prefix("kind:") {
            for sid in can {
                if t.status_kinds.get(sid).map(String::as_str) == Some(kind) {
                    return true;
                }
            }
        } else if can.iter().any(|s| s == need) {
            return true;
        }
    }
    false
}

pub fn best_tier(item_level: i64, shiny: bool) -> i64 {
    if shiny {
        return 1;
    }
    for t in 2..=FORGE_TIERS {
        if item_level >= FORGE_TIER_MIN_IL[t as usize] {
            return t;
        }
    }
    FORGE_TIERS
}

pub fn endless_zd(n: i64) -> [i64; 2] {
    let i = (n - 1).max(0) % (ZONE_COUNT * DEPTHS_PER_ZONE);
    [i / DEPTHS_PER_ZONE + 1, i % DEPTHS_PER_ZONE + 1]
}

pub fn endless_il_bonus(n: i64) -> i64 {
    let k = n.clamp(0, 2000);
    k.min(ENDLESS_LATE_FROM) * ENDLESS_IL_PER_STAGE
        + (k - ENDLESS_LATE_FROM).max(0) * ENDLESS_IL_LATE_PER_STAGE
}

pub fn endless_hp_pct(n: i64) -> i64 {
    let k = n.clamp(1, 2000);
    let mut v = 120.0 * (1.0 + 25.0 / 1000.0_f64).powf((k.min(ENDLESS_LATE_FROM) - 1) as f64);
    if k > ENDLESS_LATE_FROM {
        v *= (1.0 + 22.0 / 10000.0_f64).powf((k - ENDLESS_LATE_FROM) as f64);
    }
    v.round() as i64
}

pub fn endless_dmg_pct(n: i64) -> i64 {
    let k = n.clamp(1, 2000);
    let mut v = 115.0 * (1.0 + 12.0 / 1000.0_f64).powf((k.min(ENDLESS_LATE_FROM) - 1) as f64);
    if k > ENDLESS_LATE_FROM {
        v *= (1.0 + 20.0 / 10000.0_f64).powf((k - ENDLESS_LATE_FROM) as f64);
    }
    v.round() as i64
}

pub fn salvage_base(rar: i64, item_level: i64) -> BTreeMap<String, i64> {
    let rows: &[(&str, i64, i64)] = match rar.clamp(0, 5) {
        0 => &[("ash", 1, 5)],
        1 => &[("ash", 1, 8)],
        2 => &[("ash", 2, 12), ("small_taz", 0, 0)],
        3 => &[("ash", 4, 20), ("small_taz", 5, 10)],
        4 => &[("ash", 6, 30), ("small_taz", 10, 15)],
        _ => &[("ash", 10, 40), ("small_taz", 15, 25)],
    };
    let mut out = BTreeMap::new();
    for &(mat, base, per_k) in rows {
        out.insert(mat.to_string(), base + item_level * per_k / 1000);
    }
    out
}

pub fn shop_empty() -> serde_json::Value {
    serde_json::json!({
        "stars": 0,
        "bought": 0,
        "cls": {},
        "pages": 0,
        "charm": 0,
        "sigil": 0,
        "owe": 0,
        "market": 0
    })
}
