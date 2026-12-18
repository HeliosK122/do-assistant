//! Static protocol constants extracted from `DungekonOnline.pck` (`core/defs.gdc`,
//! `core/sim.gdc`, `game/net_client.gdc`, `core/shop_data.gdc`).

pub const DKO_STEAM_APP_ID: u32 = 5_639_130;
pub const DKO_STEAM_IDENTITY: &str = "dungekon";

pub const DEFAULT_SERVER_URL: &str = "https://api.dungekon.com";
pub const FALLBACK_SERVER_URL: &str = "https://dungekon-steam-server-production.up.railway.app";
pub const PLAYTEST_SERVER_URL: &str = "https://dungekon-server-production.up.railway.app";

pub const ALLOWED_LIVE_HOSTS: &[&str] = &[
    "api.dungekon.com",
    "dungekon-steam-server-production.up.railway.app",
    "dungekon-server-production.up.railway.app",
];

pub const DEFAULT_BUILD: &str = "0.53.180";
pub const DEFAULT_TERMS_VER: i64 = 3;
pub const DEFAULT_CLIENT_HASH: &str =
    "ec731d63ab5e2da2491b06ddfec470c05972f147d69d0c3ed3ceca1e9a052716";

pub const TICKS_PER_SEC: u64 = 10;
pub const TICK_MS: u64 = 100;
pub const RESEED_TICKS: u64 = 150;
pub const SEG_TICKS: u64 = 150;
pub const MAX_UNACKED: usize = 8;
pub const MAX_SEG_INTENTS: usize = 450;
pub const FULL_HASH_EVERY: u64 = 8;
pub const MAX_SYNC_BATCH: usize = 16;

pub const AUCTION_MAX: usize = 100;
pub const AUCTION_COOLDOWN_S: i64 = 60;
pub const TH_MIN_LEVEL: i64 = 20;
pub const TH_MAX: usize = 10;
pub const TH_MIN_PRICE_GOLD: i64 = 10_000;
pub const TH_MAX_PRICE_GOLD: i64 = 999_000_000_000_000;
pub const TH_MIN_PRICE_STARS: i64 = 10;
pub const TH_MAX_PRICE_STARS: i64 = 1_000_000;
pub const TH_LIST_MIN_GOLD: i64 = 100;
pub const TH_LIST_MIN_STARS: i64 = 1;
pub const TH_FIX_DUR_2D: i64 = 0;
pub const TH_FIX_DUR_7D: i64 = 1;
pub const TH_FIX_FEE_BP_2D: i64 = 100;
pub const TH_FIX_FEE_BP_7D: i64 = 300;
pub const TH_ODD_X: i64 = 10;
pub const TH_ODD_MIN_N: usize = 3;
pub const TH_BIG_GOLD: i64 = 50_000_000;
pub const TH_BIG_STARS: i64 = 5_000;
pub const SHOP_MARKET_LICENSE_STARS: i64 = 50;

pub const ROLLING_MASK_48: u64 = 281_474_976_710_655; // (1 << 48) - 1

pub const T_KEYS: &[&str] = &[
    "rng", "rng3", "phase_t", "wt", "h_ch", "mana", "cd", "gcd", "lock", "potions", "pot_cd",
    "pot_hot", "pot_tick", "pot_acc", "tr_acc", "hrun", "hfx", "ezones", "buffs", "sh", "shield",
    "chan", "zones", "sum", "twin", "nth", "tc", "slain", "vhit", "jx", "wba",
];

pub const HASH_SKIP: &[&str] = &["kit_reset", "life_refund", "last_off"];

pub const ACT_INTENTS: &[&str] = &[
    "upgrade",
    "reforge",
    "research",
    "forge",
    "pet_pull",
    "sigil_buy",
    "tool_use",
    "sigil_fuse",
    "cube_up",
    "cube_roll",
    "cube_reset",
    "cube_ult",
];

pub const DIGEST_FIELDS: &[&str] = &[
    "tick",
    "lvl",
    "xp",
    "plvl",
    "pxp",
    "gold",
    "next_id",
    "items",
    "item_ids",
    "zone",
    "depth",
    "diff",
    "wave",
    "phase",
    "enemies",
    "alive",
    "corruption",
    "deaths_row",
    "kills",
    "gold_total",
    "mats_gems_keys_pets",
    "skills_settings",
    "rng",
];
