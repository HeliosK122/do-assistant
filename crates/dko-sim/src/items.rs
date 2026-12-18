//! Exact port of `Items` static helpers from Dungekon Online (`core/items.gdc`).

use crate::tables::{
    self, best_tier, class_dmg_types, class_primary, class_weapons, gear_icons, is_capped_stat_key,
    item_stat_def, legend_icon_count, pouch_rar, round_div, slot_fixed_stats, slot_max_sockets,
    slot_primary_pool, stat_allowed, tables, ANCIENT_BP, BLESS_SELL, CLASS_KEYS,
    DIFF_ITEM_LEVEL_SPREAD, EDMG_WEIGHT, FORGE_TIERS, FORGE_TIER_BANDS, FORGE_TIER_WEIGHTS,
    GREATER_BP, GREATER_MAX, GREATER_PCT, ITEM_LEVELS_PER_LEVEL, KON_SELL, LEGEND_NAMES,
    MAX_ABILITY_LEVEL, MAX_LEVEL, MAX_UPGRADE, MINION_SELL, MIN_SOCKET_LEVEL, OWN_CLASS_BP,
    RARITY_BONUS_PCT, RARITY_PRIMARY, RARITY_SECONDARY, RAR_COMMON, RAR_DIVINE, RAR_LEGENDARY,
    RAR_MYTHIC, RAR_RARE, RAR_UNCOMMON, SECONDARY_FALLBACK, SECONDARY_POOL, SLOTS, SLOT_WEIGHTS,
    STONE_SELL, UPG_CHANCE_PCT, UPG_FLAME, UPG_PCT, VARIATION_MAX_PM, VARIATION_MIN_PM,
    WEAPON_DMG_FLAT, WEAPON_ICONS, WEAPON_SPEED_MAX, WEAPON_SPEED_MIN,
};
use dko_protocol::DRng;
use serde_json::{json, Map, Value};

pub const BLESS_ILVL: i64 = 30;
pub const BLANK_KEYS: [&str; 15] = [
    "helm",
    "shoulders",
    "chest",
    "gloves",
    "belt",
    "pants",
    "boots",
    "necklace",
    "ring",
    "weapon_knight",
    "weapon_ranger",
    "weapon_mage",
    "weapon_assassin",
    "weapon_monk",
    "weapon_elementalist",
];

fn as_i64(v: Option<&Value>) -> i64 {
    v.and_then(dko_protocol::json_as_i64).unwrap_or(0)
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

pub fn slot_base(slot: &str) -> &str {
    slot.strip_suffix('2').unwrap_or(slot)
}

pub fn is_gear_slot(slot: &str) -> bool {
    SLOTS.contains(&slot_base(slot))
}

pub fn is_bless(item: &Value) -> bool {
    as_str(item.get("slot")) == "bless"
}

pub fn is_kon(item: &Value) -> bool {
    item.get("kon").is_some()
}

pub fn is_stone(item: &Value) -> bool {
    as_str(item.get("slot")) == "stone"
}

pub fn is_support(item: &Value) -> bool {
    let sg = as_str(item.get("sg"));
    is_stone(item) && (tables().supports.contains_key(sg) || sg.starts_with("sp_"))
}

pub fn is_res(item: &Value) -> bool {
    as_str(item.get("slot")) == "res"
}

pub fn is_pouch(item: &Value) -> bool {
    as_str(item.get("slot")) == "pouch"
}

pub fn is_minion(item: &Value) -> bool {
    as_str(item.get("slot")) == "minion"
}

pub fn is_sigil(item: &Value) -> bool {
    as_str(item.get("slot")) == "sigil"
}

pub fn is_blank(item: &Value) -> bool {
    as_bool(item.get("pb")) && matches!(as_i64(item.get("rar")), RAR_MYTHIC | RAR_DIVINE)
}

pub fn is_divine(item: &Value) -> bool {
    as_i64(item.get("rar")) >= RAR_DIVINE
        && is_gear_slot(as_str(item.get("slot")))
        && item.get("kon").is_none()
        && item.get("bl").is_none()
        && item.get("mn").is_none()
}

pub fn divine_known(item: &Value) -> bool {
    !as_str(item.get("dv")).is_empty()
}

pub fn is_fixed(item: &Value) -> bool {
    is_bless(item)
        || is_minion(item)
        || is_stone(item)
        || is_res(item)
        || is_pouch(item)
        || is_sigil(item)
}

pub fn is_shiny(item: &Value) -> bool {
    as_bool(item.get("sh"))
}

pub fn corrupted(_item: &Value) -> bool {
    false
}

pub fn free_socket(item: &Value) -> Option<usize> {
    let soc = item.get("soc").and_then(Value::as_array)?;
    for (i, v) in soc.iter().enumerate() {
        if v.as_str().unwrap_or("").is_empty() {
            return Some(i);
        }
    }
    None
}

pub fn bound_sigil(item: &Value) -> &str {
    as_str(item.get("bsg"))
}

pub fn greater_count(item: &Value) -> usize {
    item.get("ga").and_then(Value::as_array).map_or(0, Vec::len)
}

pub fn is_greater(item: &Value, key: &str) -> bool {
    item.get("ga")
        .and_then(Value::as_array)
        .is_some_and(|arr| arr.iter().any(|v| v.as_str() == Some(key)))
}

pub fn tradable(item: &Value) -> bool {
    if is_bless(item)
        || is_kon(item)
        || is_blank(item)
        || is_stone(item)
        || is_res(item)
        || is_pouch(item)
        || is_sigil(item)
    {
        return true;
    }
    if is_minion(item) {
        let mn = as_str(item.get("mn"));
        return mn.starts_with("ult_")
            || tables().minions.get(mn).is_some_and(|m| m.trade);
    }
    false
}

/// Exact port of `TradeHouse.hist_key(it)` from `core/trade_house.gdc`.
pub fn trade_house_hist_key(item: &Value) -> String {
    if is_sigil(item) {
        return format!("sigil:{}", as_str(item.get("sig")));
    }
    if is_pouch(item) {
        return format!("pouch:{}", as_str(item.get("pouch")));
    }
    if is_res(item) {
        return format!(
            "res:{}:{}:{}",
            as_str(item.get("res")),
            as_str(item.get("rid")),
            as_i64(item.get("d"))
        );
    }
    if is_minion(item) || is_bless(item) {
        return format!("{}:{}", as_str(item.get("base")), as_i64(item.get("rar")));
    }
    if is_stone(item) {
        let gl = item.get("gl").and_then(dko_protocol::json_as_i64).unwrap_or(1);
        let gq_flag = if as_i64(item.get("gq")) > 0 { 1 } else { 0 };
        return format!("{}:{}:{}", as_str(item.get("base")), gl / 5, gq_flag);
    }
    let uq_or_kon = item
        .get("uq")
        .or_else(|| item.get("kon"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let anc_flag = if as_bool(item.get("ancient")) { 1 } else { 0 };
    format!(
        "{}:{}:{}:{}:{}:{}",
        as_str(item.get("base")),
        as_i64(item.get("rar")),
        uq_or_kon,
        item_level(item) / 10,
        as_i64(item.get("up")),
        anc_flag
    )
}

pub fn bulk_ok(item: &Value) -> bool {
    if is_sigil(item) {
        return false;
    }
    if !is_gear_slot(as_str(item.get("slot"))) {
        return true;
    }
    !is_shiny(item)
        && bound_sigil(item).is_empty()
        && as_i64(item.get("up")) == 0
        && greater_count(item) == 0
}

pub fn blank_key(item: &Value) -> String {
    let slot = slot_base(as_str(item.get("slot")));
    if slot == "weapon" {
        format!("weapon_{}", as_str(item.get("cls")))
    } else {
        slot.to_string()
    }
}

pub fn game_id(item: &Value) -> String {
    if is_kon(item) {
        return format!("kon:{}", as_str(item.get("kon")));
    }
    if is_bless(item) {
        return format!("bless:{}", as_str(item.get("bl")));
    }
    if is_stone(item) {
        if is_support(item)
            && !as_bool(item.get("bd"))
            && item
                .get("gl")
                .and_then(dko_protocol::json_as_i64)
                .unwrap_or(1)
                == 1
            && as_i64(item.get("gq")) == 0
            && as_i64(item.get("gx")) == 0
        {
            return format!("stone:{}", as_str(item.get("sg")));
        }
        return String::new();
    }
    if is_minion(item) {
        return format!("minion:{}", as_str(item.get("mn")));
    }
    if is_pouch(item) {
        return format!("pouch:{}", as_str(item.get("pouch")));
    }
    if is_sigil(item) {
        return format!("sigil:{}", as_str(item.get("sig")));
    }
    if is_blank(item) {
        let kind = if as_i64(item.get("rar")) == RAR_DIVINE {
            "primal"
        } else {
            "mythic"
        };
        return format!("{kind}:{}", blank_key(item));
    }
    String::new()
}

pub fn steam_tradable(item: &Value) -> bool {
    tradable(item) && !game_id(item).is_empty()
}

pub fn effect_key(item: &Value) -> String {
    if let Some(uq) = item.get("uq").and_then(Value::as_str) {
        if !uq.is_empty() {
            return format!("u:{uq}");
        }
    }
    if let Some(dv) = item.get("dv").and_then(Value::as_str) {
        if !dv.is_empty() {
            return format!("d:{dv}");
        }
    }
    if let Some(kon) = item.get("kon").and_then(Value::as_str) {
        if !kon.is_empty() {
            return format!("k:{kon}");
        }
    }
    String::new()
}

pub fn bp_whole(v: i64) -> i64 {
    if v <= 0 {
        return v;
    }
    (round_div(v, 100) * 100).max(100)
}

pub fn item_level(item: &Value) -> i64 {
    as_i64(item.get("ilvl")) * (ITEM_LEVELS_PER_LEVEL + as_i64(item.get("q")))
        + as_i64(item.get("ix"))
}

pub fn value_at(key: &str, ilvl: i64, rar: i64, spread: i64, q: i64, ix: i64) -> i64 {
    if key == "potions" {
        return 1;
    }
    let Some((weight, is_bp)) = item_stat_def(key) else {
        return 1;
    };
    let mut il = ilvl * (ITEM_LEVELS_PER_LEVEL + q) + ix;
    if is_capped_stat_key(key) {
        il = il.min(tables::CAPPED_STAT_IL);
    }
    let r = rar.clamp(0, 5) as usize;
    let num = (weight as i128)
        * (il as i128)
        * ((100 + RARITY_BONUS_PCT[r]) as i128)
        * (spread as i128);
    if is_bp {
        let den: i128 = 1_000_000_000;
        let qv = ((num + den / 2) / den) as i64;
        qv.max(1) * 100
    } else {
        let den: i128 = 100_000_000_000;
        (((num + den / 2) / den) as i64).max(1)
    }
}

pub fn weapon_damage_at(
    ilvl: i64,
    rar: i64,
    spread: i64,
    speed: i64,
    q: i64,
    ix: i64,
) -> i64 {
    let r = rar.clamp(0, 5) as usize;
    let num = (2 * (ilvl * (ITEM_LEVELS_PER_LEVEL + q) + ix) + WEAPON_DMG_FLAT * 10)
        * (100 + RARITY_BONUS_PCT[r])
        * spread;
    round_div(num, 10000 * speed).max(1)
}

pub fn stat_of(item: &Value, key: &str) -> i64 {
    let mut v = item
        .get("stats")
        .and_then(|s| s.get(key))
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let up_n = as_i64(item.get("up")).clamp(0, MAX_UPGRADE);
    if up_n > 0 && key != "wspd" && key != "potions" {
        v = round_div(v * (100 + UPG_PCT * up_n), 100);
    }
    if key.ends_with("_bp") {
        v = bp_whole(v);
    }
    v
}

pub fn sell_price_base(item: &Value) -> i64 {
    let slot = as_str(item.get("slot"));
    if slot == "stone" {
        let gl = item.get("gl").and_then(Value::as_i64).unwrap_or(1);
        let gq = as_i64(item.get("gq"));
        return STONE_SELL * (1 + gl / 5) * if gq > 0 { 3 } else { 1 };
    }
    if slot == "bless" {
        let r = as_i64(item.get("rar")).clamp(0, (BLESS_SELL.len() - 1) as i64) as usize;
        return BLESS_SELL[r];
    }
    if slot == "minion" {
        let r = as_i64(item.get("rar")).clamp(0, (MINION_SELL.len() - 1) as i64) as usize;
        return MINION_SELL[r];
    }
    if is_kon(item) {
        return KON_SELL;
    }
    let mult = if matches!(slot, "weapon" | "ring" | "necklace") {
        130
    } else {
        100
    };
    let mut num = item_level(item) * 25 * mult * (10 + 3 * as_i64(item.get("rar")));
    if as_bool(item.get("ancient")) || as_bool(item.get("aby")) {
        num *= 2;
    }
    round_div(num, 100_000).max(1)
}

pub fn starter_weapon(cls: &str) -> Value {
    let wtype = class_weapons(cls)[0];
    let dmg = weapon_damage_at(1, 0, 1000, 100, 0, 0);
    json!({
        "id": 0,
        "slot": "weapon",
        "ilvl": 1,
        "rar": 0,
        "cls": cls,
        "ancient": false,
        "up": 0,
        "lock": false,
        "base": format!("w/{wtype}_1"),
        "wtype": wtype,
        "stats": {"wdmg": dmg, "wspd": 100},
        "affixes": [],
        "nm": 0
    })
}

pub fn stone_rarity(sid: &str, gq: i64) -> i64 {
    let t = tables();
    if gq > 0 || t.supports.contains_key(sid) {
        return RAR_LEGENDARY;
    }
    if t.skills.get(sid).is_some_and(|s| s.kind == "basic") {
        return RAR_UNCOMMON;
    }
    RAR_RARE
}

pub fn make_stone(sid: &str, gl: i64, gq: i64) -> Value {
    let t = tables();
    let lvl = t
        .skills
        .get(sid)
        .map(|s| s.lvl)
        .or_else(|| t.supports.get(sid).map(|s| s.lvl))
        .unwrap_or(1);
    json!({
        "id": 0,
        "slot": "stone",
        "sg": sid,
        "gl": gl.clamp(1, MAX_ABILITY_LEVEL),
        "gx": 0,
        "gq": gq,
        "ilvl": lvl.max(1),
        "rar": stone_rarity(sid, gq),
        "cls": "",
        "ancient": false,
        "up": 0,
        "lock": false,
        "base": format!("stone/{sid}"),
        "stats": {},
        "affixes": [],
        "sec": [],
        "nm": 0
    })
}

pub fn make_bless(bid: &str) -> Value {
    let b = &tables().blessings[bid];
    json!({
        "id": 0,
        "slot": "bless",
        "bl": bid,
        "ilvl": BLESS_ILVL,
        "rar": b.rar,
        "cls": b.cls,
        "ancient": false,
        "up": 0,
        "lock": false,
        "base": format!("bless/{bid}"),
        "stats": {},
        "affixes": [],
        "sec": [],
        "nm": 0
    })
}

pub fn make_kon(kid: &str) -> Value {
    let k = &tables().kon_items[kid];
    json!({
        "id": 0,
        "slot": k.slot,
        "kon": kid,
        "ilvl": 1,
        "rar": RAR_LEGENDARY,
        "cls": "",
        "ancient": false,
        "up": 0,
        "lock": false,
        "base": format!("kon/{kid}"),
        "wtype": "",
        "stats": {},
        "affixes": [],
        "sec": [],
        "nm": 0,
        "q": 0
    })
}

pub fn make_pouch(pid: &str) -> Value {
    let rar = pouch_rar(pid).unwrap_or(RAR_RARE);
    json!({
        "id": 0,
        "slot": "pouch",
        "pouch": pid,
        "ilvl": 1,
        "rar": rar,
        "cls": "",
        "ancient": false,
        "up": 0,
        "lock": false,
        "base": format!("ui/pouch_{pid}"),
        "stats": {},
        "affixes": [],
        "sec": [],
        "nm": 0
    })
}

pub fn make_minion(mid: &str) -> Value {
    let m = &tables().minions[mid];
    json!({
        "id": 0,
        "slot": "minion",
        "mn": mid,
        "ilvl": 1,
        "rar": m.rar,
        "cls": "",
        "ancient": false,
        "up": 0,
        "lock": false,
        "base": format!("minion/{mid}"),
        "stats": {},
        "affixes": [],
        "sec": [],
        "nm": 0
    })
}

pub fn make_sigil(sid: &str) -> Value {
    let t = tables()
        .sigils
        .get(sid)
        .map_or(RAR_LEGENDARY, |s| s.t);
    let tier_name = match t {
        4 => "mythic",
        5 => "primal",
        _ => "legendary",
    };
    json!({
        "id": 0,
        "slot": "sigil",
        "sig": sid,
        "ilvl": 1,
        "rar": t,
        "cls": "",
        "ancient": false,
        "up": 0,
        "lock": false,
        "base": format!("ui/sigil_{tier_name}"),
        "stats": {},
        "affixes": [],
        "sec": [],
        "nm": 0
    })
}

pub fn make_blank(rar: i64, key: &str) -> Value {
    let (slot, cls) = if let Some(c) = key.strip_prefix("weapon_") {
        ("weapon", c)
    } else {
        (key, "")
    };
    let diff = if rar == RAR_MYTHIC { 1 } else { 2 };
    let blank_il = tables::stage_item_level(tables::ZONE_COUNT, tables::DEPTHS_PER_ZONE, diff);
    let ix = blank_il - MAX_LEVEL * ITEM_LEVELS_PER_LEVEL;

    let mut obj = Map::new();
    obj.insert("id".into(), json!(0));
    obj.insert("slot".into(), json!(slot));
    obj.insert("pb".into(), json!(true));
    obj.insert("ilvl".into(), json!(MAX_LEVEL));
    obj.insert("rar".into(), json!(rar));
    obj.insert("cls".into(), json!(cls));
    obj.insert("ancient".into(), json!(false));
    obj.insert("up".into(), json!(0));
    obj.insert("lock".into(), json!(false));
    obj.insert("stats".into(), json!({}));
    obj.insert("affixes".into(), json!([]));
    obj.insert("sec".into(), json!([]));
    obj.insert("nm".into(), json!(0));
    obj.insert("q".into(), json!(0));
    obj.insert("dq".into(), json!(diff));
    if rar == RAR_DIVINE {
        obj.insert("dv".into(), json!(""));
    }
    if ix > 0 {
        obj.insert("ix".into(), json!(ix));
    }
    if slot == "weapon" {
        let wtype = tables()
            .divine_weapon_types
            .get(cls)
            .map(String::as_str)
            .unwrap_or("sword");
        let cnt = legend_icon_count(wtype);
        let idx = if rar == RAR_DIVINE { cnt } else { (cnt - 1).max(1) };
        obj.insert("wtype".into(), json!(wtype));
        obj.insert("base".into(), json!(format!("w/legend_{wtype}_{idx}")));
    } else {
        let icons = gear_icons(slot, CLASS_KEYS[0]);
        let back = if rar == RAR_DIVINE {
            1
        } else {
            2.min(icons.len())
        };
        let icon = icons[icons.len() - back];
        obj.insert("wtype".into(), json!(""));
        obj.insert("base".into(), json!(format!("g/{icon}")));
    }
    Value::Object(obj)
}

pub fn make_res(rid: &str, n: i64) -> Value {
    let rar = if rid == "dawnflame" {
        RAR_RARE
    } else {
        RAR_UNCOMMON
    };
    json!({
        "id": 0,
        "slot": "res",
        "res": "mat",
        "rid": rid,
        "n": n.max(1),
        "ilvl": 1,
        "rar": rar,
        "cls": "",
        "ancient": false,
        "up": 0,
        "lock": false,
        "base": format!("ui/mat_{rid}"),
        "stats": {},
        "affixes": [],
        "sec": [],
        "nm": 0
    })
}

pub fn from_game_id(gid: &str) -> Option<Value> {
    let mut parts = gid.split(':');
    let kind = parts.next()?;
    let id = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    let t = tables();
    match kind {
        "bless" if t.blessings.contains_key(id) => Some(make_bless(id)),
        "minion" if t.minions.get(id).is_some_and(|m| m.trade) => Some(make_minion(id)),
        "kon" if t.kon_items.contains_key(id) => Some(make_kon(id)),
        "pouch" if pouch_rar(id).is_some() => Some(make_pouch(id)),
        "sigil" if t.sigils.contains_key(id) => Some(make_sigil(id)),
        "primal" if BLANK_KEYS.contains(&id) => Some(make_blank(RAR_DIVINE, id)),
        "mythic" if BLANK_KEYS.contains(&id) => Some(make_blank(RAR_MYTHIC, id)),
        _ => None,
    }
}

pub fn roll_sigil(rng: &mut DRng, tier: i64, cls: &str, slot: &str, lvl: i64) -> String {
    let t = tables();
    let mut ids = Vec::new();
    for sid in &t.sigil_order {
        let Some(d) = t.sigils.get(sid) else {
            continue;
        };
        if d.t != tier || d.min > lvl {
            continue;
        }
        if !slot.is_empty() && d.slot != slot {
            continue;
        }
        if !cls.is_empty() && !d.cls.is_empty() && !d.cls.iter().any(|c| c == cls) {
            continue;
        }
        ids.push(sid.as_str());
    }
    if ids.is_empty() {
        return String::new();
    }
    let idx = rng.range_i(0, (ids.len() as i64) - 1) as usize;
    ids[idx].to_string()
}

pub fn pick_bless(rng: &mut DRng, rar: i64, hero_cls: &str) -> String {
    let t = tables();
    let mut ids = Vec::new();
    let mut weights = Vec::new();
    for bid in &t.bless_order {
        let d = &t.blessings[bid];
        if d.rar != rar {
            continue;
        }
        ids.push(bid.as_str());
        let w = if d.cls.is_empty() {
            2
        } else if d.cls == hero_cls {
            3
        } else {
            1
        };
        weights.push(w);
    }
    if ids.is_empty() {
        return String::new();
    }
    ids[rng.weighted(&weights)].to_string()
}

pub fn roll_sockets(rng: &mut DRng, item: &mut Value) {
    let ilvl = as_i64(item.get("ilvl"));
    if ilvl < MIN_SOCKET_LEVEL {
        return;
    }
    let cap = slot_max_sockets(as_str(item.get("slot")));
    if cap <= 0 || as_i64(item.get("rar")) >= RAR_MYTHIC || as_bool(item.get("aby")) {
        return;
    }
    let n = if as_bool(item.get("ancient")) {
        cap
    } else {
        rng.range_i(0, cap)
    };
    if n > 0 {
        let soc: Vec<Value> = (0..n).map(|_| Value::String(String::new())).collect();
        if let Some(obj) = item.as_object_mut() {
            obj.insert("soc".into(), Value::Array(soc));
        }
    }
}

pub fn upgrade_error(item: &Value) -> &'static str {
    if is_sigil(item)
        || is_fixed(item)
        || is_kon(item)
        || is_blank(item)
        || !is_gear_slot(as_str(item.get("slot")))
    {
        return "upg_not_gear";
    }
    if as_i64(item.get("up")) >= MAX_UPGRADE {
        return "max_level";
    }
    ""
}

pub fn upgrade_cost(item: &Value) -> i64 {
    let idx = as_i64(item.get("up")).clamp(0, MAX_UPGRADE - 1) as usize;
    UPG_FLAME[idx]
}

pub fn upgrade_chance(item: &Value) -> i64 {
    let idx = as_i64(item.get("up")).clamp(0, MAX_UPGRADE - 1) as usize;
    UPG_CHANCE_PCT[idx]
}

pub fn equip_error(item: &Value, _cls: &str, lvl: i64) -> &'static str {
    if is_divine(item) && !divine_known(item) {
        return "divine_unknown";
    }
    if is_blank(item) && as_i64(item.get("rar")) == RAR_MYTHIC {
        return "mythic_unknown";
    }
    if as_i64(item.get("ilvl")) > lvl {
        return "level";
    }
    ""
}

fn stat_key_for(key: &str, cls: &str) -> String {
    if key == "main" {
        class_primary(cls).to_string()
    } else {
        key.to_string()
    }
}

fn free_dmg_types<'a>(stats: &Map<String, Value>, cls: &str) -> Vec<&'a str> {
    class_dmg_types(cls)
        .iter()
        .copied()
        .filter(|t| !stats.contains_key(&format!("dmg_{t}_bp")))
        .collect()
}

fn roll_tier(rng: &mut DRng, il: i64, floor_t: i64, shiny: bool) -> i64 {
    let best = best_tier(il, shiny);
    let top = FORGE_TIERS.min(floor_t);
    let mut ts = Vec::new();
    let mut ws = Vec::new();
    for t in best..=top {
        ts.push(t);
        ws.push(FORGE_TIER_WEIGHTS[t as usize]);
    }
    if ts.is_empty() {
        return best;
    }
    ts[rng.weighted(&ws)]
}

fn roll_spread(rng: &mut DRng, t: i64) -> i64 {
    let b = FORGE_TIER_BANDS[t.clamp(0, FORGE_TIERS) as usize];
    rng.range_i(b[0], b[1])
}

fn roll_value(
    rng: &mut DRng,
    key: &str,
    ilvl: i64,
    rar: i64,
    ancient: bool,
    q: i64,
    ix: i64,
) -> i64 {
    let spread = if ancient {
        VARIATION_MAX_PM
    } else {
        rng.range_i(VARIATION_MIN_PM, VARIATION_MAX_PM)
    };
    value_at(key, ilvl, rar, spread, q, ix)
}

fn icon_for(rng: &mut DRng, slot: &str, cls: &str, ilvl: i64, top: bool) -> String {
    let icons = gear_icons(slot, cls);
    let mut idx = (ilvl - 1) * (icons.len() as i64) / MAX_LEVEL + rng.range_i(-1, 1);
    if top {
        idx = (icons.len() as i64) - 1 - rng.range_i(0, 1.min((icons.len() as i64) - 1));
    }
    let clamped = idx.clamp(0, (icons.len() as i64) - 1) as usize;
    format!("g/{}", icons[clamped])
}

fn pick_unique(rng: &mut DRng, rar: i64, cls: &str, slot: &str, lvl: i64) -> String {
    let t = tables();
    if rar >= RAR_MYTHIC {
        let pool_map = if rar >= RAR_DIVINE {
            &t.divine_pool
        } else {
            &t.mythic_pool
        };
        if let Some(entries) = pool_map.get(cls) {
            let mut ids = Vec::new();
            let mut shares = Vec::new();
            for (id, share) in entries {
                if slot.is_empty() || t.uniques.get(id).is_some_and(|u| u.slot == slot) {
                    ids.push(id.as_str());
                    shares.push(*share);
                }
            }
            if !ids.is_empty() {
                return ids[rng.weighted(&shares)].to_string();
            }
        }
    }
    let mut at = 0usize;
    for (n, lp) in t.legend_pools.iter().enumerate() {
        if lp.min <= lvl {
            at = n;
        }
    }
    for n in at..t.legend_pools.len() {
        let Some(slots) = t.legend_pools[n].cls.get(cls) else {
            continue;
        };
        let entry = if slot.is_empty() {
            let shares: Vec<i64> = slots.iter().map(|e| e.1).collect();
            Some(&slots[rng.weighted(&shares)])
        } else {
            slots.iter().find(|e| e.0 == slot)
        };
        let Some(entry) = entry else {
            continue;
        };
        let weights: Vec<i64> = entry.2.iter().map(|it| it.1).collect();
        return entry.2[rng.weighted(&weights)].0.clone();
    }
    String::new()
}

fn roll_affix(rng: &mut DRng, item: &mut Value, group: &str, stat_cls: &str) -> bool {
    let slot = slot_base(as_str(item.get("slot"))).to_string();
    let pool: &[&str] = if group == "primary" {
        slot_primary_pool(&slot)
    } else {
        &SECONDARY_POOL
    };
    let has_uq = item.get("uq").is_some();
    let is_aby = as_bool(item.get("aby"));
    let stats_ref = item
        .get("stats")
        .and_then(Value::as_object)
        .expect("item.stats object");

    let mut keys: Vec<&str> = Vec::new();
    let mut weights: Vec<i64> = Vec::new();
    for &key in pool {
        if !stat_allowed(key, stat_cls) {
            continue;
        }
        if key == "potions" && (has_uq || is_aby) {
            continue;
        }
        if key == "edmg" {
            if !free_dmg_types(stats_ref, stat_cls).is_empty() {
                keys.push(key);
                weights.push(EDMG_WEIGHT);
            }
        } else if !stats_ref.contains_key(&stat_key_for(key, stat_cls)) {
            keys.push(key);
            weights.push(1);
        }
    }
    if keys.is_empty() && group == "secondary" {
        for &key in &SECONDARY_FALLBACK {
            if !stats_ref.contains_key(key) {
                keys.push(key);
                weights.push(1);
            }
        }
    }
    if keys.is_empty() {
        return false;
    }

    let key = keys[rng.weighted(&weights)];
    let stat_key = if key == "edmg" {
        let free = free_dmg_types(stats_ref, stat_cls);
        let picked = *rng.pick(&free).expect("non-empty free_dmg_types");
        format!("dmg_{picked}_bp")
    } else {
        stat_key_for(key, stat_cls)
    };

    let ilvl = as_i64(item.get("ilvl"));
    let rar = as_i64(item.get("rar"));
    let q = as_i64(item.get("q"));
    let ix = as_i64(item.get("ix"));
    let ancient = as_bool(item.get("ancient"));

    if is_aby {
        let lspread = if ancient {
            VARIATION_MAX_PM
        } else {
            rng.range_i(900, VARIATION_MAX_PM)
        };
        let val = value_at(key, ilvl, rar, lspread, q, ix);
        item["stats"][&stat_key] = json!(val);
        item["affixes"].as_array_mut().unwrap().push(json!(stat_key));
        if group == "secondary" {
            item["sec"].as_array_mut().unwrap().push(json!(stat_key));
        }
        return true;
    }

    let shiny = is_shiny(item);
    let mut t = roll_tier(rng, item_level(item), FORGE_TIERS, shiny);
    let mut spread = roll_spread(rng, t);
    if ancient {
        t = 1;
        spread = VARIATION_MAX_PM;
    }
    let val = value_at(key, ilvl, rar, spread, q, ix);
    item["stats"][&stat_key] = json!(val);
    if item.get("tr").is_none() {
        item["tr"] = json!({});
    }
    item["tr"][&stat_key] = json!(t);
    item["affixes"].as_array_mut().unwrap().push(json!(stat_key));
    if group == "secondary" {
        item["sec"].as_array_mut().unwrap().push(json!(stat_key));
    }
    true
}

fn make_greater(item: &mut Value, key: &str) {
    if is_greater(item, key) {
        return;
    }
    let cur = item["stats"].get(key).and_then(Value::as_i64).unwrap_or(0);
    let mut nv = round_div(cur * GREATER_PCT, 100);
    if key.ends_with("_bp") {
        nv = bp_whole(nv);
    }
    item["stats"][key] = json!(nv);
    if item.get("ga").is_none() {
        item["ga"] = json!([]);
    }
    item["ga"].as_array_mut().unwrap().push(json!(key));
}

fn primary_keys(item: &Value) -> Vec<String> {
    let sec: Vec<&str> = item
        .get("sec")
        .and_then(Value::as_array)
        .map(|a| a.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    item.get("affixes")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .filter(|k| !sec.contains(k))
                .map(ToString::to_string)
                .collect()
        })
        .unwrap_or_default()
}

#[allow(clippy::too_many_arguments)]
pub fn generate(
    rng: &mut DRng,
    ilvl: i64,
    mut rar: i64,
    hero_cls: &str,
    slot_arg: &str,
    cls_arg: &str,
    ancient_bp: i64,
    own_bp: i64,
    q: i64,
    top_il: i64,
    mut force_uq: &str,
) -> Value {
    let t = tables();
    if let Some(u) = t.uniques.get(force_uq) {
        rar = rar.max(u.rar);
    }
    let forced_slot = slot_arg;
    let mut slot = if slot_arg.is_empty() {
        SLOTS[rng.weighted(&SLOT_WEIGHTS)].to_string()
    } else {
        slot_arg.to_string()
    };
    let mut jewelry = slot == "necklace" || slot == "ring";
    let cls = if cls_arg == "?" {
        if rng.chance_bp(own_bp) {
            hero_cls.to_string()
        } else {
            let others: Vec<&str> = CLASS_KEYS
                .iter()
                .copied()
                .filter(|&c| c != hero_cls)
                .collect();
            (*rng.pick(&others).unwrap()).to_string()
        }
    } else {
        cls_arg.to_string()
    };

    let ancient = rar >= RAR_LEGENDARY && rng.chance_bp(ancient_bp);
    let mut uq = String::new();
    if rar >= RAR_DIVINE {
        force_uq = "";
    }
    if (RAR_LEGENDARY..RAR_DIVINE).contains(&rar) {
        uq = if t.uniques.contains_key(force_uq) {
            force_uq.to_string()
        } else {
            pick_unique(rng, rar, &cls, forced_slot, ilvl)
        };
        if !uq.is_empty() {
            slot = t.uniques[&uq].slot.clone();
            jewelry = slot == "necklace" || slot == "ring";
        }
    }

    let mut ix = 0i64;
    if top_il > 0 {
        let sub = if ancient {
            0
        } else {
            rng.range_i(0, DIFF_ITEM_LEVEL_SPREAD)
        };
        ix = (top_il - sub - ilvl * (ITEM_LEVELS_PER_LEVEL + q)).max(0);
    }

    let mut item = json!({
        "id": 0,
        "slot": slot,
        "ilvl": ilvl,
        "rar": rar,
        "cls": if jewelry { "" } else { cls.as_str() },
        "ancient": ancient,
        "up": 0,
        "lock": false,
        "stats": {},
        "affixes": [],
        "sec": [],
        "base": "",
        "wtype": "",
        "nm": 0,
        "q": q
    });
    if ix > 0 {
        item["ix"] = json!(ix);
    }

    for &key in slot_fixed_stats(&slot) {
        if key == "wdmg" {
            let speed = rng.range_i(WEAPON_SPEED_MIN, WEAPON_SPEED_MAX);
            let spread = if ancient {
                VARIATION_MAX_PM
            } else {
                rng.range_i(VARIATION_MIN_PM, VARIATION_MAX_PM)
            };
            item["stats"]["wspd"] = json!(speed);
            item["stats"]["wdmg"] = json!(weapon_damage_at(ilvl, rar, spread, speed, q, ix));
        } else {
            let v = roll_value(rng, key, ilvl, rar, ancient, q, ix);
            item["stats"][key] = json!(v);
        }
    }

    if !uq.is_empty() {
        item["uq"] = json!(uq);
    }

    if slot == "weapon" {
        let mut wtype = (*rng.pick(class_weapons(&cls)).unwrap()).to_string();
        if !uq.is_empty() {
            if let Some(wt) = &t.uniques[&uq].wtype {
                wtype = wt.clone();
            }
        }
        if rar >= RAR_DIVINE {
            if let Some(wt) = t.divine_weapon_types.get(&cls) {
                wtype = wt.clone();
            }
        }
        let base = if rar >= RAR_DIVINE {
            format!("w/legend_{wtype}_{}", legend_icon_count(&wtype))
        } else if rar >= RAR_LEGENDARY {
            let n = rng.range_i(1, legend_icon_count(&wtype));
            format!("w/legend_{wtype}_{n}")
        } else {
            let n = 1 + (ilvl - 1) * (WEAPON_ICONS - 1) / (MAX_LEVEL - 1) + rng.range_i(-1, 1);
            format!("w/{wtype}_{}", n.clamp(1, WEAPON_ICONS))
        };
        item["wtype"] = json!(wtype);
        item["base"] = json!(base);
    } else {
        item["base"] = json!(icon_for(rng, &slot, &cls, ilvl, rar >= RAR_LEGENDARY));
    }

    let r_idx = rar.clamp(0, 5) as usize;
    for (group, count) in [
        ("primary", RARITY_PRIMARY[r_idx]),
        ("secondary", RARITY_SECONDARY[r_idx]),
    ] {
        for _ in 0..count {
            if !roll_affix(rng, &mut item, group, &cls) {
                break;
            }
        }
    }

    let cap = GREATER_MAX[r_idx] as usize;
    if cap > 0 {
        let prim = primary_keys(&item);
        let gbp = GREATER_BP[r_idx];
        if cap >= prim.len() {
            for key in &prim {
                if rng.chance_bp(gbp) {
                    make_greater(&mut item, key);
                }
            }
        } else {
            for _ in 0..cap {
                if rng.chance_bp(gbp) {
                    let free: Vec<String> = prim
                        .iter()
                        .filter(|k| !is_greater(&item, k))
                        .cloned()
                        .collect();
                    if let Some(chosen) = rng.pick(&free).cloned() {
                        make_greater(&mut item, &chosen);
                    }
                }
            }
        }
    }

    item["nm"] = json!(rng.range_i(0, LEGEND_NAMES - 1));
    if rar >= RAR_DIVINE {
        item["dv"] = json!("");
    }
    let _ = (ANCIENT_BP, OWN_CLASS_BP, RAR_COMMON);
    item
}
