//! Bit-exact Godot 4.6.2 compatible hashing, canonical JSON serialization,
//! economy digest/parts/hash, and transient state extraction for Dungekon Online.

use crate::constants::{DIGEST_FIELDS, HASH_SKIP, ROLLING_MASK_48, T_KEYS};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

/// Bit-exact port of Godot 4.6 `String::hash()` (DJB2 over UTF-32 codepoints).
pub fn godot_string_hash(s: &str) -> u32 {
    let mut h: u32 = 5381;
    for ch in s.chars() {
        h = h.wrapping_mul(33).wrapping_add(ch as u32);
    }
    h
}

/// Bit-exact port of Godot 4.6 `JSON.stringify(value, "", true)` (compact, sorted object keys).
pub fn godot_json_stringify_sorted(v: &Value) -> String {
    let mut out = String::new();
    write_godot_json(v, &mut out);
    out
}

fn write_godot_json_string(s: &str, out: &mut String) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\x08' => out.push_str("\\b"),
            '\x0c' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                use std::fmt::Write as _;
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

fn write_godot_json(v: &Value, out: &mut String) {
    match v {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                out.push_str(&i.to_string());
            } else if let Some(u) = n.as_u64() {
                out.push_str(&u.to_string());
            } else if let Some(f) = n.as_f64() {
                if f.is_finite() {
                    if f.fract() == 0.0 && f.abs() <= (i64::MAX as f64) {
                        out.push_str(&(f as i64).to_string());
                    } else {
                        out.push_str(&n.to_string());
                    }
                } else {
                    out.push_str("null");
                }
            }
        }
        Value::String(s) => write_godot_json_string(s, out),
        Value::Array(arr) => {
            out.push('[');
            for (i, item) in arr.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_godot_json(item, out);
            }
            out.push(']');
        }
        Value::Object(map) => {
            // Sort keys by Unicode scalar value (matches Godot String::operator<).
            let mut keys: Vec<&str> = map.keys().map(String::as_str).collect();
            keys.sort_unstable();
            out.push('{');
            for (i, k) in keys.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_godot_json_string(k, out);
                out.push(':');
                write_godot_json(&map[k], out);
            }
            out.push('}');
        }
    }
}

/// Recursive float -> int truncation matching `Sim._ints(v)`.
pub fn sim_ints(v: &Value) -> Value {
    match v {
        Value::Number(n) => {
            if n.is_i64() || n.is_u64() {
                v.clone()
            } else if let Some(f) = n.as_f64() {
                Value::from(f as i64)
            } else {
                v.clone()
            }
        }
        Value::Array(arr) => Value::Array(arr.iter().map(sim_ints).collect()),
        Value::Object(map) => {
            let mut out = Map::with_capacity(map.len());
            for (k, val) in map {
                out.insert(k.clone(), sim_ints(val));
            }
            Value::Object(out)
        }
        _ => v.clone(),
    }
}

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

fn require_obj<'a>(v: &'a Value, ctx: &str) -> Result<&'a Map<String, Value>, String> {
    v.as_object()
        .ok_or_else(|| format!("{ctx} must be a JSON object"))
}

/// Port of `Sim._econ_view()` (`core/sim.gdc` L1368-1389).
pub fn econ_view(state: &Value, rng2_state: u32) -> Result<Value, String> {
    let st = require_obj(state, "state")?;
    let mut view = st.clone();
    view.insert("rng2".into(), Value::from(u64::from(rng2_state)));
    for &k in T_KEYS {
        view.remove(k);
    }
    for &k in HASH_SKIP {
        view.remove(k);
    }

    let hero_obj = st
        .get("hero")
        .and_then(Value::as_object)
        .ok_or_else(|| "state.hero missing or not an object".to_string())?;
    let mut hero = hero_obj.clone();
    hero.remove("hp");
    view.insert("hero".into(), Value::Object(hero));

    let enemies = st
        .get("enemies")
        .and_then(Value::as_array)
        .ok_or_else(|| "state.enemies missing or not an array".to_string())?;
    let mut roster = Vec::with_capacity(enemies.len());
    for e in enemies {
        let eo = require_obj(e, "enemy")?;
        let t = eo.get("t").and_then(Value::as_str).unwrap_or("");
        let lvl = as_i64(eo.get("lvl"));
        let mhp = as_i64(eo.get("mhp"));
        let xp = as_i64(eo.get("xp"));
        let dead = if as_bool(eo.get("dead")) { 1 } else { 0 };
        let rev = if as_bool(eo.get("rev")) { 1 } else { 0 };
        roster.push(Value::Array(vec![
            Value::String(t.to_string()),
            Value::from(lvl),
            Value::from(mhp),
            Value::from(xp),
            Value::from(dead),
            Value::from(rev),
        ]));
    }
    view.insert("enemies".into(), Value::Array(roster));

    let mail_arr = st
        .get("mail")
        .and_then(Value::as_array)
        .ok_or_else(|| "state.mail missing or not an array".to_string())?;
    let mut mails = Vec::with_capacity(mail_arr.len());
    for m in mail_arr {
        let mut mm = require_obj(m, "mail")?.clone();
        mm.remove("at");
        let done = if as_i64(mm.get("done")) != 0 { 1 } else { 0 };
        mm.insert("done".into(), Value::from(done));
        mails.push(Value::Object(mm));
    }
    view.insert("mail".into(), Value::Array(mails));

    Ok(Value::Object(view))
}

/// Port of `Sim.econ_hash()` (`JSON.stringify(_econ_view(), "", true).sha256_text()`).
pub fn econ_hash(state: &Value, rng2_state: u32) -> Result<String, String> {
    let view = econ_view(state, rng2_state)?;
    let canon = godot_json_stringify_sorted(&view);
    let digest = Sha256::digest(canon.as_bytes());
    Ok(hex::encode(digest))
}

/// Port of `Sim.econ_parts()` (`core/sim.gdc` L1457-1466).
pub fn econ_parts(state: &Value, rng2_state: u32) -> Result<BTreeMap<String, u32>, String> {
    let view = econ_view(state, rng2_state)?;
    let obj = require_obj(&view, "econ_view")?;
    let mut out = BTreeMap::new();
    for (k, v) in obj {
        if k == "hero" {
            let hero = require_obj(v, "econ_view.hero")?;
            for (hk, hv) in hero {
                let s = godot_json_stringify_sorted(hv);
                out.insert(format!("hero.{hk}"), godot_string_hash(&s));
            }
        } else {
            let s = godot_json_stringify_sorted(v);
            out.insert(k.clone(), godot_string_hash(&s));
        }
    }
    Ok(out)
}

/// Port of `Sim.econ_digest()` (`core/sim.gdc` L1399-1420).
///
/// `equip_slot_order`: optional explicit insertion order for `hero.equip` keys (Godot's
/// `Dictionary` iterates in insertion order; when `None`, iterates `hero.equip` map order).
pub fn econ_digest(
    state: &Value,
    rng2_state: u32,
    equip_slot_order: Option<&[&str]>,
) -> Result<String, String> {
    let st = require_obj(state, "state")?;
    let h = st
        .get("hero")
        .and_then(Value::as_object)
        .ok_or_else(|| "state.hero missing".to_string())?;

    let mut ids: u64 = 0;
    let mut n: usize = 0;
    for list_key in ["inv", "loot", "stash"] {
        let list = st
            .get(list_key)
            .and_then(Value::as_array)
            .ok_or_else(|| format!("state.{list_key} missing"))?;
        for item in list {
            let io = require_obj(item, list_key)?;
            let term = (as_i64(io.get("id")) as u64)
                .wrapping_mul(7)
                .wrapping_add(as_i64(io.get("rar")) as u64)
                .wrapping_add((as_i64(io.get("up")) as u64).wrapping_mul(13))
                .wrapping_add((as_i64(io.get("rfn")) as u64).wrapping_mul(131));
            ids = ids.wrapping_mul(31).wrapping_add(term) & ROLLING_MASK_48;
            n += 1;
        }
    }

    let equip = h
        .get("equip")
        .and_then(Value::as_object)
        .ok_or_else(|| "state.hero.equip missing".to_string())?;
    let mut fold_equip = |slot: &str, worn: &Value| {
        if let Some(wo) = worn.as_object() {
            let term = (as_i64(wo.get("id")) as u64)
                .wrapping_mul(7)
                .wrapping_add((as_i64(wo.get("up")) as u64).wrapping_mul(13))
                .wrapping_add((as_i64(wo.get("rfn")) as u64).wrapping_mul(131))
                .wrapping_add(u64::from(godot_string_hash(slot)));
            ids = ids.wrapping_mul(31).wrapping_add(term) & ROLLING_MASK_48;
        }
    };
    if let Some(order) = equip_slot_order {
        for &slot in order {
            if let Some(worn) = equip.get(slot) {
                fold_equip(slot, worn);
            }
        }
        for (slot, worn) in equip {
            if !order.contains(&slot.as_str()) {
                fold_equip(slot, worn);
            }
        }
    } else {
        for (slot, worn) in equip {
            fold_equip(slot, worn);
        }
    }

    let enemies = st
        .get("enemies")
        .and_then(Value::as_array)
        .ok_or_else(|| "state.enemies missing".to_string())?;
    let alive = enemies
        .iter()
        .filter(|e| !as_bool(e.get("dead")))
        .count();

    let empty_arr = Value::Array(Vec::new());
    let empty_obj = Value::Object(Map::new());
    let p1_val = Value::Array(vec![
        st.get("mats").cloned().unwrap_or_else(|| empty_obj.clone()),
        st.get("gems").cloned().unwrap_or_else(|| empty_obj.clone()),
        st.get("shards").cloned().unwrap_or_else(|| empty_arr.clone()),
        st.get("keys").cloned().unwrap_or_else(|| empty_arr.clone()),
        st.get("unlocked")
            .cloned()
            .unwrap_or_else(|| empty_arr.clone()),
        st.get("unl2").cloned().unwrap_or_else(|| empty_arr.clone()),
        st.get("minions")
            .cloned()
            .unwrap_or_else(|| empty_obj.clone()),
        st.get("minion")
            .cloned()
            .unwrap_or_else(|| Value::String(String::new())),
    ]);
    let p1 = godot_string_hash(&godot_json_stringify_sorted(&p1_val));

    let rec_len = match st.get("rec") {
        Some(Value::Object(m)) => m.len(),
        Some(Value::Array(a)) => a.len(),
        _ => 0,
    };
    let mail_len = st.get("mail").and_then(Value::as_array).map_or(0, Vec::len);
    let auction = st.get("auction").and_then(Value::as_object);
    let auc_list_len = auction
        .and_then(|a| a.get("list"))
        .and_then(Value::as_array)
        .map_or(0, Vec::len);
    let auc_recv_len = auction
        .and_then(|a| a.get("recv"))
        .and_then(Value::as_array)
        .map_or(0, Vec::len);

    let p2_val = Value::Array(vec![
        h.get("ab").cloned().unwrap_or_else(|| empty_arr.clone()),
        h.get("sk").cloned().unwrap_or_else(|| empty_obj.clone()),
        h.get("pg").cloned().unwrap_or_else(|| empty_obj.clone()),
        h.get("bless").cloned().unwrap_or_else(|| empty_arr.clone()),
        st.get("life").cloned().unwrap_or_else(|| empty_obj.clone()),
        Value::from(rec_len),
        Value::from(mail_len),
        Value::from(auc_list_len),
        Value::from(auc_recv_len),
        st.get("auto").cloned().unwrap_or(Value::Bool(false)),
        st.get("sellf").cloned().unwrap_or_else(|| Value::from(0)),
        st.get("sellk")
            .cloned()
            .unwrap_or_else(|| empty_obj.clone()),
        st.get("sellx").cloned().unwrap_or_else(|| empty_obj.clone()),
        st.get("salv").cloned().unwrap_or_else(|| Value::from(0)),
        Value::from(as_i64(st.get("pot_tier"))),
        Value::from(as_i64(st.get("pot_at"))),
        st.get("elixir")
            .cloned()
            .unwrap_or_else(|| empty_obj.clone()),
    ]);
    let p2 = godot_string_hash(&godot_json_stringify_sorted(&p2_val));

    let stats = st.get("stats").and_then(Value::as_object);
    let phase = st.get("phase").and_then(Value::as_str).unwrap_or("");

    Ok(format!(
        "{}.{}.{}.{}.{}.{}.{}.{}.{:x}.{}.{}.{}.{}.{}.{}.{}.{}.{}.{}.{}.{:x}.{:x}.{:x}",
        as_i64(st.get("tick")),
        as_i64(h.get("lvl")),
        as_i64(h.get("xp")),
        as_i64(h.get("plvl")),
        as_i64(h.get("pxp")),
        as_i64(h.get("gold")),
        as_i64(st.get("next_id")),
        n,
        ids,
        as_i64(st.get("zone")),
        as_i64(st.get("depth")),
        as_i64(st.get("diff")),
        as_i64(st.get("wave")),
        phase,
        enemies.len(),
        alive,
        as_i64(st.get("cor")),
        as_i64(st.get("deaths_row")),
        as_i64(stats.and_then(|s| s.get("kills"))),
        as_i64(stats.and_then(|s| s.get("gold"))),
        p1,
        p2,
        rng2_state,
    ))
}

/// Port of `Sim.transient()` (`core/sim.gdc` L1105-1114).
pub fn extract_transient(state: &Value, rng_state: u32, rng3_state: u32) -> Result<Value, String> {
    let st = require_obj(state, "state")?;
    let mut out = Map::new();
    for &k in T_KEYS {
        if k == "rng" {
            out.insert("rng".into(), Value::from(u64::from(rng_state)));
        } else if k == "rng3" {
            out.insert("rng3".into(), Value::from(u64::from(rng3_state)));
        } else if let Some(v) = st.get(k) {
            out.insert(k.to_string(), sim_ints(v));
        }
    }
    let hp = st
        .get("hero")
        .and_then(Value::as_object)
        .map(|h| as_i64(h.get("hp")))
        .ok_or_else(|| "state.hero.hp missing".to_string())?;
    out.insert("hp".into(), Value::from(hp));
    let en = st
        .get("enemies")
        .cloned()
        .ok_or_else(|| "state.enemies missing".to_string())?;
    out.insert("en".into(), sim_ints(&en));
    Ok(Value::Object(out))
}

/// Port of `Sim.digest_diff(client_h, server_h)` for pinpointing field divergence.
pub fn digest_diff(client_h: &str, server_h: &str) -> BTreeMap<String, String> {
    let a: Vec<&str> = client_h.split('.').collect();
    let b: Vec<&str> = server_h.split('.').collect();
    let len = a.len().max(b.len());
    let mut out = BTreeMap::new();
    for i in 0..len {
        let va = a.get(i).copied().unwrap_or("-");
        let vb = b.get(i).copied().unwrap_or("-");
        if va != vb {
            let key = DIGEST_FIELDS
                .get(i)
                .map(|s| (*s).to_string())
                .unwrap_or_else(|| format!("f{i}"));
            let sa: String = va.chars().take(16).collect();
            let sb: String = vb.chars().take(16).collect();
            out.insert(key, format!("{sa}>{sb}"));
        }
    }
    out
}

/// Port of `Sim.parts_diff(client_p, server_p)` for pinpointing state key divergence.
pub fn parts_diff(
    client_p: &BTreeMap<String, u32>,
    server_p: &BTreeMap<String, u32>,
) -> Vec<String> {
    let mut out = Vec::new();
    for (k, &sv) in server_p {
        if client_p.get(k).copied() != Some(sv) {
            out.push(k.clone());
        }
    }
    for k in client_p.keys() {
        if !server_p.contains_key(k) {
            out.push(k.clone());
        }
    }
    out.sort();
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    #[test]
    fn godot_djb2_matches_known_oracle_values() {
        assert_eq!(godot_string_hash("0"), 177_621);
        assert_eq!(godot_string_hash("2"), 177_623);
        assert_eq!(godot_string_hash("14"), 5_861_578);
        assert_eq!(godot_string_hash("\"knight\""), 289_848_110);
    }

    #[test]
    fn golden_fixture_digest_hash_parts_and_transient_match_bit_exact() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../.private/dko-recon/handoff/fixtures/sim-golden-segments.json");
        if !path.exists() {
            return;
        }
        let raw = std::fs::read_to_string(&path).expect("read golden fixture");
        let root: Value = serde_json::from_str(&raw).expect("parse golden fixture");
        let cases = root["cases"].as_array().expect("cases array");
        assert_eq!(cases.len(), 3);

        for (idx, case) in cases.iter().enumerate() {
            let fs = &case["final_state"];
            let rng2 = fs["rng2"].as_u64().expect("rng2") as u32;
            let expected_digest = case
                .get("final_digest")
                .and_then(Value::as_str)
                .or_else(|| case["post"]["digest"].as_str())
                .expect("expected digest");
            let expected_hash = case
                .get("final_hash")
                .and_then(Value::as_str)
                .or_else(|| case["post"]["hash"].as_str())
                .expect("expected hash");

            let got_digest = econ_digest(fs, rng2, None).expect("econ_digest");
            assert_eq!(
                got_digest,
                expected_digest,
                "case {idx} digest mismatch: {:?}",
                digest_diff(&got_digest, expected_digest)
            );

            let got_hash = econ_hash(fs, rng2).expect("econ_hash");
            assert_eq!(got_hash, expected_hash, "case {idx} full sha256 mismatch");

            let expected_hp_val = case
                .get("segments")
                .and_then(Value::as_array)
                .and_then(|s| s.last())
                .and_then(|s| s.get("hp"))
                .or_else(|| {
                    case.get("packet_segments")
                        .and_then(Value::as_array)
                        .and_then(|s| s.last())
                        .and_then(|s| s.get("hp"))
                })
                .or_else(|| case.get("post").and_then(|p| p.get("parts")))
                .expect("expected hp");
            let expected_hp: BTreeMap<String, u32> = expected_hp_val
                .as_object()
                .expect("hp object")
                .iter()
                .map(|(k, v)| (k.clone(), v.as_u64().expect("u32") as u32))
                .collect();
            let got_hp = econ_parts(fs, rng2).expect("econ_parts");
            assert_eq!(
                parts_diff(&got_hp, &expected_hp),
                Vec::<String>::new(),
                "case {idx} econ_parts mismatch"
            );

            if let Some(post_t) = case.get("post").and_then(|p| p.get("transient")) {
                let rng1 = fs["rng"].as_u64().expect("rng") as u32;
                let rng3 = fs["rng3"].as_u64().expect("rng3") as u32;
                let got_t = extract_transient(fs, rng1, rng3).expect("extract_transient");
                assert_eq!(
                    godot_json_stringify_sorted(&got_t),
                    godot_json_stringify_sorted(post_t),
                    "case {idx} transient mismatch"
                );
            }
        }
    }
}
