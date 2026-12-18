//! Deterministic Dungekon Online Ledger Economy Engine & Combat Pacer (`dko-sim`).

pub mod items;
pub mod ledger;
pub mod pacer;
pub mod tables;

pub use ledger::{
    account_empty, account_inject, account_inject_new, claim_hd, claim_hr, claim_k, claim_rr,
    claim_sp, claim_wc, new_state, replay_segment, DkoLedger, HeroStats,
};
pub use pacer::{CombatPacer, PacedWindow};
pub use tables::{tables, GameTables};

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    fn load_golden_fixture() -> Option<Value> {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../.private/dko-recon/handoff/fixtures/sim-golden-segments.json");
        if !path.exists() {
            return None;
        }
        let text = std::fs::read_to_string(&path).expect("read golden fixture");
        Some(serde_json::from_str(&text).expect("parse golden fixture"))
    }

    fn seed_map(v: &Value) -> BTreeMap<i64, u32> {
        let mut out = BTreeMap::new();
        if let Some(obj) = v.as_object() {
            for (k, val) in obj {
                if let (Ok(idx), Some(sv)) = (k.parse::<i64>(), val.as_u64()) {
                    out.insert(idx, sv as u32);
                }
            }
        }
        out
    }

    fn parse_claims(seg: &Value) -> Vec<(i64, Value)> {
        seg["in"]
            .as_array()
            .expect("seg.in array")
            .iter()
            .map(|entry| {
                let arr = entry.as_array().expect("claim tuple");
                (arr[0].as_i64().expect("tick"), arr[1].clone())
            })
            .collect()
    }

    fn assert_parts_match(
        label: &str,
        got: &BTreeMap<String, u32>,
        expected: &Value,
    ) {
        let exp_obj = expected.as_object().expect("expected parts object");
        let mut diffs = Vec::new();
        for (k, v) in exp_obj {
            let exp_u = v.as_u64().unwrap() as u32;
            let got_u = got.get(k).copied();
            if got_u != Some(exp_u) {
                diffs.push(format!("{k}: got={got_u:?} expected={exp_u}"));
            }
        }
        for k in got.keys() {
            if !exp_obj.contains_key(k) {
                diffs.push(format!("extra key {k}: got={}", got[k]));
            }
        }
        assert!(diffs.is_empty(), "{label} econ_parts mismatch:\n{}", diffs.join("\n"));
    }

    #[test]
    fn golden_case0_initial_two_windows_bit_exact() {
        let Some(fixture) = load_golden_fixture() else {
            return;
        };
        let case = &fixture["cases"][0];
        assert_eq!(case["kind"], "initial_two_windows");

        let seed = case["initial_seed"].as_u64().unwrap() as u32;
        let cls = case["class"].as_str().unwrap();
        let seeds = seed_map(&case["seeds"]);

        let mut ledger = DkoLedger::new_character(seed, cls, "Oracle");
        let segments = case["segments"].as_array().unwrap();
        assert_eq!(segments.len(), 2);

        for (i, seg) in segments.iter().enumerate() {
            let claims = parse_claims(seg);
            let to_tick = seg["to"].as_i64().unwrap();
            replay_segment(&mut ledger, &claims, to_tick, |w| seeds.get(&w).copied())
                .unwrap_or_else(|e| panic!("case0 seg {i} failed: {e}"));

            let got_digest = ledger.econ_digest().unwrap();
            assert_eq!(
                got_digest,
                seg["h"].as_str().unwrap(),
                "case0 seg {i} econ_digest mismatch"
            );
            let got_parts = ledger.econ_parts().unwrap();
            assert_parts_match(&format!("case0 seg {i}"), &got_parts, &seg["hp"]);
            if let Some(exp_hf) = seg.get("hf").and_then(Value::as_str) {
                let got_hf = ledger.econ_hash().unwrap();
                assert_eq!(got_hf, exp_hf, "case0 seg {i} econ_hash mismatch");
            }
        }

        assert_eq!(
            ledger.econ_digest().unwrap(),
            case["final_digest"].as_str().unwrap()
        );
        assert_eq!(
            ledger.econ_hash().unwrap(),
            case["final_hash"].as_str().unwrap()
        );
    }

    #[test]
    fn golden_case1_boss_cut_then_packet_bit_exact() {
        let Some(fixture) = load_golden_fixture() else {
            return;
        };
        let case = &fixture["cases"][1];
        assert_eq!(case["kind"], "boss_cut_then_packet");

        let seed = case["initial_seed"].as_u64().unwrap() as u32;
        let cls = case["class"].as_str().unwrap();
        let seeds = seed_map(&case["seeds"]);

        let mut ledger = DkoLedger::new_character(seed, cls, "Oracle");
        // Reproduce the exact forced 1-HP boss setup from the golden harness:
        // early_segments[0]["t"]["en"] holds the exact initial enemy injected before tick 10
        // (leaving st["enc"] at its initial "normal" value).
        let early_seg = &case["early_segments"][0];
        ledger.st["phase"] = json!("fight");
        ledger.st["wave"] = json!(1);
        ledger.st["enemies"] = early_seg["t"]["en"].clone();

        let early_claims = parse_claims(early_seg);
        let early_to = early_seg["to"].as_i64().unwrap();
        replay_segment(&mut ledger, &early_claims, early_to, |w| {
            seeds.get(&w).copied()
        })
        .expect("case1 early segment");

        assert_eq!(
            ledger.econ_digest().unwrap(),
            early_seg["h"].as_str().unwrap(),
            "case1 early seg econ_digest mismatch"
        );
        assert_parts_match("case1 early seg", &ledger.econ_parts().unwrap(), &early_seg["hp"]);
        assert_eq!(
            ledger.econ_hash().unwrap(),
            early_seg["hf"].as_str().unwrap(),
            "case1 early seg econ_hash mismatch"
        );

        // Apply server ack packet (`bless:kindling`) before next segment
        let pkt_intent = json!({
            "a": "packet",
            "gids": ["bless:kindling"]
        });
        let err = ledger.apply_intent(&pkt_intent);
        assert_eq!(err, "", "packet intent should succeed");

        let pkt_seg = &case["packet_segments"][0];
        let pkt_claims = parse_claims(pkt_seg);
        let pkt_to = pkt_seg["to"].as_i64().unwrap();
        replay_segment(&mut ledger, &pkt_claims, pkt_to, |w| {
            seeds.get(&w).copied()
        })
        .expect("case1 packet segment");

        assert_eq!(
            ledger.econ_digest().unwrap(),
            pkt_seg["h"].as_str().unwrap(),
            "case1 packet seg econ_digest mismatch"
        );
        assert_parts_match("case1 packet seg", &ledger.econ_parts().unwrap(), &pkt_seg["hp"]);
        assert_eq!(
            ledger.econ_digest().unwrap(),
            case["final_digest"].as_str().unwrap()
        );
        assert_eq!(
            ledger.econ_hash().unwrap(),
            case["final_hash"].as_str().unwrap()
        );
    }

    #[test]
    fn golden_case2_act_roll_upgrade_bit_exact() {
        let Some(fixture) = load_golden_fixture() else {
            return;
        };
        let case = &fixture["cases"][2];
        assert_eq!(case["kind"], "act_roll_upgrade");

        // Case 2's Godot state was seeded with `pre.transient.rng` (2769414579).
        let seed = case["pre"]["transient"]["rng"].as_u64().unwrap() as u32;
        let cls = case["class"].as_str().unwrap();

        let mut ledger = DkoLedger::new_character(seed, cls, "Oracle");
        // Starting state had dawnflame = 99 (98 left after +1 upgrade costing 1)
        ledger.st["mats"]["dawnflame"] = json!(99);

        assert_parts_match("case2 pre", &ledger.econ_parts().unwrap(), &case["pre"]["parts"]);
        assert_eq!(
            ledger.econ_digest().unwrap(),
            case["pre"]["digest"].as_str().unwrap(),
            "case2 pre digest mismatch"
        );
        assert_eq!(
            ledger.econ_hash().unwrap(),
            case["pre"]["hash"].as_str().unwrap(),
            "case2 pre hash mismatch"
        );

        let err = ledger.apply_intent(&case["applied_intent"]);
        assert_eq!(err, "", "case2 upgrade intent should succeed");
        assert_eq!(ledger.last_upgrade.as_ref().unwrap(), &case["last_upgrade"]);

        assert_eq!(
            ledger.econ_digest().unwrap(),
            case["post"]["digest"].as_str().unwrap(),
            "case2 post digest mismatch"
        );
        assert_parts_match(
            "case2 post",
            &ledger.econ_parts().unwrap(),
            &case["post"]["parts"],
        );
        assert_eq!(
            ledger.econ_hash().unwrap(),
            case["post"]["hash"].as_str().unwrap(),
            "case2 post hash mismatch"
        );
    }

    #[test]
    fn pacer_drives_multi_window_progression_and_cuts_on_boss() {
        let mut ledger = DkoLedger::new_character(305441741, "knight", "Pacer");
        let mut pacer = CombatPacer::new(42);
        let seeds: BTreeMap<i64, u32> = (0..20)
            .map(|w| (w, 1_000_003u32.wrapping_add((w as u32).wrapping_mul(7919))))
            .collect();

        let mut total_claims = 0usize;
        for _ in 0..8 {
            let win = pacer
                .step_window(&mut ledger, 150, |w| seeds.get(&w).copied())
                .expect("paced window should succeed");
            total_claims += win.claims.len();
            assert!(win.to_tick > win.from_tick);
        }

        let kills = ledger.st["stats"]["kills"].as_i64().unwrap();
        let xp = ledger.st["stats"]["xp"].as_i64().unwrap();
        assert!(total_claims >= 10, "expected >= 10 claims, got {total_claims}");
        assert!(kills >= 5, "expected >= 5 kills over 8 windows, got {kills}");
        assert!(xp > 0, "expected positive xp");
        // Digest and hash must compute cleanly
        assert_eq!(ledger.econ_hash().unwrap().len(), 64);
    }

    #[test]
    fn packet_grants_and_inventory_economy_intents_work_end_to_end() {
        let mut ledger = DkoLedger::new_character(12345, "ranger", "EconTest");
        let err = ledger.apply_intent(&json!({
            "a": "packet",
            "gids": [
                "bless:kindling",
                "pouch:gold_25k",
                "kon:patient_mind",
                "mats:dawnflame:5",
                "petstone:1",
                "sigil:l_emberwake"
            ]
        }));
        assert_eq!(err, "");
        assert_eq!(ledger.mat("dawnflame"), 5);
        assert_eq!(ledger.mat("pet_stone"), 1);
        // bless + sigil go to inv; pouch + kon go to loot
        assert_eq!(ledger.st["inv"].as_array().unwrap().len(), 2);
        assert_eq!(ledger.st["loot"].as_array().unwrap().len(), 2);

        // Open gold pouch from loot
        let pouch_id = ledger.st["loot"][0]["id"].as_i64().unwrap();
        assert_eq!(
            ledger.apply_intent(&json!({"a": "pouch_open", "id": pouch_id})),
            ""
        );
        assert_eq!(ledger.st["hero"]["gold"].as_i64().unwrap(), 25000);

        // Take remaining kon item into inv and verify steam_tradable + auction_upload
        assert_eq!(ledger.apply_intent(&json!({"a": "take_all"})), "");
        let inv = ledger.st["inv"].as_array().unwrap();
        assert_eq!(inv.len(), 3);
        let bless_id = inv[0]["id"].as_i64().unwrap();
        assert!(items::steam_tradable(&inv[0]));
        assert_eq!(
            ledger.apply_intent(&json!({"a": "auction_upload", "id": bless_id, "now": 1000})),
            ""
        );
        assert_eq!(ledger.st["auction"]["list"].as_array().unwrap().len(), 1);
        assert_eq!(
            ledger.apply_intent(&json!({"a": "auction_confirm", "lid": 1, "iid": "steam_123"})),
            ""
        );
        assert_eq!(
            ledger.st["auction"]["list"][0]["iid"].as_str().unwrap(),
            "steam_123"
        );
    }

    #[test]
    fn pacer_completes_full_depth_and_reruns_with_boss_early_cut() {
        let mut ledger = DkoLedger::new_character(77777, "knight", "BossRunner");
        // Jump to depth 4 (mini-boss stage) after unlocking it to verify boss/mini early cut + rerun
        ledger.st["unlocked"][0] = json!(4);
        assert_eq!(
            ledger.apply_intent(&json!({"a": "goto", "zone": 1, "depth": 4})),
            ""
        );
        let mut pacer = CombatPacer::new(99);
        let seeds: BTreeMap<i64, u32> = (0..100)
            .map(|w| (w, 2_000_003u32.wrapping_add((w as u32).wrapping_mul(9973))))
            .collect();

        let mut saw_mini_cut = false;
        let mut saw_done = false;
        let mut saw_rerun = false;
        for _ in 0..30 {
            let win = pacer
                .step_window(&mut ledger, 150, |w| seeds.get(&w).copied())
                .expect("window must succeed");
            if win.boss_or_mini_cleared {
                saw_mini_cut = true;
            }
            if ledger.phase() == "done" {
                saw_done = true;
            }
            if win.claims.iter().any(|(_, c)| c[0] == "rr") {
                saw_rerun = true;
                break;
            }
        }
        assert!(saw_mini_cut, "expected early cut on mini-boss clear");
        assert!(saw_done, "expected depth completion (phase=done)");
        assert!(saw_rerun, "expected automatic rerun (rr) after RERUN_TICKS");
        assert!(ledger.keys(0) >= 1, "expected mini-boss to drop a boss key");
    }

    #[test]
    fn gear_generator_and_equip_upgrade_work_deterministically() {
        let mut r = dko_protocol::DRng::new(424242);
        let mut item = items::generate(&mut r, 25, 2, "mage", "", "?", 0, 7000, 0, 0, "");
        items::roll_sockets(&mut r, &mut item);
        assert_eq!(item["rar"].as_i64().unwrap(), 2);
        assert_eq!(item["affixes"].as_array().unwrap().len(), 7); // 4 primary + 3 secondary
        assert_eq!(item["sec"].as_array().unwrap().len(), 3);
        assert!(items::sell_price_base(&item) > 0);
    }

    #[test]
    fn golden_growth_intents_bit_exact() {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../.private/dko-recon/handoff/fixtures/sim-golden-growth.json");
        if !path.exists() {
            return;
        }
        let text = std::fs::read_to_string(&path).expect("read growth golden fixture");
        let fixture: Value = serde_json::from_str(&text).expect("parse growth golden fixture");
        let mut ledger = DkoLedger::from_state(fixture["initial_state"].clone());
        let steps = fixture["steps"].as_array().expect("steps array");
        assert_eq!(steps.len(), 19);

        for (i, step) in steps.iter().enumerate() {
            let intent = &step["intent"];
            let exp_err = step["err"].as_str().unwrap();
            let got_err = ledger.apply_intent(intent);
            assert_eq!(
                got_err, exp_err,
                "step {i} ({intent}) err mismatch: got={got_err} exp={exp_err}"
            );
            let snap = &step["snap"];
            assert_parts_match(
                &format!("growth step {i} ({intent})"),
                &ledger.econ_parts().unwrap(),
                &snap["parts"],
            );
            assert_eq!(
                ledger.econ_digest().unwrap(),
                snap["digest"].as_str().unwrap(),
                "step {i} ({intent}) econ_digest mismatch"
            );
            assert_eq!(
                ledger.econ_hash().unwrap(),
                snap["hash"].as_str().unwrap(),
                "step {i} ({intent}) econ_hash mismatch"
            );
            assert_eq!(
                ledger.st["hero"]["gold"].as_i64().unwrap(),
                snap["gold"].as_i64().unwrap(),
                "step {i} gold mismatch"
            );
            assert_eq!(ledger.hs.hit, snap["hs_hit"].as_i64().unwrap(), "step {i} hs_hit");
            assert_eq!(ledger.hs.aspd, snap["hs_aspd"].as_i64().unwrap(), "step {i} hs_aspd");
            assert_eq!(ledger.hs.crit_bp, snap["hs_crit"].as_i64().unwrap(), "step {i} hs_crit");
            assert_eq!(ledger.hs.critdmg_bp, snap["hs_critdmg"].as_i64().unwrap(), "step {i} hs_critdmg");
            assert_eq!(ledger.hs.max_hp, snap["hs_max_hp"].as_i64().unwrap(), "step {i} hs_max_hp");
            assert_eq!(ledger.hs.armor, snap["hs_armor"].as_i64().unwrap(), "step {i} hs_armor");
            assert_eq!(ledger.hs.mf_bp, snap["hs_mf"].as_i64().unwrap(), "step {i} hs_mf");
            assert_eq!(ledger.hs.xp_bp, snap["hs_xp"].as_i64().unwrap(), "step {i} hs_xp");
            assert_eq!(ledger.lfv("f_fill"), snap["lf_fill"].as_i64().unwrap(), "step {i} lf_fill");
            assert_eq!(ledger.lfv("f_recover"), snap["lf_recover"].as_i64().unwrap(), "step {i} lf_recover");
            assert_eq!(ledger.st["endless"].as_i64().unwrap(), snap["endless"].as_i64().unwrap(), "step {i} endless");
            assert_eq!(ledger.st["diff"].as_i64().unwrap(), snap["diff"].as_i64().unwrap(), "step {i} diff");
            assert_eq!(ledger.st["zone"].as_i64().unwrap(), snap["zone"].as_i64().unwrap(), "step {i} zone");
            assert_eq!(ledger.st["depth"].as_i64().unwrap(), snap["depth"].as_i64().unwrap(), "step {i} depth");
        }
    }
}
