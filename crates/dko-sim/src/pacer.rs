//! Realistic combat pacer that drives `DkoLedger` across segment windows (`150` ticks = 15s)
//! while respecting all server-checked timing bounds and realistic hero DPS kill cadences.

use crate::ledger::{claim_hr, claim_k, claim_rr, claim_sp, claim_wc, DkoLedger};
use crate::tables::{
    class_ranged, DEAD_MIN_TICKS, HERO_MOVE_DM, RERUN_TICKS, SPAWN_DIST, TICK_MS, WAVE_BETWEEN_MS,
    WAVE_INITIAL_MS,
};
use dko_protocol::{DRng, RESEED_TICKS, SEG_TICKS};
use serde_json::Value;

#[derive(Debug, Clone)]
pub struct PacedWindow {
    pub from_tick: i64,
    pub to_tick: i64,
    pub claims: Vec<(i64, Value)>,
    pub boss_or_mini_cleared: bool,
}

#[derive(Debug, Clone)]
pub struct CombatPacer {
    /// Tick when the next scheduled combat action (spawn, kill, rerun, revive) can happen.
    pub next_action_tick: i64,
    /// Small local jitter PRNG (never touches ledger `rng2`).
    jitter: DRng,
}

impl CombatPacer {
    pub fn new(seed: u32) -> Self {
        Self {
            next_action_tick: 0,
            jitter: DRng::new(i64::from(seed.max(1))),
        }
    }

    /// Estimate ticks needed to kill an enemy with `mhp` given current hero stats.
    /// Deliberately conservative (0.85x DPS factor, >= 8 ticks per kill) so kill cadence
    /// stays comfortably inside Godot combat timings and never triggers anti-speed checks.
    pub fn estimate_kill_ticks(&mut self, ledger: &DkoLedger, mhp: i64, first_in_wave: bool) -> i64 {
        let cls = ledger.st["hero"]["cls"].as_str().unwrap_or("knight");
        let ranged = class_ranged(cls);
        let approach_ticks = if first_in_wave {
            if ranged {
                // Ranged engages sooner once wave closes into range
                ((SPAWN_DIST - 120).max(30) / HERO_MOVE_DM).max(6) + self.jitter.range_i(1, 5)
            } else {
                // Melee walks into engagement distance (~16-24 ticks, matching golden knight ~41 ticks incl. hits)
                ((SPAWN_DIST - 20) / HERO_MOVE_DM).max(12) + self.jitter.range_i(2, 8)
            }
        } else {
            // Short target-switch / walk-to-next-enemy delay
            self.jitter.range_i(1, 3)
        };

        let shown_hit = (ledger.hs.hit * (10000 + ledger.hs.dmg_bp) / 10000).max(1);
        // Expected crit multiplier in basis points (10000 = 1.0x)
        let crit_mult_bp =
            10000 + ledger.hs.crit_bp * (ledger.hs.critdmg_bp - 10000).max(0) / 10000;
        let avg_hit = (shown_hit * crit_mult_bp / 10000).max(1);
        // Attack cadence: `atk_need` units charged by `aspd` per tick (100ms).
        // `ticks_per_atk = ceil(atk_need / aspd)`, typically ~10 ticks (1.0s) at level 1.
        let aspd = ledger.hs.aspd.max(1000);
        let ticks_per_atk = ((ledger.hs.atk_need + aspd - 1) / aspd).max(4);
        // Conservative 85% effective hit throughput to account for GCD/skill animations
        let eff_hit = (avg_hit * 85 / 100).max(1);
        let hits_needed = ((mhp.max(1) + eff_hit - 1) / eff_hit).max(1);
        let fight_ticks = (hits_needed * ticks_per_atk).clamp(8, 300);

        approach_ticks + fight_ticks
    }

    /// Advances `ledger` over at most one segment (`SEG_TICKS` = 150 ticks), stopping early
    /// right after a boss or mini-boss wave clear so the server can flush rare-drop packets.
    pub fn step_window<F>(
        &mut self,
        ledger: &mut DkoLedger,
        max_ticks: i64,
        mut seed_fn: F,
    ) -> Result<PacedWindow, String>
    where
        F: FnMut(i64) -> Option<u32>,
    {
        let from_tick = ledger.tick();
        let cap_ticks = max_ticks.clamp(1, SEG_TICKS as i64);
        let end_tick = from_tick + cap_ticks;
        let mut claims: Vec<(i64, Value)> = Vec::new();
        let mut boss_or_mini_cleared = false;

        if self.next_action_tick < from_tick {
            self.next_action_tick = from_tick;
        }

        loop {
            let phase = ledger.phase().to_string();
            match phase.as_str() {
                "travel" => {
                    let wave = ledger.st.get("wave").and_then(Value::as_i64).unwrap_or(0);
                    let wait_ticks = if wave == 0 {
                        WAVE_INITIAL_MS / TICK_MS
                    } else {
                        // Use full WAVE_BETWEEN_MS + small positive jitter so we are always >= min bound
                        WAVE_BETWEEN_MS / TICK_MS + self.jitter.range_i(0, 3)
                    };
                    let sp_tick = (ledger.lt + wait_ticks).max(self.next_action_tick);
                    if sp_tick > end_tick {
                        break;
                    }
                    // Ensure we do not cross into an unseeded window before checking
                    let w = if sp_tick >= 1 {
                        (sp_tick - 1) / (RESEED_TICKS as i64)
                    } else {
                        -1
                    };
                    if w >= 0 && seed_fn(w).is_none() {
                        break;
                    }
                    ledger.ledger_at(sp_tick, &mut seed_fn);
                    let c = claim_sp();
                    let err = ledger.claim(&c);
                    if !err.is_empty() {
                        return Err(format!("pacer sp at {sp_tick} rejected: {err}"));
                    }
                    claims.push((sp_tick, c));
                    // Schedule kill time for first alive enemy
                    let first_mhp = ledger.st["enemies"]
                        .as_array()
                        .and_then(|a| a.first())
                        .and_then(|e| e.get("mhp"))
                        .and_then(Value::as_i64)
                        .unwrap_or(10);
                    self.next_action_tick = sp_tick + self.estimate_kill_ticks(ledger, first_mhp, true);
                }
                "fight" => {
                    // Find next alive enemy index
                    let next_enemy = ledger.st["enemies"]
                        .as_array()
                        .and_then(|arr| {
                            arr.iter().enumerate().find(|(_, e)| {
                                !e.get("dead").and_then(Value::as_bool).unwrap_or(false)
                            })
                        })
                        .map(|(i, e)| (i, e.get("mhp").and_then(Value::as_i64).unwrap_or(10)));

                    let Some((idx, mhp)) = next_enemy else {
                        // All enemies dead -> emit wc at current tick
                        let wc_tick = ledger.tick().max(from_tick);
                        if wc_tick > end_tick {
                            break;
                        }
                        let enc = ledger.st["enc"].as_str().unwrap_or("normal").to_string();
                        ledger.ledger_at(wc_tick, &mut seed_fn);
                        let c = claim_wc();
                        let err = ledger.claim(&c);
                        if !err.is_empty() {
                            return Err(format!("pacer wc at {wc_tick} rejected: {err}"));
                        }
                        claims.push((wc_tick, c));
                        self.next_action_tick = wc_tick;
                        if enc == "boss" || enc == "mini" {
                            boss_or_mini_cleared = true;
                            return Ok(PacedWindow {
                                from_tick,
                                to_tick: wc_tick,
                                claims,
                                boss_or_mini_cleared,
                            });
                        }
                        continue;
                    };

                    if self.next_action_tick <= ledger.tick() {
                        self.next_action_tick =
                            ledger.tick() + self.estimate_kill_ticks(ledger, mhp, false);
                    }
                    let k_tick = self.next_action_tick;
                    if k_tick > end_tick {
                        break;
                    }
                    let w = if k_tick >= 1 {
                        (k_tick - 1) / (RESEED_TICKS as i64)
                    } else {
                        -1
                    };
                    if w >= 0 && seed_fn(w).is_none() {
                        break;
                    }
                    let enc = ledger.st["enc"].as_str().unwrap_or("normal").to_string();
                    ledger.ledger_at(k_tick, &mut seed_fn);
                    let c = claim_k(idx);
                    let err = ledger.claim(&c);
                    if !err.is_empty() {
                        return Err(format!("pacer k({idx}) at {k_tick} rejected: {err}"));
                    }
                    claims.push((k_tick, c));

                    // Check if wave is now all dead -> immediately emit wc on same tick (matches Godot!)
                    let still_alive = ledger.st["enemies"]
                        .as_array()
                        .and_then(|arr| {
                            arr.iter().find(|e| {
                                !e.get("dead").and_then(Value::as_bool).unwrap_or(false)
                            })
                        })
                        .and_then(|e| e.get("mhp"))
                        .and_then(Value::as_i64);

                    if let Some(next_mhp) = still_alive {
                        self.next_action_tick =
                            k_tick + self.estimate_kill_ticks(ledger, next_mhp, false);
                    } else {
                        let wc = claim_wc();
                        let err = ledger.claim(&wc);
                        if !err.is_empty() {
                            return Err(format!("pacer wc at {k_tick} rejected: {err}"));
                        }
                        claims.push((k_tick, wc));
                        self.next_action_tick = k_tick;
                        if enc == "boss" || enc == "mini" {
                            boss_or_mini_cleared = true;
                            return Ok(PacedWindow {
                                from_tick,
                                to_tick: k_tick,
                                claims,
                                boss_or_mini_cleared,
                            });
                        }
                    }
                }
                "done" => {
                    let auto = ledger
                        .st
                        .get("auto")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    if !auto || ledger.key_blocked() {
                        break;
                    }
                    let rr_tick = (ledger.lt + RERUN_TICKS).max(self.next_action_tick);
                    if rr_tick > end_tick {
                        break;
                    }
                    ledger.ledger_at(rr_tick, &mut seed_fn);
                    let c = claim_rr();
                    let err = ledger.claim(&c);
                    if !err.is_empty() {
                        return Err(format!("pacer rr at {rr_tick} rejected: {err}"));
                    }
                    claims.push((rr_tick, c));
                    self.next_action_tick = rr_tick;
                }
                "dead" => {
                    let wait = ledger.dead_ticks().max(DEAD_MIN_TICKS);
                    let hr_tick = (ledger.lt + wait).max(self.next_action_tick);
                    if hr_tick > end_tick {
                        break;
                    }
                    ledger.ledger_at(hr_tick, &mut seed_fn);
                    let c = claim_hr();
                    let err = ledger.claim(&c);
                    if !err.is_empty() {
                        return Err(format!("pacer hr at {hr_tick} rejected: {err}"));
                    }
                    claims.push((hr_tick, c));
                    self.next_action_tick = hr_tick;
                }
                _ => break,
            }
        }

        // Advance ledger tick cleanly to window end
        ledger.ledger_at(end_tick, &mut seed_fn);
        Ok(PacedWindow {
            from_tick,
            to_tick: end_tick,
            claims,
            boss_or_mini_cleared,
        })
    }
}
