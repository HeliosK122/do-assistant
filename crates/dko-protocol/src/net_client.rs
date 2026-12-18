//! Transport-agnostic `NetClientState` reproducing `game/net_client.gdc` segment cutting,
//! seed window tracking, packet queueing, `wait_ms` pacing, holds, standing, and idempotent `rid`.

use crate::constants::{
    FULL_HASH_EVERY, MAX_SEG_INTENTS, MAX_SYNC_BATCH, MAX_UNACKED, RESEED_TICKS, SEG_TICKS,
};
use crate::hash::{econ_digest, econ_hash, econ_parts, extract_transient};
use crate::wire::{PacketGrant, Segment, SelectResponse, StandingWire, SyncAckBody};
use serde_json::Value;
use std::collections::{BTreeMap, VecDeque};

#[derive(Debug, Clone, Default)]
pub struct NetClientState {
    pub slot: i64,
    pub seq: u64,
    pub seg_from: u64,
    pub seg_in: Vec<Value>,
    pub seg_pk: Vec<i64>,
    pub seg_t: Option<Value>,
    pub outbox: VecDeque<Segment>,
    pub packets: VecDeque<PacketGrant>,
    pub seeds: BTreeMap<u64, u32>,
    pub holds_expiry_unix_s: BTreeMap<String, i64>,
    pub standing: Option<StandingWire>,
    pub fresh: bool,
    pub lost: bool,
    pub urgent: bool,
    pub wait_until_ms: u64,
    pub backoff_ms: u64,
    pub retry_at_ms: u64,
    rid_counter: u64,
    rid_prefix_hex: String,
}

impl NetClientState {
    pub fn new(rid_prefix_6bytes: [u8; 6]) -> Self {
        Self {
            slot: -1,
            fresh: true,
            rid_prefix_hex: hex::encode(rid_prefix_6bytes),
            ..Default::default()
        }
    }

    pub fn next_rid(&mut self) -> String {
        self.rid_counter += 1;
        format!("{}-{}", self.rid_prefix_hex, self.rid_counter)
    }

    /// Mirrors `NetClient._adopt(full)`.
    pub fn adopt(&mut self, full: &SelectResponse, current_tick: u64, now_unix_s: i64) {
        self.slot = full.slot;
        self.seq = full.seq;
        self.seg_from = current_tick;
        self.seg_in.clear();
        self.seg_pk.clear();
        self.seg_t = None;
        self.outbox.clear();
        self.packets.clear();
        self.seeds.clear();
        self.take_seeds(&full.seeds, current_tick);
        self.take_holds(&full.holds, now_unix_s);
        self.standing = full.standing.clone();
        self.fresh = true;
        self.lost = false;
        self.urgent = false;
        self.backoff_ms = 0;
        self.retry_at_ms = 0;
    }

    pub fn take_seeds(&mut self, got: &BTreeMap<String, u32>, current_tick: u64) {
        for (k, &v) in got {
            if let Ok(idx) = k.parse::<u64>() {
                self.seeds.insert(idx, v);
            }
        }
        let cur_win = current_tick / RESEED_TICKS;
        if cur_win >= 2 {
            let min_keep = cur_win - 1;
            self.seeds.retain(|&k, _| k >= min_keep);
        }
    }

    pub fn take_holds(&mut self, holds: &BTreeMap<String, i64>, now_unix_s: i64) {
        self.holds_expiry_unix_s.clear();
        for (k, &secs) in holds {
            self.holds_expiry_unix_s.insert(k.clone(), now_unix_s + secs);
        }
    }

    pub fn hold_left_secs(&self, item_id: &str, now_unix_s: i64) -> i64 {
        self.holds_expiry_unix_s
            .get(item_id)
            .map(|&exp| (exp - now_unix_s).max(0))
            .unwrap_or(0)
    }

    /// True if simulation must stall (`lost`, `outbox >= MAX_UNACKED`, or missing seed at window boundary).
    pub fn should_stall(&self, current_tick: u64) -> bool {
        if self.lost || self.outbox.len() >= MAX_UNACKED {
            return true;
        }
        if current_tick % RESEED_TICKS == 0 {
            let win = current_tick / RESEED_TICKS;
            if !self.seeds.contains_key(&win) {
                return true;
            }
        }
        false
    }

    pub fn seed_for_window(&self, window_idx: u64) -> Option<u32> {
        self.seeds.get(&window_idx).copied()
    }

    /// Mirrors `NetClient._begin()`: captures start-of-segment canonical transient and returns
    /// any pending server packets to apply immediately at segment start.
    pub fn begin_segment(
        &mut self,
        state: &Value,
        rng_state: u32,
        rng3_state: u32,
    ) -> Result<Vec<PacketGrant>, String> {
        if !self.fresh {
            return Ok(Vec::new());
        }
        self.fresh = false;
        self.seg_t = Some(extract_transient(state, rng_state, rng3_state)?);
        let mut applied = Vec::new();
        while let Some(p) = self.packets.pop_front() {
            self.seg_pk.push(p.id);
            applied.push(p);
        }
        Ok(applied)
    }

    pub fn push_input(&mut self, tick: u64, payload: Value) {
        self.seg_in
            .push(Value::Array(vec![Value::from(tick), payload]));
    }

    pub fn should_cut(&self, current_tick: u64, boss_or_mini_died: bool) -> bool {
        boss_or_mini_died
            || current_tick.saturating_sub(self.seg_from) >= SEG_TICKS
            || self.seg_in.len() >= MAX_SEG_INTENTS
    }

    /// Mirrors `NetClient.cut()`.
    pub fn cut(
        &mut self,
        state: &Value,
        current_tick: u64,
        rng2_state: u32,
    ) -> Result<Option<Segment>, String> {
        if current_tick == self.seg_from && self.seg_in.is_empty() && self.seg_pk.is_empty() {
            return Ok(None);
        }
        let h = econ_digest(state, rng2_state, None)?;
        let hp = econ_parts(state, rng2_state)?;
        let t = if current_tick > self.seg_from {
            self.seg_t.take()
        } else {
            self.seg_t = None;
            None
        };
        let hf = if self.seq % FULL_HASH_EVERY == 0 {
            Some(econ_hash(state, rng2_state)?)
        } else {
            None
        };
        let seg = Segment {
            seq: self.seq,
            from: self.seg_from,
            to: current_tick,
            pk: std::mem::take(&mut self.seg_pk),
            inputs: std::mem::take(&mut self.seg_in),
            h,
            hp,
            t,
            hf,
        };
        self.outbox.push_back(seg.clone());
        self.seq += 1;
        self.seg_from = current_tick;
        self.fresh = true;
        Ok(Some(seg))
    }

    /// Drains pending server grant packets for an oracle segment step.
    pub fn drain_packets(&mut self) -> Vec<PacketGrant> {
        self.packets.drain(..).collect()
    }

    /// Restores drained grant packets to the front of the queue if an oracle RPC fails before commit.
    pub fn restore_packets(&mut self, pkts: Vec<PacketGrant>) {
        for p in pkts.into_iter().rev() {
            self.packets.push_front(p);
        }
    }

    /// Enqueues a bit-exact segment produced by the sandboxed official Godot 4.6.2 `Sim.step()`
    /// oracle, advancing `seq`, `seg_from`, `fresh`, and `urgent` identically to `NetClient.cut()`.
    pub fn push_oracle_segment(&mut self, seg: Segment, boss_or_mini_died: bool) {
        let to_tick = seg.to;
        self.outbox.push_back(seg);
        self.seq = self.seq.saturating_add(1);
        self.seg_from = to_tick;
        self.seg_in.clear();
        self.seg_pk.clear();
        self.seg_t = None;
        self.fresh = true;
        if boss_or_mini_died {
            self.urgent = true;
        }
    }

    pub fn ready_to_pump(&self, now_ms: u64) -> bool {
        if (self.outbox.is_empty() && !self.lost) || now_ms < self.retry_at_ms {
            return false;
        }
        if !self.lost
            && !self.urgent
            && now_ms < self.wait_until_ms
            && self.outbox.len() < MAX_UNACKED.saturating_sub(3)
        {
            return false;
        }
        true
    }

    pub fn sync_batch(&self) -> Vec<Segment> {
        self.outbox.iter().take(MAX_SYNC_BATCH).cloned().collect()
    }

    /// Mirrors `NetClient._take_acks(body)`. Returns `Some(reason)` if server forced a resync.
    pub fn take_acks(
        &mut self,
        body: &SyncAckBody,
        current_tick: u64,
        now_ms: u64,
        now_unix_s: i64,
    ) -> Option<String> {
        let wait_ms = body.wait_ms.unwrap_or(0).clamp(0, 60_000) as u64;
        self.wait_until_ms = now_ms.saturating_add(wait_ms);
        if let Some(ref holds) = body.holds {
            self.take_holds(holds, now_unix_s);
        }
        if let Some(ref st) = body.standing {
            self.standing = Some(st.clone());
        }
        for ack in &body.acks {
            if self.outbox.front().is_some_and(|s| s.seq == ack.seq) {
                self.outbox.pop_front();
            }
            if !ack.seeds.is_empty() {
                self.take_seeds(&ack.seeds, current_tick);
            }
            if let Some(ref pkt) = ack.packet {
                self.packets.push_back(pkt.clone());
            }
        }
        if let Some(ref resync) = body.resync {
            let reason = body
                .rejected
                .as_ref()
                .map(|r| r.reason.clone())
                .filter(|r| !r.is_empty())
                .unwrap_or_else(|| "out_of_sync".to_string());
            let tick = crate::wire::json_as_u64(&resync.state["tick"]).unwrap_or(0);
            self.adopt(resync, tick, now_unix_s);
            return Some(reason);
        }
        self.backoff_ms = 0;
        self.retry_at_ms = 0;
        None
    }

    pub fn record_sync_failure(&mut self, now_ms: u64) {
        self.backoff_ms = (self.backoff_ms.saturating_mul(2)).clamp(500, 8000);
        self.retry_at_ms = now_ms.saturating_add(self.backoff_ms);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::SyncAckEntry;

    #[test]
    fn net_client_seed_stall_and_ack_lifecycle() {
        let mut nc = NetClientState::new([0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff]);
        assert_eq!(nc.next_rid(), "aabbccddeeff-1");
        assert_eq!(nc.next_rid(), "aabbccddeeff-2");

        // At tick 0 with no seed for window 0, client must stall.
        assert!(nc.should_stall(0));
        let mut seeds = BTreeMap::new();
        seeds.insert("0".to_string(), 1_000_003);
        nc.take_seeds(&seeds, 0);
        assert!(!nc.should_stall(0));
        assert_eq!(nc.seed_for_window(0), Some(1_000_003));
        // Missing window 1 seed stalls at tick 150.
        assert!(nc.should_stall(150));

        // Ack delivers window 1 seed + packet grant.
        let ack_body = SyncAckBody {
            acks: vec![SyncAckEntry {
                seq: 0,
                seeds: BTreeMap::from([("1".to_string(), 1_007_922)]),
                packet: Some(PacketGrant {
                    id: 70_001,
                    gids: vec!["bless:kindling".into()],
                }),
            }],
            wait_ms: Some(1500),
            holds: None,
            standing: None,
            resync: None,
            rejected: None,
        };
        assert!(nc.take_acks(&ack_body, 150, 10_000, 1_700_000_000).is_none());
        assert!(!nc.should_stall(150));
        assert_eq!(nc.packets.len(), 1);
        assert_eq!(nc.wait_until_ms, 11_500);
    }
}
