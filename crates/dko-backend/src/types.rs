//! Wire response types and write-outcome enums for `dko-backend`.

use dko_protocol::wire::{lenient_int, ActResponse, SelectResponse, StandingWire, SyncAckBody};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// Classification of `POST /op` operations for fail-closed policy enforcement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpCategory {
    /// Read-only shop metadata inspection (`shop_view`, `shop_check`).
    ReadOnly,
    /// In-game character / mail / Steam sync reconciliation (`steam_sync`, `mail_claim`).
    GameplayWrite,
    /// Steam Inventory export mutations (`auction_upload`, `auction_withdraw`).
    SteamExportWrite,
    /// In-game Trading House mutations (`th_list`, `th_bid`, `th_cancel`, `th_buy`, `th_collect`).
    TradeHouseWrite,
    /// Strictly prohibited real-money IAP or developer operations (`shop_buy`, `shop_txn`, `shop_done`, `dev`).
    Forbidden,
    /// Unknown op name (rejected fail-closed).
    Unknown,
}

pub fn classify_op(op_name: &str) -> OpCategory {
    match op_name {
        "shop_view" | "shop_check" => OpCategory::ReadOnly,
        "steam_sync" | "mail_claim" => OpCategory::GameplayWrite,
        "auction_upload" | "auction_withdraw" => OpCategory::SteamExportWrite,
        "th_list" | "th_bid" | "th_cancel" | "th_buy" | "th_collect" => OpCategory::TradeHouseWrite,
        "shop_buy" | "shop_txn" | "shop_done" | "dev" => OpCategory::Forbidden,
        _ => OpCategory::Unknown,
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct CharListResponse {
    #[serde(default)]
    pub chars: Vec<Value>,
}

/// Authoritative `POST /op` body when the server returns an adopted character state.
#[derive(Debug, Clone, Deserialize)]
pub struct OpResponse {
    #[serde(default, deserialize_with = "lenient_int::de_i64")]
    pub slot: i64,
    pub state: Value,
    #[serde(skip)]
    pub raw_state_json: Option<String>,
    #[serde(default, deserialize_with = "lenient_int::de_i64")]
    pub now: i64,
    #[serde(default, deserialize_with = "lenient_int::de_u64")]
    pub seq: u64,
    #[serde(default, deserialize_with = "lenient_int::de_map_u32")]
    pub seeds: BTreeMap<String, u32>,
    #[serde(default, deserialize_with = "lenient_int::de_map_i64")]
    pub holds: BTreeMap<String, i64>,
    #[serde(default)]
    pub standing: Option<StandingWire>,
    #[serde(default)]
    pub shop: Option<Value>,
    #[serde(default, deserialize_with = "lenient_int::de_opt_i64")]
    pub order: Option<i64>,
    #[serde(default)]
    pub error: String,
}

impl OpResponse {
    pub fn into_select_response(&self) -> SelectResponse {
        SelectResponse {
            slot: self.slot,
            state: self.state.clone(),
            raw_state_json: self.raw_state_json.clone(),
            now: self.now,
            seq: self.seq,
            seeds: self.seeds.clone(),
            holds: self.holds.clone(),
            standing: self.standing.clone(),
        }
    }
}

/// Outcome of `POST /act` (server-rolled currency spend / upgrade / forge / pet pull).
#[derive(Debug, Clone)]
pub enum ActOutcome {
    /// Server returned HTTP 200 with no resync and empty error; caller must apply `roll` and verify `h`.
    Applied { response: ActResponse },
    /// Server rejected segment/state hash and returned an authoritative `resync` payload.
    Resync {
        reason: String,
        resync: Box<SelectResponse>,
        ack: SyncAckBody,
    },
    /// Server explicitly rejected the action with a definite 4xx/200 business error (`no_gold`, `busy`, etc.).
    Rejected {
        status: u16,
        code: String,
        detail: String,
        ack: Option<SyncAckBody>,
    },
    /// Post-send transport failure (timeout, disconnect, EOF, malformed body, or 5xx).
    /// `dko-backend` NEVER silently retries on `BlockedUnknown`; caller MUST reconcile via `/resync`.
    BlockedUnknown { rid: String, reason: String },
}

impl ActOutcome {
    pub fn is_blocked_unknown(&self) -> bool {
        matches!(self, Self::BlockedUnknown { .. })
    }
}

/// Outcome of `POST /op` (authoritative server ops: Steam export, Trading House, mail claim, steam_sync).
#[derive(Debug, Clone)]
pub enum OpOutcome {
    /// Server returned HTTP 200 with a new authoritative character `state` to adopt.
    Adopted { response: Box<OpResponse> },
    /// Read-only `shop_view`/`shop_check` response without character state replacement.
    ShopOnly { shop: Value, order: i64 },
    /// Server returned a `resync` payload instead of applying the op.
    Resync {
        reason: String,
        resync: Box<SelectResponse>,
    },
    /// Server explicitly rejected the op with a definite error (`busy`, `no_item`, `auction_full`, etc.).
    Rejected {
        status: u16,
        code: String,
        detail: String,
    },
    /// Post-send transport failure (timeout, disconnect, EOF, malformed body, ambiguous empty 200, or 5xx).
    /// `dko-backend` NEVER silently retries on `BlockedUnknown`; caller MUST reconcile via `/resync`
    /// or halt export before taking any further write action.
    BlockedUnknown {
        op: String,
        rid: String,
        reason: String,
    },
}

impl OpOutcome {
    pub fn is_blocked_unknown(&self) -> bool {
        matches!(self, Self::BlockedUnknown { .. })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradeResponse {
    #[serde(default)]
    pub rows: Vec<Value>,
    #[serde(default, deserialize_with = "lenient_int::de_i64")]
    pub total: i64,
    #[serde(default, deserialize_with = "lenient_int::de_i64")]
    pub page: i64,
    #[serde(default, deserialize_with = "lenient_int::de_i64")]
    pub pages: i64,
    #[serde(default)]
    pub mine: Vec<Value>,
    #[serde(default)]
    pub bids: Vec<Value>,
    #[serde(default)]
    pub held: Option<Value>,
    #[serde(default, rename = "box")]
    pub box_data: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradePriceResponse {
    #[serde(default)]
    pub points: Vec<Value>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RowsResponse {
    #[serde(default)]
    pub rows: Vec<Value>,
}
