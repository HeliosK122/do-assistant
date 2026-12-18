//! Wire request/response types, URL allowlist validation, and grant ID parsing
//! for Dungekon Online's HTTPS JSON REST backend.

use crate::constants::{ACT_INTENTS, ALLOWED_LIVE_HOSTS};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use url::Url;

/// Parses a JSON number (integer or finite float, matching Godot `JSON.parse_string()` + `int()`)
/// into `i64`.
pub fn json_as_i64(v: &Value) -> Option<i64> {
    match v {
        Value::Number(n) => n
            .as_i64()
            .or_else(|| n.as_u64().and_then(|u| i64::try_from(u).ok()))
            .or_else(|| {
                n.as_f64()
                    .filter(|f| f.is_finite() && *f >= (i64::MIN as f64) && *f < 9223372036854775808.0)
                    .map(|f| f.trunc() as i64)
            }),
        _ => None,
    }
}

/// Parses a non-negative JSON number (integer or finite float) into `u64`.
pub fn json_as_u64(v: &Value) -> Option<u64> {
    match v {
        Value::Number(n) => n
            .as_u64()
            .or_else(|| n.as_i64().and_then(|i| u64::try_from(i).ok()))
            .or_else(|| {
                n.as_f64()
                    .filter(|f| f.is_finite() && *f >= 0.0 && *f < 18446744073709551616.0)
                    .map(|f| f.trunc() as u64)
            }),
        _ => None,
    }
}

/// Lenient serde deserializers matching Godot's JSON behavior where integer wire fields
/// may arrive serialized as JSON floats (e.g. `3.0` instead of `3`).
pub mod lenient_int {
    use serde::de::{self, Deserializer, MapAccess, Visitor};
    use std::collections::BTreeMap;
    use std::fmt;

    fn f64_to_i64<E: de::Error>(v: f64) -> Result<i64, E> {
        if !v.is_finite() || v < (i64::MIN as f64) || v >= 9223372036854775808.0 {
            return Err(E::custom(format!("float out of i64 range: {v}")));
        }
        Ok(v.trunc() as i64)
    }

    fn f64_to_u64<E: de::Error>(v: f64) -> Result<u64, E> {
        if !v.is_finite() || v < 0.0 || v >= 18446744073709551616.0 {
            return Err(E::custom(format!("float out of u64 range: {v}")));
        }
        Ok(v.trunc() as u64)
    }

    fn f64_to_u32<E: de::Error>(v: f64) -> Result<u32, E> {
        if !v.is_finite() || v < 0.0 || v > (u32::MAX as f64) {
            return Err(E::custom(format!("float out of u32 range: {v}")));
        }
        Ok(v.trunc() as u32)
    }

    struct I64Visitor;
    impl<'de> Visitor<'de> for I64Visitor {
        type Value = i64;
        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("an integer or finite float")
        }
        fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
            Ok(v)
        }
        fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
            i64::try_from(v).map_err(|_| E::custom(format!("u64 out of i64 range: {v}")))
        }
        fn visit_f64<E: de::Error>(self, v: f64) -> Result<Self::Value, E> {
            f64_to_i64(v)
        }
    }

    struct OptI64Visitor;
    impl<'de> Visitor<'de> for OptI64Visitor {
        type Value = Option<i64>;
        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("null, an integer, or a finite float")
        }
        fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_some<D: Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
            d.deserialize_any(I64Visitor).map(Some)
        }
        fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
            Ok(Some(v))
        }
        fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
            I64Visitor.visit_u64(v).map(Some)
        }
        fn visit_f64<E: de::Error>(self, v: f64) -> Result<Self::Value, E> {
            f64_to_i64(v).map(Some)
        }
    }

    struct U64Visitor;
    impl<'de> Visitor<'de> for U64Visitor {
        type Value = u64;
        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("a non-negative integer or finite float")
        }
        fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
            Ok(v)
        }
        fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
            u64::try_from(v).map_err(|_| E::custom(format!("negative value for u64: {v}")))
        }
        fn visit_f64<E: de::Error>(self, v: f64) -> Result<Self::Value, E> {
            f64_to_u64(v)
        }
    }

    struct U32Visitor;
    impl<'de> Visitor<'de> for U32Visitor {
        type Value = u32;
        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("a u32 integer or finite float")
        }
        fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
            u32::try_from(v).map_err(|_| E::custom(format!("u64 out of u32 range: {v}")))
        }
        fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
            u32::try_from(v).map_err(|_| E::custom(format!("i64 out of u32 range: {v}")))
        }
        fn visit_f64<E: de::Error>(self, v: f64) -> Result<Self::Value, E> {
            f64_to_u32(v)
        }
    }

    struct BoolVisitor;
    impl<'de> Visitor<'de> for BoolVisitor {
        type Value = bool;
        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("a boolean or numeric flag")
        }
        fn visit_bool<E: de::Error>(self, v: bool) -> Result<Self::Value, E> {
            Ok(v)
        }
        fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
            Ok(v != 0)
        }
        fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
            Ok(v != 0)
        }
        fn visit_f64<E: de::Error>(self, v: f64) -> Result<Self::Value, E> {
            if !v.is_finite() {
                return Err(E::custom(format!("non-finite float for bool: {v}")));
            }
            Ok(v != 0.0)
        }
    }

    struct LenientU32(u32);
    impl<'de> serde::Deserialize<'de> for LenientU32 {
        fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            d.deserialize_any(U32Visitor).map(Self)
        }
    }

    struct LenientI64(i64);
    impl<'de> serde::Deserialize<'de> for LenientI64 {
        fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            d.deserialize_any(I64Visitor).map(Self)
        }
    }

    pub fn de_i64<'de, D: Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
        d.deserialize_any(I64Visitor)
    }

    pub fn de_opt_i64<'de, D: Deserializer<'de>>(d: D) -> Result<Option<i64>, D::Error> {
        d.deserialize_option(OptI64Visitor)
    }

    pub fn de_u64<'de, D: Deserializer<'de>>(d: D) -> Result<u64, D::Error> {
        d.deserialize_any(U64Visitor)
    }

    pub fn de_bool<'de, D: Deserializer<'de>>(d: D) -> Result<bool, D::Error> {
        d.deserialize_any(BoolVisitor)
    }

    pub fn de_map_u32<'de, D: Deserializer<'de>>(d: D) -> Result<BTreeMap<String, u32>, D::Error> {
        struct MapVisitor;
        impl<'de> Visitor<'de> for MapVisitor {
            type Value = BTreeMap<String, u32>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a map of string to u32 or finite float")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Self::Value, A::Error> {
                let mut out = BTreeMap::new();
                while let Some((k, v)) = access.next_entry::<String, LenientU32>()? {
                    out.insert(k, v.0);
                }
                Ok(out)
            }
        }
        d.deserialize_map(MapVisitor)
    }

    pub fn de_map_i64<'de, D: Deserializer<'de>>(d: D) -> Result<BTreeMap<String, i64>, D::Error> {
        struct MapVisitor;
        impl<'de> Visitor<'de> for MapVisitor {
            type Value = BTreeMap<String, i64>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a map of string to i64 or finite float")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Self::Value, A::Error> {
                let mut out = BTreeMap::new();
                while let Some((k, v)) = access.next_entry::<String, LenientI64>()? {
                    out.insert(k, v.0);
                }
                Ok(out)
            }
        }
        d.deserialize_map(MapVisitor)
    }

    pub fn de_opt_map_i64<'de, D: Deserializer<'de>>(
        d: D,
    ) -> Result<Option<BTreeMap<String, i64>>, D::Error> {
        struct OptMapVisitor;
        impl<'de> Visitor<'de> for OptMapVisitor {
            type Value = Option<BTreeMap<String, i64>>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("null or a map of string to i64 or finite float")
            }
            fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(None)
            }
            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(None)
            }
            fn visit_some<D2: Deserializer<'de>>(self, d: D2) -> Result<Self::Value, D2::Error> {
                de_map_i64(d).map(Some)
            }
            fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Self::Value, A::Error> {
                let mut out = BTreeMap::new();
                while let Some((k, v)) = access.next_entry::<String, LenientI64>()? {
                    out.insert(k, v.0);
                }
                Ok(Some(out))
            }
        }
        d.deserialize_option(OptMapVisitor)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthSessionRequest {
    pub build: String,
    pub ck: String,
    pub ticket: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct AuthSessionResponse {
    #[serde(default)]
    pub token: String,
    #[serde(default)]
    pub steam_id: String,
    #[serde(default)]
    pub chars: Vec<Value>,
    #[serde(default = "default_true", deserialize_with = "lenient_int::de_bool")]
    pub market: bool,
    #[serde(default = "default_true", deserialize_with = "lenient_int::de_bool")]
    pub trade: bool,
    #[serde(default, deserialize_with = "lenient_int::de_bool")]
    pub dev: bool,
    #[serde(default, deserialize_with = "lenient_int::de_i64")]
    pub terms: i64,
    #[serde(default, deserialize_with = "lenient_int::de_i64")]
    pub terms_ver: i64,
    #[serde(default)]
    pub shop: Value,
    #[serde(default)]
    pub pt: Value,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TermsAcceptRequest {
    pub v: i64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TermsAcceptResponse {
    #[serde(default, deserialize_with = "lenient_int::de_i64")]
    pub terms: i64,
    #[serde(default, deserialize_with = "lenient_int::de_i64")]
    pub terms_ver: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CharCreateRequest {
    pub slot: i64,
    pub cls: String,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CharSelectRequest {
    pub slot: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StandingWire {
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient_int::de_opt_i64")]
    pub rank: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient_int::de_opt_i64")]
    pub trade: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient_int::de_opt_i64")]
    pub strikes: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient_int::de_opt_i64")]
    pub next_ban: Option<i64>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SelectResponse {
    #[serde(default, deserialize_with = "lenient_int::de_i64")]
    pub slot: i64,
    pub state: Value,
    /// Exact verbatim JSON string of `"state"` off the wire, preserving Godot Dictionary
    /// insertion order (critical for `econ_digest()` folding `hero.equip` in insertion order).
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
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Segment {
    pub seq: u64,
    pub from: u64,
    pub to: u64,
    pub pk: Vec<i64>,
    #[serde(rename = "in")]
    pub inputs: Vec<Value>,
    pub h: String,
    pub hp: BTreeMap<String, u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub t: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hf: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncRequest {
    pub segments: Vec<Segment>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PacketGrant {
    #[serde(deserialize_with = "lenient_int::de_i64")]
    pub id: i64,
    #[serde(default)]
    pub gids: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SyncAckEntry {
    #[serde(deserialize_with = "lenient_int::de_u64")]
    pub seq: u64,
    #[serde(default, deserialize_with = "lenient_int::de_map_u32")]
    pub seeds: BTreeMap<String, u32>,
    #[serde(default)]
    pub packet: Option<PacketGrant>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RejectedInfo {
    #[serde(default)]
    pub reason: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SyncAckBody {
    #[serde(default)]
    pub acks: Vec<SyncAckEntry>,
    #[serde(default, deserialize_with = "lenient_int::de_opt_i64")]
    pub wait_ms: Option<i64>,
    #[serde(default, deserialize_with = "lenient_int::de_opt_map_i64")]
    pub holds: Option<BTreeMap<String, i64>>,
    #[serde(default)]
    pub standing: Option<StandingWire>,
    #[serde(default)]
    pub resync: Option<SelectResponse>,
    #[serde(default)]
    pub rejected: Option<RejectedInfo>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ActRequest {
    pub segments: Vec<Segment>,
    pub tick: u64,
    pub intent: Value,
    pub rid: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ActResponse {
    #[serde(flatten)]
    pub ack: SyncAckBody,
    #[serde(default, deserialize_with = "lenient_int::de_i64")]
    pub roll: i64,
    #[serde(default)]
    pub h: String,
    #[serde(default)]
    pub error: String,
}

/// Parsed server grant string from `packet.gids`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GrantKind {
    Mail(String),
    Stars(i64),
    Gold(i64),
    Unlock(String),
    Mats { id: String, count: i64 },
    PetStone(i64),
    Minion(String),
    Bless(String),
    Kon(String),
    Pouch(String),
    Sigil(String),
    Item(String),
    Aby(String),
    Unknown(String),
}

pub fn parse_grant_id(gid: &str) -> GrantKind {
    let parts: Vec<&str> = gid.split(':').collect();
    match parts.as_slice() {
        ["mail", prefix, rest] => GrantKind::Mail(format!("{prefix}:{rest}")),
        ["stars", n] if n.parse::<i64>().is_ok() => GrantKind::Stars(n.parse().unwrap_or(0)),
        ["gold", n] if n.parse::<i64>().is_ok() => GrantKind::Gold(n.parse().unwrap_or(0)),
        ["mats", id, n] if n.parse::<i64>().is_ok() => GrantKind::Mats {
            id: (*id).to_string(),
            count: n.parse().unwrap_or(0),
        },
        ["petstone", n] if n.parse::<i64>().is_ok() => GrantKind::PetStone(n.parse().unwrap_or(1)),
        ["minion", id] => GrantKind::Minion((*id).to_string()),
        ["bless", id] => GrantKind::Bless((*id).to_string()),
        ["kon", id] => GrantKind::Kon((*id).to_string()),
        ["pouch", id] => GrantKind::Pouch((*id).to_string()),
        ["sigil", id] => GrantKind::Sigil((*id).to_string()),
        _ if gid.starts_with("unlock:") => GrantKind::Unlock(gid["unlock:".len()..].to_string()),
        _ if gid.starts_with("item:") => GrantKind::Item(gid.to_string()),
        _ if gid.starts_with("aby:") => GrantKind::Aby(gid.to_string()),
        _ => GrantKind::Unknown(gid.to_string()),
    }
}

pub fn is_act_intent(action: &str) -> bool {
    ACT_INTENTS.contains(&action)
}

pub fn validate_server_url(raw: &str, allow_loopback: bool) -> Result<Url, String> {
    let url = Url::parse(raw.trim()).map_err(|e| format!("invalid_server_url: {e}"))?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err("server_url_must_not_contain_credentials".into());
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err("server_url_must_not_contain_query_or_fragment".into());
    }
    let host = url
        .host_str()
        .ok_or_else(|| "server_url_missing_host".to_string())?;
    let is_loopback = matches!(host, "127.0.0.1" | "localhost" | "::1" | "[::1]");
    if is_loopback {
        if !allow_loopback {
            return Err("loopback_server_disallowed_in_live_mode".into());
        }
        if !matches!(url.scheme(), "http" | "https") {
            return Err(format!("unsupported_scheme: {}", url.scheme()));
        }
        return Ok(url);
    }
    if url.scheme() != "https" {
        return Err(format!("live_server_requires_https: {}", url.scheme()));
    }
    if !ALLOWED_LIVE_HOSTS
        .iter()
        .any(|allowed| allowed.eq_ignore_ascii_case(host))
    {
        return Err(format!("disallowed_server_host: {host}"));
    }
    Ok(url)
}

pub fn format_backend_error(status: u16, body_text: &str) -> String {
    if let Ok(v) = serde_json::from_str::<Value>(body_text) {
        let err = v
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("unknown_error");
        if err == "queue" {
            let pos = v.get("pos").and_then(json_as_i64).unwrap_or(1);
            let eta = v.get("eta_s").and_then(json_as_i64).unwrap_or(0);
            return format!("dko_http_{status}_queue(pos={pos},eta={eta}s)");
        }
        if err == "banned" {
            let perm = v.get("permanent").and_then(Value::as_bool).unwrap_or(false);
            let rem = v.get("remaining").and_then(json_as_i64).unwrap_or(0);
            let case_id = v.get("case").and_then(Value::as_str).unwrap_or("-");
            return format!("dko_http_{status}_banned(perm={perm},rem={rem}s,case={case_id})");
        }
        return format!("dko_http_{status}: {err}");
    }
    let snippet: String = body_text.chars().take(160).collect();
    format!("dko_http_{status}: {snippet}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::constants::{DEFAULT_SERVER_URL, PLAYTEST_SERVER_URL};

    #[test]
    fn server_url_allowlist_works() {
        assert!(validate_server_url(DEFAULT_SERVER_URL, false).is_ok());
        assert!(validate_server_url(PLAYTEST_SERVER_URL, false).is_ok());
        assert!(validate_server_url("http://dungekon-steam-server-production.up.railway.app", false).is_err());
        assert!(validate_server_url("https://example.com", false).is_err());
        assert!(validate_server_url("http://127.0.0.1:9999", false).is_err());
        assert!(validate_server_url("http://127.0.0.1:9999", true).is_ok());
    }

    #[test]
    fn parse_grant_id_covers_all_known_prefixes() {
        assert_eq!(parse_grant_id("bless:kindling"), GrantKind::Bless("kindling".into()));
        assert_eq!(parse_grant_id("stars:50"), GrantKind::Stars(50));
        assert_eq!(parse_grant_id("unlock:market"), GrantKind::Unlock("market".into()));
        assert_eq!(
            parse_grant_id("mats:dawnflame:3"),
            GrantKind::Mats {
                id: "dawnflame".into(),
                count: 3
            }
        );
        assert_eq!(parse_grant_id("mail:kon:helm1"), GrantKind::Mail("kon:helm1".into()));
    }

    #[test]
    fn wire_responses_accept_godot_style_float_numbers() {
        let auth: AuthSessionResponse = serde_json::from_str(
            r#"{"token":"tok","steam_id":"7656","chars":[{"slot":0.0,"cls":"knight","lvl":42.0}],"market":1.0,"trade":true,"dev":0.0,"terms":3.0,"terms_ver":3.0}"#,
        )
        .expect("auth float decode");
        assert_eq!(auth.terms, 3);
        assert_eq!(auth.terms_ver, 3);
        assert!(auth.market);
        assert!(auth.trade);
        assert!(!auth.dev);

        let sel: SelectResponse = serde_json::from_str(
            r#"{"slot":1.0,"state":{"tick":150.0},"now":1700000000.0,"seq":12.0,"seeds":{"1":3123456789.0},"holds":{"market":60.0},"standing":{"rank":2.0,"trade":0.0,"strikes":0.0,"next_ban":null}}"#,
        )
        .expect("select float decode");
        assert_eq!(sel.slot, 1);
        assert_eq!(sel.now, 1_700_000_000);
        assert_eq!(sel.seq, 12);
        assert_eq!(sel.seeds.get("1"), Some(&3_123_456_789));
        assert_eq!(sel.holds.get("market"), Some(&60));
        assert_eq!(sel.standing.as_ref().and_then(|s| s.rank), Some(2));
        assert_eq!(sel.standing.as_ref().and_then(|s| s.next_ban), None);

        let ack: SyncAckBody = serde_json::from_str(
            r#"{"acks":[{"seq":13.0,"seeds":{"2":42.0},"packet":{"id":7.0,"gids":["stars:5"]}}],"wait_ms":250.0,"holds":{"th":10.0}}"#,
        )
        .expect("sync ack float decode");
        assert_eq!(ack.acks[0].seq, 13);
        assert_eq!(ack.acks[0].seeds.get("2"), Some(&42));
        assert_eq!(ack.acks[0].packet.as_ref().map(|p| p.id), Some(7));
        assert_eq!(ack.wait_ms, Some(250));
        assert_eq!(ack.holds.as_ref().and_then(|h| h.get("th")), Some(&10));

        let act: ActResponse = serde_json::from_str(r#"{"acks":[],"roll":99.0,"h":"abc","error":""}"#)
            .expect("act float decode");
        assert_eq!(act.roll, 99);

        assert_eq!(
            format_backend_error(503, r#"{"error":"queue","pos":12.0,"eta_s":45.0}"#),
            "dko_http_503_queue(pos=12,eta=45s)"
        );
    }
}
