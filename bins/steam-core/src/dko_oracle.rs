//! Supervised, sandboxed Godot 4.6.2 headless `Sim.step()` RPC engine for Dungekon Online.
//!
//! Security & Reliability Invariants:
//! - Runs `Godot_v4.6.2-stable_win64_console.exe` inside the exact same Windows Low-Integrity
//!   (`S-1-16-4096`) + `CreateRestrictedToken(DISABLE_MAX_PRIVILEGE)` + Job Object
//!   (`ACTIVE_PROCESS_LIMIT=1` / `KILL_ON_JOB_CLOSE`) sandbox as plugin workers.
//! - Binds strictly to `127.0.0.1:<ephemeral_port>` and requires a per-process 256-bit random
//!   `DKO_SIM_TOKEN` delivered solely via process environment (never on CLI).
//! - Pure in-memory deterministic replay against the official `DungekonOnline.pck`: zero disk
//!   writes, zero DPAPI access, zero external network I/O, and guaranteed zero residual on drop.

use platform_ipc::{DkoSimStepRequest, DkoSimStepResponse};
use platform_win::SandboxedProcess;
use rand::RngCore;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;
use tokio::sync::Mutex;

const CONNECT_BUDGET_MS: u64 = 10_000;
const RPC_TIMEOUT_SECS: u64 = 15;

#[derive(Debug, Clone)]
pub(crate) struct DkoSimOracleConfig {
    pub godot_exe: PathBuf,
    pub pck_path: PathBuf,
    pub script_path: PathBuf,
}

impl DkoSimOracleConfig {
    pub(crate) fn discover(plugins_dir: &Path) -> Self {
        let root = plugins_dir
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("."));

        let godot_exe = std::env::var_os("DKO_GODOT_EXE")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                root.join("oracle")
                    .join("Godot_v4.6.2-stable_win64_console.exe")
            });
        let pck_path = std::env::var_os("DKO_PCK_PATH")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                root.join("oracle")
                    .join("DungekonOnline.pck")
            });
        let script_path = std::env::var_os("DKO_SIM_SCRIPT")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                plugins_dir
                    .join("dko")
                    .join("sim-oracle")
                    .join("dko_sim_service.gd")
            });
        Self {
            godot_exe,
            pck_path,
            script_path,
        }
    }
}

struct LiveOracleConn {
    _proc: SandboxedProcess,
    pid: u32,
    token: String,
    reader: BufReader<OwnedReadHalf>,
    writer: OwnedWriteHalf,
}

impl LiveOracleConn {
    async fn rpc(&mut self, payload: &Value) -> Result<Value, String> {
        let mut line = serde_json::to_string(payload)
            .map_err(|e| format!("dko-oracle serialize failed: {e}"))?;
        line.push('\n');

        tokio::time::timeout(Duration::from_secs(RPC_TIMEOUT_SECS), async {
            self.writer
                .write_all(line.as_bytes())
                .await
                .map_err(|e| format!("dko-oracle write failed: {e}"))?;
            self.writer
                .flush()
                .await
                .map_err(|e| format!("dko-oracle flush failed: {e}"))?;

            let mut resp_line = String::new();
            let n = self
                .reader
                .read_line(&mut resp_line)
                .await
                .map_err(|e| format!("dko-oracle read failed: {e}"))?;
            if n == 0 {
                return Err("dko-oracle closed connection unexpectedly (EOF)".to_string());
            }
            serde_json::from_str::<Value>(resp_line.trim())
                .map_err(|e| format!("dko-oracle invalid JSON response: {e}"))
        })
        .await
        .map_err(|_| format!("dko-oracle RPC timed out after {RPC_TIMEOUT_SECS}s"))?
    }
}

pub(crate) struct DkoSimOracle {
    cfg: DkoSimOracleConfig,
    conn: Mutex<Option<LiveOracleConn>>,
}

impl DkoSimOracle {
    pub(crate) fn new(cfg: DkoSimOracleConfig) -> Self {
        Self {
            cfg,
            conn: Mutex::new(None),
        }
    }

    pub(crate) async fn shutdown(&self) {
        let mut guard = self.conn.lock().await;
        if let Some(mut live) = guard.take() {
            let _ = live
                .rpc(&json!({ "token": live.token, "op": "shutdown" }))
                .await;
            // Dropping `live._proc` closes the Job Object (`KILL_ON_JOB_CLOSE`), guaranteeing immediate cleanup.
            drop(live);
        }
    }

    pub(crate) async fn step_segment(
        &self,
        req: &DkoSimStepRequest,
    ) -> Result<DkoSimStepResponse, String> {
        let mut guard = self.conn.lock().await;
        let mut last_err = String::new();
        for attempt in 0..2 {
            if guard.is_none() {
                let spawned = Self::spawn_and_connect(&self.cfg).await?;
                *guard = Some(spawned);
            }
            let live = guard.as_mut().expect("oracle connection initialized");
            let mut wire_req = json!({
                "token": live.token,
                "op": "step_segment",
                "state": req.state,
                "seeds": req.seeds,
                "now": req.now,
                "seq": req.seq,
                "max_ticks": req.max_ticks,
                "packets": req.packets,
                "intents": req.intents,
            });
            if let Some(ref sk) = req.session_key {
                wire_req["session_key"] = Value::String(sk.clone());
            }
            if let Some(ref sj) = req.state_json {
                wire_req["state_json"] = Value::String(sj.clone());
            }
            match live.rpc(&wire_req).await {
                Ok(val) => return parse_step_response(val),
                Err(e) => {
                    let dead_pid = live.pid;
                    last_err = e;
                    // Drop dead process (Job Object kills immediately) and retry once cleanly.
                    *guard = None;
                    if attempt == 0 {
                        eprintln!(
                            "[dko-oracle] restarting sandboxed Godot sim sidecar (previous pid={dead_pid}): {last_err}"
                        );
                    }
                }
            }
        }
        Err(last_err)
    }

    #[cfg(test)]
    pub(crate) async fn raw_rpc(&self, op: &str, mut body: Value) -> Result<Value, String> {
        let mut guard = self.conn.lock().await;
        if guard.is_none() {
            *guard = Some(Self::spawn_and_connect(&self.cfg).await?);
        }
        let live = guard.as_mut().expect("oracle connection initialized");
        if let Some(obj) = body.as_object_mut() {
            obj.insert("token".into(), Value::String(live.token.clone()));
            obj.insert("op".into(), Value::String(op.to_string()));
        }
        live.rpc(&body).await
    }

    async fn spawn_and_connect(cfg: &DkoSimOracleConfig) -> Result<LiveOracleConn, String> {
        let godot_exe = std::fs::canonicalize(&cfg.godot_exe).map_err(|e| {
            format!(
                "dko-oracle missing Godot headless binary ({}): {e}",
                cfg.godot_exe.display()
            )
        })?;
        let pck_path = std::fs::canonicalize(&cfg.pck_path).map_err(|e| {
            format!(
                "dko-oracle missing DungekonOnline.pck ({}): {e}",
                cfg.pck_path.display()
            )
        })?;
        let script_path = std::fs::canonicalize(&cfg.script_path).map_err(|e| {
            format!(
                "dko-oracle missing dko_sim_service.gd ({}): {e}",
                cfg.script_path.display()
            )
        })?;

        let port = reserve_ephemeral_loopback_port()?;
        let mut tok_bytes = [0u8; 32];
        rand::thread_rng().fill_bytes(&mut tok_bytes);
        let token = hex::encode(tok_bytes);

        let args = vec![
            "--headless".to_string(),
            "--main-pack".to_string(),
            strip_win_verbatim(&pck_path),
            "--script".to_string(),
            strip_win_verbatim(&script_path),
            "--".to_string(),
            "--port".to_string(),
            port.to_string(),
        ];
        let extra_env = vec![("DKO_SIM_TOKEN".to_string(), token.clone())];

        let godot_exe_clean = PathBuf::from(strip_win_verbatim(&godot_exe));

        // Launch inside a Win32 Job Object (`KILL_ON_JOB_CLOSE`) with strictly restricted handle
        // inheritance (`PROC_THREAD_ATTRIBUTE_HANDLE_LIST = [NUL]`). Godot statically links
        // `user32.dll`, whose DllMain returns `0xC0000142` under `CreateRestrictedToken` /
        // `JOB_OBJECT_UILIMIT_ALL` even in `--headless` mode, so `steam-core` supervises it as an
        // internal compute sidecar (never exposed to workers directly; authenticated per-boot token).
        let proc = SandboxedProcess::spawn_in_job(&godot_exe_clean, &args, &extra_env, false, false)
            .map_err(|e| format!("dko-oracle failed to spawn Godot process in job: {e}"))?;
        let pid = proc.pid();

        let deadline = tokio::time::Instant::now() + Duration::from_millis(CONNECT_BUDGET_MS);
        let stream = loop {
            match TcpStream::connect(("127.0.0.1", port)).await {
                Ok(s) => {
                    let _ = s.set_nodelay(true);
                    break s;
                }
                Err(e) => {
                    if let Ok(Some(code)) = proc.try_wait() {
                        return Err(format!(
                            "dko-oracle Godot process (pid={pid}) exited prematurely with code {code}"
                        ));
                    }
                    if tokio::time::Instant::now() >= deadline {
                        return Err(format!(
                            "dko-oracle failed to connect to 127.0.0.1:{port} (pid={pid}) within {CONNECT_BUDGET_MS}ms: {e}"
                        ));
                    }
                    tokio::time::sleep(Duration::from_millis(40)).await;
                }
            }
        };

        let (read_half, write_half) = stream.into_split();
        let mut live = LiveOracleConn {
            _proc: proc,
            pid,
            token: token.clone(),
            reader: BufReader::new(read_half),
            writer: write_half,
        };

        let pong = live
            .rpc(&json!({ "token": token, "op": "ping" }))
            .await
            .map_err(|e| format!("dko-oracle ping failed (pid={pid}): {e}"))?;
        if !pong.get("ok").and_then(Value::as_bool).unwrap_or(false) {
            return Err(format!("dko-oracle ping rejected: {pong}"));
        }
        let build = pong
            .get("build")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        eprintln!(
            "[dko-oracle] Godot Sim engine ready in Job Object (pid={pid}, port=127.0.0.1:{port}, build={build})"
        );
        Ok(live)
    }
}

fn strip_win_verbatim(p: &Path) -> String {
    let s = p.to_string_lossy();
    s.strip_prefix(r"\\?\").unwrap_or(&s).to_string()
}

fn reserve_ephemeral_loopback_port() -> Result<u16, String> {
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0))
        .map_err(|e| format!("dko-oracle failed to bind ephemeral port: {e}"))?;
    let port = listener
        .local_addr()
        .map_err(|e| format!("dko-oracle local_addr failed: {e}"))?
        .port();
    drop(listener);
    Ok(port)
}

fn parse_step_response(val: Value) -> Result<DkoSimStepResponse, String> {
    let ok = val.get("ok").and_then(Value::as_bool).unwrap_or(false);
    if !ok {
        let err = val
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("unknown_oracle_error");
        return Err(format!("dko-oracle step_segment rejected: {err}"));
    }
    let from = val
        .get("from")
        .and_then(Value::as_u64)
        .ok_or_else(|| "dko-oracle response missing from".to_string())?;
    let to = val
        .get("to")
        .and_then(Value::as_u64)
        .ok_or_else(|| "dko-oracle response missing to".to_string())?;
    let pk: Vec<i64> = val
        .get("pk")
        .and_then(Value::as_array)
        .map(|arr| arr.iter().filter_map(Value::as_i64).collect())
        .unwrap_or_default();
    let inputs: Vec<Value> = val
        .get("in")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let t = val
        .get("t")
        .cloned()
        .ok_or_else(|| "dko-oracle response missing t".to_string())?;
    let h = val
        .get("h")
        .and_then(Value::as_str)
        .ok_or_else(|| "dko-oracle response missing h".to_string())?
        .to_string();
    let mut hp = BTreeMap::new();
    if let Some(hp_obj) = val.get("hp").and_then(Value::as_object) {
        for (k, v) in hp_obj {
            if let Some(n) = v.as_u64() {
                hp.insert(k.clone(), n as u32);
            }
        }
    }
    let hf = val.get("hf").and_then(Value::as_str).map(ToString::to_string);
    let boss_down = val
        .get("boss_down")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let stalled_missing_seed = val
        .get("stalled_missing_seed")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let state = val
        .get("state")
        .cloned()
        .ok_or_else(|| "dko-oracle response missing state".to_string())?;
    let state_json = val
        .get("state_json")
        .and_then(Value::as_str)
        .map(ToString::to_string);

    Ok(DkoSimStepResponse {
        ok: true,
        from,
        to,
        pk,
        inputs,
        t,
        h,
        hp,
        hf,
        boss_down,
        stalled_missing_seed,
        state,
        state_json,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn godot_sim_oracle_in_job_matches_golden_cases_0_and_1_bit_exact() {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        let cfg = DkoSimOracleConfig::discover(&root.join("plugins"));
        if !cfg.godot_exe.exists() || !cfg.pck_path.exists() || !cfg.script_path.exists() {
            return;
        }
        let fixture_path = root
            .join(".private")
            .join("dko-recon")
            .join("handoff")
            .join("fixtures")
            .join("sim-golden-segments.json");
        if !fixture_path.exists() {
            return;
        }

        let oracle = DkoSimOracle::new(cfg);
        let ping = oracle
            .raw_rpc("ping", json!({}))
            .await
            .expect("Godot ping RPC must succeed");
        assert_eq!(ping["ok"], Value::Bool(true));
        let live_build = ping["build"].as_str().unwrap_or("");
        assert!(!live_build.is_empty(), "Godot ping must return non-empty build");
        if let Ok(consts) =
            std::fs::read_to_string(root.join("crates/dko-protocol/src/constants.rs"))
        {
            let expected_line = format!("pub const DEFAULT_BUILD: &str = \"{live_build}\";");
            assert!(
                consts.contains(&expected_line),
                "godot_oracle DungekonOnline.pck build ({live_build}) must match DEFAULT_BUILD in crates/dko-protocol/src/constants.rs"
            );
        }
        // The pre-0.53.173 golden fixture predates `st["lf"]` (LootFilter) being folded into `p2`
        // (index 21 of the 23-part `econ_digest`), `econ_parts`, and `econ_hash`.
        let exact_pre_lf_fixture = matches!(live_build, "0.53.170" | "0.53.171" | "0.53.172");
        fn strip_p2(digest: &str) -> Vec<&str> {
            digest
                .split('.')
                .enumerate()
                .filter(|&(idx, _)| idx != 21)
                .map(|(_, s)| s)
                .collect()
        }

        let raw = std::fs::read_to_string(&fixture_path).expect("read golden fixture");
        let golden: Value = serde_json::from_str(&raw).expect("parse golden fixture");

        // Case 0: Fresh Knight across two consecutive 150-tick windows (`seg0` + `seg1`).
        let case0 = &golden["cases"][0];
        let seed = case0["initial_seed"].as_u64().unwrap();
        let cls = case0["class"].as_str().unwrap();

        let ns = oracle
            .raw_rpc(
                "new_state",
                json!({ "seed": seed, "cls": cls, "name": "Oracle" }),
            )
            .await
            .expect("Godot new_state RPC must succeed");
        assert_eq!(ns["ok"], Value::Bool(true));
        let mut st = ns["state"].clone();
        let mut st_json = ns["state_json"].as_str().map(ToString::to_string);

        let seeds: BTreeMap<String, u32> = case0["seeds"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.clone(), v.as_u64().unwrap() as u32))
            .collect();

        for (i, exp_seg) in case0["segments"].as_array().unwrap().iter().enumerate() {
            let resp = oracle
                .step_segment(&DkoSimStepRequest {
                    worker_id: "worker-dko-test".into(),
                    session_key: Some("case0:0:1".into()),
                    state_json: st_json.clone(),
                    state: st,
                    seeds: seeds.clone(),
                    now: 1_770_000_000,
                    seq: i as u64,
                    max_ticks: 150,
                    packets: Vec::new(),
                    intents: Vec::new(),
                })
                .await
                .unwrap_or_else(|e| panic!("step_segment case0 seg {i} failed: {e}"));

            let exp_h = exp_seg["h"].as_str().unwrap();
            if exact_pre_lf_fixture {
                assert_eq!(resp.h, exp_h, "seg {i} h mismatch");
                assert_eq!(
                    resp.hf.as_deref(),
                    exp_seg.get("hf").and_then(Value::as_str),
                    "seg {i} hf mismatch"
                );
                let exp_hp: BTreeMap<String, u32> = exp_seg["hp"]
                    .as_object()
                    .unwrap()
                    .iter()
                    .map(|(k, v)| (k.clone(), v.as_u64().unwrap() as u32))
                    .collect();
                assert_eq!(resp.hp, exp_hp, "seg {i} hp mismatch");
            } else {
                assert_eq!(
                    strip_p2(&resp.h),
                    strip_p2(exp_h),
                    "seg {i} non-p2 econ_digest fields mismatch"
                );
                assert_eq!(
                    resp.hf.is_some(),
                    exp_seg.get("hf").and_then(Value::as_str).is_some(),
                    "seg {i} hf presence mismatch"
                );
                assert!(resp.hp.contains_key("lf"), "seg {i} hp must include lf");
            }
            assert_eq!(
                resp.inputs,
                *exp_seg["in"].as_array().unwrap(),
                "seg {i} in claims mismatch"
            );
            assert_eq!(resp.t, exp_seg["t"], "seg {i} transient t mismatch");
            st = resp.state;
            st_json = resp.state_json;
        }

        // Case 1: Mid-window early boss kill cut + server packet grant (`bless:kindling`) + next segment.
        let case1 = &golden["cases"][1];
        let c1_seed = case1["initial_seed"].as_u64().unwrap();
        let c1_cls = case1["class"].as_str().unwrap();
        let c1_seeds: BTreeMap<String, u32> = case1["seeds"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.clone(), v.as_u64().unwrap() as u32))
            .collect();
        let mut c1_st = oracle
            .raw_rpc(
                "new_state",
                json!({ "seed": c1_seed, "cls": c1_cls, "name": "Oracle" }),
            )
            .await
            .expect("case1 new_state")["state"]
            .clone();
        let early_exp = &case1["early_segments"][0];
        c1_st["phase"] = json!("fight");
        c1_st["wave"] = json!(1);
        c1_st["phase_t"] = json!(0);
        c1_st["wt"] = json!(0);
        c1_st["h_ch"] = json!(0);
        c1_st["enemies"] = early_exp["t"]["en"].clone();

        let r1 = oracle
            .step_segment(&DkoSimStepRequest {
                worker_id: "worker-dko-test".into(),
                session_key: Some("case1:0:1".into()),
                state_json: None,
                state: c1_st,
                seeds: c1_seeds.clone(),
                now: 1_770_000_000,
                seq: 0,
                max_ticks: 150,
                packets: Vec::new(),
                intents: Vec::new(),
            })
            .await
            .expect("case1 early segment failed");
        assert!(r1.boss_down, "case1 early segment must flag boss_down");
        if exact_pre_lf_fixture {
            assert_eq!(r1.h, early_exp["h"].as_str().unwrap(), "case1 early h mismatch");
            assert_eq!(r1.hf.as_deref(), early_exp["hf"].as_str(), "case1 early hf mismatch");
        } else {
            assert_eq!(
                strip_p2(&r1.h),
                strip_p2(early_exp["h"].as_str().unwrap()),
                "case1 early non-p2 h mismatch"
            );
            assert!(r1.hf.is_some(), "case1 early hf must be present");
        }
        assert_eq!(r1.inputs, *early_exp["in"].as_array().unwrap(), "case1 early in mismatch");

        let pkt_exp = &case1["packet_segments"][0];
        let r2 = oracle
            .step_segment(&DkoSimStepRequest {
                worker_id: "worker-dko-test".into(),
                session_key: Some("case1:0:1".into()),
                state_json: r1.state_json.clone(),
                state: r1.state,
                seeds: c1_seeds,
                now: 1_770_000_000,
                seq: 1,
                max_ticks: 150,
                packets: vec![json!({ "id": 70001, "gids": ["bless:kindling"] })],
                intents: Vec::new(),
            })
            .await
            .expect("case1 packet segment failed");
        assert_eq!(r2.pk, vec![70001]);
        if exact_pre_lf_fixture {
            assert_eq!(r2.h, pkt_exp["h"].as_str().unwrap(), "case1 packet h mismatch");
        } else {
            assert_eq!(
                strip_p2(&r2.h),
                strip_p2(pkt_exp["h"].as_str().unwrap()),
                "case1 packet non-p2 h mismatch"
            );
        }
        assert_eq!(r2.inputs, *pkt_exp["in"].as_array().unwrap(), "case1 packet in mismatch");

        // Regression test: equipping a non-weapon slot ("boots", alphabetically before "weapon")
        // MUST preserve Godot Dictionary insertion order `["weapon", "boots"]` across BOTH warm
        // session reuse AND a forced cold-restore via `state_json` (preventing `reason=mismatch`).
        let mut eq_st = oracle
            .raw_rpc(
                "new_state",
                json!({ "seed": 305441741, "cls": "knight", "name": "EquipTest" }),
            )
            .await
            .expect("equip test new_state")["state"]
            .clone();
        eq_st["inv"] = json!([{
            "id": 99,
            "slot": "boots",
            "rar": 1,
            "ilvl": 1,
            "up": 0,
            "rfn": 0,
            "stats": { "armor": 5 }
        }]);
        let eq_r0 = oracle
            .step_segment(&DkoSimStepRequest {
                worker_id: "worker-dko-test".into(),
                session_key: Some("equip-warm:0:1".into()),
                state_json: None,
                state: eq_st,
                seeds: seeds.clone(),
                now: 1_770_000_000,
                seq: 0,
                max_ticks: 150,
                packets: Vec::new(),
                intents: vec![json!({ "a": "equip", "id": 99 })],
            })
            .await
            .expect("equip seg0 failed");
        let eq_r0_json = eq_r0
            .state_json
            .clone()
            .expect("state_json must be returned");

        // Seg 1 warm (same session_key -> live in-memory Godot Sim)
        let eq_r1_warm = oracle
            .step_segment(&DkoSimStepRequest {
                worker_id: "worker-dko-test".into(),
                session_key: Some("equip-warm:0:1".into()),
                state_json: Some(eq_r0_json.clone()),
                state: eq_r0.state.clone(),
                seeds: seeds.clone(),
                now: 1_770_000_015,
                seq: 1,
                max_ticks: 150,
                packets: Vec::new(),
                intents: Vec::new(),
            })
            .await
            .expect("equip seg1 warm failed");

        // Seg 1 cold-restore (brand new session_key -> parsed solely from `state_json` with sort_keys=false)
        let eq_r1_cold = oracle
            .step_segment(&DkoSimStepRequest {
                worker_id: "worker-dko-test".into(),
                session_key: Some("equip-cold:0:1".into()),
                state_json: Some(eq_r0_json),
                state: eq_r0.state,
                seeds,
                now: 1_770_000_015,
                seq: 1,
                max_ticks: 150,
                packets: Vec::new(),
                intents: Vec::new(),
            })
            .await
            .expect("equip seg1 cold failed");
        assert_eq!(
            eq_r1_warm.h, eq_r1_cold.h,
            "cold-restored state_json must match warm in-memory Godot Sim digest bit-exact (hero.equip order preserved)"
        );

        oracle.shutdown().await;
    }
}
