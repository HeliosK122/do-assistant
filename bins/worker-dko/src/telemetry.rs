//! Telemetry snapshot & `WorkerAccountReport` projection for `worker-dko`.

use platform_ipc::{AssignedAccountInfo, MetricItem, PriceSnapshotResponse, WorkerAccountReport};
use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

pub fn now_utc_ms_u64() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[derive(Debug, Clone, Default)]
pub struct CachedPriceSnapshot {
    pub response: Option<PriceSnapshotResponse>,
    pub fetched_at_ms: u64,
}

impl CachedPriceSnapshot {
    pub fn lookup_lowest_minor(
        &self,
        hash_name: &str,
        expected_app_id: u32,
        expected_currency: u32,
        max_age_ms: u64,
    ) -> Option<i64> {
        let resp = self.response.as_ref()?;
        if resp.app_id != expected_app_id || resp.currency_code != expected_currency {
            return None;
        }
        let now = now_utc_ms_u64();
        let ref_ts = if resp.updated_at_ms > 0 {
            resp.updated_at_ms
        } else {
            self.fetched_at_ms
        };
        if ref_ts == 0 || now.saturating_sub(ref_ts) > max_age_ms {
            return None;
        }
        resp.prices.get(hash_name).copied().filter(|&v| v > 0)
    }
}

#[derive(Debug, Clone, Default)]
pub struct DkoAccountSnap {
    pub active_app_ids: Vec<u32>,
    pub online: bool,
    pub char_slot: Option<i64>,
    pub hero_name: String,
    pub char_class: String,
    pub char_level: i64,
    pub diff: i64,
    pub endless: i64,
    pub zone: i64,
    pub depth: i64,
    pub phase: String,
    pub kills: i64,
    pub deaths: i64,
    pub adv_hold: i64,
    pub equip_count: usize,
    pub sk_spent: i64,
    pub diag: String,
    pub gold: i64,
    pub inv_count: usize,
    pub shop_stars: i64,
    pub shop_market_license: bool,
    pub segments_synced: u64,
    pub resync_count: u64,
    pub last_reject_reason: Option<String>,
    pub standing_strikes: i64,
    pub current_tick: u64,
    pub exported_count: u64,
    pub queue_pos: Option<u64>,
    pub queue_eta_s: Option<u64>,
    pub blocked_unknown_reason: Option<String>,
    pub hard_stopped: bool,
    pub last_error: Option<String>,
}

pub fn build_reports(
    accounts: &[AssignedAccountInfo],
    snaps: &BTreeMap<String, DkoAccountSnap>,
    config_summary: &str,
    live_gameplay: bool,
    live_export: bool,
    cycle: u64,
) -> Vec<WorkerAccountReport> {
    accounts
        .iter()
        .map(|a| {
            let s = snaps.get(&a.steam_id);
            let blocked = s.and_then(|x| x.blocked_unknown_reason.clone());
            let err = blocked
                .as_ref()
                .map(|r| format!("review_required(BlockedUnknown): {r}"))
                .or_else(|| s.and_then(|x| x.last_error.clone()));

            let status = if !a.enabled {
                "paused".to_string()
            } else if blocked.is_some() || s.is_some_and(|x| x.hard_stopped) {
                "error".to_string()
            } else if err.is_some() {
                "error".to_string()
            } else {
                "running".to_string()
            };

            let (stage_summary, detail_summary, extra_metrics) = if let Some(st) = s {
                let lic = if st.shop_market_license {
                    "已解锁"
                } else {
                    "未解锁"
                };
                let progress_label = if st.endless > 0 {
                    format!("Endless-{}", st.endless)
                } else {
                    match st.diff {
                        1 => format!("Dusk Z{}-D{}", st.zone, st.depth),
                        2 => format!("Bloodmoon Z{}-D{}", st.zone, st.depth),
                        _ => format!("Z{}-D{}", st.zone, st.depth),
                    }
                };
                let stage = if let Some(slot) = st.char_slot {
                    let cls_or_name = if !st.hero_name.is_empty() {
                        format!(
                            "{}({})",
                            st.hero_name,
                            if st.char_class.is_empty() {
                                "knight"
                            } else {
                                &st.char_class
                            }
                        )
                    } else if st.char_class.is_empty() {
                        "Hero".to_string()
                    } else {
                        st.char_class.clone()
                    };
                    format!(
                        "DKO #{slot} {cls_or_name} Lv{} · {progress_label}",
                        st.char_level
                    )
                } else if let Some(qpos) = st.queue_pos {
                    let eta_min = st.queue_eta_s.unwrap_or(0).div_ceil(60);
                    if eta_min > 0 {
                        format!("DKO 排队中 #{qpos} (约{eta_min}m)")
                    } else {
                        format!("DKO 排队中 #{qpos}")
                    }
                } else if live_gameplay {
                    format!("DKO 启动中 #{cycle}")
                } else {
                    format!("DKO 只读巡检 #{cycle}")
                };
                let rej = st
                    .last_reject_reason
                    .as_deref()
                    .map(|r| format!("({r})"))
                    .unwrap_or_default();
                let detail = format!(
                    "Gold={} · 背包={} · Stars={}({}) · Sync={} · Resync={}{} · Strikes={} · 导出={} · phase={} K/D={}/{} hold={} eq={} sk={} {} · {}",
                    st.gold,
                    st.inv_count,
                    st.shop_stars,
                    lic,
                    st.segments_synced,
                    st.resync_count,
                    rej,
                    st.standing_strikes,
                    st.exported_count,
                    if st.phase.is_empty() { "-" } else { &st.phase },
                    st.kills,
                    st.deaths,
                    st.adv_hold,
                    st.equip_count,
                    st.sk_spent,
                    st.diag,
                    config_summary
                );
                let metrics = vec![
                    MetricItem {
                        label: "角色等级".into(),
                        value: format!("Lv{}", st.char_level),
                    },
                    MetricItem {
                        label: "进度".into(),
                        value: if let Some(qpos) = st.queue_pos {
                            format!("排队 #{qpos}")
                        } else {
                            progress_label
                        },
                    },
                    MetricItem {
                        label: "金币 / 背包".into(),
                        value: format!("{} / {}", st.gold, st.inv_count),
                    },
                    MetricItem {
                        label: "市场证 / 导出".into(),
                        value: format!(
                            "{} / {} ({})",
                            lic,
                            st.exported_count,
                            if live_export { "开" } else { "关" }
                        ),
                    },
                ];
                (stage, detail, metrics)
            } else {
                (
                    format!("DKO 初始化 #{cycle}"),
                    format!("等待分配会话 · {config_summary}"),
                    vec![],
                )
            };

            WorkerAccountReport {
                steam_id: a.steam_id.clone(),
                status,
                stage_summary,
                detail_summary,
                cycle_count: cycle,
                active_app_ids: s.map(|x| x.active_app_ids.clone()).unwrap_or_default(),
                extra_metrics,
                last_error: err,
                ..Default::default()
            }
        })
        .collect()
}
