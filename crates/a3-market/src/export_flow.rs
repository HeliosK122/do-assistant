//! Traymon World two-stage Steam Market export state machine.
//!
//! Stage 1: Game backend registers an export (`Registered` -> `Pending` -> `Granted`),
//! polling at `retry_after_sec >= 10s`. If the backend flags `review_required`, the state
//! machine immediately transitions to `ReviewRequired` and returns `Err(MarketError::ReviewRequired)`
//! (fail-closed halt + alert).
//!
//! Stage 2: Once `Granted`, `available_at_ms` (`availableAt`) is the **deadline** of the 3-hour
//! (`10_800_000 ms`) custody window during which the item is available for Steam listing. If not
//! listed before `available_at_ms`, the game backend reclaims the item (`returnDelivery: "reclaim"`).
//! Therefore both `is_within_hold_window(now_ms)` and `is_ready_for_steam_listing(now_ms)` are
//! `true` ONLY while `now_ms < available_at_ms`, and return `false` once expired (`now_ms >= available_at_ms`).

use serde::{Deserialize, Serialize};

use crate::{MarketError, Result};

/// Default post-grant Steam custody/listing deadline window (3 hours = 10,800,000 ms).
pub const DEFAULT_EXPORT_HOLD_WINDOW_MS: i64 = 10_800_000;

/// Minimum allowed poll interval in seconds for Traymon market export status checks.
pub const MIN_EXPORT_RETRY_AFTER_SEC: u64 = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketExportStatus {
    Registered,
    Pending,
    Granted,
    ReviewRequired,
    Cancelled,
    Failed,
}

impl MarketExportStatus {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::ReviewRequired | Self::Cancelled | Self::Failed)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarketExportRecord {
    pub request_id: String,
    pub instance_id: String,
    pub asset_kind: String,
    pub grant_id: Option<String>,
    pub status: MarketExportStatus,
    pub retry_after_sec: u64,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    /// Deadline timestamp (ms) before which the granted item must be listed on Steam
    /// (after this deadline, Traymon backend reclaims the item back to the game warehouse).
    pub available_at_ms: Option<i64>,
    pub hold_window_ms: i64,
    pub steam_item_id: Option<String>,
    pub steam_listing_id: Option<String>,
    pub review_reason: Option<String>,
    pub alert_message: Option<String>,
}

/// Poll outcome returned by Traymon backend for an in-flight export request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum ExportPollOutcome {
    Pending {
        retry_after_sec: u64,
        grant_id: Option<String>,
    },
    Granted {
        grant_id: Option<String>,
        steam_item_id: Option<String>,
        available_at_ms: Option<i64>,
    },
    ReviewRequired {
        reason: String,
    },
    Cancelled {
        reason: Option<String>,
    },
    Failed {
        reason: String,
    },
}

impl MarketExportRecord {
    pub fn new_registered(
        request_id: impl Into<String>,
        instance_id: impl Into<String>,
        asset_kind: impl Into<String>,
        now_ms: i64,
    ) -> Self {
        Self {
            request_id: request_id.into(),
            instance_id: instance_id.into(),
            asset_kind: asset_kind.into(),
            grant_id: None,
            status: MarketExportStatus::Registered,
            retry_after_sec: MIN_EXPORT_RETRY_AFTER_SEC,
            created_at_ms: now_ms,
            updated_at_ms: now_ms,
            available_at_ms: None,
            hold_window_ms: DEFAULT_EXPORT_HOLD_WINDOW_MS,
            steam_item_id: None,
            steam_listing_id: None,
            review_reason: None,
            alert_message: None,
        }
    }

    /// Pure state transition from a Traymon backend poll response.
    ///
    /// Encountering `ExportPollOutcome::ReviewRequired` immediately transitions to
    /// `MarketExportStatus::ReviewRequired`, records an alert message, and returns
    /// `Err(MarketError::ReviewRequired)` so callers fail-closed and halt export automation.
    pub fn advance_poll_result(&mut self, outcome: ExportPollOutcome, now_ms: i64) -> Result<()> {
        if self.status == MarketExportStatus::ReviewRequired {
            return Err(MarketError::ReviewRequired {
                request_id: self.request_id.clone(),
                reason: self
                    .review_reason
                    .clone()
                    .unwrap_or_else(|| "export already halted for manual review".into()),
            });
        }
        if self.status.is_terminal() {
            return Ok(());
        }

        self.updated_at_ms = now_ms;
        match outcome {
            ExportPollOutcome::Pending {
                retry_after_sec,
                grant_id,
            } => {
                if let Some(gid) = grant_id.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                    if let Some(existing) = self.grant_id.as_deref() {
                        if existing != gid {
                            let reason = format!(
                                "poll response grantId mismatch (expected {existing}, got {gid})"
                            );
                            self.status = MarketExportStatus::ReviewRequired;
                            self.review_reason = Some(reason.clone());
                            self.alert_message = Some(format!(
                                "FAIL-CLOSED ALERT: market export {} ({}) {}",
                                self.request_id, self.instance_id, reason
                            ));
                            return Err(MarketError::ReviewRequired {
                                request_id: self.request_id.clone(),
                                reason,
                            });
                        }
                    } else {
                        self.grant_id = Some(gid.to_string());
                    }
                }
                self.status = MarketExportStatus::Pending;
                self.retry_after_sec = retry_after_sec.max(MIN_EXPORT_RETRY_AFTER_SEC);
                Ok(())
            }
            ExportPollOutcome::Granted {
                grant_id,
                steam_item_id,
                available_at_ms,
            } => {
                if let Some(gid) = grant_id.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                    if let Some(existing) = self.grant_id.as_deref() {
                        if existing != gid {
                            let reason = format!(
                                "granted response grantId mismatch (expected {existing}, got {gid})"
                            );
                            self.status = MarketExportStatus::ReviewRequired;
                            self.review_reason = Some(reason.clone());
                            self.alert_message = Some(format!(
                                "FAIL-CLOSED ALERT: market export {} ({}) {}",
                                self.request_id, self.instance_id, reason
                            ));
                            return Err(MarketError::ReviewRequired {
                                request_id: self.request_id.clone(),
                                reason,
                            });
                        }
                    }
                }
                if let Some(sid) = steam_item_id.as_deref().map(str::trim).filter(|s| !s.is_empty())
                {
                    if let Some(existing_sid) = self.steam_item_id.as_deref() {
                        if existing_sid != sid {
                            let reason = format!(
                                "granted response steamItemId mismatch (expected {existing_sid}, got {sid})"
                            );
                            self.status = MarketExportStatus::ReviewRequired;
                            self.review_reason = Some(reason.clone());
                            self.alert_message = Some(format!(
                                "FAIL-CLOSED ALERT: market export {} ({}) {}",
                                self.request_id, self.instance_id, reason
                            ));
                            return Err(MarketError::ReviewRequired {
                                request_id: self.request_id.clone(),
                                reason,
                            });
                        }
                    }
                }
                self.status = MarketExportStatus::Granted;
                if let Some(gid) = grant_id.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                    if self.grant_id.is_none() {
                        self.grant_id = Some(gid.to_string());
                    }
                }
                if let Some(sid) = steam_item_id.as_deref().map(str::trim).filter(|s| !s.is_empty())
                {
                    if self.steam_item_id.is_none() {
                        self.steam_item_id = Some(sid.to_string());
                    }
                }
                if let Some(explicit_deadline) = available_at_ms {
                    self.available_at_ms = Some(explicit_deadline);
                } else if self.available_at_ms.is_none() {
                    self.available_at_ms =
                        Some(now_ms.saturating_add(self.hold_window_ms.max(0)));
                }
                Ok(())
            }
            ExportPollOutcome::ReviewRequired { reason } => {
                let clean_reason = if reason.trim().is_empty() {
                    "backend flagged export for manual review".to_string()
                } else {
                    reason.trim().to_string()
                };
                self.status = MarketExportStatus::ReviewRequired;
                self.review_reason = Some(clean_reason.clone());
                self.alert_message = Some(format!(
                    "FAIL-CLOSED ALERT: market export {} ({}) requires review: {}",
                    self.request_id, self.instance_id, clean_reason
                ));
                Err(MarketError::ReviewRequired {
                    request_id: self.request_id.clone(),
                    reason: clean_reason,
                })
            }
            ExportPollOutcome::Cancelled { reason } => {
                self.status = MarketExportStatus::Cancelled;
                self.alert_message = reason.filter(|s| !s.trim().is_empty());
                Ok(())
            }
            ExportPollOutcome::Failed { reason } => {
                self.status = MarketExportStatus::Failed;
                self.alert_message = Some(reason);
                Ok(())
            }
        }
    }

    /// Returns `true` if the export is `Granted` and `now_ms` is still strictly before the
    /// 4-hour `available_at_ms` reclaim deadline.
    pub fn is_within_hold_window(&self, now_ms: i64) -> bool {
        self.status == MarketExportStatus::Granted
            && self.available_at_ms.is_some_and(|deadline| now_ms < deadline)
    }

    /// Returns `true` if the export was `Granted` but the 4-hour `available_at_ms` deadline
    /// has passed (`now_ms >= available_at_ms`).
    pub fn is_hold_window_expired(&self, now_ms: i64) -> bool {
        self.status == MarketExportStatus::Granted
            && self
                .available_at_ms
                .is_some_and(|deadline| now_ms >= deadline)
    }

    /// Returns `true` ONLY when the export is `Granted`, has a non-empty `steam_item_id`,
    /// has not yet been listed on Steam, and is still within the active 4-hour custody window
    /// (`now_ms < available_at_ms`). Once `now_ms >= available_at_ms`, returns `false`.
    pub fn is_ready_for_steam_listing(&self, now_ms: i64) -> bool {
        self.status == MarketExportStatus::Granted
            && self.steam_listing_id.is_none()
            && self
                .steam_item_id
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty())
            && self.is_within_hold_window(now_ms)
    }

    /// Earliest timestamp (ms) when the next poll may be sent (`retry_after_sec >= 10s`).
    pub fn next_poll_at_ms(&self) -> i64 {
        let secs = self.retry_after_sec.max(MIN_EXPORT_RETRY_AFTER_SEC) as i64;
        self.updated_at_ms.saturating_add(secs.saturating_mul(1_000))
    }

    /// Records the created Steam Market listing ID after Stage 2 listing succeeds.
    pub fn attach_steam_listing(&mut self, listing_id: impl Into<String>, now_ms: i64) {
        self.steam_listing_id = Some(listing_id.into());
        self.updated_at_ms = now_ms;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn export_state_machine_active_4h_window_and_reclaim_expiry() {
        let t0 = 1_795_000_000_000i64;
        let mut rec = MarketExportRecord::new_registered("req-1", "inst-99", "equipment", t0);
        assert_eq!(rec.status, MarketExportStatus::Registered);
        assert_eq!(rec.hold_window_ms, DEFAULT_EXPORT_HOLD_WINDOW_MS);
        assert!(!rec.is_within_hold_window(t0));
        assert!(!rec.is_ready_for_steam_listing(t0));

        // Poll returns Pending with retry_after_sec = 3 -> clamped to >= 10s
        rec.advance_poll_result(
            ExportPollOutcome::Pending {
                retry_after_sec: 3,
                grant_id: Some("grant-7".into()),
            },
            t0 + 10_000,
        )
        .unwrap();
        assert_eq!(rec.status, MarketExportStatus::Pending);
        assert_eq!(rec.retry_after_sec, MIN_EXPORT_RETRY_AFTER_SEC);
        assert_eq!(rec.next_poll_at_ms(), t0 + 20_000);
        assert_eq!(rec.grant_id.as_deref(), Some("grant-7"));

        // Poll returns Granted at t1 -> 4h active listing window [t1, t1 + 14_400_000)
        let t1 = t0 + 30_000;
        let deadline = t1 + DEFAULT_EXPORT_HOLD_WINDOW_MS;
        rec.advance_poll_result(
            ExportPollOutcome::Granted {
                grant_id: None,
                steam_item_id: Some("519763784268269595".into()),
                available_at_ms: None,
            },
            t1,
        )
        .unwrap();
        assert_eq!(rec.status, MarketExportStatus::Granted);
        assert_eq!(rec.available_at_ms, Some(deadline));

        // Immediately upon grant and up to deadline - 1 -> within window & ready for Steam listing!
        assert!(rec.is_within_hold_window(t1));
        assert!(rec.is_ready_for_steam_listing(t1));
        assert!(rec.is_within_hold_window(deadline - 1));
        assert!(rec.is_ready_for_steam_listing(deadline - 1));
        assert!(!rec.is_hold_window_expired(deadline - 1));

        // At and after deadline -> expired (reclaimed by backend), MUST NOT list!
        assert!(!rec.is_within_hold_window(deadline));
        assert!(!rec.is_ready_for_steam_listing(deadline));
        assert!(rec.is_hold_window_expired(deadline));
        assert!(!rec.is_ready_for_steam_listing(deadline + 1_000));

        // Repeated Granted poll without available_at_ms MUST NOT overwrite existing deadline
        // or resurrect an already-expired export!
        rec.advance_poll_result(
            ExportPollOutcome::Granted {
                grant_id: None,
                steam_item_id: None,
                available_at_ms: None,
            },
            deadline + 60_000,
        )
        .unwrap();
        assert_eq!(rec.available_at_ms, Some(deadline));
        assert!(rec.is_hold_window_expired(deadline + 60_000));
        assert!(!rec.is_ready_for_steam_listing(deadline + 60_000));

        // Attaching Steam listing ID inside the window prevents duplicate listing
        rec.attach_steam_listing("888001", t1 + 5_000);
        assert!(!rec.is_ready_for_steam_listing(t1 + 6_000));
    }

    #[test]
    fn review_required_fails_closed_and_halts_further_transitions() {
        let t0 = 1_795_000_000_000i64;
        let mut rec = MarketExportRecord::new_registered("req-2", "inst-100", "pet", t0);

        let err = rec
            .advance_poll_result(
                ExportPollOutcome::ReviewRequired {
                    reason: "risk_engine_manual_audit".into(),
                },
                t0 + 15_000,
            )
            .unwrap_err();
        assert!(matches!(
            err,
            MarketError::ReviewRequired {
                ref request_id,
                ref reason
            } if request_id == "req-2" && reason == "risk_engine_manual_audit"
        ));
        assert_eq!(rec.status, MarketExportStatus::ReviewRequired);
        assert!(rec
            .alert_message
            .as_deref()
            .is_some_and(|m| m.contains("FAIL-CLOSED ALERT")));
        assert!(!rec.is_ready_for_steam_listing(t0 + 20_000));

        // Subsequent poll attempt MUST still fail closed with ReviewRequired
        let err2 = rec
            .advance_poll_result(
                ExportPollOutcome::Granted {
                    grant_id: Some("g2".into()),
                    steam_item_id: Some("999".into()),
                    available_at_ms: Some(t0 + DEFAULT_EXPORT_HOLD_WINDOW_MS),
                },
                t0 + 20_000,
            )
            .unwrap_err();
        assert!(matches!(err2, MarketError::ReviewRequired { .. }));
        assert_eq!(rec.status, MarketExportStatus::ReviewRequired);
    }

    #[test]
    fn cancelled_and_failed_are_terminal_and_never_ready_for_listing() {
        let t0 = 1_795_000_000_000i64;
        let mut rec = MarketExportRecord::new_registered("req-3", "inst-101", "equipment", t0);
        rec.advance_poll_result(
            ExportPollOutcome::Cancelled {
                reason: Some("user cancelled".into()),
            },
            t0 + 10_000,
        )
        .unwrap();
        assert_eq!(rec.status, MarketExportStatus::Cancelled);
        assert!(!rec.is_ready_for_steam_listing(t0 + 15_000));

        let mut rec2 = MarketExportRecord::new_registered("req-4", "inst-102", "equipment", t0);
        rec2.advance_poll_result(
            ExportPollOutcome::Failed {
                reason: "insufficient_fee".into(),
            },
            t0 + 10_000,
        )
        .unwrap();
        assert_eq!(rec2.status, MarketExportStatus::Failed);
        assert!(!rec2.is_ready_for_steam_listing(t0 + 15_000));
    }
}
