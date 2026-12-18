//! Low-IL sandboxed per-account persistence fence for `BlockedUnknown` write isolation
//! and idempotent Steam export tracking (`<worker_data_dir>/<steam_id>/dko-fence.json`).
//!
//! Safety Invariants:
//! - Rejects symlinks, junctions, and reparse points on root, parent, and fence paths.
//! - Uses unique temp files (`create_new(true)`) + `sync_all()` + Win32
//!   `MoveFileExW(..., MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH)` so replacement
//!   is atomic with ZERO delete-before-rename crash window.

use a3_win::layout::reject_redirected_path;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static TMP_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct BlockedUnknownRecord {
    pub op: String,
    pub rid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_id: Option<i64>,
    pub reason: String,
    pub recorded_at_ms: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DkoAccountFence {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked_unknown: Option<BlockedUnknownRecord>,
    /// Steam item instance IDs (`iid`) already handed off to `steam-core` `/internal/market/enqueue`.
    #[serde(default)]
    pub enqueued_iids: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_slot: Option<i64>,
}

fn validate_steam_id_segment(steam_id: &str) -> Result<&str, String> {
    let trimmed = steam_id.trim();
    if trimmed.is_empty()
        || trimmed.len() > 32
        || !trimmed.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(format!("invalid steam_id path segment '{steam_id}'"));
    }
    Ok(trimmed)
}

pub fn fence_path(worker_data_dir: &Path, steam_id: &str) -> Result<PathBuf, String> {
    let sid = validate_steam_id_segment(steam_id)?;
    Ok(worker_data_dir.join(sid).join("dko-fence.json"))
}

#[cfg(windows)]
fn replace_file_atomic(src: &Path, dst: &Path) -> std::io::Result<()> {
    use std::os::windows::ffi::OsStrExt as _;
    const MOVEFILE_REPLACE_EXISTING: u32 = 0x1;
    const MOVEFILE_WRITE_THROUGH: u32 = 0x8;
    extern "system" {
        fn MoveFileExW(
            lp_existing_file_name: *const u16,
            lp_new_file_name: *const u16,
            dw_flags: u32,
        ) -> i32;
    }
    let src_w: Vec<u16> = src
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let dst_w: Vec<u16> = dst
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let ok = unsafe {
        MoveFileExW(
            src_w.as_ptr(),
            dst_w.as_ptr(),
            MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
        )
    };
    if ok != 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[cfg(not(windows))]
fn replace_file_atomic(src: &Path, dst: &Path) -> std::io::Result<()> {
    fs::rename(src, dst)
}

pub fn load_fence(worker_data_dir: Option<&Path>, steam_id: &str) -> Result<DkoAccountFence, String> {
    let Some(root) = worker_data_dir else {
        return Ok(DkoAccountFence::default());
    };
    if root.exists() {
        reject_redirected_path(root)
            .map_err(|e| format!("worker_data_dir redirected (fail-closed): {e}"))?;
    }
    let path = fence_path(root, steam_id)?;
    if let Some(parent) = path.parent() {
        if parent.exists() {
            reject_redirected_path(parent)
                .map_err(|e| format!("fence parent dir redirected (fail-closed): {e}"))?;
        }
    }
    match fs::symlink_metadata(&path) {
        Ok(meta) => {
            reject_redirected_path(&path)
                .map_err(|e| format!("fence file redirected (fail-closed): {e}"))?;
            if meta.file_type().is_symlink() || !meta.is_file() {
                return Err(format!(
                    "fence file {} is not a regular file (fail-closed)",
                    path.display()
                ));
            }
            let bytes = fs::read(&path)
                .map_err(|e| format!("failed to read fence {}: {e}", path.display()))?;
            serde_json::from_slice(&bytes)
                .map_err(|e| format!("corrupt fence {}: {e} (fail-closed)", path.display()))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(DkoAccountFence::default()),
        Err(e) => Err(format!("failed to stat fence {}: {e}", path.display())),
    }
}

pub fn save_fence(
    worker_data_dir: Option<&Path>,
    steam_id: &str,
    fence: &DkoAccountFence,
) -> Result<(), String> {
    let Some(root) = worker_data_dir else {
        return Ok(());
    };
    if root.exists() {
        reject_redirected_path(root)
            .map_err(|e| format!("worker_data_dir redirected (fail-closed): {e}"))?;
    }
    let path = fence_path(root, steam_id)?;
    let parent = path
        .parent()
        .ok_or_else(|| "fence path missing parent".to_string())?;
    fs::create_dir_all(parent)
        .map_err(|e| format!("failed to create fence dir {}: {e}", parent.display()))?;
    reject_redirected_path(parent)
        .map_err(|e| format!("fence parent dir redirected (fail-closed): {e}"))?;
    if path.exists() {
        reject_redirected_path(&path)
            .map_err(|e| format!("fence target redirected (fail-closed): {e}"))?;
    }

    let payload = serde_json::to_vec_pretty(fence)
        .map_err(|e| format!("failed to serialize fence: {e}"))?;
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = parent.join(format!("dko-fence.{}.{}.tmp", std::process::id(), seq));
    {
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp)
            .map_err(|e| format!("failed to create tmp fence {}: {e}", tmp.display()))?;
        if let Err(e) = f.write_all(&payload).and_then(|_| f.sync_all()) {
            let _ = fs::remove_file(&tmp);
            return Err(format!("failed to write/sync tmp fence: {e}"));
        }
    }
    if let Err(e) = replace_file_atomic(&tmp, &path) {
        let _ = fs::remove_file(&tmp);
        return Err(format!(
            "failed to atomically replace fence {}: {e}",
            path.display()
        ));
    }
    Ok(())
}
