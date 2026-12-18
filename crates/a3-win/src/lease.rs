use std::collections::HashSet;
use std::ffi::c_void;
use std::fs::{File, OpenOptions};
use std::os::windows::fs::OpenOptionsExt;
use std::os::windows::io::{AsRawHandle, BorrowedHandle, FromRawHandle, OwnedHandle};
use std::path::{Path, PathBuf};
use std::ptr::null_mut;
use std::sync::Mutex;

use uuid::Uuid;

use crate::sqlite::{SqlValue, SqliteConnection};
use crate::{Result, WinError};

const LOCKFILE_FAIL_IMMEDIATELY: u32 = 0x0000_0001;
const LOCKFILE_EXCLUSIVE_LOCK: u32 = 0x0000_0002;
const FILE_SHARE_READ: u32 = 0x0000_0001;
const FILE_SHARE_WRITE: u32 = 0x0000_0002;
const DUPLICATE_CLOSE_SOURCE: u32 = 0x0000_0001;
const DUPLICATE_SAME_ACCESS: u32 = 0x0000_0002;
const PROCESS_QUERY_LIMITED_INFORMATION: u32 = 0x1000;
const SYNCHRONIZE: u32 = 0x0010_0000;
const ERROR_INVALID_PARAMETER: u32 = 87;
const WAIT_OBJECT_0: u32 = 0;
const WAIT_TIMEOUT: u32 = 258;

#[repr(C)]
#[derive(Default)]
struct Overlapped {
    internal: usize,
    internal_high: usize,
    offset: u32,
    offset_high: u32,
    h_event: *mut c_void,
}

#[repr(C)]
#[derive(Default)]
struct FileTime {
    low_date_time: u32,
    high_date_time: u32,
}

#[link(name = "kernel32")]
extern "system" {
    fn LockFileEx(
        h_file: *mut c_void,
        dw_flags: u32,
        dw_reserved: u32,
        n_number_of_bytes_to_lock_low: u32,
        n_number_of_bytes_to_lock_high: u32,
        lp_overlapped: *mut Overlapped,
    ) -> i32;
    fn UnlockFileEx(
        h_file: *mut c_void,
        dw_reserved: u32,
        n_number_of_bytes_to_lock_low: u32,
        n_number_of_bytes_to_lock_high: u32,
        lp_overlapped: *mut Overlapped,
    ) -> i32;
    fn GetLastError() -> u32;
    fn GetCurrentProcess() -> *mut c_void;
    fn DuplicateHandle(
        source_process: *mut c_void,
        source: *mut c_void,
        target_process: *mut c_void,
        target: *mut *mut c_void,
        desired_access: u32,
        inherit: i32,
        options: u32,
    ) -> i32;
    fn OpenProcess(dw_desired_access: u32, b_inherit_handle: i32, dw_process_id: u32) -> *mut c_void;
    fn CloseHandle(h_object: *mut c_void) -> i32;
    fn WaitForSingleObject(handle: *mut c_void, milliseconds: u32) -> u32;
    fn GetProcessTimes(
        h_process: *mut c_void,
        lp_creation_time: *mut FileTime,
        lp_exit_time: *mut FileTime,
        lp_kernel_time: *mut FileTime,
        lp_user_time: *mut FileTime,
    ) -> i32;
}

enum WindowsProcessState {
    Running(u64),
    Exited,
    Unknown,
}

fn windows_process_state(pid: u32) -> WindowsProcessState {
    if pid == 0 {
        return WindowsProcessState::Unknown;
    }
    let handle = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE, 0, pid) };
    if handle.is_null() {
        return if unsafe { GetLastError() } == ERROR_INVALID_PARAMETER {
            WindowsProcessState::Exited
        } else {
            WindowsProcessState::Unknown
        };
    }
    let mut creation = FileTime::default();
    let mut exit_t = FileTime::default();
    let mut kernel_t = FileTime::default();
    let mut user_t = FileTime::default();
    let ok_times = unsafe {
        GetProcessTimes(
            handle,
            &mut creation,
            &mut exit_t,
            &mut kernel_t,
            &mut user_t,
        )
    };
    let wait = unsafe { WaitForSingleObject(handle, 0) };
    unsafe { CloseHandle(handle) };
    match wait {
        WAIT_OBJECT_0 => WindowsProcessState::Exited,
        WAIT_TIMEOUT if ok_times != 0 => WindowsProcessState::Running(
            (u64::from(creation.high_date_time) << 32) | u64::from(creation.low_date_time),
        ),
        _ => WindowsProcessState::Unknown,
    }
}

/// Return the creation FILETIME of a live Windows process when it can be verified.
pub fn windows_process_identity(pid: u32) -> Option<u64> {
    match windows_process_state(pid) {
        WindowsProcessState::Running(stamp) => Some(stamp),
        WindowsProcessState::Exited | WindowsProcessState::Unknown => None,
    }
}

pub fn managed_legacy_lease_paths(root: &Path, profile: &str) -> [PathBuf; 2] {
    let bundle = root.join("managed").join(profile);
    [bundle.join("state/writer-lease.sqlite"), bundle.join("writer-lease.sqlite")]
}

/// Read-only Win32 file objects that deny write opens until our handle and the
/// copy in the owned sidecar have both closed. Dropping Rust's copy alone never
/// closes the copy in the sidecar, including during unwind or abrupt shutdown.
pub struct SidecarLeaseFence {
    child: OwnedHandle,
    files: Vec<(File, usize)>,
    close_failed: bool,
}

impl SidecarLeaseFence {
    pub fn acquire(child: BorrowedHandle<'_>, paths: &[PathBuf]) -> Result<Self> {
        let files = paths.iter().map(|path| {
            OpenOptions::new().read(true).share_mode(FILE_SHARE_READ).open(path)
        }).collect::<std::io::Result<Vec<_>>>()?;
        let mut fence = Self { child: child.try_clone_to_owned()?, files: Vec::new(), close_failed: false };
        let current = unsafe { GetCurrentProcess() };
        for file in files {
            let mut duplicate = null_mut();
            let copied = unsafe {
                DuplicateHandle(current, file.as_raw_handle(), fence.child.as_raw_handle(),
                    &mut duplicate, 0, 0, DUPLICATE_SAME_ACCESS)
            };
            if copied == 0 {
                let error = std::io::Error::last_os_error();
                let _ = fence.release();
                return Err(error.into());
            }
            fence.files.push((file, duplicate as usize));
        }
        Ok(fence)
    }

    /// Use only after same-account disconnect confirmation or actual child exit.
    pub fn release(&mut self) -> Result<()> {
        let process = self.child.as_raw_handle();
        if unsafe { WaitForSingleObject(process, 0) } == WAIT_OBJECT_0 {
            self.files.clear();
            return Ok(());
        }
        if self.close_failed {
            return Err(WinError::Lease("sidecar fence close is unconfirmed until child exit".into()));
        }
        let current = unsafe { GetCurrentProcess() };
        for (_, remote) in &mut self.files {
            let mut local = null_mut();
            // CLOSE_SOURCE can close the source even when the call fails. Never
            // retry that numeric handle against a potentially reused slot.
            let handle = std::mem::take(remote) as *mut c_void;
            let closed = unsafe {
                DuplicateHandle(process, handle, current, &mut local, 0, 0,
                    DUPLICATE_CLOSE_SOURCE | DUPLICATE_SAME_ACCESS)
            };
            if closed == 0 {
                let error = std::io::Error::last_os_error();
                if unsafe { WaitForSingleObject(process, 0) } == WAIT_OBJECT_0 {
                    self.files.clear();
                    return Ok(());
                }
                self.close_failed = true;
                return Err(error.into());
            }
            drop(unsafe { OwnedHandle::from_raw_handle(local) });
        }
        self.files.clear();
        Ok(())
    }
}

const LEGACY_READER_FENCE_MAX_SAFE_INT: i64 = 9_007_199_254_740_991;

fn ensure_legacy_writer_schema(conn: &SqliteConnection) -> Result<()> {
    conn.exec_batch(
        "CREATE TABLE IF NOT EXISTS writer(singleton INTEGER PRIMARY KEY CHECK(singleton=1), pid INTEGER NOT NULL, nonce TEXT NOT NULL);",
    )?;
    let cols: HashSet<String> = conn
        .prepare("SELECT name FROM pragma_table_info('writer')")?
        .query_map(&[], |r| r.get_string(0))?
        .into_iter()
        .collect();
    for (name, ty) in [
        ("identity_nonce", "TEXT"),
        ("identity_kind", "TEXT"),
        ("identity_token", "TEXT"),
        ("thread_nonce", "TEXT"),
        ("worker_nonce", "TEXT"),
        ("worker_generation", "INTEGER"),
        ("thread_id", "INTEGER"),
        ("started_at_ms", "INTEGER"),
    ] {
        if !cols.contains(name) {
            conn.exec_batch(&format!("ALTER TABLE writer ADD COLUMN {name} {ty};"))?;
        }
    }
    Ok(())
}

fn check_legacy_row_takeover(
    pid_i64: i64,
    nonce: &str,
    id_nonce: Option<&str>,
    id_kind: Option<&str>,
    id_token: Option<&str>,
) -> Result<()> {
    let pid = u32::try_from(pid_i64)
        .map_err(|_| WinError::Lease("invalid pid in legacy writer-lease.sqlite".into()))?;
    if pid == 0 || nonce.is_empty() {
        return Err(WinError::Lease("invalid owner row in legacy writer-lease.sqlite".into()));
    }
    let live_ft = match windows_process_state(pid) {
        WindowsProcessState::Exited => return Ok(()),
        WindowsProcessState::Running(stamp) => stamp,
        WindowsProcessState::Unknown => {
            return Err(WinError::Lease(format!(
                "cannot verify whether legacy writer PID {pid} has exited"
            )))
        }
    };
    if id_nonce == Some(nonce) && id_kind == Some("windows-filetime-v1") {
        let recorded = id_token.and_then(|token| {
            token
                .parse::<u64>()
                .ok()
                .filter(|stamp| *stamp != 0 && stamp.to_string() == token)
        });
        if let Some(recorded) = recorded {
            if recorded == live_ft {
                return Err(WinError::Lease(format!(
                    "writer PID {pid} holds active writer-lease"
                )));
            }
            // PID was recycled by OS; recorded FILETIME does not match.
            return Ok(());
        }
    }
    Err(WinError::Lease(format!(
        "legacy writer PID {pid} alive with unverified identity"
    )))
}

/// Read-only inspection of the legacy Node `writer-lease.sqlite` at a point in time.
pub fn check_legacy_writer_lease_idle(legacy_lease_sqlite: &Path) -> Result<()> {
    if !legacy_lease_sqlite.exists() {
        return Ok(());
    }
    let conn = SqliteConnection::open_readonly_zero_touch(legacy_lease_sqlite)?;
    let mut has_table_stmt =
        conn.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name='writer'")?;
    let has_table = has_table_stmt
        .query_one_opt(&[], |r| r.get_i64(0))?
        .is_some();
    if !has_table {
        return Ok(());
    }
    let cols: HashSet<String> = conn
        .prepare("SELECT name FROM pragma_table_info('writer')")?
        .query_map(&[], |r| r.get_string(0))?
        .into_iter()
        .collect();
    let sel_id_nonce = if cols.contains("identity_nonce") { "identity_nonce" } else { "NULL" };
    let sel_id_kind = if cols.contains("identity_kind") { "identity_kind" } else { "NULL" };
    let sel_id_token = if cols.contains("identity_token") { "identity_token" } else { "NULL" };
    let sql = format!(
        "SELECT pid, nonce, {sel_id_nonce}, {sel_id_kind}, {sel_id_token} FROM writer WHERE singleton=1"
    );
    let mut stmt = conn.prepare(&sql)?;
    let row = stmt.query_one_opt(&[], |r| {
        Ok((
            r.get_i64(0)?,
            r.get_string(1)?,
            r.get_opt_string(2)?,
            r.get_opt_string(3)?,
            r.get_opt_string(4)?,
        ))
    })?;
    let Some((pid_i64, nonce, id_nonce, id_kind, id_token)) = row else {
        return Ok(());
    };
    check_legacy_row_takeover(
        pid_i64,
        &nonce,
        id_nonce.as_deref(),
        id_kind.as_deref(),
        id_token.as_deref(),
    )
}

struct LegacyLeaseClaim {
    path: PathBuf,
    conn: Option<Mutex<SqliteConnection>>,
    pid: u32,
    nonce: String,
    release_attempted: bool,
}

impl LegacyLeaseClaim {
    fn release(&mut self) -> Result<()> {
        let held = self.conn.take();
        let clear = || -> Result<()> {
            let conn = SqliteConnection::open_readwrite_existing(&self.path)?;
            let tx = conn.begin_immediate()?;
            tx.execute(
                "DELETE FROM writer WHERE singleton=1 AND pid=?1 AND nonce=?2",
                &[
                    SqlValue::Int(i64::from(self.pid)),
                    SqlValue::Text(&self.nonce),
                ],
            )?;
            tx.commit()
        };
        match clear() {
            Ok(()) => {
                self.release_attempted = true;
                drop(held);
                Ok(())
            }
            Err(error) => {
                // H-06: restore the held read connection on failed release so subsequent
                // `verify()` never panics and a later retry can still release cleanly.
                self.conn = held;
                Err(WinError::Lease(format!(
                    "writer lease release failed for {}: {error}",
                    self.path.display()
                )))
            }
        }
    }
}

impl Drop for LegacyLeaseClaim {
    fn drop(&mut self) {
        if !self.release_attempted {
            if let Err(error) = self.release() {
                eprintln!("{error}");
            }
        }
    }
}

fn normalize_lease_key(path: &Path) -> PathBuf {
    let base = if path.exists() {
        std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
    } else if let (Some(parent), Some(name)) = (path.parent(), path.file_name()) {
        if parent.exists() {
            std::fs::canonicalize(parent)
                .unwrap_or_else(|_| parent.to_path_buf())
                .join(name)
        } else {
            path.to_path_buf()
        }
    } else {
        path.to_path_buf()
    };
    #[cfg(windows)]
    {
        let s = base.to_string_lossy();
        PathBuf::from(s.strip_prefix(r"\\?\").unwrap_or(&s).to_ascii_lowercase())
    }
    #[cfg(not(windows))]
    {
        base
    }
}

/// Exclusive OS-level file lock guard for a Rust managed account directory, plus bidirectional
/// synchronization with one or more legacy Node `writer-lease.sqlite` files when provided.
/// Automatically released when dropped or if the process crashes.
pub struct AccountLeaseGuard {
    file: File,
    path: PathBuf,
    legacy_claims: Vec<LegacyLeaseClaim>,
}

impl AccountLeaseGuard {
    /// Native writers have one lock file. Hold the byte lock on a read handle
    /// so an owned sidecar can share it and deny a new writer's write open.
    pub fn acquire_native(lock_path: &Path) -> Result<Self> {
        let probe = Self::open_write_probe(lock_path)?;
        let file = OpenOptions::new()
            .read(true)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .open(lock_path)?;
        Self::lock_file(&file, lock_path)?;
        drop(probe);
        Ok(Self { file, path: lock_path.to_path_buf(), legacy_claims: Vec::new() })
    }

    pub fn acquire(lock_path: &Path, legacy_lease_sqlite: Option<&Path>) -> Result<Self> {
        let paths: Vec<PathBuf> = legacy_lease_sqlite.into_iter().map(Path::to_path_buf).collect();
        Self::acquire_many(lock_path, &paths)
    }

    fn open_write_probe(lock_path: &Path) -> Result<File> {
        if let Some(parent) = lock_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        Ok(OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .open(lock_path)?)
    }

    fn lock_file(file: &File, lock_path: &Path) -> Result<()> {
        let handle = file.as_raw_handle();
        let mut overlapped = Overlapped::default();
        let ok = unsafe {
            LockFileEx(
                handle,
                LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY,
                0,
                1,
                0,
                &mut overlapped,
            )
        };
        if ok == 0 {
            let err = unsafe { GetLastError() };
            return Err(WinError::Lease(format!(
                "lock busy on {} (Win32 error {err})",
                lock_path.display()
            )));
        }
        Ok(())
    }

    pub fn acquire_many(lock_path: &Path, legacy_lease_paths: &[PathBuf]) -> Result<Self> {
        let file = Self::open_write_probe(lock_path)?;
        Self::lock_file(&file, lock_path)?;
        let handle = file.as_raw_handle();
        let mut seen = HashSet::new();
        let mut dedup_paths = Vec::with_capacity(legacy_lease_paths.len());
        for p in legacy_lease_paths {
            let key = normalize_lease_key(p);
            if seen.insert(key) {
                dedup_paths.push(p.clone());
            }
        }

        let own_pid = std::process::id();
        let mut legacy_claims = Vec::with_capacity(dedup_paths.len());
        if !dedup_paths.is_empty() {
            let Some(own_ft) = windows_process_identity(own_pid) else {
                let mut ov = Overlapped::default();
                unsafe {
                    UnlockFileEx(handle, 0, 1, 0, &mut ov);
                }
                return Err(WinError::Lease(
                    "unable to read current process FILETIME identity".into(),
                ));
            };
            let ft_str = own_ft.to_string();

            for legacy_path in &dedup_paths {
                let acquire_one = (|| -> Result<LegacyLeaseClaim> {
                    if let Some(parent) = legacy_path.parent() {
                        if !parent.as_os_str().is_empty() {
                            std::fs::create_dir_all(parent)?;
                        }
                    }
                    let conn = SqliteConnection::open_readwrite_create(legacy_path)?;
                    let tx = conn.begin_immediate()?;
                    ensure_legacy_writer_schema(&tx)?;
                    let existing = tx
                        .prepare(
                            "SELECT pid, nonce, identity_nonce, identity_kind, identity_token FROM writer WHERE singleton=1",
                        )?
                        .query_one_opt(&[], |r| {
                            Ok((
                                r.get_i64(0)?,
                                r.get_string(1)?,
                                r.get_opt_string(2)?,
                                r.get_opt_string(3)?,
                                r.get_opt_string(4)?,
                            ))
                        })?;
                    if let Some((pid_i64, nonce, id_nonce, id_kind, id_token)) = existing {
                        check_legacy_row_takeover(
                            pid_i64,
                            &nonce,
                            id_nonce.as_deref(),
                            id_kind.as_deref(),
                            id_token.as_deref(),
                        )?;
                    }

                    let own_nonce = Uuid::new_v4().hyphenated().to_string();
                    tx.prepare(
                        "INSERT INTO writer(singleton,pid,nonce,identity_nonce,identity_kind,identity_token,started_at_ms,thread_nonce,worker_nonce,worker_generation,thread_id) \
                         VALUES(1,?1,?2,?3,'windows-filetime-v1',?4,?5,NULL,NULL,NULL,NULL) \
                         ON CONFLICT(singleton) DO UPDATE SET \
                           pid=excluded.pid, nonce=excluded.nonce, identity_nonce=excluded.identity_nonce, \
                           identity_kind=excluded.identity_kind, identity_token=excluded.identity_token, \
                           started_at_ms=excluded.started_at_ms, \
                           thread_nonce=NULL, worker_nonce=NULL, worker_generation=NULL, thread_id=NULL",
                    )?
                    .execute(&[
                        SqlValue::Int(i64::from(own_pid)),
                        SqlValue::Text(&own_nonce),
                        SqlValue::Text(&own_nonce),
                        SqlValue::Text(&ft_str),
                        SqlValue::Int(LEGACY_READER_FENCE_MAX_SAFE_INT),
                    ])?;
                    tx.commit()?;
                    let mut claim = LegacyLeaseClaim {
                        path: legacy_path.clone(),
                        conn: None,
                        pid: own_pid,
                        nonce: own_nonce,
                        release_attempted: false,
                    };
                    // Let the committed WAL remain available to the read connection.
                    // Close the writer before handing off to the sidecar file fence.
                    let reader = SqliteConnection::open_readonly(legacy_path);
                    drop(conn);
                    claim.conn = Some(Mutex::new(reader?));
                    Ok(claim)
                })();

                match acquire_one {
                    Ok(claim) => legacy_claims.push(claim),
                    Err(err) => {
                        drop(legacy_claims);
                        let mut ov = Overlapped::default();
                        unsafe {
                            UnlockFileEx(handle, 0, 1, 0, &mut ov);
                        }
                        return Err(err);
                    }
                }
            }
        }

        Ok(Self {
            file,
            path: lock_path.to_path_buf(),
            legacy_claims,
        })
    }

    /// Re-verifies that all paired legacy `writer-lease.sqlite` claims still belong exclusively
    /// to this writer instance before arming or committing an operation.
    pub fn verify(&self) -> Result<()> {
        for leg in &self.legacy_claims {
            let Some(conn_mtx) = leg.conn.as_ref() else {
                return Err(WinError::Lease(
                    "legacy writer-lease verification handle unavailable".into(),
                ));
            };
            let conn = conn_mtx
                .lock()
                .map_err(|_| WinError::Lease("legacy lease mutex poisoned".into()))?;
            let row = conn
                .prepare("SELECT pid, nonce FROM writer WHERE singleton=1")?
                .query_one_opt(&[], |r| Ok((r.get_i64(0)?, r.get_string(1)?)))?;
            match row {
                Some((pid, nonce)) if pid == i64::from(leg.pid) && nonce == leg.nonce => {}
                _ => {
                    return Err(WinError::Lease(
                        "legacy writer-lease ownership lost or preempted".into(),
                    ))
                }
            }
        }
        Ok(())
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn release(&mut self) -> Result<()> {
        // Finish every compatibility claim while the primary writer.lock is still held.
        let mut failures = Vec::new();
        self.legacy_claims.retain_mut(|claim| match claim.release() {
            Ok(()) => false,
            Err(error) => {
                failures.push(error.to_string());
                true
            }
        });
        if failures.is_empty() {
            Ok(())
        } else {
            Err(WinError::Lease(failures.join("; ")))
        }
    }
}

impl Drop for AccountLeaseGuard {
    fn drop(&mut self) {
        self.legacy_claims.clear();
        let handle = self.file.as_raw_handle();
        let mut overlapped = Overlapped::default();
        unsafe {
            UnlockFileEx(handle, 0, 1, 0, &mut overlapped);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::process::{Command, Stdio};

    #[test]
    fn exclusive_lock_blocks_second_acquire_until_drop() {
        let dir = std::env::temp_dir().join(format!("tbh-lease-test-{}", Uuid::new_v4()));
        let _ = std::fs::remove_dir_all(&dir);
        let lock_file = dir.join("writer.lock");
        let guard = AccountLeaseGuard::acquire(&lock_file, None).expect("first lock");
        assert!(AccountLeaseGuard::acquire(&lock_file, None).is_err());
        assert!(std::fs::remove_file(&lock_file).is_err());
        drop(guard);
        let second = AccountLeaseGuard::acquire(&lock_file, None).expect("reacquire after drop");
        drop(second);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn current_pid_detected_as_alive() {
        assert!(windows_process_identity(std::process::id()).is_some());
    }

    #[test]
    fn native_writer_lock_survives_parent_release_while_sidecar_has_its_handle() {
        let dir = std::env::temp_dir().join(format!("tbh-native-writer-{}", Uuid::new_v4()));
        let lock = dir.join("writer.lock");
        let first = AccountLeaseGuard::acquire_native(&lock).unwrap();
        assert!(AccountLeaseGuard::acquire_native(&lock).is_err());
        assert!(AccountLeaseGuard::acquire(&lock, None).is_err());
        let mut child = Command::new("node")
            .args(["-e", "process.stdin.resume()"])
            .stdin(Stdio::piped())
            .spawn().unwrap();
        let process = unsafe { BorrowedHandle::borrow_raw(child.as_raw_handle()) };
        let fence = SidecarLeaseFence::acquire(process, std::slice::from_ref(&lock)).unwrap();
        drop(fence);
        drop(first);
        let rejected_while_child_alive = AccountLeaseGuard::acquire_native(&lock).is_err();
        child.kill().unwrap();
        child.wait().unwrap();
        assert!(rejected_while_child_alive);
        drop(AccountLeaseGuard::acquire_native(&lock).unwrap());
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn compat_inspection_observes_committed_wal_owner_until_release() {
        let dir = std::env::temp_dir().join(format!("tbh-lease-wal-{}", Uuid::new_v4()));
        let legacy = dir.join("writer-lease.sqlite");
        let wal = dir.join("writer-lease.sqlite-wal");
        let mut guard = AccountLeaseGuard::acquire(&dir.join("writer.lock"), Some(&legacy)).unwrap();
        let before_db = std::fs::read(&legacy).unwrap();
        let before_wal = std::fs::read(&wal).unwrap();
        assert!(!before_wal.is_empty());

        let error = check_legacy_writer_lease_idle(&legacy).unwrap_err();
        assert!(error.to_string().contains("holds active writer-lease"));
        assert_eq!(std::fs::read(&legacy).unwrap(), before_db);
        assert_eq!(std::fs::read(&wal).unwrap(), before_wal);
        guard.verify().unwrap();

        guard.release().unwrap();
        drop(guard);
        assert!(check_legacy_writer_lease_idle(&legacy).is_ok());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn pending_release_preserves_a_replaced_nonce() {
        let dir = std::env::temp_dir().join(format!("tbh-release-retry-{}", Uuid::new_v4()));
        let lock = dir.join("writer.lock");
        let legacy = managed_legacy_lease_paths(&dir, "m-76561190000001001");
        let mut guard = AccountLeaseGuard::acquire_many(&lock, &legacy).unwrap();
        let blocker = SqliteConnection::open_readwrite_existing(&legacy[0]).unwrap();
        let tx = blocker.begin_immediate().unwrap();
        let error = guard.release().unwrap_err();
        assert!(error.to_string().contains("writer lease release failed"));
        assert!(AccountLeaseGuard::acquire(&lock, None).is_err());
        tx.execute("UPDATE writer SET nonce='replacement' WHERE singleton=1", &[]).unwrap();
        tx.commit().unwrap();
        guard.release().unwrap();
        let nonce = blocker.prepare("SELECT nonce FROM writer WHERE singleton=1").unwrap()
            .query_one_opt(&[], |row| row.get_string(0)).unwrap();
        assert_eq!(nonce.as_deref(), Some("replacement"));
        drop(blocker);
        drop(guard);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn owned_sidecar_file_fence_survives_parent_copy_drop_and_keeps_claim_readable() {
        let dir = std::env::temp_dir().join(format!("tbh-sidecar-fence-{}", Uuid::new_v4()));
        let legacy = managed_legacy_lease_paths(&dir, "m-76561190000001001");
        let guard = AccountLeaseGuard::acquire_many(&dir.join("writer.lock"), &legacy).unwrap();
        let mut child = Command::new("node")
            .args(["-e", "process.stdin.resume()"])
            .stdin(Stdio::piped())
            .spawn().unwrap();
        let write_transaction = |path: &Path| {
            SqliteConnection::open_readwrite_existing(path)?.exec_batch(
                "BEGIN IMMEDIATE; CREATE TABLE fence_probe(value); ROLLBACK;",
            )
        };
        let check_blocked = || {
            for path in &legacy {
                if OpenOptions::new().write(true).open(path).is_ok() || write_transaction(path).is_ok() {
                    return Err(WinError::Lease("sidecar fence allowed a write transaction".into()));
                }
            }
            Ok(())
        };
        let result = (|| -> Result<()> {
            let process = unsafe { BorrowedHandle::borrow_raw(child.as_raw_handle()) };
            let mut fence = SidecarLeaseFence::acquire(process, &legacy)?;
            guard.verify()?;
            check_blocked()?;
            fence.release()?;
            write_transaction(&legacy[0])?;
            drop(SidecarLeaseFence::acquire(process, &legacy)?);
            check_blocked()
        })();
        let _ = child.kill();
        child.wait().unwrap();
        result.unwrap();
        write_transaction(&legacy[0]).unwrap();
        drop(guard);
        for path in &legacy {
            assert!(check_legacy_writer_lease_idle(path).is_ok());
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn malformed_creation_identity_cannot_displace_live_pid() {
        let pid = i64::from(std::process::id());
        for token in ["", "unknown", "0", "123456789012345678901"] {
            assert!(check_legacy_row_takeover(
                pid,
                "owner",
                Some("owner"),
                Some("windows-filetime-v1"),
                Some(token),
            )
            .is_err());
        }
    }

    #[test]
    fn rust_writer_lease_blocks_concurrent_acquire_and_releases_cleanly() {
        let dir = std::env::temp_dir().join(format!("a3-lease-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let lock_file = dir.join("writer.lock");
        let legacy_db = dir.join("writer-lease.sqlite");

        let guard =
            AccountLeaseGuard::acquire(&lock_file, Some(&legacy_db)).expect("rust acquire first");
        guard.verify().expect("rust verify succeeds while held");
        assert!(AccountLeaseGuard::acquire(&lock_file, Some(&legacy_db)).is_err());
        assert!(check_legacy_writer_lease_idle(&legacy_db).is_err());

        drop(guard);
        assert!(check_legacy_writer_lease_idle(&legacy_db).is_ok());

        let second = AccountLeaseGuard::acquire(&lock_file, Some(&legacy_db))
            .expect("second acquire after release");
        second.verify().expect("second verify succeeds");
        drop(second);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    #[ignore = "TBH legacy Node writer-lease.mjs interop not present in pure-Rust A3"]
    fn bidirectional_cross_engine_mutex_with_node_writer_lease() {
        let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("..")
            .join("..");
        let lease_mjs = repo_root
            .join("app")
            .join("src")
            .join("state")
            .join("writer-lease.mjs");
        assert!(lease_mjs.is_file(), "missing {}", lease_mjs.display());
        let lease_mjs_canon = std::fs::canonicalize(&lease_mjs).unwrap();
        let lease_url = format!(
            "file:///{}",
            lease_mjs_canon
                .to_string_lossy()
                .trim_start_matches(r"\\?\")
                .replace('\\', "/")
        );

        let dir = std::env::temp_dir().join(format!("tbh-cross-lease-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let lock_file = dir.join("writer.lock");
        let legacy_db = dir.join("writer-lease.sqlite");

        // Order A: Rust acquires first -> Node WriterLease must be rejected AND 2nd Rust must be rejected.
        let guard =
            AccountLeaseGuard::acquire(&lock_file, Some(&legacy_db)).expect("rust acquire first");
        guard.verify().expect("rust verify succeeds while held");
        assert!(AccountLeaseGuard::acquire(&lock_file, Some(&legacy_db)).is_err());

        let node_try_acquire = format!(
            "import({:?}).then(m => {{ new m.WriterLease({:?}); console.log('NODE_ACQUIRED'); }}).catch(e => {{ console.error(e.message); process.exit(42); }})",
            lease_url,
            legacy_db.to_string_lossy()
        );
        let st = Command::new("node")
            .args(["--input-type=module", "-e", &node_try_acquire])
            .output()
            .expect("spawn node for order A");
        assert_eq!(
            st.status.code(),
            Some(42),
            "Node must fail when Rust holds lease; stdout={} stderr={}",
            String::from_utf8_lossy(&st.stdout),
            String::from_utf8_lossy(&st.stderr)
        );
        guard.verify().expect("rust lease still intact");
        drop(guard);

        // Order B: Node acquires first and holds -> Rust acquire must fail -> Node releases -> Rust succeeds.
        let node_hold_script = format!(
            "import readline from 'node:readline';\n\
             import({:?}).then(m => {{\n\
               const wl = new m.WriterLease({:?});\n\
               wl.verify();\n\
               console.log('NODE_LOCKED');\n\
               const rl = readline.createInterface({{ input: process.stdin }});\n\
               rl.once('line', () => {{ wl.verify(); wl.close(); console.log('NODE_RELEASED'); process.exit(0); }});\n\
             }}).catch(e => {{ console.error(e); process.exit(99); }});",
            lease_url,
            legacy_db.to_string_lossy()
        );
        let mut child = Command::new("node")
            .args(["--input-type=module", "-e", &node_hold_script])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn node holder");

        let mut reader = std::io::BufReader::new(child.stdout.take().unwrap());
        let mut first_line = String::new();
        std::io::BufRead::read_line(&mut reader, &mut first_line).unwrap();
        assert_eq!(first_line.trim(), "NODE_LOCKED");

        // Rust MUST fail while Node holds writer-lease.sqlite
        let lock2 = dir.join("writer-alt.lock");
        assert!(
            AccountLeaseGuard::acquire(&lock2, Some(&legacy_db)).is_err(),
            "Rust must reject acquire while Node holds writer-lease.sqlite"
        );
        assert!(
            AccountLeaseGuard::acquire(&lock_file, Some(&legacy_db)).is_err(),
            "Rust must reject acquire on primary lock while Node holds writer-lease.sqlite"
        );

        // Ask Node to verify() and release cleanly
        writeln!(child.stdin.as_mut().unwrap(), "release").unwrap();
        child.stdin.as_mut().unwrap().flush().unwrap();
        let mut second_line = String::new();
        std::io::BufRead::read_line(&mut reader, &mut second_line).unwrap();
        assert_eq!(second_line.trim(), "NODE_RELEASED");
        let exit_status = child.wait().unwrap();
        assert!(exit_status.success());

        // Now Rust acquires cleanly and verifies!
        let reacquired = AccountLeaseGuard::acquire(&lock_file, Some(&legacy_db))
            .expect("rust reacquire after node release");
        reacquired.verify().unwrap();
        drop(reacquired);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn dual_legacy_lease_paths_lock_verify_and_rollback_on_conflict() {
        let dir = std::env::temp_dir().join(format!("tbh-dual-lease-{}", Uuid::new_v4()));
        std::fs::create_dir_all(dir.join("managed").join("state")).unwrap();
        let lock_file = dir.join("writer.lock");
        let rust_lease = dir.join("writer-lease.sqlite");
        let node_state_lease = dir.join("managed").join("state").join("writer-lease.sqlite");

        // Hold both paths simultaneously
        let paths = vec![rust_lease.clone(), node_state_lease.clone(), rust_lease.clone()];
        let guard = AccountLeaseGuard::acquire_many(&lock_file, &paths).expect("acquire dual");
        guard.verify().expect("dual verify succeeds");

        // Conflict checks on either path must fail
        assert!(check_legacy_writer_lease_idle(&rust_lease).is_err());
        assert!(check_legacy_writer_lease_idle(&node_state_lease).is_err());

        drop(guard);
        assert!(check_legacy_writer_lease_idle(&rust_lease).is_ok());
        assert!(check_legacy_writer_lease_idle(&node_state_lease).is_ok());

        // Partial conflict rollback test: hold node_state_lease alone via alt_lock, then attempt
        // acquire_many([rust_lease, node_state_lease]) via lock_file -> must fail AND release rust_lease!
        let alt_lock = dir.join("alt.lock");
        let hold_second =
            AccountLeaseGuard::acquire(&alt_lock, Some(&node_state_lease)).expect("hold 2nd");
        assert!(AccountLeaseGuard::acquire_many(&lock_file, &[rust_lease.clone(), node_state_lease.clone()]).is_err());
        assert!(check_legacy_writer_lease_idle(&rust_lease).is_ok(), "1st claim must roll back if 2nd conflicts");
        drop(hold_second);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
