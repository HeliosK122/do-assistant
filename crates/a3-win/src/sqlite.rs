use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::os::windows::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::ptr::{null, null_mut};
use uuid::Uuid;

use crate::layout::{canonical_location, reject_leaf_in_local_directory};
use crate::{Result, WinError};

pub const SQLITE_OK: i32 = 0;
pub const SQLITE_ROW: i32 = 100;
pub const SQLITE_DONE: i32 = 101;

pub const SQLITE_OPEN_READONLY: i32 = 0x0000_0001;
pub const SQLITE_OPEN_READWRITE: i32 = 0x0000_0002;
pub const SQLITE_OPEN_CREATE: i32 = 0x0000_0004;
pub const SQLITE_OPEN_URI: i32 = 0x0000_0040;
pub const SQLITE_OPEN_NOMUTEX: i32 = 0x0000_8000;

pub const SQLITE_INTEGER: i32 = 1;
pub const SQLITE_FLOAT: i32 = 2;
pub const SQLITE_TEXT: i32 = 3;
pub const SQLITE_BLOB: i32 = 4;
pub const SQLITE_NULL: i32 = 5;

const SQLITE_TRANSIENT: isize = -1;
const LOAD_LIBRARY_SEARCH_SYSTEM32: u32 = 0x0000_0800;

#[repr(C)]
pub struct Sqlite3 {
    _private: [u8; 0],
}

#[repr(C)]
pub struct Sqlite3Stmt {
    _private: [u8; 0],
}

#[link(name = "kernel32")]
extern "system" {
    fn LoadLibraryExW(name: *const u16, file: *mut c_void, flags: u32) -> *mut c_void;
    fn GetSystemDirectoryW(buffer: *mut u16, size: u32) -> u32;
    fn GetProcAddress(h_module: *mut c_void, lp_proc_name: *const c_char) -> *mut c_void;
}

struct WinsqliteApi {
    sqlite3_open_v2: unsafe extern "C" fn(*const c_char, *mut *mut Sqlite3, c_int, *const c_char) -> c_int,
    sqlite3_close_v2: unsafe extern "C" fn(*mut Sqlite3) -> c_int,
    sqlite3_errmsg: unsafe extern "C" fn(*mut Sqlite3) -> *const c_char,
    sqlite3_exec: unsafe extern "C" fn(*mut Sqlite3, *const c_char, *const c_void, *mut c_void, *mut *mut c_char) -> c_int,
    sqlite3_free: unsafe extern "C" fn(*mut c_void),
    sqlite3_prepare_v2: unsafe extern "C" fn(*mut Sqlite3, *const c_char, c_int, *mut *mut Sqlite3Stmt, *mut *const c_char) -> c_int,
    sqlite3_step: unsafe extern "C" fn(*mut Sqlite3Stmt) -> c_int,
    sqlite3_finalize: unsafe extern "C" fn(*mut Sqlite3Stmt) -> c_int,
    sqlite3_reset: unsafe extern "C" fn(*mut Sqlite3Stmt) -> c_int,
    sqlite3_clear_bindings: unsafe extern "C" fn(*mut Sqlite3Stmt) -> c_int,
    sqlite3_changes: unsafe extern "C" fn(*mut Sqlite3) -> c_int,
    sqlite3_busy_timeout: unsafe extern "C" fn(*mut Sqlite3, c_int) -> c_int,
    sqlite3_get_autocommit: unsafe extern "C" fn(*mut Sqlite3) -> c_int,
    sqlite3_bind_null: unsafe extern "C" fn(*mut Sqlite3Stmt, c_int) -> c_int,
    sqlite3_bind_int64: unsafe extern "C" fn(*mut Sqlite3Stmt, c_int, i64) -> c_int,
    sqlite3_bind_double: unsafe extern "C" fn(*mut Sqlite3Stmt, c_int, f64) -> c_int,
    sqlite3_bind_text: unsafe extern "C" fn(*mut Sqlite3Stmt, c_int, *const c_char, c_int, isize) -> c_int,
    sqlite3_bind_blob: unsafe extern "C" fn(*mut Sqlite3Stmt, c_int, *const c_void, c_int, isize) -> c_int,
    sqlite3_column_type: unsafe extern "C" fn(*mut Sqlite3Stmt, c_int) -> c_int,
    sqlite3_column_int64: unsafe extern "C" fn(*mut Sqlite3Stmt, c_int) -> i64,
    sqlite3_column_double: unsafe extern "C" fn(*mut Sqlite3Stmt, c_int) -> f64,
    sqlite3_column_text: unsafe extern "C" fn(*mut Sqlite3Stmt, c_int) -> *const u8,
    sqlite3_column_blob: unsafe extern "C" fn(*mut Sqlite3Stmt, c_int) -> *const c_void,
    sqlite3_column_bytes: unsafe extern "C" fn(*mut Sqlite3Stmt, c_int) -> c_int,
}

static WINSQLITE_API: std::sync::OnceLock<std::result::Result<WinsqliteApi, String>> =
    std::sync::OnceLock::new();

fn load_symbol<T>(module: *mut c_void, name: &[u8]) -> std::result::Result<T, String> {
    debug_assert!(name.ends_with(&[0]));
    let ptr = unsafe { GetProcAddress(module, name.as_ptr().cast()) };
    if ptr.is_null() {
        let sym = std::str::from_utf8(&name[..name.len() - 1]).unwrap_or("<sym>");
        return Err(format!("winsqlite3.dll missing symbol {sym}"));
    }
    Ok(unsafe { std::mem::transmute_copy(&ptr) })
}

fn ensure_winsqlite_api() -> Result<&'static WinsqliteApi> {
    let res = WINSQLITE_API.get_or_init(|| {
        use std::os::windows::ffi::OsStringExt;
        let mut buffer = [0u16; 260];
        let size = unsafe { GetSystemDirectoryW(buffer.as_mut_ptr(), buffer.len() as u32) } as usize;
        if size == 0 || size >= buffer.len() {
            return Err("failed to locate the Windows system directory".to_string());
        }
        let dll = PathBuf::from(std::ffi::OsString::from_wide(&buffer[..size]))
            .join("winsqlite3.dll");
        let name: Vec<_> = dll.as_os_str().encode_wide().chain([0]).collect();
        let module = unsafe {
            LoadLibraryExW(name.as_ptr(), null_mut(), LOAD_LIBRARY_SEARCH_SYSTEM32)
        };
        if module.is_null() {
            return Err("failed to load Windows system winsqlite3.dll".to_string());
        }
        Ok(WinsqliteApi {
            sqlite3_open_v2: load_symbol(module, b"sqlite3_open_v2\0")?,
            sqlite3_close_v2: load_symbol(module, b"sqlite3_close_v2\0")?,
            sqlite3_errmsg: load_symbol(module, b"sqlite3_errmsg\0")?,
            sqlite3_exec: load_symbol(module, b"sqlite3_exec\0")?,
            sqlite3_free: load_symbol(module, b"sqlite3_free\0")?,
            sqlite3_prepare_v2: load_symbol(module, b"sqlite3_prepare_v2\0")?,
            sqlite3_step: load_symbol(module, b"sqlite3_step\0")?,
            sqlite3_finalize: load_symbol(module, b"sqlite3_finalize\0")?,
            sqlite3_reset: load_symbol(module, b"sqlite3_reset\0")?,
            sqlite3_clear_bindings: load_symbol(module, b"sqlite3_clear_bindings\0")?,
            sqlite3_changes: load_symbol(module, b"sqlite3_changes\0")?,
            sqlite3_busy_timeout: load_symbol(module, b"sqlite3_busy_timeout\0")?,
            sqlite3_get_autocommit: load_symbol(module, b"sqlite3_get_autocommit\0")?,
            sqlite3_bind_null: load_symbol(module, b"sqlite3_bind_null\0")?,
            sqlite3_bind_int64: load_symbol(module, b"sqlite3_bind_int64\0")?,
            sqlite3_bind_double: load_symbol(module, b"sqlite3_bind_double\0")?,
            sqlite3_bind_text: load_symbol(module, b"sqlite3_bind_text\0")?,
            sqlite3_bind_blob: load_symbol(module, b"sqlite3_bind_blob\0")?,
            sqlite3_column_type: load_symbol(module, b"sqlite3_column_type\0")?,
            sqlite3_column_int64: load_symbol(module, b"sqlite3_column_int64\0")?,
            sqlite3_column_double: load_symbol(module, b"sqlite3_column_double\0")?,
            sqlite3_column_text: load_symbol(module, b"sqlite3_column_text\0")?,
            sqlite3_column_blob: load_symbol(module, b"sqlite3_column_blob\0")?,
            sqlite3_column_bytes: load_symbol(module, b"sqlite3_column_bytes\0")?,
        })
    });
    res.as_ref().map_err(|msg| WinError::Sqlite {
        code: -1,
        message: msg.clone(),
    })
}

#[inline]
fn api() -> &'static WinsqliteApi {
    WINSQLITE_API
        .get()
        .and_then(|r| r.as_ref().ok())
        .expect("winsqlite3 initialized during SqliteConnection::open")
}

unsafe fn sqlite3_open_v2(filename: *const c_char, pp_db: *mut *mut Sqlite3, flags: c_int, z_vfs: *const c_char) -> c_int {
    (api().sqlite3_open_v2)(filename, pp_db, flags, z_vfs)
}
unsafe fn sqlite3_close_v2(db: *mut Sqlite3) -> c_int {
    (api().sqlite3_close_v2)(db)
}
unsafe fn sqlite3_errmsg(db: *mut Sqlite3) -> *const c_char {
    (api().sqlite3_errmsg)(db)
}
unsafe fn sqlite3_exec(db: *mut Sqlite3, sql: *const c_char, callback: *const c_void, arg: *mut c_void, errmsg: *mut *mut c_char) -> c_int {
    (api().sqlite3_exec)(db, sql, callback, arg, errmsg)
}
unsafe fn sqlite3_free(ptr: *mut c_void) {
    (api().sqlite3_free)(ptr)
}
unsafe fn sqlite3_prepare_v2(db: *mut Sqlite3, z_sql: *const c_char, n_byte: c_int, pp_stmt: *mut *mut Sqlite3Stmt, pz_tail: *mut *const c_char) -> c_int {
    (api().sqlite3_prepare_v2)(db, z_sql, n_byte, pp_stmt, pz_tail)
}
unsafe fn sqlite3_step(stmt: *mut Sqlite3Stmt) -> c_int {
    (api().sqlite3_step)(stmt)
}
unsafe fn sqlite3_finalize(stmt: *mut Sqlite3Stmt) -> c_int {
    (api().sqlite3_finalize)(stmt)
}
unsafe fn sqlite3_reset(stmt: *mut Sqlite3Stmt) -> c_int {
    (api().sqlite3_reset)(stmt)
}
unsafe fn sqlite3_clear_bindings(stmt: *mut Sqlite3Stmt) -> c_int {
    (api().sqlite3_clear_bindings)(stmt)
}
unsafe fn sqlite3_changes(db: *mut Sqlite3) -> c_int {
    (api().sqlite3_changes)(db)
}
unsafe fn sqlite3_busy_timeout(db: *mut Sqlite3, ms: c_int) -> c_int {
    (api().sqlite3_busy_timeout)(db, ms)
}
unsafe fn sqlite3_get_autocommit(db: *mut Sqlite3) -> c_int {
    (api().sqlite3_get_autocommit)(db)
}
unsafe fn sqlite3_bind_null(stmt: *mut Sqlite3Stmt, idx: c_int) -> c_int {
    (api().sqlite3_bind_null)(stmt, idx)
}
unsafe fn sqlite3_bind_int64(stmt: *mut Sqlite3Stmt, idx: c_int, val: i64) -> c_int {
    (api().sqlite3_bind_int64)(stmt, idx, val)
}
unsafe fn sqlite3_bind_double(stmt: *mut Sqlite3Stmt, idx: c_int, val: f64) -> c_int {
    (api().sqlite3_bind_double)(stmt, idx, val)
}
unsafe fn sqlite3_bind_text(stmt: *mut Sqlite3Stmt, idx: c_int, val: *const c_char, len: c_int, destructor: isize) -> c_int {
    (api().sqlite3_bind_text)(stmt, idx, val, len, destructor)
}
unsafe fn sqlite3_bind_blob(stmt: *mut Sqlite3Stmt, idx: c_int, val: *const c_void, len: c_int, destructor: isize) -> c_int {
    (api().sqlite3_bind_blob)(stmt, idx, val, len, destructor)
}
unsafe fn sqlite3_column_type(stmt: *mut Sqlite3Stmt, col: c_int) -> c_int {
    (api().sqlite3_column_type)(stmt, col)
}
unsafe fn sqlite3_column_int64(stmt: *mut Sqlite3Stmt, col: c_int) -> i64 {
    (api().sqlite3_column_int64)(stmt, col)
}
unsafe fn sqlite3_column_double(stmt: *mut Sqlite3Stmt, col: c_int) -> f64 {
    (api().sqlite3_column_double)(stmt, col)
}
unsafe fn sqlite3_column_text(stmt: *mut Sqlite3Stmt, col: c_int) -> *const u8 {
    (api().sqlite3_column_text)(stmt, col)
}
unsafe fn sqlite3_column_blob(stmt: *mut Sqlite3Stmt, col: c_int) -> *const c_void {
    (api().sqlite3_column_blob)(stmt, col)
}
unsafe fn sqlite3_column_bytes(stmt: *mut Sqlite3Stmt, col: c_int) -> c_int {
    (api().sqlite3_column_bytes)(stmt, col)
}

#[derive(Debug, Clone)]
pub enum SqlValue<'a> {
    Null,
    Int(i64),
    Float(f64),
    Text(&'a str),
    Blob(&'a [u8]),
}

impl<'a> From<i64> for SqlValue<'a> {
    fn from(v: i64) -> Self {
        Self::Int(v)
    }
}
impl<'a> From<i32> for SqlValue<'a> {
    fn from(v: i32) -> Self {
        Self::Int(i64::from(v))
    }
}
impl<'a> From<f64> for SqlValue<'a> {
    fn from(v: f64) -> Self {
        Self::Float(v)
    }
}
impl<'a> From<&'a str> for SqlValue<'a> {
    fn from(v: &'a str) -> Self {
        Self::Text(v)
    }
}
impl<'a> From<&'a String> for SqlValue<'a> {
    fn from(v: &'a String) -> Self {
        Self::Text(v.as_str())
    }
}
impl<'a> From<&'a [u8]> for SqlValue<'a> {
    fn from(v: &'a [u8]) -> Self {
        Self::Blob(v)
    }
}
impl<'a, T> From<Option<T>> for SqlValue<'a>
where
    T: Into<SqlValue<'a>>,
{
    fn from(v: Option<T>) -> Self {
        match v {
            Some(inner) => inner.into(),
            None => Self::Null,
        }
    }
}

pub struct SqliteConnection {
    db: *mut Sqlite3,
    temp_snapshot_dir: Option<PathBuf>,
}

unsafe impl Send for SqliteConnection {}

impl Drop for SqliteConnection {
    fn drop(&mut self) {
        if !self.db.is_null() {
            unsafe {
                sqlite3_close_v2(self.db);
            }
            self.db = null_mut();
        }
        if let Some(ref dir) = self.temp_snapshot_dir {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

fn c_path(path: &Path) -> Result<CString> {
    let text = path.to_string_lossy();
    CString::new(text.as_bytes()).map_err(|e| WinError::Sqlite {
        code: -1,
        message: format!("invalid database path: {e}"),
    })
}

fn sqlite_immutable_uri(path: &Path) -> Result<CString> {
    let raw = path.to_string_lossy();
    let mut encoded = String::with_capacity(raw.len() + 24);
    encoded.push_str("file:");
    // Encode the extended-path prefix too. Dropping it reintroduces the
    // normal Win32 length limit or changes the local volume namespace.
    for &b in raw.as_bytes() {
        let keep = b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~');
        if keep {
            encoded.push(b as char);
        } else {
            use std::fmt::Write;
            let _ = write!(encoded, "%{b:02X}");
        }
    }
    encoded.push_str("?immutable=1");
    CString::new(encoded.into_bytes()).map_err(|e| WinError::Sqlite {
        code: -1,
        message: format!("invalid database URI: {e}"),
    })
}

fn sqlite_sidecar(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(suffix);
    PathBuf::from(name)
}

fn database_path(path: &Path) -> Result<PathBuf> {
    let local = canonical_location(path)?;
    for suffix in ["-wal", "-shm", "-journal"] {
        reject_leaf_in_local_directory(&sqlite_sidecar(&local, suffix))?;
    }
    Ok(local)
}

fn read_errmsg(db: *mut Sqlite3) -> String {
    if db.is_null() {
        return "null sqlite3 handle".into();
    }
    let ptr = unsafe { sqlite3_errmsg(db) };
    if ptr.is_null() {
        return "unknown sqlite error".into();
    }
    unsafe { CStr::from_ptr(ptr) }
        .to_string_lossy()
        .into_owned()
}

impl SqliteConnection {
    fn open_with_cpath(cstr: &CString, flags: c_int, busy_timeout_ms: Option<i32>, init_sql: &str) -> Result<Self> {
        ensure_winsqlite_api()?;
        let mut db = null_mut();
        let rc = unsafe { sqlite3_open_v2(cstr.as_ptr(), &mut db, flags, null()) };
        if rc != SQLITE_OK {
            let msg = read_errmsg(db);
            if !db.is_null() {
                unsafe { sqlite3_close_v2(db) };
            }
            return Err(WinError::Sqlite {
                code: rc,
                message: msg,
            });
        }
        let conn = Self {
            db,
            temp_snapshot_dir: None,
        };
        if let Some(ms) = busy_timeout_ms {
            unsafe { sqlite3_busy_timeout(conn.db, ms) };
        }
        // SQLite must not spill a temporary sort to an unverified TEMP drive.
        conn.exec_batch("PRAGMA temp_store=MEMORY;")?;
        conn.exec_batch(init_sql)?;
        Ok(conn)
    }

    pub fn open_readonly(path: &Path) -> Result<Self> {
        let cstr = c_path(&database_path(path)?)?;
        Self::open_with_cpath(
            &cstr,
            SQLITE_OPEN_READONLY | SQLITE_OPEN_NOMUTEX,
            Some(5000),
            "PRAGMA query_only=ON; PRAGMA mmap_size=0; PRAGMA cache_size=-512;",
        )
    }

    /// Zero-side-effect readonly opener for legacy/offline sources:
    /// - When no non-empty `-wal` exists alongside `path`, opens via `?immutable=1` URI so
    ///   SQLite never creates `-wal`/`-shm` or modifies existing `-shm` timestamps.
    /// - When a non-empty `-wal` exists, copies main + `-wal` bytes into an isolated temp directory,
    ///   replays WAL frames there, and deletes the temp directory when the connection drops,
    ///   preserving every committed WAL record while leaving the source directory 100% untouched.
    pub fn open_readonly_zero_touch(path: &Path) -> Result<Self> {
        let path = database_path(path)?;
        if !path.is_file() {
            return Err(WinError::Sqlite {
                code: 14,
                message: format!("database file does not exist: {}", path.display()),
            });
        }
        let wal_path = sqlite_sidecar(&path, "-wal");
        let wal_len = std::fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);
        if wal_len == 0 {
            let uri = sqlite_immutable_uri(&path)?;
            return Self::open_with_cpath(
                &uri,
                SQLITE_OPEN_READONLY | SQLITE_OPEN_URI | SQLITE_OPEN_NOMUTEX,
                None,
                "PRAGMA query_only=ON; PRAGMA mmap_size=0; PRAGMA cache_size=-512;",
            );
        }

        let snap_dir = canonical_location(&std::env::temp_dir())?
            .join(format!("tbh-sqlite-ro-snap-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&snap_dir)?;
        let snap_db = snap_dir.join("snapshot.sqlite");
        let snap_wal = snap_dir.join("snapshot.sqlite-wal");
        if let Err(err) = (|| -> Result<()> {
            std::fs::copy(&path, &snap_db)?;
            std::fs::copy(&wal_path, &snap_wal)?;
            // Checkpoint WAL into the isolated snapshot copy so all committed WAL frames are materialized.
            let rw = Self::open_with_cpath(
                &c_path(&snap_db)?,
                SQLITE_OPEN_READWRITE | SQLITE_OPEN_NOMUTEX,
                Some(5000),
                "PRAGMA wal_checkpoint(TRUNCATE);",
            )?;
            drop(rw);
            Ok(())
        })() {
            let _ = std::fs::remove_dir_all(&snap_dir);
            return Err(err);
        }

        let mut conn = Self::open_with_cpath(
            &c_path(&snap_db)?,
            SQLITE_OPEN_READONLY | SQLITE_OPEN_NOMUTEX,
            Some(5000),
            "PRAGMA query_only=ON; PRAGMA mmap_size=0; PRAGMA cache_size=-512;",
        )?;
        conn.temp_snapshot_dir = Some(snap_dir);
        Ok(conn)
    }

    pub fn open_readwrite_existing(path: &Path) -> Result<Self> {
        let cstr = c_path(&database_path(path)?)?;
        Self::open_with_cpath(
            &cstr,
            SQLITE_OPEN_READWRITE | SQLITE_OPEN_NOMUTEX,
            Some(5000),
            "PRAGMA synchronous=FULL; PRAGMA mmap_size=0; PRAGMA cache_size=-512;",
        )
    }

    pub fn open_readwrite_create(path: &Path) -> Result<Self> {
        let path = database_path(path)?;
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let cstr = c_path(&path)?;
        Self::open_with_cpath(
            &cstr,
            SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_NOMUTEX,
            Some(5000),
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON; PRAGMA mmap_size=0; PRAGMA cache_size=-512;",
        )
    }

    pub fn open_in_memory() -> Result<Self> {
        let cstr = CString::new(":memory:").unwrap();
        Self::open_with_cpath(
            &cstr,
            SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_NOMUTEX,
            None,
            "PRAGMA foreign_keys=ON;",
        )
    }

    pub fn shrink_memory(&self) {
        let _ = self.exec_batch("PRAGMA shrink_memory;");
    }

    pub fn exec_batch(&self, sql: &str) -> Result<()> {
        let cstr = CString::new(sql).map_err(|e| WinError::Sqlite {
            code: -1,
            message: format!("SQL contains NUL: {e}"),
        })?;
        let mut err_ptr: *mut c_char = null_mut();
        let rc = unsafe { sqlite3_exec(self.db, cstr.as_ptr(), null(), null_mut(), &mut err_ptr) };
        if rc != SQLITE_OK {
            let msg = if !err_ptr.is_null() {
                let s = unsafe { CStr::from_ptr(err_ptr) }
                    .to_string_lossy()
                    .into_owned();
                unsafe { sqlite3_free(err_ptr.cast()) };
                s
            } else {
                read_errmsg(self.db)
            };
            return Err(WinError::Sqlite {
                code: rc,
                message: msg,
            });
        }
        Ok(())
    }

    pub fn prepare(&self, sql: &str) -> Result<SqliteStatement<'_>> {
        let cstr = CString::new(sql).map_err(|e| WinError::Sqlite {
            code: -1,
            message: format!("SQL contains NUL: {e}"),
        })?;
        let mut stmt = null_mut();
        let rc = unsafe {
            sqlite3_prepare_v2(
                self.db,
                cstr.as_ptr(),
                c_int::try_from(cstr.as_bytes().len()).unwrap_or(-1),
                &mut stmt,
                null_mut(),
            )
        };
        if rc != SQLITE_OK || stmt.is_null() {
            return Err(WinError::Sqlite {
                code: rc,
                message: read_errmsg(self.db),
            });
        }
        Ok(SqliteStatement { conn: self, stmt })
    }

    pub fn execute(&self, sql: &str, params: &[SqlValue<'_>]) -> Result<usize> {
        let mut stmt = self.prepare(sql)?;
        stmt.execute(params)
    }

    pub fn changes(&self) -> usize {
        usize::try_from(unsafe { sqlite3_changes(self.db) }).unwrap_or(0)
    }

    pub fn is_in_transaction(&self) -> bool {
        unsafe { sqlite3_get_autocommit(self.db) == 0 }
    }

    pub fn begin_immediate(&self) -> Result<SqliteTx<'_>> {
        self.exec_batch("BEGIN IMMEDIATE;")?;
        Ok(SqliteTx {
            conn: self,
            committed: false,
        })
    }

    pub fn begin_readonly(&self) -> Result<SqliteTx<'_>> {
        self.exec_batch("BEGIN;")?;
        Ok(SqliteTx {
            conn: self,
            committed: false,
        })
    }
}

pub struct SqliteTx<'a> {
    conn: &'a SqliteConnection,
    committed: bool,
}

impl std::ops::Deref for SqliteTx<'_> {
    type Target = SqliteConnection;

    fn deref(&self) -> &Self::Target {
        self.conn
    }
}

impl<'a> SqliteTx<'a> {
    pub fn commit(mut self) -> Result<()> {
        self.conn.exec_batch("COMMIT;")?;
        self.committed = true;
        Ok(())
    }

    pub fn rollback(mut self) -> Result<()> {
        self.conn.exec_batch("ROLLBACK;")?;
        self.committed = true;
        Ok(())
    }
}

impl Drop for SqliteTx<'_> {
    fn drop(&mut self) {
        if !self.committed && self.conn.is_in_transaction() {
            let _ = self.conn.exec_batch("ROLLBACK;");
        }
    }
}

pub struct SqliteStatement<'a> {
    conn: &'a SqliteConnection,
    stmt: *mut Sqlite3Stmt,
}

impl Drop for SqliteStatement<'_> {
    fn drop(&mut self) {
        if !self.stmt.is_null() {
            unsafe {
                sqlite3_finalize(self.stmt);
            }
            self.stmt = null_mut();
        }
    }
}

impl<'a> SqliteStatement<'a> {
    pub fn bind_all(&mut self, params: &[SqlValue<'_>]) -> Result<()> {
        unsafe {
            sqlite3_reset(self.stmt);
            sqlite3_clear_bindings(self.stmt);
        }
        for (i, param) in params.iter().enumerate() {
            let idx = c_int::try_from(i + 1).map_err(|_| WinError::Sqlite {
                code: -1,
                message: "too many SQL parameters".into(),
            })?;
            let rc = match param {
                SqlValue::Null => unsafe { sqlite3_bind_null(self.stmt, idx) },
                SqlValue::Int(v) => unsafe { sqlite3_bind_int64(self.stmt, idx, *v) },
                SqlValue::Float(v) => unsafe { sqlite3_bind_double(self.stmt, idx, *v) },
                SqlValue::Text(s) => {
                    let bytes = s.as_bytes();
                    let len = c_int::try_from(bytes.len()).map_err(|_| WinError::Sqlite {
                        code: -1,
                        message: "text parameter exceeds i32::MAX".into(),
                    })?;
                    let ptr = if bytes.is_empty() {
                        c"".as_ptr()
                    } else {
                        bytes.as_ptr().cast::<c_char>()
                    };
                    unsafe { sqlite3_bind_text(self.stmt, idx, ptr, len, SQLITE_TRANSIENT) }
                }
                SqlValue::Blob(b) => {
                    let len = c_int::try_from(b.len()).map_err(|_| WinError::Sqlite {
                        code: -1,
                        message: "blob parameter exceeds i32::MAX".into(),
                    })?;
                    let ptr = if b.is_empty() {
                        b"\0".as_ptr().cast::<c_void>()
                    } else {
                        b.as_ptr().cast::<c_void>()
                    };
                    unsafe { sqlite3_bind_blob(self.stmt, idx, ptr, len, SQLITE_TRANSIENT) }
                }
            };
            if rc != SQLITE_OK {
                return Err(WinError::Sqlite {
                    code: rc,
                    message: read_errmsg(self.conn.db),
                });
            }
        }
        Ok(())
    }

    pub fn execute(&mut self, params: &[SqlValue<'_>]) -> Result<usize> {
        self.bind_all(params)?;
        let rc = unsafe { sqlite3_step(self.stmt) };
        if rc != SQLITE_DONE && rc != SQLITE_ROW {
            let msg = read_errmsg(self.conn.db);
            unsafe { sqlite3_reset(self.stmt) };
            return Err(WinError::Sqlite {
                code: rc,
                message: msg,
            });
        }
        let changes = self.conn.changes();
        unsafe { sqlite3_reset(self.stmt) };
        Ok(changes)
    }

    pub fn query_map<T, F>(&mut self, params: &[SqlValue<'_>], mut f: F) -> Result<Vec<T>>
    where
        F: FnMut(&SqliteRow<'_>) -> Result<T>,
    {
        self.bind_all(params)?;
        let mut results = Vec::new();
        loop {
            let rc = unsafe { sqlite3_step(self.stmt) };
            match rc {
                SQLITE_ROW => {
                    let row = SqliteRow {
                        stmt: self.stmt,
                        _marker: std::marker::PhantomData,
                    };
                    match f(&row) {
                        Ok(item) => results.push(item),
                        Err(err) => {
                            unsafe { sqlite3_reset(self.stmt) };
                            return Err(err);
                        }
                    }
                }
                SQLITE_DONE => {
                    unsafe { sqlite3_reset(self.stmt) };
                    return Ok(results);
                }
                _ => {
                    let msg = read_errmsg(self.conn.db);
                    unsafe { sqlite3_reset(self.stmt) };
                    return Err(WinError::Sqlite {
                        code: rc,
                        message: msg,
                    });
                }
            }
        }
    }

    pub fn query_each<F>(&mut self, params: &[SqlValue<'_>], mut f: F) -> Result<()>
    where
        F: FnMut(&SqliteRow<'_>) -> Result<()>,
    {
        self.bind_all(params)?;
        loop {
            let rc = unsafe { sqlite3_step(self.stmt) };
            match rc {
                SQLITE_ROW => {
                    let row = SqliteRow {
                        stmt: self.stmt,
                        _marker: std::marker::PhantomData,
                    };
                    if let Err(err) = f(&row) {
                        unsafe { sqlite3_reset(self.stmt) };
                        return Err(err);
                    }
                }
                SQLITE_DONE => {
                    unsafe { sqlite3_reset(self.stmt) };
                    return Ok(());
                }
                _ => {
                    let msg = read_errmsg(self.conn.db);
                    unsafe { sqlite3_reset(self.stmt) };
                    return Err(WinError::Sqlite {
                        code: rc,
                        message: msg,
                    });
                }
            }
        }
    }

    pub fn query_one_opt<T, F>(&mut self, params: &[SqlValue<'_>], mut f: F) -> Result<Option<T>>
    where
        F: FnMut(&SqliteRow<'_>) -> Result<T>,
    {
        self.bind_all(params)?;
        let rc = unsafe { sqlite3_step(self.stmt) };
        let res = match rc {
            SQLITE_ROW => {
                let row = SqliteRow {
                    stmt: self.stmt,
                    _marker: std::marker::PhantomData,
                };
                f(&row).map(Some)
            }
            SQLITE_DONE => Ok(None),
            _ => Err(WinError::Sqlite {
                code: rc,
                message: read_errmsg(self.conn.db),
            }),
        };
        unsafe { sqlite3_reset(self.stmt) };
        res
    }
}

pub struct SqliteRow<'a> {
    stmt: *mut Sqlite3Stmt,
    _marker: std::marker::PhantomData<&'a Sqlite3Stmt>,
}

impl<'a> SqliteRow<'a> {
    pub fn column_type(&self, col: usize) -> i32 {
        unsafe { sqlite3_column_type(self.stmt, col as c_int) }
    }

    pub fn is_null(&self, col: usize) -> bool {
        self.column_type(col) == SQLITE_NULL
    }

    pub fn get_i64(&self, col: usize) -> Result<i64> {
        if self.is_null(col) {
            return Err(WinError::Sqlite {
                code: -1,
                message: format!("column {col} is NULL"),
            });
        }
        Ok(unsafe { sqlite3_column_int64(self.stmt, col as c_int) })
    }

    pub fn get_opt_i64(&self, col: usize) -> Result<Option<i64>> {
        if self.is_null(col) {
            Ok(None)
        } else {
            Ok(Some(unsafe { sqlite3_column_int64(self.stmt, col as c_int) }))
        }
    }

    pub fn get_f64(&self, col: usize) -> Result<f64> {
        if self.is_null(col) {
            return Err(WinError::Sqlite {
                code: -1,
                message: format!("column {col} is NULL"),
            });
        }
        Ok(unsafe { sqlite3_column_double(self.stmt, col as c_int) })
    }

    pub fn get_str(&self, col: usize) -> Result<&str> {
        if self.is_null(col) {
            return Err(WinError::Sqlite {
                code: -1,
                message: format!("column {col} is NULL"),
            });
        }
        let ptr = unsafe { sqlite3_column_text(self.stmt, col as c_int) };
        let len = unsafe { sqlite3_column_bytes(self.stmt, col as c_int) } as usize;
        if ptr.is_null() || len == 0 {
            return Ok("");
        }
        let bytes = unsafe { std::slice::from_raw_parts(ptr, len) };
        std::str::from_utf8(bytes).map_err(|e| WinError::Sqlite {
            code: -1,
            message: format!("invalid UTF-8 in column {col}: {e}"),
        })
    }

    pub fn get_string(&self, col: usize) -> Result<String> {
        if self.is_null(col) {
            return Err(WinError::Sqlite {
                code: -1,
                message: format!("column {col} is NULL"),
            });
        }
        let ptr = unsafe { sqlite3_column_text(self.stmt, col as c_int) };
        let len = unsafe { sqlite3_column_bytes(self.stmt, col as c_int) } as usize;
        if ptr.is_null() || len == 0 {
            return Ok(String::new());
        }
        let bytes = unsafe { std::slice::from_raw_parts(ptr, len) };
        String::from_utf8(bytes.to_vec()).map_err(|e| WinError::Sqlite {
            code: -1,
            message: format!("invalid UTF-8 in column {col}: {e}"),
        })
    }

    pub fn get_opt_string(&self, col: usize) -> Result<Option<String>> {
        if self.is_null(col) {
            Ok(None)
        } else {
            Ok(Some(self.get_string(col)?))
        }
    }

    pub fn get_blob(&self, col: usize) -> Result<Vec<u8>> {
        if self.is_null(col) {
            return Err(WinError::Sqlite {
                code: -1,
                message: format!("column {col} is NULL"),
            });
        }
        let ptr = unsafe { sqlite3_column_blob(self.stmt, col as c_int) };
        let len = unsafe { sqlite3_column_bytes(self.stmt, col as c_int) } as usize;
        if ptr.is_null() || len == 0 {
            return Ok(Vec::new());
        }
        let bytes = unsafe { std::slice::from_raw_parts(ptr.cast::<u8>(), len) };
        Ok(bytes.to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sqlite_wal_roundtrip() {
        let dir = std::env::temp_dir().join(format!("tbh-sqlite-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db_path = dir.join("test.sqlite");
        {
            let conn = SqliteConnection::open_readwrite_create(&db_path).expect("open rw");
            conn.exec_batch("CREATE TABLE kv(k TEXT PRIMARY KEY, v BLOB, n INTEGER);")
                .expect("ddl");
            let tx = conn.begin_immediate().expect("tx");
            conn.execute(
                "INSERT INTO kv VALUES(?, ?, ?)",
                &[
                    SqlValue::Text("alpha"),
                    SqlValue::Blob(b"\x01\x02\x03"),
                    SqlValue::Int(42),
                ],
            )
            .expect("insert");
            tx.commit().expect("commit");
        }
        {
            let ro = SqliteConnection::open_readonly(&db_path).expect("open ro");
            let mut stmt = ro
                .prepare("SELECT k, v, n FROM kv WHERE k = ?")
                .expect("prepare");
            let got = stmt
                .query_one_opt(&[SqlValue::Text("alpha")], |row| {
                    Ok((row.get_string(0)?, row.get_blob(1)?, row.get_i64(2)?))
                })
                .expect("query")
                .expect("row");
            assert_eq!(got.0, "alpha");
            assert_eq!(got.1, b"\x01\x02\x03");
            assert_eq!(got.2, 42);
            assert!(ro.execute("DELETE FROM kv", &[]).is_err());
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn readonly_zero_touch_preserves_wal_and_source_directory() {
        let dir = std::env::temp_dir().join(format!("tbh-sqlite-zt-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("wal_source.sqlite");

        // Case 1: Closed WAL DB -> immutable=1 creates zero -wal/-shm sidecars
        {
            let conn = SqliteConnection::open_readwrite_create(&db_path).unwrap();
            conn.exec_batch("CREATE TABLE kv(k TEXT PRIMARY KEY, v INTEGER);")
                .unwrap();
            let tx = conn.begin_immediate().unwrap();
            conn.execute("INSERT INTO kv VALUES('k1', 100)", &[]).unwrap();
            tx.commit().unwrap();
            conn.exec_batch("PRAGMA wal_checkpoint(TRUNCATE);").unwrap();
        }
        let before_closed: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(before_closed, vec!["wal_source.sqlite".to_string()]);
        {
            let zt = SqliteConnection::open_readonly_zero_touch(&db_path).unwrap();
            let val = zt
                .prepare("SELECT v FROM kv WHERE k='k1'")
                .unwrap()
                .query_one_opt(&[], |r| r.get_i64(0))
                .unwrap();
            assert_eq!(val, Some(100));
        }
        let after_closed: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(after_closed, vec!["wal_source.sqlite".to_string()]);

        // Case 2: Non-empty uncheckpointed -wal -> reads WAL record & leaves source timestamps/bytes untouched
        let wal_dir = dir.join("live_wal");
        std::fs::create_dir_all(&wal_dir).unwrap();
        let wal_db = wal_dir.join("wal_live.sqlite");
        let writer = SqliteConnection::open_readwrite_create(&wal_db).unwrap();
        writer
            .exec_batch("PRAGMA wal_autocheckpoint=0; CREATE TABLE kv(k TEXT PRIMARY KEY, v INTEGER);")
            .unwrap();
        let tx = writer.begin_immediate().unwrap();
        writer.execute("INSERT INTO kv VALUES('in_wal', 2026)", &[]).unwrap();
        tx.commit().unwrap();

        let wal_path = wal_dir.join("wal_live.sqlite-wal");
        let wal_meta_before = std::fs::metadata(&wal_path).unwrap();
        assert!(wal_meta_before.len() > 0);
        let shm_path = wal_dir.join("wal_live.sqlite-shm");
        let shm_mtime_before = std::fs::metadata(&shm_path).unwrap().modified().unwrap();
        let main_bytes_before = std::fs::read(&wal_db).unwrap();

        {
            let zt_wal = SqliteConnection::open_readonly_zero_touch(&wal_db).unwrap();
            let got = zt_wal
                .prepare("SELECT v FROM kv WHERE k='in_wal'")
                .unwrap()
                .query_one_opt(&[], |r| r.get_i64(0))
                .unwrap();
            assert_eq!(got, Some(2026));
        }

        assert_eq!(std::fs::read(&wal_db).unwrap(), main_bytes_before);
        assert_eq!(
            std::fs::metadata(&shm_path).unwrap().modified().unwrap(),
            shm_mtime_before
        );
        assert_eq!(std::fs::metadata(&wal_path).unwrap().len(), wal_meta_before.len());

        drop(writer);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
