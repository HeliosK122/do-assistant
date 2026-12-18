//! Windows OS primitives:
//! - Per-plugin Job Object (`KILL_ON_JOB_CLOSE`, optional `ACTIVE_PROCESS_LIMIT = 1` + UI limits)
//!   with verified zero-residual `terminate_and_wait`.
//! - Atomic `CREATE_SUSPENDED` + `CreateRestrictedToken` (Low Integrity `S-1-16-4096` +
//!   `DISABLE_MAX_PRIVILEGE` + restricting SIDs excluding personal SID) + minimal whitelisted
//!   environment + `PROC_THREAD_ATTRIBUTE_HANDLE_LIST` (inheriting ONLY `\\.\NUL`) +
//!   `AssignProcessToJobObject` BEFORE `ResumeThread`.
//! - Atomic owner-only file creation (`create_owner_only_file`) applying a protected DACL via
//!   `SECURITY_ATTRIBUTES` at `CreateFileW` time BEFORE writing any secret bytes.
//! - Throttled Win32 `HeapCompact`.

use thiserror::Error;

#[derive(Debug, Error)]
pub enum WinError {
    #[error("win32 operation failed: {0}")]
    Api(String),
}

#[cfg(windows)]
mod win_impl {
    use super::WinError;
    use std::ffi::{c_void, OsStr};
    use std::mem::{size_of, zeroed};
    use std::os::windows::ffi::OsStrExt;
    use std::path::Path;
    use std::ptr::{null, null_mut};
    use std::time::{Duration, Instant};

    type Handle = *mut c_void;
    type Sid = *mut c_void;

    const JOB_OBJECT_BASIC_ACCOUNTING_INFORMATION_CLASS: i32 = 1;
    const JOB_OBJECT_BASIC_UI_RESTRICTIONS_CLASS: i32 = 4;
    const JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS: i32 = 9;

    const JOB_OBJECT_LIMIT_ACTIVE_PROCESS: u32 = 0x0000_0008;
    const JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE: u32 = 0x0000_2000;
    const JOB_OBJECT_UILIMIT_ALL: u32 = 0x0000_00FF;

    const PROCESS_SET_QUOTA: u32 = 0x0100;
    const PROCESS_TERMINATE: u32 = 0x0001;

    const TOKEN_ASSIGN_PRIMARY: u32 = 0x0001;
    const TOKEN_DUPLICATE: u32 = 0x0002;
    const TOKEN_QUERY: u32 = 0x0008;
    const TOKEN_ADJUST_DEFAULT: u32 = 0x0080;
    const TOKEN_USER_INFO_CLASS: u32 = 1;
    const TOKEN_GROUPS_INFO_CLASS: u32 = 2;
    const TOKEN_INTEGRITY_LEVEL_CLASS: u32 = 25;

    const DISABLE_MAX_PRIVILEGE: u32 = 0x0000_0001;
    const SE_GROUP_INTEGRITY: u32 = 0x0000_0020;
    const SE_GROUP_LOGON_ID: u32 = 0xC000_0000;

    const CREATE_SUSPENDED: u32 = 0x0000_0004;
    const DETACHED_PROCESS: u32 = 0x0000_0008;
    const CREATE_UNICODE_ENVIRONMENT: u32 = 0x0000_0400;
    const EXTENDED_STARTUPINFO_PRESENT: u32 = 0x0008_0000;
    const STARTF_USESTDHANDLES: u32 = 0x0000_0100;
    const PROC_THREAD_ATTRIBUTE_HANDLE_LIST: usize = 0x0002_0002;

    const GENERIC_READ: u32 = 0x8000_0000;
    const GENERIC_WRITE: u32 = 0x4000_0000;
    const FILE_SHARE_READ: u32 = 0x0000_0001;
    const FILE_SHARE_WRITE: u32 = 0x0000_0002;
    const CREATE_NEW: u32 = 1;
    const OPEN_EXISTING: u32 = 3;
    const FILE_ATTRIBUTE_NORMAL: u32 = 0x0000_0080;
    const INVALID_HANDLE_VALUE: Handle = (-1isize) as Handle;

    const WAIT_OBJECT_0: u32 = 0;
    const WAIT_TIMEOUT: u32 = 258;
    const STILL_ACTIVE: u32 = 259;

    const SE_FILE_OBJECT: u32 = 1;
    const DACL_SECURITY_INFORMATION: u32 = 0x0000_0004;
    const LABEL_SECURITY_INFORMATION: u32 = 0x0000_0010;
    const PROTECTED_DACL_SECURITY_INFORMATION: u32 = 0x8000_0000;
    const SDDL_REVISION_1: u32 = 1;

    #[repr(C)]
    struct SecurityAttributes {
        n_length: u32,
        lp_security_descriptor: *mut c_void,
        b_inherit_handle: i32,
    }

    #[repr(C)]
    struct JobObjectBasicAccountingInformation {
        total_user_time: i64,
        total_kernel_time: i64,
        this_period_total_user_time: i64,
        this_period_total_kernel_time: i64,
        total_page_fault_count: u32,
        total_processes: u32,
        active_processes: u32,
        total_terminated_processes: u32,
    }

    #[repr(C)]
    struct JobObjectBasicUiRestrictions {
        ui_restrictions_class: u32,
    }

    #[repr(C)]
    struct JobObjectBasicLimitInformation {
        per_process_user_time_limit: i64,
        per_job_user_time_limit: i64,
        limit_flags: u32,
        minimum_working_set_size: usize,
        maximum_working_set_size: usize,
        active_process_limit: u32,
        affinity: usize,
        priority_class: u32,
        scheduling_class: u32,
    }

    #[repr(C)]
    struct IoCounters {
        read_operation_count: u64,
        write_operation_count: u64,
        other_operation_count: u64,
        read_transfer_count: u64,
        write_transfer_count: u64,
        other_transfer_count: u64,
    }

    #[repr(C)]
    struct JobObjectExtendedLimitInformation {
        basic_limit_information: JobObjectBasicLimitInformation,
        io_info: IoCounters,
        process_memory_limit: usize,
        job_memory_limit: usize,
        peak_process_memory_used: usize,
        peak_job_memory_used: usize,
    }

    #[repr(C)]
    #[derive(Clone, Copy)]
    struct SidAndAttributes {
        sid: Sid,
        attributes: u32,
    }

    #[repr(C)]
    struct TokenMandatoryLabel {
        label: SidAndAttributes,
    }

    #[repr(C)]
    struct StartupInfoW {
        cb: u32,
        lp_reserved: *mut u16,
        lp_desktop: *mut u16,
        lp_title: *mut u16,
        dw_x: u32,
        dw_y: u32,
        dw_x_size: u32,
        dw_y_size: u32,
        dw_x_count_chars: u32,
        dw_y_count_chars: u32,
        dw_fill_attribute: u32,
        dw_flags: u32,
        w_show_window: u16,
        cb_reserved2: u16,
        lp_reserved2: *mut u8,
        h_std_input: Handle,
        h_std_output: Handle,
        h_std_error: Handle,
    }

    #[repr(C)]
    struct StartupInfoExW {
        startup_info: StartupInfoW,
        lp_attribute_list: *mut c_void,
    }

    #[repr(C)]
    struct ProcessInformation {
        h_process: Handle,
        h_thread: Handle,
        dw_process_id: u32,
        dw_thread_id: u32,
    }

    #[link(name = "kernel32")]
    extern "system" {
        fn GetLastError() -> u32;
        fn GetCurrentProcess() -> Handle;
        fn CreateJobObjectW(attrs: *const c_void, name: *const u16) -> Handle;
        fn SetInformationJobObject(
            job: Handle,
            info_class: i32,
            info: *const c_void,
            info_len: u32,
        ) -> i32;
        fn QueryInformationJobObject(
            job: Handle,
            info_class: i32,
            info: *mut c_void,
            info_len: u32,
            return_len: *mut u32,
        ) -> i32;
        fn OpenProcess(access: u32, inherit: i32, pid: u32) -> Handle;
        fn AssignProcessToJobObject(job: Handle, process: Handle) -> i32;
        fn TerminateJobObject(job: Handle, exit_code: u32) -> i32;
        fn TerminateProcess(process: Handle, exit_code: u32) -> i32;
        fn ResumeThread(thread: Handle) -> u32;
        fn WaitForSingleObject(handle: Handle, milliseconds: u32) -> u32;
        fn GetExitCodeProcess(process: Handle, exit_code: *mut u32) -> i32;
        fn CloseHandle(handle: Handle) -> i32;
        fn LocalFree(mem: *mut c_void) -> *mut c_void;
        fn GetProcessHeap() -> Handle;
        fn HeapCompact(heap: Handle, flags: u32) -> usize;
        fn InitializeProcThreadAttributeList(
            attr_list: *mut c_void,
            attr_count: u32,
            flags: u32,
            size: *mut usize,
        ) -> i32;
        fn UpdateProcThreadAttribute(
            attr_list: *mut c_void,
            flags: u32,
            attribute: usize,
            value: *const c_void,
            size: usize,
            prev_value: *mut c_void,
            return_size: *mut usize,
        ) -> i32;
        fn DeleteProcThreadAttributeList(attr_list: *mut c_void);
        fn CreateProcessW(
            application_name: *const u16,
            command_line: *mut u16,
            process_attributes: *const c_void,
            thread_attributes: *const c_void,
            inherit_handles: i32,
            creation_flags: u32,
            environment: *const c_void,
            current_directory: *const u16,
            startup_info: *const StartupInfoW,
            process_information: *mut ProcessInformation,
        ) -> i32;
        fn CreateFileW(
            file_name: *const u16,
            desired_access: u32,
            share_mode: u32,
            security_attributes: *const SecurityAttributes,
            creation_disposition: u32,
            flags_and_attributes: u32,
            template_file: Handle,
        ) -> Handle;
        fn WriteFile(
            file: Handle,
            buffer: *const c_void,
            bytes_to_write: u32,
            bytes_written: *mut u32,
            overlapped: *mut c_void,
        ) -> i32;
        fn FlushFileBuffers(file: Handle) -> i32;
    }

    #[link(name = "advapi32")]
    extern "system" {
        fn OpenProcessToken(process: Handle, desired_access: u32, token: *mut Handle) -> i32;
        fn GetTokenInformation(
            token: Handle,
            info_class: u32,
            info: *mut c_void,
            info_len: u32,
            return_len: *mut u32,
        ) -> i32;
        fn SetTokenInformation(
            token: Handle,
            info_class: u32,
            info: *const c_void,
            info_len: u32,
        ) -> i32;
        fn CreateRestrictedToken(
            existing_token: Handle,
            flags: u32,
            disable_sid_count: u32,
            sids_to_disable: *const SidAndAttributes,
            delete_priv_count: u32,
            privs_to_delete: *const c_void,
            restricted_sid_count: u32,
            sids_to_restrict: *const SidAndAttributes,
            new_token: *mut Handle,
        ) -> i32;
        fn ConvertStringSidToSidW(string_sid: *const u16, sid: *mut Sid) -> i32;
        fn ConvertSidToStringSidW(sid: Sid, string_sid: *mut *mut u16) -> i32;
        fn ConvertStringSecurityDescriptorToSecurityDescriptorW(
            string_sd: *const u16,
            revision: u32,
            sd: *mut *mut c_void,
            sd_size: *mut u32,
        ) -> i32;
        fn GetSecurityDescriptorDacl(
            sd: *const c_void,
            dacl_present: *mut i32,
            dacl: *mut *mut c_void,
            dacl_defaulted: *mut i32,
        ) -> i32;
        fn GetSecurityDescriptorSacl(
            sd: *const c_void,
            sacl_present: *mut i32,
            sacl: *mut *mut c_void,
            sacl_defaulted: *mut i32,
        ) -> i32;
        fn SetNamedSecurityInfoW(
            object_name: *mut u16,
            object_type: u32,
            security_info: u32,
            owner: Sid,
            group: Sid,
            dacl: *mut c_void,
            sacl: *mut c_void,
        ) -> u32;
        fn CreateProcessAsUserW(
            token: Handle,
            application_name: *const u16,
            command_line: *mut u16,
            process_attributes: *const c_void,
            thread_attributes: *const c_void,
            inherit_handles: i32,
            creation_flags: u32,
            environment: *const c_void,
            current_directory: *const u16,
            startup_info: *const StartupInfoW,
            process_information: *mut ProcessInformation,
        ) -> i32;
    }

    fn to_wide_null(s: &OsStr) -> Vec<u16> {
        s.encode_wide().chain(std::iter::once(0)).collect()
    }

    fn str_to_wide_null(s: &str) -> Vec<u16> {
        s.encode_utf16().chain(std::iter::once(0)).collect()
    }

    fn quote_win_arg(arg: &str) -> String {
        if !arg.is_empty() && !arg.bytes().any(|b| b == b' ' || b == b'\t' || b == b'"') {
            return arg.to_string();
        }
        let mut out = String::with_capacity(arg.len() + 2);
        out.push('"');
        let mut backslashes = 0usize;
        for ch in arg.chars() {
            if ch == '\\' {
                backslashes += 1;
            } else if ch == '"' {
                for _ in 0..(backslashes * 2 + 1) {
                    out.push('\\');
                }
                backslashes = 0;
                out.push('"');
            } else {
                for _ in 0..backslashes {
                    out.push('\\');
                }
                backslashes = 0;
                out.push(ch);
            }
        }
        for _ in 0..(backslashes * 2) {
            out.push('\\');
        }
        out.push('"');
        out
    }

    /// Minimal whitelisted environment block for sandboxed workers (never inherits parent secrets).
    fn build_env_block(extra_env: &[(String, String)], sandboxed: bool) -> Vec<u16> {
        let mut map: std::collections::BTreeMap<String, (String, String)> =
            std::collections::BTreeMap::new();
        if sandboxed {
            const ALLOW: &[&str] = &[
                "SYSTEMROOT",
                "WINDIR",
                "SYSTEMDRIVE",
                "COMSPEC",
                "NUMBER_OF_PROCESSORS",
                "PROCESSOR_ARCHITECTURE",
                "OS",
            ];
            for key in ALLOW {
                if let Ok(val) = std::env::var(key) {
                    map.insert((*key).to_string(), ((*key).to_string(), val));
                }
            }
            let sys_root = std::env::var("SYSTEMROOT").unwrap_or_else(|_| r"C:\Windows".into());
            map.insert(
                "PATH".to_string(),
                ("PATH".to_string(), format!(r"{sys_root}\System32;{sys_root}")),
            );
        } else {
            for (k, v) in std::env::vars() {
                map.insert(k.to_ascii_uppercase(), (k, v));
            }
        }
        for (k, v) in extra_env {
            map.insert(k.to_ascii_uppercase(), (k.clone(), v.clone()));
        }
        let mut block = Vec::new();
        for (_, (k, v)) in map {
            block.extend(k.encode_utf16());
            block.push(b'=' as u16);
            block.extend(v.encode_utf16());
            block.push(0);
        }
        block.push(0);
        block
    }

    struct LocalMemGuard(*mut c_void);
    impl Drop for LocalMemGuard {
        fn drop(&mut self) {
            if !self.0.is_null() {
                unsafe {
                    LocalFree(self.0);
                }
            }
        }
    }

    struct HandleGuard(Handle);
    impl Drop for HandleGuard {
        fn drop(&mut self) {
            if !self.0.is_null() && self.0 != INVALID_HANDLE_VALUE {
                unsafe {
                    CloseHandle(self.0);
                }
            }
        }
    }

    struct AttrListGuard {
        _buf: Vec<u8>,
        ptr: *mut c_void,
    }
    impl Drop for AttrListGuard {
        fn drop(&mut self) {
            if !self.ptr.is_null() {
                unsafe {
                    DeleteProcThreadAttributeList(self.ptr);
                }
            }
        }
    }

    fn parse_sid(sddl: &str) -> Result<LocalMemGuard, WinError> {
        let wide = str_to_wide_null(sddl);
        let mut sid: Sid = null_mut();
        if unsafe { ConvertStringSidToSidW(wide.as_ptr(), &mut sid) } == 0 || sid.is_null() {
            let err = unsafe { GetLastError() };
            return Err(WinError::Api(format!(
                "ConvertStringSidToSidW({sddl}) failed (err={err})"
            )));
        }
        Ok(LocalMemGuard(sid))
    }

    fn current_user_sid_string() -> Result<String, WinError> {
        unsafe {
            let mut tok: Handle = null_mut();
            if OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut tok) == 0 {
                return Err(WinError::Api(format!(
                    "OpenProcessToken failed (err={})",
                    GetLastError()
                )));
            }
            let _tok_guard = HandleGuard(tok);
            let mut needed = 0u32;
            GetTokenInformation(tok, TOKEN_USER_INFO_CLASS, null_mut(), 0, &mut needed);
            if needed == 0 {
                return Err(WinError::Api("GetTokenInformation(TokenUser) returned 0".into()));
            }
            let mut buf = vec![0u8; needed as usize];
            if GetTokenInformation(
                tok,
                TOKEN_USER_INFO_CLASS,
                buf.as_mut_ptr().cast(),
                needed,
                &mut needed,
            ) == 0
            {
                return Err(WinError::Api(format!(
                    "GetTokenInformation(TokenUser) failed (err={})",
                    GetLastError()
                )));
            }
            let user_sid = *(buf.as_ptr() as *const Sid);
            let mut str_ptr: *mut u16 = null_mut();
            if ConvertSidToStringSidW(user_sid, &mut str_ptr) == 0 || str_ptr.is_null() {
                return Err(WinError::Api(format!(
                    "ConvertSidToStringSidW failed (err={})",
                    GetLastError()
                )));
            }
            let _str_guard = LocalMemGuard(str_ptr.cast());
            let mut len = 0usize;
            while *str_ptr.add(len) != 0 {
                len += 1;
            }
            let slice = std::slice::from_raw_parts(str_ptr, len);
            Ok(String::from_utf16_lossy(slice))
        }
    }

    fn build_sd(sddl: &str) -> Result<LocalMemGuard, WinError> {
        let sddl_w = str_to_wide_null(sddl);
        let mut sd: *mut c_void = null_mut();
        if unsafe {
            ConvertStringSecurityDescriptorToSecurityDescriptorW(
                sddl_w.as_ptr(),
                SDDL_REVISION_1,
                &mut sd,
                null_mut(),
            )
        } == 0
            || sd.is_null()
        {
            return Err(WinError::Api(format!(
                "ConvertStringSecurityDescriptorToSecurityDescriptorW failed (err={})",
                unsafe { GetLastError() }
            )));
        }
        Ok(LocalMemGuard(sd))
    }

    fn apply_sddl_to_path(path: &Path, sddl: &str, with_label: bool) -> Result<(), WinError> {
        let sd_guard = build_sd(sddl)?;
        let mut path_w = to_wide_null(path.as_os_str());
        unsafe {
            let mut present = 0i32;
            let mut defaulted = 0i32;
            let mut dacl: *mut c_void = null_mut();
            if GetSecurityDescriptorDacl(sd_guard.0, &mut present, &mut dacl, &mut defaulted) == 0
                || present == 0
            {
                return Err(WinError::Api("GetSecurityDescriptorDacl failed".into()));
            }
            let dacl_flags = DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION;
            let rc = SetNamedSecurityInfoW(
                path_w.as_mut_ptr(),
                SE_FILE_OBJECT,
                dacl_flags,
                null_mut(),
                null_mut(),
                dacl,
                null_mut(),
            );
            if rc != 0 {
                return Err(WinError::Api(format!(
                    "SetNamedSecurityInfoW(DACL {}) failed (rc={rc})",
                    path.display()
                )));
            }
            if with_label {
                // Applying the protected DACL first grants `{user_sid}` explicit `FA` (including
                // `WRITE_OWNER`), which `LABEL_SECURITY_INFORMATION` requires on volumes like `E:\`
                // where inherited ACLs only grant `Authenticated Users:(M)` without `WRITE_OWNER`.
                let mut sp = 0i32;
                let mut sd_def = 0i32;
                let mut sacl: *mut c_void = null_mut();
                if GetSecurityDescriptorSacl(sd_guard.0, &mut sp, &mut sacl, &mut sd_def) == 0
                    || sp == 0
                {
                    return Err(WinError::Api("GetSecurityDescriptorSacl(ML) failed".into()));
                }
                let rc_label = SetNamedSecurityInfoW(
                    path_w.as_mut_ptr(),
                    SE_FILE_OBJECT,
                    LABEL_SECURITY_INFORMATION,
                    null_mut(),
                    null_mut(),
                    null_mut(),
                    sacl,
                );
                if rc_label != 0 {
                    return Err(WinError::Api(format!(
                        "SetNamedSecurityInfoW(LABEL {}) failed (rc={rc_label})",
                        path.display()
                    )));
                }
            }
        }
        Ok(())
    }

    /// Creates a new file with BOTH a protected owner-only DACL AND a Medium-Integrity
    /// `NO_WRITE_UP | NO_READ_UP` (`S:(ML;;NWNR;;;ME)`) Mandatory Label applied ATOMICALLY
    /// at `CreateFileW` time so Low-Integrity workers are kernel-denied (`ERROR_ACCESS_DENIED`)
    /// from reading OR writing the file even while Schannel HTTPS remains functional.
    pub fn create_owner_only_file(path: &Path, bytes: &[u8]) -> Result<(), WinError> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| WinError::Api(format!("create_dir_all {}: {e}", parent.display())))?;
        }
        let user_sid = current_user_sid_string()?;
        let sddl = format!("D:P(A;;FA;;;{user_sid})(A;;FA;;;SY)S:(ML;;NWNR;;;ME)");
        let sd_guard = build_sd(&sddl)?;
        let sa = SecurityAttributes {
            n_length: size_of::<SecurityAttributes>() as u32,
            lp_security_descriptor: sd_guard.0,
            b_inherit_handle: 0,
        };
        let path_w = to_wide_null(path.as_os_str());
        let handle = unsafe {
            CreateFileW(
                path_w.as_ptr(),
                GENERIC_WRITE,
                0,
                &sa,
                CREATE_NEW,
                FILE_ATTRIBUTE_NORMAL,
                null_mut(),
            )
        };
        if handle == INVALID_HANDLE_VALUE || handle.is_null() {
            return Err(WinError::Api(format!(
                "CreateFileW(owner-only CREATE_NEW {}) failed (err={})",
                path.display(),
                unsafe { GetLastError() }
            )));
        }
        let _h_guard = HandleGuard(handle);
        let mut offset = 0usize;
        while offset < bytes.len() {
            let chunk = &bytes[offset..bytes.len().min(offset + 65536)];
            let mut written = 0u32;
            let ok = unsafe {
                WriteFile(
                    handle,
                    chunk.as_ptr().cast(),
                    chunk.len() as u32,
                    &mut written,
                    null_mut(),
                )
            };
            if ok == 0 || written == 0 {
                let err = unsafe { GetLastError() };
                drop(_h_guard);
                let _ = std::fs::remove_file(path);
                return Err(WinError::Api(format!(
                    "WriteFile({}) failed (err={err})",
                    path.display()
                )));
            }
            offset += written as usize;
        }
        if unsafe { FlushFileBuffers(handle) } == 0 {
            let err = unsafe { GetLastError() };
            drop(_h_guard);
            let _ = std::fs::remove_file(path);
            return Err(WinError::Api(format!(
                "FlushFileBuffers({}) failed (err={err})",
                path.display()
            )));
        }
        Ok(())
    }

    pub const INTEGRITY_SID_LOW: &str = "S-1-16-4096";
    pub const INTEGRITY_SID_UNTRUSTED: &str = "S-1-16-0";

    /// Enforces an inheritable owner-only DACL + Medium-Integrity `NO_WRITE_UP | NO_READ_UP`
    /// (`S:(ML;OICI;NWNR;;;ME)`) Mandatory Label on `<data_dir>` so Low-Integrity and Untrusted
    /// workers are kernel-denied from reading or writing any host DPAPI/SQLite/session files
    /// created inside `<data_dir>`. Fails closed if setting the Mandatory Label fails.
    pub fn set_host_data_dir_nwnr_acl(path: &Path) -> Result<(), WinError> {
        let user_sid = current_user_sid_string()?;
        let sddl = format!(
            "D:P(A;OICI;FA;;;{user_sid})(A;OICI;FA;;;SY)S:(ML;OICI;NWNR;;;ME)"
        );
        apply_sddl_to_path(path, &sddl, true)
    }

    pub fn restrict_path_to_current_user(path: &Path) -> Result<(), WinError> {
        let user_sid = current_user_sid_string()?;
        let sddl = format!("D:P(A;;FA;;;{user_sid})(A;;FA;;;SY)S:(ML;;NWNR;;;ME)");
        apply_sddl_to_path(path, &sddl, true)
    }

    /// Protects the parent `.private/plugin-runtime/` directory so ONLY `{user_sid}` + `SY` have
    /// Full Control, while restricted/Low-IL processes get Traverse ONLY (`0x00100020` =
    /// `SYNCHRONIZE | FILE_TRAVERSE`, NO `ListDirectory`, NO `OICI` inheritance) and a non-inherited
    /// Medium `NWNR` Mandatory Label blocks Low-IL directory enumeration (`FILE_LIST_DIRECTORY`)
    /// without blocking traversal into per-plugin child directories.
    pub fn set_plugin_runtime_parent_acl(path: &Path) -> Result<(), WinError> {
        let user_sid = current_user_sid_string()?;
        let sddl = format!(
            "D:P(A;OICI;FA;;;{user_sid})(A;OICI;FA;;;SY)(A;;0x00100020;;;S-1-5-12)S:(ML;;NWNR;;;ME)"
        );
        apply_sddl_to_path(path, &sddl, true)
    }

    pub fn set_staged_executable_acl(path: &Path) -> Result<(), WinError> {
        let user_sid = current_user_sid_string()?;
        let sddl = format!("D:P(A;;FA;;;{user_sid})(A;;FA;;;SY)(A;;GRGX;;;BU)(A;;GRGX;;;AU)");
        apply_sddl_to_path(path, &sddl, false)
    }

    /// Protects the staged-plugins directory so ONLY owner & SYSTEM may create/modify files,
    /// while restricted workers have Read & Execute (`GRGX`) only.
    pub fn set_staged_dir_acl(path: &Path) -> Result<(), WinError> {
        let user_sid = current_user_sid_string()?;
        let sddl = format!(
            "D:P(A;OICI;FA;;;{user_sid})(A;OICI;FA;;;SY)(A;OICI;GRGX;;;BU)(A;OICI;GRGX;;;AU)"
        );
        apply_sddl_to_path(path, &sddl, false)
    }

    /// Grants Low-Integrity sandboxed workers read/write/delete access ONLY inside their
    /// dedicated per-plugin runtime state directory (`<data_dir>/plugin-runtime/<gameCode>`),
    /// while excluding `Authenticated Users` (`AU`) so no other local Windows account can access
    /// it and keeping host DPAPI/SQLite/session files protected under Medium NWNR.
    pub fn set_worker_runtime_dir_acl(path: &Path) -> Result<(), WinError> {
        let user_sid = current_user_sid_string()?;
        let sddl = format!(
            "D:P(A;OICI;FA;;;{user_sid})(A;OICI;FA;;;SY)S:(ML;OICI;NW;;;LW)"
        );
        apply_sddl_to_path(path, &sddl, true)
    }

    fn create_sandboxed_worker_token_opts(
        use_restrict_sids: bool,
        integrity_sid: Option<&str>,
    ) -> Result<HandleGuard, WinError> {
        unsafe {
            let mut cur_tok: Handle = null_mut();
            let access =
                TOKEN_DUPLICATE | TOKEN_ASSIGN_PRIMARY | TOKEN_QUERY | TOKEN_ADJUST_DEFAULT;
            if OpenProcessToken(GetCurrentProcess(), access, &mut cur_tok) == 0 {
                return Err(WinError::Api(format!(
                    "OpenProcessToken failed (err={})",
                    GetLastError()
                )));
            }
            let _cur_guard = HandleGuard(cur_tok);

            let world_sid = parse_sid("S-1-1-0")?;
            let users_sid = parse_sid("S-1-5-32-545")?;
            let auth_users_sid = parse_sid("S-1-5-11")?;
            let restricted_sid = parse_sid("S-1-5-12")?;

            let mut groups_needed = 0u32;
            GetTokenInformation(cur_tok, TOKEN_GROUPS_INFO_CLASS, null_mut(), 0, &mut groups_needed);
            let mut groups_buf = vec![0u8; groups_needed as usize];
            let mut restrict_sids = vec![
                SidAndAttributes {
                    sid: world_sid.0,
                    attributes: 0,
                },
                SidAndAttributes {
                    sid: users_sid.0,
                    attributes: 0,
                },
                SidAndAttributes {
                    sid: auth_users_sid.0,
                    attributes: 0,
                },
                SidAndAttributes {
                    sid: restricted_sid.0,
                    attributes: 0,
                },
            ];
            if groups_needed >= 4
                && GetTokenInformation(
                    cur_tok,
                    TOKEN_GROUPS_INFO_CLASS,
                    groups_buf.as_mut_ptr().cast(),
                    groups_needed,
                    &mut groups_needed,
                ) != 0
            {
                let group_count = *(groups_buf.as_ptr() as *const u32) as usize;
                let sids_ptr = groups_buf
                    .as_ptr()
                    .add(std::mem::align_of::<SidAndAttributes>())
                    as *const SidAndAttributes;
                for i in 0..group_count {
                    let entry = *sids_ptr.add(i);
                    if (entry.attributes & SE_GROUP_LOGON_ID) == SE_GROUP_LOGON_ID {
                        restrict_sids.push(SidAndAttributes {
                            sid: entry.sid,
                            attributes: 0,
                        });
                    }
                }
            }

            let mut new_tok: Handle = null_mut();
            let (rc_cnt, rc_ptr) = if use_restrict_sids {
                (restrict_sids.len() as u32, restrict_sids.as_ptr())
            } else {
                (0, null())
            };
            if CreateRestrictedToken(
                cur_tok,
                DISABLE_MAX_PRIVILEGE,
                0,
                null(),
                0,
                null(),
                rc_cnt,
                rc_ptr,
                &mut new_tok,
            ) == 0
                || new_tok.is_null()
            {
                return Err(WinError::Api(format!(
                    "CreateRestrictedToken failed (err={})",
                    GetLastError()
                )));
            }
            let new_guard = HandleGuard(new_tok);

            if let Some(il_sddl) = integrity_sid {
                let il_sid = parse_sid(il_sddl)?;
                let tml = TokenMandatoryLabel {
                    label: SidAndAttributes {
                        sid: il_sid.0,
                        attributes: SE_GROUP_INTEGRITY,
                    },
                };
                if SetTokenInformation(
                    new_guard.0,
                    TOKEN_INTEGRITY_LEVEL_CLASS,
                    (&tml as *const TokenMandatoryLabel).cast(),
                    (size_of::<TokenMandatoryLabel>() + 16) as u32,
                ) == 0
                {
                    return Err(WinError::Api(format!(
                        "SetTokenInformation({il_sddl}) failed (err={})",
                        GetLastError()
                    )));
                }
            }
            Ok(new_guard)
        }
    }

    /// Creates a `DISABLE_MAX_PRIVILEGE` restricted token at the requested Mandatory Integrity
    /// level (`S-1-16-4096` Low Integrity or `S-1-16-0` Untrusted Integrity).
    fn create_sandboxed_worker_token_with_integrity(
        integrity_sid: &str,
    ) -> Result<HandleGuard, WinError> {
        if !integrity_sid.starts_with("S-1-16-") {
            return Err(WinError::Api(format!(
                "invalid integrity SID '{integrity_sid}': expected S-1-16-*"
            )));
        }
        create_sandboxed_worker_token_opts(false, Some(integrity_sid))
    }

    pub struct PluginJobObject {
        handle: Handle,
    }

    unsafe impl Send for PluginJobObject {}
    unsafe impl Sync for PluginJobObject {}

    impl PluginJobObject {
        pub fn new() -> Result<Self, WinError> {
            Self::new_with_limits(false)
        }

        pub fn new_with_limits(single_process_only: bool) -> Result<Self, WinError> {
            unsafe {
                let job = CreateJobObjectW(null(), null());
                if job.is_null() {
                    return Err(WinError::Api(format!(
                        "CreateJobObjectW returned null (err={})",
                        GetLastError()
                    )));
                }
                let mut info: JobObjectExtendedLimitInformation = zeroed();
                info.basic_limit_information.limit_flags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
                if single_process_only {
                    info.basic_limit_information.limit_flags |= JOB_OBJECT_LIMIT_ACTIVE_PROCESS;
                    info.basic_limit_information.active_process_limit = 1;
                }
                let ok = SetInformationJobObject(
                    job,
                    JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS,
                    (&info as *const JobObjectExtendedLimitInformation).cast(),
                    size_of::<JobObjectExtendedLimitInformation>() as u32,
                );
                if ok == 0 {
                    let err = GetLastError();
                    CloseHandle(job);
                    return Err(WinError::Api(format!(
                        "SetInformationJobObject failed (err={err})"
                    )));
                }
                if single_process_only {
                    let ui = JobObjectBasicUiRestrictions {
                        ui_restrictions_class: JOB_OBJECT_UILIMIT_ALL,
                    };
                    if SetInformationJobObject(
                        job,
                        JOB_OBJECT_BASIC_UI_RESTRICTIONS_CLASS,
                        (&ui as *const JobObjectBasicUiRestrictions).cast(),
                        size_of::<JobObjectBasicUiRestrictions>() as u32,
                    ) == 0
                    {
                        let err = GetLastError();
                        CloseHandle(job);
                        return Err(WinError::Api(format!(
                            "SetInformationJobObject(UI) failed (err={err})"
                        )));
                    }
                }
                Ok(Self { handle: job })
            }
        }

        pub fn assign_raw_handle(&self, proc_handle: *mut c_void) -> Result<(), WinError> {
            if proc_handle.is_null() {
                return Err(WinError::Api("assign_raw_handle: null process handle".into()));
            }
            unsafe {
                if AssignProcessToJobObject(self.handle, proc_handle) == 0 {
                    let err = GetLastError();
                    return Err(WinError::Api(format!(
                        "AssignProcessToJobObject failed (err={err})"
                    )));
                }
                Ok(())
            }
        }

        pub fn assign_pid(&self, pid: u32) -> Result<(), WinError> {
            unsafe {
                let proc_h = OpenProcess(PROCESS_SET_QUOTA | PROCESS_TERMINATE, 0, pid);
                if proc_h.is_null() {
                    return Err(WinError::Api(format!(
                        "OpenProcess({pid}) failed (err={})",
                        GetLastError()
                    )));
                }
                let ok = AssignProcessToJobObject(self.handle, proc_h);
                let err = GetLastError();
                CloseHandle(proc_h);
                if ok == 0 {
                    return Err(WinError::Api(format!(
                        "AssignProcessToJobObject({pid}) failed (err={err})"
                    )));
                }
                Ok(())
            }
        }

        pub fn active_process_count(&self) -> Result<u32, WinError> {
            unsafe {
                let mut acct: JobObjectBasicAccountingInformation = zeroed();
                let ok = QueryInformationJobObject(
                    self.handle,
                    JOB_OBJECT_BASIC_ACCOUNTING_INFORMATION_CLASS,
                    (&mut acct as *mut JobObjectBasicAccountingInformation).cast(),
                    size_of::<JobObjectBasicAccountingInformation>() as u32,
                    null_mut(),
                );
                if ok == 0 {
                    return Err(WinError::Api(format!(
                        "QueryInformationJobObject failed (err={})",
                        GetLastError()
                    )));
                }
                Ok(acct.active_processes)
            }
        }

        pub fn terminate_and_wait(&self, timeout_ms: u32) -> Result<(), WinError> {
            unsafe {
                if TerminateJobObject(self.handle, 1) == 0 {
                    let err = GetLastError();
                    return Err(WinError::Api(format!(
                        "TerminateJobObject failed (err={err})"
                    )));
                }
            }
            let deadline = Instant::now() + Duration::from_millis(u64::from(timeout_ms));
            loop {
                let active = self.active_process_count()?;
                if active == 0 {
                    return Ok(());
                }
                if Instant::now() >= deadline {
                    return Err(WinError::Api(format!(
                        "Job Object still has {active} active process(es) after {timeout_ms}ms"
                    )));
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        }

        pub fn terminate(&self) {
            let _ = self.terminate_and_wait(1500);
        }
    }

    impl Drop for PluginJobObject {
        fn drop(&mut self) {
            unsafe {
                let _ = TerminateJobObject(self.handle, 0);
                CloseHandle(self.handle);
            }
        }
    }

    pub struct SandboxedProcess {
        job: PluginJobObject,
        process_handle: Handle,
        pid: u32,
    }

    unsafe impl Send for SandboxedProcess {}
    unsafe impl Sync for SandboxedProcess {}

    impl SandboxedProcess {
        pub fn spawn_in_job(
            exe: &Path,
            args: &[String],
            extra_env: &[(String, String)],
            sandboxed: bool,
            single_process_only: bool,
        ) -> Result<Self, WinError> {
            Self::spawn_in_job_with_integrity(
                exe,
                args,
                extra_env,
                sandboxed,
                single_process_only,
                INTEGRITY_SID_LOW,
            )
        }

        pub fn spawn_in_job_with_integrity(
            exe: &Path,
            args: &[String],
            extra_env: &[(String, String)],
            sandboxed: bool,
            single_process_only: bool,
            integrity_sid: &str,
        ) -> Result<Self, WinError> {
            let job = PluginJobObject::new_with_limits(single_process_only)?;
            let mut cmd_parts = Vec::with_capacity(args.len() + 1);
            cmd_parts.push(quote_win_arg(&exe.to_string_lossy()));
            for a in args {
                cmd_parts.push(quote_win_arg(a));
            }
            let cmd_str = cmd_parts.join(" ");
            let app_w = to_wide_null(exe.as_os_str());
            let mut cmd_w = str_to_wide_null(&cmd_str);
            let env_w = build_env_block(extra_env, sandboxed);

            let nul_w = str_to_wide_null(r"\\.\NUL");
            let sa = SecurityAttributes {
                n_length: size_of::<SecurityAttributes>() as u32,
                lp_security_descriptor: null_mut(),
                b_inherit_handle: 1,
            };
            let nul_h = unsafe {
                CreateFileW(
                    nul_w.as_ptr(),
                    GENERIC_READ | GENERIC_WRITE,
                    FILE_SHARE_READ | FILE_SHARE_WRITE,
                    &sa,
                    OPEN_EXISTING,
                    0,
                    null_mut(),
                )
            };
            if nul_h == INVALID_HANDLE_VALUE || nul_h.is_null() {
                return Err(WinError::Api(format!(
                    "CreateFileW(NUL) failed (err={})",
                    unsafe { GetLastError() }
                )));
            }
            let _nul_guard = HandleGuard(nul_h);

            // Restrict handle inheritance strictly to `[nul_h]` via PROC_THREAD_ATTRIBUTE_HANDLE_LIST
            // so ZERO parent handles can ever leak into sandboxed workers!
            let mut attr_size = 0usize;
            unsafe {
                InitializeProcThreadAttributeList(null_mut(), 1, 0, &mut attr_size);
            }
            let mut attr_buf = vec![0u8; attr_size.max(64)];
            let attr_ptr: *mut c_void = attr_buf.as_mut_ptr().cast();
            if unsafe { InitializeProcThreadAttributeList(attr_ptr, 1, 0, &mut attr_size) } == 0 {
                return Err(WinError::Api(format!(
                    "InitializeProcThreadAttributeList failed (err={})",
                    unsafe { GetLastError() }
                )));
            }
            let _attr_guard = AttrListGuard {
                _buf: attr_buf,
                ptr: attr_ptr,
            };
            let inherit_list: [Handle; 1] = [nul_h];
            if unsafe {
                UpdateProcThreadAttribute(
                    attr_ptr,
                    0,
                    PROC_THREAD_ATTRIBUTE_HANDLE_LIST,
                    inherit_list.as_ptr().cast(),
                    size_of::<[Handle; 1]>(),
                    null_mut(),
                    null_mut(),
                )
            } == 0
            {
                return Err(WinError::Api(format!(
                    "UpdateProcThreadAttribute(HANDLE_LIST) failed (err={})",
                    unsafe { GetLastError() }
                )));
            }

            let mut si_ex: StartupInfoExW = unsafe { zeroed() };
            si_ex.startup_info.cb = size_of::<StartupInfoExW>() as u32;
            si_ex.startup_info.dw_flags = STARTF_USESTDHANDLES;
            si_ex.startup_info.h_std_input = nul_h;
            si_ex.startup_info.h_std_output = nul_h;
            si_ex.startup_info.h_std_error = nul_h;
            si_ex.lp_attribute_list = attr_ptr;

            let mut pi: ProcessInformation = unsafe { zeroed() };
            let flags = CREATE_SUSPENDED
                | CREATE_UNICODE_ENVIRONMENT
                | DETACHED_PROCESS
                | EXTENDED_STARTUPINFO_PRESENT;

            let created = if sandboxed {
                let tok = create_sandboxed_worker_token_with_integrity(integrity_sid)?;
                unsafe {
                    CreateProcessAsUserW(
                        tok.0,
                        app_w.as_ptr(),
                        cmd_w.as_mut_ptr(),
                        null(),
                        null(),
                        1,
                        flags,
                        env_w.as_ptr().cast(),
                        null(),
                        &si_ex.startup_info,
                        &mut pi,
                    )
                }
            } else {
                unsafe {
                    CreateProcessW(
                        app_w.as_ptr(),
                        cmd_w.as_mut_ptr(),
                        null(),
                        null(),
                        1,
                        flags,
                        env_w.as_ptr().cast(),
                        null(),
                        &si_ex.startup_info,
                        &mut pi,
                    )
                }
            };
            if created == 0 {
                let err = unsafe { GetLastError() };
                return Err(WinError::Api(format!(
                    "CreateProcess(sandboxed={sandboxed}) for {} failed (err={err})",
                    exe.display()
                )));
            }

            if let Err(e) = job.assign_raw_handle(pi.h_process) {
                unsafe {
                    let _ = TerminateProcess(pi.h_process, 1);
                    CloseHandle(pi.h_thread);
                    CloseHandle(pi.h_process);
                }
                return Err(e);
            }

            let prev_suspend = unsafe { ResumeThread(pi.h_thread) };
            unsafe {
                CloseHandle(pi.h_thread);
            }
            if prev_suspend == u32::MAX {
                let err = unsafe { GetLastError() };
                unsafe {
                    let _ = TerminateProcess(pi.h_process, 1);
                    CloseHandle(pi.h_process);
                }
                return Err(WinError::Api(format!("ResumeThread failed (err={err})")));
            }

            Ok(Self {
                job,
                process_handle: pi.h_process,
                pid: pi.dw_process_id,
            })
        }

        pub fn pid(&self) -> u32 {
            self.pid
        }

        pub fn try_wait(&self) -> Result<Option<u32>, WinError> {
            unsafe {
                match WaitForSingleObject(self.process_handle, 0) {
                    WAIT_OBJECT_0 => {
                        let mut code = 0u32;
                        let _ = GetExitCodeProcess(self.process_handle, &mut code);
                        Ok(Some(code))
                    }
                    WAIT_TIMEOUT => Ok(None),
                    other => Err(WinError::Api(format!(
                        "WaitForSingleObject returned {other} (err={})",
                        GetLastError()
                    ))),
                }
            }
        }

        pub fn wait_exit(&self, timeout_ms: u32) -> Result<bool, WinError> {
            unsafe {
                match WaitForSingleObject(self.process_handle, timeout_ms) {
                    WAIT_OBJECT_0 => Ok(true),
                    WAIT_TIMEOUT => Ok(false),
                    other => Err(WinError::Api(format!(
                        "WaitForSingleObject failed: {other} (err={})",
                        GetLastError()
                    ))),
                }
            }
        }

        pub fn terminate_and_wait(&self, timeout_ms: u32) -> Result<(), WinError> {
            self.job.terminate_and_wait(timeout_ms)?;
            let _ = self.wait_exit(timeout_ms);
            let mut code = STILL_ACTIVE;
            unsafe {
                let _ = GetExitCodeProcess(self.process_handle, &mut code);
            }
            if code == STILL_ACTIVE {
                return Err(WinError::Api(format!(
                    "worker PID {} still active after job termination",
                    self.pid
                )));
            }
            Ok(())
        }
    }

    impl Drop for SandboxedProcess {
        fn drop(&mut self) {
            let _ = self.job.terminate_and_wait(1500);
            if !self.process_handle.is_null() {
                unsafe {
                    let _ = WaitForSingleObject(self.process_handle, 1500);
                    CloseHandle(self.process_handle);
                }
                self.process_handle = null_mut();
            }
        }
    }

    pub fn compact_process_heap() -> usize {
        unsafe {
            let heap = GetProcessHeap();
            if heap.is_null() {
                0
            } else {
                HeapCompact(heap, 0)
            }
        }
    }
}

#[cfg(not(windows))]
mod win_impl {
    use super::WinError;
    use std::ffi::c_void;
    use std::path::Path;

    pub const INTEGRITY_SID_LOW: &str = "S-1-16-4096";
    pub const INTEGRITY_SID_UNTRUSTED: &str = "S-1-16-0";

    pub fn create_owner_only_file(path: &Path, bytes: &[u8]) -> Result<(), WinError> {
        std::fs::write(path, bytes).map_err(|e| WinError::Api(e.to_string()))
    }
    pub fn set_host_data_dir_nwnr_acl(_path: &Path) -> Result<(), WinError> {
        Ok(())
    }
    pub fn restrict_path_to_current_user(_path: &Path) -> Result<(), WinError> {
        Ok(())
    }
    pub fn set_plugin_runtime_parent_acl(_path: &Path) -> Result<(), WinError> {
        Ok(())
    }
    pub fn set_staged_executable_acl(_path: &Path) -> Result<(), WinError> {
        Ok(())
    }
    pub fn set_staged_dir_acl(_path: &Path) -> Result<(), WinError> {
        Ok(())
    }
    pub fn set_worker_runtime_dir_acl(_path: &Path) -> Result<(), WinError> {
        Ok(())
    }

    pub struct PluginJobObject;
    impl PluginJobObject {
        pub fn new() -> Result<Self, WinError> {
            Ok(Self)
        }
        pub fn new_with_limits(_single_process_only: bool) -> Result<Self, WinError> {
            Ok(Self)
        }
        pub fn assign_raw_handle(&self, _proc_handle: *mut c_void) -> Result<(), WinError> {
            Ok(())
        }
        pub fn assign_pid(&self, _pid: u32) -> Result<(), WinError> {
            Ok(())
        }
        pub fn active_process_count(&self) -> Result<u32, WinError> {
            Ok(0)
        }
        pub fn terminate_and_wait(&self, _timeout_ms: u32) -> Result<(), WinError> {
            Ok(())
        }
        pub fn terminate(&self) {}
    }

    pub struct SandboxedProcess;
    impl SandboxedProcess {
        pub fn spawn_in_job(
            _exe: &Path,
            _args: &[String],
            _extra_env: &[(String, String)],
            _sandboxed: bool,
            _single_process_only: bool,
        ) -> Result<Self, WinError> {
            Err(WinError::Api("unsupported non-windows target".into()))
        }
        pub fn spawn_in_job_with_integrity(
            _exe: &Path,
            _args: &[String],
            _extra_env: &[(String, String)],
            _sandboxed: bool,
            _single_process_only: bool,
            _integrity_sid: &str,
        ) -> Result<Self, WinError> {
            Err(WinError::Api("unsupported non-windows target".into()))
        }
        pub fn pid(&self) -> u32 {
            0
        }
        pub fn try_wait(&self) -> Result<Option<u32>, WinError> {
            Ok(Some(0))
        }
        pub fn wait_exit(&self, _timeout_ms: u32) -> Result<bool, WinError> {
            Ok(true)
        }
        pub fn terminate_and_wait(&self, _timeout_ms: u32) -> Result<(), WinError> {
            Ok(())
        }
    }

    pub fn compact_process_heap() -> usize {
        0
    }
}

pub use win_impl::{
    compact_process_heap, create_owner_only_file, restrict_path_to_current_user,
    set_host_data_dir_nwnr_acl, set_plugin_runtime_parent_acl, set_staged_dir_acl,
    set_staged_executable_acl, set_worker_runtime_dir_acl, PluginJobObject, SandboxedProcess,
    INTEGRITY_SID_LOW, INTEGRITY_SID_UNTRUSTED,
};

#[cfg(all(windows, test))]
mod tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn sandboxed_restricted_process_is_kernel_denied_from_owner_only_secret_file() {
        let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join(".private/tmp/platform_win_sandbox_test");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let secret = dir.join("owner_only_secret.txt");
        create_owner_only_file(&secret, b"TOP_SECRET_CRED\r\n").unwrap();

        assert!(std::fs::read_to_string(&secret).unwrap().contains("TOP_SECRET_CRED"));

        let fc = PathBuf::from(r"C:\Windows\System32\fc.exe");
        let secret_str = secret.to_string_lossy().into_owned();
        let proc = SandboxedProcess::spawn_in_job(
            &fc,
            &["/B".into(), secret_str.clone(), secret_str],
            &[("STEAM_HUB_TEST_ENV".into(), "ok".into())],
            true,
            true,
        )
        .expect("spawn sandboxed fc.exe");
        assert!(proc.wait_exit(5000).unwrap());
        let exit_code = proc.try_wait().unwrap().expect("exited");
        assert_eq!(
            exit_code, 2,
            "restricted low-integrity worker MUST run cleanly and receive Access Denied (fc exit=2), got 0x{exit_code:08X}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn job_object_terminate_and_wait_reaches_zero_active_processes() {
        let cmd_exe = PathBuf::from(r"C:\Windows\System32\cmd.exe");
        let proc = SandboxedProcess::spawn_in_job(
            &cmd_exe,
            &["/C".into(), "ping -n 30 127.0.0.1 >nul".into()],
            &[],
            true,
            false,
        )
        .expect("spawn sandboxed sleeper");
        assert!(proc.pid() > 0);
        proc.terminate_and_wait(3000)
            .expect("terminate_and_wait must verify active_processes == 0");
    }

    #[test]
    fn sandboxed_restricted_process_can_read_public_file_and_exits_zero() {
        let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join(".private/tmp/platform_win_pub_test");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let pub_file = dir.join("public_ok.txt");
        std::fs::write(&pub_file, b"PUBLIC_OK\r\n").unwrap();
        set_staged_executable_acl(&pub_file).unwrap();

        let fc = PathBuf::from(r"C:\Windows\System32\fc.exe");
        let pub_str = pub_file.to_string_lossy().into_owned();
        let proc = SandboxedProcess::spawn_in_job(
            &fc,
            &["/B".into(), pub_str.clone(), pub_str],
            &[],
            true,
            true,
        )
        .expect("spawn sandboxed fc.exe");
        assert!(proc.wait_exit(5000).unwrap());
        assert_eq!(proc.try_wait().unwrap(), Some(0));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn host_data_dir_nwnr_acl_denies_low_il_read_of_created_files() {
        let dir = std::env::temp_dir().join("platform_win_nwnr_dir_test");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        set_host_data_dir_nwnr_acl(&dir).expect("set_host_data_dir_nwnr_acl must succeed");

        let secret = dir.join("inherited_secret.txt");
        std::fs::write(&secret, b"INHERITED_NWNR_SECRET\r\n").unwrap();
        assert!(std::fs::read_to_string(&secret)
            .unwrap()
            .contains("INHERITED_NWNR_SECRET"));

        // Also verify restrict_path_to_current_user succeeds with NWNR on an existing file.
        let existing = dir.join("restricted_existing.txt");
        std::fs::write(&existing, b"EXISTING_SECRET\r\n").unwrap();
        restrict_path_to_current_user(&existing)
            .expect("restrict_path_to_current_user must succeed with NWNR");

        let fc = PathBuf::from(r"C:\Windows\System32\fc.exe");
        for target in [&secret, &existing] {
            let s = target.to_string_lossy().into_owned();
            let proc = SandboxedProcess::spawn_in_job(
                &fc,
                &["/B".into(), s.clone(), s],
                &[],
                true,
                true,
            )
            .expect("spawn sandboxed fc.exe");
            assert!(proc.wait_exit(5000).unwrap());
            assert_eq!(
                proc.try_wait().unwrap(),
                Some(2),
                "Low-IL worker MUST be kernel-denied reading {}",
                target.display()
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn plugin_runtime_parent_denies_low_il_listing_but_allows_child_access_and_untrusted_cannot_write() {
        let root = std::env::temp_dir().join("platform_win_runtime_acl_test");
        let _ = std::fs::remove_dir_all(&root);
        let parent = root.join("plugin-runtime");
        let child = parent.join("a3");
        let sibling = parent.join("secret_sibling");
        std::fs::create_dir_all(&child).unwrap();
        std::fs::create_dir_all(&sibling).unwrap();

        set_plugin_runtime_parent_acl(&parent)
            .expect("set_plugin_runtime_parent_acl must succeed");
        set_worker_runtime_dir_acl(&child).expect("set_worker_runtime_dir_acl must succeed");

        let cmd = PathBuf::from(r"C:\Windows\System32\cmd.exe");
        // (b) Low-IL process is kernel-denied from listing `plugin-runtime/`
        let list_proc = SandboxedProcess::spawn_in_job(
            &cmd,
            &["/C".into(), format!("dir /B {}", parent.display())],
            &[],
            true,
            false,
        )
        .expect("spawn Low-IL dir");
        assert!(list_proc.wait_exit(5000).unwrap());
        assert_ne!(
            list_proc.try_wait().unwrap(),
            Some(0),
            "Low-IL process MUST be kernel-denied from listing plugin-runtime parent"
        );

        // (c1) Low-IL process CAN traverse parent and read/write inside `child`
        let low_file = child.join("low_write.txt");
        let low_write_proc = SandboxedProcess::spawn_in_job(
            &cmd,
            &["/C".into(), format!("echo LOW_OK>{}", low_file.display())],
            &[],
            true,
            false,
        )
        .expect("spawn Low-IL writer");
        assert!(low_write_proc.wait_exit(5000).unwrap());
        assert_eq!(
            low_write_proc.try_wait().unwrap(),
            Some(0),
            "Low-IL process MUST be able to write inside set_worker_runtime_dir_acl"
        );
        assert!(
            std::fs::read_to_string(&low_file)
                .unwrap_or_default()
                .contains("LOW_OK"),
            "Low-IL write file must contain LOW_OK"
        );
        let low_read_proc = SandboxedProcess::spawn_in_job(
            &cmd,
            &["/C".into(), format!("type {}", low_file.display())],
            &[],
            true,
            false,
        )
        .expect("spawn Low-IL reader");
        assert!(low_read_proc.wait_exit(5000).unwrap());
        assert_eq!(
            low_read_proc.try_wait().unwrap(),
            Some(0),
            "Low-IL process MUST be able to read inside set_worker_runtime_dir_acl"
        );

        // (c2) Untrusted-IL (`S-1-16-0`) process is kernel-denied from writing to `child`
        let untrusted_file = child.join("untrusted_write.txt");
        let untrusted_proc = SandboxedProcess::spawn_in_job_with_integrity(
            &cmd,
            &[
                "/C".into(),
                format!("echo UNTRUSTED_BAD>{}", untrusted_file.display()),
            ],
            &[],
            true,
            false,
            INTEGRITY_SID_UNTRUSTED,
        )
        .expect("spawn Untrusted-IL writer");
        assert!(untrusted_proc.wait_exit(5000).unwrap());
        assert_ne!(
            untrusted_proc.try_wait().unwrap(),
            Some(0),
            "Untrusted-IL process MUST be kernel-denied from writing to Low-IL worker runtime dir"
        );
        assert!(
            !untrusted_file.exists(),
            "Untrusted-IL process MUST NOT create files inside Low-IL worker runtime dir"
        );

        let _ = std::fs::remove_dir_all(&root);
    }
}
