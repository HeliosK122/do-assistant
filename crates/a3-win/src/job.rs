use std::ffi::c_void;
use std::os::windows::io::AsRawHandle;
use std::process::Child;
use std::ptr::{null, null_mut};

use crate::{Result, WinError};

const JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS: i32 = 9;
const JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE: u32 = 0x0000_2000;

#[repr(C)]
#[derive(Default)]
struct IoCounters {
    read_operation_count: u64,
    write_operation_count: u64,
    other_operation_count: u64,
    read_transfer_count: u64,
    write_transfer_count: u64,
    other_transfer_count: u64,
}

#[repr(C)]
#[derive(Default)]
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
#[derive(Default)]
struct JobObjectExtendedLimitInformation {
    basic_limit_information: JobObjectBasicLimitInformation,
    io_info: IoCounters,
    process_memory_limit: usize,
    job_memory_limit: usize,
    peak_process_memory_used: usize,
    peak_job_memory_used: usize,
}

#[link(name = "kernel32")]
extern "system" {
    fn CreateJobObjectW(lp_job_attributes: *mut c_void, lp_name: *const u16) -> *mut c_void;
    fn SetInformationJobObject(
        h_job: *mut c_void,
        job_object_information_class: i32,
        lp_job_object_information: *const c_void,
        cb_job_object_information_length: u32,
    ) -> i32;
    fn AssignProcessToJobObject(h_job: *mut c_void, h_process: *mut c_void) -> i32;
    fn CloseHandle(h_object: *mut c_void) -> i32;
    fn GetLastError() -> u32;
}

/// Win32 Job Object configured with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` so helper
/// subprocesses (such as `SteamKitProbe.exe --session-broker`) cannot leak if the parent terminates.
#[derive(Debug)]
pub struct ChildJobObject {
    handle: *mut c_void,
}

unsafe impl Send for ChildJobObject {}
unsafe impl Sync for ChildJobObject {}

impl ChildJobObject {
    pub fn create_kill_on_close() -> Result<Self> {
        let handle = unsafe { CreateJobObjectW(null_mut(), null()) };
        if handle.is_null() {
            let code = unsafe { GetLastError() };
            return Err(WinError::Os {
                code,
                message: "CreateJobObjectW failed".into(),
            });
        }
        let mut info = JobObjectExtendedLimitInformation::default();
        info.basic_limit_information.limit_flags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        let ok = unsafe {
            SetInformationJobObject(
                handle,
                JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS,
                (&info as *const JobObjectExtendedLimitInformation).cast(),
                std::mem::size_of::<JobObjectExtendedLimitInformation>() as u32,
            )
        };
        if ok == 0 {
            let code = unsafe { GetLastError() };
            unsafe {
                CloseHandle(handle);
            }
            return Err(WinError::Os {
                code,
                message: "SetInformationJobObject(KILL_ON_JOB_CLOSE) failed".into(),
            });
        }
        Ok(Self { handle })
    }

    pub fn assign_child(&self, child: &Child) -> Result<()> {
        let proc_handle = child.as_raw_handle() as *mut c_void;
        let ok = unsafe { AssignProcessToJobObject(self.handle, proc_handle) };
        if ok == 0 {
            let code = unsafe { GetLastError() };
            return Err(WinError::Os {
                code,
                message: "AssignProcessToJobObject failed".into(),
            });
        }
        Ok(())
    }

    pub fn assign_raw_handle(&self, proc_handle: *mut c_void) -> Result<()> {
        if proc_handle.is_null() {
            return Err(WinError::Os {
                code: 0,
                message: "null process handle".into(),
            });
        }
        let ok = unsafe { AssignProcessToJobObject(self.handle, proc_handle) };
        if ok == 0 {
            let code = unsafe { GetLastError() };
            return Err(WinError::Os {
                code,
                message: "AssignProcessToJobObject failed".into(),
            });
        }
        Ok(())
    }
}

impl Drop for ChildJobObject {
    fn drop(&mut self) {
        if !self.handle.is_null() {
            unsafe {
                CloseHandle(self.handle);
            }
            self.handle = null_mut();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn creates_and_drops_kill_on_close_job_object() {
        let job = ChildJobObject::create_kill_on_close().expect("create job");
        drop(job);
    }
}
