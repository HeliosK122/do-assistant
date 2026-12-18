use std::ffi::c_void;

use crate::{Result, WinError};

#[repr(C)]
#[derive(Default)]
struct ProcessMemoryCountersEx {
    cb: u32,
    page_fault_count: u32,
    peak_working_set_size: usize,
    working_set_size: usize,
    quota_peak_paged_pool_usage: usize,
    quota_paged_pool_usage: usize,
    quota_peak_non_paged_pool_usage: usize,
    quota_non_paged_pool_usage: usize,
    pagefile_usage: usize,
    peak_pagefile_usage: usize,
    private_usage: usize,
}

#[repr(C)]
#[derive(Default)]
struct ProcessMemoryCountersEx2 {
    cb: u32,
    page_fault_count: u32,
    peak_working_set_size: usize,
    working_set_size: usize,
    quota_peak_paged_pool_usage: usize,
    quota_paged_pool_usage: usize,
    quota_peak_non_paged_pool_usage: usize,
    quota_non_paged_pool_usage: usize,
    pagefile_usage: usize,
    peak_pagefile_usage: usize,
    private_usage: usize,
    private_working_set_size: usize,
    shared_commit_usage: u64,
}

#[link(name = "kernel32")]
extern "system" {
    fn GetCurrentProcess() -> *mut c_void;
    fn GetProcessHeap() -> *mut c_void;
    fn HeapCompact(heap: *mut c_void, flags: u32) -> usize;
    fn K32GetProcessMemoryInfo(
        process: *mut c_void,
        ppsmem_counters: *mut c_void,
        cb: u32,
    ) -> i32;
    fn GetLastError() -> u32;
}

/// Coalesces free blocks and asks Windows NT Heap to decommit empty sub-segments on the process heap.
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

#[derive(Debug, Clone, Copy)]
pub struct MemoryStats {
    pub working_set_bytes: u64,
    pub peak_working_set_bytes: u64,
    pub private_bytes: u64,
    pub private_working_set_bytes: u64,
}

pub fn current_process_memory() -> Result<MemoryStats> {
    let mut counters_ex2 = ProcessMemoryCountersEx2 {
        cb: std::mem::size_of::<ProcessMemoryCountersEx2>() as u32,
        ..Default::default()
    };
    let ok2 = unsafe {
        K32GetProcessMemoryInfo(
            GetCurrentProcess(),
            (&mut counters_ex2 as *mut ProcessMemoryCountersEx2).cast::<c_void>(),
            counters_ex2.cb,
        )
    };
    if ok2 != 0 {
        return Ok(MemoryStats {
            working_set_bytes: counters_ex2.working_set_size as u64,
            peak_working_set_bytes: counters_ex2.peak_working_set_size as u64,
            private_bytes: counters_ex2.private_usage as u64,
            private_working_set_bytes: counters_ex2.private_working_set_size as u64,
        });
    }

    let mut counters = ProcessMemoryCountersEx {
        cb: std::mem::size_of::<ProcessMemoryCountersEx>() as u32,
        ..Default::default()
    };
    let ok = unsafe {
        K32GetProcessMemoryInfo(
            GetCurrentProcess(),
            (&mut counters as *mut ProcessMemoryCountersEx).cast::<c_void>(),
            counters.cb,
        )
    };
    if ok == 0 {
        let code = unsafe { GetLastError() };
        return Err(WinError::Os {
            code,
            message: "K32GetProcessMemoryInfo failed".into(),
        });
    }
    Ok(MemoryStats {
        working_set_bytes: counters.working_set_size as u64,
        peak_working_set_bytes: counters.peak_working_set_size as u64,
        private_bytes: counters.private_usage as u64,
        private_working_set_bytes: counters.working_set_size as u64,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_current_process_private_bytes() {
        let stats = current_process_memory().expect("mem stats");
        assert!(stats.private_bytes > 0);
        assert!(stats.working_set_bytes > 0);
        assert!(stats.private_working_set_bytes > 0);
        let _ = compact_process_heap();
    }
}
