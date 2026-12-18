use std::ffi::c_void;
use std::ptr::{null, null_mut};

use base64::Engine as _;
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::{Result, WinError};

const CRYPTPROTECT_UI_FORBIDDEN: u32 = 0x1;
const MAX_PROTECT_BYTES: usize = 8 * 1024 * 1024;
const MAX_UNPROTECT_BYTES: usize = 12 * 1024 * 1024;

#[repr(C)]
#[derive(Default)]
struct CryptDataBlob {
    cb_data: u32,
    pb_data: *mut u8,
}

#[link(name = "crypt32")]
extern "system" {
    fn CryptProtectData(
        p_data_in: *const CryptDataBlob,
        sz_data_descr: *const u16,
        p_optional_entropy: *const CryptDataBlob,
        pv_reserved: *mut c_void,
        p_prompt_struct: *mut c_void,
        dw_flags: u32,
        p_data_out: *mut CryptDataBlob,
    ) -> i32;

    fn CryptUnprotectData(
        p_data_in: *const CryptDataBlob,
        ppsz_data_descr: *mut *mut u16,
        p_optional_entropy: *const CryptDataBlob,
        pv_reserved: *mut c_void,
        p_prompt_struct: *mut c_void,
        dw_flags: u32,
        p_data_out: *mut CryptDataBlob,
    ) -> i32;
}

#[link(name = "kernel32")]
extern "system" {
    fn LocalFree(h_mem: *mut c_void) -> *mut c_void;
    fn GetLastError() -> u32;
}

fn zeroize_and_free(blob: &mut CryptDataBlob) {
    if !blob.pb_data.is_null() {
        let len = blob.cb_data as usize;
        unsafe {
            for i in 0..len {
                std::ptr::write_volatile(blob.pb_data.add(i), 0u8);
            }
            LocalFree(blob.pb_data.cast());
        }
        blob.pb_data = null_mut();
        blob.cb_data = 0;
    }
}

/// Protect raw bytes under CurrentUser DPAPI without optional entropy or UI.
/// Matches `LocalDpapiProtocol.cs` and `app/vendor/cyber/windows-dpapi.mjs`.
pub fn dpapi_protect_bytes(plaintext: &[u8]) -> Result<Vec<u8>> {
    if plaintext.is_empty() || plaintext.len() > MAX_PROTECT_BYTES {
        return Err(WinError::Dpapi(format!(
            "plaintext length {} out of bounds",
            plaintext.len()
        )));
    }
    let data_in = CryptDataBlob {
        cb_data: u32::try_from(plaintext.len())
            .map_err(|_| WinError::Dpapi("plaintext length overflow".into()))?,
        pb_data: plaintext.as_ptr().cast_mut(),
    };
    let mut data_out = CryptDataBlob::default();
    let ok = unsafe {
        CryptProtectData(
            &data_in,
            null(),
            null(),
            null_mut(),
            null_mut(),
            CRYPTPROTECT_UI_FORBIDDEN,
            &mut data_out,
        )
    };
    if ok == 0 || data_out.pb_data.is_null() {
        let err = unsafe { GetLastError() };
        zeroize_and_free(&mut data_out);
        return Err(WinError::Dpapi(format!(
            "CryptProtectData failed with Win32 error {err}"
        )));
    }
    let len = data_out.cb_data as usize;
    if len > MAX_UNPROTECT_BYTES {
        zeroize_and_free(&mut data_out);
        return Err(WinError::Dpapi("protected blob exceeds limit".into()));
    }
    let slice = unsafe { std::slice::from_raw_parts(data_out.pb_data, len) };
    let out = slice.to_vec();
    zeroize_and_free(&mut data_out);
    Ok(out)
}

/// Unprotect raw CurrentUser DPAPI bytes without optional entropy or UI.
pub fn dpapi_unprotect_bytes(ciphertext: &[u8]) -> Result<Vec<u8>> {
    if ciphertext.is_empty() || ciphertext.len() > MAX_UNPROTECT_BYTES {
        return Err(WinError::Dpapi(format!(
            "ciphertext length {} out of bounds",
            ciphertext.len()
        )));
    }
    let data_in = CryptDataBlob {
        cb_data: u32::try_from(ciphertext.len())
            .map_err(|_| WinError::Dpapi("ciphertext length overflow".into()))?,
        pb_data: ciphertext.as_ptr().cast_mut(),
    };
    let mut data_out = CryptDataBlob::default();
    let ok = unsafe {
        CryptUnprotectData(
            &data_in,
            null_mut(),
            null(),
            null_mut(),
            null_mut(),
            CRYPTPROTECT_UI_FORBIDDEN,
            &mut data_out,
        )
    };
    if ok == 0 || data_out.pb_data.is_null() {
        let err = unsafe { GetLastError() };
        zeroize_and_free(&mut data_out);
        return Err(WinError::Dpapi(format!(
            "CryptUnprotectData failed with Win32 error {err}"
        )));
    }
    let len = data_out.cb_data as usize;
    if len > MAX_UNPROTECT_BYTES {
        zeroize_and_free(&mut data_out);
        return Err(WinError::Dpapi("unprotected blob exceeds limit".into()));
    }
    let slice = unsafe { std::slice::from_raw_parts(data_out.pb_data, len) };
    let out = slice.to_vec();
    zeroize_and_free(&mut data_out);
    Ok(out)
}

pub fn dpapi_protect_base64(plaintext: &[u8]) -> Result<String> {
    let raw = dpapi_protect_bytes(plaintext)?;
    Ok(base64::engine::general_purpose::STANDARD.encode(raw))
}

pub fn dpapi_unprotect_base64(b64: &str) -> Result<Vec<u8>> {
    let raw = base64::engine::general_purpose::STANDARD.decode(b64.trim())?;
    dpapi_unprotect_bytes(&raw)
}

pub fn dpapi_protect_json<T: Serialize>(value: &T) -> Result<String> {
    let bytes = serde_json::to_vec(value)?;
    dpapi_protect_base64(&bytes)
}

pub fn dpapi_unprotect_json<T: DeserializeOwned>(b64: &str) -> Result<T> {
    let mut bytes = dpapi_unprotect_base64(b64)?;
    let parsed = serde_json::from_slice::<T>(&bytes);
    for b in &mut bytes {
        unsafe { std::ptr::write_volatile(b, 0u8) };
    }
    Ok(parsed?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct SampleSecret {
        namespace: String,
        alias: String,
        value: u64,
    }

    #[test]
    fn dpapi_roundtrip_json() {
        let input = SampleSecret {
            namespace: "tbh-vault-v1".into(),
            alias: "synthetic-test".into(),
            value: 76561190000001001,
        };
        let b64 = dpapi_protect_json(&input).expect("protect");
        let output: SampleSecret = dpapi_unprotect_json(&b64).expect("unprotect");
        assert_eq!(input, output);
    }
}
