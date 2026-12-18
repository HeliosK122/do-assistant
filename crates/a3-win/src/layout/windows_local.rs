use std::ffi::{OsStr, OsString};
use std::fs;
use std::io::{self, ErrorKind};
use std::os::windows::ffi::{OsStrExt, OsStringExt};
use std::path::{Component, Path, PathBuf, Prefix};

use super::{describe, invalid, is_redirected, metadata_if_present};

#[link(name = "kernel32")]
extern "system" {
    fn QueryDosDeviceW(device: *const u16, target: *mut u16, chars: u32) -> u32;
}

const MAX_REDIRECTS: usize = 32;

fn local_root_error(path: &Path) -> io::Error {
    invalid(format!(
        "a local Windows disk path is required: {}",
        path.display()
    ))
}

fn volume_name(name: &OsStr) -> bool {
    let value = name.to_string_lossy();
    let Some(guid) = value.get(7..43).filter(|_| value.len() == 44) else {
        return false;
    };
    value
        .get(..7)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("Volume{"))
        && value.ends_with('}')
        && guid.bytes().enumerate().all(|(i, byte)| {
            if matches!(i, 8 | 13 | 18 | 23) {
                byte == b'-'
            } else {
                byte.is_ascii_hexdigit()
            }
        })
}

fn check_prefix(path: &Path) -> io::Result<()> {
    if let Some(Component::Prefix(prefix)) = path.components().next() {
        match prefix.kind() {
            Prefix::Disk(_) | Prefix::VerbatimDisk(_) => {}
            Prefix::Verbatim(label) if volume_name(label) => {}
            _ => return Err(local_root_error(path)),
        }
    }
    Ok(())
}

pub(super) fn check_name(name: &OsStr) -> io::Result<()> {
    let text = name.to_string_lossy();
    let base = text.split('.').next().unwrap_or("").trim_end_matches(' ');
    let upper = base.to_ascii_uppercase();
    let numbered_device = upper
        .strip_prefix("COM")
        .or_else(|| upper.strip_prefix("LPT"))
        .is_some_and(|suffix| {
            let mut chars = suffix.chars();
            matches!(chars.next(), Some('1'..='9' | '¹' | '²' | '³')) && chars.next().is_none()
        });
    if text.ends_with(['.', ' '])
        || text
            .chars()
            .any(|ch| ch < '\u{20}' || matches!(ch, ':' | '"' | '<' | '>' | '|' | '*' | '?'))
        || numbered_device
        || matches!(
            upper.as_str(),
            "CON" | "CONIN$" | "CONOUT$" | "NUL" | "PRN" | "AUX"
        )
    {
        return Err(invalid(format!(
            "ambiguous or device Windows path component: {text}"
        )));
    }
    Ok(())
}

fn dos_target(device: &OsStr) -> io::Result<OsString> {
    // This looks up the per-session DOS object mapping. It does not open the
    // drive, including mapped SMB drives backed by a network redirector.
    let key: Vec<u16> = device.encode_wide().chain([0]).collect();
    let mut buffer = vec![0u16; 32_768];
    let count = unsafe { QueryDosDeviceW(key.as_ptr(), buffer.as_mut_ptr(), buffer.len() as u32) };
    if count == 0 {
        return Err(io::Error::last_os_error());
    }
    let current: Vec<_> = buffer
        .into_iter()
        .take(count as usize)
        .take_while(|u| *u != 0)
        .collect();
    Ok(OsString::from_wide(&current))
}

fn local_disk_device(target: &str) -> bool {
    let target = target.to_ascii_lowercase();
    // Regular fixed and removable volumes use the same HarddiskVolume form.
    ["\\device\\harddiskvolume", "\\device\\cdrom"]
        .into_iter()
        .any(|prefix| {
            target
                .strip_prefix(prefix)
                .is_some_and(|id| !id.is_empty() && id.bytes().all(|byte| byte.is_ascii_digit()))
        })
}

fn redirect_dos_target(target: &OsStr) -> Option<PathBuf> {
    let prefix = [
        u16::from(b'\\'),
        u16::from(b'?'),
        u16::from(b'?'),
        u16::from(b'\\'),
    ];
    let target: Vec<_> = target.encode_wide().collect();
    let tail = target.strip_prefix(&prefix)?;
    let mut path = OsString::from(r"\\?\");
    path.push(OsString::from_wide(tail));
    Some(PathBuf::from(path))
}

fn resolve_from(path: &Path, redirects: usize) -> io::Result<PathBuf> {
    if redirects >= MAX_REDIRECTS {
        return Err(invalid(format!(
            "too many local path redirects: {}",
            path.display()
        )));
    }
    check_prefix(path)?;
    let absolute = std::path::absolute(path)?;
    check_prefix(&absolute)?;
    let mut parts = absolute.components();
    let device = match parts.next() {
        Some(Component::Prefix(prefix)) => match prefix.kind() {
            Prefix::Disk(letter) | Prefix::VerbatimDisk(letter) => {
                OsString::from(format!("{}:", char::from(letter)))
            }
            Prefix::Verbatim(label) => label.to_owned(),
            _ => return Err(local_root_error(path)),
        },
        _ => return Err(local_root_error(path)),
    };
    if !matches!(parts.next(), Some(Component::RootDir)) {
        return Err(local_root_error(path));
    }
    let target = dos_target(&device).map_err(|error| describe(error, path))?;
    if !local_disk_device(&target.to_string_lossy()) {
        if let Some(alias) = redirect_dos_target(&target) {
            return resolve_from(&alias.join(parts.as_path()), redirects + 1);
        }
        return Err(local_root_error(path));
    }

    let mut root = OsString::from(r"\\?\");
    root.push(device);
    root.push("\\");
    let mut resolved = PathBuf::from(root);
    let mut missing = Vec::new();
    for part in parts {
        let name = match part {
            Component::Normal(name) => name,
            Component::CurDir => continue,
            Component::ParentDir => {
                if missing.pop().is_none() {
                    resolved.pop();
                }
                continue;
            }
            _ => return Err(local_root_error(path)),
        };
        check_name(name)?;
        if !missing.is_empty() {
            missing.push(name.to_owned());
            continue;
        }
        let child = resolved.join(name);
        match metadata_if_present(&child)? {
            Some(metadata) if is_redirected(&metadata) => {
                // read_link reads the reparse data for this final component
                // without traversing its actual substitute destination.
                let destination = fs::read_link(&child).map_err(|error| describe(error, &child))?;
                let destination = if destination.is_absolute() {
                    destination
                } else if destination.has_root()
                    || matches!(destination.components().next(), Some(Component::Prefix(_)))
                {
                    return Err(local_root_error(&destination));
                } else {
                    resolved.join(destination)
                };
                resolved = resolve_from(&destination, redirects + 1)?;
                if !resolved.try_exists()? {
                    return Err(io::Error::new(
                        ErrorKind::NotFound,
                        format!("dangling local path redirect: {}", child.display()),
                    ));
                }
            }
            Some(_) => resolved = child,
            None => missing.push(name.to_owned()),
        }
    }

    // All existing ancestors have been checked before following this path.
    // Keep the filesystem spelling (e.g. for DOS short-name aliases).
    let mut resolved = fs::canonicalize(&resolved).map_err(|error| describe(error, &resolved))?;
    check_prefix(&resolved)?;
    for name in missing {
        resolved.push(name);
    }
    Ok(resolved)
}

pub(super) fn resolve(path: &Path) -> io::Result<PathBuf> {
    resolve_from(path, 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unsupported_dos_devices_cannot_be_used_as_local_volumes() {
        for target in [
            r"\Device\Mup\127.0.0.1\test",
            r"\Device\LanmanRedirector\;X:000000\127.0.0.1\test",
            r"\Device\Null",
            r"\Device\HarddiskVolume3\file",
        ] {
            assert!(!local_disk_device(target), "{target}");
        }
        assert!(local_disk_device(r"\Device\HarddiskVolume3"));
        assert!(local_disk_device(r"\Device\CdRom0"));
    }

    #[test]
    fn unc_and_device_names_fail_before_opening_paths() {
        for path in [
            r"\\127.0.0.1\offline-fixture\entry",
            r"\\?\UNC\127.0.0.1\offline-fixture\entry",
            r"\\.\NUL",
            r"\\?\GLOBALROOT\Device\Null",
            r"\\?\C:\NUL.txt",
            r"C:\CONIN$",
            r"C:\PRN",
            r"C:\COM¹.log",
            r"C:\users:stream",
        ] {
            let err = resolve(Path::new(path)).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::InvalidInput, "{path}: {err}");
        }
    }
}
