use std::fs;
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};

#[cfg(windows)]
mod windows_local;

pub const ISOLATION_MARKER: &str = ".tbh-isolated-v1";
const ISOLATION_VALUE: &str = "tbh-isolated-v1";

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(ErrorKind::InvalidInput, message.into())
}

fn describe(error: io::Error, path: &Path) -> io::Error {
    io::Error::new(error.kind(), format!("{}: {error}", path.display()))
}

/// Resolve aliases in every existing ancestor, including for a pending directory.
/// A dangling link is an error, so a rejected target cannot become a writable path.
pub fn canonical_location(path: &Path) -> io::Result<PathBuf> {
    #[cfg(windows)]
    {
        windows_local::resolve(path)
    }
    #[cfg(not(windows))]
    {
        platform_canonical_location(path)
    }
}

#[cfg(not(windows))]
fn platform_canonical_location(path: &Path) -> io::Result<PathBuf> {
    let absolute = std::path::absolute(path)?;
    if absolute
        .components()
        .any(|part| matches!(part, std::path::Component::ParentDir))
    {
        // On platforms whose absolute() leaves '..', normalize through the same
        // resolved ancestor used for the actual access.
        let mut resolved = PathBuf::new();
        for part in absolute.components() {
            if matches!(part, std::path::Component::ParentDir) {
                resolved = canonical_location(&resolved)?;
                resolved.pop();
            } else {
                resolved.push(part);
            }
        }
        return canonical_location(&resolved);
    }

    let mut cursor = absolute.as_path();
    let mut missing = Vec::new();
    loop {
        match fs::canonicalize(cursor) {
            Ok(mut resolved) => {
                for part in missing.into_iter().rev() {
                    resolved.push(part);
                }
                return Ok(resolved);
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {
                match fs::symlink_metadata(cursor) {
                    Ok(_) => return Err(describe(error, cursor)),
                    Err(error) if error.kind() == ErrorKind::NotFound => {}
                    Err(error) => return Err(describe(error, cursor)),
                }
                let Some((parent, name)) = cursor.parent().zip(cursor.file_name()) else {
                    return Ok(absolute);
                };
                missing.push(name);
                cursor = parent;
            }
            Err(error) => return Err(describe(error, cursor)),
        }
    }
}

fn local_leaf(path: &Path) -> io::Result<PathBuf> {
    match path.parent().zip(path.file_name()) {
        Some((parent, name)) if !parent.as_os_str().is_empty() => {
            #[cfg(windows)]
            windows_local::check_name(name)?;
            Ok(canonical_location(parent)?.join(name))
        }
        _ => canonical_location(path),
    }
}

fn component_eq(left: std::path::Component<'_>, right: std::path::Component<'_>) -> bool {
    #[cfg(windows)]
    {
        // Ordinal comparison implements the Windows case rules without losing
        // non-ASCII spellings or unpaired UTF-16 code units.
        use std::os::windows::ffi::OsStrExt;
        #[link(name = "kernel32")]
        extern "system" {
            fn CompareStringOrdinal(
                a: *const u16,
                a_len: i32,
                b: *const u16,
                b_len: i32,
                ignore_case: i32,
            ) -> i32;
        }
        let left: Vec<_> = left.as_os_str().encode_wide().collect();
        let right: Vec<_> = right.as_os_str().encode_wide().collect();
        // CSTR_EQUAL
        unsafe {
            CompareStringOrdinal(
                left.as_ptr(),
                left.len() as i32,
                right.as_ptr(),
                right.len() as i32,
                1,
            ) == 2
        }
    }
    #[cfg(not(windows))]
    {
        left == right
    }
}

/// Compare resolved paths by components, with the filesystem's case convention.
pub fn contains_location(root: &Path, path: &Path) -> bool {
    let mut parts = path.components();
    root.components().all(|root_part| {
        parts
            .next()
            .is_some_and(|part| component_eq(root_part, part))
    })
}

pub fn same_location(left: &Path, right: &Path) -> bool {
    contains_location(left, right) && contains_location(right, left)
}

pub fn deployed_private_roots(app_dir: &Path) -> Vec<PathBuf> {
    let install_dir = app_dir.parent().unwrap_or(app_dir);
    let configured = install_dir.join(".private");
    vec![configured.join("app"), configured.join("app-rs")]
}

fn is_redirected(metadata: &fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        metadata.file_attributes() & 0x400 != 0 // FILE_ATTRIBUTE_REPARSE_POINT
    }
    #[cfg(not(windows))]
    {
        metadata.file_type().is_symlink()
    }
}

fn metadata_if_present(path: &Path) -> io::Result<Option<fs::Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => Ok(Some(metadata)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(describe(error, path)),
    }
}

pub fn under_formal_layout(path: &Path) -> io::Result<bool> {
    for ancestor in path.ancestors() {
        if !metadata_if_present(ancestor)?.is_some_and(|item| item.is_dir()) {
            continue;
        }
        // An old TBH installation may predate the Rust release manifest. Its
        // launcher and app identify the protected data paths even if `app-dir`
        // supplied by this caller refers to a different checkout.
        if metadata_if_present(&ancestor.join("启动TBH-Rust.bat"))?
            .is_some_and(|item| item.is_file())
            && metadata_if_present(&ancestor.join("app"))?.is_some_and(|item| item.is_dir())
        {
            for root in deployed_private_roots(&ancestor.join("app")) {
                let root = canonical_location(&root)?;
                if contains_location(&root, path) || contains_location(path, &root) {
                    return Ok(true);
                }
            }
        }
        // The existing Node owner databases identify privately mounted live
        // roots whose original installation is not an ancestor of the mount.
        if metadata_if_present(&ancestor.join("management-owner.sqlite"))?
            .is_some_and(|item| item.is_file())
            && metadata_if_present(&ancestor.join("management-launch.sqlite"))?
                .is_some_and(|item| item.is_file())
            && metadata_if_present(&ancestor.join("managed"))?.is_some_and(|item| item.is_dir())
        {
            return Ok(true);
        }
    }
    Ok(false)
}

pub fn reject_formal_ancestors(path: &Path) -> io::Result<()> {
    if under_formal_layout(path)? {
        return Err(invalid(format!(
            "isolated data overlaps formal data: {}",
            path.display()
        )));
    }
    Ok(())
}

fn reject_hard_link(path: &Path, metadata: &fs::Metadata) -> io::Result<()> {
    if !metadata.is_file() {
        return Ok(());
    }
    #[cfg(windows)]
    let links = {
        use std::ffi::c_void;
        use std::os::windows::{fs::OpenOptionsExt, io::AsRawHandle};
        #[link(name = "kernel32")]
        extern "system" {
            fn GetFileInformationByHandle(handle: *mut c_void, info: *mut u32) -> i32;
        }
        // Access 0 requests metadata only, including for SQLite files an
        // independent writer has opened. BY_HANDLE_FILE_INFORMATION is 13 DWORDs.
        let handle = match fs::OpenOptions::new()
            .access_mode(0)
            .custom_flags(0x0020_0000) // FILE_FLAG_OPEN_REPARSE_POINT
            .open(path)
        {
            Ok(handle) => handle,
            Err(error) if error.kind() == ErrorKind::NotFound && metadata_if_present(path)?.is_none() => {
                // SQLite can close a sidecar or publish a staged ledger after
                // the directory scan has already obtained its metadata.
                return Ok(());
            }
            Err(error) => return Err(describe(error, path)),
        };
        let mut info = [0u32; 13];
        if unsafe { GetFileInformationByHandle(handle.as_raw_handle(), info.as_mut_ptr()) } == 0 {
            return Err(describe(io::Error::last_os_error(), path));
        }
        u64::from(info[10])
    };
    #[cfg(unix)]
    let links = {
        use std::os::unix::fs::MetadataExt;
        metadata.nlink()
    };
    #[cfg(not(any(unix, windows)))]
    let links = 1;
    if links > 1 {
        return Err(invalid(format!(
            "data layout contains a hard link: {}",
            path.display()
        )));
    }
    Ok(())
}

fn check_entry(path: &Path, metadata: &fs::Metadata) -> io::Result<()> {
    if is_redirected(metadata) {
        return Err(invalid(format!(
            "data layout contains a redirected entry: {}",
            path.display()
        )));
    }
    reject_hard_link(path, metadata)
}

pub fn reject_redirected_path(path: &Path) -> io::Result<()> {
    let leaf = local_leaf(path)?;
    reject_leaf_in_local_directory(&leaf)
}

// For file sets whose common parent has already been checked by
// canonical_location, inspecting each leaf never traverses its redirection.
pub(crate) fn reject_leaf_in_local_directory(leaf: &Path) -> io::Result<()> {
    if let Some(metadata) = metadata_if_present(leaf)? {
        check_entry(leaf, &metadata)?;
    }
    Ok(())
}

pub fn reject_isolation_marker(path: &Path) -> io::Result<()> {
    let path = canonical_location(path)?;
    for ancestor in path.ancestors() {
        if metadata_if_present(&ancestor.join(ISOLATION_MARKER))?.is_some() {
            return Err(invalid(format!(
                "formal data cannot use an isolated location: {}",
                path.display()
            )));
        }
    }
    Ok(())
}

/// Reject any redirection within already-resolved data trees before their readers or
/// writers see them. In particular `DirEntry::file_type().is_symlink()` alone is not
/// sufficient for Windows directory junctions.
pub fn reject_redirected_tree(path: &Path) -> io::Result<()> {
    let mut pending = vec![local_leaf(path)?];
    while let Some(item) = pending.pop() {
        if let Some(metadata) = metadata_if_present(&item)? {
            check_entry(&item, &metadata)?;
            if metadata.is_dir() {
                for entry in fs::read_dir(&item).map_err(|error| describe(error, &item))? {
                    pending.push(entry?.path());
                }
            }
        }
    }
    Ok(())
}

#[derive(Clone)]
pub struct IsolationBoundary {
    anchor: PathBuf,
}

impl IsolationBoundary {
    pub fn open(anchor: &Path, formal_roots: &[PathBuf]) -> io::Result<Self> {
        let anchor = canonical_location(anchor)?;
        reject_formal_ancestors(&anchor)?;
        for formal in formal_roots {
            let formal = canonical_location(formal)?;
            if contains_location(&formal, &anchor) || contains_location(&anchor, &formal) {
                return Err(invalid(format!(
                    "isolated root overlaps formal data: {}",
                    anchor.display()
                )));
            }
        }
        let marker = anchor.join(ISOLATION_MARKER);
        let metadata =
            metadata_if_present(&marker)?.filter(|item| item.is_file() && !is_redirected(item));
        if metadata.is_none_or(|item| item.len() > 32)
            || fs::read_to_string(&marker)
                .map_err(|error| describe(error, &marker))?
                .trim_end_matches(['\r', '\n'])
                != ISOLATION_VALUE
        {
            return Err(invalid(format!(
                "isolated root requires a {ISOLATION_MARKER} marker: {}",
                anchor.display()
            )));
        }
        reject_redirected_path(&marker)?;
        Ok(Self { anchor })
    }

    pub fn anchor(&self) -> &Path {
        &self.anchor
    }

    pub fn require_within(&self, role: &str, path: &Path) -> io::Result<PathBuf> {
        let resolved = canonical_location(path)?;
        if !contains_location(&self.anchor, &resolved) {
            return Err(invalid(format!(
                "{role} must stay inside --isolated-root: {}",
                path.display()
            )));
        }
        reject_formal_ancestors(&resolved)?;
        for entry in resolved
            .ancestors()
            .take_while(|entry| !same_location(entry, &self.anchor))
        {
            if entry.is_dir() && metadata_if_present(&entry.join(ISOLATION_MARKER))?.is_some() {
                return Err(invalid(format!(
                    "{role} crosses into a different isolated root: {}",
                    entry.display()
                )));
            }
        }
        Ok(resolved)
    }
}

#[cfg(all(windows, test))]
mod tests {
    use super::*;

    #[test]
    fn a_file_published_during_the_scan_does_not_fail_the_hard_link_check() {
        let dir = std::env::temp_dir().join(format!("tbh-ledger-publication-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&dir).unwrap();
        let staged = dir.join(".native-ledger-temporary.sqlite");
        let published = dir.join("ledger.sqlite");
        fs::write(&staged, b"local ledger fixture").unwrap();
        let listed = fs::symlink_metadata(&staged).unwrap();
        fs::rename(&staged, &published).unwrap();

        check_entry(&staged, &listed).unwrap();
        reject_redirected_path(&published).unwrap();

        fs::hard_link(&published, &staged).unwrap();
        let error = reject_redirected_path(&staged).unwrap_err();
        assert!(error.to_string().contains("hard link"));

        fs::remove_file(&staged).unwrap();
        fs::remove_file(&published).unwrap();
        fs::remove_dir(&dir).unwrap();
    }
}
