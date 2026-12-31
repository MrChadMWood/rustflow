//! The one warning about a secrets file that other users may read.
//!
//! RustFlow does not harden its host: a configuration or password file that
//! is not private to this user is read anyway, after one `rflow:` warning on
//! stderr naming the file and its mode. Keeping the file private (mode 0600,
//! owned by the user) is the operator's job.

use std::collections::HashSet;
use std::io::Write;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

/// The warning's code (`docs/reference/runtime-errors.toml`).
pub const FILE_NOT_PRIVATE: &str = "FILE_NOT_PRIVATE";

/// The warning for `meta`, the metadata of the `what` at `path`, when the
/// file is open to other users (any group or other permission bit) or owned
/// by another user. `None` for a private file.
pub fn shared_file_warning(what: &str, path: &Path, meta: &std::fs::Metadata) -> Option<String> {
    let mode = meta.mode() & 0o7777;
    let user = rustix::process::geteuid().as_raw();
    let foreign = meta.uid() != user;
    if mode & 0o077 == 0 && !foreign {
        return None;
    }
    let owner = if foreign {
        format!(", owned by uid {} (not this user)", meta.uid())
    } else {
        String::new()
    };
    Some(format!(
        "{FILE_NOT_PRIVATE}: the {what} {} is mode {mode:04o}{owner}; reading it anyway \
         (chmod 0600, owned by this user, keeps it private)",
        path.display()
    ))
}

/// Print [`shared_file_warning`] once per path in this process.
pub fn warn_unless_private(what: &str, path: &Path, meta: &std::fs::Metadata) {
    static WARNED: Mutex<Option<HashSet<PathBuf>>> = Mutex::new(None);
    let Some(message) = shared_file_warning(what, path, meta) else {
        return;
    };
    let mut warned = WARNED
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if warned
        .get_or_insert_with(HashSet::new)
        .insert(path.to_owned())
    {
        let _ = writeln!(std::io::stderr().lock(), "rflow: warning: {message}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn only_a_file_open_to_others_is_named_with_its_mode() {
        let path = std::env::temp_dir().join(format!(
            "flow-artifacts-private-{}-{}",
            std::process::id(),
            crate::random_hex().unwrap()
        ));
        std::fs::write(&path, b"{}").unwrap();
        for (mode, warned) in [(0o600, false), (0o400, false), (0o640, true), (0o644, true)] {
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
            let meta = std::fs::metadata(&path).unwrap();
            let message = shared_file_warning("profile", &path, &meta);
            assert_eq!(message.is_some(), warned, "{mode:o}");
            if let Some(message) = message {
                assert!(message.starts_with("FILE_NOT_PRIVATE: the profile "));
                assert!(message.contains(&path.display().to_string()));
                assert!(message.contains(&format!("mode {mode:04o}")), "{message}");
            }
        }
        std::fs::remove_file(&path).unwrap();
    }
}
