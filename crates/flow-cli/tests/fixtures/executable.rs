//! Install test executables that another test thread's fork cannot make busy.
//!
//! Linux refuses to exec an inode while any descriptor open for writing to it
//! exists (`ETXTBSY`). A descriptor opened in this process, even with
//! `O_CLOEXEC`, is copied into every child that a parallel test thread forks
//! before that child reaches `exec`. Closing it here then does not end the
//! write, and renaming the path keeps the same inode. So a short-lived
//! `/bin/sh` writes the bytes: its writable descriptor never exists in this
//! process, and it has closed once the shell has been reaped.
#![allow(
    dead_code,
    reason = "each test target includes only the helpers it uses"
)]

use std::{
    fs,
    io::Write,
    os::unix::fs::PermissionsExt,
    path::Path,
    process::{Command, Stdio},
};

/// Create `path` (which must not exist) as an owner-only executable script.
pub fn write_executable(path: &Path, bytes: &[u8]) {
    install(path, Stdio::piped(), Some(bytes));
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
}

/// Create `to` (which must not exist) as a copy of the executable `from`,
/// with its permissions, like `fs::copy`.
pub fn copy_executable(from: &Path, to: &Path) {
    install(to, fs::File::open(from).unwrap().into(), None);
    fs::set_permissions(to, fs::metadata(from).unwrap().permissions()).unwrap();
}

fn install(path: &Path, stdin: Stdio, bytes: Option<&[u8]>) {
    let mut child = Command::new("/bin/sh")
        .args(["-c", "set -C && umask 077 && exec /bin/cat >\"$1\"", "sh"])
        .arg(path)
        .env_clear()
        .stdin(stdin)
        .spawn()
        .unwrap();
    if let Some(bytes) = bytes {
        // Dropping the pipe ends the input.
        child.stdin.take().unwrap().write_all(bytes).unwrap();
    }
    let status = child.wait().unwrap();
    assert!(status.success(), "{}: {status}", path.display());
}
