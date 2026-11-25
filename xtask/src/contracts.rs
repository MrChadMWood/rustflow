//! The selected root supplies maintained contract data, not an executable helper.
//! Python is needed only for this developer command, not for the native engine.

use std::{ffi::OsStr, io, path::Path, process::Command};

pub fn verify(project: &Path, root: &Path, python: &OsStr) -> io::Result<u8> {
    let status = Command::new(python)
        .arg("-B")
        .arg(project.join("tools/project.py"))
        .arg("--root")
        .arg(root.canonicalize()?)
        .arg("check-contracts")
        .status()?;
    // A signal or a nonportable exit code is an operational failure, never PASS.
    Ok(status
        .code()
        .and_then(|code| u8::try_from(code).ok())
        .unwrap_or(2))
}
