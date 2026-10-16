//! Preserve the reviewed Python validator as the development baseline oracle.
//! The selected root supplies data, never the executable helper. Python is a
//! development prerequisite here; passive product inspection remains native.

use std::{ffi::OsStr, io, path::Path, process::Command};

pub fn verify(project: &Path, root: &Path, python: &OsStr) -> io::Result<u8> {
    let status = Command::new(python)
        .arg("-B")
        .arg(project.join("tools/project.py"))
        .arg("--root")
        .arg(root.canonicalize()?)
        .arg("baseline")
        .status()?;
    // A signal or a nonportable exit code is an operational failure, never PASS.
    Ok(status
        .code()
        .and_then(|code| u8::try_from(code).ok())
        .unwrap_or(2))
}
