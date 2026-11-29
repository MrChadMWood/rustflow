//! Process selection for ordinary, locally configured Python environments.
//! This module does not admit work, supervise processes, or attest an environment.

use std::{
    io,
    path::{self, Path, PathBuf},
    process::Command,
};

const VENV_PYTHON: &str = if cfg!(windows) {
    "Scripts/python.exe"
} else {
    "bin/python"
};

const PROBE: &str = r#"
import json
import platform
import sys

print(json.dumps({
    "implementation": sys.implementation.name,
    "version": platform.python_version(),
    "implementation_version": list(sys.implementation.version),
    "platform": sys.platform,
    "machine": platform.machine(),
    "venv": sys.prefix != sys.base_prefix,
}))
"#;

/// An ordinary interpreter path, supplied by trusted local worker configuration.
/// This records a selection, not a pinned executable or a compatibility decision.
#[derive(Debug, Clone)]
pub struct PythonEnvironment {
    executable: PathBuf,
}

impl PythonEnvironment {
    /// Resolve a path relative to the caller's current directory, without a PATH
    /// search or symlink resolution. The OS checks launchability at spawn time.
    pub fn interpreter(path: impl AsRef<Path>) -> io::Result<Self> {
        Ok(Self {
            executable: path::absolute(path)?,
        })
    }

    /// Select the interpreter inside an existing standard venv without activating
    /// it. Do not canonicalize the executable: venv recognition can depend on
    /// launching through its symlink rather than the underlying base interpreter.
    pub fn venv(root: impl AsRef<Path>) -> io::Result<Self> {
        Self::interpreter(path::absolute(root)?.join(VENV_PYTHON))
    }

    /// The local launch path, not a durable artifact reference or digest input.
    pub fn executable(&self) -> &Path {
        &self.executable
    }

    /// Build a command without spawning it. `-E` keeps ambient `PYTHON*` settings
    /// from configuring the interpreter (notably `PYTHONHOME` and `PYTHONPATH`).
    /// The caller owns dispatch, working directory, environment provisioning,
    /// stdio, process supervision and error handling.
    pub fn command(&self) -> Command {
        let mut command = Command::new(self.executable());
        command.arg("-E");
        command
    }

    /// Build a separate diagnostic process using the same interpreter selection.
    /// The probe prints a JSON object on stdout: implementation, Python version,
    /// implementation version tuple, platform, machine and whether a venv was
    /// observed. It does not collect paths, variables, package lists or host IDs.
    /// Treat the preview as self-reported metadata, not evidence about a later
    /// task process. The caller owns output bounds, deadlines and decoding.
    pub fn provenance_command(&self) -> Command {
        let mut command = self.command();
        command.args(["-c", PROBE]);
        command
    }
}
