//! Measure each online slot's selected interpreter before its registration.
//!
//! The trusted runner is the launcher for its local cohort: it runs the exact
//! interpreter a slot's worker will launch task code with, in isolated mode
//! with a cleared environment, and retains only the bounded report. The report
//! describes that interpreter and its installed RustFlow SDK; it is not
//! attestation, and a later in-place change to the environment is not detected.

use super::super::{Error, Result};
use flow_core::worker_policy::RuntimeObservation;
use std::{
    io::Read,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

const PROBE: &str = "\
import json
from flow_sdk.local import environment
r = environment()
print(json.dumps({'implementation': r['python']['implementation'], \
'python': r['python']['version'], 'system': r['platform']['system'], \
'machine': r['platform']['machine'], 'sdk': r['distribution']['version']}))
";
const MAX_REPORT_BYTES: u64 = 4096;
const DEADLINE: Duration = Duration::from_secs(30);

/// Selected interpreters and their measured runtimes, keyed by online slot.
#[derive(Default)]
pub(in crate::runner) struct Probed {
    pub(in crate::runner) pythons: std::collections::BTreeMap<String, PathBuf>,
    pub(in crate::runner) observed: std::collections::BTreeMap<String, RuntimeObservation>,
}

/// Run one interpreter's bounded self-report. Any failure is a refusal for
/// that slot: a worker that cannot import the SDK cannot execute tasks.
pub(super) fn observe(python: &Path, slot: &str) -> Result<RuntimeObservation> {
    let refused = || {
        Error::PlacementRoutes(format!(
            "slot {slot} interpreter did not report a usable RustFlow runtime"
        ))
    };
    if !python.is_absolute() || !python.is_file() {
        return Err(refused());
    }
    let mut child = Command::new(python)
        .args(["-I", "-c", PROBE])
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| refused())?;
    let stdout = child.stdout.take().ok_or_else(refused)?;
    let reader = thread::spawn(move || {
        let mut bytes = Vec::new();
        stdout
            .take(MAX_REPORT_BYTES + 1)
            .read_to_end(&mut bytes)
            .map(|_| bytes)
    });
    let deadline = Instant::now() + DEADLINE;
    let status = loop {
        if let Some(status) = child.try_wait().map_err(|_| refused())? {
            break Some(status);
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            break None;
        }
        thread::sleep(Duration::from_millis(10));
    };
    let bytes = reader
        .join()
        .map_err(|_| refused())?
        .map_err(|_| refused())?;
    if !status.is_some_and(|status| status.success()) || bytes.len() as u64 > MAX_REPORT_BYTES {
        return Err(refused());
    }
    let text = std::str::from_utf8(&bytes)
        .ok()
        .filter(|text| text.starts_with('{'))
        .ok_or_else(refused)?;
    let observed: RuntimeObservation =
        serde_json::from_str(text.strip_suffix('\n').ok_or_else(refused)?)
            .map_err(|_| refused())?;
    observed.encode().map_err(|_| refused())?;
    Ok(observed)
}
