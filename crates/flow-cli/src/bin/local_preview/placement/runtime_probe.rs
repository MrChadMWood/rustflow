//! Measure each online slot's selected interpreter before its registration.
//!
//! The trusted runner is the launcher for its local cohort: it runs the exact
//! interpreter a slot's worker will launch task code with, in isolated mode
//! with a cleared environment, and retains only the bounded report. The report
//! describes that interpreter and its installed RustFlow SDK; it is not
//! attestation, and a later in-place change to the environment is not detected.
//!
//! The same bounded report pins each custom codec package of the exact graph
//! in that interpreter without importing it. A slot whose environment holds a
//! different (or no) codec package does not provide the graph's derived
//! `project:` fact, so it is explained and excluded before dispatch instead of
//! failing the pinned load after a claim.

use super::super::{Error, Result};
use flow_core::worker_policy::RuntimeObservation;
use flow_model::native_task::valid_digest;
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    io::Read,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

const PROBE: &str = "\
import json, sys
from flow_sdk.local import _placed_codec_origins, environment
r = environment()
origins = []
for module in sys.argv[1:]:
    try:
        [[_, origin]] = _placed_codec_origins([module])
    except Exception:
        origin = None
    origins.append([module, origin])
print(json.dumps({'runtime': {'implementation': r['python']['implementation'], \
'python': r['python']['version'], 'system': r['platform']['system'], \
'machine': r['platform']['machine'], 'sdk': r['distribution']['version']}, \
'codec_origins': origins}))
";
const MAX_REPORT_BYTES: u64 = 4096;
/// Report allowance per pinned codec module (name, digest and framing).
const MAX_MODULE_REPORT_BYTES: u64 = 512;
const DEADLINE: Duration = Duration::from_secs(30);

/// Selected interpreters and their measured runtimes, keyed by online slot.
#[derive(Default)]
pub(in crate::runner) struct Probed {
    pub(in crate::runner) pythons: std::collections::BTreeMap<String, PathBuf>,
    pub(in crate::runner) observed: std::collections::BTreeMap<String, RuntimeObservation>,
    /// Per measured slot: each graph custom codec module's origin in that
    /// slot's interpreter, or `None` when it cannot be pinned there.
    pub(in crate::runner) codec_origins: BTreeMap<String, BTreeMap<String, Option<String>>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Report {
    runtime: RuntimeObservation,
    codec_origins: Vec<(String, Option<String>)>,
}

/// One slot's bounded self-report.
pub(super) struct Observation {
    pub(super) runtime: RuntimeObservation,
    pub(super) codec_origins: BTreeMap<String, Option<String>>,
}

/// Run one interpreter's bounded self-report. Any failure is a refusal for
/// that slot: a worker that cannot import the SDK cannot execute tasks.
pub(super) fn observe(python: &Path, slot: &str, modules: &[&str]) -> Result<Observation> {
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
        .args(modules)
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| refused())?;
    let stdout = child.stdout.take().ok_or_else(refused)?;
    let limit = MAX_REPORT_BYTES + MAX_MODULE_REPORT_BYTES * modules.len() as u64;
    let reader = thread::spawn(move || {
        let mut bytes = Vec::new();
        stdout
            .take(limit + 1)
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
    if !status.is_some_and(|status| status.success()) || bytes.len() as u64 > limit {
        return Err(refused());
    }
    let text = std::str::from_utf8(&bytes)
        .ok()
        .filter(|text| text.starts_with('{'))
        .ok_or_else(refused)?;
    let report: Report = serde_json::from_str(text.strip_suffix('\n').ok_or_else(refused)?)
        .map_err(|_| refused())?;
    report.runtime.encode().map_err(|_| refused())?;
    // The report must answer exactly the requested modules, in order, with a
    // well-formed digest or an explicit absence.
    if !report
        .codec_origins
        .iter()
        .map(|(module, _)| module.as_str())
        .eq(modules.iter().copied())
        || report.codec_origins.iter().any(|(_, origin)| {
            origin
                .as_deref()
                .is_some_and(|digest| !valid_digest(digest))
        })
    {
        return Err(refused());
    }
    Ok(Observation {
        runtime: report.runtime,
        codec_origins: report.codec_origins.into_iter().collect(),
    })
}
