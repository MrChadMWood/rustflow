//! `RUSTFLOW_AUTOMATION_STOP=DIR`, a test hook: it holds an automation pass
//! at a named point so a test can SIGKILL the process exactly there (a lost
//! commit or acknowledgement, a dispatcher that dies after creating its run),
//! or release two processes at once (two evaluators of one tick). Unset, or
//! with no request file for the point, a pass never waits.
//!
//! A point is requested by the file `DIR/POINT`; its content, when not
//! empty, names the one automation it applies to. The process holding there
//! writes `DIR/POINT.PID.stopped` (its automation name) and waits until
//! `DIR/POINT.go` exists. The points, in pass order:
//!
//! - `evaluation-read`: the due candidates are read, nothing written;
//! - `evaluation-commit`: the evaluation is written, not committed;
//! - `evaluation-committed`: the evaluation committed, nothing dispatched;
//! - `dispatch-read`: the pending requests are read, nothing submitted;
//! - `dispatch-run`: before the request's run is submitted;
//! - `dispatch-submitted`: the run is committed, the request not marked;
//! - `dispatch-mark`: the mark is written, not committed.

use std::path::PathBuf;
use std::sync::OnceLock;
use std::time::Duration;

/// The environment variable naming the stop directory.
pub const STOP_ENV: &str = "RUSTFLOW_AUTOMATION_STOP";

pub(crate) const EVALUATION_READ: &str = "evaluation-read";
pub(crate) const EVALUATION_COMMIT: &str = "evaluation-commit";
pub(crate) const EVALUATION_COMMITTED: &str = "evaluation-committed";
pub(crate) const DISPATCH_READ: &str = "dispatch-read";
pub(crate) const DISPATCH_RUN: &str = "dispatch-run";
pub(crate) const DISPATCH_SUBMITTED: &str = "dispatch-submitted";
pub(crate) const DISPATCH_MARK: &str = "dispatch-mark";

fn directory() -> Option<&'static PathBuf> {
    static DIR: OnceLock<Option<PathBuf>> = OnceLock::new();
    DIR.get_or_init(|| {
        std::env::var_os(STOP_ENV)
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
    })
    .as_ref()
}

/// Hold at `point` for `automation` while the stop directory requests it.
pub(crate) fn at(point: &str, automation: &str) {
    let Some(dir) = directory() else {
        return;
    };
    let Ok(wanted) = std::fs::read_to_string(dir.join(point)) else {
        return;
    };
    let wanted = wanted.trim();
    if !wanted.is_empty() && wanted != automation {
        return;
    }
    let pid = std::process::id();
    let marker = dir.join(format!("{point}.{pid}.stopped"));
    let partial = dir.join(format!(".{point}.{pid}.stopped"));
    if std::fs::write(&partial, format!("{automation}\n")).is_ok() {
        let _ = std::fs::rename(&partial, &marker);
    }
    let release = dir.join(format!("{point}.go"));
    while !release.exists() {
        std::thread::sleep(Duration::from_millis(20));
    }
}
