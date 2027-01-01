//! Opt-in phase trace of the worker loop, for performance measurement only.
//!
//! When the environment names a file in `RUSTFLOW_ATTEMPT_TRACE` when the
//! process first traces, each traced phase appends one JSON line to it:
//! `{"p": phase, "th": thread, "t": start, "d": wall, "c": cpu, "a": attempt}`
//! with `t` on the system's monotonic clock and `d`/`c` in nanoseconds (`c`
//! is the calling thread's CPU time; `a` is absent for a phase of no one
//! attempt). The Python child (`rflow._local_worker`) appends its own lines
//! to the same file on the same clock. Without the variable nothing is
//! measured or written, and with it nothing else changes: a line that cannot
//! be written is dropped. `tools/attempt_overhead.py` reads the file.

use rustix::time::{ClockId, clock_gettime};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::sync::OnceLock;

/// The environment variable that names the trace file.
pub const TRACE_ENV: &str = "RUSTFLOW_ATTEMPT_TRACE";

fn sink() -> Option<&'static File> {
    static SINK: OnceLock<Option<File>> = OnceLock::new();
    SINK.get_or_init(|| {
        let path = std::env::var_os(TRACE_ENV)?;
        OpenOptions::new().append(true).create(true).open(path).ok()
    })
    .as_ref()
}

fn nanos(clock: ClockId) -> u64 {
    let now = clock_gettime(clock);
    u64::try_from(now.tv_sec).unwrap_or(0) * 1_000_000_000 + u64::try_from(now.tv_nsec).unwrap_or(0)
}

/// The start of one traced phase; `None` when tracing is off.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Span {
    wall: u64,
    cpu: u64,
}

/// Start a phase.
pub(crate) fn start() -> Option<Span> {
    sink()?;
    Some(Span {
        wall: nanos(ClockId::Monotonic),
        cpu: nanos(ClockId::ThreadCPUTime),
    })
}

/// End the phase `phase` started at `span`, of `attempt` if it is one
/// attempt's.
pub(crate) fn end(span: Option<Span>, phase: &str, attempt: Option<&str>) {
    end_with(span, phase, attempt, serde_json::Map::new());
}

/// [`end`], with more fields on the line (the child's phase names its run,
/// task and fence epoch, which the child's own lines carry).
pub(crate) fn end_with(
    span: Option<Span>,
    phase: &str,
    attempt: Option<&str>,
    fields: serde_json::Map<String, serde_json::Value>,
) {
    let (Some(span), Some(mut file)) = (span, sink()) else {
        return;
    };
    let (wall, cpu) = (nanos(ClockId::Monotonic), nanos(ClockId::ThreadCPUTime));
    let thread = std::thread::current();
    let mut line = serde_json::json!({
        "p": phase,
        "th": thread.name().unwrap_or("main"),
        "t": span.wall,
        "d": wall.saturating_sub(span.wall),
        "c": cpu.saturating_sub(span.cpu),
    });
    for (key, value) in fields {
        line[key] = value;
    }
    if let Some(attempt) = attempt {
        line["a"] = serde_json::Value::String(attempt.to_owned());
    }
    let mut bytes = line.to_string().into_bytes();
    bytes.push(b'\n');
    // One write of an appending file: lines of the worker's threads and its
    // children do not interleave.
    let _ = file.write_all(&bytes);
}

#[cfg(test)]
mod tests {
    #[test]
    fn an_untraced_process_measures_nothing() {
        // The test process does not set the variable.
        if std::env::var_os(super::TRACE_ENV).is_none() {
            assert!(super::start().is_none());
        }
    }
}
