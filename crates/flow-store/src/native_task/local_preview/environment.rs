//! Bounded, source-free diagnostics for the original ordinary preview launch.

use super::{super::preview_recovery::read_unconfigured_graph, *};
use serde::{Deserialize, Serialize};

const MAX_TOKEN_BYTES: usize = 128;
const MAX_REPORT_BYTES: i64 = 1024; // Match native_task.sql.
const MAX_INPUT_BYTES: usize = 4096; // Allow JSON formatting and escaped ASCII.
const DISTRIBUTION: &str = "rustflow-local-preview";

/// The submitter's v1 launch diagnostics. This is neither verified runtime
/// identity nor per-worker or per-attempt provenance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct PreviewEnvironment(Report);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Report {
    version: u8,
    python: Python,
    platform: Platform,
    distribution: Distribution,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Python {
    implementation: String,
    version: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Platform {
    system: String,
    machine: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Distribution {
    name: String,
    version: String,
}

impl PreviewEnvironment {
    /// Parse only the v1 object, rejecting extra, repeated or missing fields
    /// and values outside the bounded ASCII token grammars.
    pub fn parse(json: &str) -> Result<Self> {
        require(json.len() <= MAX_INPUT_BYTES)?;
        // Serde structs also accept positional arrays. Check the JSON shape,
        // then deserialize the original bytes so duplicate fields still fail.
        let shape: Value = serde_json::from_str(json).map_err(|_| Rejection::Invalid)?;
        require(
            shape.is_object()
                && ["python", "platform", "distribution"]
                    .into_iter()
                    .all(|key| shape[key].is_object()),
        )?;
        let report: Report = serde_json::from_str(json).map_err(|_| Rejection::Invalid)?;
        require(
            report.version == 1
                && token(&report.python.implementation)
                && python_version(&report.python.version)
                && token(&report.platform.system)
                && token(&report.platform.machine)
                && report.distribution.name == DISTRIBUTION
                && distribution_version(&report.distribution.version),
        )?;
        Ok(Self(report))
    }

    pub(in crate::native_task) fn insert(
        &self,
        tx: &Connection,
        revision: &str,
        task_count: usize,
    ) -> Result<()> {
        let task_count = u32::try_from(task_count).map_err(|_| CommandError::Format)?;
        if tx.execute(
            "INSERT INTO preview_environment VALUES (1, ?1, ?2, ?3)",
            params![revision, task_count, self.encode()?],
        )? != 1
        {
            return Err(CommandError::Format);
        }
        Ok(())
    }

    fn encode(&self) -> Result<String> {
        serde_json::to_string(self).map_err(|_| CommandError::Format)
    }
}

impl SqliteTaskStore {
    /// Read the original launch diagnostics from one passive snapshot, even
    /// when inactive. `None` means no retained report; a malformed or
    /// out-of-route retained report is an error, not a miss.
    pub fn local_preview_environment(&self) -> Result<Option<PreviewEnvironment>> {
        let tx = self.conn.unchecked_transaction()?;
        let namespace: Option<String> = tx
            .query_row(
                "SELECT namespace FROM deployment WHERE singleton = 1 AND namespace = ?1 AND incarnation = ?2",
                params![self.deployment.namespace, self.deployment.incarnation],
                |row| row.get(0),
            )
            .optional()?;
        let report = read(&tx, &namespace.ok_or(Rejection::Conflict)?)?;
        tx.commit()?;
        Ok(report)
    }
}

/// Load bounded data before decoding and validate attribution, independent of
/// liveness. The same check runs before publishing or activating a restore.
pub(in crate::native_task) fn read(
    conn: &Connection,
    namespace: &str,
) -> Result<Option<PreviewEnvironment>> {
    read_with_graph(conn, namespace, None)
}

/// Compare an environment pin to the checkpoint projection already verified
/// in this snapshot. Other callers still verify the unconfigured graph here.
pub(in crate::native_task) fn read_with_graph(
    conn: &Connection,
    namespace: &str,
    verified_graph: Option<(&str, usize)>,
) -> Result<Option<PreviewEnvironment>> {
    let mut stmt = conn.prepare(
        "SELECT singleton, CASE WHEN length(CAST(graph_revision AS BLOB)) = 71 THEN graph_revision END,
                task_count, CASE WHEN length(CAST(report AS BLOB)) BETWEEN 1 AND ?1 THEN report END
         FROM main.preview_environment LIMIT 2",
    )?;
    let mut rows = stmt.query([MAX_REPORT_BYTES])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let singleton = row.get::<_, i64>(0)?;
    let revision = row.get_ref(1)?.as_str().map_err(|_| CommandError::Format)?;
    let task_count = row.get::<_, u32>(2).map_err(|_| CommandError::Format)?;
    let json = row.get_ref(3)?.as_str().map_err(|_| CommandError::Format)?;
    let report = PreviewEnvironment::parse(json).map_err(|_| CommandError::Format)?;
    if singleton != 1
        || namespace != NAMESPACE
        || report.encode()? != json
        || !(1..=MAX_PLAN_TASKS).contains(&task_count)
        || !valid_digest(revision)
    {
        return Err(CommandError::Format);
    }
    if conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM preview_rerun_link)
             OR EXISTS (SELECT 1 FROM deployment WHERE preview_rerun_digest IS NOT NULL)
             OR EXISTS (SELECT 1 FROM preview_placement)
             OR EXISTS (SELECT 1 FROM placement_policy)
             OR EXISTS (SELECT 1 FROM preview_materialization_dag)",
        [],
        |row| row.get::<_, bool>(0),
    )? {
        return Err(CommandError::Format);
    }
    let matches_graph = if let Some((graph_revision, count)) = verified_graph {
        graph_revision == revision && count == task_count as usize
    } else {
        let (graph_revision, tasks) = read_unconfigured_graph(conn)?;
        graph_revision.as_deref() == Some(revision) && tasks.len() == task_count as usize
    };
    if !matches_graph || rows.next()?.is_some() {
        return Err(CommandError::Format);
    }
    Ok(Some(report))
}

fn token(s: &str) -> bool {
    s.len() <= MAX_TOKEN_BYTES
        && s.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
        && s.as_bytes().last().is_some_and(u8::is_ascii_alphanumeric)
        && !s.contains("..")
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

fn python_version(s: &str) -> bool {
    // platform.python_version() can report interpreter prereleases and '+'
    // on development builds. Treat it as a token, not an admission version.
    s.len() <= MAX_TOKEN_BYTES
        && s.as_bytes().first().is_some_and(u8::is_ascii_digit)
        && !s.contains("..")
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'+'))
}

fn distribution_version(s: &str) -> bool {
    // Match flow_sdk.local's normalized PEP 440 metadata filter (or unknown).
    if s == "unknown" {
        return true;
    }
    if s.len() > MAX_TOKEN_BYTES {
        return false;
    }
    let (public, local) = s.split_once('+').map_or((s, None), |(a, b)| (a, Some(b)));
    if local.is_some_and(|s| {
        !s.split('.').all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|b| b.is_ascii_digit() || b.is_ascii_lowercase())
        })
    }) {
        return false;
    }
    let release = if let Some((epoch, release)) = public.split_once('!') {
        if epoch.is_empty() || !digits_end(epoch).is_empty() {
            return false;
        }
        release
    } else {
        public
    };
    let Some(mut suffix) = take_digits(release) else {
        return false;
    };
    while let Some(tail) = suffix.strip_prefix('.').and_then(take_digits) {
        suffix = tail;
    }
    if let Some(tail) = ["a", "b", "rc"].iter().find_map(|p| suffix.strip_prefix(p)) {
        let Some(rest) = take_digits(tail) else {
            return false;
        };
        suffix = rest;
    }
    for prefix in [".post", ".dev"] {
        if let Some(tail) = suffix.strip_prefix(prefix) {
            let Some(rest) = take_digits(tail) else {
                return false;
            };
            suffix = rest;
        }
    }
    suffix.is_empty()
}

fn digits_end(s: &str) -> &str {
    s.trim_start_matches(|c: char| c.is_ascii_digit())
}

fn take_digits(s: &str) -> Option<&str> {
    let rest = digits_end(s);
    (rest.len() < s.len()).then_some(rest)
}

#[cfg(test)]
mod tests;
