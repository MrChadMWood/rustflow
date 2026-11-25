//! Optional, independently versioned diagnostics. Never native result authority.
use super::*;
use std::io::{Read, Write};

const RESERVATION: usize = 512;
const OVERHEAD: usize = 2048;
const DIRECTORY: &str = "task-logs-v1";
#[path = "task_logs_segments.rs"]
mod segments;
pub use segments::ControllerAttestedCompletedTaskLogs;

/// Trusted native controller testimony that literal-secret policy was applied.
/// Parsing checks a closed format, NOT the truth of redaction or task execution.
/// Workers and imported JSON must not be granted this controller API.
pub struct ControllerAttestedTaskLogs {
    bytes: Vec<u8>,
}

impl ControllerAttestedTaskLogs {
    pub fn attest(bytes: Vec<u8>, profile: &OperationalProfile) -> Result<Self, Error> {
        let cap = report_capacity(profile)?;
        if bytes.len() > cap {
            return Err(Error("RESOURCE_LIMIT"));
        }
        validate_report(&bytes, profile)?;
        Ok(Self { bytes })
    }
}

fn report_capacity(p: &OperationalProfile) -> Result<usize, Error> {
    p.limit("log_spool_bytes")?
        .min(p.limit("log_memory_bytes")?)
        .min(p.query_bytes)
        .checked_sub(OVERHEAD)
        .ok_or(Error("RESOURCE_LIMIT"))
}

fn validate_report(bytes: &[u8], p: &OperationalProfile) -> Result<Vec<Value>, Error> {
    validate_report_inner(bytes, p).map_err(|_| Error("CORRUPT_TASK_LOGS"))
}

fn validate_report_inner(bytes: &[u8], p: &OperationalProfile) -> Result<Vec<Value>, Error> {
    validate_coverage(bytes, p, "THIS_INVOCATION")
}

fn validate_coverage(
    bytes: &[u8],
    p: &OperationalProfile,
    coverage: &str,
) -> Result<Vec<Value>, Error> {
    let mut entries = Vec::new();
    let mut retained_bytes = 0usize;
    if !bytes.ends_with(b"\n") {
        return Err(Error("CORRUPT_TASK_LOGS"));
    }
    for line in bytes[..bytes.len() - 1].split(|b| *b == b'\n') {
        let value = json::parse(line, p.limits)?;
        let fields = value.as_object().ok_or(Error("CORRUPT_TASK_LOGS"))?;
        match value["kind"].as_str() {
            Some("TASK_LOG") => {
                exact_fields(
                    fields,
                    &[
                        "kind",
                        "coverage",
                        "command_id",
                        "log_policy",
                        "log_hex",
                        "raw_log_bytes",
                        "redacted_log_bytes",
                        "discarded_log_bytes",
                        "fallback_reason",
                    ],
                )?;
                if !identity::is_event_id("command", value["command_id"].as_str().unwrap_or(""))
                    || !matches!(
                        value["log_policy"].as_str(),
                        Some(
                            "RAW_BOUNDED_NO_CREDENTIAL_PATTERNS"
                                | "SECRET_TASK_LOGS_LITERAL_REDACTED"
                                | "SECRET_TASK_LOGS_DROPPED"
                        )
                    )
                {
                    return Err(Error("CORRUPT_TASK_LOGS"));
                }
                let hex = value["log_hex"]
                    .as_str()
                    .ok_or(Error("CORRUPT_TASK_LOGS"))?;
                if hex.len() % 2 != 0
                    || !hex
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                    || (value["log_policy"] == "SECRET_TASK_LOGS_DROPPED" && !hex.is_empty())
                {
                    return Err(Error("CORRUPT_TASK_LOGS"));
                }
                for name in ["raw_log_bytes", "redacted_log_bytes", "discarded_log_bytes"] {
                    if !value[name].is_null() && value[name].as_u64().is_none() {
                        return Err(Error("CORRUPT_TASK_LOGS"));
                    }
                }
                if !value["fallback_reason"].is_null()
                    && value["fallback_reason"] != "REDACTION_STATE_CAPACITY"
                {
                    return Err(Error("CORRUPT_TASK_LOGS"));
                }
            }
            Some("TASK_LOG_SUMMARY") => {
                exact_fields(
                    fields,
                    &[
                        "kind",
                        "coverage",
                        "reason",
                        "observed_tasks",
                        "dropped_entries",
                        "dropped_log_bytes",
                        "truncated",
                        "retained_report_bytes",
                        "report_byte_limit",
                    ],
                )?;
                if !value["reason"].is_null() || value["truncated"].as_bool().is_none() {
                    return Err(Error("CORRUPT_TASK_LOGS"));
                }
                for name in [
                    "observed_tasks",
                    "dropped_entries",
                    "dropped_log_bytes",
                    "retained_report_bytes",
                    "report_byte_limit",
                ] {
                    if value[name].as_u64().is_none() {
                        return Err(Error("CORRUPT_TASK_LOGS"));
                    }
                }
                if value["observed_tasks"].as_u64() == Some(0) {
                    return Err(Error("CORRUPT_TASK_LOGS"));
                }
                let dropped = value["dropped_entries"]
                    .as_u64()
                    .ok_or(Error("CORRUPT_TASK_LOGS"))?;
                if (entries.len() as u64).checked_add(dropped) != value["observed_tasks"].as_u64()
                    || value["truncated"] != (dropped != 0)
                    || value["retained_report_bytes"].as_u64() != Some(retained_bytes as u64)
                    || value["report_byte_limit"].as_u64().is_none_or(|n| {
                        n < retained_bytes as u64
                            || n > report_capacity(p).unwrap_or(0).saturating_sub(512) as u64
                    })
                {
                    return Err(Error("CORRUPT_TASK_LOGS"));
                }
            }
            _ => return Err(Error("CORRUPT_TASK_LOGS")),
        }
        if value["coverage"] != coverage
            || entries
                .last()
                .is_some_and(|v: &Value| v["kind"] == "TASK_LOG_SUMMARY")
        {
            return Err(Error("CORRUPT_TASK_LOGS"));
        }
        entries.push(value);
        retained_bytes = retained_bytes
            .checked_add(line.len() + 1)
            .ok_or(Error("RESOURCE_LIMIT"))?;
    }
    if entries
        .last()
        .is_none_or(|v| v["kind"] != "TASK_LOG_SUMMARY")
    {
        return Err(Error("CORRUPT_TASK_LOGS"));
    }
    Ok(entries)
}

#[derive(Clone, PartialEq, Eq)]
struct Receipt {
    version: u8,
    name: String,
    identity: (u64, u64, u64, i64, i64, i64, i64),
}
pub(super) struct Inventory {
    files: Vec<Receipt>,
    reserved: usize,
}

fn receipt(dir: &Root, name: String) -> Result<Receipt, Error> {
    versioned_receipt(dir, name, 1)
}

fn versioned_receipt(dir: &Root, name: String, version: u8) -> Result<Receipt, Error> {
    use std::os::unix::fs::MetadataExt;
    let f = dir
        .open_file(&name, false, false)?
        .ok_or(Error("CORRUPT_TASK_LOGS"))?;
    let m = f.metadata().map_err(|_| Error("STORAGE_IO"))?;
    Ok(Receipt {
        version,
        name,
        identity: (
            m.dev(),
            m.ino(),
            m.len(),
            m.mtime(),
            m.mtime_nsec(),
            m.ctime(),
            m.ctime_nsec(),
        ),
    })
}

pub(super) fn inventory(root: &Root, p: &OperationalProfile) -> Result<Inventory, Error> {
    let mut result = Inventory {
        files: Vec::new(),
        reserved: 0,
    };
    let cap = p.limit("log_spool_bytes")?;
    for version in [1, 2] {
        let Some(dir) = root.diagnostic_directory_version(version, false)? else {
            continue;
        };
        for entry in std::fs::read_dir(dir.path("")).map_err(|_| Error("STORAGE_IO"))? {
            // Finite metadata work, including empty/forged files, before next stat.
            if result.files.len() >= cap / RESERVATION {
                return Err(Error("RESOURCE_LIMIT"));
            }
            let name = entry
                .map_err(|_| Error("STORAGE_IO"))?
                .file_name()
                .into_string()
                .map_err(|_| Error("CORRUPT_TASK_LOGS"))?;
            let id = name
                .strip_suffix(".report")
                .ok_or(Error("UNSUPPORTED_TASK_LOG_LAYOUT"))?;
            let valid = if version == 1 {
                identity::is_event_id("command", id)
            } else {
                id.split_once('.').is_some_and(|(source, task)| {
                    identity::is_event_id("command", source)
                        && identity::is_event_id("command", task)
                })
            };
            if !valid {
                return Err(Error("UNSUPPORTED_TASK_LOG_LAYOUT"));
            }
            let item = versioned_receipt(&dir, name, version)?;
            let size = usize::try_from(item.identity.2)
                .map_err(|_| Error("RESOURCE_LIMIT"))?
                .max(RESERVATION);
            result.reserved = result
                .reserved
                .checked_add(size)
                .filter(|n| *n <= cap)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            result.files.push(item);
        }
    }
    Ok(result)
}

impl Store<'_> {
    /// Optional snapshot at invocation end, while this Store still owns its fence.
    /// No replacement, GC, native fact, result or execution permission is created.
    pub fn retain_task_logs(
        &mut self,
        id: &str,
        report: ControllerAttestedTaskLogs,
    ) -> Result<&'static str, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.retain_task_logs_inner(id, report);
        operation.finish(&self.connection, result)
    }

    fn retain_task_logs_inner(
        &mut self,
        id: &str,
        report: ControllerAttestedTaskLogs,
    ) -> Result<&'static str, Error> {
        if !identity::is_event_id("command", id) {
            return Err(Error("INVALID_INTENT"));
        }
        self._owner.verify(&self.root)?;
        self._guard.verify(&self.root)?;
        if stamp(&self.connection)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        if report.bytes.len() > report_capacity(self.profile)? {
            return Err(Error("RESOURCE_LIMIT"));
        }
        validate_report(&report.bytes, self.profile)?;
        let start = source_commands::initial(&self.connection, self.profile, id)?
            .ok_or(Error("SOURCE_COMMAND_NOT_FOUND"))?;
        if start["incarnation"] != self.stamp.incarnation {
            return Err(Error("CORRUPT_STORE"));
        }
        let state = state(&self.connection)?;
        let cut = state["last_sequence"]
            .as_str()
            .and_then(|n| n.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        let header = object!({"format":"rustflow-task-logs/1","authority":"OPTIONAL_CONTROLLER_DIAGNOSTIC","source_command_id":id,"workspace_id":state["workspace_id"],"incarnation":self.stamp.incarnation,"native_cut":cut,"source_birth":start["committed_sequence"],"payload_digest":identity::blob_digest(&report.bytes)});
        let header = serde_json::to_vec(&header).map_err(|_| Error("CORRUPT_TASK_LOGS"))?;
        let size = header
            .len()
            .checked_add(1)
            .and_then(|n| n.checked_add(report.bytes.len()))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let inventory = inventory(&self.root, self.profile)?;
        let name = format!("{id}.report");
        if inventory
            .files
            .iter()
            .any(|r| r.version == 1 && r.name == name)
        {
            return Ok("TASK_LOGS_EXISTING_REPORT_PRESERVED");
        }
        if inventory
            .reserved
            .checked_add(size.max(RESERVATION))
            .is_none_or(|n| n > self.profile.limit("log_spool_bytes").unwrap_or(0))
        {
            return Ok("TASK_LOGS_SPOOL_FULL");
        }
        let dir = self
            .root
            .diagnostic_directory(true)?
            .ok_or(Error("STORAGE_IO"))?;
        // Exclusive final file + complete payload digest. A crash/torn write is
        // explicitly corrupt, never a complete report. Existing objects untouched.
        publish(&dir, &name, &header, &report.bytes)?;
        Ok("TASK_LOGS_RETAINED")
    }
}

impl Snapshot<'_> {
    /// Exact immutable diagnostic files after their existing native read proof.
    /// The caller holds one read operation and the source content guard.
    pub(super) fn backup_diagnostics(&self) -> Result<Vec<backup::Payload>, Error> {
        let inventory = self.task_logs.as_ref().map_err(|e| *e)?;
        let mut result = Vec::new();
        for item in &inventory.files {
            read_operation::step(&self.connection, 1)?;
            let subject = item
                .name
                .strip_suffix(".report")
                .ok_or(Error("CORRUPT_TASK_LOGS"))?;
            let source = if item.version == 2 {
                subject.split_once('.').ok_or(Error("CORRUPT_TASK_LOGS"))?.0
            } else {
                subject
            };
            self.task_logs_version(source, item.version == 2)?;
            let directory = self
                ._root
                .diagnostic_directory_version(item.version, false)?
                .ok_or(Error("CORRUPT_TASK_LOGS"))?;
            if &versioned_receipt(&directory, item.name.clone(), item.version)? != item {
                return Err(Error("TASK_LOGS_CHANGED_SINCE_SNAPSHOT"));
            }
            let bytes = directory
                .read(&item.name, self.profile.limit("log_spool_bytes")?)?
                .ok_or(Error("CORRUPT_TASK_LOGS"))?;
            read_operation::step(&self.connection, bytes.len())?;
            if bytes.len() as u64 != item.identity.2
                || &versioned_receipt(&directory, item.name.clone(), item.version)? != item
            {
                return Err(Error("TASK_LOGS_CHANGED_SINCE_SNAPSHOT"));
            }
            result.push(backup::Payload {
                subject: subject.into(),
                role: "diagnostic".into(),
                locator: format!("task-logs-v{}/{}", item.version, item.name),
                digest: identity::blob_digest(&bytes),
                byte_count: bytes.len() as u64,
                availability: "AVAILABLE".into(),
            });
        }
        Ok(result)
    }

    /// Passive bounded data only. No source, interpreter, credentials or writer.
    pub fn task_logs(&self, id: &str) -> Result<Value, Error> {
        let operation = self.read_operation()?;
        let result = self.task_logs_inner(id);
        operation.finish(&self.connection, result)
    }

    fn task_logs_inner(&self, id: &str) -> Result<Value, Error> {
        self.task_logs_version(id, true)
    }

    fn task_logs_version(&self, id: &str, include_segments: bool) -> Result<Value, Error> {
        if !identity::is_event_id("command", id) {
            return Err(Error("INVALID_INTENT"));
        }
        self.summary_fields()?;
        let start = source_commands::initial(&self.connection, self.profile, id)?
            .ok_or(Error("SOURCE_COMMAND_NOT_FOUND"))?;
        let birth = start["committed_sequence"]
            .as_str()
            .and_then(|n| n.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        if birth > self.cut {
            return Err(Error("SOURCE_COMMAND_NOT_FOUND"));
        }
        let inventory = self.task_logs.as_ref().map_err(|e| *e)?;
        if include_segments && inventory.files.iter().any(|r| segments::belongs(r, id)) {
            return segments::read(self, id, &start, inventory);
        }
        let name = format!("{id}.report");
        let Some(expected) = inventory
            .files
            .iter()
            .find(|r| r.version == 1 && r.name == name)
        else {
            return Ok(object!({"status":"TASK_LOGS_NOT_RETAINED","source_command_id":id}));
        };
        let dir = self
            ._root
            .diagnostic_directory(false)?
            .ok_or(Error("CORRUPT_TASK_LOGS"))?;
        if &receipt(&dir, name.clone())? != expected {
            return Err(Error("TASK_LOGS_CHANGED_SINCE_SNAPSHOT"));
        }
        let cap = self
            .profile
            .limit("log_spool_bytes")?
            .min(self.profile.query_bytes);
        let mut file = dir
            .open_file(&name, false, false)?
            .ok_or(Error("CORRUPT_TASK_LOGS"))?;
        let len = usize::try_from(expected.identity.2).map_err(|_| Error("RESOURCE_LIMIT"))?;
        if len > cap {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut bytes = vec![0; len];
        file.read_exact(&mut bytes)
            .map_err(|_| Error("CORRUPT_TASK_LOGS"))?;
        let mut extra = [0];
        if file.read(&mut extra).map_err(|_| Error("STORAGE_IO"))? != 0
            || &receipt(&dir, name)? != expected
        {
            return Err(Error("TASK_LOGS_CHANGED_SINCE_SNAPSHOT"));
        }
        let split = bytes
            .iter()
            .position(|b| *b == b'\n')
            .ok_or(Error("CORRUPT_TASK_LOGS"))?;
        let header = json::parse(&bytes[..split], self.profile.limits)
            .map_err(|_| Error("CORRUPT_TASK_LOGS"))?;
        exact_fields(
            header.as_object().ok_or(Error("CORRUPT_TASK_LOGS"))?,
            &[
                "format",
                "authority",
                "source_command_id",
                "workspace_id",
                "incarnation",
                "native_cut",
                "source_birth",
                "payload_digest",
            ],
        )
        .map_err(|_| Error("CORRUPT_TASK_LOGS"))?;
        if header["format"] != "rustflow-task-logs/1"
            || header["authority"] != "OPTIONAL_CONTROLLER_DIAGNOSTIC"
            || header["source_command_id"] != id
            || header["workspace_id"] != self.header["workspace_id"]
            || header["incarnation"] != self.header["incarnation"]
            || header["source_birth"] != start["committed_sequence"]
            || header["native_cut"]
                .as_i64()
                .is_none_or(|n| n < birth || n > self.cut)
            || header["payload_digest"] != identity::blob_digest(&bytes[split + 1..])
        {
            return Err(Error("CORRUPT_TASK_LOGS"));
        }
        let entries = validate_report(&bytes[split + 1..], self.profile)?;
        let result = object!({"status":"TASK_LOGS_RETAINED","association":header,"entries":entries,"directory":DIRECTORY});
        read_operation::response(self.profile, &result)?;
        Ok(result)
    }
}

fn write_report(mut out: impl Write, header: &[u8], payload: &[u8]) -> Result<(), Error> {
    out.write_all(header)
        .and_then(|_| out.write_all(b"\n"))
        .and_then(|_| out.write_all(payload))
        .map_err(|_| Error("TASK_LOGS_WRITE_FAILED"))
}

fn publish(dir: &Root, name: &str, header: &[u8], payload: &[u8]) -> Result<(), Error> {
    let fd = rustix::fs::openat(
        &dir.file,
        name,
        rustix::fs::OFlags::WRONLY
            | rustix::fs::OFlags::CREATE
            | rustix::fs::OFlags::EXCL
            | rustix::fs::OFlags::NOFOLLOW
            | rustix::fs::OFlags::CLOEXEC,
        rustix::fs::Mode::from_raw_mode(0o600),
    )
    .map_err(|_| Error("TASK_LOGS_WRITE_FAILED"))?;
    let mut file = File::from(fd);
    write_report(&mut file, header, payload)?;
    file.sync_all()
        .map_err(|_| Error("TASK_LOGS_WRITE_FAILED"))?;
    dir.sync()
}

#[cfg(test)]
#[path = "task_logs_tests.rs"]
mod tests;
