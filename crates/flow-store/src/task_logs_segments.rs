//! Immutable completed-task diagnostics, independently versioned from v1 reports.
//! No journal, durable index, scheduler fact or execution permission is added.
use super::*;

const COVERAGE: &str = "COMPLETED_TASK_SEGMENT";
const FORMAT: &str = "rustflow-task-logs/2";

/// Trusted controller testimony, not an importer of worker/native authority.
/// A borrowed, closed single-task payload avoids retaining a second log history.
pub struct ControllerAttestedCompletedTaskLogs<'a> {
    bytes: &'a [u8],
    task: String,
}

impl<'a> ControllerAttestedCompletedTaskLogs<'a> {
    pub fn attest(bytes: &'a [u8], p: &OperationalProfile) -> Result<Self, Error> {
        if bytes.len() > report_capacity(p)? {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let entries = validate_segment(bytes, p)?;
        Ok(Self {
            bytes,
            task: entries[0]["command_id"]
                .as_str()
                .ok_or(Error("CORRUPT_TASK_LOGS"))?
                .into(),
        })
    }
}

fn validate_segment(bytes: &[u8], p: &OperationalProfile) -> Result<Vec<Value>, Error> {
    let entries = validate_coverage(bytes, p, COVERAGE).map_err(|_| Error("CORRUPT_TASK_LOGS"))?;
    if entries.len() != 2
        || entries[0]["kind"] != "TASK_LOG"
        || entries[1]["observed_tasks"] != 1
        || entries[1]["dropped_entries"] != 0
        || entries[1]["dropped_log_bytes"] != 0
    {
        return Err(Error("CORRUPT_TASK_LOGS"));
    }
    let entry = &entries[0];
    let raw = entry["raw_log_bytes"].as_u64();
    let redacted = entry["redacted_log_bytes"].as_u64();
    let discarded = entry["discarded_log_bytes"].as_u64();
    let valid = match entry["log_policy"].as_str() {
        Some("RAW_BOUNDED_NO_CREDENTIAL_PATTERNS") => {
            raw.is_none()
                && redacted.is_none()
                && discarded.is_none()
                && entry["fallback_reason"].is_null()
        }
        Some("SECRET_TASK_LOGS_DROPPED") => {
            raw.is_none() && redacted.is_none() && discarded.is_some()
        }
        Some("SECRET_TASK_LOGS_LITERAL_REDACTED") => match (raw, redacted, discarded) {
            (Some(raw), Some(redacted), Some(discarded)) => {
                raw.checked_sub(discarded)
                    == Some((entry["log_hex"].as_str().unwrap_or("").len() / 2) as u64)
                    && redacted <= raw
            }
            _ => false,
        },
        _ => false,
    };
    if !valid {
        return Err(Error("CORRUPT_TASK_LOGS"));
    }
    Ok(entries)
}

pub(super) fn belongs(receipt: &Receipt, source: &str) -> bool {
    receipt.version == 2
        && receipt
            .name
            .strip_prefix(source)
            .is_some_and(|s| s.starts_with('.'))
}

// Cross-check indexed native completion/parent association, without cloning a
// task's potentially large result. This is a consistency check, NOT a replacement
// for native task/result authentication. Optional testimony grants no authority.
fn completion_sequence(c: &Connection, source: &Value, task: &str, cut: i64) -> Result<i64, Error> {
    let workflow = source["children"]["workflow"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let sequence: Option<i64> = c
        .query_row(
            "SELECT t.committed_sequence FROM task_completions t \
         JOIN facts f ON f.sequence=t.committed_sequence \
         JOIN runtime_admissions a ON a.command_id=t.command_id \
         JOIN workflow_tasks w ON w.command_id=t.command_id \
         WHERE t.command_id=?1 AND w.workflow_id=?2 AND f.kind='TASK_COMPLETED' \
         AND f.entity_id=t.command_id AND f.body_digest=t.body_digest \
         AND f.canonical_body=t.body AND a.state='TERMINAL' \
         AND a.terminal_sequence=f.sequence AND f.sequence<=?3 AND f.incarnation=?4",
            params![task, workflow, cut, source["incarnation"].as_str()],
            |r| r.get(0),
        )
        .optional()
        .map_err(db_error)?;
    sequence.ok_or(Error("CORRUPT_TASK_LOGS"))
}

impl Store<'_> {
    /// Synchronous optional publication by the existing fenced owner, after
    /// native completion and before the controller calls its next scheduling step.
    pub fn retain_completed_task_logs(
        &mut self,
        source: &str,
        report: ControllerAttestedCompletedTaskLogs<'_>,
    ) -> Result<&'static str, Error> {
        // Separate finite diagnostic read/publication operation; it neither
        // renews nor changes the native invocation's execution/work allowances.
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.retain_completed_task_logs_inner(source, report);
        operation.finish(&self.connection, result)
    }

    fn retain_completed_task_logs_inner(
        &mut self,
        source: &str,
        report: ControllerAttestedCompletedTaskLogs<'_>,
    ) -> Result<&'static str, Error> {
        if !identity::is_event_id("command", source) {
            return Err(Error("INVALID_INTENT"));
        }
        self._owner.verify(&self.root)?;
        self._guard.verify(&self.root)?;
        if stamp(&self.connection)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let start = source_commands::initial(&self.connection, self.profile, source)?
            .ok_or(Error("SOURCE_COMMAND_NOT_FOUND"))?;
        let state = state(&self.connection)?;
        let cut = state["last_sequence"]
            .as_str()
            .and_then(|n| n.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        let completion = completion_sequence(&self.connection, &start, &report.task, cut)?;
        let birth = start["committed_sequence"]
            .as_str()
            .and_then(|n| n.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        if start["incarnation"] != self.stamp.incarnation || completion < birth {
            return Err(Error("CORRUPT_TASK_LOGS"));
        }
        let header = object!({"format":FORMAT,"authority":"OPTIONAL_CONTROLLER_DIAGNOSTIC",
            "source_command_id":source,"task_command_id":report.task,"workspace_id":state["workspace_id"],
            "incarnation":self.stamp.incarnation,"native_cut":cut,"source_birth":start["committed_sequence"],
            "completion_sequence":completion,"payload_digest":identity::blob_digest(report.bytes)});
        let header = serde_json::to_vec(&header).map_err(|_| Error("CORRUPT_TASK_LOGS"))?;
        if header.len() + 1 > OVERHEAD {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let size = header
            .len()
            .checked_add(1)
            .and_then(|n| n.checked_add(report.bytes.len()))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let inventory = inventory(&self.root, self.profile)?;
        let name = format!("{source}.{}.report", report.task);
        if let Some(prior) = inventory
            .files
            .iter()
            .find(|r| r.version == 2 && r.name == name)
        {
            // A duplicate is preserved only after coherent receipt/header/payload
            // validation; even corrupt existing objects are never overwritten.
            let dir = self
                .root
                .diagnostic_directory_version(2, false)?
                .ok_or(Error("CORRUPT_TASK_LOGS"))?;
            let _ = read_one(
                &dir,
                prior,
                SegmentReadContext {
                    p: self.profile,
                    workspace: &state["workspace_id"],
                    incarnation: &state["incarnation"],
                    source,
                    start: &start,
                    cut,
                    c: &self.connection,
                },
            )?;
            return Ok("TASK_LOGS_EXISTING_REPORT_PRESERVED");
        }
        if inventory.files.len() >= self.profile.limit("log_spool_bytes")? / RESERVATION
            || inventory
                .reserved
                .checked_add(size.max(RESERVATION))
                .is_none_or(|n| n > self.profile.limit("log_spool_bytes").unwrap_or(0))
        {
            return Ok("TASK_LOGS_SPOOL_FULL");
        }
        let dir = self
            .root
            .diagnostic_directory_version(2, true)?
            .ok_or(Error("STORAGE_IO"))?;
        publish(&dir, &name, &header, report.bytes)?;
        Ok("TASK_LOGS_RETAINED")
    }
}

#[derive(Clone, Copy)]
struct SegmentReadContext<'a> {
    p: &'a OperationalProfile,
    workspace: &'a Value,
    incarnation: &'a Value,
    source: &'a str,
    start: &'a Value,
    cut: i64,
    c: &'a Connection,
}

fn read_one(
    dir: &Root,
    expected: &Receipt,
    context: SegmentReadContext<'_>,
) -> Result<(Value, Vec<Value>), Error> {
    let SegmentReadContext {
        p,
        workspace,
        incarnation,
        source,
        start,
        cut,
        c,
    } = context;
    if versioned_receipt(dir, expected.name.clone(), 2)? != *expected {
        return Err(Error("TASK_LOGS_CHANGED_SINCE_SNAPSHOT"));
    }
    let len = usize::try_from(expected.identity.2).map_err(|_| Error("RESOURCE_LIMIT"))?;
    if len > p.limit("log_spool_bytes")?.min(p.query_bytes) {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut file = dir
        .open_file(&expected.name, false, false)?
        .ok_or(Error("CORRUPT_TASK_LOGS"))?;
    let mut bytes = vec![0; len];
    file.read_exact(&mut bytes)
        .map_err(|_| Error("CORRUPT_TASK_LOGS"))?;
    let mut extra = [0];
    if file.read(&mut extra).map_err(|_| Error("STORAGE_IO"))? != 0
        || versioned_receipt(dir, expected.name.clone(), 2)? != *expected
    {
        return Err(Error("TASK_LOGS_CHANGED_SINCE_SNAPSHOT"));
    }
    let split = bytes
        .iter()
        .position(|b| *b == b'\n')
        .ok_or(Error("CORRUPT_TASK_LOGS"))?;
    let header = json::parse(&bytes[..split], p.limits).map_err(|_| Error("CORRUPT_TASK_LOGS"))?;
    exact_fields(
        header.as_object().ok_or(Error("CORRUPT_TASK_LOGS"))?,
        &[
            "format",
            "authority",
            "source_command_id",
            "task_command_id",
            "workspace_id",
            "incarnation",
            "native_cut",
            "source_birth",
            "completion_sequence",
            "payload_digest",
        ],
    )
    .map_err(|_| Error("CORRUPT_TASK_LOGS"))?;
    let task = header["task_command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_TASK_LOGS"))?;
    let birth = start["committed_sequence"]
        .as_str()
        .and_then(|n| n.parse::<i64>().ok())
        .ok_or(Error("CORRUPT_STORE"))?;
    let native_cut = header["native_cut"]
        .as_i64()
        .ok_or(Error("CORRUPT_TASK_LOGS"))?;
    if header["format"] != FORMAT
        || header["authority"] != "OPTIONAL_CONTROLLER_DIAGNOSTIC"
        || header["source_command_id"] != source
        || header["workspace_id"] != *workspace
        || header["incarnation"] != *incarnation
        || header["source_birth"] != start["committed_sequence"]
        || !identity::is_event_id("command", task)
        || expected.name != format!("{source}.{task}.report")
        || native_cut < birth
        || native_cut > cut
        || header["payload_digest"] != identity::blob_digest(&bytes[split + 1..])
    {
        return Err(Error("CORRUPT_TASK_LOGS"));
    }
    let sequence = completion_sequence(c, start, task, native_cut)?;
    if header["completion_sequence"] != sequence || sequence < birth {
        return Err(Error("CORRUPT_TASK_LOGS"));
    }
    let entries = validate_segment(&bytes[split + 1..], p)?;
    if entries[0]["command_id"] != task {
        return Err(Error("CORRUPT_TASK_LOGS"));
    }
    Ok((header, entries))
}

pub(super) fn read(
    snapshot: &Snapshot<'_>,
    source: &str,
    start: &Value,
    inventory: &Inventory,
) -> Result<Value, Error> {
    let selected: Vec<_> = inventory
        .files
        .iter()
        .filter(|r| belongs(r, source))
        .collect();
    // Pre-growth wire admission: JSON wrappers replace newlines with commas;
    // original file bytes cover all retained headers/entries. Reserve fixed shell
    // plus 128 bytes/report and the complete legacy representation if present.
    let legacy_name = format!("{source}.report");
    admit_response(
        snapshot.profile,
        inventory
            .files
            .iter()
            .filter(|r| belongs(r, source) || (r.version == 1 && r.name == legacy_name)),
    )?;
    let legacy = snapshot.task_logs_version(source, false)?;
    let dir = snapshot
        ._root
        .diagnostic_directory_version(2, false)?
        .ok_or(Error("CORRUPT_TASK_LOGS"))?;
    let mut reports = Vec::with_capacity(selected.len());
    let context = SegmentReadContext {
        p: snapshot.profile,
        workspace: &snapshot.header["workspace_id"],
        incarnation: &snapshot.header["incarnation"],
        source,
        start,
        cut: snapshot.cut,
        c: &snapshot.connection,
    };
    for receipt in selected {
        reports.push(read_one(&dir, receipt, context)?);
    }
    reports.sort_by_key(|(header, _)| header["completion_sequence"].as_i64().unwrap_or(0));
    let mut associations = Vec::with_capacity(reports.len());
    let mut entries = Vec::with_capacity(reports.len() * 2);
    for (header, report) in reports {
        associations.push(header);
        entries.extend(report);
    }
    let result = object!({"status":"TASK_LOGS_RETAINED","coverage":"RETAINED_COMPLETED_TASK_SEGMENTS_ONLY",
        "source_command_id":source,"directory":"task-logs-v2","associations":associations,"entries":entries,
        "legacy_report":if legacy["status"] == "TASK_LOGS_RETAINED" { legacy } else { Value::Null }});
    read_operation::response(snapshot.profile, &result)?;
    Ok(result)
}

fn admit_response<'a>(
    p: &OperationalProfile,
    receipts: impl Iterator<Item = &'a Receipt>,
) -> Result<(), Error> {
    let mut bound = 2048usize; // outer shell + optional legacy wrapper
    for r in receipts {
        bound = bound
            .checked_add(usize::try_from(r.identity.2).map_err(|_| Error("RESOURCE_LIMIT"))?)
            .and_then(|n| n.checked_add(128))
            .filter(|n| *n <= p.query_bytes)
            .ok_or(Error("RESOURCE_LIMIT"))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn response_admission_bounds_wrappers_before_collecting_payloads() {
        let mut p = super::super::tests::profile();
        let receipt = Receipt {
            version: 2,
            name: String::new(),
            identity: (0, 0, 1000, 0, 0, 0, 0),
        };
        for (cap, fits) in [(3175, false), (3176, true), (3177, true)] {
            p.query_bytes = cap;
            assert_eq!(admit_response(&p, std::iter::once(&receipt)).is_ok(), fits);
        }
    }
}
