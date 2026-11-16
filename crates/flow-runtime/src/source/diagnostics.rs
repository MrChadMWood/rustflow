//! Optional invocation-wide log capture. No worker fields or protocol tails are
//! accepted here: observe is private to the native SOURCE completion consumer.
use flow_model::profile::OperationalProfile;
use serde_json::Value;
use std::io::{self, Write};

/// Ephemeral NDJSON, bounded across the entire invocation, not per task.
/// The sole requested allocation is at most min(log_memory_bytes, query_bytes).
/// Oversized entries are dropped whole (including metadata), never accumulated.
/// Capture itself performs no IO. Transient delivery belongs after Store teardown;
/// explicit retention consumes a separately budgeted capture through the Store.
pub struct TaskLogCapture {
    bytes: Vec<u8>,
    limit: usize,
    observed: u64,
    dropped: u64,
    dropped_bytes: u64,
}

struct Entry<'a> {
    kind: &'static str,
    coverage: &'static str,
    command_id: &'a str,
    log_policy: &'static str,
    log_hex: &'a str,
    raw_log_bytes: Option<u64>,
    redacted_log_bytes: Option<u64>,
    discarded_log_bytes: Option<u64>,
    fallback_reason: Option<&'static str>,
}

impl Entry<'_> {
    fn write_to(&self, mut output: impl Write) -> io::Result<()> {
        output.write_all(b"{")?;
        macro_rules! field {
            ($name:ident) => {
                output.write_all(concat!("\"", stringify!($name), "\":").as_bytes())?;
                serde_json::to_writer(&mut output, &self.$name)?;
            };
        }
        field!(kind);
        output.write_all(b",")?;
        field!(coverage);
        output.write_all(b",")?;
        field!(command_id);
        output.write_all(b",")?;
        field!(log_policy);
        output.write_all(b",")?;
        field!(log_hex);
        output.write_all(b",")?;
        field!(raw_log_bytes);
        output.write_all(b",")?;
        field!(redacted_log_bytes);
        output.write_all(b",")?;
        field!(discarded_log_bytes);
        output.write_all(b",")?;
        field!(fallback_reason);
        output.write_all(b"}")
    }
}

struct Count(usize);
impl Write for Count {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self
            .0
            .checked_add(bytes.len())
            .ok_or(io::ErrorKind::OutOfMemory)?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl TaskLogCapture {
    /// Durable opt-in reserves summary/framing space inside the existing caps.
    /// Legacy transient capture admission is intentionally unchanged.
    pub fn for_retention(profile: &OperationalProfile) -> Self {
        let cap = profile
            .limit("log_spool_bytes")
            .unwrap_or(0)
            .min(profile.limit("log_memory_bytes").unwrap_or(0))
            .min(profile.limit("query_bytes").unwrap_or(0))
            .saturating_sub(2048);
        let mut capture = Self::with_limit(cap);
        capture.limit = capture.limit.saturating_sub(512);
        capture
    }

    pub fn into_retained_report(
        mut self,
        profile: &OperationalProfile,
    ) -> Result<flow_store::ControllerAttestedTaskLogs, flow_model::Error> {
        if self.observed == 0 {
            return Err(flow_model::Error("TASK_LOGS_NO_NEW_COMPLETIONS"));
        }
        let mut summary = [0u8; 512];
        let mut target = &mut summary[..];
        self.write_summary(&mut target)
            .map_err(|_| flow_model::Error("RESOURCE_LIMIT"))?;
        let size = 512 - target.len();
        if self
            .bytes
            .len()
            .checked_add(size)
            .is_none_or(|n| n > self.bytes.capacity())
        {
            return Err(flow_model::Error("RESOURCE_LIMIT"));
        }
        self.bytes.extend_from_slice(&summary[..size]);
        flow_store::ControllerAttestedTaskLogs::attest(self.bytes, profile)
    }
    /// The profile has already been validated by the ordinary execution path.
    /// Optional allocation failure disables retention, never native execution.
    pub fn new(profile: &OperationalProfile) -> Self {
        let limit = profile
            .limit("log_memory_bytes")
            .unwrap_or(0)
            .min(profile.limit("query_bytes").unwrap_or(0));
        Self::with_limit(limit)
    }

    fn with_limit(mut limit: usize) -> Self {
        let mut bytes = Vec::new();
        if bytes.try_reserve_exact(limit).is_err() {
            limit = 0;
        }
        Self {
            bytes,
            limit,
            observed: 0,
            dropped: 0,
            dropped_bytes: 0,
        }
    }

    pub(super) fn observe(&mut self, completion: &Value) {
        if let Some(entry) = Entry::from_completion(completion, "THIS_INVOCATION") {
            self.retain(&entry);
        }
    }

    fn retain(&mut self, entry: &Entry<'_>) {
        self.observed = self.observed.saturating_add(1);
        let mut size = Count(1); // trailing newline; JSON escaping counted before growth
        let fits = entry.write_to(&mut size).is_ok()
            && size.0 <= self.limit.saturating_sub(self.bytes.len());
        if fits {
            // Use a fixed slice writer, so even a serialization discrepancy
            // cannot cause Vec reallocation or exceed the admitted allocation.
            let start = self.bytes.len();
            self.bytes.resize(start + size.0, 0);
            let mut target = &mut self.bytes[start..start + size.0 - 1];
            if entry.write_to(&mut target).is_ok() && target.is_empty() {
                self.bytes[start + size.0 - 1] = b'\n';
                return;
            }
            self.bytes.truncate(start);
        }
        self.dropped = self.dropped.saturating_add(1);
        self.dropped_bytes = self
            .dropped_bytes
            .saturating_add((entry.log_hex.len() / 2) as u64);
    }

    /// Best-effort output belongs outside execution and its Store/writer lifetime.
    /// A delivery failure must not reclassify an already committed native outcome.
    pub fn write_to(&self, mut output: impl Write) -> io::Result<()> {
        output.write_all(&self.bytes)?;
        self.write_summary(output)
    }

    fn write_summary(&self, output: impl Write) -> io::Result<()> {
        self.write_summary_coverage(output, "THIS_INVOCATION")
    }

    fn write_summary_coverage(&self, mut output: impl Write, coverage: &str) -> io::Result<()> {
        // Fixed literals and bounded decimal counters: less than 512 bytes.
        writeln!(
            output,
            "{{\"kind\":\"{}\",\"coverage\":\"{}\",\"reason\":{},\"observed_tasks\":{},\"dropped_entries\":{},\"dropped_log_bytes\":{},\"truncated\":{},\"retained_report_bytes\":{},\"report_byte_limit\":{}}}",
            if self.observed == 0 {
                "TRANSIENT_TASK_LOGS_UNAVAILABLE"
            } else {
                "TASK_LOG_SUMMARY"
            },
            coverage,
            if self.observed == 0 {
                "\"REPLAY_OR_NO_NEW_WORK\""
            } else {
                "null"
            },
            self.observed,
            self.dropped,
            self.dropped_bytes,
            self.dropped != 0,
            self.bytes.len(),
            self.limit
        )
    }
}

impl<'a> Entry<'a> {
    fn from_completion(completion: &'a Value, coverage: &'static str) -> Option<Self> {
        if completion["status"] != "TASK_COMPLETION_COMMITTED" {
            return None;
        }
        let process = &completion["process_result"];
        if process["quiescent"] != true || process["replayed"] != false {
            return None;
        }
        let (Some(command_id), Some(log_hex)) = (
            completion["receipt"]["command_id"].as_str(),
            process["log_hex"].as_str(),
        ) else {
            return None;
        };
        // Closed native policy set, not arbitrary serialized worker properties.
        let log_policy = match process.get("log_policy") {
            None => "RAW_BOUNDED_NO_CREDENTIAL_PATTERNS",
            Some(Value::String(policy)) if policy == "SECRET_TASK_LOGS_LITERAL_REDACTED" => {
                "SECRET_TASK_LOGS_LITERAL_REDACTED"
            }
            Some(Value::String(policy)) if policy == "SECRET_TASK_LOGS_DROPPED" => {
                "SECRET_TASK_LOGS_DROPPED"
            }
            _ => return None,
        };
        let count = |key: &str| process[key].as_str().and_then(|n| n.parse::<u64>().ok());
        Some(Entry {
            kind: "TASK_LOG",
            coverage,
            command_id,
            log_policy,
            log_hex,
            raw_log_bytes: count("raw_log_bytes"),
            redacted_log_bytes: count("redacted_log_bytes"),
            discarded_log_bytes: count("discarded_log_bytes"),
            fallback_reason: (process["log_fallback_reason"] == "REDACTION_STATE_CAPACITY")
                .then_some("REDACTION_STATE_CAPACITY"),
        })
    }
}

/// Explicit completed-task retention consumer. One reusable bounded buffer,
/// aggregate invocation allowance, fixed loss counters; never a task/status list.
pub struct CompletedTaskLogCapture {
    capture: TaskLogCapture,
    remaining: usize,
    observed: u64,
    retained: u64,
    dropped: u64,
    dropped_bytes: u64,
    failed: u64,
    last_status: &'static str,
}

impl CompletedTaskLogCapture {
    pub fn new(profile: &OperationalProfile) -> Self {
        let capture = TaskLogCapture::for_retention(profile);
        let remaining = capture.limit;
        Self {
            capture,
            remaining,
            observed: 0,
            retained: 0,
            dropped: 0,
            dropped_bytes: 0,
            failed: 0,
            last_status: "TASK_LOGS_NO_NEW_COMPLETIONS",
        }
    }

    pub(super) fn observe(
        &mut self,
        workflow: &mut crate::python::PythonWorkflow<'_, '_>,
        source: &str,
        completion: &Value,
        profile: &OperationalProfile,
    ) {
        let Some(entry) = Entry::from_completion(completion, "COMPLETED_TASK_SEGMENT") else {
            return;
        };
        let result = (|| {
            if !self.capture_segment(&entry)? {
                return Ok(None);
            }
            let report = flow_store::ControllerAttestedCompletedTaskLogs::attest(
                &self.capture.bytes,
                profile,
            )?;
            workflow
                .retain_completed_task_logs(source, report)
                .map(Some)
        })();
        match result {
            Ok(Some(status)) => {
                if status == "TASK_LOGS_RETAINED" || status == "TASK_LOGS_EXISTING_REPORT_PRESERVED"
                {
                    self.retained = self.retained.saturating_add(1);
                    if self.failed == 0 && self.dropped == 0 {
                        self.last_status = status;
                    }
                } else {
                    self.failed = self.failed.saturating_add(1);
                    self.last_status = status;
                }
            }
            Ok(None) => (),
            Err(_) => {
                self.failed = self.failed.saturating_add(1);
                self.last_status = "TASK_LOGS_RETENTION_UNAVAILABLE";
            }
        }
    }

    fn capture_segment(&mut self, entry: &Entry<'_>) -> Result<bool, flow_model::Error> {
        self.observed = self.observed.saturating_add(1);
        self.capture.bytes.clear();
        self.capture.limit = self.remaining;
        self.capture.observed = 0;
        self.capture.dropped = 0;
        self.capture.dropped_bytes = 0;
        self.capture.retain(entry);
        if self.capture.dropped != 0 {
            self.dropped = self.dropped.saturating_add(1);
            self.dropped_bytes = self
                .dropped_bytes
                .saturating_add((entry.log_hex.len() / 2) as u64);
            if self.failed == 0 {
                self.last_status = "TASK_LOGS_CAPTURE_FULL";
            }
            return Ok(false);
        }
        let mut summary = [0u8; 512];
        let mut target = &mut summary[..];
        let summary_result = self
            .capture
            .write_summary_coverage(&mut target, "COMPLETED_TASK_SEGMENT");
        let size = 512 - target.len();
        summary_result.map_err(|_| flow_model::Error("RESOURCE_LIMIT"))?;
        let total = self
            .capture
            .bytes
            .len()
            .checked_add(size)
            .ok_or(flow_model::Error("RESOURCE_LIMIT"))?;
        if total > self.capture.bytes.capacity() {
            return Err(flow_model::Error("RESOURCE_LIMIT"));
        }
        self.capture.bytes.extend_from_slice(&summary[..size]);
        // Charge successful admission (including failed publications), never
        // renew the allowance for a new task. 2048 covers each file header.
        self.remaining = self.remaining.saturating_sub(total.saturating_add(2048));
        Ok(true)
    }

    /// Call only after dropping the Store: optional stderr may block indefinitely.
    pub fn write_status(&self, mut output: impl Write) -> io::Result<()> {
        writeln!(
            output,
            "{{\"kind\":\"TASK_LOG_RETENTION\",\"status\":\"{}\",\"coverage\":\"RETAINED_COMPLETED_TASK_SEGMENTS_ONLY\",\"observed_tasks\":{},\"retained_segments\":{},\"dropped_entries\":{},\"dropped_log_bytes\":{},\"failed_segments\":{}}}",
            self.last_status,
            self.observed,
            self.retained,
            self.dropped,
            self.dropped_bytes,
            self.failed
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn completion(hex: &str) -> Value {
        json!({"status":"TASK_COMPLETION_COMMITTED","receipt":{"command_id":"native"},
            "process_result":{"quiescent":true,"replayed":false,"log_hex":hex}})
    }

    #[test]
    fn durable_capture_admits_complete_summary_inside_profile_and_keeps_legacy_cap() {
        let p = flow_model::profile::parse(
            include_bytes!("../../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        let mut capture = TaskLogCapture::for_retention(&p);
        assert_eq!(TaskLogCapture::new(&p).limit, 65536);
        assert_eq!(capture.limit, 65536 - 2048 - 512);
        let mut value = completion("6869");
        value["receipt"]["command_id"] = "command:r128:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into();
        capture.observe(&value);
        assert!(capture.into_retained_report(&p).is_ok());
        assert!(
            TaskLogCapture::for_retention(&p)
                .into_retained_report(&p)
                .is_err()
        );
        let mut tiny = TaskLogCapture::with_limit(1);
        tiny.observe(&value);
        assert!(tiny.into_retained_report(&p).is_err());
    }

    #[test]
    fn completed_segments_share_invocation_allowance_and_reuse_only_one_buffer() {
        let p = flow_model::profile::parse(
            include_bytes!("../../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        let mut value = completion("6869");
        value["receipt"]["command_id"] = "command:r128:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into();
        let entry = Entry::from_completion(&value, "COMPLETED_TASK_SEGMENT").unwrap();
        let mut size = Count(1);
        entry.write_to(&mut size).unwrap();
        for (limit, fits) in [(size.0 - 1, false), (size.0, true), (size.0 + 1, true)] {
            let mut capture = CompletedTaskLogCapture::new(&p);
            capture.remaining = limit;
            let capacity = capture.capture.bytes.capacity();
            assert_eq!(capture.capture_segment(&entry).unwrap(), fits);
            assert_eq!(capture.capture.bytes.capacity(), capacity);
            if fits {
                assert!(
                    flow_store::ControllerAttestedCompletedTaskLogs::attest(
                        &capture.capture.bytes,
                        &p
                    )
                    .is_ok()
                );
            } else {
                assert_eq!(capture.dropped_bytes, 2);
            }
        }
        let mut capture = CompletedTaskLogCapture::new(&p);
        let capacity = capture.capture.bytes.capacity();
        let mut charged = 0;
        let mut admitted = 0;
        for _ in 0..1000 {
            if capture.capture_segment(&entry).unwrap() {
                charged += capture.capture.bytes.len() + 2048;
                admitted += 1;
            }
            assert_eq!(capture.capture.bytes.capacity(), capacity);
        }
        assert!(charged <= 65536);
        assert!(admitted < 128);
        assert_eq!(capture.observed, 1000);
        assert_eq!(capture.dropped, 1000 - admitted);
        assert_eq!(capture.dropped_bytes, capture.dropped * 2);
        let mut status = Vec::new();
        capture.write_status(&mut status).unwrap();
        assert!(status.len() < 512);
        assert_eq!(
            serde_json::from_slice::<Value>(&status).unwrap()["coverage"],
            "RETAINED_COMPLETED_TASK_SEGMENTS_ONLY"
        );
    }

    #[test]
    fn aggregate_admission_counts_escaping_and_never_grows_past_cap() {
        let mut value = completion("68656c6c6f");
        value["receipt"]["command_id"] = "native\"\n\\".into();
        let mut first = TaskLogCapture::with_limit(4096);
        first.observe(&value);
        let exact = first.bytes.len();
        for limit in [0, exact - 1, exact, exact + 1] {
            let mut capture = TaskLogCapture::with_limit(limit);
            let capacity = capture.bytes.capacity();
            capture.observe(&value);
            capture.observe(&value);
            assert!(capture.bytes.len() <= limit);
            assert_eq!(capture.bytes.capacity(), capacity);
            assert_eq!(capture.dropped, if limit < exact { 2 } else { 1 });
            assert_eq!(capture.dropped_bytes, capture.dropped * 5);
        }
    }

    #[test]
    fn ignores_non_native_steps_and_output_failure_does_not_mutate_capture() {
        let mut capture = TaskLogCapture::with_limit(4096);
        capture.observe(&json!({"log_hex":"worker controlled"}));
        let mut value = completion("");
        value["process_result"]["replayed"] = true.into();
        capture.observe(&value);
        value["process_result"]["replayed"] = false.into();
        value["process_result"]["log_policy"] = Value::Null;
        capture.observe(&value);
        assert_eq!(capture.observed, 0);
        capture.observe(&completion("1b00ff"));
        assert!(capture.write_to(io::sink()).is_ok());
        assert!(capture.write_to(&mut [0u8; 0][..]).is_err());
        assert_eq!(capture.observed, 1);
    }

    #[test]
    fn optional_allocation_failure_is_explicit_loss_not_an_execution_error() {
        // Deterministic capacity overflow, not a process-global allocator fault.
        let mut capture = TaskLogCapture::with_limit(usize::MAX);
        assert_eq!(capture.limit, 0);
        assert_eq!(capture.bytes.capacity(), 0);
        capture.observe(&completion("6869"));
        assert_eq!(capture.observed, 1);
        assert_eq!(capture.dropped, 1);
        let mut output = Vec::new();
        capture.write_to(&mut output).unwrap();
        let summary: Value = serde_json::from_slice(&output).unwrap();
        assert_eq!(summary["truncated"], true);
        assert_eq!(summary["dropped_log_bytes"], 2);
        assert!(output.len() < 512);
    }
}
