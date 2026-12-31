//! The applied `generation` settings a task attempt runs under (PC-09).
//!
//! A claim reads, in its own transaction, the applied `generation` resource
//! and the `generate.*` overrides of the run's registered flow, and decides
//! the attempt's effective settings ([`applied`]):
//!
//! - `failure-text.store`: `message` keeps the redacted, bounded failure
//!   text (`Class: message`); `class` keeps the class alone;
//! - `attempt-report.resources`: whether the worker-measured times, CPU
//!   time and peak memory are kept;
//! - `observed-schema`: whether the worker observes the schema of each
//!   `arrow/1` and `npy/1` output it encodes and the completion records it
//!   ([`crate::observed`]).
//!
//! A flow's override only reduces: the effective value is the most
//! restrictive of the deployment's and the flow's, so an override can never
//! enable what the deployment disables. The admission carries the settings
//! and the attempt's `placement` record keeps them with the project
//! generations they came from ([`GenerationSettings::record`]). The worker
//! applies them before it sends a report, and the completion and deferral
//! transactions apply the recorded settings again to whatever report they
//! store ([`GenerationSettings::stored_report`]), so no worker can store
//! more than the settings let it.

use crate::project::{SINGLETON, Value, stored_values};
use flow_model::native_lifecycle::{AttemptReport, failure_class};
use flow_store_api::{ResourceKind, StoreError, StoreResult, Tx};
use serde_json::{Value as Json, json};

/// The `generate.failure-text.store` values.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum FailureText {
    /// The redacted, bounded failure text.
    #[default]
    Message,
    /// The failure class alone: no part of the message.
    Class,
}

impl FailureText {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Message => "message",
            Self::Class => "class",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        match value {
            "message" => Some(Self::Message),
            "class" => Some(Self::Class),
            _ => None,
        }
    }
}

/// The settings one attempt runs under.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GenerationSettings {
    /// The project generation that last changed the applied `generation`
    /// resource; 0 when no project applied one (the compiled defaults).
    pub generation: i64,
    /// The project generation of the run's registered flow row whose
    /// overrides were read; `None` for a run without a registered flow.
    pub flow_generation: Option<i64>,
    pub failure_text: FailureText,
    pub resources: bool,
    pub observed_schema: bool,
}

impl Default for GenerationSettings {
    fn default() -> Self {
        Self {
            generation: 0,
            flow_generation: None,
            failure_text: FailureText::Message,
            resources: true,
            observed_schema: true,
        }
    }
}

fn corrupt(what: &str) -> StoreError {
    StoreError::Corrupt(format!("applied generation setting {what}"))
}

/// The values one stored document sets, under `prefix` (empty for the
/// resource, `generate.` for a flow).
struct Read {
    failure_text: Option<FailureText>,
    resources: Option<bool>,
    observed_schema: Option<bool>,
}

fn read(values: &[Value], prefix: &str) -> StoreResult<Read> {
    let get = |path: &str| {
        values
            .iter()
            .find(|value| value.path.strip_prefix(prefix) == Some(path))
    };
    let failure_text = get("failure-text.store")
        .map(|value| {
            value
                .value
                .as_str()
                .and_then(FailureText::parse)
                .ok_or_else(|| corrupt("failure-text.store"))
        })
        .transpose()?;
    let flag = |path: &str| {
        get(path)
            .map(|value| value.value.as_bool().ok_or_else(|| corrupt(path)))
            .transpose()
    };
    Ok(Read {
        failure_text,
        resources: flag("attempt-report.resources")?,
        observed_schema: flag("observed-schema")?,
    })
}

/// The applied `generation` resource, with the defaults when none is.
pub(crate) fn deployment<T: Tx + ?Sized>(tx: &mut T) -> StoreResult<GenerationSettings> {
    let mut settings = GenerationSettings::default();
    if let Some(row) = tx.load_resource(ResourceKind::Generation, SINGLETON)? {
        let values = stored_values(&row.document).ok_or_else(|| corrupt("document"))?;
        let read = read(&values, "")?;
        settings.generation = row.changed_generation;
        settings.failure_text = read.failure_text.unwrap_or_default();
        settings.resources = read.resources.unwrap_or(true);
        settings.observed_schema = read.observed_schema.unwrap_or(true);
    }
    Ok(settings)
}

/// The settings of an attempt of a run of `flow`: the deployment's, reduced
/// by the flow's `generate.*` overrides.
pub(crate) fn applied<T: Tx + ?Sized>(
    tx: &mut T,
    deployment: &GenerationSettings,
    flow: Option<&str>,
) -> StoreResult<GenerationSettings> {
    let mut settings = deployment.clone();
    let Some(row) = flow.map(|name| tx.load_flow(name)).transpose()?.flatten() else {
        return Ok(settings);
    };
    let values = stored_values(&row.document).ok_or_else(|| corrupt("flow document"))?;
    let read = read(&values, "generate.")?;
    settings.flow_generation = Some(row.changed_generation);
    // An override only reduces what is generated.
    settings.failure_text = settings
        .failure_text
        .max(read.failure_text.unwrap_or_default());
    settings.resources &= read.resources.unwrap_or(true);
    settings.observed_schema &= read.observed_schema.unwrap_or(true);
    Ok(settings)
}

impl GenerationSettings {
    /// The `generate` member of the attempt's `placement` record.
    pub fn record(&self) -> Json {
        json!({
            "generation": self.generation,
            "flow_generation": self.flow_generation,
            "failure_text": self.failure_text.as_str(),
            "resources": self.resources,
            "observed_schema": self.observed_schema,
        })
    }

    /// The settings an attempt's `placement` record names. A record without
    /// them (or one that does not parse) stands for the defaults; one that
    /// names an unknown failure-text mode keeps the class only.
    pub fn of_record(placement: &str) -> Self {
        let parsed: Json = serde_json::from_str(placement).unwrap_or(Json::Null);
        let Some(record) = parsed.get("generate") else {
            return Self::default();
        };
        Self {
            generation: record["generation"].as_i64().unwrap_or(0),
            flow_generation: record["flow_generation"].as_i64(),
            failure_text: record["failure_text"]
                .as_str()
                .map_or(FailureText::Message, |text| {
                    FailureText::parse(text).unwrap_or(FailureText::Class)
                }),
            resources: record["resources"].as_bool() != Some(false),
            observed_schema: record["observed_schema"].as_bool() != Some(false),
        }
    }

    /// Whether these settings keep a report exactly as sent.
    fn keeps_everything(&self) -> bool {
        self.failure_text == FailureText::Message && self.resources
    }

    /// `report` with what these settings do not keep removed.
    pub fn report(&self, report: AttemptReport) -> AttemptReport {
        let mut report = report;
        if self.failure_text == FailureText::Class {
            report.failure_message = report
                .failure_message
                .as_deref()
                .map(|text| failure_class(text).to_owned());
        }
        if !self.resources {
            report.started_at_ms = None;
            report.finished_at_ms = None;
            report.cpu_ms = None;
            report.peak_rss_bytes = None;
        }
        report
    }

    /// The report bytes a completion or deferral stores. Under the defaults
    /// they are kept as sent; otherwise a report is reduced as by
    /// [`Self::report`], and bytes that are not an attempt report are not
    /// stored at all, since nothing could tell what they hold.
    pub fn stored_report(&self, bytes: &[u8]) -> Vec<u8> {
        if self.keeps_everything() || bytes.is_empty() {
            return bytes.to_vec();
        }
        let Ok(report) = serde_json::from_slice::<AttemptReport>(bytes) else {
            return Vec::new();
        };
        let report = self.report(report);
        if report.is_empty() {
            return Vec::new();
        }
        serde_json::to_vec(&report).unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn full() -> AttemptReport {
        AttemptReport {
            started_at_ms: Some(10),
            finished_at_ms: Some(20),
            cpu_ms: Some(3),
            peak_rss_bytes: Some(4096),
            failure_message: Some("ValueError: row 7 of jane@example.com".into()),
            limits: Vec::new(),
        }
    }

    #[test]
    fn class_keeps_no_part_of_the_message() {
        let settings = GenerationSettings {
            failure_text: FailureText::Class,
            ..GenerationSettings::default()
        };
        let reduced = settings.report(full());
        assert_eq!(reduced.failure_message.as_deref(), Some("ValueError"));
        assert_eq!(reduced.cpu_ms, Some(3));
        let bytes = settings.stored_report(&serde_json::to_vec(&full()).unwrap());
        let text = String::from_utf8(bytes).unwrap();
        assert!(
            !text.contains("jane") && text.contains("ValueError"),
            "{text}"
        );
        assert!(settings.stored_report(b"not a report").is_empty());
    }

    #[test]
    fn resources_off_keeps_no_measurement() {
        let settings = GenerationSettings {
            resources: false,
            ..GenerationSettings::default()
        };
        let reduced = settings.report(full());
        assert_eq!(
            reduced,
            AttemptReport {
                failure_message: full().failure_message,
                ..AttemptReport::default()
            }
        );
        let success = AttemptReport {
            failure_message: None,
            ..full()
        };
        assert!(
            settings
                .stored_report(&serde_json::to_vec(&success).unwrap())
                .is_empty()
        );
    }

    #[test]
    fn defaults_keep_the_bytes_and_records_round_trip() {
        let settings = GenerationSettings::default();
        assert_eq!(settings.stored_report(b"opaque"), b"opaque".to_vec());
        assert_eq!(GenerationSettings::of_record("{}"), settings);
        let applied = GenerationSettings {
            generation: 3,
            flow_generation: Some(2),
            failure_text: FailureText::Class,
            resources: false,
            observed_schema: false,
        };
        let record = json!({"capability": 1, "generate": applied.record()}).to_string();
        assert_eq!(GenerationSettings::of_record(&record), applied);
        let unknown = json!({"generate": {"failure_text": "everything"}}).to_string();
        assert_eq!(
            GenerationSettings::of_record(&unknown).failure_text,
            FailureText::Class
        );
    }
}
