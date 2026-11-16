//! Pure driver/report binding, not a trust registry or execution capability.
//! Inputs contain reference metadata only; secret bytes never belong in Values.
use crate::{Error, Limits, identity, value, worker};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// Facts independently selected by the native shipped-driver dispatcher. Merely
/// constructing this pure record does not establish that a driver is trusted.
pub struct DriverInvocation<'a> {
    pub driver_id: &'a str,
    pub driver_build_digest: &'a str,
    pub operation: &'a str,
    pub account_scope: &'a str,
    pub resource_scope: &'a str,
    pub delivery: &'a str,
    pub credential_bindings: &'a Value,
    pub reporting: &'a Value,
}

#[derive(Clone, Copy, Debug)]
enum ReportKind {
    DataVersion,
    Check,
    Metrics,
}

#[derive(Clone, Debug)]
struct Subject<'a> {
    id: &'a str,
    kind: ReportKind,
    metrics: BTreeSet<&'a str>,
}

/// A finite metadata-only report shape. No arbitrary strings, errors, paths,
/// connection parameters, labels or managed-file output authority are implied.
#[derive(Clone, Debug)]
pub struct DeclaredResultReporting<'a> {
    outputs: BTreeMap<&'a str, Subject<'a>>,
}

#[derive(Debug)]
pub struct CredentialUseContract<'a> {
    body: &'a Value,
    reporting: DeclaredResultReporting<'a>,
}

/// Successful comparison against independently selected invocation facts. This
/// admits report metadata only; it cannot resolve credentials or launch work.
#[derive(Debug)]
pub struct AuthorizedCredentialUse<'a> {
    reporting: DeclaredResultReporting<'a>,
}

fn fields(body: &Value, names: &[&str]) -> Result<(), Error> {
    value::exact_fields(
        body.as_object()
            .ok_or(Error("INVALID_CREDENTIAL_USE_CONTRACT"))?,
        names,
    )
    .map_err(|_| Error("INVALID_CREDENTIAL_USE_CONTRACT"))
}

fn token(value: &Value) -> Result<&str, Error> {
    let text = value
        .as_str()
        .ok_or(Error("INVALID_CREDENTIAL_USE_CONTRACT"))?;
    if text.is_empty()
        || text.len() > 256
        || !text
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b))
    {
        return Err(Error("INVALID_CREDENTIAL_USE_CONTRACT"));
    }
    Ok(text)
}

fn unsigned(value: &Value) -> Result<(), Error> {
    worker::unsigned(value.as_str().ok_or(Error("INVALID_DRIVER_REPORT"))?)
        .map(|_| ())
        .map_err(|_| Error("INVALID_DRIVER_REPORT"))
}

impl<'a> DeclaredResultReporting<'a> {
    fn parse(body: &'a Value) -> Result<Self, Error> {
        fields(body, &["mode", "outputs"])?;
        if body["mode"] != "DECLARED_DRIVER_METADATA_V1" {
            return Err(Error("UNSUPPORTED_RESULT_REPORTING"));
        }
        let entries = body["outputs"]
            .as_array()
            .filter(|entries| !entries.is_empty())
            .ok_or(Error("INVALID_CREDENTIAL_USE_CONTRACT"))?;
        let mut outputs = BTreeMap::new();
        for entry in entries {
            fields(entry, &["name", "kind", "subject_id", "metric_names"])?;
            let name = token(&entry["name"])?;
            let id = token(&entry["subject_id"])?;
            let kind = match entry["kind"].as_str() {
                Some("DATA_VERSION") => ReportKind::DataVersion,
                Some("CHECK") => ReportKind::Check,
                Some("METRICS") => ReportKind::Metrics,
                _ => return Err(Error("UNSUPPORTED_RESULT_REPORTING")),
            };
            let names = entry["metric_names"]
                .as_array()
                .ok_or(Error("INVALID_CREDENTIAL_USE_CONTRACT"))?;
            if matches!(kind, ReportKind::Metrics) == names.is_empty() {
                return Err(Error("INVALID_CREDENTIAL_USE_CONTRACT"));
            }
            let mut metrics = BTreeSet::new();
            for metric in names {
                if !metrics.insert(token(metric)?) {
                    return Err(Error("DUPLICATE_REPORT_METRIC"));
                }
            }
            if outputs
                .insert(name, Subject { id, kind, metrics })
                .is_some()
            {
                return Err(Error("DUPLICATE_REPORT_PORT"));
            }
        }
        Ok(Self { outputs })
    }

    fn validate(&self, report: &Value, limits: Limits) -> Result<(), Error> {
        identity::canonical(report, limits)?;
        let values = report.as_object().ok_or(Error("INVALID_DRIVER_REPORT"))?;
        if values.len() != self.outputs.len()
            || values
                .keys()
                .any(|name| !self.outputs.contains_key(name.as_str()))
        {
            return Err(Error("DRIVER_REPORT_COVERAGE"));
        }
        for (name, subject) in &self.outputs {
            let value = &values[*name];
            let names = match subject.kind {
                ReportKind::DataVersion => &["subject_id", "version_id", "byte_count"][..],
                ReportKind::Check => &["subject_id", "version_id", "status"][..],
                ReportKind::Metrics => &["subject_id", "values"][..],
            };
            fields(value, names).map_err(|_| Error("INVALID_DRIVER_REPORT"))?;
            if value["subject_id"] != subject.id {
                return Err(Error("DRIVER_REPORT_SUBJECT_MISMATCH"));
            }
            match subject.kind {
                ReportKind::DataVersion => {
                    token(&value["version_id"]).map_err(|_| Error("INVALID_DRIVER_REPORT"))?;
                    unsigned(&value["byte_count"])?;
                }
                ReportKind::Check => {
                    token(&value["version_id"]).map_err(|_| Error("INVALID_DRIVER_REPORT"))?;
                    if !matches!(value["status"].as_str(), Some("PASS" | "FAIL" | "ERROR")) {
                        return Err(Error("INVALID_DRIVER_REPORT"));
                    }
                }
                ReportKind::Metrics => {
                    let values = value["values"]
                        .as_object()
                        .ok_or(Error("INVALID_DRIVER_REPORT"))?;
                    if values.len() != subject.metrics.len()
                        || values
                            .keys()
                            .any(|key| !subject.metrics.contains(key.as_str()))
                    {
                        return Err(Error("INVALID_DRIVER_REPORT"));
                    }
                    for value in values.values() {
                        unsigned(value)?;
                    }
                }
            }
        }
        Ok(())
    }
}

impl<'a> CredentialUseContract<'a> {
    pub fn parse(body: &'a Value, limits: Limits) -> Result<Self, Error> {
        identity::canonical(body, limits)?;
        fields(
            body,
            &[
                "schema_version",
                "driver_id",
                "driver_build_digest",
                "operation",
                "account_scope",
                "resource_scope",
                "delivery",
                "credential_bindings",
                "reporting",
            ],
        )?;
        if body["schema_version"] != 1 || body["delivery"] != "SUPERVISED_PRIVATE_FRAME_V1" {
            return Err(Error("UNSUPPORTED_CREDENTIAL_USE_CONTRACT"));
        }
        for name in ["driver_id", "operation", "account_scope", "resource_scope"] {
            token(&body[name])?;
        }
        let digest = body["driver_build_digest"]
            .as_str()
            .and_then(|text| text.strip_prefix("sha256:"))
            .ok_or(Error("INVALID_CREDENTIAL_USE_CONTRACT"))?;
        if digest.len() != 64
            || !digest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(Error("INVALID_CREDENTIAL_USE_CONTRACT"));
        }
        let references = body["credential_bindings"]
            .as_object()
            .ok_or(Error("INVALID_CREDENTIAL_USE_CONTRACT"))?;
        for (name, reference) in references {
            token(&Value::String(name.clone()))?;
            fields(reference, &["reference_id", "capability_scope"])?;
            token(&reference["reference_id"])?;
            token(&reference["capability_scope"])?;
        }
        Ok(Self {
            body,
            reporting: DeclaredResultReporting::parse(&body["reporting"])?,
        })
    }

    pub fn authorize(
        &self,
        selected: &DriverInvocation<'_>,
    ) -> Result<AuthorizedCredentialUse<'a>, Error> {
        for (field, actual) in [
            ("driver_id", selected.driver_id),
            ("driver_build_digest", selected.driver_build_digest),
            ("operation", selected.operation),
            ("account_scope", selected.account_scope),
            ("resource_scope", selected.resource_scope),
            ("delivery", selected.delivery),
        ] {
            if self.body[field] != actual {
                return Err(Error("CREDENTIAL_USE_BINDING_MISMATCH"));
            }
        }
        if self.body["credential_bindings"] != *selected.credential_bindings
            || self.body["reporting"] != *selected.reporting
        {
            return Err(Error("CREDENTIAL_USE_BINDING_MISMATCH"));
        }
        Ok(AuthorizedCredentialUse {
            reporting: self.reporting.clone(),
        })
    }
}

impl AuthorizedCredentialUse<'_> {
    /// Complete report validation precedes Result identity or persistence. A
    /// version token's shape is not proof of secrecy or provider immutability.
    pub fn validate_report(&self, report: &Value, limits: Limits) -> Result<(), Error> {
        self.reporting.validate(report, limits)
    }
}
