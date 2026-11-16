//! Native independent checks bind an exact named subject vector and contract.
//! Declarations and evidence never confer acceptance/publication authority.
use crate::{Error, Limits, asset, identity, value, worker};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

pub const CONTRACT_KIND: &str = "NATIVE_CHECK_CONTRACT_V1";
pub const CONTRACT_V2_KIND: &str = "NATIVE_CHECK_CONTRACT_V2";
pub const EVIDENCE_KIND: &str = "NATIVE_CHECK_EVIDENCE_V1";

pub fn validate_result(record: &Value, limits: Limits) -> Result<(), Error> {
    // This check-specific Result admission contract is independent of the broad
    // Definition schema interpreter. Its source enters the evaluator identity.
    identity::canonical(record, limits)?;
    value::exact_fields(
        record.as_object().ok_or(Error("INVALID_CHECK_RESULT"))?,
        &["schema_version", "record_type", "record_id", "payload"],
    )?;
    if record["schema_version"] != 1 || record["record_type"] != "result" {
        return Err(Error("INVALID_CHECK_RESULT"));
    }
    asset::content_ref(
        record["record_id"]
            .as_str()
            .ok_or(Error("INVALID_CHECK_RESULT"))?,
        "result",
    )?;
    let payload = &record["payload"];
    value::exact_fields(
        payload.as_object().ok_or(Error("INVALID_CHECK_RESULT"))?,
        &[
            "codec",
            "codec_version",
            "schema_id",
            "value",
            "blob_digest",
            "byte_count",
        ],
    )?;
    for field in ["codec", "codec_version"] {
        if payload[field].as_str().is_none_or(str::is_empty) {
            return Err(Error("INVALID_CHECK_RESULT"));
        }
    }
    if !payload["schema_id"].is_null() {
        asset::content_ref(
            payload["schema_id"]
                .as_str()
                .ok_or(Error("INVALID_CHECK_RESULT"))?,
            "contract",
        )?;
    }
    let count = worker::unsigned(
        payload["byte_count"]
            .as_str()
            .ok_or(Error("INVALID_CHECK_RESULT"))?,
    )?;
    if !payload["blob_digest"].is_null() {
        let hash = payload["blob_digest"]
            .as_str()
            .and_then(|text| text.strip_prefix("sha256:"))
            .ok_or(Error("INVALID_CHECK_RESULT"))?;
        if hash.len() != 64
            || !hash
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(Error("INVALID_CHECK_RESULT"));
        }
    }
    if !payload["value"].is_null() {
        value::validate(&payload["value"], limits)?;
    }
    if payload["codec"] == "json" && payload["codec_version"] == "1" {
        value::validate(&payload["value"], limits)?;
        if !payload["blob_digest"].is_null()
            || identity::canonical(&payload["value"], limits)?.len() as u64 != count
        {
            return Err(Error("INVALID_CHECK_RESULT"));
        }
    }
    if record["record_id"] != identity::content_id("result", &record["payload"], limits)? {
        return Err(Error("IDENTITY_MISMATCH"));
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum Predicate {
    ValueEquals {
        subject: String,
        expected: Value,
    },
    SubjectsEqual {
        left: String,
        right: String,
    },
    ValueTag {
        subject: String,
        tag: String,
    },
    IntegerSumAtMost {
        left: String,
        right: String,
        maximum: String,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckContract {
    pub kind: String,
    pub revision: String,
    pub subjects: Vec<String>,
    pub predicate: Predicate,
}

impl CheckContract {
    pub fn validate(&self, limits: Limits) -> Result<(), Error> {
        if !matches!(self.kind.as_str(), CONTRACT_KIND | CONTRACT_V2_KIND)
            || self.subjects.is_empty()
            || self.subjects.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(Error("INVALID_CHECK_CONTRACT"));
        }
        asset::identifier(&self.revision, limits)?;
        for name in &self.subjects {
            asset::identifier(name, limits)?;
        }
        let names = match &self.predicate {
            Predicate::ValueEquals { subject, expected } => {
                value::validate(expected, limits)?;
                vec![subject]
            }
            Predicate::SubjectsEqual { left, right } => {
                if left == right {
                    return Err(Error("INVALID_CHECK_SUBJECTS"));
                }
                vec![left, right]
            }
            Predicate::ValueTag { subject, tag } => {
                if !matches!(
                    tag.as_str(),
                    "null" | "bool" | "int" | "f64" | "text" | "bytes" | "list" | "map"
                ) {
                    return Err(Error("INVALID_CHECK_VALUE_TAG"));
                }
                vec![subject]
            }
            Predicate::IntegerSumAtMost {
                left,
                right,
                maximum,
            } => {
                if self.kind != CONTRACT_V2_KIND {
                    return Err(Error("UNSUPPORTED_CHECK_CONTRACT"));
                }
                if left == right {
                    return Err(Error("INVALID_CHECK_SUBJECTS"));
                }
                value::validate(&json!({"tag":"int","decimal":maximum}), limits)?;
                vec![left, right]
            }
        };
        if names.into_iter().collect::<BTreeSet<_>>() != self.subjects.iter().collect() {
            return Err(Error("INVALID_CHECK_SUBJECTS"));
        }
        identity::canonical(
            &serde_json::to_value(self).map_err(|_| Error("INVALID_CHECK_CONTRACT"))?,
            limits,
        )?;
        Ok(())
    }

    pub fn parse(payload: &Value, limits: Limits) -> Result<Self, Error> {
        identity::canonical(payload, limits)?;
        let contract: Self =
            serde_json::from_value(payload.clone()).map_err(|_| Error("INVALID_CHECK_CONTRACT"))?;
        contract.validate(limits)?;
        Ok(contract)
    }

    pub fn record(&self, limits: Limits) -> Result<Value, Error> {
        self.validate(limits)?;
        record(
            "contract",
            &serde_json::to_value(self).map_err(|_| Error("INVALID_CHECK_CONTRACT"))?,
            limits,
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Verdict {
    Pass,
    Fail,
    Error,
    NotRun,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckSubject {
    pub materialization_id: String,
    pub result_id: String,
}
impl CheckSubject {
    pub fn validate(&self) -> Result<(), Error> {
        asset::content_ref(&self.materialization_id, "materialization")?;
        asset::content_ref(&self.result_id, "result")
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EvaluationContext {
    pub profile_id: String,
    pub read_cut: String,
    pub evaluated_at_ms: String,
}
impl EvaluationContext {
    pub fn validate(&self) -> Result<(), Error> {
        asset::content_ref(&self.profile_id, "profile")?;
        if worker::unsigned(&self.read_cut)? == 0 {
            return Err(Error("INVALID_CHECK_EVIDENCE"));
        }
        worker::unsigned(&self.evaluated_at_ms)?;
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckEvidence {
    pub kind: String,
    pub contract_id: String,
    pub implementation_id: String,
    pub subjects: BTreeMap<String, CheckSubject>,
    pub context: EvaluationContext,
    pub sampling: String,
    pub verdict: Verdict,
}

impl CheckEvidence {
    pub fn validate(&self, limits: Limits) -> Result<(), Error> {
        if self.kind != EVIDENCE_KIND || self.subjects.is_empty() || self.sampling != "FULL" {
            return Err(Error("INVALID_CHECK_EVIDENCE"));
        }
        asset::content_ref(&self.contract_id, "contract")?;
        asset::content_ref(&self.implementation_id, "fingerprint")?;
        self.context.validate()?;
        for (name, subject) in &self.subjects {
            asset::identifier(name, limits)?;
            subject.validate()?;
        }
        identity::canonical(
            &serde_json::to_value(self).map_err(|_| Error("INVALID_CHECK_EVIDENCE"))?,
            limits,
        )?;
        Ok(())
    }

    pub fn parse(payload: &Value, limits: Limits) -> Result<Self, Error> {
        identity::canonical(payload, limits)?;
        let evidence: Self =
            serde_json::from_value(payload.clone()).map_err(|_| Error("INVALID_CHECK_EVIDENCE"))?;
        evidence.validate(limits)?;
        Ok(evidence)
    }

    pub fn record(&self, limits: Limits) -> Result<Value, Error> {
        self.validate(limits)?;
        record(
            "check",
            &serde_json::to_value(self).map_err(|_| Error("INVALID_CHECK_EVIDENCE"))?,
            limits,
        )
    }
}

fn record(domain: &str, payload: &Value, limits: Limits) -> Result<Value, Error> {
    let record = json!({"schema_version":1,"record_type":domain,
        "record_id":identity::content_id(domain,payload,limits)?,"payload":payload});
    identity::canonical(&record, limits)?;
    Ok(record)
}

pub fn validate_record(record: &Value, limits: Limits) -> Result<(), Error> {
    identity::canonical(record, limits)?;
    value::exact_fields(
        record.as_object().ok_or(Error("INVALID_CHECK_RECORD"))?,
        &["schema_version", "record_type", "record_id", "payload"],
    )?;
    if record["schema_version"] != 1 {
        return Err(Error("UNSUPPORTED_CHECK_CONTRACT"));
    }
    let domain = record["record_type"]
        .as_str()
        .ok_or(Error("INVALID_CHECK_RECORD"))?;
    match domain {
        "contract" => {
            CheckContract::parse(&record["payload"], limits)?;
        }
        "check" => {
            CheckEvidence::parse(&record["payload"], limits)?;
        }
        _ => return Err(Error("INVALID_CHECK_RECORD")),
    }
    if record["record_id"] != identity::content_id(domain, &record["payload"], limits)? {
        return Err(Error("IDENTITY_MISMATCH"));
    }
    Ok(())
}
