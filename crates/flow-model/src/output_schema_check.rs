//! Bounded independent declarations over the top-level fields of a typed map.
use crate::{Error, Limits, asset, check, identity, value};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;

pub const KIND: &str = "NATIVE_CHECK_CONTRACT_V3";
pub const MAX_FIELDS: usize = 32;
pub const MAX_FIELD_BYTES: usize = 128;

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FieldType {
    Null,
    Bool,
    Int,
    #[serde(rename = "f64")]
    Float,
    Text,
    Bytes,
    List,
    Map,
}

impl FieldType {
    pub fn tag(self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::Bool => "bool",
            Self::Int => "int",
            Self::Float => "f64",
            Self::Text => "text",
            Self::Bytes => "bytes",
            Self::List => "list",
            Self::Map => "map",
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
enum Predicate {
    #[serde(rename = "REQUIRED_TYPED_FIELDS")]
    RequiredTypedFields {
        subject: String,
        fields: BTreeMap<String, FieldType>,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireSchema {
    kind: String,
    revision: String,
    subjects: [String; 1],
    predicate: Predicate,
}

/// A V3 schema admitted by [`Declaration::parse`]. Direct wire deserialization
/// and construction are not admission paths.
///
/// ```compile_fail,E0277
/// use flow_model::publication_policy::output_schema_check::OutputSchema;
/// let _: OutputSchema = serde_json::from_value(serde_json::json!({})).unwrap();
/// ```
///
/// ```compile_fail,E0423
/// use flow_model::publication_policy::output_schema_check::OutputSchema;
/// let _ = OutputSchema(panic!());
/// ```
#[derive(Debug, Serialize)]
#[serde(transparent)]
pub struct OutputSchema(WireSchema);

impl OutputSchema {
    fn parse(payload: &Value, limits: Limits) -> Result<Self, Error> {
        identity::canonical(payload, limits)?;
        let fields = payload["predicate"]["fields"]
            .as_object()
            .ok_or(Error("INVALID_CHECK_CONTRACT"))?;
        if fields.len() > MAX_FIELDS || fields.keys().any(|key| key.len() > MAX_FIELD_BYTES) {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if fields.is_empty() || fields.contains_key("") {
            return Err(Error("INVALID_CHECK_CONTRACT"));
        }
        let parsed =
            WireSchema::deserialize(payload).map_err(|_| Error("INVALID_CHECK_CONTRACT"))?;
        asset::identifier(&parsed.revision, limits)?;
        let Predicate::RequiredTypedFields { subject, .. } = &parsed.predicate;
        if subject != &parsed.subjects[0] {
            return Err(Error("INVALID_CHECK_SUBJECTS"));
        }
        asset::identifier(subject, limits)?;
        Ok(Self(parsed))
    }

    pub fn fields(&self) -> &BTreeMap<String, FieldType> {
        let Predicate::RequiredTypedFields { fields, .. } = &self.0.predicate;
        fields
    }

    /// Admission established the fixed shape and canonical identifiers. An
    /// evaluator can have a different structural budget: recheck the wire
    /// payload under it. Canonical identifiers are already NFC, and their
    /// individual byte lengths and one-node identifier checks fit if it does.
    pub fn validate_limits(&self, limits: Limits) -> Result<(), Error> {
        let payload = serde_json::to_value(self).map_err(|_| Error("INVALID_CHECK_CONTRACT"))?;
        identity::canonical(&payload, limits).map(|_| ())
    }
}

pub enum Declaration {
    Legacy(check::CheckContract),
    OutputSchema(OutputSchema),
}

impl Declaration {
    pub fn parse(payload: &Value, limits: Limits) -> Result<Self, Error> {
        if payload["kind"] == KIND {
            OutputSchema::parse(payload, limits).map(Self::OutputSchema)
        } else {
            check::CheckContract::parse(payload, limits).map(Self::Legacy)
        }
    }

    pub fn subjects(&self) -> &[String] {
        match self {
            Self::Legacy(contract) => &contract.subjects,
            Self::OutputSchema(contract) => &contract.0.subjects,
        }
    }

    pub fn record(&self, limits: Limits) -> Result<Value, Error> {
        match self {
            Self::Legacy(contract) => contract.record(limits),
            Self::OutputSchema(contract) => {
                let payload =
                    serde_json::to_value(contract).map_err(|_| Error("INVALID_CHECK_CONTRACT"))?;
                let record = json!({"schema_version":1,"record_type":"contract",
                    "record_id":identity::content_id("contract", &payload, limits)?,"payload":payload});
                identity::canonical(&record, limits)?;
                Ok(record)
            }
        }
    }
}

pub fn is_schema_contract(record: &Value) -> bool {
    record["record_type"] == "contract" && record["payload"]["kind"] == KIND
}

pub fn validate_record(record: &Value, limits: Limits) -> Result<(), Error> {
    if !is_schema_contract(record) {
        return check::validate_record(record, limits);
    }
    identity::canonical(record, limits)?;
    value::exact_fields(
        record.as_object().ok_or(Error("INVALID_CHECK_RECORD"))?,
        &["schema_version", "record_type", "record_id", "payload"],
    )?;
    if record["schema_version"] != 1 {
        return Err(Error("UNSUPPORTED_CHECK_CONTRACT"));
    }
    OutputSchema::parse(&record["payload"], limits)?;
    if record["record_id"] != identity::content_id("contract", &record["payload"], limits)? {
        return Err(Error("IDENTITY_MISMATCH"));
    }
    Ok(())
}
