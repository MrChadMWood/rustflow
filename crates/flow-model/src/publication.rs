//! Retained native publication proposals/validation, never self-authorizing data.
use crate::{
    Error, Limits, asset,
    check::{CheckSubject, EvaluationContext},
    identity, value,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;

pub const VALIDATION_KIND: &str = "NATIVE_PUBLICATION_VALIDATION_V1";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum PublicationCandidate {
    #[serde(rename = "NATIVE_POLICY_ACTIVATION_CANDIDATE_V1")]
    PolicyActivation {
        workspace_id: String,
        incarnation: String,
        parent_event: String,
        policy_id: String,
        root_id: String,
    },
    #[serde(rename = "NATIVE_ASSET_PUBLICATION_CANDIDATE_V1")]
    Assets {
        workspace_id: String,
        incarnation: String,
        parent_event: String,
        policy_id: String,
        root_id: String,
        validation_id: String,
        put_materialization_ids: Vec<String>,
        remove_coordinate_ids: Vec<String>,
        write_coordinates: Vec<String>,
    },
}
fn event(domain: &str, id: &str) -> Result<(), Error> {
    if !identity::is_event_id(domain, id) {
        return Err(Error("INVALID_PUBLICATION_EVENT"));
    }
    Ok(())
}
fn refs(ids: &[String], domain: &str) -> Result<(), Error> {
    if ids.windows(2).any(|pair| pair[0] >= pair[1]) {
        return Err(Error("NONCANONICAL_PUBLICATION_SET"));
    }
    for id in ids {
        asset::content_ref(id, domain)?;
    }
    Ok(())
}

impl PublicationCandidate {
    pub fn workspace_id(&self) -> &str {
        match self {
            Self::PolicyActivation { workspace_id, .. } | Self::Assets { workspace_id, .. } => {
                workspace_id
            }
        }
    }
    pub fn incarnation(&self) -> &str {
        match self {
            Self::PolicyActivation { incarnation, .. } | Self::Assets { incarnation, .. } => {
                incarnation
            }
        }
    }
    pub fn parent_event(&self) -> &str {
        match self {
            Self::PolicyActivation { parent_event, .. } | Self::Assets { parent_event, .. } => {
                parent_event
            }
        }
    }
    pub fn policy_id(&self) -> &str {
        match self {
            Self::PolicyActivation { policy_id, .. } | Self::Assets { policy_id, .. } => policy_id,
        }
    }
    pub fn root_id(&self) -> &str {
        match self {
            Self::PolicyActivation { root_id, .. } | Self::Assets { root_id, .. } => root_id,
        }
    }
    pub fn validate(&self, limits: Limits) -> Result<(), Error> {
        identity::canonical(&serialized(self)?, limits)?;
        event("workspace", self.workspace_id())?;
        event("incarnation", self.incarnation())?;
        event("acceptance", self.parent_event())?;
        asset::content_ref(self.policy_id(), "policy")?;
        asset::content_ref(self.root_id(), "publication_root")?;
        if let Self::Assets {
            validation_id,
            put_materialization_ids,
            remove_coordinate_ids,
            write_coordinates,
            ..
        } = self
        {
            asset::content_ref(validation_id, "publication_validation")?;
            refs(put_materialization_ids, "materialization")?;
            refs(remove_coordinate_ids, "asset_coordinate")?;
            refs(write_coordinates, "asset_coordinate")?;
        }
        Ok(())
    }
    pub fn record(&self, limits: Limits) -> Result<Value, Error> {
        self.validate(limits)?;
        envelope("candidate", &serialized(self)?, limits)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequirementEvaluation {
    pub name: String,
    pub contract_id: String,
    pub subjects: BTreeMap<String, CheckSubject>,
    pub check_id: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublicationValidation {
    pub kind: String,
    pub root_id: String,
    pub parent_event: String,
    pub policy_id: String,
    pub request_digest: String,
    pub implementation_id: String,
    pub context: EvaluationContext,
    pub requirements: Vec<RequirementEvaluation>,
}
impl PublicationValidation {
    pub fn validate(&self, limits: Limits) -> Result<(), Error> {
        identity::canonical(&serialized(self)?, limits)?;
        if self.kind != VALIDATION_KIND {
            return Err(Error("UNSUPPORTED_PUBLICATION_VALIDATION"));
        }
        asset::content_ref(&self.root_id, "publication_root")?;
        event("acceptance", &self.parent_event)?;
        asset::content_ref(&self.policy_id, "policy")?;
        asset::content_ref(&self.implementation_id, "fingerprint")?;
        let hash = self
            .request_digest
            .strip_prefix("sha256:")
            .ok_or(Error("INVALID_PUBLICATION_REQUEST"))?;
        if hash.len() != 64
            || !hash
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(Error("INVALID_PUBLICATION_REQUEST"));
        }
        self.context.validate()?;
        let mut previous: Option<&str> = None;
        for requirement in &self.requirements {
            asset::identifier(&requirement.name, limits)?;
            if previous.is_some_and(|old| old >= requirement.name.as_str()) {
                return Err(Error("NONCANONICAL_PUBLICATION_REQUIREMENTS"));
            }
            previous = Some(&requirement.name);
            asset::content_ref(&requirement.check_id, "check")?;
            asset::content_ref(&requirement.contract_id, "contract")?;
            if requirement.subjects.is_empty() {
                return Err(Error("INVALID_CHECK_SUBJECTS"));
            }
            for (role, subject) in &requirement.subjects {
                asset::identifier(role, limits)?;
                subject.validate()?;
            }
        }
        Ok(())
    }
    pub fn record(&self, limits: Limits) -> Result<Value, Error> {
        self.validate(limits)?;
        envelope("publication_validation", &serialized(self)?, limits)
    }
}

fn serialized(value: &impl Serialize) -> Result<Value, Error> {
    serde_json::to_value(value).map_err(|_| Error("INVALID_PUBLICATION_RECORD"))
}
fn envelope(domain: &str, payload: &Value, limits: Limits) -> Result<Value, Error> {
    let record = json!({"schema_version":1,"record_type":domain,"record_id":identity::content_id(domain,payload,limits)?,"payload":payload});
    identity::canonical(&record, limits)?;
    Ok(record)
}
fn payload<T: serde::de::DeserializeOwned + Serialize>(
    record: &Value,
    domain: &str,
    limits: Limits,
) -> Result<T, Error> {
    identity::canonical(record, limits)?;
    value::exact_fields(
        record
            .as_object()
            .ok_or(Error("INVALID_PUBLICATION_RECORD"))?,
        &["schema_version", "record_type", "record_id", "payload"],
    )?;
    if record["schema_version"] != 1 || record["record_type"] != domain {
        return Err(Error("UNSUPPORTED_PUBLICATION_RECORD"));
    }
    if record["record_id"] != identity::content_id(domain, &record["payload"], limits)? {
        return Err(Error("IDENTITY_MISMATCH"));
    }
    let decoded: T = serde_json::from_value(record["payload"].clone())
        .map_err(|_| Error("INVALID_PUBLICATION_RECORD"))?;
    if serialized(&decoded)? != record["payload"] {
        return Err(Error("NONCANONICAL_PUBLICATION_RECORD"));
    }
    Ok(decoded)
}
pub fn parse_candidate(record: &Value, limits: Limits) -> Result<PublicationCandidate, Error> {
    let candidate: PublicationCandidate = payload(record, "candidate", limits)?;
    candidate.validate(limits)?;
    Ok(candidate)
}
pub fn parse_validation(record: &Value, limits: Limits) -> Result<PublicationValidation, Error> {
    let validation: PublicationValidation = payload(record, "publication_validation", limits)?;
    validation.validate(limits)?;
    Ok(validation)
}
