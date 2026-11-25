//! Finite explicit publication-policy declarations, never activation authority.
use crate::{Error, Limits, asset, identity, release::AssetCoordinate};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

// Separate from the legacy check module so its source-bound identity is unchanged.
#[path = "output_schema_check.rs"]
pub mod output_schema_check;

pub const KIND: &str = "NATIVE_PUBLICATION_POLICY_V2";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PublicationMode {
    #[serde(rename = "NATIVE_JSON_RESULTS_V1")]
    NativeJsonResults,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AllowedProducer {
    pub asset_definition_id: String,
    pub producer_binding_id: String,
}

/// Stable policy authority is separate from exact execution provenance. The
/// ordinary rule requires a verified operator-trusted source run in the active
/// workspace/incarnation. Exact code/environment restrictions are opt-in pins.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "mode", deny_unknown_fields)]
pub enum ProducerEligibility {
    #[serde(rename = "AUTHORIZED_NATIVE_SOURCE_RUNS")]
    AuthorizedSourceRuns,
    #[serde(rename = "EXACT_PRODUCER_BINDINGS")]
    Exact {
        allowed_producers: Vec<AllowedProducer>,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublicationMember {
    pub coordinate: AssetCoordinate,
    pub producer_rule: ProducerEligibility,
}
impl PublicationMember {
    pub fn native_source_runs(coordinate: AssetCoordinate) -> Self {
        Self {
            coordinate,
            producer_rule: ProducerEligibility::AuthorizedSourceRuns,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckRequirement {
    pub name: String,
    pub contract_id: String,
    pub applies_to: Vec<String>,
    pub subjects: BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleaseGroup {
    pub name: String,
    pub members: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublicationPolicy {
    pub kind: String,
    pub revision: String,
    pub mode: PublicationMode,
    pub members: Vec<PublicationMember>,
    pub requirements: Vec<CheckRequirement>,
    pub release_groups: Vec<ReleaseGroup>,
}

fn refs(ids: &[String], members: &BTreeSet<String>) -> Result<(), Error> {
    if ids.is_empty() || ids.windows(2).any(|pair| pair[0] >= pair[1]) {
        return Err(Error("NONCANONICAL_PUBLICATION_MEMBERS"));
    }
    for id in ids {
        asset::content_ref(id, "asset_coordinate")?;
        if !members.contains(id) {
            return Err(Error("UNDECLARED_PUBLICATION_MEMBER"));
        }
    }
    Ok(())
}

impl PublicationPolicy {
    pub fn validate(&self, limits: Limits) -> Result<(), Error> {
        identity::canonical(
            &serde_json::to_value(self).map_err(|_| Error("INVALID_PUBLICATION_POLICY"))?,
            limits,
        )?;
        if self.kind != KIND {
            return Err(Error("UNSUPPORTED_PUBLICATION_POLICY"));
        }
        asset::identifier(&self.revision, limits)?;
        let mut members = BTreeSet::new();
        let mut previous: Option<String> = None;
        for member in &self.members {
            member.coordinate.validate(limits)?;
            let id = member.coordinate.id(limits)?;
            if previous.as_ref().is_some_and(|old| old >= &id) || !members.insert(id.clone()) {
                return Err(Error("NONCANONICAL_PUBLICATION_MEMBERS"));
            }
            previous = Some(id);
            if let ProducerEligibility::Exact { allowed_producers } = &member.producer_rule {
                if allowed_producers.is_empty()
                    || allowed_producers.windows(2).any(|pair| pair[0] >= pair[1])
                {
                    return Err(Error("NONCANONICAL_PUBLICATION_PRODUCERS"));
                }
                for producer in allowed_producers {
                    asset::content_ref(&producer.asset_definition_id, "asset_definition")?;
                    asset::content_ref(&producer.producer_binding_id, "producer_binding")?;
                }
            }
        }
        let mut previous: Option<&str> = None;
        for requirement in &self.requirements {
            asset::identifier(&requirement.name, limits)?;
            if previous.is_some_and(|old| old >= requirement.name.as_str()) {
                return Err(Error("NONCANONICAL_PUBLICATION_REQUIREMENTS"));
            }
            previous = Some(&requirement.name);
            asset::content_ref(&requirement.contract_id, "contract")?;
            refs(&requirement.applies_to, &members)?;
            if requirement.subjects.is_empty() {
                return Err(Error("INVALID_PUBLICATION_REQUIREMENT"));
            }
            let mut bound = BTreeSet::new();
            for (role, id) in &requirement.subjects {
                asset::identifier(role, limits)?;
                asset::content_ref(id, "asset_coordinate")?;
                if !members.contains(id) {
                    return Err(Error("UNDECLARED_PUBLICATION_MEMBER"));
                }
                bound.insert(id);
            }
            if requirement
                .applies_to
                .iter()
                .any(|owner| !bound.contains(owner))
            {
                return Err(Error("PUBLICATION_REQUIREMENT_OWNER_MISMATCH"));
            }
        }
        let mut previous: Option<&str> = None;
        for group in &self.release_groups {
            asset::identifier(&group.name, limits)?;
            if previous.is_some_and(|old| old >= group.name.as_str()) {
                return Err(Error("NONCANONICAL_PUBLICATION_GROUPS"));
            }
            previous = Some(&group.name);
            refs(&group.members, &members)?;
        }
        Ok(())
    }

    pub fn parse(payload: &Value, limits: Limits) -> Result<Self, Error> {
        identity::canonical(payload, limits)?;
        let policy: Self = serde_json::from_value(payload.clone())
            .map_err(|_| Error("INVALID_PUBLICATION_POLICY"))?;
        policy.validate(limits)?;
        if serde_json::to_value(&policy).map_err(|_| Error("INVALID_PUBLICATION_POLICY"))?
            != *payload
        {
            return Err(Error("NONCANONICAL_PUBLICATION_POLICY"));
        }
        Ok(policy)
    }

    pub fn record(&self, limits: Limits) -> Result<Value, Error> {
        self.validate(limits)?;
        let payload =
            serde_json::to_value(self).map_err(|_| Error("INVALID_PUBLICATION_POLICY"))?;
        let record = json!({"schema_version":1,"record_type":"policy","record_id":identity::content_id("policy",&payload,limits)?,"payload":payload});
        identity::canonical(&record, limits)?;
        Ok(record)
    }
}

pub fn parse_record(record: &Value, limits: Limits) -> Result<PublicationPolicy, Error> {
    identity::canonical(record, limits)?;
    crate::value::exact_fields(
        record
            .as_object()
            .ok_or(Error("INVALID_PUBLICATION_POLICY"))?,
        &["schema_version", "record_type", "record_id", "payload"],
    )?;
    if record["schema_version"] != 1 || record["record_type"] != "policy" {
        return Err(Error("UNSUPPORTED_PUBLICATION_POLICY"));
    }
    let policy = PublicationPolicy::parse(&record["payload"], limits)?;
    if record["record_id"] != identity::content_id("policy", &record["payload"], limits)? {
        return Err(Error("IDENTITY_MISMATCH"));
    }
    Ok(policy)
}
