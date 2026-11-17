//! Complete workspace expansion contract and record grammar. Model construction
//! is not native publication testimony, slot ownership or dispatch permission.
use crate::{Error, Limits, asset, definition, identity, value, worker};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

pub const CANDIDATE_POLICY: &str = "COMPLETE_TASKDEF_NFC_PATH:1";
pub const GRAPH_POLICY: &str = "CONSERVATIVE_ORIGINAL_CANDIDATE_FAMILIES:1";
pub const DISPATCH_POLICY: &str = "DECLARED_PURE_OR_WORKFLOW_EXCLUSIVE:1";
pub const RESOURCE_POLICY: &str = "NATIVE_ACTIVE_RESERVATIONS:1";
pub const BINDING_POLICY: &str = "DEFER_CONTEXT_AND_SECRET:1";
pub const COHORT_KIND: &str = "WORKFLOW_KEYED_EXPANSION_COHORT:2";
pub const CUMULATIVE_GRAPH_POLICY: &str = "CONSERVATIVE_CUMULATIVE_ORIGINAL_CANDIDATE_FAMILIES:2";

#[path = "expansion_cohort.rs"]
mod cohort;
pub use cohort::{CohortGeneration, ExpansionAggregate, PriorSealReference};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkflowExpansionVersion {
    CompleteBatchV1,
    CohortV2,
}

pub struct WorkflowExpansionContract {
    payload: Value,
    contract_id: String,
    cohort: Option<cohort::CohortMetadata>,
}

/// Workspace-only successor meaning, fenced by a required store capability.
/// Standalone lf/1 expansion declarations retain their original schema.
pub struct WorkflowExpansionRecord {
    record: Value,
    version: WorkflowExpansionVersion,
}

/// Preserve the payload-read versus record-validation error boundary for stores.
#[derive(Debug)]
pub enum CanonicalExpansionError {
    Payload(Error),
    Record(Error),
}

impl WorkflowExpansionRecord {
    /// Validate a stored payload and its identity together. The bytes are still
    /// untrusted: canonical form, portable semantics and complete record bounds
    /// are checked here. This establishes no native publication authority.
    pub fn from_canonical_payload(
        body: &[u8],
        record_id: &str,
        limits: Limits,
    ) -> Result<(Self, WorkflowExpansionContract, usize), CanonicalExpansionError> {
        use CanonicalExpansionError::{Payload, Record};
        let payload = crate::json::parse(body, limits).map_err(Payload)?;
        let encoded = identity::CanonicalValue::new(&payload, limits).map_err(Payload)?;
        if encoded.as_bytes() != body
            || encoded.content_id("expansion").map_err(Payload)? != record_id
        {
            return Err(Record(Error("IDENTITY_MISMATCH")));
        }
        let record = serde_json::json!({"schema_version":1,"record_type":"expansion",
            "record_id":record_id,"payload":payload});
        // Counting applies the complete wrapper's depth/node/byte limits without
        // allocating another encoding. Payload and encoding cannot be supplied
        // independently by a caller.
        let bytes = identity::canonical_size(&record, limits).map_err(Record)?;
        let contract =
            WorkflowExpansionContract::parse_canonical(&record["payload"], limits, encoded)
                .map_err(Record)?;
        if contract.generation().is_some_and(|generation| {
            generation
                .prior_seals()
                .iter()
                .any(|prior| record_id == prior.seal_id())
        }) {
            return Err(Record(Error("INVALID_EXPANSION_CONTRACT")));
        }
        Ok((
            Self {
                record,
                version: contract.version(),
            },
            contract,
            bytes,
        ))
    }
    pub fn new(contract: &WorkflowExpansionContract, limits: Limits) -> Result<Self, Error> {
        let record = serde_json::json!({"schema_version":1,"record_type":"expansion",
            "record_id":identity::content_id("expansion", contract.payload(), limits)?,"payload":contract.payload()});
        // The closed typed contract already validated every semantic member.
        // Recheck this caller's complete record bounds and self-reference gate,
        // rather than serializing/parsing/copying the same contract again.
        identity::canonical(&record, limits)?;
        if contract.generation().is_some_and(|generation| {
            generation
                .prior_seals()
                .iter()
                .any(|prior| record["record_id"] == prior.seal_id())
        }) {
            return Err(Error("INVALID_EXPANSION_CONTRACT"));
        }
        Ok(Self {
            record,
            version: contract.version(),
        })
    }
    pub fn parse(record: &Value, limits: Limits) -> Result<Self, Error> {
        Self::parse_with_contract(record, limits).map(|(record, _)| record)
    }
    /// Preserve the actual portable contract when an immediate native consumer
    /// needs both views. This conveys no publication or physical authority.
    pub fn parse_with_contract(
        record: &Value,
        limits: Limits,
    ) -> Result<(Self, WorkflowExpansionContract), Error> {
        let contract = Self::validate_with_contract(record, limits)?;
        Ok((
            Self {
                record: record.clone(),
                version: contract.version(),
            },
            contract,
        ))
    }
    /// Validate the same portable meaning while retaining the caller's owned
    /// record without copying it. The contract keeps its independent payload
    /// owner. This conveys no native publication or physical authority.
    pub fn parse_owned_with_contract(
        record: Value,
        limits: Limits,
    ) -> Result<(Self, WorkflowExpansionContract), Error> {
        let contract = Self::validate_with_contract(&record, limits)?;
        Ok((
            Self {
                record,
                version: contract.version(),
            },
            contract,
        ))
    }
    fn validate_with_contract(
        record: &Value,
        limits: Limits,
    ) -> Result<WorkflowExpansionContract, Error> {
        identity::canonical(record, limits)?;
        fields(
            record,
            &["schema_version", "record_type", "record_id", "payload"],
        )?;
        if record["schema_version"] != 1 || record["record_type"] != "expansion" {
            return Err(Error("INVALID_EXPANSION_CONTRACT"));
        }
        let contract = WorkflowExpansionContract::parse(&record["payload"], limits)?;
        if record["record_id"] != identity::content_id("expansion", &record["payload"], limits)? {
            return Err(Error("IDENTITY_MISMATCH"));
        }
        if contract.generation().is_some_and(|generation| {
            generation
                .prior_seals()
                .iter()
                .any(|prior| record["record_id"] == prior.seal_id())
        }) {
            return Err(Error("INVALID_EXPANSION_CONTRACT"));
        }
        Ok(contract)
    }
    pub fn record(&self) -> &Value {
        &self.record
    }
    /// Return the original record owner, not proof of native authority.
    pub fn into_record(self) -> Value {
        self.record
    }
    pub fn version(&self) -> WorkflowExpansionVersion {
        self.version
    }
}

impl WorkflowExpansionContract {
    /// Closed, bounded wire candidate. All members validate before retaining a
    /// copy; only native authenticated preparation may supply its eventual seal.
    pub fn parse(payload: &Value, limits: Limits) -> Result<Self, Error> {
        let encoded = identity::CanonicalValue::new(payload, limits)?;
        Self::parse_canonical(payload, limits, encoded)
    }

    // Private: the encoding must have been constructed from this exact payload.
    fn parse_canonical(
        payload: &Value,
        limits: Limits,
        encoded: identity::CanonicalValue,
    ) -> Result<Self, Error> {
        // Keep legacy wrong-version/kind refusal ordering for V1-shaped inputs.
        // Only the explicit new version AND kind select the new closed fields.
        let is_cohort = payload.get("format_version").and_then(Value::as_u64) == Some(2)
            && payload.get("kind").and_then(Value::as_str) == Some(COHORT_KIND);
        let mut names = vec![
            "format_version",
            "kind",
            "workflow",
            "construction",
            "environment_id",
            "templates",
            "graph_envelope",
            "candidate_policy",
            "graph_policy",
            "dispatch_policy",
            "resource_policy",
            "binding_policy",
        ];
        if is_cohort {
            names.extend(["generation", "aggregate"]);
        }
        fields(payload, &names)?;
        let (kind, graph_policy) = if is_cohort {
            (COHORT_KIND, CUMULATIVE_GRAPH_POLICY)
        } else {
            ("WORKFLOW_KEYED_EXPANSION", GRAPH_POLICY)
        };
        if (!is_cohort && payload["format_version"] != 1)
            || payload["kind"] != kind
            || payload["candidate_policy"] != CANDIDATE_POLICY
            || payload["graph_policy"] != graph_policy
            || payload["dispatch_policy"] != DISPATCH_POLICY
            || payload["resource_policy"] != RESOURCE_POLICY
            || payload["binding_policy"] != BINDING_POLICY
        {
            return Err(Error("INVALID_EXPANSION_CONTRACT"));
        }
        let workflow = &payload["workflow"];
        fields(
            workflow,
            &[
                "workflow_id",
                "run_id",
                "plan_id",
                "committed_sequence",
                "workspace_id",
                "incarnation",
                "owner_generation",
                "profile_id",
            ],
        )?;
        for (field, domain) in [
            ("workflow_id", "command"),
            ("run_id", "run"),
            ("workspace_id", "workspace"),
            ("incarnation", "incarnation"),
        ] {
            event(&workflow[field], domain)?;
        }
        content(&workflow["plan_id"], "plan")?;
        content(&workflow["profile_id"], "profile")?;
        let workflow_sequence = unsigned(&workflow["committed_sequence"], true)?;
        unsigned(&workflow["owner_generation"], true)?;
        let construction = &payload["construction"];
        fields(
            construction,
            &[
                "intent_id",
                "request_digest",
                "committed_sequence",
                "definition_id",
                "source_map_id",
            ],
        )?;
        event(&construction["intent_id"], "command")?;
        if construction["intent_id"] == workflow["workflow_id"] {
            return Err(Error("INVALID_EXPANSION_CONTRACT"));
        }
        digest(&construction["request_digest"])?;
        content(&construction["definition_id"], "definition")?;
        content(&construction["source_map_id"], "source_map")?;
        if unsigned(&construction["committed_sequence"], true)? >= workflow_sequence {
            return Err(Error("INVALID_EXPANSION_CONTRACT"));
        }
        content(&payload["environment_id"], "environment")?;
        fields(&payload["graph_envelope"], &["nodes", "edges"])?;
        let nodes = unsigned(&payload["graph_envelope"]["nodes"], true)?;
        unsigned(&payload["graph_envelope"]["edges"], false)?;
        let mut previous: Option<&str> = None;
        let mut commands = BTreeSet::new();
        let mut discoveries = BTreeSet::new();
        let mut discovery_receipts = BTreeMap::new();
        let mut discovery_counts = BTreeMap::new();
        let mut candidates = 0u64;
        let templates = payload["templates"]
            .as_array()
            .ok_or(Error("INVALID_EXPANSION_CONTRACT"))?;
        if is_cohort && templates.is_empty() {
            return Err(Error("INVALID_EXPANSION_CONTRACT"));
        }
        for template in templates {
            fields(
                template,
                &[
                    "task_path",
                    "command_id",
                    "template_contract_id",
                    "binding_contract_id",
                    "discovery_intent",
                    "discovery_id",
                    "discovery_sequence",
                    "candidate_count",
                    "candidates_digest",
                    "known_inputs_digest",
                    "fixed_bindings_digest",
                    "input_provenance_digest",
                    "deferred_bindings_digest",
                ],
            )?;
            let path = text(&template["task_path"])?;
            if definition::normalized_task_path(path, limits)? != path
                || previous.is_some_and(|last| last >= path)
            {
                return Err(Error("INVALID_EXPANSION_CONTRACT"));
            }
            previous = Some(path);
            event(&template["command_id"], "command")?;
            event(&template["discovery_intent"], "command")?;
            if template["command_id"] == workflow["workflow_id"]
                || template["command_id"] == construction["intent_id"]
                || template["discovery_intent"] == workflow["workflow_id"]
                || template["discovery_intent"] == construction["intent_id"]
            {
                return Err(Error("INVALID_EXPANSION_CONTRACT"));
            }
            if !commands.insert(text(&template["command_id"])?) {
                return Err(Error("INVALID_EXPANSION_CONTRACT"));
            }
            discoveries.insert(text(&template["discovery_intent"])?);
            for field in ["template_contract_id", "binding_contract_id"] {
                content(&template[field], "contract")?;
            }
            content(&template["discovery_id"], "discovery")?;
            if unsigned(&template["discovery_sequence"], true)? <= workflow_sequence {
                return Err(Error("INVALID_EXPANSION_CONTRACT"));
            }
            let count = unsigned(&template["candidate_count"], false)?;
            let intent = text(&template["discovery_intent"])?;
            let id = text(&template["discovery_id"])?;
            let receipt = (id, text(&template["discovery_sequence"])?, count);
            if discovery_receipts
                .insert(intent, receipt)
                .is_some_and(|prior| prior != receipt)
                || discovery_counts
                    .insert(id, count)
                    .is_some_and(|prior| prior != count)
            {
                return Err(Error("INVALID_EXPANSION_CONTRACT"));
            }
            candidates = candidates
                .checked_add(count)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            for field in [
                "candidates_digest",
                "known_inputs_digest",
                "fixed_bindings_digest",
                "input_provenance_digest",
                "deferred_bindings_digest",
            ] {
                digest(&template[field])?;
            }
        }
        // Retained authored graph has at least one task even for no candidates.
        let authored_minimum = u64::try_from(templates.len())
            .map_err(|_| Error("RESOURCE_LIMIT"))?
            .max(1);
        if candidates
            .checked_add(authored_minimum)
            .ok_or(Error("RESOURCE_LIMIT"))?
            > nodes
            || !commands.is_disjoint(&discoveries)
        {
            return Err(Error("INVALID_EXPANSION_CONTRACT"));
        }
        let cohort = if is_cohort {
            Some(cohort::CohortMetadata::parse(
                payload,
                limits,
                candidates,
                authored_minimum,
                nodes,
            )?)
        } else {
            None
        };
        let contract_id = encoded.content_id("contract")?;
        drop(encoded);
        Ok(Self {
            payload: payload.clone(),
            contract_id,
            cohort,
        })
    }

    pub fn payload(&self) -> &Value {
        &self.payload
    }
    pub fn contract_id(&self) -> &str {
        &self.contract_id
    }
    pub fn version(&self) -> WorkflowExpansionVersion {
        if self.cohort.is_some() {
            WorkflowExpansionVersion::CohortV2
        } else {
            WorkflowExpansionVersion::CompleteBatchV1
        }
    }
    /// Parsed portable claims only, not authentication of a native plan/seal.
    pub fn generation(&self) -> Option<&CohortGeneration> {
        self.cohort.as_ref().map(|cohort| &cohort.generation)
    }
    /// Native cumulative inventory must be rederived from complete evidence.
    pub fn aggregate(&self) -> Option<&ExpansionAggregate> {
        self.cohort.as_ref().map(|cohort| &cohort.aggregate)
    }
}

fn fields(value: &Value, names: &[&str]) -> Result<(), Error> {
    value::exact_fields(
        value
            .as_object()
            .ok_or(Error("INVALID_EXPANSION_CONTRACT"))?,
        names,
    )
}
fn text(value: &Value) -> Result<&str, Error> {
    value.as_str().ok_or(Error("INVALID_EXPANSION_CONTRACT"))
}
fn event(value: &Value, domain: &str) -> Result<(), Error> {
    if !identity::is_event_id(domain, text(value)?) {
        return Err(Error("INVALID_EXPANSION_CONTRACT"));
    }
    Ok(())
}
fn content(value: &Value, domain: &str) -> Result<(), Error> {
    asset::content_ref(text(value)?, domain)
}
fn digest(value: &Value) -> Result<(), Error> {
    asset::content_ref(&format!("blob:{}", text(value)?), "blob")
}
fn unsigned(value: &Value, positive: bool) -> Result<u64, Error> {
    let n = worker::unsigned(text(value)?)?;
    if positive && n == 0 {
        return Err(Error("INVALID_EXPANSION_CONTRACT"));
    }
    Ok(n)
}
