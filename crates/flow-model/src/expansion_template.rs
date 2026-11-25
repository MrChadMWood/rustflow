//! Pure template/discovery binding. Neither projection nor a contract hash is a
//! child instance, effect-isolation proof, durable expansion seal or launch permit.
use crate::{
    Error, asset, asset_graph, discovery::KeyedDiscovery, expansion::KeyedRowContract, identity,
    profile::OperationalProfile, task_context, workflow,
};
use serde_json::{Value, json};

#[cfg(test)]
#[path = "definition_admission_controls.rs"]
mod definition_admission_controls;

/// Positive content identity of the fixed `definition` member of an immutable
/// construction owner. This is not schema, graph or native publication authority.
/// No record ID, mutable Value or caller-asserted positive can construct it.
pub struct ConstructionDefinitionIdentity {
    _owner: std::sync::Arc<Value>,
    // Address of the fixed member in the retained Arc tree, never dereferenced.
    // It cannot move or be mutated while this positive retains that owner.
    member: usize,
    limits: crate::Limits,
}

impl ConstructionDefinitionIdentity {
    /// Execute the ordinary construction identity encoder/hash/comparison once.
    /// A mismatch is distinct from an encoder error so the native caller retains
    /// its CORRUPT_STORE mapping. Small positives keep the ordinary later path.
    pub fn verify(
        owner: &std::sync::Arc<Value>,
        limits: crate::Limits,
    ) -> Result<(bool, Option<Self>), Error> {
        let definition = &owner["definition"];
        let body = identity::CanonicalValue::new(&definition["payload"], limits)?;
        if definition["record_id"] != body.content_id("definition")? {
            return Ok((false, None));
        }
        let member = definition as *const Value as usize;
        let witness = (body.as_bytes().len() >= Self::HANDOFF_WORK).then(|| Self {
            _owner: std::sync::Arc::clone(owner),
            member,
            limits,
        });
        Ok((true, witness))
    }

    // Fixed work proxy for the Arc clone/drop, local Option/token moves and
    // constant owner/member/four-limit guard. Never exceed the successful
    // identity encoding actually replaced; smaller encodings retain that path.
    // Source-bound subtotal277 + padding43: see
    // ownlogs/management-20261111/definition-identity-handoff-02-work-bound.md.
    pub(crate) const HANDOFF_WORK: usize = 320;

    pub(crate) fn matches(&self, definition: &Value, limits: crate::Limits) -> bool {
        definition as *const Value as usize == self.member
            && self.limits.bytes == limits.bytes
            && self.limits.depth == limits.depth
            && self.limits.nodes == limits.nodes
            && self.limits.integer_digits == limits.integer_digits
    }
}

pub(crate) fn require_definition_identity(
    definition: &Value,
    p: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    let body = identity::CanonicalValue::new(&definition["payload"], p.limits)?;
    charge(body.as_bytes().len())?;
    if definition["record_id"] != body.content_id("definition")? {
        return Err(Error("EXPANSION_DEFINITION_MISMATCH"));
    }
    Ok(())
}

fn admit_definition(
    definition: &Value,
    profile: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    let payload = canonical_definition_payload(definition, profile.limits, charge)?;
    workflow::validate_definition(definition, profile)?;
    if definition["record_id"] != payload.content_id("definition")? {
        return Err(Error("EXPANSION_DEFINITION_MISMATCH"));
    }
    Ok(())
}

// Encoding/bounds only, not Definition schema or graph admission. The closed
// envelope adds four nodes and one depth level to the payload. Canonicalize the
// actual small header separately so the payload need not be encoded twice.
fn canonical_definition_payload(
    definition: &Value,
    limits: crate::Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<identity::CanonicalValue, Error> {
    limits.validate()?;
    let fields = definition.as_object().ok_or(Error("INVALID_RECORD"))?;
    crate::value::exact_fields(
        fields,
        &["schema_version", "record_type", "record_id", "payload"],
    )?;
    let schema = fields
        .get("schema_version")
        .ok_or(Error("INVALID_RECORD"))?;
    let kind = fields.get("record_type").ok_or(Error("INVALID_RECORD"))?;
    let id = fields.get("record_id").ok_or(Error("INVALID_RECORD"))?;
    let payload = fields.get("payload").ok_or(Error("INVALID_RECORD"))?;
    if schema != &json!(1) || kind != "definition" || !id.is_string() {
        return Err(Error("INVALID_RECORD"));
    }
    let placeholder = Value::Null;
    let header = identity::CanonicalValue::from_object(
        &[
            ("schema_version", schema),
            ("record_type", kind),
            ("record_id", id),
            ("payload", &placeholder),
        ],
        limits,
    )?;
    charge(header.as_bytes().len())?;
    let overhead = header
        .as_bytes()
        .len()
        .checked_sub(4)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let positive = |value: Option<usize>| value.filter(|n| *n > 0).ok_or(Error("RESOURCE_LIMIT"));
    let payload_limits = crate::Limits {
        bytes: positive(limits.bytes.checked_sub(overhead))?,
        nodes: positive(limits.nodes.checked_sub(4))?,
        depth: positive(limits.depth.checked_sub(1))?,
        integer_digits: limits.integer_digits,
    };
    let encoded = identity::CanonicalValue::new(payload, payload_limits)?;
    charge(encoded.as_bytes().len())?;
    charge(1)?;
    overhead
        .checked_add(encoded.as_bytes().len())
        .filter(|bytes| *bytes <= limits.bytes)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    Ok(encoded)
}

/// One completely admitted immutable Definition/profile borrow. This permits
/// model computation reuse only, not publication, freshness or execution.
/// No alternate Definition or profile can be supplied through this handle.
pub struct ValidatedExpansionDefinition<'a> {
    definition: &'a Value,
    profile: &'a OperationalProfile,
}

impl<'a> ValidatedExpansionDefinition<'a> {
    /// The static generation constructor already admitted the complete record,
    /// graph, identity and every declaration under this exact owned profile.
    pub fn from_generation(plan: &'a crate::keyed_expansions::GenerationReadiness) -> Self {
        Self {
            definition: plan.definition(),
            profile: plan.profile(),
        }
    }
    pub fn new_with_meter(
        definition: &'a Value,
        profile: &'a OperationalProfile,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        charge(1)?;
        admit_definition(definition, profile, charge)?;
        Ok(Self {
            definition,
            profile,
        })
    }

    pub fn template(
        &self,
        path: &str,
        inputs: &[String],
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<KeyedTemplate, Error> {
        charge(1)?;
        KeyedTemplate::from_admitted(self.definition, path, inputs, self.profile, charge)
    }

    /// Retain the exact immutable admission profile for compositional candidates.
    pub fn template_admitted(
        &self,
        path: &str,
        inputs: &[String],
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<AdmittedKeyedTemplate<'a>, Error> {
        Ok(AdmittedKeyedTemplate {
            template: self.template(path, inputs, charge)?,
            definition: self.definition,
            profile: self.profile,
        })
    }

    pub fn composed(
        &self,
        templates: &[(&KeyedTemplate, u64)],
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<GraphEnvelope, Error> {
        charge(1)?;
        if templates.len() > self.profile.limit("graph_nodes")? {
            return Err(Error("RESOURCE_LIMIT"));
        }
        GraphEnvelope::from_admitted(self.definition, templates, self.profile, charge)
    }
}

pub struct KeyedTemplate {
    payload: Value,
    contract_id: String,
    task: Vec<u8>,
    source_limits: crate::Limits,
    task_path: String,
    bindings_range: std::ops::Range<usize>,
    path_range: std::ops::Range<usize>,
    unchanged_nodes: usize,
    unchanged_depth: usize,
    existing_paths: std::collections::BTreeSet<String>,
    binding_bytes: usize,
    rows: KeyedRowContract,
    base_tasks: u64,
    base_edges: u64,
    incident_edges: u64,
    logical_nodes: u64,
    logical_edges: u64,
    asset_reads: u64,
}

// Fixed source-operation proxy, not bytes of storage or CPU instructions. Covers
// the optional range peek, endpoint/owner-length reads, ordered bounds checks,
// subtraction/cutoff, result/argument moves and debit dispatch (<=24 units), with
// eight units padding. Small/missing/invalid ranges retain the real old encoder.
const CAPTURED_BINDINGS_LENGTH_WORK: usize = 32;

fn captured_bindings_len(range: Option<&std::ops::Range<usize>>, task_len: usize) -> Option<usize> {
    let range = range?;
    if range.start > range.end || range.end > task_len {
        return None;
    }
    let len = range.end - range.start;
    (len >= CAPTURED_BINDINGS_LENGTH_WORK).then_some(len)
}

fn bindings_length(
    task: &Value,
    limits: crate::Limits,
    range: Option<&std::ops::Range<usize>>,
    task_len: usize,
) -> Result<(usize, usize), Error> {
    // Only called with metadata from the complete successful CURRENT TaskDef
    // encoder, on this same immutable task. Its node/depth/byte admission is
    // stronger than standalone bindings admission; number validation is identical.
    // No declared length, other owner or historical profile is consulted.
    if let Some(len) = captured_bindings_len(range, task_len) {
        Ok((len, CAPTURED_BINDINGS_LENGTH_WORK))
    } else {
        let len = identity::canonical(&task["bindings"], limits)?.len();
        Ok((len, len))
    }
}

pub(crate) struct TemplateInputs {
    names: Vec<String>,
    graph: asset_graph::AssetGraph,
    managed: Vec<asset::AssetDeclaration>,
    asset_reads: u64,
}

/// Shared literal-slot and native-asset policy, without recursively validating
/// the entire Definition. Callers own complete graph/record admission.
pub(crate) fn validate_input_slots(
    definition: &Value,
    path: &str,
    inputs: &[String],
    p: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<TemplateInputs, Error> {
    let task = task_context::select_task(definition, path, p.limits)?;
    validate_selected_input_slots(definition, task, path, inputs, p, charge)
}

// Closed callers: the selecting wrapper above and the constructor immediately
// after its own identical selection. Both retain the exact immutable Definition,
// task, path and profile; no callback or mutation intervenes before this helper.
fn validate_selected_input_slots(
    definition: &Value,
    task: &Value,
    path: &str,
    inputs: &[String],
    p: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<TemplateInputs, Error> {
    let mut names = identity::normalized_identifiers(inputs, p.limits)?;
    if names != inputs {
        return Err(Error("NONCANONICAL_EXPANSION_INPUT"));
    }
    names.sort();
    for name in &names {
        charge(name.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
        if task["bindings"]
            .get(name)
            .is_none_or(|binding| binding["kind"] != "literal")
        {
            return Err(Error("EXPANSION_LITERAL_INPUT_REQUIRED"));
        }
    }
    let graph = asset_graph::AssetGraph::parse(&definition["payload"], p)?.unwrap_or_default();
    let mut asset_reads = 0u64;
    for read in &graph.reads {
        charge(1)?;
        if read.task_path == path && names.binary_search(&read.input_name).is_ok() {
            return Err(Error("EXPANSION_ASSET_INPUT_REQUIRES_MAPPING"));
        }
        if read.task_path == path {
            asset_reads = asset_reads.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        }
    }
    let managed = asset::declarations(&definition["payload"], p.limits)?;
    for declaration in &managed {
        charge(1)?;
        if declaration.task_path == path {
            return Err(Error("EXPANSION_ASSET_OUTPUT_REQUIRES_COORDINATE"));
        }
    }
    Ok(TemplateInputs {
        names,
        graph,
        managed,
        asset_reads,
    })
}

/// Conservative single-template task-graph envelope, not a constructed graph.
/// Retains every authored task/edge and adds one task plus copies of all incident
/// edges per candidate. No replacement, join, reservation or launch is inferred.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TaskGraphEnvelope {
    pub tasks: u64,
    pub edges: u64,
}

/// Joined task/asset capacity for one template; no constructed topology or permit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GraphEnvelope {
    pub nodes: u64,
    pub edges: u64,
}

impl GraphEnvelope {
    /// Conservative composition over distinct templates from one Definition.
    /// Each authored edge includes every pair of original/candidate endpoints;
    /// this bounds capacity without specifying a runnable mapped-join relation.
    pub fn composed(
        definition: &Value,
        templates: &[(&KeyedTemplate, u64)],
        p: &OperationalProfile,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        charge(1)?;
        if templates.len() > p.limit("graph_nodes")? {
            return Err(Error("RESOURCE_LIMIT"));
        }
        admit_definition(definition, p, charge)?;
        Self::from_admitted(definition, templates, p, charge)
    }

    fn from_admitted(
        definition: &Value,
        templates: &[(&KeyedTemplate, u64)],
        p: &OperationalProfile,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        let payload = &definition["payload"];
        let mut families = std::collections::BTreeMap::new();
        let mut nodes = u64::try_from(
            payload["tasks"]
                .as_array()
                .ok_or(Error("INVALID_RECORD"))?
                .len(),
        )
        .map_err(|_| Error("RESOURCE_LIMIT"))?;
        for (template, count) in templates {
            charge(1)?;
            if template.payload["definition_id"] != definition["record_id"] {
                return Err(Error("EXPANSION_DEFINITION_MISMATCH"));
            }
            if template.payload["profile_id"] != p.profile_id {
                return Err(Error("EXPANSION_PROFILE_MISMATCH"));
            }
            let path = template.task_path.as_str();
            charge(path.len())?;
            let multiplicity = count.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
            if families.insert(path, multiplicity).is_some() {
                return Err(Error("DUPLICATE_EXPANSION_TEMPLATE"));
            }
            nodes = nodes.checked_add(*count).ok_or(Error("RESOURCE_LIMIT"))?;
        }
        let mut edges = 0u64;
        for edge in payload["edges"].as_array().ok_or(Error("INVALID_RECORD"))? {
            charge(1)?;
            let from = edge["from_task"].as_str().ok_or(Error("INVALID_RECORD"))?;
            let to = edge["to_task"].as_str().ok_or(Error("INVALID_RECORD"))?;
            let copies = families
                .get(from)
                .copied()
                .unwrap_or(1u64)
                .checked_mul(families.get(to).copied().unwrap_or(1u64))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            edges = edges.checked_add(copies).ok_or(Error("RESOURCE_LIMIT"))?;
        }
        let graph = asset_graph::AssetGraph::parse(payload, p)?.unwrap_or_default();
        let managed = asset::declarations(payload, p.limits)?;
        charge(
            graph
                .views
                .len()
                .checked_add(1)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        let (logical_nodes, logical_edges) = graph.logical_size(managed.len())?;
        nodes = nodes
            .checked_add(u64::try_from(logical_nodes).map_err(|_| Error("RESOURCE_LIMIT"))?)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        edges = edges
            .checked_add(u64::try_from(logical_edges).map_err(|_| Error("RESOURCE_LIMIT"))?)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        for read in &graph.reads {
            charge(1)?;
            // The original declared read is already in logical_edges.
            let added = families.get(read.task_path.as_str()).copied().unwrap_or(1) - 1;
            edges = edges.checked_add(added).ok_or(Error("RESOURCE_LIMIT"))?;
        }
        if nodes > u64::try_from(p.limit("graph_nodes")?).map_err(|_| Error("RESOURCE_LIMIT"))?
            || edges
                > u64::try_from(p.limit("graph_edges")?).map_err(|_| Error("RESOURCE_LIMIT"))?
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        Ok(Self { nodes, edges })
    }
}

pub struct ProjectedBindings {
    key: Vec<u8>,
    bindings: Value,
}

/// A complete, bounded TaskDef candidate, not an authenticated child command or
/// execution permit. Fixed dependency/effect authority remains a Store concern.
pub struct ValidatedTaskCandidate {
    task: Value,
    canonical: Vec<u8>,
    key: Vec<u8>,
}

/// An owned template plus non-owning, exact Definition and admission profile.
/// Only complete Definition admission can construct this handle.
pub struct AdmittedKeyedTemplate<'a> {
    template: KeyedTemplate,
    definition: &'a Value,
    profile: &'a OperationalProfile,
}

impl AdmittedKeyedTemplate<'_> {
    pub fn template(&self) -> &KeyedTemplate {
        &self.template
    }

    /// Borrow static task data already selected during complete template admission.
    /// Only the exact immutable Definition, path and profile reuse that selection;
    /// other offers execute ordinary validation under their own current limits.
    /// This provides no native publication, producer or freshness authority.
    pub fn task_for<'s>(
        &'s self,
        offered_definition: &'s Value,
        path: &str,
        offered_profile: &OperationalProfile,
    ) -> Result<&'s Value, Error> {
        if std::ptr::eq(offered_definition, self.definition)
            && std::ptr::eq(offered_profile, self.profile)
            && path == self.template.task_path
        {
            // from_admitted completed the original full selector on these exact
            // immutable inputs before this handle was constructed. Retain its
            // bounded linear lookup, without a second canonical/schema/hash pass.
            offered_definition["payload"]["tasks"]
                .as_array()
                .ok_or(Error("INVALID_RECORD"))?
                .iter()
                .find(|task| task["path"] == path)
                .ok_or(Error("TASK_NOT_FOUND"))
        } else {
            task_context::select_task(offered_definition, path, offered_profile.limits)
        }
    }

    pub fn into_template(self) -> KeyedTemplate {
        self.template
    }

    pub fn candidate_view(
        &self,
        row: &Value,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<ValidatedTaskCandidateView<'_>, Error> {
        let t = &self.template;
        let (projected, path, bindings, path_bytes, bytes) =
            t.candidate_parts(row, self.profile, charge)?;
        // The old gate covered BOTH whole-task copy and aggregate encoding.
        // Neither occurs here: only changed-field storage and fixed splice
        // metadata are retained. Row/binding admission above remains unchanged.
        charge(
            bindings
                .len()
                .checked_add(path_bytes.len())
                .and_then(|n| n.checked_add(5))
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        let stats = crate::json::inspect(&bindings, self.profile.limits)?;
        let nodes = t
            .unchanged_nodes
            .checked_add(stats.nodes())
            .and_then(|n| n.checked_add(1))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let depth = t
            .unchanged_depth
            .max(
                stats
                    .max_depth()
                    .checked_add(1)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )
            .max(1);
        if nodes > self.profile.limits.nodes || depth > self.profile.limits.depth {
            return Err(Error("RESOURCE_LIMIT"));
        }
        // No new schema grammar: Definition admission ran the same shipped
        // TaskDef schema and supported-task predicates as the owned route.
        // The root member set, binding names/kinds and all supported predicates
        // are unchanged. The schema's Value reference delegates to the same
        // value validator already run by rows.prepare; it does not traverse
        // tagged data using the schema helper budget. Generated path admission
        // is shared with the owned route. Thus the TaskDef schema helper work
        // is unchanged and bounded by its enclosing Definition admission.
        drop(path);
        Ok(ValidatedTaskCandidateView {
            template: t,
            profile: self.profile,
            key: projected.key,
            bindings,
            path: path_bytes,
            bytes,
        })
    }
}

/// Fully validated canonical DATA, not a child allocation or execution permit.
/// Unchanged canonical TaskDef ranges remain borrowed from the template owner.
pub struct ValidatedTaskCandidateView<'a> {
    template: &'a KeyedTemplate,
    profile: &'a OperationalProfile,
    key: Vec<u8>,
    bindings: Vec<u8>,
    path: Vec<u8>,
    bytes: usize,
}

impl ValidatedTaskCandidateView<'_> {
    pub fn canonical_key(&self) -> &[u8] {
        &self.key
    }

    pub fn canonical_len(&self) -> usize {
        self.bytes
    }

    pub fn visit_canonical_bytes(
        &self,
        mut visit: impl FnMut(&[u8]) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let t = self.template;
        // Canonical root ordering places bindings before path. Root value
        // replacement leaves all names, punctuation and other fields intact.
        visit(&t.task[..t.bindings_range.start])?;
        visit(&self.bindings)?;
        visit(&t.task[t.bindings_range.end..t.path_range.start])?;
        visit(&self.path)?;
        visit(&t.task[t.path_range.end..])
    }

    pub fn equals_canonical(&self, raw: &[u8]) -> bool {
        if raw.len() != self.bytes {
            return false;
        }
        let mut at = 0;
        let mut equal = true;
        // All ranges and total length were checked before this view escaped.
        let result = self.visit_canonical_bytes(|part| {
            equal &= raw.get(at..at + part.len()) == Some(part);
            at += part.len();
            Ok(())
        });
        result.is_ok() && equal && at == raw.len()
    }

    /// Explicitly emit and parse already validated DATA. No retained lazy cache.
    pub fn materialize_task(
        &self,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Value, Error> {
        // Cover emission and parsing separately, before either proportional owner.
        charge(self.bytes.checked_mul(2).ok_or(Error("RESOURCE_LIMIT"))?)?;
        let mut raw = Vec::with_capacity(self.bytes);
        self.visit_canonical_bytes(|part| {
            raw.extend_from_slice(part);
            Ok(())
        })?;
        crate::json::parse(&raw, self.profile.limits)
    }
}
impl ValidatedTaskCandidate {
    pub fn task(&self) -> &Value {
        &self.task
    }
    pub fn canonical_bytes(&self) -> &[u8] {
        &self.canonical
    }
    pub fn canonical_key(&self) -> &[u8] {
        &self.key
    }
}
impl ProjectedBindings {
    pub fn canonical_key(&self) -> &[u8] {
        &self.key
    }
    pub fn bindings(&self) -> &Value {
        &self.bindings
    }
}

pub struct TemplateDiscoveryBinding {
    payload: Value,
    contract_id: String,
}
impl TemplateDiscoveryBinding {
    pub fn payload(&self) -> &Value {
        &self.payload
    }
    pub fn contract_id(&self) -> &str {
        &self.contract_id
    }
}

type CandidateParts = (ProjectedBindings, Value, Vec<u8>, Vec<u8>, usize);

impl KeyedTemplate {
    pub fn new(
        definition: &Value,
        path: &str,
        inputs: &[String],
        p: &OperationalProfile,
    ) -> Result<Self, Error> {
        Self::new_with_meter(definition, path, inputs, p, &mut |_| Ok(()))
    }

    pub fn new_with_meter(
        definition: &Value,
        path: &str,
        inputs: &[String],
        p: &OperationalProfile,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        charge(1)?;
        // Canonicalization is bounded by existing document limits. Charge its
        // exact bytes before graph/schema validation or retaining any copies.
        admit_definition(definition, p, charge)?;
        Self::from_admitted(definition, path, inputs, p, charge)
    }

    fn from_admitted(
        definition: &Value,
        path: &str,
        inputs: &[String],
        p: &OperationalProfile,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        Self::from_admitted_with_binding_length(
            definition,
            path,
            inputs,
            p,
            charge,
            bindings_length,
        )
    }

    // Private choice permits a test oracle that actually executes the removed
    // encoder, with all other constructor operations and checkpoints unchanged.
    fn from_admitted_with_binding_length(
        definition: &Value,
        path: &str,
        inputs: &[String],
        p: &OperationalProfile,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
        length: impl FnOnce(
            &Value,
            crate::Limits,
            Option<&std::ops::Range<usize>>,
            usize,
        ) -> Result<(usize, usize), Error>,
    ) -> Result<Self, Error> {
        let task = task_context::select_task(definition, path, p.limits)?;
        let TemplateInputs {
            names,
            graph,
            managed,
            asset_reads,
        } = validate_selected_input_slots(definition, task, path, inputs, p, charge)?;
        charge(
            graph
                .views
                .len()
                .checked_add(1)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        let (logical_nodes, logical_edges) = graph.logical_size(managed.len())?;
        let logical_nodes = u64::try_from(logical_nodes).map_err(|_| Error("RESOURCE_LIMIT"))?;
        let logical_edges = u64::try_from(logical_edges).map_err(|_| Error("RESOURCE_LIMIT"))?;
        let (task_bytes, layout) =
            identity::canonical_with_root_layout(task, p.limits, ["bindings", "path"])?;
        charge(task_bytes.len())?;
        let payload = json!({"format_version":1,"kind":"KEYED_TEMPLATE_BINDING",
            "definition_id":definition["record_id"],"task_path":path,"task_digest":identity::blob_digest(&task_bytes),
            "input_names":names,"binding_mode":"REPLACE_LITERAL_VALUES:1",
            "effect_declaration":task["effect_contract"],"profile_id":p.profile_id});
        let contract_id = identity::content_id("contract", &payload, p.limits)?;
        let (binding_bytes, binding_work) =
            length(task, p.limits, layout.ranges[0].as_ref(), task_bytes.len())?;
        charge(binding_work)?;
        let rows = KeyedRowContract::with_value_limits(
            &names,
            p.limit("map_key_bytes")?,
            p.limits,
            crate::Limits {
                bytes: p.limits.bytes.min(p.limit("inline_value_bytes")?),
                ..p.limits
            },
        )?;
        let mut existing_paths = std::collections::BTreeSet::new();
        for source in definition["payload"]["tasks"]
            .as_array()
            .ok_or(Error("INVALID_RECORD"))?
        {
            let path = source["path"].as_str().ok_or(Error("INVALID_RECORD"))?;
            charge(path.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
            existing_paths.insert(crate::definition::normalized_task_path(path, p.limits)?);
        }
        let edges = definition["payload"]["edges"]
            .as_array()
            .ok_or(Error("INVALID_RECORD"))?;
        let mut incident_edges = 0u64;
        for edge in edges {
            charge(1)?;
            if edge["from_task"] == path || edge["to_task"] == path {
                incident_edges = incident_edges
                    .checked_add(1)
                    .ok_or(Error("RESOURCE_LIMIT"))?;
            }
        }
        let base_tasks =
            u64::try_from(existing_paths.len()).map_err(|_| Error("RESOURCE_LIMIT"))?;
        let base_edges = u64::try_from(edges.len()).map_err(|_| Error("RESOURCE_LIMIT"))?;
        // This wire replaces the former whole TaskDef clone, not a memo beside
        // it. Layout came from the existing digest encoder walk above: no added
        // wire parse, root traversal or subtree inspections remain to debit.
        let [Some(bindings_range), Some(path_range)] = layout.ranges else {
            return Err(Error("INVALID_RECORD"));
        };
        if bindings_range.end > path_range.start {
            return Err(Error("INVALID_RECORD"));
        }
        Ok(Self {
            payload,
            contract_id,
            task: task_bytes,
            source_limits: p.limits,
            task_path: task["path"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?
                .to_owned(),
            bindings_range,
            path_range,
            unchanged_nodes: layout.unchanged_nodes,
            unchanged_depth: layout.unchanged_depth,
            existing_paths,
            binding_bytes,
            rows,
            base_tasks,
            base_edges,
            incident_edges,
            logical_nodes,
            logical_edges,
            asset_reads,
        })
    }

    /// Preflight the whole single-template envelope before candidate streaming.
    /// Authored graph validation has already authenticated these counts. Asset
    /// graph limits remain separate, as in ordinary Definition validation.
    pub fn task_graph_envelope(
        &self,
        candidates: u64,
        p: &OperationalProfile,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<TaskGraphEnvelope, Error> {
        charge(1)?;
        if self.payload["profile_id"] != p.profile_id {
            return Err(Error("EXPANSION_PROFILE_MISMATCH"));
        }
        let tasks = self
            .base_tasks
            .checked_add(candidates)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let edges = candidates
            .checked_mul(self.incident_edges)
            .and_then(|n| self.base_edges.checked_add(n))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if tasks > u64::try_from(p.limit("graph_nodes")?).map_err(|_| Error("RESOURCE_LIMIT"))?
            || edges
                > u64::try_from(p.limit("graph_edges")?).map_err(|_| Error("RESOURCE_LIMIT"))?
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        Ok(TaskGraphEnvelope { tasks, edges })
    }

    /// Shares ordinary asset admission's logical contribution formula. Unlike
    /// legacy authored validation, expansion counts managed-only declarations
    /// even when the optional asset_graph member is absent.
    /// Fixed asset vertices are shared; each candidate adds its declared reads.
    /// Managed outputs on this template are still rejected at construction.
    pub fn graph_envelope(
        &self,
        candidates: u64,
        p: &OperationalProfile,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<GraphEnvelope, Error> {
        let tasks = self.task_graph_envelope(candidates, p, charge)?;
        charge(1)?;
        let nodes = tasks
            .tasks
            .checked_add(self.logical_nodes)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let edges = candidates
            .checked_mul(self.asset_reads)
            .and_then(|n| n.checked_add(self.logical_edges))
            .and_then(|n| n.checked_add(tasks.edges))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if nodes > u64::try_from(p.limit("graph_nodes")?).map_err(|_| Error("RESOURCE_LIMIT"))?
            || edges
                > u64::try_from(p.limit("graph_edges")?).map_err(|_| Error("RESOURCE_LIMIT"))?
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        Ok(GraphEnvelope { nodes, edges })
    }

    pub fn contract_id(&self) -> &str {
        &self.contract_id
    }
    pub fn payload(&self) -> &Value {
        &self.payload
    }
    /// Pins the existing declaration; it does not attest purity, disjointness,
    /// credentials, quiescence or a durable resource/effect reservation.
    pub fn effect_declaration(&self) -> &Value {
        &self.payload["effect_declaration"]
    }

    pub fn bind_row(
        &self,
        row: &Value,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<ProjectedBindings, Error> {
        let prepared = self.rows.prepare(row, charge)?;
        charge(
            self.binding_bytes
                .checked_add(prepared.canonical_row().len())
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        let mut bindings =
            crate::json::parse(&self.task[self.bindings_range.clone()], self.source_limits)?;
        for (name, value) in row["inputs"]
            .as_object()
            .ok_or(Error("INVALID_EXPANSION_INPUTS"))?
        {
            // All members and D03 values were validated before any clone/change.
            bindings[name]["value"] = value.clone();
        }
        Ok(ProjectedBindings {
            key: prepared.canonical_key().to_vec(),
            bindings,
        })
    }

    /// Fully validate the overlaid TaskDef, including its deterministic safe
    /// instance path and aggregate document limits. No dependency authorization
    /// or effect/resource reservation is inferred from this private candidate.
    pub fn candidate(
        &self,
        row: &Value,
        p: &OperationalProfile,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<ValidatedTaskCandidate, Error> {
        let (projected, path, _, _, bytes) = self.candidate_parts(row, p, charge)?;
        charge(bytes)?;
        // Decode the SOURCE-admitted task only at the former whole-copy gate.
        // CURRENT aggregate encoding and schema/semantic checks remain below.
        let mut task = crate::json::parse(&self.task, self.source_limits)?;
        task["bindings"] = projected.bindings;
        task["path"] = path;
        let canonical = identity::canonical(&task, p.limits)?;
        workflow::validate_task_candidate(&task, p)?;
        Ok(ValidatedTaskCandidate {
            task,
            canonical,
            key: projected.key,
        })
    }

    fn candidate_parts(
        &self,
        row: &Value,
        p: &OperationalProfile,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<CandidateParts, Error> {
        if self.payload["profile_id"] != p.profile_id {
            return Err(Error("EXPANSION_PROFILE_MISMATCH"));
        }
        let projected = self.bind_row(row, charge)?;
        let key =
            std::str::from_utf8(&projected.key).map_err(|_| Error("INVALID_EXPANSION_KEY"))?;
        let fingerprint = identity::content_id(
            "fingerprint",
            &json!({"template_contract_id":self.contract_id,"key":key}),
            p.limits,
        )?;
        let suffix = fingerprint
            .rsplit(':')
            .next()
            .ok_or(Error("INVALID_EXPANSION_KEY"))?;
        let path = format!("{}.__map_{suffix}", self.task_path);
        // Use ordinary grouped-path identity (including Unicode normalization)
        // for collision checks, while retaining the original template prefix.
        let normalized = crate::definition::normalized_task_path(&path, p.limits)?;
        if self.existing_paths.contains(&normalized) {
            return Err(Error("EXPANSION_TASK_PATH_COLLISION"));
        }
        let bindings = identity::canonical(&projected.bindings, p.limits)?;
        let old_path = identity::canonical(&Value::String(self.task_path.clone()), p.limits)?.len();
        let path = Value::String(path);
        let path_bytes = identity::canonical(&path, p.limits)?;
        let bytes = self
            .task
            .len()
            .checked_sub(self.binding_bytes)
            .and_then(|n| n.checked_sub(old_path))
            .and_then(|n| n.checked_add(bindings.len()))
            .and_then(|n| n.checked_add(path_bytes.len()))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if bytes > p.limits.bytes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        Ok((projected, path, bindings, path_bytes, bytes))
    }

    pub fn bind_discovery(
        &self,
        discovery: &KeyedDiscovery,
        limits: crate::Limits,
    ) -> Result<TemplateDiscoveryBinding, Error> {
        let observed = &discovery.record()["payload"];
        if observed["input_names"] != self.payload["input_names"]
            || observed["producer"]["profile_id"] != self.payload["profile_id"]
        {
            return Err(Error("EXPANSION_DISCOVERY_CONTRACT_MISMATCH"));
        }
        let payload = json!({"format_version":1,"kind":"KEYED_TEMPLATE_DISCOVERY",
            "template_contract_id":self.contract_id,"discovery_id":discovery.record()["record_id"],
            "cardinality":observed["cardinality"],"rows_blob":observed["producer"]["blob_digest"],
            "key_set_digest":observed["key_set_digest"],"order_digest":observed["order_digest"],"rows_digest":observed["rows_digest"]});
        let contract_id = identity::content_id("contract", &payload, limits)?;
        Ok(TemplateDiscoveryBinding {
            payload,
            contract_id,
        })
    }
}
