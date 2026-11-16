//! Portable logical assets and exact, immutable provenance over existing results.
//! No provider I/O, scheduling, publication head or credential delivery lives here.
use crate::{Error, Limits, identity, value};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

pub const DOMAINS: &[&str] = &[
    "asset_key",
    "asset_definition",
    "producer_binding",
    "asset_binding",
    "materialization",
    "external_data_ref",
    "virtual_definition",
    "partition_space",
    "partition_mapping",
    "partition_time_axis",
    "partition_membership",
];

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssetKey {
    pub namespace: String,
    pub path: Vec<String>,
}

impl AssetKey {
    pub fn new(namespace: &str, path: &[String], limits: Limits) -> Result<Self, Error> {
        let namespace = identity::normalized_identifiers(&[namespace.to_owned()], limits)?;
        let path = path
            .iter()
            .map(|part| {
                identity::normalized_identifiers(std::slice::from_ref(part), limits)
                    .map(|parts| parts[0].clone())
            })
            .collect::<Result<Vec<_>, _>>()?;
        let key = Self {
            namespace: namespace[0].clone(),
            path,
        };
        key.validate(limits)?;
        Ok(key)
    }

    fn validate(&self, limits: Limits) -> Result<(), Error> {
        identifier(&self.namespace, limits)?;
        path(&self.path, limits)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeploymentScope {
    pub name: Vec<String>,
    pub account_scope: String,
    pub resource_scope: String,
}

impl DeploymentScope {
    pub fn validate(&self, limits: Limits) -> Result<(), Error> {
        path(&self.name, limits)?;
        identifier(&self.account_scope, limits)?;
        identifier(&self.resource_scope, limits)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AssetKind {
    Managed,
    External,
    Virtual,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssetInput {
    pub name: String,
    pub asset_key_id: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssetDefinition {
    pub asset_key_id: String,
    pub revision: String,
    pub kind: AssetKind,
    pub description: String,
    pub owners: Vec<String>,
    pub tags: BTreeMap<String, String>,
    pub partition_space_id: Option<String>,
    pub inputs: Vec<AssetInput>,
    pub producer_names: Vec<String>,
    pub check_contract_ids: Vec<String>,
    pub automation_policy_id: Option<String>,
    pub publication_scope: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutputUnit {
    pub task_path: String,
    pub output_name: String,
}

/// Authoring intent attached to the same immutable executable Definition.
/// It declares no Result, materialization, native check or publication authority.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssetDeclaration {
    pub key: AssetKey,
    pub task_path: String,
    pub output_name: String,
    pub producer_name: String,
    pub scope: DeploymentScope,
}

pub fn declarations(payload: &Value, limits: Limits) -> Result<Vec<AssetDeclaration>, Error> {
    let Some(raw) = payload
        .as_object()
        .ok_or(Error("INVALID_RECORD"))?
        .get("assets")
    else {
        return Ok(Vec::new());
    };
    identity::canonical(raw, limits)?;
    let declarations: Vec<AssetDeclaration> =
        serde_json::from_value(raw.clone()).map_err(|_| Error("INVALID_ASSET_DECLARATION"))?;
    let mut keys = BTreeSet::new();
    let mut groups = BTreeMap::new();
    let tasks = payload["tasks"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?
        .iter()
        .map(|task| {
            task["path"]
                .as_str()
                .map(|path| (path, task))
                .ok_or(Error("INVALID_RECORD"))
        })
        .collect::<Result<BTreeMap<_, _>, _>>()?;
    for declaration in &declarations {
        declaration.key.validate(limits)?;
        declaration.scope.validate(limits)?;
        identifier(&declaration.producer_name, limits)?;
        identifier(&declaration.output_name, limits)?;
        let group = (&declaration.producer_name, &declaration.scope);
        if groups
            .insert(&declaration.task_path, group)
            .is_some_and(|prior| prior != group)
        {
            return Err(Error("ASSET_PRODUCER_GROUP_MISMATCH"));
        }
        for part in declaration.task_path.split('/') {
            identifier(part, limits)?;
        }
        if !keys.insert(identity::canonical(
            &serde_json::to_value(&declaration.key)
                .map_err(|_| Error("INVALID_ASSET_DECLARATION"))?,
            limits,
        )?) {
            return Err(Error("DUPLICATE_ASSET_DECLARATION"));
        }
        let task = tasks
            .get(declaration.task_path.as_str())
            .ok_or(Error("ASSET_PRODUCER_NOT_FOUND"))?;
        if !task["outputs"]
            .as_array()
            .ok_or(Error("INVALID_RECORD"))?
            .iter()
            .any(|output| output["name"] == declaration.output_name)
        {
            return Err(Error("ASSET_OUTPUT_NOT_FOUND"));
        }
    }
    Ok(declarations)
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssetOutput {
    pub asset_key_id: String,
    pub asset_definition_id: String,
    pub output: OutputUnit,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SubsetCapability {
    #[serde(rename = "WHOLE_DEFINITION")]
    WholeDefinition,
    #[serde(rename = "TASK_ANCESTOR_CLOSED")]
    TaskAncestorClosed,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProducerBinding {
    pub producer_name: String,
    pub definition_id: String,
    pub environment_id: String,
    pub scope: DeploymentScope,
    pub outputs: Vec<AssetOutput>,
    pub subset_capability: SubsetCapability,
    pub execution_task_paths: Vec<String>,
    pub execution_footprint: Vec<OutputUnit>,
    pub effect_scope_ids: Vec<String>,
    pub unscoped_effects: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartitionSpace {
    pub axes: Vec<String>,
    pub members: Vec<BTreeMap<String, Value>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub axis_definitions: BTreeMap<String, crate::partition::membership::AxisDefinition>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartitionCoordinate {
    pub space_revision_id: String,
    pub values: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum AssetTarget {
    Produced {
        producer_binding_id: String,
        output: OutputUnit,
    },
    External {
        external_data_ref_id: String,
    },
    Virtual {
        virtual_definition_id: String,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssetBinding {
    pub asset_key_id: String,
    pub asset_definition_id: String,
    pub scope: DeploymentScope,
    pub partition: Option<PartitionCoordinate>,
    pub target: AssetTarget,
}

/// Author another logical key for one exact existing binding. Deployment scope
/// and coordinate are inherited natively; no current data read is requested.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VirtualAliasRequest {
    pub key: AssetKey,
    pub target_binding_id: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewAssetRequest {
    pub key: AssetKey,
    pub scope: DeploymentScope,
    pub input_binding_ids: Vec<String>,
    pub expression: String,
}

impl ViewAssetRequest {
    pub fn parse(input: &Value, limits: Limits) -> Result<Self, Error> {
        identity::canonical(input, limits)?;
        let value: Self = Self::deserialize(input).map_err(|_| Error("INVALID_VIEW_REQUEST"))?;
        value.validate(limits)?;
        Ok(value)
    }
    pub fn validate(&self, limits: Limits) -> Result<(), Error> {
        self.key.validate(limits)?;
        self.scope.validate(limits)?;
        refs(&self.input_binding_ids, "asset_binding")?;
        if self.expression.is_empty() {
            return Err(Error("INVALID_VIRTUAL_ASSET"));
        }
        Ok(())
    }
}

impl VirtualAliasRequest {
    pub fn parse(input: &Value, limits: Limits) -> Result<Self, Error> {
        identity::canonical(input, limits)?;
        let request: Self =
            serde_json::from_value(input.clone()).map_err(|_| Error("INVALID_ALIAS_REQUEST"))?;
        request.key.validate(limits)?;
        content_ref(&request.target_binding_id, "asset_binding")?;
        Ok(request)
    }
}

/// Declare externally produced data without performing a physical read.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalAssetRequest {
    pub key: AssetKey,
    pub reference: crate::external_ref::ExternalDataRef,
    pub scope: DeploymentScope,
    pub partition: Option<PartitionCoordinate>,
}

impl ExternalAssetRequest {
    pub fn parse(input: &Value, limits: Limits) -> Result<Self, Error> {
        identity::canonical(input, limits)?;
        value::exact_fields(
            input
                .as_object()
                .ok_or(Error("INVALID_EXTERNAL_ASSET_REQUEST"))?,
            &["key", "reference", "scope", "partition"],
        )?;
        let request = Self {
            key: serde_json::from_value(input["key"].clone())
                .map_err(|_| Error("INVALID_EXTERNAL_ASSET_REQUEST"))?,
            reference: crate::external_ref::ExternalDataRef::parse(&input["reference"], limits)?,
            scope: serde_json::from_value(input["scope"].clone())
                .map_err(|_| Error("INVALID_EXTERNAL_ASSET_REQUEST"))?,
            partition: serde_json::from_value(input["partition"].clone())
                .map_err(|_| Error("INVALID_EXTERNAL_ASSET_REQUEST"))?,
        };
        request.key.validate(limits)?;
        request.scope.validate(limits)?;
        partition(&request.partition, limits)?;
        if request.scope.account_scope != request.reference.account_scope
            || request.scope.resource_scope != request.reference.resource_scope
        {
            return Err(Error("EXTERNAL_ASSET_SCOPE_MISMATCH"));
        }
        Ok(request)
    }
}

/// Public source-run bridge. IDs/footprints are derived natively, not discovered
/// by users querying metadata tables or asserted by a Python declaration.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceAssetRequest {
    pub source_command_id: String,
    pub task_path: String,
    pub output_name: String,
    pub key: AssetKey,
    pub scope: DeploymentScope,
    pub producer_name: String,
    pub metadata: Value,
}
impl SourceAssetRequest {
    pub fn parse(input: &Value, limits: Limits) -> Result<Self, Error> {
        identity::canonical(input, limits)?;
        let request: Self = serde_json::from_value(input.clone())
            .map_err(|_| Error("INVALID_SOURCE_ASSET_REQUEST"))?;
        request.validate(limits)?;
        Ok(request)
    }
    pub fn validate(&self, limits: Limits) -> Result<(), Error> {
        if !identity::is_event_id("command", &self.source_command_id) {
            return Err(Error("INVALID_SOURCE_ASSET_REQUEST"));
        }
        self.key.validate(limits)?;
        self.scope.validate(limits)?;
        identifier(&self.producer_name, limits)?;
        output(
            &OutputUnit {
                task_path: self.task_path.clone(),
                output_name: self.output_name.clone(),
            },
            limits,
        )?;
        value::validate(&self.metadata, limits)?;
        identity::canonical(
            &serde_json::to_value(self).map_err(|_| Error("INVALID_SOURCE_ASSET_REQUEST"))?,
            limits,
        )?;
        Ok(())
    }
}

/// Compact collection dependency syntax, not authenticated family membership.
/// The reference uses the existing collection DATA grammar unchanged. Native
/// readers must authenticate it at the consuming admission's original cut.
/// Serde decoding is transport only: call `validate` or `AssetPayload::parse`
/// before consequential use. A parsed reference alone does not validate scope.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CollectionConsumption {
    workflow_id: String,
    run_id: String,
    producer_task_path: String,
    reference: Value,
}

#[cfg(test)]
thread_local! {
    // Counts actual entry into owned construction, not validation success.
    static COLLECTION_CONSUMPTION_COPIES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl CollectionConsumption {
    pub fn new(
        workflow_id: &str,
        run_id: &str,
        producer_task_path: &str,
        reference: crate::collection_input::CollectionReference<'_>,
        limits: Limits,
    ) -> Result<Self, Error> {
        Self::new_with_meter(
            workflow_id,
            run_id,
            producer_task_path,
            reference,
            limits,
            &mut |_| Ok(()),
        )
    }

    /// Use the caller's inherited work/deadline reservation for validation and
    /// owned construction. The callback is never a new allowance or authority.
    pub fn new_with_meter(
        workflow_id: &str,
        run_id: &str,
        producer_task_path: &str,
        reference: crate::collection_input::CollectionReference<'_>,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        limits.validate()?;
        charge(workflow_id.len())?;
        charge(run_id.len())?;
        if !identity::is_event_id("command", workflow_id) || !identity::is_event_id("run", run_id) {
            return Err(Error("INVALID_COLLECTION_CONSUMPTION"));
        }
        // Reject oversized borrowed input before identifier normalization or
        // construction can duplicate it. Aggregate encoded admission below also
        // counts punctuation, escaping and the existing reference representation.
        if [
            workflow_id,
            run_id,
            producer_task_path,
            reference.output_name(),
        ]
        .iter()
        .any(|text| text.len() > limits.bytes)
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        for part in producer_task_path.split('/') {
            charge(part.len())?;
            identifier(part, limits)?;
        }
        charge(reference.output_name().len())?;
        identifier(reference.output_name(), limits)?;
        #[derive(Serialize)]
        struct BorrowedScope<'a> {
            workflow_id: &'a str,
            run_id: &'a str,
            producer_task_path: &'a str,
        }
        // This closed shape has one wrapper, three strings, one reference
        // object and six reference fields; its deepest values are at depth two.
        if limits.nodes < 11 || limits.depth < 2 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        charge(11)?;
        struct BoundedEncoding<'a, F> {
            remaining: usize,
            charge: &'a mut F,
            failure: Option<Error>,
        }
        impl<F: FnMut(usize) -> Result<(), Error>> std::io::Write for BoundedEncoding<'_, F> {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                if let Err(error) = (self.charge)(bytes.len()) {
                    self.failure = Some(error);
                    return Err(std::io::Error::other("collection consumption work limit"));
                }
                self.remaining = self
                    .remaining
                    .checked_sub(bytes.len())
                    .ok_or_else(|| std::io::Error::other("collection consumption byte limit"))?;
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let encoded_bytes = {
            let mut encoding = BoundedEncoding {
                remaining: limits.bytes,
                charge: &mut *charge,
                failure: None,
            };
            serde_json::to_writer(
                &mut encoding,
                &BorrowedScope {
                    workflow_id,
                    run_id,
                    producer_task_path,
                },
            )
            .map_err(|_| encoding.failure.take().unwrap_or(Error("RESOURCE_LIMIT")))?;
            // Parsing already measured the closed reference's exact encoding.
            // Field order does not change size, and its unsigned sequence is
            // canonical. Only the newly introduced scope needs another pass.
            let scope_bytes = limits.bytes - encoding.remaining;
            charge(1)?;
            scope_bytes
                .checked_add(b",\"reference\":".len())
                .and_then(|bytes| bytes.checked_add(reference.encoded_bytes()))
                .filter(|bytes| *bytes <= limits.bytes)
                .ok_or(Error("RESOURCE_LIMIT"))?
        };
        // Reserve the actual owned wrapper/reference tree before copying it.
        // The complete borrowed shape above already establishes all invariants;
        // do not serialize and revalidate that same tree again after the copy.
        charge(encoded_bytes)?;
        #[cfg(test)]
        COLLECTION_CONSUMPTION_COPIES.with(|count| count.set(count.get() + 1));
        Ok(Self {
            workflow_id: workflow_id.to_owned(),
            run_id: run_id.to_owned(),
            producer_task_path: producer_task_path.to_owned(),
            reference: reference.to_value(),
        })
    }

    pub fn workflow_id(&self) -> &str {
        &self.workflow_id
    }

    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    pub fn producer_task_path(&self) -> &str {
        &self.producer_task_path
    }

    pub fn reference(
        &self,
        limits: Limits,
    ) -> Result<crate::collection_input::CollectionReference<'_>, Error> {
        crate::collection_input::CollectionReference::parse(&self.reference, limits)
    }

    pub fn validate(&self, limits: Limits) -> Result<(), Error> {
        if !identity::is_event_id("command", &self.workflow_id)
            || !identity::is_event_id("run", &self.run_id)
        {
            return Err(Error("INVALID_COLLECTION_CONSUMPTION"));
        }
        for part in self.producer_task_path.split('/') {
            identifier(part, limits)?;
        }
        self.reference(limits)?;
        identity::canonical(
            &serde_json::to_value(self).map_err(|_| Error("INVALID_COLLECTION_CONSUMPTION"))?,
            limits,
        )?;
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaterializationRecord {
    pub asset_key_id: String,
    pub asset_definition_id: String,
    pub asset_binding_id: String,
    pub producer_binding_id: String,
    pub scope: DeploymentScope,
    pub partition: Option<PartitionCoordinate>,
    pub result_id: String,
    pub producer_command_id: String,
    pub producer_attempt_id: String,
    pub definition_id: String,
    pub environment_id: String,
    pub consumed_result_ids: BTreeMap<String, String>,
    /// Omitted for historical singleton-only records. A named collection remains
    /// a dependency even when its authenticated family has zero member Results.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub consumed_collections: BTreeMap<String, CollectionConsumption>,
    pub metadata: Value,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum VirtualMeaning {
    Alias {
        asset_binding_id: String,
    },
    View {
        input_binding_ids: Vec<String>,
        expression: String,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VirtualDefinition {
    pub asset_key_id: String,
    pub asset_definition_id: String,
    pub scope: DeploymentScope,
    pub meaning: VirtualMeaning,
}

#[derive(Clone, Debug, PartialEq)]
pub enum AssetPayload {
    Key(AssetKey),
    Definition(AssetDefinition),
    Producer(ProducerBinding),
    Binding(AssetBinding),
    Materialization(MaterializationRecord),
    External(crate::external_ref::ExternalDataRef),
    Virtual(VirtualDefinition),
    Partitions(PartitionSpace),
    Mapping(crate::partition::MappingDeclaration),
    TimeAxis(crate::partition::time::TimeAxisBinding),
    Membership(crate::partition::membership::MembershipRevision),
}

pub fn identifier(text: &str, limits: Limits) -> Result<(), Error> {
    let normalized = identity::normalized_identifiers(&[text.to_owned()], limits)?;
    if normalized[0] != text {
        return Err(Error("NONCANONICAL_ASSET_IDENTIFIER"));
    }
    Ok(())
}

fn path(parts: &[String], limits: Limits) -> Result<(), Error> {
    if parts.is_empty() || parts.len() > limits.depth {
        return Err(Error("INVALID_ASSET_PATH"));
    }
    for part in parts {
        identifier(part, limits)?;
    }
    Ok(())
}

pub fn content_ref(id: &str, domain: &str) -> Result<(), Error> {
    let prefix = format!("{domain}:sha256:");
    if id.strip_prefix(&prefix).is_none_or(|hash| {
        hash.len() != 64
            || !hash
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    }) {
        return Err(Error("INVALID_ASSET_REFERENCE"));
    }
    Ok(())
}

fn sorted_identifiers(items: &[String], limits: Limits) -> Result<(), Error> {
    if items.windows(2).any(|pair| pair[0] >= pair[1]) {
        return Err(Error("NONCANONICAL_ASSET_SET"));
    }
    for item in items {
        identifier(item, limits)?;
    }
    Ok(())
}

fn refs(items: &[String], domain: &str) -> Result<(), Error> {
    if items.windows(2).any(|pair| pair[0] >= pair[1]) {
        return Err(Error("NONCANONICAL_ASSET_SET"));
    }
    for item in items {
        content_ref(item, domain)?;
    }
    Ok(())
}

fn output(unit: &OutputUnit, limits: Limits) -> Result<(), Error> {
    for part in unit.task_path.split('/') {
        identifier(part, limits)?;
    }
    identifier(&unit.output_name, limits)
}

fn coordinate(values: &BTreeMap<String, Value>, limits: Limits) -> Result<(), Error> {
    if values.is_empty() {
        return Err(Error("INVALID_PARTITION_COORDINATE"));
    }
    for (name, item) in values {
        identifier(name, limits)?;
        value::validate(item, limits)?;
        if !matches!(item["tag"].as_str(), Some("text" | "int" | "bool" | "null")) {
            return Err(Error("INVALID_PARTITION_COORDINATE"));
        }
    }
    Ok(())
}

pub(crate) fn partition(item: &Option<PartitionCoordinate>, limits: Limits) -> Result<(), Error> {
    if let Some(item) = item {
        content_ref(&item.space_revision_id, "partition_space")?;
        coordinate(&item.values, limits)?;
    }
    Ok(())
}

fn exact(input: &Value, fields: &[&str]) -> Result<(), Error> {
    value::exact_fields(
        input.as_object().ok_or(Error("INVALID_ASSET_RECORD"))?,
        fields,
    )
}

fn decode<T: serde::de::DeserializeOwned>(input: &Value, fields: &[&str]) -> Result<T, Error> {
    exact(input, fields)?;
    // Deserialize owned domain fields directly from the borrowed wire tree;
    // cloning an intermediate JSON tree adds no validation or ownership proof.
    serde::Deserialize::deserialize(input).map_err(|_| Error("INVALID_ASSET_RECORD"))
}

impl AssetPayload {
    pub fn domain(&self) -> &'static str {
        match self {
            Self::Key(_) => "asset_key",
            Self::Definition(_) => "asset_definition",
            Self::Producer(_) => "producer_binding",
            Self::Binding(_) => "asset_binding",
            Self::Materialization(_) => "materialization",
            Self::External(_) => "external_data_ref",
            Self::Virtual(_) => "virtual_definition",
            Self::Partitions(_) => "partition_space",
            Self::Mapping(_) => "partition_mapping",
            Self::TimeAxis(_) => "partition_time_axis",
            Self::Membership(_) => "partition_membership",
        }
    }

    pub fn parse(domain: &str, input: &Value, limits: Limits) -> Result<Self, Error> {
        identity::canonical(input, limits)?;
        let payload = match domain {
            "asset_key" => Self::Key(decode(input, &["namespace", "path"])?),
            "asset_definition" => Self::Definition(decode(
                input,
                &[
                    "asset_key_id",
                    "revision",
                    "kind",
                    "description",
                    "owners",
                    "tags",
                    "partition_space_id",
                    "inputs",
                    "producer_names",
                    "check_contract_ids",
                    "automation_policy_id",
                    "publication_scope",
                ],
            )?),
            "producer_binding" => Self::Producer(decode(
                input,
                &[
                    "producer_name",
                    "definition_id",
                    "environment_id",
                    "scope",
                    "outputs",
                    "subset_capability",
                    "execution_task_paths",
                    "execution_footprint",
                    "effect_scope_ids",
                    "unscoped_effects",
                ],
            )?),
            "asset_binding" => Self::Binding(decode(
                input,
                &[
                    "asset_key_id",
                    "asset_definition_id",
                    "scope",
                    "partition",
                    "target",
                ],
            )?),
            "materialization" => {
                let mut fields = vec![
                    "asset_key_id",
                    "asset_definition_id",
                    "asset_binding_id",
                    "producer_binding_id",
                    "scope",
                    "partition",
                    "result_id",
                    "producer_command_id",
                    "producer_attempt_id",
                    "definition_id",
                    "environment_id",
                    "consumed_result_ids",
                    "metadata",
                ];
                if input.get("consumed_collections").is_some() {
                    fields.push("consumed_collections");
                }
                Self::Materialization(decode(input, &fields)?)
            }
            "external_data_ref" => {
                Self::External(crate::external_ref::ExternalDataRef::parse(input, limits)?)
            }
            "virtual_definition" => Self::Virtual(decode(
                input,
                &["asset_key_id", "asset_definition_id", "scope", "meaning"],
            )?),
            "partition_space" => Self::Partitions(decode(
                input,
                if input.get("axis_definitions").is_some() {
                    &["axes", "members", "axis_definitions"]
                } else {
                    &["axes", "members"]
                },
            )?),
            "partition_mapping" => {
                Self::Mapping(crate::partition::MappingDeclaration::parse(input, limits)?)
            }
            "partition_time_axis" => Self::TimeAxis(decode(
                input,
                &[
                    "space_revision_id",
                    "axis",
                    "tzif_hex",
                    "start_utc",
                    "end_utc",
                ],
            )?),
            "partition_membership" => Self::Membership(decode(
                input,
                &[
                    "axis",
                    "value_type",
                    "previous_revision_id",
                    "active_values",
                    "retired_values",
                ],
            )?),
            _ => return Err(Error("UNSUPPORTED_ASSET_RECORD")),
        };
        payload.validate(limits)?;
        // Serde's nullable defaults must never turn an omitted nested key into null.
        if payload.value()? != *input {
            return Err(Error("NONCANONICAL_ASSET_RECORD"));
        }
        Ok(payload)
    }

    pub fn value(&self) -> Result<Value, Error> {
        match self {
            Self::Key(item) => serde_json::to_value(item),
            Self::Definition(item) => serde_json::to_value(item),
            Self::Producer(item) => serde_json::to_value(item),
            Self::Binding(item) => serde_json::to_value(item),
            Self::Materialization(item) => serde_json::to_value(item),
            Self::External(item) => serde_json::to_value(item),
            Self::Virtual(item) => serde_json::to_value(item),
            Self::Partitions(item) => serde_json::to_value(item),
            Self::Mapping(item) => serde_json::to_value(item),
            Self::TimeAxis(item) => serde_json::to_value(item),
            Self::Membership(item) => serde_json::to_value(item),
        }
        .map_err(|_| Error("INVALID_ASSET_RECORD"))
    }

    pub fn validate(&self, limits: Limits) -> Result<(), Error> {
        match self {
            Self::Key(key) => key.validate(limits)?,
            Self::Definition(item) => {
                content_ref(&item.asset_key_id, "asset_key")?;
                identifier(&item.revision, limits)?;
                sorted_identifiers(&item.owners, limits)?;
                sorted_identifiers(&item.producer_names, limits)?;
                path(&item.publication_scope, limits)?;
                refs(&item.check_contract_ids, "contract")?;
                if let Some(id) = &item.partition_space_id {
                    content_ref(id, "partition_space")?;
                }
                if let Some(id) = &item.automation_policy_id {
                    content_ref(id, "policy")?;
                }
                let mut names = BTreeSet::new();
                for input in &item.inputs {
                    identifier(&input.name, limits)?;
                    content_ref(&input.asset_key_id, "asset_key")?;
                    if !names.insert(&input.name) {
                        return Err(Error("DUPLICATE_ASSET_INPUT"));
                    }
                }
                for name in item.tags.keys() {
                    identifier(name, limits)?;
                }
                if (item.kind == AssetKind::Managed) == item.producer_names.is_empty() {
                    return Err(Error("INVALID_ASSET_PRODUCERS"));
                }
            }
            Self::Producer(item) => {
                identifier(&item.producer_name, limits)?;
                content_ref(&item.definition_id, "definition")?;
                content_ref(&item.environment_id, "environment")?;
                item.scope.validate(limits)?;
                if item.outputs.is_empty()
                    || item.execution_task_paths.is_empty()
                    || item.execution_footprint.is_empty()
                    || item
                        .execution_footprint
                        .windows(2)
                        .any(|pair| pair[0] >= pair[1])
                {
                    return Err(Error("INVALID_PRODUCER_FOOTPRINT"));
                }
                if item
                    .execution_task_paths
                    .windows(2)
                    .any(|pair| pair[0] >= pair[1])
                {
                    return Err(Error("INVALID_PRODUCER_FOOTPRINT"));
                }
                for task in &item.execution_task_paths {
                    for part in task.split('/') {
                        identifier(part, limits)?;
                    }
                }
                let mut keys = BTreeSet::new();
                for produced in &item.outputs {
                    content_ref(&produced.asset_key_id, "asset_key")?;
                    content_ref(&produced.asset_definition_id, "asset_definition")?;
                    output(&produced.output, limits)?;
                    if !keys.insert(&produced.asset_key_id)
                        || !item.execution_footprint.contains(&produced.output)
                    {
                        return Err(Error("INVALID_PRODUCER_FOOTPRINT"));
                    }
                }
                for unit in &item.execution_footprint {
                    output(unit, limits)?;
                    if !item.execution_task_paths.contains(&unit.task_path) {
                        return Err(Error("INVALID_PRODUCER_FOOTPRINT"));
                    }
                }
                refs(&item.effect_scope_ids, "scope")?;
            }
            Self::Binding(item) => {
                content_ref(&item.asset_key_id, "asset_key")?;
                content_ref(&item.asset_definition_id, "asset_definition")?;
                item.scope.validate(limits)?;
                partition(&item.partition, limits)?;
                match &item.target {
                    AssetTarget::Produced {
                        producer_binding_id,
                        output: unit,
                    } => {
                        content_ref(producer_binding_id, "producer_binding")?;
                        output(unit, limits)?;
                    }
                    AssetTarget::External {
                        external_data_ref_id,
                    } => content_ref(external_data_ref_id, "external_data_ref")?,
                    AssetTarget::Virtual {
                        virtual_definition_id,
                    } => content_ref(virtual_definition_id, "virtual_definition")?,
                }
            }
            Self::Materialization(item) => {
                for (id, domain) in [
                    (&item.asset_key_id, "asset_key"),
                    (&item.asset_definition_id, "asset_definition"),
                    (&item.asset_binding_id, "asset_binding"),
                    (&item.producer_binding_id, "producer_binding"),
                    (&item.result_id, "result"),
                    (&item.definition_id, "definition"),
                    (&item.environment_id, "environment"),
                ] {
                    content_ref(id, domain)?;
                }
                if !identity::is_event_id("command", &item.producer_command_id)
                    || !identity::is_event_id("attempt", &item.producer_attempt_id)
                {
                    return Err(Error("INVALID_MATERIALIZATION_PRODUCER"));
                }
                item.scope.validate(limits)?;
                partition(&item.partition, limits)?;
                for (name, id) in &item.consumed_result_ids {
                    identifier(name, limits)?;
                    content_ref(id, "result")?;
                }
                for (name, collection) in &item.consumed_collections {
                    identifier(name, limits)?;
                    if item.consumed_result_ids.contains_key(name) {
                        return Err(Error("DUPLICATE_ASSET_INPUT"));
                    }
                    collection.validate(limits)?;
                }
                value::validate(&item.metadata, limits)?;
            }
            Self::External(item) => item.validate(limits)?,
            Self::Virtual(item) => {
                content_ref(&item.asset_key_id, "asset_key")?;
                content_ref(&item.asset_definition_id, "asset_definition")?;
                item.scope.validate(limits)?;
                match &item.meaning {
                    VirtualMeaning::Alias { asset_binding_id } => {
                        content_ref(asset_binding_id, "asset_binding")?
                    }
                    VirtualMeaning::View {
                        input_binding_ids,
                        expression,
                    } => {
                        refs(input_binding_ids, "asset_binding")?;
                        if expression.is_empty() {
                            return Err(Error("INVALID_VIRTUAL_DEFINITION"));
                        }
                    }
                }
            }
            Self::Partitions(item) => {
                if item.axes.is_empty() {
                    return Err(Error("INVALID_PARTITION_SPACE"));
                }
                sorted_identifiers(&item.axes, limits)?;
                for (axis, definition) in &item.axis_definitions {
                    if item.axes.binary_search(axis).is_err() {
                        return Err(Error("PARTITION_AXIS_NOT_IN_SPACE"));
                    }
                    definition.validate(limits)?;
                }
                let mut previous = None;
                for member in &item.members {
                    coordinate(member, limits)?;
                    if member.keys().ne(item.axes.iter()) {
                        return Err(Error("INVALID_PARTITION_COORDINATE"));
                    }
                    let encoded = identity::canonical(
                        &serde_json::to_value(member)
                            .map_err(|_| Error("INVALID_PARTITION_SPACE"))?,
                        limits,
                    )?;
                    if previous.as_ref().is_some_and(|prior| prior >= &encoded) {
                        return Err(Error("NONCANONICAL_PARTITION_MEMBERS"));
                    }
                    previous = Some(encoded);
                }
            }
            Self::Mapping(item) => item.validate(limits)?,
            Self::TimeAxis(item) => item.validate(limits)?,
            Self::Membership(item) => item.validate(limits)?,
        }
        identity::canonical(&self.value()?, limits)?;
        Ok(())
    }

    pub fn record(&self, limits: Limits) -> Result<Value, Error> {
        self.validate(limits)?;
        let payload = self.value()?;
        Ok(
            json!({"schema_version":1,"record_type":self.domain(),"record_id":identity::content_id(self.domain(), &payload, limits)?,"payload":payload}),
        )
    }
}

pub fn parse_record(record: &Value, limits: Limits) -> Result<AssetPayload, Error> {
    identity::canonical(record, limits)?;
    exact(
        record,
        &["schema_version", "record_type", "record_id", "payload"],
    )?;
    if record["schema_version"] != 1 {
        return Err(Error("UNSUPPORTED_ASSET_CONTRACT"));
    }
    let domain = record["record_type"]
        .as_str()
        .ok_or(Error("INVALID_ASSET_RECORD"))?;
    let parsed = AssetPayload::parse(domain, &record["payload"], limits)?;
    if record["record_id"] != identity::content_id(domain, &record["payload"], limits)? {
        return Err(Error("IDENTITY_MISMATCH"));
    }
    Ok(parsed)
}

#[cfg(test)]
mod collection_consumption_controls {
    use super::*;
    use crate::collection_input::CollectionReference;
    use serde_json::json;

    #[test]
    fn constructor_admits_borrowed_bounds_before_entering_owned_construction() {
        let limits = Limits {
            bytes: 65536,
            nodes: 4096,
            depth: 32,
            integer_digits: 64,
        };
        let workflow = format!("command:r128:{}", "1".repeat(32));
        let run = format!("run:r128:{}", "2".repeat(32));
        let raw = json!({"kind":"WORKFLOW_EXPANSION_COLLECTION:1",
            "producer_command_id":format!("command:r128:{}", "3".repeat(32)),
            "output_name":"rows", "seal_id":format!("expansion:sha256:{}", "4".repeat(64)),
            "family_sequence":"12", "family_digest":format!("sha256:{}", "5".repeat(64))});
        let reference = CollectionReference::parse(&raw, limits).unwrap();
        let valid =
            CollectionConsumption::new(&workflow, &run, "group/é", reference, limits).unwrap();
        let encoded = serde_json::to_vec(&valid).unwrap();
        let exact = Limits {
            bytes: encoded.len(),
            nodes: 11,
            depth: 2,
            ..limits
        };
        COLLECTION_CONSUMPTION_COPIES.with(|count| count.set(0));
        assert_eq!(
            CollectionConsumption::new(&workflow, &run, "group/é", reference, exact).unwrap(),
            valid
        );
        assert_eq!(
            COLLECTION_CONSUMPTION_COPIES.with(|count| count.replace(0)),
            1
        );
        for short in [
            Limits {
                bytes: exact.bytes - 1,
                ..exact
            },
            Limits {
                nodes: exact.nodes - 1,
                ..exact
            },
            Limits {
                depth: exact.depth - 1,
                ..exact
            },
        ] {
            assert!(
                CollectionConsumption::new(&workflow, &run, "group/é", reference, short).is_err()
            );
            assert_eq!(
                COLLECTION_CONSUMPTION_COPIES.with(|count| count.replace(0)),
                0
            );
        }
        let huge = "x".repeat(limits.bytes + 1);
        let many = vec!["part"; 14000].join("/");
        for (workflow, run, path) in [
            (huge.as_str(), run.as_str(), "group"),
            (workflow.as_str(), huge.as_str(), "group"),
            (workflow.as_str(), run.as_str(), many.as_str()),
            (workflow.as_str(), run.as_str(), "group/.."),
            (workflow.as_str(), run.as_str(), "group/\\child"),
            (workflow.as_str(), run.as_str(), "group/\n"),
            (workflow.as_str(), run.as_str(), "group/e\u{301}"),
        ] {
            assert!(CollectionConsumption::new(workflow, run, path, reference, limits).is_err());
            assert_eq!(
                COLLECTION_CONSUMPTION_COPIES.with(|count| count.replace(0)),
                0
            );
        }
        let mut large = raw.clone();
        large["output_name"] = "column".repeat(100).into();
        let larger_reference = CollectionReference::parse(&large, limits).unwrap();
        assert!(
            CollectionConsumption::new(&workflow, &run, "group", larger_reference, exact).is_err()
        );
        assert_eq!(
            COLLECTION_CONSUMPTION_COPIES.with(|count| count.replace(0)),
            0
        );
        assert_eq!(reference.to_value(), raw);
        let mut measured = 0usize;
        CollectionConsumption::new_with_meter(
            &workflow,
            &run,
            "group/é",
            reference,
            exact,
            &mut |units| {
                measured += units;
                Ok(())
            },
        )
        .unwrap();
        COLLECTION_CONSUMPTION_COPIES.with(|count| count.set(0));
        for budget in [measured, measured - 1, 0] {
            let mut remaining = budget;
            let result = CollectionConsumption::new_with_meter(
                &workflow,
                &run,
                "group/é",
                reference,
                exact,
                &mut |units| {
                    remaining = remaining
                        .checked_sub(units)
                        .ok_or(Error("INHERITED_WORK_REFUSAL"))?;
                    Ok(())
                },
            );
            if budget == measured {
                assert_eq!(result.unwrap(), valid);
                assert_eq!(remaining, 0);
                assert_eq!(
                    COLLECTION_CONSUMPTION_COPIES.with(|count| count.replace(0)),
                    1
                );
            } else {
                assert_eq!(result, Err(Error("INHERITED_WORK_REFUSAL")));
                assert_eq!(
                    COLLECTION_CONSUMPTION_COPIES.with(|count| count.replace(0)),
                    0
                );
            }
        }
        let mut shape_reserved = false;
        assert_eq!(
            CollectionConsumption::new_with_meter(
                &workflow,
                &run,
                "group/é",
                reference,
                exact,
                &mut |units| {
                    if shape_reserved {
                        return Err(Error("SERIALIZATION_REFUSAL"));
                    }
                    shape_reserved = units == 11;
                    Ok(())
                },
            ),
            Err(Error("SERIALIZATION_REFUSAL")),
        );
        assert!(shape_reserved);
        assert_eq!(
            COLLECTION_CONSUMPTION_COPIES.with(|count| count.replace(0)),
            0
        );
    }
}
