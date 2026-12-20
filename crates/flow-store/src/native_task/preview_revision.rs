//! Content-addressed local preview selection, result provenance, and repair pins.

use super::{
    local_preview::{
        NAMESPACE, OrdinaryInputBindings, ROUTE_TASKS, RUN, artifact_output_contract,
        input_bindings_digest, output_contract, preview_value_artifact,
    },
    *,
};
use flow_model::{
    artifact_ref::ArtifactRef,
    ordinary_object::{CodecId, ObjectFailure, ObjectPlan},
    result_bundle::{
        NamedReturnBundle, NamedReturnContract, ProposedOutcome, ResultBundle, ReturnValue,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreviewRerun {
    pub parent: Deployment,
    pub parent_revision: String,
    pub tasks: Vec<PreviewRerunTask>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repair: Option<PreviewRepair>,
    /// Bind the opt-in scalar-or-local-bytes contract for this linked revision.
    #[serde(default, skip_serializing_if = "is_false")]
    pub artifacts: bool,
    /// Historical artifact receipts of selected tasks, never used as target inputs.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub recomputed: BTreeMap<String, PreviewRetained>,
    /// Declared producer intent, not evidence of materialization or an input binding.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub asset_selection: Option<PreviewAssetSelection>,
    /// The verified parent descriptor map. The same map governs the selected
    /// outputs and resolves retained producer codecs without the parent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub objects: Option<ObjectPlan>,
    /// Captured from verified ordinary parent pins.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supplied_inputs: Option<PreviewLinkedInputs>,
    /// Stock named fanout evidence. The object plan is its derived
    /// decoder projection; the complete named outcome remains the authority.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub named_input: Option<PreviewLinkedNamedInput>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreviewLinkedNamedInput {
    #[serde(default, skip_serializing_if = "NamedRerunBackend::is_sqlite")]
    pub(super) backend: NamedRerunBackend,
    pub(super) failed_consumer: Completion,
    pub(super) parameter: String,
    pub(super) slot: String,
    pub(super) contract: Vec<u8>,
    pub(super) bundle: Vec<u8>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NamedRerunBackend {
    #[default]
    Sqlite,
    Postgres,
}

impl NamedRerunBackend {
    fn is_sqlite(&self) -> bool {
        *self == Self::Sqlite
    }
}

impl PreviewLinkedNamedInput {
    pub fn backend(&self) -> NamedRerunBackend {
        self.backend
    }

    pub fn failed_consumer(&self) -> &Completion {
        &self.failed_consumer
    }

    pub fn parameter(&self) -> &str {
        &self.parameter
    }

    pub fn slot(&self) -> &str {
        &self.slot
    }

    pub fn matches_contract(&self, contract: &NamedReturnContract) -> bool {
        self.contract == contract.canonical_bytes()
    }
}

/// Immutable DATA bindings and original accepted receipts for omitted DATA producers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreviewLinkedInputs {
    pub(super) bindings: OrdinaryInputBindings,
    pub(super) parent_receipts: BTreeMap<String, Completion>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) owned_capture: Option<OrdinaryCaptureInput>,
}

impl PreviewLinkedInputs {
    /// Original completions for the omitted producers that supplied DATA.
    pub fn parent_receipts(&self) -> &BTreeMap<String, Completion> {
        &self.parent_receipts
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreviewAssetSelection {
    /// Explicitly requested keys in strictly increasing order.
    pub requested: Vec<String>,
    /// Affected asset key to selected producer task name.
    pub affected: BTreeMap<String, String>,
}

fn is_false(value: &bool) -> bool {
    !value
}

/// Source identity for selected tasks whose bodies were verified by the caller.
/// The digest is `flow_model::identity::blob_digest` of the raw repaired source UTF-8 bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum PreviewRepair {
    Single {
        task: String,
        source_digest: String,
    },
    Multiple {
        tasks: Vec<String>,
        source_digest: String,
    },
}

impl PreviewRepair {
    /// Canonicalize task order and keep the single-task wire form when possible.
    /// Empty and duplicate selections are preserved for `PreviewRerun::validate` to reject.
    pub fn new(mut tasks: Vec<String>, source_digest: String) -> Self {
        if tasks.len() == 1 {
            let task = tasks.pop().unwrap();
            Self::Single {
                task,
                source_digest,
            }
        } else {
            tasks.sort_unstable();
            Self::Multiple {
                tasks,
                source_digest,
            }
        }
    }

    pub fn tasks(&self) -> &[String] {
        match self {
            Self::Single { task, .. } => std::slice::from_ref(task),
            Self::Multiple { tasks, .. } => tasks,
        }
    }

    pub fn source_digest(&self) -> &str {
        match self {
            Self::Single { source_digest, .. } | Self::Multiple { source_digest, .. } => {
                source_digest
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreviewRerunTask {
    pub name: String,
    pub source_inputs: String,
    pub predecessors: Vec<String>,
    pub retry: Option<RetryPolicy>,
    pub retained: BTreeMap<String, PreviewRetained>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreviewRetained {
    pub commit: String,
    pub outcome: String,
    /// Inline scalar or a canonical `ArtifactRef::to_value()` object.
    pub value: Value,
}

#[derive(Debug)]
pub enum PreviewRerunError {
    Native(CommandError),
    Mismatch,
    InvalidSelection,
    Uncertain(String),
    MissingSuccess(String),
    LinkedSource,
    /// The selection would execute a declared once-only task again.
    OnceOnly(String),
}

impl From<CommandError> for PreviewRerunError {
    fn from(error: CommandError) -> Self {
        Self::Native(error)
    }
}

fn identifier(name: &str) -> bool {
    let mut bytes = name.bytes();
    name.len() <= 64
        && bytes
            .next()
            .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// Validate an unpartitioned `namespace:path[/part...]` preview key: at most
/// 128 bytes overall, with ASCII identifier segments of at most 64 bytes.
pub fn valid_preview_asset_key(key: &str) -> bool {
    key.len() <= 128
        && key.split_once(':').is_some_and(|(namespace, path)| {
            identifier(namespace) && path.split('/').all(identifier)
        })
}

impl PreviewRerun {
    /// Add the original receipt and bundle for an omitted stock capture
    /// producer. The caller must have resolved this input from the owner store.
    pub fn with_owned_capture(
        mut self,
        bindings: OrdinaryInputBindings,
        producer: &str,
        capture: OrdinaryCaptureInput,
    ) -> Result<Self> {
        require(self.supplied_inputs.is_none())?;
        self.supplied_inputs = Some(PreviewLinkedInputs {
            bindings,
            parent_receipts: BTreeMap::from([(
                producer.into(),
                capture.receipt().completion.clone(),
            )]),
            owned_capture: Some(capture),
        });
        self.validate()?;
        Ok(self)
    }

    pub fn owned_capture(&self) -> Option<&OrdinaryCaptureInput> {
        self.supplied_inputs.as_ref()?.owned_capture.as_ref()
    }

    pub fn retained_object(&self, producer: &str, result: &PreviewRetained) -> Option<ArtifactRef> {
        let codec = self.objects.as_ref()?.outputs.get(producer)?;
        if let Some(capture) = self.owned_capture() {
            let source = capture.landing().ok()?.artifact;
            if source.to_value() != result.value || source.byte_count() > codec.max_bytes {
                return None;
            }
            return ArtifactRef::local(NAMESPACE, source.blob_digest(), source.byte_count()).ok();
        }
        super::local_preview::local_value_artifact(&result.value, codec.max_bytes)
    }

    pub fn validate(&self) -> Result<()> {
        require(
            (self.parent.namespace == NAMESPACE) == self.owned_capture().is_none()
                && valid_key(&self.parent.incarnation)
                && valid_digest(&self.parent_revision)
                && !self.tasks.is_empty()
                && self.tasks.len() <= ROUTE_TASKS as usize,
        )?;
        let selected: BTreeSet<_> = self.tasks.iter().map(|task| task.name.as_str()).collect();
        require(selected.len() == self.tasks.len())?;
        if let Some(capture) = self.owned_capture() {
            require(
                self.parent == capture.receipt().completion.fence.deployment
                    && self
                        .objects
                        .as_ref()
                        .is_some_and(ObjectPlan::is_builtin_json)
                    && self.named_input.is_none()
                    && self.repair.is_none()
                    && self.asset_selection.is_none()
                    && self.recomputed.is_empty(),
            )?;
        }
        if let Some(named) = &self.named_input {
            return self.validate_named_input(named);
        }
        if let Some(assets) = &self.asset_selection {
            require(
                (1..=64).contains(&assets.affected.len())
                    && assets.requested.len() <= assets.affected.len()
                    && assets.requested.windows(2).all(|pair| pair[0] < pair[1])
                    && assets
                        .requested
                        .iter()
                        .all(|key| assets.affected.contains_key(key)),
            )?;
            let mut counts = BTreeMap::new();
            for (key, producer) in &assets.affected {
                require(valid_preview_asset_key(key) && selected.contains(producer.as_str()))?;
                let count = counts.entry(producer).or_insert(0);
                *count += 1;
                require(*count <= 16)?;
            }
        }
        if let Some(repair) = &self.repair {
            let tasks = repair.tasks();
            if let PreviewRepair::Multiple { .. } = repair {
                require(
                    (2..=ROUTE_TASKS as usize).contains(&tasks.len())
                        && tasks.windows(2).all(|pair| pair[0] < pair[1]),
                )?;
            }
            require(
                tasks.iter().all(|task| selected.contains(task.as_str()))
                    && valid_digest(repair.source_digest()),
            )?;
        }
        let mut seen = BTreeSet::new();
        let mut history = BTreeMap::new();
        let mut commits = BTreeSet::new();
        let requires_exact_parent = self
            .objects
            .as_ref()
            .is_some_and(|objects| !objects.is_builtin_json());
        // An object link may pin each selected task's exact classified retry
        // policy (fixed or bounded budget); it is part of the revision.
        if let Some(objects) = &self.objects {
            require(
                objects.uses_builtin_codecs()
                    && (!requires_exact_parent
                        || (self.repair.is_none() && self.supplied_inputs.is_some()))
                    && !self.artifacts
                    && self.asset_selection.is_none(),
            )?;
        }
        require(self.artifacts || self.objects.is_some() || self.recomputed.is_empty())?;
        for (producer, result) in &self.recomputed {
            require(
                selected.contains(producer.as_str())
                    && valid_key(&result.commit)
                    && valid_digest(&result.outcome)
                    && commits.insert(&result.commit),
            )?;
            let reference = if self.objects.is_some() {
                self.retained_object(producer, result)
            } else {
                preview_value_artifact(&result.value)
            }
            .ok_or(Rejection::Invalid)?;
            validate_outcome(result, ReturnValue::Artifact(reference))?;
        }
        for task in &self.tasks {
            require(
                identifier(&task.name)
                    && valid_digest(&task.source_inputs)
                    && task.retry.is_none_or(|policy| policy.is_valid())
                    && task.predecessors.len().saturating_add(task.retained.len())
                        < ROUTE_TASKS as usize
                    && task.predecessors.windows(2).all(|pair| pair[0] < pair[1])
                    && task
                        .predecessors
                        .iter()
                        .all(|name| seen.contains(name.as_str())),
            )?;
            for (producer, result) in &task.retained {
                require(
                    identifier(producer)
                        && !selected.contains(producer.as_str())
                        && valid_key(&result.commit)
                        && valid_digest(&result.outcome),
                )?;
                if let Some(previous) = history.insert(producer, result) {
                    require(previous == result)?;
                } else {
                    require(
                        commits.insert(&result.commit)
                            && history.len() + selected.len() <= ROUTE_TASKS as usize,
                    )?;
                    let returned = if self
                        .objects
                        .as_ref()
                        .is_some_and(|plan| plan.outputs.contains_key(producer))
                    {
                        ReturnValue::Artifact(
                            self.retained_object(producer, result)
                                .ok_or(Rejection::Invalid)?,
                        )
                    } else {
                        match &result.value {
                            Value::Null => ReturnValue::Null,
                            Value::Bool(value) => ReturnValue::Bool(*value),
                            Value::Number(value) => {
                                ReturnValue::Integer(value.as_i64().ok_or(Rejection::Invalid)?)
                            }
                            Value::Object(_) if self.artifacts => ReturnValue::Artifact(
                                preview_value_artifact(&result.value).ok_or(Rejection::Invalid)?,
                            ),
                            _ => return Err(Rejection::Invalid.into()),
                        }
                    };
                    if let Some(capture) = self.owned_capture() {
                        let original = &capture.receipt().completion;
                        require(
                            result.commit == original.commit
                                && result.outcome == original.outcome
                                && matches!(returned, ReturnValue::Artifact(_))
                                && self.supplied_inputs.as_ref().is_some_and(|inputs| {
                                    inputs.parent_receipts.len() == 1
                                        && inputs.parent_receipts.get(producer) == Some(original)
                                }),
                        )?;
                    } else {
                        validate_outcome(result, returned)?;
                    }
                }
            }
            seen.insert(task.name.as_str());
        }
        if let Some(inputs) = &self.supplied_inputs {
            self.validate_supplied_inputs(inputs, requires_exact_parent)?;
            if self.owned_capture().is_some() {
                require(
                    history.len() == 1 && history.keys().copied().eq(inputs.parent_receipts.keys()),
                )?;
            }
        }
        Ok(())
    }

    fn validate_named_input(&self, named: &PreviewLinkedNamedInput) -> Result<()> {
        let [task] = self.tasks.as_slice() else {
            return Err(Rejection::Invalid.into());
        };
        require(
            identifier(&task.name)
                && identifier(&named.parameter)
                && identifier(&named.slot)
                && task.predecessors.is_empty()
                && task.retry.is_none()
                && !self.artifacts
                && self.recomputed.is_empty()
                && self.repair.is_none()
                && self.asset_selection.is_none()
                && task.retained.len() == 1,
        )?;
        let (producer, retained) = task.retained.first_key_value().ok_or(Rejection::Invalid)?;
        let inputs = self.supplied_inputs.as_ref().ok_or(Rejection::Invalid)?;
        let receipt = inputs
            .parent_receipts
            .get(producer)
            .ok_or(Rejection::Invalid)?;
        let original = &named.failed_consumer;
        let exact_local = |completion: &Completion, name: &str| {
            let fence = &completion.fence;
            valid_fence(fence)
                && fence.deployment == self.parent
                && fence.invocation.run == RUN
                && fence.invocation.revision == self.parent_revision
                && fence.invocation.task == name
                && fence.epoch == 1
                && completion.commit == format!("local:{}", fence.attempt)
        };
        require(
            identifier(producer)
                && producer != &task.name
                && inputs.parent_receipts.len() == 1
                && inputs.bindings
                    == BTreeMap::from([(
                        task.name.clone(),
                        BTreeMap::from([(named.parameter.clone(), producer.clone())]),
                    )])
                && exact_local(receipt, producer)
                && receipt.status == OutcomeStatus::Succeeded
                && exact_local(original, &task.name)
                && original.status == OutcomeStatus::Failed
                && original.outcome == ObjectFailure::InputRead.digest()
                && original.commit != receipt.commit
                && retained.commit == receipt.commit
                && retained.outcome == receipt.outcome,
        )?;
        let contract =
            NamedReturnContract::parse(&named.contract).map_err(|_| Rejection::Invalid)?;
        require(
            named.matches_contract(&contract)
                && NamedReturnContract::is_builtin_pair(contract.slots())
                && contract.slots().iter().all(|(slot, codec)| {
                    identifier(slot) && slot != "result" && codec.id == CodecId::Json
                }),
        )?;
        let input = LocalNamedInput::new_stock(
            &named.parameter,
            &receipt.fence.invocation,
            &contract,
            &named.slot,
        )?;
        let bundle = NamedReturnBundle::parse_named(&named.bundle, &contract)
            .map_err(|_| Rejection::Invalid)?;
        let codec = &contract.slots()[&named.slot];
        let reference = &bundle.proposal().slots()[&named.slot];
        require(
            input.digest() == task.source_inputs
                && bundle.canonical_bytes() == named.bundle
                && bundle.workspace() == self.parent.namespace
                && bundle.outcome_digest() == receipt.outcome
                && bundle
                    .artifacts()
                    .all(|artifact| artifact.s3_object().is_none())
                && retained.value == reference.to_value()
                && self.objects.as_ref().is_some_and(|plan| {
                    plan.outputs.len() == 1 && plan.outputs.get(producer) == Some(codec)
                }),
        )
    }

    fn validate_supplied_inputs(
        &self,
        inputs: &PreviewLinkedInputs,
        requires_exact_parent: bool,
    ) -> Result<()> {
        require(inputs.bindings.len() == self.tasks.len())?;
        let mut retained_data = BTreeSet::new();
        for task in &self.tasks {
            let bindings = inputs.bindings.get(&task.name).ok_or(Rejection::Invalid)?;
            require(
                bindings.len() <= flow_model::native_task::MAX_PREDECESSORS
                    && input_bindings_digest(bindings)? == task.source_inputs,
            )?;
            for (input, producer) in bindings {
                require(identifier(input))?;
                if task.predecessors.binary_search(producer).is_ok() {
                    continue;
                }
                let retained = task.retained.get(producer).ok_or(Rejection::Invalid)?;
                let completion = inputs
                    .parent_receipts
                    .get(producer)
                    .ok_or(Rejection::Invalid)?;
                let fence = &completion.fence;
                require(
                    valid_fence(fence)
                        && fence.deployment.namespace == self.parent.namespace
                        && (!requires_exact_parent || fence.deployment == self.parent)
                        && (if let Some(capture) = self.owned_capture() {
                            completion == &capture.receipt().completion
                        } else {
                            fence.invocation.run == RUN
                                && fence.invocation.revision == self.parent_revision
                                && fence.invocation.task == *producer
                        })
                        && completion.status == OutcomeStatus::Succeeded
                        && completion.commit == retained.commit
                        && completion.outcome == retained.outcome,
                )?;
                retained_data.insert(producer);
            }
        }
        require(retained_data.len() == inputs.parent_receipts.len())
    }

    pub fn revision(&self) -> Result<String> {
        self.validate()?;
        digest(b"rustflow/local-preview/rerun/v1\0", self)
    }

    pub fn invocations(&self) -> Result<Vec<Invocation>> {
        self.invocations_with_object_contract(ObjectPlan::digest)
    }

    /// Bind the same linked invocation identities to the backend's native
    /// object output contract. Scalar and legacy-byte links keep their pins.
    pub fn invocations_with_object_contract(
        &self,
        object_contract: impl FnOnce(&ObjectPlan) -> String,
    ) -> Result<Vec<Invocation>> {
        let revision = self.revision()?;
        let output_contract = if let Some(objects) = &self.objects {
            let output = object_contract(objects);
            // The captured artifact copy belongs to the local SQLite preview CAS.
            require(self.owned_capture().is_none() || output == objects.digest())?;
            output
        } else if self.artifacts {
            artifact_output_contract()
        } else {
            output_contract()
        };
        self.tasks
            .iter()
            .map(|task| {
                Ok(Invocation {
                    id: InvocationId {
                        run: RUN.into(),
                        revision: revision.clone(),
                        task: task.name.clone(),
                    },
                    definition: revision.clone(),
                    inputs: digest(b"rustflow/local-preview/rerun/bindings/v1\0", task)?,
                    output_contract: output_contract.clone(),
                    loss_policy: LossPolicy::Hold,
                })
            })
            .collect()
    }
}

fn validate_outcome(result: &PreviewRetained, returned: ReturnValue) -> Result<()> {
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(returned),
            outputs: vec![],
            checks: vec![],
        },
    )
    .map_err(|_| Rejection::Invalid)?;
    require(bundle.outcome_digest() == result.outcome)
}

fn digest(domain: &[u8], value: &impl Serialize) -> Result<String> {
    let mut bytes = domain.to_vec();
    serde_json::to_writer(&mut bytes, value).map_err(|_| CommandError::Format)?;
    Ok(flow_model::identity::blob_digest(&bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::native_task::local_preview::MAX_ARTIFACT_BYTES;
    use flow_model::{artifact_ref::ArtifactRef, identity::blob_digest};

    // Canonical bytes of an ordinary rerun before repair was added.
    const UNREPAIRED_MANIFEST: &str = concat!(
        r#"{"parent":{"namespace":"workspace:r128:71d70f8ac2ce4b4fb6d5943e26407912","incarnation":"original"},"#,
        r#""parent_revision":"sha256:41cf6794ba4200b839c53531555f0f3998df4cbb01a4d5cb0b94e3ca5e23947d","#,
        r#""tasks":[{"name":"consumer","source_inputs":"sha256:f528212a496dc7a0e9a57c129b561aa4609364d70f886c09d668e00797521eb5","#,
        r#""predecessors":[],"retry":null,"retained":{}}]}"#,
    );

    #[test]
    fn unrepaired_rerun_keeps_exact_manifest_and_revision() {
        let plan: PreviewRerun = serde_json::from_str(UNREPAIRED_MANIFEST).unwrap();
        assert_eq!(plan.repair, None);
        assert!(!plan.artifacts);
        assert!(plan.recomputed.is_empty());
        assert_eq!(plan.asset_selection, None);
        assert_eq!(serde_json::to_string(&plan).unwrap(), UNREPAIRED_MANIFEST);
        assert_eq!(
            plan.revision().unwrap(),
            "sha256:9a2d8d3dfcce0d00922a93e88d33fcbe7ec842cc830e4255605b03d0fc8d22b0",
        );
    }

    #[test]
    fn preview_asset_keys_require_bounded_ascii_identifier_segments() {
        let namespace = "n".repeat(64);
        let segment = "p".repeat(64);
        let max_key = format!("{namespace}:{}", "p".repeat(63));
        for key in ["n:p", "_N1:_P2/part_3", &max_key, &format!("n:{segment}/p")] {
            assert!(valid_preview_asset_key(key), "{key:?}");
        }
        for key in [
            "",
            "n",
            ":p",
            "n:",
            "n:p:q",
            "n/p:q",
            "n:/p",
            "n:p/",
            "n:p//q",
            "1n:p",
            "n:p/1q",
            "n:p/é",
            "n:p/..",
            "n:p[day]",
            "n:p-q",
            "n:p ",
            &format!("{namespace}:{segment}"),
            &format!("{namespace}n:p"),
            &format!("n:{segment}p"),
        ] {
            assert!(!valid_preview_asset_key(key), "{key:?}");
        }
    }

    #[test]
    fn asset_selection_binds_requested_keys_and_affected_producers_to_revision() {
        let mut plan: PreviewRerun = serde_json::from_str(UNREPAIRED_MANIFEST).unwrap();
        let mut sibling = plan.tasks[0].clone();
        sibling.name = "sibling".into();
        plan.tasks.push(sibling);
        let original = plan.invocations().unwrap();
        let selection = PreviewAssetSelection {
            requested: vec!["warehouse:daily".into()],
            affected: BTreeMap::from([
                ("warehouse:daily".into(), "consumer".into()),
                ("warehouse:summary".into(), "consumer".into()),
            ]),
        };
        plan.asset_selection = Some(selection.clone());
        let bytes = serde_json::to_vec(&plan).unwrap();
        let decoded: PreviewRerun = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(decoded, plan);
        let revision = decoded.revision().unwrap();
        for (new, old) in plan.invocations().unwrap().iter().zip(original) {
            assert_eq!(new.id.revision, revision);
            assert_eq!(new.definition, revision);
            assert_ne!(new.id.revision, old.id.revision);
            assert_eq!(new.inputs, old.inputs);
        }

        plan.asset_selection.as_mut().unwrap().requested = vec!["warehouse:summary".into()];
        assert_ne!(plan.revision().unwrap(), revision);
        plan.asset_selection = Some(selection.clone());
        plan.asset_selection
            .as_mut()
            .unwrap()
            .affected
            .remove("warehouse:summary");
        assert_ne!(plan.revision().unwrap(), revision);
        plan.asset_selection = Some(selection);
        plan.asset_selection
            .as_mut()
            .unwrap()
            .affected
            .insert("warehouse:summary".into(), "sibling".into());
        assert_ne!(plan.revision().unwrap(), revision);
    }

    #[test]
    fn asset_selection_rejects_malformed_keys_requests_and_producers() {
        let mut plan: PreviewRerun = serde_json::from_str(UNREPAIRED_MANIFEST).unwrap();
        for json in [
            r#"{"requested":[],"affected":{}}"#,
            r#"{"requested":["n:b","n:a"],"affected":{"n:a":"consumer","n:b":"consumer"}}"#,
            r#"{"requested":["n:a","n:a"],"affected":{"n:a":"consumer","n:b":"consumer"}}"#,
            r#"{"requested":["n:b"],"affected":{"n:a":"consumer"}}"#,
            r#"{"requested":["n:a"],"affected":{"n:a":"consumer","n:b[day]":"consumer"}}"#,
            r#"{"requested":["n:a"],"affected":{"n:a":"consumer","n:b":"unselected"}}"#,
        ] {
            plan.asset_selection = Some(serde_json::from_str(json).unwrap());
            assert!(
                matches!(
                    plan.revision(),
                    Err(CommandError::Rejected(Rejection::Invalid))
                ),
                "{json}"
            );
        }
        for json in [
            r#"{"requested":[],"affected":{"n:a":"consumer"},"extra":null}"#,
            r#"{"requested":[42],"affected":{"n:a":"consumer"}}"#,
            r#"{"requested":[],"affected":{"n:a":42}}"#,
            r#"{"requested":[]}"#,
        ] {
            assert!(
                serde_json::from_str::<PreviewAssetSelection>(json).is_err(),
                "{json}"
            );
        }
    }

    #[test]
    fn asset_selection_limits_affected_keys_overall_and_per_producer() {
        let mut plan: PreviewRerun = serde_json::from_str(UNREPAIRED_MANIFEST).unwrap();
        plan.tasks = (0..5)
            .map(|i| PreviewRerunTask {
                name: format!("task_{i}"),
                ..plan.tasks[0].clone()
            })
            .collect();
        let selection = PreviewAssetSelection {
            requested: vec![],
            affected: (0..64)
                .map(|i| (format!("n:a{i:02}"), format!("task_{}", i / 16)))
                .collect(),
        };
        plan.asset_selection = Some(selection.clone());
        assert!(plan.validate().is_ok());
        plan.asset_selection
            .as_mut()
            .unwrap()
            .affected
            .insert("n:extra".into(), "task_4".into());
        assert!(plan.validate().is_err());
        plan.asset_selection = Some(selection);
        plan.asset_selection
            .as_mut()
            .unwrap()
            .affected
            .insert("n:a16".into(), "task_0".into());
        assert!(plan.validate().is_err());
    }

    #[test]
    fn repair_pin_changes_the_invocation_revision() {
        let mut plan: PreviewRerun = serde_json::from_str(UNREPAIRED_MANIFEST).unwrap();
        let original = plan.invocations().unwrap().remove(0);
        let source_digest = blob_digest(b"def consumer():\n    return 1\n");
        let repair = PreviewRepair::new(vec!["consumer".into()], source_digest.clone());
        let json = format!(r#"{{"task":"consumer","source_digest":"{source_digest}"}}"#);
        assert_eq!(serde_json::to_string(&repair).unwrap(), json);
        assert_eq!(
            serde_json::from_str::<PreviewRepair>(&json).unwrap(),
            repair
        );
        plan.repair = Some(repair);
        let repaired = plan.invocations().unwrap().remove(0);
        assert_ne!(repaired.id.revision, original.id.revision);
        assert_eq!(
            repaired.id.revision,
            "sha256:ad92e958cf3aba97a16e0ba8a4e3e16cf343d0e4f1cc73b0fe6ac8808331cc68",
        );
        assert_eq!(repaired.definition, repaired.id.revision);
        assert_eq!(repaired.inputs, original.inputs);

        plan.repair = Some(PreviewRepair::new(
            vec!["consumer".into()],
            blob_digest(b"def consumer():\n    return 2\n"),
        ));
        assert_ne!(plan.revision().unwrap(), repaired.id.revision);

        plan.repair = Some(PreviewRepair::new(
            vec!["consumer".into()],
            "not-a-digest".into(),
        ));
        assert!(matches!(
            plan.revision(),
            Err(CommandError::Rejected(Rejection::Invalid)),
        ));
    }

    #[test]
    fn multiple_repair_binds_sorted_tasks_and_source_to_the_linked_revision() {
        let mut plan: PreviewRerun = serde_json::from_str(UNREPAIRED_MANIFEST).unwrap();
        for name in ["sibling", "downstream"] {
            let mut task = plan.tasks[0].clone();
            task.name = name.into();
            plan.tasks.push(task);
        }
        let original = plan.invocations().unwrap();
        let digest = blob_digest(b"repaired source");
        let repair = PreviewRepair::new(vec!["sibling".into(), "consumer".into()], digest.clone());
        assert_eq!(repair.tasks(), ["consumer", "sibling"]);
        assert_eq!(repair.source_digest(), digest);
        let json = format!(r#"{{"tasks":["consumer","sibling"],"source_digest":"{digest}"}}"#);
        assert_eq!(serde_json::to_string(&repair).unwrap(), json);
        plan.repair = Some(repair);
        let bytes = serde_json::to_vec(&plan).unwrap();
        assert_eq!(
            serde_json::from_slice::<PreviewRerun>(&bytes).unwrap(),
            plan
        );

        let revision = plan.revision().unwrap();
        for (new, old) in plan.invocations().unwrap().iter().zip(original) {
            assert_eq!(new.id.revision, revision);
            assert_eq!(new.definition, revision);
            assert_ne!(new.id.revision, old.id.revision);
            assert_eq!(new.inputs, old.inputs);
        }
        plan.repair = Some(PreviewRepair::new(
            vec!["consumer".into(), "sibling".into()],
            digest.clone(),
        ));
        assert_eq!(plan.revision().unwrap(), revision);
        plan.repair = Some(PreviewRepair::new(
            vec!["consumer".into(), "downstream".into()],
            digest,
        ));
        assert_ne!(plan.revision().unwrap(), revision);
        plan.repair = Some(PreviewRepair::new(
            vec!["consumer".into(), "sibling".into()],
            blob_digest(b"other bytes"),
        ));
        assert_ne!(plan.revision().unwrap(), revision);
    }

    #[test]
    fn repair_wire_rejects_ambiguous_unknown_or_malformed_fields() {
        for json in [
            r#"{"task":"consumer","tasks":["consumer","sibling"],"source_digest":"digest"}"#,
            r#"{"task":"consumer","tasks":null,"source_digest":"digest"}"#,
            r#"{"task":"consumer","task":"sibling","source_digest":"digest"}"#,
            r#"{"task":"consumer","extra":null,"source_digest":"digest"}"#,
            r#"{"tasks":["consumer","sibling"],"extra":null,"source_digest":"digest"}"#,
            r#"{"tasks":["consumer",42],"source_digest":"digest"}"#,
            r#"{"tasks":["consumer","sibling"]}"#,
            r#"{"task":"consumer","source_digest":null}"#,
            r#"["consumer","digest"]"#,
        ] {
            assert!(
                serde_json::from_str::<PreviewRepair>(json).is_err(),
                "{json}"
            );
        }
    }

    #[test]
    fn multiple_repair_requires_two_to_max_distinct_sorted_selected_members() {
        let mut plan: PreviewRerun = serde_json::from_str(UNREPAIRED_MANIFEST).unwrap();
        let task = plan.tasks[0].clone();
        let names: Vec<_> = (0..ROUTE_TASKS).map(|i| format!("task_{i:02}")).collect();
        plan.tasks = names
            .iter()
            .map(|name| PreviewRerunTask {
                name: name.clone(),
                ..task.clone()
            })
            .collect();
        let digest = blob_digest(b"repaired source");
        let mut too_many = names.clone();
        too_many.push("task_z".into());
        for tasks in [
            vec![],
            names[..1].to_vec(),
            vec![names[0].clone(), names[0].clone()],
            vec![names[1].clone(), names[0].clone()],
            vec![names[0].clone(), "unselected".into()],
            too_many,
        ] {
            let json = serde_json::json!({ "tasks": tasks, "source_digest": digest });
            plan.repair = Some(serde_json::from_value(json).unwrap());
            assert!(matches!(
                plan.revision(),
                Err(CommandError::Rejected(Rejection::Invalid))
            ));
        }
        let duplicates = vec![names[0].clone(), names[0].clone()];
        let repair = PreviewRepair::new(duplicates.clone(), digest.clone());
        assert_eq!(repair.tasks(), duplicates);
        plan.repair = Some(repair);
        assert!(plan.validate().is_err());
        plan.repair = Some(PreviewRepair::new(
            names[..2].to_vec(),
            "not-a-digest".into(),
        ));
        assert!(plan.validate().is_err());
        plan.repair = Some(PreviewRepair::new(names, digest));
        assert!(plan.validate().is_ok());
    }

    #[test]
    fn artifact_mode_binds_only_canonical_bounded_references_and_exact_outcomes() {
        let mut plan: PreviewRerun = serde_json::from_str(UNREPAIRED_MANIFEST).unwrap();
        let old_revision = plan.revision().unwrap();
        plan.artifacts = true;
        assert_ne!(plan.revision().unwrap(), old_revision);
        let hash = blob_digest(b"retained bytes");
        let reference = ArtifactRef::local(NAMESPACE, &hash, MAX_ARTIFACT_BYTES).unwrap();
        let result = PreviewRetained {
            commit: "accepted-artifact".into(),
            outcome: artifact_outcome(&reference),
            value: reference.to_value(),
        };
        plan.tasks[0]
            .retained
            .insert("producer".into(), result.clone());
        let bytes = serde_json::to_vec(&plan).unwrap();
        assert_eq!(
            serde_json::from_slice::<PreviewRerun>(&bytes).unwrap(),
            plan
        );
        assert!(plan.validate().is_ok());
        plan.artifacts = false;
        assert!(plan.validate().is_err());
        plan.artifacts = true;

        let mut wrong_outcome = result.clone();
        wrong_outcome.outcome = blob_digest(b"other outcome");
        let mut extra = result.clone();
        extra.value["unexpected"] = Value::Null;
        let mut padded = result.clone();
        padded.value["byte_count"] = Value::from(format!("0{MAX_ARTIFACT_BYTES}"));
        let mut numeric = result.clone();
        numeric.value["byte_count"] = Value::from(MAX_ARTIFACT_BYTES);
        let rejected_refs = [
            ArtifactRef::local(NAMESPACE, &hash, MAX_ARTIFACT_BYTES + 1).unwrap(),
            ArtifactRef::local("workspace:r128:0123456789abcdef0123456789abcdef", &hash, 1)
                .unwrap(),
            ArtifactRef::s3(NAMESPACE, &hash, 1, "preview-bucket", "version").unwrap(),
        ];
        for invalid in
            [wrong_outcome, extra, padded, numeric]
                .into_iter()
                .chain(rejected_refs.iter().map(|reference| PreviewRetained {
                    commit: result.commit.clone(),
                    outcome: artifact_outcome(reference),
                    value: reference.to_value(),
                }))
        {
            plan.tasks[0]
                .retained
                .insert("producer".into(), invalid.clone());
            assert!(plan.validate().is_err());
            plan.tasks[0].retained.clear();
            plan.recomputed.insert("consumer".into(), invalid);
            assert!(plan.validate().is_err());
            plan.recomputed.clear();
        }
    }

    #[test]
    fn recomputed_pins_bind_revision_without_binding_inputs() {
        let mut plan: PreviewRerun = serde_json::from_str(UNREPAIRED_MANIFEST).unwrap();
        plan.artifacts = true;
        let before = plan.invocations().unwrap().remove(0);
        let reference =
            ArtifactRef::local(NAMESPACE, &blob_digest(b"historical bytes"), 16).unwrap();
        let artifact = PreviewRetained {
            commit: "historical-artifact".into(),
            outcome: artifact_outcome(&reference),
            value: reference.to_value(),
        };
        plan.recomputed.insert("consumer".into(), artifact.clone());
        let after = plan.invocations().unwrap().remove(0);
        assert_ne!(before.id.revision, after.id.revision);
        assert_eq!(before.inputs, after.inputs);
        let bytes = serde_json::to_vec(&plan).unwrap();
        assert_eq!(
            serde_json::from_slice::<PreviewRerun>(&bytes).unwrap(),
            plan
        );

        let mut changed_receipt = plan.clone();
        changed_receipt
            .recomputed
            .get_mut("consumer")
            .unwrap()
            .commit = "other-commit".into();
        assert_ne!(changed_receipt.revision().unwrap(), after.id.revision);

        let scalar = PreviewRetained {
            commit: "historical-scalar".into(),
            outcome: ResultBundle::new(
                NAMESPACE,
                ProposedOutcome::Succeeded {
                    returned: Some(ReturnValue::Null),
                    outputs: vec![],
                    checks: vec![],
                },
            )
            .unwrap()
            .outcome_digest(),
            value: Value::Null,
        };
        let mut invalid = plan.clone();
        invalid.artifacts = false;
        assert!(invalid.validate().is_err());
        invalid = plan.clone();
        invalid.recomputed = BTreeMap::from([("omitted".into(), artifact.clone())]);
        assert!(invalid.validate().is_err());
        invalid = plan.clone();
        invalid.recomputed.insert("consumer".into(), scalar);
        assert!(invalid.validate().is_err());
        invalid = plan.clone();
        invalid
            .recomputed
            .get_mut("consumer")
            .unwrap()
            .commit
            .clear();
        assert!(invalid.validate().is_err());

        // Retained and recomputed producers must not share commit identifiers.
        invalid = plan.clone();
        invalid.tasks[0]
            .retained
            .insert("omitted".into(), artifact.clone());
        assert!(invalid.validate().is_err());

        let mut sibling = plan.tasks[0].clone();
        sibling.name = "sibling".into();
        plan.tasks.push(sibling);
        plan.recomputed.insert("sibling".into(), artifact);
        assert!(plan.validate().is_err());
        plan.recomputed.get_mut("sibling").unwrap().commit = "sibling-commit".into();
        // The same artifact/outcome may legitimately come from two producers.
        assert!(plan.validate().is_ok());
    }

    fn artifact_outcome(reference: &ArtifactRef) -> String {
        ResultBundle::new(
            reference.workspace_id(),
            ProposedOutcome::Succeeded {
                returned: Some(ReturnValue::Artifact(reference.clone())),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap()
        .outcome_digest()
    }

    #[test]
    fn rerun_pins_bind_receipt_identity_and_exact_scalar_type() {
        let result = ResultBundle::new(
            NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: Some(ReturnValue::Bool(false)),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap();
        let mut plan = PreviewRerun {
            parent: Deployment {
                namespace: NAMESPACE.into(),
                incarnation: "original".into(),
            },
            parent_revision: flow_model::identity::blob_digest(b"source"),
            tasks: vec![PreviewRerunTask {
                name: "consumer".into(),
                source_inputs: flow_model::identity::blob_digest(b"parameters"),
                predecessors: vec![],
                retry: None,
                retained: BTreeMap::from([(
                    "producer".into(),
                    PreviewRetained {
                        commit: "commit1".into(),
                        outcome: result.outcome_digest(),
                        value: Value::Bool(false),
                    },
                )]),
            }],
            repair: None,
            artifacts: false,
            recomputed: BTreeMap::new(),
            asset_selection: None,
            objects: None,
            supplied_inputs: None,
            named_input: None,
        };
        let before = plan.invocations().unwrap().remove(0);
        plan.tasks[0].retained.get_mut("producer").unwrap().commit = "commit2".into();
        let after = plan.invocations().unwrap().remove(0);
        assert_ne!(before.id.revision, after.id.revision);
        assert_ne!(before.inputs, after.inputs);
        plan.tasks[0].retained.get_mut("producer").unwrap().value = Value::from(0);
        assert!(plan.invocations().is_err());
    }
}
