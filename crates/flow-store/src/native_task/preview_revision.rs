//! Content-addressed SQLite preview selection, result provenance, and repair pins.

use super::{
    local_preview::{
        MAX_TASKS, NAMESPACE, RUN, artifact_output_contract, output_contract,
        preview_value_artifact,
    },
    *,
};
use flow_model::result_bundle::{ProposedOutcome, ResultBundle, ReturnValue};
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
}

fn is_false(value: &bool) -> bool {
    !value
}

/// Source identity for one selected task whose body was verified by the caller.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreviewRepair {
    pub task: String,
    /// `flow_model::identity::blob_digest` of the raw repaired source UTF-8 bytes.
    pub source_digest: String,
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
    /// Inline scalar or, in artifact mode, the canonical `ArtifactRef::to_value()` object.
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

impl PreviewRerun {
    pub fn validate(&self) -> Result<()> {
        require(
            self.parent.namespace == NAMESPACE
                && valid_key(&self.parent.incarnation)
                && valid_digest(&self.parent_revision)
                && !self.tasks.is_empty()
                && self.tasks.len() <= MAX_TASKS as usize,
        )?;
        let selected: BTreeSet<_> = self.tasks.iter().map(|task| task.name.as_str()).collect();
        require(selected.len() == self.tasks.len())?;
        if let Some(repair) = &self.repair {
            require(
                selected.contains(repair.task.as_str()) && valid_digest(&repair.source_digest),
            )?;
        }
        let mut seen = BTreeSet::new();
        let mut history = BTreeMap::new();
        let mut commits = BTreeSet::new();
        require(self.artifacts || self.recomputed.is_empty())?;
        for (producer, result) in &self.recomputed {
            require(
                selected.contains(producer.as_str())
                    && valid_key(&result.commit)
                    && valid_digest(&result.outcome)
                    && commits.insert(&result.commit),
            )?;
            let reference = preview_value_artifact(&result.value).ok_or(Rejection::Invalid)?;
            validate_outcome(result, ReturnValue::Artifact(reference))?;
        }
        for task in &self.tasks {
            require(
                identifier(&task.name)
                    && valid_digest(&task.source_inputs)
                    && task.retry.is_none_or(|policy| policy.is_valid())
                    && task.predecessors.len().saturating_add(task.retained.len())
                        < MAX_TASKS as usize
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
                            && history.len() + selected.len() <= MAX_TASKS as usize,
                    )?;
                    let returned = match &result.value {
                        Value::Null => ReturnValue::Null,
                        Value::Bool(value) => ReturnValue::Bool(*value),
                        Value::Number(value) => {
                            ReturnValue::Integer(value.as_i64().ok_or(Rejection::Invalid)?)
                        }
                        Value::Object(_) if self.artifacts => ReturnValue::Artifact(
                            preview_value_artifact(&result.value).ok_or(Rejection::Invalid)?,
                        ),
                        _ => return Err(Rejection::Invalid.into()),
                    };
                    validate_outcome(result, returned)?;
                }
            }
            seen.insert(task.name.as_str());
        }
        Ok(())
    }

    pub fn revision(&self) -> Result<String> {
        self.validate()?;
        digest(b"rustflow/local-preview/rerun/v1\0", self)
    }

    pub fn invocations(&self) -> Result<Vec<Invocation>> {
        let revision = self.revision()?;
        let output_contract = if self.artifacts {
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
        assert_eq!(serde_json::to_string(&plan).unwrap(), UNREPAIRED_MANIFEST);
        assert_eq!(
            plan.revision().unwrap(),
            "sha256:9a2d8d3dfcce0d00922a93e88d33fcbe7ec842cc830e4255605b03d0fc8d22b0",
        );
    }

    #[test]
    fn repair_pin_changes_the_invocation_revision() {
        let mut plan: PreviewRerun = serde_json::from_str(UNREPAIRED_MANIFEST).unwrap();
        let original = plan.invocations().unwrap().remove(0);
        plan.repair = Some(PreviewRepair {
            task: "consumer".into(),
            source_digest: blob_digest(b"def consumer():\n    return 1\n"),
        });
        let repaired = plan.invocations().unwrap().remove(0);
        assert_ne!(repaired.id.revision, original.id.revision);
        assert_eq!(repaired.definition, repaired.id.revision);
        assert_eq!(repaired.inputs, original.inputs);

        plan.repair.as_mut().unwrap().source_digest =
            blob_digest(b"def consumer():\n    return 2\n");
        assert_ne!(plan.revision().unwrap(), repaired.id.revision);

        plan.repair.as_mut().unwrap().source_digest = "not-a-digest".into();
        assert!(matches!(
            plan.revision(),
            Err(CommandError::Rejected(Rejection::Invalid)),
        ));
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
