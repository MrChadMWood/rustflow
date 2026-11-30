//! Content-addressed SQLite preview selection and exact retained scalar pins.

use super::{
    local_preview::{MAX_TASKS, NAMESPACE, RUN, output_contract},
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
        let mut seen = BTreeSet::new();
        let mut history = BTreeMap::new();
        let mut bundles = BTreeSet::new();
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
                        bundles.insert(&result.commit)
                            && history.len() + selected.len() <= MAX_TASKS as usize,
                    )?;
                    let returned = match &result.value {
                        Value::Null => ReturnValue::Null,
                        Value::Bool(value) => ReturnValue::Bool(*value),
                        Value::Number(value) => {
                            ReturnValue::Integer(value.as_i64().ok_or(Rejection::Invalid)?)
                        }
                        _ => return Err(Rejection::Invalid.into()),
                    };
                    let bundle = ResultBundle::new(
                        NAMESPACE,
                        ProposedOutcome::Succeeded {
                            returned: Some(returned),
                            outputs: vec![],
                            checks: vec![],
                        },
                    )
                    .map_err(|_| Rejection::Invalid)?;
                    require(bundle.outcome_digest() == result.outcome)?;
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
                    output_contract: output_contract(),
                    loss_policy: LossPolicy::Hold,
                })
            })
            .collect()
    }
}

fn digest(domain: &[u8], value: &impl Serialize) -> Result<String> {
    let mut bytes = domain.to_vec();
    serde_json::to_writer(&mut bytes, value).map_err(|_| CommandError::Format)?;
    Ok(flow_model::identity::blob_digest(&bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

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
