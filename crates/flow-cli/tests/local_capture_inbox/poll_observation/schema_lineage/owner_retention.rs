//! Private owner handoff over an existing fenced native artifact result.
use super::{
    DeclaredTransform, LIMIT, NativePoint, Refusal,
    consumer_definition::{ConsumerDefinition, deadline},
    schema_id,
};
use flow_model::{
    Limits,
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_task::{Completion, Invocation, InvocationId, LossPolicy, TaskCommands},
    ordinary_object::{CodecId, ObjectCodec},
    result_bundle::{NamedReturnBundle, NamedReturnContract},
    workflow::partitions::ports::TaskOwner,
};
use flow_store::{
    artifact_verification::named_returns::NamedReturnStorage, native_artifacts::LocalArtifacts,
    native_task::SqliteTaskStore,
};

const OWNER: &str = "sample-orders-transform-custody/v1";
const TASK: &str = "retain-transform";
const DEFINITION: &str = "definition";
const DECLARATION: &str = "declaration";

pub(super) fn contract(owner: &str, task: &str, slots: &[&str]) -> NamedReturnContract {
    let task = TaskOwner::new(
        &format!("definition:{}", blob_digest(owner.as_bytes())),
        task,
        Limits {
            bytes: 128,
            depth: 4,
            nodes: 32,
            integer_digits: 20,
        },
    )
    .unwrap();
    NamedReturnContract::new(
        task,
        slots
            .iter()
            .map(|&name| {
                (
                    name.into(),
                    ObjectCodec {
                        id: CodecId::Json,
                        version: 1,
                        max_bytes: LIMIT,
                        module: None,
                    },
                )
            })
            .collect(),
    )
    .unwrap()
}

fn subject(consumer: &InvocationId, selected: &NativePoint) -> String {
    schema_id(OWNER, &(consumer, selected.digest()))
}

/// Provisioned by the fixture operator from the chosen owner's admission,
/// not from an inspector's offered locator or result. Only these lookup keys
/// survive reopen; both full references come from native accepted history.
pub(super) struct OwnerPin {
    pub(super) consumer: InvocationId,
    result: FencedResult,
}

/// Lookup authority retained by the fixture operator, not a locator accepted
/// from an inspection request. Both private owners use the same native check.
pub(super) struct FencedResult {
    completion: Completion,
}

impl FencedResult {
    pub(super) fn accept(
        store: &mut SqliteTaskStore,
        custody: &LocalArtifacts,
        contract: &NamedReturnContract,
        revision: String,
        commit: &str,
        slots: Vec<(String, ArtifactRef)>,
    ) -> Self {
        let task = contract.task();
        let invocation = Invocation {
            id: InvocationId {
                run: commit.into(),
                revision: revision.clone(),
                task: task.task_path().into(),
            },
            definition: task
                .definition_id()
                .strip_prefix("definition:")
                .unwrap()
                .into(),
            inputs: revision,
            output_contract: contract.digest(),
            loss_policy: LossPolicy::Hold,
        };
        let bundle =
            NamedReturnBundle::new_named(&store.deployment().namespace, contract, slots).unwrap();
        store.submit_named_returns(&invocation, contract).unwrap();
        let worker = store.register_worker(commit).unwrap();
        let admission = store
            .claim(&invocation.id, &worker, 60_000)
            .unwrap()
            .unwrap();
        assert_eq!(admission.invocation, invocation);
        let completion = Completion {
            fence: admission.fence,
            commit: commit.into(),
            status: bundle.status(),
            outcome: bundle.outcome_digest(),
        };
        let receipt = store
            .complete_named_bundle(
                &completion,
                &bundle,
                &NamedReturnStorage::default().with_local(custody),
                2 * LIMIT,
                deadline(),
            )
            .unwrap();
        assert_eq!(receipt.completion, completion);
        Self { completion }
    }

    pub(super) fn matches_subject(&self, revision: &str) -> bool {
        self.completion.fence.invocation.revision == revision
    }

    pub(super) fn lookup(
        &self,
        store: &SqliteTaskStore,
        offered_commit: &str,
        contract: &NamedReturnContract,
    ) -> Result<NamedReturnBundle, Refusal> {
        if offered_commit != self.completion.commit
            || store.deployment() != &self.completion.fence.deployment
        {
            return Err(Refusal::UnboundOwner);
        }
        let (receipt, bundle) = store
            .lookup_named_bundle(offered_commit)
            .map_err(|_| Refusal::UnavailableNativeEvidence)?
            .ok_or(Refusal::UnboundOwner)?;
        if receipt.completion != self.completion {
            return Err(Refusal::UnboundOwner);
        }
        contract
            .validate_bundle(&bundle)
            .map_err(|_| Refusal::UnboundOwner)?;
        Ok(bundle)
    }
}

impl OwnerPin {
    pub(super) fn issue(
        store: &mut SqliteTaskStore,
        custody: &LocalArtifacts,
        selected: &NativePoint,
        definition: &ConsumerDefinition,
        declaration: &ArtifactRef,
        commit: &'static str,
    ) -> Self {
        // Issue only after the exact ordered recipe, Definition and
        // declaration have all been resolved against the original producer.
        definition
            .resolve(store, custody, selected, declaration)
            .unwrap();
        let contract = contract(OWNER, TASK, &[DEFINITION, DECLARATION]);
        let revision = subject(&definition.invocation, selected);
        let result = FencedResult::accept(
            store,
            custody,
            &contract,
            revision,
            commit,
            vec![
                (DEFINITION.into(), definition.object.clone()),
                (DECLARATION.into(), declaration.clone()),
            ],
        );
        Self {
            consumer: definition.invocation.clone(),
            result,
        }
    }

    pub(super) fn references(
        &self,
        store: &SqliteTaskStore,
        offered_commit: &str,
    ) -> Result<(ConsumerDefinition, ArtifactRef), Refusal> {
        let bundle = self.result.lookup(
            store,
            offered_commit,
            &contract(OWNER, TASK, &[DEFINITION, DECLARATION]),
        )?;
        let slots = bundle.proposal().slots();
        Ok((
            ConsumerDefinition {
                invocation: self.consumer.clone(),
                object: slots[DEFINITION].clone(),
            },
            slots[DECLARATION].clone(),
        ))
    }

    pub(super) fn resolve(
        &self,
        store: &SqliteTaskStore,
        custody: &LocalArtifacts,
        selected: &NativePoint,
    ) -> Result<DeclaredTransform, Refusal> {
        if !self
            .result
            .matches_subject(&subject(&self.consumer, selected))
        {
            return Err(Refusal::UnboundDefinition);
        }
        let (definition, declaration) = self.references(store, &self.result.completion.commit)?;
        definition.resolve(store, custody, selected, &declaration)
    }
}
