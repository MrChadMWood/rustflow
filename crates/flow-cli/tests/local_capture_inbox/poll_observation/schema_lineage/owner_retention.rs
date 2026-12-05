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
    native_task::{Completion, Fence, Invocation, InvocationId, LossPolicy, TaskCommands},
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

fn contract() -> NamedReturnContract {
    let task = TaskOwner::new(
        &format!("definition:{}", blob_digest(OWNER.as_bytes())),
        TASK,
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
        [DEFINITION, DECLARATION]
            .into_iter()
            .map(|name| {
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
    fence: Fence,
    commit: &'static str,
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
        let contract = contract();
        let revision = subject(&definition.invocation, selected);
        let invocation = Invocation {
            id: InvocationId {
                run: commit.into(),
                revision: revision.clone(),
                task: TASK.into(),
            },
            definition: blob_digest(OWNER.as_bytes()),
            inputs: revision,
            output_contract: contract.digest(),
            loss_policy: LossPolicy::Hold,
        };
        let bundle = NamedReturnBundle::new_named(
            &selected.deployment.namespace,
            &contract,
            vec![
                (DEFINITION.into(), definition.object.clone()),
                (DECLARATION.into(), declaration.clone()),
            ],
        )
        .unwrap();
        store.submit_named_returns(&invocation, &contract).unwrap();
        let worker = store.register_worker(commit).unwrap();
        let admission = store
            .claim(&invocation.id, &worker, 60_000)
            .unwrap()
            .unwrap();
        assert_eq!(admission.invocation, invocation);
        let pin = Self {
            consumer: definition.invocation.clone(),
            fence: admission.fence,
            commit,
        };
        let completion = Completion {
            fence: pin.fence.clone(),
            commit: pin.commit.into(),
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
        pin
    }

    pub(super) fn references(
        &self,
        store: &SqliteTaskStore,
        offered_commit: &str,
    ) -> Result<(ConsumerDefinition, ArtifactRef), Refusal> {
        if offered_commit != self.commit || store.deployment() != &self.fence.deployment {
            return Err(Refusal::UnboundOwner);
        }
        let (receipt, bundle) = store
            .lookup_named_bundle(offered_commit)
            .map_err(|_| Refusal::UnavailableNativeEvidence)?
            .ok_or(Refusal::UnboundOwner)?;
        if receipt.completion.fence != self.fence || receipt.completion.commit != self.commit {
            return Err(Refusal::UnboundOwner);
        }
        contract()
            .validate_bundle(&bundle)
            .map_err(|_| Refusal::UnboundOwner)?;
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
        if self.fence.invocation.revision != subject(&self.consumer, selected) {
            return Err(Refusal::UnboundDefinition);
        }
        let (definition, declaration) = self.references(store, self.commit)?;
        definition.resolve(store, custody, selected, &declaration)
    }
}
