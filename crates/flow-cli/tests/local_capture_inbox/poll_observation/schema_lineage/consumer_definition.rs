//! Bounded sample adapter Definition preimage, not a native registry.
use super::{DeclaredTransform, LIMIT, NativePoint, Refusal, read_declaration, schema_id};
use flow_core::capture_order::InitialBoundary;
use flow_model::{
    artifact_ref::ArtifactRef,
    native_task::{InvocationId, Rejection},
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_store::native_artifacts::unbounded_deadline;
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{CommandError, OrderedCaptureBoundary, SqliteTaskStore},
};
use serde_json::Value;
use std::time::Instant;

const FORMAT: &str = "sample-orders-consumer-definition/v1";
const NORMALIZATION: &str =
    "sample-orders/v1: order A-<canonical positive decimal i64> to order_id; quantity u32 to units";

pub(super) fn policy(declaration_digest: &str) -> String {
    schema_id(
        "sample-orders-normalization-policy-v1",
        &(NORMALIZATION, declaration_digest),
    )
}

pub(super) fn deadline() -> Instant {
    unbounded_deadline()
}

fn encode(declaration: &ArtifactRef) -> Vec<u8> {
    serde_json::to_vec(&(FORMAT, NORMALIZATION, declaration.to_value())).unwrap()
}

/// Exact consumer lookup keys, not authority on their own.
pub(super) struct ConsumerDefinition {
    pub(super) invocation: InvocationId,
    pub(super) object: ArtifactRef,
}

impl ConsumerDefinition {
    pub(super) fn stage(
        artifacts: &LocalArtifacts,
        invocation: InvocationId,
        bytes: &[u8],
    ) -> (Self, ArtifactRef) {
        read_declaration(bytes).expect("a sample normalization JobEvent");
        let declaration = artifacts.install(bytes, LIMIT, deadline()).unwrap();
        let object = artifacts
            .install(encode(&declaration).as_slice(), LIMIT, deadline())
            .unwrap();
        (Self { invocation, object }, declaration)
    }

    /// The fixture issuer submits through the existing ordered recipe. It
    /// never reserves an attempt or opens a destination writer.
    pub(super) fn submit(
        &self,
        store: &mut SqliteTaskStore,
        artifacts: &LocalArtifacts,
        selected: &NativePoint,
    ) {
        let declaration = self.declaration_ref(artifacts).unwrap();
        let request = selected.request.as_request();
        assert_eq!(request.policy, policy(declaration.blob_digest()));
        let scope = selected.plan.scope();
        store
            .bind_ordered_capture_scope(
                &selected.deployment,
                scope,
                request.source,
                request.policy,
                Self::first(selected),
            )
            .unwrap();
        store
            .submit_ordered_gated_consumption(
                self.invocation.clone(),
                self.object.blob_digest().into(),
                scope,
                &selected.request,
                OrderedCaptureBoundary::Initial,
                &Self::writes(selected),
            )
            .unwrap();
    }

    pub(super) fn resolve(
        &self,
        store: &SqliteTaskStore,
        artifacts: &LocalArtifacts,
        selected: &NativePoint,
        retained_declaration: &ArtifactRef,
    ) -> Result<DeclaredTransform, Refusal> {
        // NativePoint comes from the exact catalog read, not JSON supplied by
        // the inspector. Before opening either CAS object, check that this
        // invocation actually retained this Definition digest and recipe.
        if !store
            .matches_ordered_gated_consumption(
                &selected.deployment,
                &self.invocation,
                self.object.blob_digest(),
                selected.plan.scope(),
                &selected.request,
                OrderedCaptureBoundary::Initial,
                Self::first(selected),
                &Self::writes(selected),
            )
            .map_err(|error| match error {
                CommandError::Rejected(Rejection::Conflict) => Refusal::UnboundDefinition,
                _ => Refusal::UnavailableNativeEvidence,
            })?
        {
            return Err(Refusal::UnboundDefinition);
        }
        let declaration = self.declaration_ref(artifacts)?;
        if &declaration != retained_declaration
            || selected.request.as_request().policy != policy(declaration.blob_digest())
        {
            return Err(Refusal::WrongTransform);
        }
        let bytes = artifacts
            .read_verified(&declaration, LIMIT, deadline())
            .map_err(|_| Refusal::UnavailableDeclaration)?;
        Ok(DeclaredTransform {
            digest: declaration.blob_digest().into(),
            binding: schema_id(
                "sample-orders-verified-transform/v1",
                &(
                    &self.invocation,
                    self.object.to_value(),
                    declaration.to_value(),
                ),
            ),
            lineage: read_declaration(&bytes)?,
        })
    }

    fn declaration_ref(&self, artifacts: &LocalArtifacts) -> Result<ArtifactRef, Refusal> {
        let bytes = artifacts
            .read_verified(&self.object, LIMIT, deadline())
            .map_err(|_| Refusal::UnavailableDefinition)?;
        let (format, normalization, reference): (&str, &str, Value) =
            serde_json::from_slice(&bytes).map_err(|_| Refusal::WrongTransform)?;
        let reference = ArtifactRef::parse(&serde_json::to_vec(&reference).unwrap())
            .map_err(|_| Refusal::WrongTransform)?;
        if format != FORMAT
            || normalization != NORMALIZATION
            || reference.workspace_id() != self.object.workspace_id()
            || reference.local_blob_name().is_none()
            || encode(&reference) != bytes
        {
            return Err(Refusal::WrongTransform);
        }
        Ok(reference)
    }

    fn first(selected: &NativePoint) -> InitialBoundary<'_> {
        InitialBoundary {
            revision: selected.plan.batches()[0].batch.capture.revision().unwrap(),
            commit: &selected.receipt.completion.commit,
        }
    }

    fn writes(selected: &NativePoint) -> WriteSet {
        WriteSet::new(
            StableKey::new(&selected.deployment.namespace).unwrap(),
            &[WriteScope::Resource(
                StableKey::new("sample-orders-normalization").unwrap(),
            )],
        )
        .unwrap()
    }
}
