//! Dedicated-local PostgreSQL capture: the owner pins the source cut, while
//! the existing acceptance transaction commits the capture and original receipt.

use super::*;
use flow_model::{
    artifact_ref::ArtifactRef,
    identity::{blob_digest, is_event_id},
    native_task::{STOCK_ORDERS_SNAPSHOT_LIMIT, STOCK_ORDERS_STREAM},
    result_bundle::{Coverage, MaterializedOutputContract, stock_capture_landing_slot},
};
#[cfg(target_os = "linux")]
use flow_store::native_artifacts::LocalArtifacts;
#[cfg(target_os = "linux")]
use std::time::Instant;

pub enum OwnedOrdersCaptureState {
    Unissued,
    Unsettled,
    Held,
    Accepted(Box<Receipt>, Vec<NativeMaterialization>),
}

impl OwnedOrdersCaptureState {
    pub fn is_unissued(&self) -> bool {
        matches!(self, Self::Unissued)
    }

    pub fn accepted(&self) -> Option<(&Receipt, &[NativeMaterialization])> {
        match self {
            Self::Accepted(receipt, records) => Some((receipt, records)),
            _ => None,
        }
    }

    pub fn status(&self) -> &'static str {
        match self {
            Self::Unissued => "unissued",
            Self::Unsettled => "unsettled",
            Self::Held => "held",
            Self::Accepted(..) => "accepted",
        }
    }
}

/// Native inputs for a stock observation issued against the exact source head.
fn owned_orders_inputs(predecessor: &Checkpoint, capture: &EmptyCapture) -> Result<String, Error> {
    validate(
        capture.source == STOCK_ORDERS_STREAM
            && predecessor.revision == capture.expected_revision
            && if predecessor.revision == 0 {
                predecessor.cursor.is_none()
            } else {
                predecessor.cursor.as_deref().is_some_and(valid_digest)
            },
    )?;
    let outcome = capture.outcome_digest().ok_or(Rejection::Invalid)?;
    let bytes = serde_json::to_vec(&(
        "rustflow/postgres-owned-orders-inputs/v1",
        &predecessor.cursor,
        outcome,
    ))
    .map_err(|_| Error::Invariant)?;
    Ok(blob_digest(&bytes))
}

fn stock_contract() -> Result<MaterializedOutputContract, Error> {
    MaterializedOutputContract::new(vec![stock_capture_landing_slot(STOCK_ORDERS_STREAM)])
        .map_err(Error::Artifact)
}

fn landing<'a>(namespace: &str, bundle: &'a ResultBundle) -> Result<&'a ArtifactRef, Error> {
    let [output] = bundle.materialized_outputs().ok_or(Rejection::Invalid)? else {
        return Err(Rejection::Invalid.into());
    };
    let Coverage::Materialized(artifact) = &output.coverage else {
        return Err(Rejection::Invalid.into());
    };
    validate(
        bundle.workspace() == namespace
            && bundle.status() == OutcomeStatus::Succeeded
            && stock_contract()?.matches(bundle)
            && artifact.workspace_id() == namespace
            && artifact.s3_object().is_none()
            && (1..=STOCK_ORDERS_SNAPSHOT_LIMIT).contains(&artifact.byte_count()),
    )?;
    Ok(artifact)
}

pub(crate) fn validate_ordered_history(
    tx: &mut impl TransactionSql,
    namespace: &str,
    commit: &str,
    capture: &EmptyCapture,
    bundle: Option<&ResultBundle>,
) -> Result<(), Error> {
    let id = InvocationId::stock_ordinary_orders(capture.expected_revision);
    validate(commit == format!("{}:accepted", id.run))?;
    let row = tx.query_one(LOOKUP, &[&commit])?;
    let accepted = receipt(row, namespace);
    let completion = &accepted.completion;
    let predecessor = Checkpoint {
        revision: capture.expected_revision,
        cursor: if capture.expected_revision == 0 {
            None
        } else {
            Some(tx.query_one(
                "SELECT next_cursor FROM flow_native_v1.source_capture WHERE source = $1 AND revision = $2",
                &[&capture.source, &capture.expected_revision],
            )?.try_get(0)?)
        },
    };
    let stored = read_invocation(tx, &id, false)?.ok_or(Error::Invariant)?;
    validate_issued(tx, namespace, &stored, &predecessor, capture, bundle)?;
    validate(
        completion.fence.invocation == id
            && valid_fence(&completion.fence)
            && completion.fence.epoch == 1
            && stored.state == "complete"
            && stored.epoch == 1
            && replay_completion(
                tx,
                namespace,
                completion,
                Some(capture),
                bundle.map(ResultBundle::canonical_bytes),
                None,
                None,
            )?
            .as_ref()
                == Some(&accepted),
    )
}

pub(super) fn validate_issued(
    tx: &mut impl TransactionSql,
    namespace: &str,
    stored: &LockedInvocation,
    predecessor: &Checkpoint,
    capture: &EmptyCapture,
    bundle: Option<&ResultBundle>,
) -> Result<(), Error> {
    let invocation = &stored.invocation;
    validate(
        is_event_id("workspace", namespace)
            && invocation.id.stock_ordinary_orders_predecessor() == Some(predecessor.revision)
            && invocation.loss_policy == LossPolicy::Hold
            && invocation.inputs == owned_orders_inputs(predecessor, capture)?
            && stored.placement.is_none()
            && stored.predecessors.is_empty()
            && !stored.protected
            && !stored.gated_dispatch
            && !stored.once_only
            && stored.retry.is_none()
            && stored.deadline_at_ms.is_none()
            && !stored.checkpoint_v1,
    )?;
    let pin = capture.contract_digest().ok_or(Rejection::Invalid)?;
    match bundle {
        Some(bundle) => {
            landing(namespace, bundle)?;
            let contract = stock_contract()?;
            validate(
                invocation.output_contract == contract.digest()
                    && read_contract(tx, &invocation.id)?.as_deref() == Some(pin.as_str())
                    && coverage::read_contract(tx, &invocation.id)?.as_deref()
                        == Some(&contract.canonical_json()),
            )?;
            coverage::validate_pin(tx, invocation, namespace)?;
        }
        None => validate(
            invocation.output_contract == pin
                && read_contract(tx, &invocation.id)?.is_none()
                && coverage::read_contract(tx, &invocation.id)?.is_none()
                && write_scope::matches_declaration(tx, &invocation.id, None)?,
        )?,
    }
    Ok(())
}

impl PostgresTasks {
    pub fn owned_orders_inputs(
        predecessor: &Checkpoint,
        capture: &EmptyCapture,
    ) -> Result<String, Error> {
        owned_orders_inputs(predecessor, capture)
    }

    /// Complete a stock capture from verified same-host CAS bytes or explicit
    /// empty evidence. This grants no versioned-object or remote access.
    #[cfg(target_os = "linux")]
    pub fn complete_local_owned_orders_capture(
        &self,
        completion: &Completion,
        predecessor: &Checkpoint,
        capture: &EmptyCapture,
        batch: Option<(&ResultBundle, &LocalArtifacts)>,
        deadline: Instant,
    ) -> Result<Receipt, Error> {
        let namespace = &self.deployment.namespace;
        validate(
            completion
                .fence
                .invocation
                .stock_ordinary_orders_predecessor()
                == Some(predecessor.revision)
                && completion.fence.epoch == 1
                && completion.fence.deployment == self.deployment
                && completion.commit == format!("{}:accepted", completion.fence.invocation.run),
        )?;
        let mut prepared = PreparedAcceptance::new(
            completion,
            Some(capture),
            batch.map(|(bundle, _)| bundle),
            None,
            Evidence::Standard,
            None,
        )?;
        prepared.owned_predecessor = Some(predecessor);
        if let Some((bundle, cas)) = batch {
            let artifact = landing(namespace, bundle)?;
            if self.lookup(&completion.commit)?.is_none() {
                cas.verify_durable(artifact, STOCK_ORDERS_SNAPSHOT_LIMIT, deadline)
                    .map_err(Error::Artifact)?;
            }
        }
        self.command(|tx| prepared.decide(tx, &self.deployment))
    }

    /// Read the original settled receipt and exact coverage, or the retained
    /// unresolved status, without opening the source or private CAS.
    pub fn read_local_owned_orders_capture(
        &self,
        invocation: &Invocation,
        predecessor: &Checkpoint,
        capture: &EmptyCapture,
    ) -> Result<OwnedOrdersCaptureState, Error> {
        validate(
            invocation.is_valid()
                && invocation.id.stock_ordinary_orders_predecessor() == Some(predecessor.revision)
                && invocation.inputs == owned_orders_inputs(predecessor, capture)?,
        )?;
        let namespace = &self.deployment.namespace;
        let commit = format!("{}:accepted", invocation.id.run);
        self.inspect(|tx| {
            let accepted = tx.query_opt(LOOKUP, &[&commit])?;
            let Some(stored) = read_invocation(tx, &invocation.id, false)? else {
                validate(accepted.is_none())?;
                return Ok(OwnedOrdersCaptureState::Unissued);
            };
            validate(&stored.invocation == invocation)?;
            let Some(row) = accepted else {
                return match stored.state.as_str() {
                    "ready" | "active" => Ok(OwnedOrdersCaptureState::Unsettled),
                    "held" | "cancel_held" => Ok(OwnedOrdersCaptureState::Held),
                    _ => Err(Error::Invariant),
                };
            };
            let bytes = row.try_get::<_, Option<&[u8]>>(11)?;
            let bundle = bytes
                .map(ResultBundle::parse)
                .transpose()
                .map_err(Error::Artifact)?;
            validate(bundle.as_ref().map(ResultBundle::canonical_bytes) == bytes)?;
            validate_issued(
                tx,
                namespace,
                &stored,
                predecessor,
                capture,
                bundle.as_ref(),
            )?;
            let accepted = receipt(row, namespace);
            let completion = &accepted.completion;
            let outcome = match &bundle {
                Some(bundle) => capture.batch_outcome_digest(&bundle.outcome_digest()),
                None => capture.outcome_digest(),
            };
            validate(
                valid_fence(&completion.fence)
                    && completion.fence.deployment == self.deployment
                    && completion.fence.invocation == invocation.id
                    && completion.fence.epoch == 1
                    && stored.epoch == 1
                    && stored.state == "complete"
                    && completion.status == OutcomeStatus::Succeeded
                    && outcome.as_deref() == Some(&completion.outcome),
            )?;
            let record = tx.query_one(
                "SELECT source, revision, next_cursor, window_digest, schema_digest, batch_digest
                 FROM flow_native_v1.source_capture WHERE commit_id = $1",
                &[&commit],
            )?;
            validate(
                evidence(&record)? == *capture
                    && record.try_get::<_, Option<&str>>(5)?
                        == bundle.as_ref().map(ResultBundle::outcome_digest).as_deref()
                    && replay_completion(
                        tx,
                        namespace,
                        completion,
                        Some(capture),
                        bundle.as_ref().map(ResultBundle::canonical_bytes),
                        None,
                        None,
                    )?
                    .as_ref()
                        == Some(&accepted),
            )?;
            let records = bundle.as_ref().map_or_else(Vec::new, |bundle| {
                NativeMaterialization::from_accepted_bundle(&commit, bundle)
            });
            Ok(OwnedOrdersCaptureState::Accepted(
                Box::new(accepted),
                records,
            ))
        })
    }
}
