//! Exact readback of a file-backed JSON capture in the active owner workspace.
use super::*;
use flow_model::result_bundle::{NativeMaterialization, ResultBundle};

pub const SEALED_JSON_SOURCE_PREFIX: &str = "sealed-json:";
pub(in crate::native_task) const MANUAL_RUN_PREFIX: &str = "ordinary-json-capture-v1:";

/// Stable per source and predecessor, even when a replacement proposes
/// different bytes, a different declaration, or another coverage kind.
pub fn sealed_json_capture_invocation(
    source: &str,
    expected_revision: i64,
) -> Option<InvocationId> {
    if !valid_key(source)
        || source.strip_prefix(SEALED_JSON_SOURCE_PREFIX)?.is_empty()
        || expected_revision < 0
    {
        return None;
    }
    let position = blob_digest(format!("{source}\0{expected_revision}").as_bytes());
    Some(InvocationId {
        run: format!("{MANUAL_RUN_PREFIX}{position}"),
        revision: blob_digest(b"rustflow/ordinary-sealed-json-capture-v1"),
        task: "capture-rows".into(),
    })
}

pub enum SealedJsonCaptureState {
    Unissued,
    Unsettled,
    Held,
    Accepted(Box<Receipt>, Vec<NativeMaterialization>),
}

impl SqliteTaskStore {
    /// Join the retained declaration and its original accepted coverage (if
    /// any), without opening a source file or CAS and without granting a claim.
    pub fn read_sealed_json_capture(
        &self,
        invocation: &Invocation,
        capture: &EmptyCapture,
        bundle: Option<&ResultBundle>,
    ) -> Result<SealedJsonCaptureState> {
        require(
            self.conn.is_readonly(rusqlite::MAIN_DB)?
                && flow_model::identity::is_event_id("workspace", &self.deployment.namespace)
                && invocation.is_valid()
                && invocation.loss_policy == LossPolicy::Hold
                && invocation.definition == capture.window
                && sealed_json_capture_invocation(&capture.source, capture.expected_revision)
                    .as_ref()
                    == Some(&invocation.id)
                && capture.outcome_digest().as_deref() == Some(&invocation.inputs),
        )?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let state = read_state(&tx, &self.deployment, invocation, capture, bundle, None)?;
        tx.commit()?;
        Ok(state)
    }
}

pub(in crate::native_task) fn read_state(
    tx: &Connection,
    deployment: &Deployment,
    invocation: &Invocation,
    capture: &EmptyCapture,
    bundle: Option<&ResultBundle>,
    placement: Option<&[u8]>,
) -> Result<SealedJsonCaptureState> {
    let commit = format!("{}:accepted", invocation.id.run);
    let retained = lookup(tx, &deployment.namespace, &commit)?;
    let Some(stored) = read_invocation(tx, &invocation.id)? else {
        require(retained.is_none())?;
        return Ok(SealedJsonCaptureState::Unissued);
    };
    require(
        stored.invocation == *invocation
            && stored.placement.as_deref() == placement
            && stored.predecessors == "[]"
            && stored.retry.is_none()
            && !stored.all_done
            && stored.deadline_at_ms.is_none(),
    )?;
    let Some(receipt) = retained else {
        return match (stored.state.as_str(), stored.epoch) {
            ("ready", 0) | ("claimed", 1) => Ok(SealedJsonCaptureState::Unsettled),
            ("held" | "cancel_held", 1) => Ok(SealedJsonCaptureState::Held),
            _ => Err(Rejection::Conflict.into()),
        };
    };
    let completion = &receipt.completion;
    let revision = capture.revision().ok_or(Rejection::Invalid)?;
    let expected = match bundle {
        Some(bundle) => capture.batch_outcome_digest(&bundle.outcome_digest()),
        None => capture.outcome_digest(),
    };
    require(
        completion.fence.deployment == *deployment
            && completion.fence.invocation == invocation.id
            && completion.fence.epoch == 1
            && stored.epoch == 1
            && stored.state == "accepted"
            && completion.status == OutcomeStatus::Succeeded
            && expected.as_deref() == Some(&completion.outcome)
            && super::super::checkpoint::lookup_capture(tx, &commit)?.as_ref() == Some(capture),
    )?;
    let records = if let Some(bundle) = bundle {
        let (batch, original) = SqliteTaskStore::select_capture_landing_at(
            tx,
            deployment,
            &capture.source,
            revision,
            &commit,
        )?;
        let records = NativeMaterialization::from_accepted_bundle(&commit, bundle);
        require(
            batch.capture == *capture
                && original == receipt
                && records.len() == 1
                && batch.materializations == records,
        )?;
        records
    } else {
        require(
            completed_empty(
                tx,
                &deployment.namespace,
                &capture.source,
                InitialBoundary {
                    revision,
                    commit: &commit,
                },
                &capture.window,
            )?
            .as_ref()
                == Some(&receipt),
        )?;
        Vec::new()
    };
    Ok(SealedJsonCaptureState::Accepted(Box::new(receipt), records))
}
