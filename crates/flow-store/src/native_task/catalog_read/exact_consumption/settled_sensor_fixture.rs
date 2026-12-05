//! Private Linux test handoff for the fresh, reconciled sensor fixture.
use super::*;
use flow_model::{
    native_consumption::protected_admission,
    native_selection::{CaptureSelectionRequest, SelectedCapture},
    result_bundle::CheckSlot,
};
use serde::Serialize;
use std::{fs, os::unix::fs::MetadataExt};

/// Owner-selected exact pins, not a discovery API or a wire format.
pub struct Selection<'a> {
    pub original: &'a CatalogConsumptionSelection,
    pub required_check: &'a CheckSlot,
    pub evaluation_commit: &'a str,
    pub confirmation_commit: &'a str,
    pub correction: &'a ExactCaptureRequest,
    pub correction_commit: &'a str,
    pub independent_consumer: &'a str,
}

/// Only bounded display operands escape the read. Serialization is useful for
/// verifying the allowlist, not a versioned static snapshot schema. Callers
/// cannot construct, deserialize or mutate a checked result.
#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct Display(Evidence);

impl Display {
    pub fn evidence(&self) -> &Evidence {
        &self.0
    }
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct Evidence {
    pub deployment: Deployment,
    pub captured_ms: i64,
    pub original: Capture,
    pub attached_pass: AttachedPass,
    pub reconciliation: ReconciledNoOp,
    pub independent_pending: IndependentPending,
    pub correction: Correction,
    pub completed_empty: CompletedEmptyEvidence,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct Capture {
    pub producer: InvocationId,
    pub commit: String,
    pub outcome_digest: String,
    pub source: String,
    pub cut: i64,
    pub revision: i64,
    pub window: String,
    pub source_schema: String,
    pub reader: String,
    pub selection_digest: String,
    pub materialization: String,
    pub result: String,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct AttachedPass {
    pub evaluator: InvocationId,
    pub evaluation_commit: String,
    pub contract: String,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct ReconciledNoOp {
    pub invocation: InvocationId,
    pub commit: String,
    pub consumer: String,
    pub scope_digest: String,
    pub outcome_digest: String,
    pub receipt_digest: String,
    pub original_attempt: String,
    pub hold_generation: i64,
    pub resolution_generation: i64,
    pub changed_rows: u64,
    /// This accepted native load has no materialization output. Not a claim
    /// about other commits or a live check of the destination.
    pub target_materialization: (),
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct IndependentPending {
    pub consumer: String,
    pub scope_digest: String,
    pub policy_digest: String,
    pub selection_digest: String,
    pub materialization: String,
    pub after: i64,
    pub limit: u32,
    pub next_after: Option<i64>,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct Correction {
    pub capture: Capture,
    pub check: ExactEvidenceMiss,
    pub consumption: ExactEvidenceMiss,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ExactEvidenceMiss {
    /// No evidence for these exact pins, not a quantified negative.
    Unknown,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CompletedEmptyEvidence {
    /// No completed-empty receipt was selected; not a claim about all history.
    NotSelected,
}

/// Reopen the stopped fixture under its exact native format check. Schema
/// validation is opener setup; all display evidence is read in one transaction.
/// No CAS access or sidecar RPC; no native receipt or writer port is returned.
pub fn read(path: &Path, pins: &Selection<'_>) -> Result<Display> {
    let original = pins.original.capture.as_request();
    let corrected = pins.correction.as_request();
    require(
        pins.original.consumer_invocation.is_valid()
            && valid_key(pins.confirmation_commit)
            && valid_key(pins.independent_consumer)
            && pins.independent_consumer != original.consumer
            && corrected.cut > original.cut
            && original.source == corrected.source
            && original.consumer == corrected.consumer
            && original.target == corrected.target
            && original.target_incarnation == corrected.target_incarnation
            && original.generation == corrected.generation
            && original.policy == corrected.policy,
    )?;
    require_owner_files(path)?;
    let conn = connect_with_access(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let store = SqliteTaskStore::load_existing_schema(conn, NativeSchema::SensorFixture)?;
    require(store.conn.is_readonly(rusqlite::MAIN_DB)?)?;
    let tx = store.conn.unchecked_transaction()?;
    require_active(&tx, &pins.original.deployment)?;
    let captured_ms = now(&tx)?;
    let (point, selected) = store.read_catalog_consumption_plan_at(&tx, pins.original)?;
    let CatalogConsumptionEvidence::Confirmed(confirmed) = &point.evidence else {
        return Err(Rejection::Conflict.into());
    };
    let namespace = &pins.original.deployment.namespace;
    let id = &pins.original.consumer_invocation;
    let accepted = &confirmed.consumer_receipt.completion;
    let confirmation = &confirmed.confirmation;
    let commit = &accepted.commit;
    if commit != pins.confirmation_commit || confirmation.changed_rows() != 0 {
        return Err(Rejection::Conflict.into());
    }
    let audit = reconciliation::read_fixture_audit_at(&tx, namespace, commit)?;
    if audit.authority != pins.original.deployment
        || audit.result.receipt != confirmed.consumer_receipt
        || audit.confirmation != *confirmation
        || store.read_bundle(&tx, commit)?.is_some()
    {
        return Err(Rejection::Conflict.into());
    }

    let evaluator = read_attached_pass(&store, &tx, pins, &point, &selected, &audit.original)?;
    let corrected_pins = CatalogConsumptionSelection {
        capture: pins.correction.clone(),
        producer_commit: pins.correction_commit.into(),
        ..pins.original.clone()
    };
    let (correction, corrected_selection) =
        store.read_catalog_consumption_plan_at(&tx, &corrected_pins)?;
    let corrected_check = CatalogExactCheckSelection {
        subject_commit: pins.correction_commit.into(),
        materialization_id: correction.materialization.id.clone(),
        evaluation_commit: pins.evaluation_commit.into(),
    };
    corrected_check.validate()?;
    let Some((corrected_subject, Some((evaluation, verdicts)))) =
        store.read_catalog_version_check_at(&tx, &corrected_check)?
    else {
        return Err(CommandError::Format);
    };
    let original_capture = capture(&point, &selected)?;
    let corrected_capture = capture(&correction, &corrected_selection)?;
    if corrected_subject != correction.materialization
        || evaluation != evaluator
        || !verdicts.is_empty()
        || correction.evidence != CatalogConsumptionEvidence::Unknown
        || corrected_capture.revision <= original.cut
        || corrected_capture.materialization == original_capture.materialization
        || corrected_subject.artifact != point.materialization.artifact
        || corrected_subject.coordinate != point.materialization.coordinate
    {
        return Err(Rejection::Conflict.into());
    }

    let scan = CaptureSelectionRequest {
        exact_inputs: None,
        ..original
    };
    let consumed = store.read_pending_capture_page_at(&tx, &scan, true)?;
    let independent = CaptureSelectionRequest {
        consumer: pins.independent_consumer,
        ..scan
    };
    let pending = store.read_pending_capture_page_at(&tx, &independent, true)?;
    let corrected_pending = store.read_pending_capture_page_at(
        &tx,
        &CaptureSelectionRequest {
            exact_inputs: None,
            ..corrected
        },
        true,
    )?;
    // Only this singleton shape is supported. Do not drop another member,
    // silently hide a retention gap, or treat a pending page as confirmation.
    if !consumed.selection.batches().is_empty()
        || pending.selection.scope() == confirmation.scope()
        || pending.selection.batches() != selected.batches()
        || !pending.gaps.is_empty()
        || corrected_pending.selection.batches() != corrected_selection.batches()
        || !corrected_pending.gaps.is_empty()
    {
        return Err(Rejection::Conflict.into());
    }
    let evidence = Evidence {
        deployment: pins.original.deployment.clone(),
        captured_ms,
        attached_pass: AttachedPass {
            evaluator: evaluator.completion.fence.invocation,
            evaluation_commit: evaluator.completion.commit,
            contract: pins.required_check.contract.clone(),
        },
        reconciliation: ReconciledNoOp {
            invocation: id.clone(),
            commit: commit.clone(),
            consumer: scan.consumer.into(),
            scope_digest: confirmation.scope().digest(),
            outcome_digest: accepted.outcome.clone(),
            receipt_digest: confirmation.receipt_digest().into(),
            original_attempt: audit.original.hold.summary.attempt,
            hold_generation: audit.original.hold.summary.generation,
            resolution_generation: audit.result.resolution_generation,
            changed_rows: confirmation.changed_rows(),
            target_materialization: (),
        },
        independent_pending: IndependentPending {
            consumer: independent.consumer.into(),
            scope_digest: pending.selection.scope().digest(),
            policy_digest: independent.policy.into(),
            selection_digest: pending.selection.digest().into(),
            materialization: original_capture.materialization.clone(),
            after: independent.after,
            limit: independent.limit,
            next_after: pending.selection.next_after(),
        },
        original: original_capture,
        correction: Correction {
            capture: corrected_capture,
            check: ExactEvidenceMiss::Unknown,
            consumption: ExactEvidenceMiss::Unknown,
        },
        completed_empty: CompletedEmptyEvidence::NotSelected,
    };
    tx.commit()?;
    Ok(Display(evidence))
}

fn read_attached_pass(
    store: &SqliteTaskStore,
    tx: &rusqlite::Transaction<'_>,
    pins: &Selection<'_>,
    point: &CatalogConsumptionPoint,
    selected: &CaptureSelection,
    held: &flow_model::native_consumption::HeldConsumption,
) -> Result<Receipt> {
    use trigger::sensor_request::{Load, read_committed_request};
    let id = &pins.original.consumer_invocation;
    let slot = pins.required_check;
    let deployment = &pins.original.deployment;
    let attached: (String, String, String, String, String) = tx
        .query_row(
            "SELECT contract, subject_commit, materialization, result_id, evaluation_commit
             FROM sensor_root_check WHERE (run, revision, task) = (?1, ?2, ?3)",
            params![id.run, id.revision, id.task],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .optional()?
        .ok_or(Rejection::Conflict)?;
    // The stored root attachment and owner commitment, not the evaluator's
    // invocation inputs, authorize attributing this cross-run PASS to the load.
    if attached
        != (
            slot.contract.clone(),
            slot.subject_commit.clone(),
            slot.subject.materialization_id.clone(),
            slot.subject.result_id.clone(),
            pins.evaluation_commit.into(),
        )
        || slot.subject_commit != point.producer_receipt.completion.commit
        || slot.subject != point.materialization.check_subject()
    {
        return Err(Rejection::Conflict.into());
    }
    let writes = &held.hold.writes;
    let recipe = consumption::recover_planned_gated_recipe(
        tx,
        deployment,
        id,
        &pins.original.operation,
        &selected.scope().digest(),
        writes,
    )?
    .ok_or(Rejection::Conflict)?;
    if recipe != pins.original.capture {
        return Err(Rejection::Conflict.into());
    }
    let root = read_invocation(tx, id)?.ok_or(CommandError::Format)?;
    let committed = read_committed_request(tx, &root.invocation, deployment)?;
    let admission = protected_admission(selected, &pins.original.operation, writes.clone())
        .map_err(CommandError::Selection)?;
    let load = Load {
        deployment,
        trigger: &committed.trigger,
        occurrence: &committed.occurrence,
        recipe: &recipe,
        intent: &held.intent,
        admission: &admission,
        required_check: Some(slot),
    };
    if load.request_key(&committed.cut)? != committed.key {
        return Err(Rejection::Conflict.into());
    }
    let check = CatalogExactCheckSelection {
        subject_commit: attached.1,
        materialization_id: attached.2,
        evaluation_commit: attached.4,
    };
    check.validate()?;
    let Some((subject, Some((evaluator, _)))) = store.read_catalog_version_check_at(tx, &check)?
    else {
        return Err(CommandError::Format);
    };
    if subject != point.materialization
        || evaluator.completion.fence.deployment != *deployment
        || !materialization::version_check_gate::passes(
            tx,
            &deployment.namespace,
            slot,
            &evaluator,
        )?
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(evaluator)
}

fn capture(point: &CatalogConsumptionPoint, plan: &CaptureSelection) -> Result<Capture> {
    let [SelectedCapture { batch, reader }] = plan.batches() else {
        return Err(CommandError::Format);
    };
    let receipt = &point.producer_receipt.completion;
    let materialization = &point.materialization;
    Ok(Capture {
        producer: receipt.fence.invocation.clone(),
        commit: receipt.commit.clone(),
        outcome_digest: receipt.outcome.clone(),
        source: batch.capture.source.clone(),
        cut: point.requested.capture.as_request().cut,
        revision: batch.capture.revision().ok_or(CommandError::Format)?,
        window: batch.capture.window.clone(),
        source_schema: batch.capture.schema.clone(),
        reader: reader.clone(),
        selection_digest: point.input_selection_digest.clone(),
        materialization: materialization.id.clone(),
        result: materialization.check_subject().result_id,
    })
}

fn require_owner_files(path: &Path) -> Result<()> {
    require(path.is_absolute() && path.canonicalize()?.as_os_str() == path.as_os_str())?;
    let uid = rustix::process::geteuid().as_raw();
    let parent = path.parent().ok_or(Rejection::Invalid)?;
    let m = fs::symlink_metadata(parent)?;
    require(m.is_dir() && m.uid() == uid && m.mode() & 0o7777 == 0o700)?;
    // No untrusted directory can replace a checked path before SQLite opens
    // it. A root/owner-owned sticky ancestor (e.g. /tmp) is safe because each
    // intervening directory must itself belong to root or this owner.
    for ancestor in parent.ancestors().skip(1) {
        let m = fs::symlink_metadata(ancestor)?;
        require(
            m.is_dir()
                && (m.uid() == 0 || m.uid() == uid)
                && (m.mode() & 0o022 == 0 || m.mode() & 0o1000 != 0),
        )?;
    }
    let private_file = |m: &fs::Metadata| {
        require(m.is_file() && m.uid() == uid && m.nlink() == 1 && m.mode() & 0o7777 == 0o600)
    };
    private_file(&fs::symlink_metadata(path)?)?;
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut sidecar = path.as_os_str().to_owned();
        sidecar.push(suffix);
        match fs::symlink_metadata(sidecar) {
            Ok(m) => {
                private_file(&m)?;
                require(suffix == "-shm" || m.len() == 0)?;
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => (),
            Err(err) => return Err(err.into()),
        }
    }
    Ok(())
}
