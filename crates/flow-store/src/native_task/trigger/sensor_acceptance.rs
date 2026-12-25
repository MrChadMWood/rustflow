//! Fenced evaluator completion and trigger acceptance use one native writer.

use super::SensorTargetSlice;
use super::mapped_sensor::{MappedPolicy, MappedSensorTarget};
use super::{EvaluationKind, SensorEvaluationOrigin, accept_in_transaction, catalog, sensor};
use super::{TriggerEvaluation, read_evaluation, sensor_output_contract};
use crate::native_artifacts::LocalArtifacts;
use crate::native_task::{
    CommandError, Completion, Deployment, Invocation, NativeSchema, OutcomeStatus, Receipt,
    Rejection, Result, SqliteTaskStore, bundle, read_invocation, require,
};
#[cfg(test)]
use crate::native_task::{connect, connect_with_access};
use crate::{MappedConditionQuery, Snapshot};
use flow_model::{
    identity::blob_digest, native_trigger::CatalogTaskCut, result_bundle::ResultBundle,
};
#[cfg(test)]
use rusqlite::OpenFlags;
use rusqlite::{Connection, OptionalExtension, params};
#[cfg(test)]
use std::path::Path;
use std::{collections::BTreeSet, time::Instant};

#[cfg(test)]
#[path = "sensor_fixture/gated_root.rs"]
pub(super) mod gated_root;
#[cfg(test)]
#[path = "sensor_fixture/selection.rs"]
pub(super) mod selection;
#[cfg(test)]
#[path = "sensor_fixture/version_check.rs"]
pub(super) mod version_check;

pub(in crate::native_task) struct Evidence<'a> {
    origin: &'a SensorEvaluationOrigin<'a>,
    invocation: &'a Invocation,
    completion: &'a Completion,
    bundle: &'a ResultBundle,
    /// Only the verified CAS path can supply a fresh proposal.
    prepared: Option<TriggerEvaluation>,
    mapped: Option<&'a MappedPolicy<'a>>,
    /// Stock accepts only owner-prepared exact targets; fixture rows
    /// instead refer to previously published cuts.
    targets: Option<&'a [&'a CatalogTaskCut]>,
    #[cfg(test)]
    issued_selection: bool,
}

impl SqliteTaskStore {
    #[cfg(test)]
    pub(super) fn initialize_sensor_fixture(path: &Path, namespace: &str) -> Result<Self> {
        Self::initialize_schema(path, namespace, NativeSchema::SensorFixture)
    }

    #[cfg(test)]
    pub(super) fn open_sensor_fixture(path: &Path, read_only: bool) -> Result<Self> {
        NativeSchema::SensorFixture.version()?;
        let conn = if read_only {
            connect_with_access(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?
        } else {
            connect(path)?
        };
        Self::load_existing_schema(conn, NativeSchema::SensorFixture)
    }

    #[cfg(test)]
    pub(super) fn complete_sensor_evaluation(
        &mut self,
        origin: &SensorEvaluationOrigin<'_>,
        invocation: &Invocation,
        completion: &Completion,
        bundle: &ResultBundle,
        cas: &LocalArtifacts,
        deadline: Instant,
    ) -> Result<Receipt> {
        let evidence =
            self.prepare_sensor_result(origin, invocation, completion, bundle, cas, deadline)?;
        self.complete_with(completion, Some(bundle), None, None, evidence, None, None)
    }

    #[cfg(test)]
    fn prepare_sensor_result<'a>(
        &self,
        origin: &'a SensorEvaluationOrigin<'a>,
        invocation: &'a Invocation,
        completion: &'a Completion,
        bundle: &'a ResultBundle,
        cas: &LocalArtifacts,
        deadline: Instant,
    ) -> Result<Evidence<'a>> {
        let mut evidence =
            self.sensor_evidence(origin, invocation, completion, bundle, None, None)?;
        evidence.verify_result(cas, deadline)?;
        Ok(evidence)
    }

    #[cfg(test)]
    /// Metadata-only completion retry, never permission to accept afresh.
    pub(super) fn replay_sensor_evaluation(
        &mut self,
        origin: &SensorEvaluationOrigin<'_>,
        invocation: &Invocation,
        completion: &Completion,
        bundle: &ResultBundle,
    ) -> Result<Receipt> {
        let evidence = self.sensor_evidence(origin, invocation, completion, bundle, None, None)?;
        self.complete_with(completion, Some(bundle), None, None, evidence, None, None)
    }

    fn sensor_evidence<'a>(
        &self,
        origin: &'a SensorEvaluationOrigin<'a>,
        invocation: &'a Invocation,
        completion: &'a Completion,
        bundle: &'a ResultBundle,
        targets: Option<&'a [&'a CatalogTaskCut]>,
        mapped: Option<&'a MappedPolicy<'a>>,
    ) -> Result<Evidence<'a>> {
        let configured = matches!(self.schema, NativeSchema::Configured);
        #[cfg(test)]
        let fixture = matches!(self.schema, NativeSchema::SensorFixture);
        #[cfg(not(test))]
        let fixture = false;
        require((configured && targets.is_some()) || (fixture && targets.is_none()))?;
        let evidence = Evidence {
            origin,
            invocation,
            completion,
            bundle,
            prepared: None,
            mapped,
            targets,
            #[cfg(test)]
            issued_selection: false,
        };
        evidence.check_target(&self.deployment, completion, bundle)?;
        Ok(evidence)
    }

    /// Complete one stock catalog evaluator using owner-selected targets.
    /// The worker can emit request keys, but cannot supply the catalog cut's
    /// executable definition, inputs, or output contract.
    pub fn complete_catalog_sensor(
        &mut self,
        origin: &SensorEvaluationOrigin<'_>,
        targets: &[&CatalogTaskCut],
        invocation: &Invocation,
        completion: &Completion,
        bundle: &ResultBundle,
        verified: Option<(&LocalArtifacts, Instant)>,
    ) -> Result<Receipt> {
        let evidence =
            self.sensor_evidence(origin, invocation, completion, bundle, Some(targets), None)?;
        self.complete_catalog_sensor_evidence(evidence, verified)
    }

    /// Complete or replay a mapped catalog evaluator through the same fenced
    /// acceptance as an ordinary catalog sensor. The returned report is
    /// authenticated at the original workspace cut and baseline, including
    /// on a metadata-only replay. A newer Snapshot may reopen those cuts.
    ///
    /// The workspace reader is consumed and closed once the cut-pinned
    /// evidence has been read, before CAS verification and the durable native
    /// commit. The commit needs only the owned evidence: its commitment is
    /// bound to the invocation inputs, and the write transaction rechecks the
    /// retained invocation, attempt fence, cursor revision and target pins.
    /// A flush stall therefore never consumes the reader lifetime or holds
    /// the workspace content guard.
    pub fn complete_mapped_catalog_sensor<'a>(
        &mut self,
        origin: &SensorEvaluationOrigin<'_>,
        source: (
            Snapshot<'_>,
            MappedConditionQuery<'_>,
            impl Into<MappedSensorTarget<'a>>,
        ),
        invocation: &Invocation,
        completion: &Completion,
        bundle: &ResultBundle,
        verified: Option<(&LocalArtifacts, Instant)>,
    ) -> Result<(Receipt, serde_json::Value)> {
        let (snapshot, query, target) = source;
        let target = target.into();
        let targets = [target.cut];
        let mapped = MappedPolicy::read(origin, &snapshot, query, target)?;
        drop(snapshot);
        #[cfg(test)]
        after_mapped_read::run();
        let evidence = self.sensor_evidence(
            origin,
            invocation,
            completion,
            bundle,
            Some(&targets),
            Some(&mapped),
        )?;
        let receipt = self.complete_catalog_sensor_evidence(evidence, verified)?;
        Ok((receipt, mapped.report))
    }

    fn complete_catalog_sensor_evidence(
        &mut self,
        mut evidence: Evidence<'_>,
        verified: Option<(&LocalArtifacts, Instant)>,
    ) -> Result<Receipt> {
        if let Some((cas, deadline)) = verified {
            evidence.verify_result(cas, deadline)?;
        }
        // With no CAS, the writer can only compare an already accepted result.
        self.complete_with(
            evidence.completion,
            Some(evidence.bundle),
            None,
            None,
            evidence,
            None,
            None,
        )
    }
}

impl Evidence<'_> {
    fn verify_result(&mut self, cas: &LocalArtifacts, deadline: Instant) -> Result<()> {
        // No filesystem work in the writer. Decode only durable bytes that
        // independently match the attempt's reference.
        let reference = bundle::artifact_return(self.bundle).ok_or(Rejection::Invalid)?;
        cas.verify_durable(reference, sensor::WIRE.bytes as u64, deadline)
            .map_err(CommandError::Artifact)?;
        self.prepared = Some(
            self.origin
                .read_result(reference, cas, deadline, self.mapped)?,
        );
        Ok(())
    }

    fn check_target(
        &self,
        deployment: &Deployment,
        completion: &Completion,
        bundle: &ResultBundle,
    ) -> Result<()> {
        sensor::check_identity(
            deployment,
            self.origin,
            self.invocation,
            completion,
            self.targets,
            self.mapped,
        )?;
        require(
            self.completion == completion
                && self.bundle.canonical_bytes() == bundle.canonical_bytes()
                && bundle::artifact_return(bundle).is_some()
                && bundle.workspace() == deployment.namespace
                && bundle.outcome_digest() == completion.outcome
                && bundle.status() == completion.status,
        )
    }

    pub(in crate::native_task) fn stage_fresh(
        &self,
        tx: &Connection,
        deployment: &Deployment,
        completion: &Completion,
        bundle: &ResultBundle,
    ) -> Result<()> {
        let evaluation = self.prepared.as_ref().ok_or(Rejection::Conflict)?;
        #[cfg(test)]
        if self.targets.is_none()
            && !self.issued_selection
            && evaluation.requests.iter().any(gated_root::reserves)
        {
            return Err(Rejection::Conflict.into());
        }
        self.check_target(deployment, completion, bundle)?;
        sensor::check_retained_invocation(tx, self.origin, self.invocation)?;
        require(
            evaluation.trigger == self.origin.trigger
                && evaluation.id == self.origin.occurrence
                && evaluation.expected_revision == self.origin.cursor.revision,
        )?;
        let pins = self.targets.map(sensor::catalog_target_pins).transpose()?;
        let mut requested = BTreeSet::new();
        for request in &evaluation.requests {
            let cut = request.catalog_cut()?.ok_or(Rejection::Invalid)?;
            let permitted = if let Some(pins) = &pins {
                let index = pins
                    .iter()
                    .position(|pin| pin == cut)
                    .ok_or(Rejection::Conflict)?;
                requested.insert(index);
                true
            } else {
                catalog::read_cut(tx, cut)?.is_some()
            };
            if !permitted {
                return Err(Rejection::Conflict.into());
            }
        }
        let revision = evaluation
            .validated_next_revision()
            .ok_or(Rejection::Invalid)?;
        accept_in_transaction(
            tx,
            deployment,
            evaluation,
            revision,
            EvaluationKind::FreshSensor(self.origin.cursor),
        )?;
        if let Some(scope) = self.mapped.and_then(|policy| policy.scope) {
            for request in &evaluation.requests {
                scope.stage(tx, self.origin.trigger, &request.key)?;
            }
        }
        if let (Some(targets), Some(pins)) = (self.targets, pins) {
            for index in requested {
                catalog::publish_cut(tx, targets[index], pins[index].clone())?;
            }
        }
        Ok(())
    }

    /// Called after the canonical accepted row and its outbox event exist in
    /// this same transaction, not after COMMIT.
    pub(in crate::native_task) fn bind(
        &self,
        tx: &Connection,
        completion: &Completion,
    ) -> Result<()> {
        let evaluation = self.prepared.as_ref().ok_or(Rejection::Conflict)?;
        tx.execute(
            "INSERT INTO sensor_acceptance
             (trigger_key, evaluation_id, commit_id, input_digest, evaluation_digest)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                evaluation.trigger,
                evaluation.id,
                completion.commit,
                self.invocation.inputs,
                evaluation_digest(evaluation)?
            ],
        )?;
        Ok(())
    }
}

/// A bound success cannot use another completion route, even before a
/// receipt exists. Unrelated tasks and definitive ordinary failures keep
/// their existing behavior.
pub(in crate::native_task) fn require_attachment(
    tx: &Connection,
    completion: &Completion,
) -> Result<()> {
    if completion.status == OutcomeStatus::Succeeded
        && read_invocation(tx, &completion.fence.invocation)?
            .is_some_and(|stored| stored.invocation.output_contract == sensor_output_contract())
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

#[cfg(test)]
pub(super) fn require_unbound(tx: &Connection, evaluation: &TriggerEvaluation) -> Result<()> {
    if evaluation.requests.iter().any(gated_root::reserves) {
        return Err(Rejection::Conflict.into());
    }
    let bound: bool = tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM sensor_acceptance
         WHERE (trigger_key, evaluation_id) = (?1, ?2))",
        params![evaluation.trigger, evaluation.id],
        |row| row.get(0),
    )?;
    if bound {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

// Registration must not redirect existing ordinary intents to the
// schedule-only consumer, even before the first logical run is created.
#[cfg(test)]
pub(super) fn require_not_sensor_trigger(tx: &Connection, trigger: &str) -> Result<()> {
    let sensor: bool = tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM sensor_acceptance WHERE trigger_key = ?1)",
        [trigger],
        |row| row.get(0),
    )?;
    if sensor {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

pub(in crate::native_task) fn compare_replay(
    tx: &Connection,
    deployment: &Deployment,
    completion: &Completion,
    bundle: Option<&ResultBundle>,
    evidence: Option<&Evidence<'_>>,
) -> Result<()> {
    let binding = tx
        .query_row(
            "SELECT trigger_key, evaluation_id, input_digest, evaluation_digest
             FROM sensor_acceptance WHERE commit_id = ?1",
            [&completion.commit],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                ))
            },
        )
        .optional()?;
    let (trigger, occurrence, input, digest, evidence) = match (binding, evidence) {
        (None, None) => return require_attachment(tx, completion),
        (Some((trigger, occurrence, input, digest)), Some(evidence)) => {
            (trigger, occurrence, input, digest, evidence)
        }
        _ => return Err(Rejection::Conflict.into()),
    };
    evidence.check_target(deployment, completion, bundle.ok_or(Rejection::Invalid)?)?;
    let origin = evidence.origin;
    if trigger != origin.trigger
        || occurrence != origin.occurrence
        || input != evidence.invocation.inputs
    {
        return Err(Rejection::Conflict.into());
    }
    sensor::check_retained_invocation(tx, origin, evidence.invocation)?;
    sensor::check_original_cursor(tx, origin)?;
    let accepted = read_evaluation(tx, &trigger, &occurrence)?.ok_or(CommandError::Format)?;
    if accepted.expected_revision != origin.cursor.revision
        || evaluation_digest(&accepted)? != digest
    {
        return Err(CommandError::Format);
    }
    if let Some(mapped) = evidence.mapped {
        mapped.check_requests(&accepted.requests)?;
        if let Some(scope) = mapped.scope {
            for request in &accepted.requests {
                SensorTargetSlice::compare(tx, &trigger, &request.key, scope)?;
            }
        }
    }
    if evidence
        .prepared
        .as_ref()
        .is_some_and(|prepared| prepared != &accepted)
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

/// Commit to the decoded ordered proposal as well as to the raw artifact
/// identity (which is already in the canonical accepted bundle). This checks
/// the exact retained cursor and request links without reopening CAS.
fn evaluation_digest(evaluation: &TriggerEvaluation) -> Result<String> {
    evaluation
        .validated_next_revision()
        .ok_or(CommandError::Format)?;
    let mut bytes = b"rustflow/native/sensor-accepted-proposal/v1\0".to_vec();
    bytes.extend_from_slice(&evaluation.expected_revision.to_be_bytes());
    bytes.extend_from_slice(&(evaluation.next_cursor.len() as u32).to_be_bytes());
    bytes.extend_from_slice(&evaluation.next_cursor);
    for request in &evaluation.requests {
        let cut = request.catalog_cut()?.ok_or(CommandError::Format)?;
        bytes.extend_from_slice(request.key.as_bytes());
        bytes.push(0); // valid keys cannot contain NUL; cut pins are fixed length.
        bytes.extend_from_slice(cut.as_bytes());
    }
    Ok(blob_digest(&bytes))
}

/// Distinguish a fenced evaluator acceptance from a detached evaluation
/// that links the same deduplicated request. Use the caller's read snapshot.
#[cfg(test)]
pub(super) fn require_sensor_acceptance(
    conn: &Connection,
    trigger: &str,
    occurrence: &str,
) -> Result<TriggerEvaluation> {
    let digest: String = conn
        .query_row(
            "SELECT evaluation_digest FROM sensor_acceptance
             WHERE (trigger_key, evaluation_id) = (?1, ?2)",
            params![trigger, occurrence],
            |row| row.get(0),
        )
        .optional()?
        .ok_or(Rejection::Stale)?;
    let evaluation = read_evaluation(conn, trigger, occurrence)?.ok_or(CommandError::Format)?;
    if evaluation_digest(&evaluation)? != digest {
        return Err(CommandError::Format);
    }
    Ok(evaluation)
}

/// Ordering hook between the mapped evidence read and the native commit.
#[cfg(test)]
pub(crate) mod after_mapped_read {
    use std::cell::Cell;

    thread_local! {
        static HOOK: Cell<Option<Box<dyn FnOnce()>>> = const { Cell::new(None) };
    }

    /// Run `hook` once, on this thread, after the next mapped evidence read.
    pub(crate) fn set(hook: impl FnOnce() + 'static) {
        HOOK.with(|cell| cell.set(Some(Box::new(hook))));
    }

    pub(super) fn run() {
        if let Some(hook) = HOOK.with(Cell::take) {
            hook();
        }
    }
}
