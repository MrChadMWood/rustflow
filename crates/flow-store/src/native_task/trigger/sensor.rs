//! Read-only binding for one local ordinary evaluator result. The checked
//! proposal is not an acceptance receipt and this module cannot enqueue it.

use super::mapped_sensor::{self, MappedPolicy};
use super::{
    EvaluationKind, MAX_TRIGGER_CURSOR_BYTES, MAX_TRIGGER_REQUESTS, Rejection, Result,
    SqliteTaskStore, TriggerCursor, TriggerEvaluation, TriggerRequest, accept_in_transaction,
    require, valid_key,
};
use crate::{
    native_artifacts::LocalArtifacts,
    native_task::{
        CommandError, Completion, Deployment, Invocation, InvocationId, OutcomeStatus, Receipt,
        bundle, lookup, read_invocation, require_active, valid_digest, valid_fence,
    },
};
use flow_model::{
    Limits, artifact_ref::ArtifactRef, identity::blob_digest, json, native_trigger::CatalogTaskCut,
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::Deserialize;
use std::{collections::BTreeSet, time::Instant};

const FORMAT: &str = "sensor-evaluation-v1";
const CATALOG_PREFIX: &str = "ordinary-sensor-v1:";
const RESET_PREFIX: &str = "sensor-reset-v1:";
pub const MAX_CATALOG_SENSOR_TARGETS: usize = 8;

pub(super) fn catalog_target_pins(targets: &[&CatalogTaskCut]) -> Result<Vec<String>> {
    require((1..=MAX_CATALOG_SENSOR_TARGETS).contains(&targets.len()))?;
    let pins = targets
        .iter()
        .map(|target| super::catalog::sensor_target_digest(target))
        .collect::<Result<Vec<_>>>()?;
    require(pins.iter().collect::<BTreeSet<_>>().len() == pins.len())?;
    Ok(pins)
}

pub(super) fn is_catalog_sensor(trigger: &str) -> bool {
    trigger.strip_prefix(CATALOG_PREFIX).is_some_and(valid_key)
}

pub(super) fn is_reset_id(id: &str) -> bool {
    id.starts_with(RESET_PREFIX)
}
pub(super) const WIRE: Limits = Limits {
    bytes: 32 * 1024,
    nodes: 1 + 3 + MAX_TRIGGER_CURSOR_BYTES + 3 * MAX_TRIGGER_REQUESTS,
    depth: 3,
    integer_digits: 3,
};

/// Output-contract pin for a successful ordinary local-JSON return, with no
/// asset outputs or checks. Reserved for trusted sensor planners.
pub fn sensor_output_contract() -> String {
    blob_digest(b"rustflow/native/sensor-evaluation-output/v1\0")
}

/// Original planner inputs. A new occurrence uses a head snapshot; replay
/// uses the cursor retained immediately before the original acceptance.
pub struct SensorEvaluationOrigin<'a> {
    pub deployment: &'a Deployment,
    pub trigger: &'a str,
    pub occurrence: &'a str,
    pub cursor: &'a TriggerCursor,
    pub source_input: &'a str,
}

impl SensorEvaluationOrigin<'_> {
    /// The stock evaluator's definition and task are selected by the owner.
    /// Different occurrences never share a fence or collide with trigger runs.
    pub fn catalog_invocation(
        &self,
        task: &str,
        definition: &str,
        targets: &[&CatalogTaskCut],
    ) -> Result<Invocation> {
        self.catalog_invocation_with_policy(task, definition, targets, None)
    }

    pub(super) fn catalog_invocation_with_policy(
        &self,
        task: &str,
        definition: &str,
        targets: &[&CatalogTaskCut],
        mapped: Option<&MappedPolicy<'_>>,
    ) -> Result<Invocation> {
        require(is_catalog_sensor(self.trigger) && !is_reset_id(self.occurrence))?;
        require(mapped_sensor::reserves_trigger(self.trigger) == mapped.is_some())?;
        let occurrence = flow_model::native_task::trigger_run_id(
            &self.deployment.namespace,
            self.trigger,
            self.occurrence,
        )
        .ok_or(Rejection::Invalid)?;
        let id = InvocationId {
            run: blob_digest(format!("rustflow/sensor-evaluator-run/v1\0{occurrence}").as_bytes()),
            revision: definition.into(),
            task: task.into(),
        };
        let invocation = Invocation {
            inputs: self.catalog_inputs(&id, targets, mapped)?,
            id,
            definition: definition.into(),
            output_contract: sensor_output_contract(),
            loss_policy: flow_model::native_task::LossPolicy::Hold,
        };
        require(invocation.is_valid())?;
        Ok(invocation)
    }

    fn catalog_inputs(
        &self,
        id: &InvocationId,
        targets: &[&CatalogTaskCut],
        mapped: Option<&MappedPolicy<'_>>,
    ) -> Result<String> {
        let source = self.input_digest(id)?;
        let pins = catalog_target_pins(targets)?;
        if let Some(mapped) = mapped {
            let [target] = pins.as_slice() else {
                return Err(Rejection::Invalid.into());
            };
            return Ok(mapped.invocation_inputs(&source, target));
        }
        // Keep the existing exact single-target identity. A larger list is
        // ordered because the evaluator can choose targets by position.
        if let [target] = pins.as_slice() {
            return Ok(blob_digest(
                format!("rustflow/sensor-catalog-input/v1\0{source}\0{target}").as_bytes(),
            ));
        }
        Ok(blob_digest(
            format!(
                "rustflow/sensor-catalog-inputs/v1\0{source}\0{}",
                pins.join("\0")
            )
            .as_bytes(),
        ))
    }

    /// Bind the deployed invocation identity, original sensor occurrence and
    /// exact input (including cursor bytes, not just the revision).
    pub fn input_digest(&self, id: &InvocationId) -> Result<String> {
        require(
            id.is_valid()
                && [
                    self.deployment.namespace.as_str(),
                    &self.deployment.incarnation,
                    self.trigger,
                    self.occurrence,
                ]
                .into_iter()
                .all(valid_key)
                && valid_digest(self.source_input)
                && (0..i64::MAX).contains(&self.cursor.revision)
                && self.cursor.value.len() <= MAX_TRIGGER_CURSOR_BYTES,
        )?;
        let mut bytes = b"rustflow/native/sensor-evaluation-input/v1\0".to_vec();
        for field in [
            &self.deployment.namespace,
            &self.deployment.incarnation,
            &id.run,
            &id.revision,
            &id.task,
            self.trigger,
            self.occurrence,
            self.source_input,
        ] {
            bytes.extend_from_slice(field.as_bytes());
            bytes.push(0); // All textual fields are validated ASCII with no NUL.
        }
        bytes.extend_from_slice(&self.cursor.revision.to_be_bytes());
        bytes.extend_from_slice(&self.cursor.value);
        Ok(blob_digest(&bytes))
    }

    pub(super) fn read_result(
        &self,
        reference: &ArtifactRef,
        artifacts: &LocalArtifacts,
        deadline: Instant,
        mapped: Option<&MappedPolicy<'_>>,
    ) -> Result<TriggerEvaluation> {
        let bytes = artifacts
            .read_verified(reference, WIRE.bytes as u64, deadline)
            .map_err(CommandError::Artifact)?;
        self.decode(&bytes, mapped)
    }

    fn decode(&self, bytes: &[u8], mapped: Option<&MappedPolicy<'_>>) -> Result<TriggerEvaluation> {
        let wire = json::parse(bytes, WIRE).map_err(|_| Rejection::Invalid)?;
        let result: SensorResult = serde_json::from_value(wire).map_err(|_| Rejection::Invalid)?;
        require(result.format == FORMAT && result.requests.len() <= MAX_TRIGGER_REQUESTS)?;
        let mut evaluation = TriggerEvaluation {
            trigger: self.trigger.into(),
            id: self.occurrence.into(),
            expected_revision: self.cursor.revision,
            next_cursor: result.next_cursor,
            requests: result
                .requests
                .into_iter()
                .map(|request| {
                    TriggerRequest::for_catalog_cut(&request.key, &request.catalog_cut)
                        .filter(|r| !flow_core::schedule::reserves_schedule_delivery(r))
                        .ok_or(Rejection::Invalid)
                })
                .collect::<std::result::Result<_, _>>()?,
        };
        if let Some(mapped) = mapped {
            mapped.check_requests(&evaluation.requests)?;
            evaluation.requests.truncate(1);
        }
        require(evaluation.validated_next_revision().is_some())?;
        Ok(evaluation)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SensorResult {
    format: String,
    next_cursor: Vec<u8>,
    requests: Vec<CatalogRequest>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CatalogRequest {
    key: String,
    catalog_cut: String,
}

pub(super) fn check_identity(
    deployment: &Deployment,
    origin: &SensorEvaluationOrigin<'_>,
    invocation: &Invocation,
    completion: &Completion,
    targets: Option<&[&CatalogTaskCut]>,
    mapped: Option<&MappedPolicy<'_>>,
) -> Result<()> {
    let selected = if let Some(targets) = targets {
        invocation
            == &origin.catalog_invocation_with_policy(
                &invocation.id.task,
                &invocation.definition,
                targets,
                mapped,
            )?
    } else {
        !mapped_sensor::reserves_trigger(origin.trigger)
            && invocation.inputs == origin.input_digest(&invocation.id)?
    };
    require(
        invocation.is_valid()
            && selected
            && invocation.output_contract == sensor_output_contract()
            && origin.deployment == deployment
            && &completion.fence.deployment == origin.deployment
            && completion.fence.invocation == invocation.id
            && valid_fence(&completion.fence)
            && valid_key(&completion.commit)
            && completion.status == OutcomeStatus::Succeeded,
    )
}

pub(super) fn check_retained_invocation(
    tx: &Connection,
    origin: &SensorEvaluationOrigin<'_>,
    invocation: &Invocation,
) -> Result<()> {
    let stored = read_invocation(tx, &invocation.id)?.ok_or(Rejection::Stale)?;
    if &stored.invocation != invocation {
        return Err(Rejection::Conflict.into());
    }
    let registered_schedule: bool = tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM daily_schedule_registration WHERE trigger_key = ?1)",
        [origin.trigger],
        |row| row.get(0),
    )?;
    if registered_schedule {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

pub(super) fn check_original_cursor(
    tx: &Connection,
    origin: &SensorEvaluationOrigin<'_>,
) -> Result<()> {
    // Check immutable history, not the head, even if the trigger has advanced.
    let original = cursor_at(tx, origin.trigger, origin.cursor.revision)?;
    if original.as_ref() != Some(&origin.cursor.value) {
        return Err(Rejection::Stale.into());
    }
    Ok(())
}

fn cursor_at(tx: &Connection, trigger: &str, revision: i64) -> Result<Option<Vec<u8>>> {
    Ok(if revision == 0 {
        Some(Vec::new())
    } else {
        tx.query_row(
            "SELECT cursor FROM trigger_evaluation WHERE trigger_key = ?1 AND revision = ?2",
            params![trigger, revision],
            |row| row.get::<_, Vec<u8>>(0),
        )
        .optional()?
    })
}

impl SqliteTaskStore {
    /// Append an owner-requested reset to a stock sensor's history. Rewind
    /// the evaluator's bytes, never the native revision or request identity.
    pub fn reset_catalog_sensor_cursor(
        &mut self,
        trigger: &str,
        reset_id: &str,
        original: &TriggerCursor,
    ) -> Result<TriggerCursor> {
        require(
            matches!(self.schema, super::super::NativeSchema::Configured)
                && is_catalog_sensor(trigger)
                && valid_key(reset_id)
                && original.revision > 0
                && original.value.len() <= MAX_TRIGGER_CURSOR_BYTES,
        )?;
        let evaluation = TriggerEvaluation {
            trigger: trigger.into(),
            id: format!("{RESET_PREFIX}{reset_id}"),
            expected_revision: original.revision,
            next_cursor: Vec::new(),
            requests: Vec::new(),
        };
        let revision = evaluation
            .validated_next_revision()
            .ok_or(Rejection::Invalid)?;
        self.write(|tx, deployment| {
            // Check the full original cursor even when replaying an older
            // reset that has already been followed by a new evaluation.
            if cursor_at(tx, trigger, original.revision)?.as_ref() != Some(&original.value) {
                return Err(Rejection::Stale.into());
            }
            accept_in_transaction(
                tx,
                deployment,
                &evaluation,
                revision,
                EvaluationKind::SensorReset(original),
            )
            .map(|(cursor, _)| cursor)
        })
    }

    /// Select the exact original cursor on a retained occurrence; otherwise
    /// read the head. No admission, body execution or delivery occurs here.
    pub fn catalog_sensor_cursor(
        &self,
        trigger: &str,
        occurrence: &str,
    ) -> Result<(TriggerCursor, Option<Receipt>)> {
        require(
            matches!(self.schema, super::super::NativeSchema::Configured)
                && is_catalog_sensor(trigger)
                && valid_key(trigger)
                && valid_key(occurrence)
                && !is_reset_id(occurrence),
        )?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let accepted = tx
            .query_row(
                "SELECT a.commit_id, e.revision FROM sensor_acceptance a
             JOIN trigger_evaluation e USING (trigger_key, evaluation_id)
             WHERE (a.trigger_key, a.evaluation_id) = (?1, ?2)",
                params![trigger, occurrence],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
            )
            .optional()?;
        let result = match accepted {
            None => (super::read_cursor(&tx, trigger)?, None),
            Some((commit, revision)) => {
                let revision = revision
                    .checked_sub(1)
                    .filter(|v| *v >= 0)
                    .ok_or(CommandError::Format)?;
                let value = cursor_at(&tx, trigger, revision)?.ok_or(CommandError::Format)?;
                let receipt = lookup(&tx, &self.deployment.namespace, &commit)?
                    .ok_or(CommandError::Format)?;
                (TriggerCursor { revision, value }, Some(receipt))
            }
        };
        tx.commit()?;
        Ok(result)
    }

    /// Reopen one already accepted evaluator result against trusted planner
    /// inputs and the original receipt. Suitable for a read-only SQLite
    /// connection. Returns a proposal, not dispatch authority or an ACK.
    /// The bounded CAS read happens outside the SQLite snapshot.
    #[doc(hidden)]
    pub fn read_sensor_evaluation(
        &self,
        origin: &SensorEvaluationOrigin<'_>,
        invocation: &Invocation,
        receipt: &Receipt,
        artifacts: &LocalArtifacts,
        deadline: Instant,
    ) -> Result<TriggerEvaluation> {
        let completion = &receipt.completion;
        check_identity(&self.deployment, origin, invocation, completion, None, None)?;
        let reference = {
            let tx = self.conn.unchecked_transaction()?;
            require_active(&tx, origin.deployment)?;
            check_retained_invocation(&tx, origin, invocation)?;
            if lookup(&tx, &origin.deployment.namespace, &completion.commit)?.as_ref()
                != Some(receipt)
            {
                return Err(Rejection::Conflict.into());
            }
            check_original_cursor(&tx, origin)?;
            let bundle = self
                .read_bundle(&tx, &completion.commit)?
                .ok_or(Rejection::Conflict)?;
            require(bundle.outcome_digest() == completion.outcome)?;
            let reference = bundle::artifact_return(&bundle)
                .ok_or(Rejection::Invalid)?
                .clone();
            tx.commit()?;
            reference
        };
        origin.read_result(&reference, artifacts, deadline, None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn sensor_result_bounds_and_catalog_only_shape() {
        let origin = SensorEvaluationOrigin {
            deployment: &Deployment {
                namespace: "test".into(),
                incarnation: "deployment".into(),
            },
            trigger: "sensor",
            occurrence: "poll",
            cursor: &TriggerCursor::default(),
            source_input: &blob_digest(b"source"),
        };
        let cut = blob_digest(b"test catalog cut");
        let request = |key: &str| json!({"key": key, "catalog_cut": cut});
        let wire = |cursor: serde_json::Value, requests: Vec<serde_json::Value>| {
            serde_json::to_vec(&json!({
                "format": FORMAT, "next_cursor": cursor, "requests": requests
            }))
            .unwrap()
        };
        let full_page: Vec<_> = (0..MAX_TRIGGER_REQUESTS)
            .map(|index| request(&format!("{}-{index:02}", "x".repeat(125))))
            .collect();
        let full = origin
            .decode(
                &wire(
                    json!(vec![255u8; MAX_TRIGGER_CURSOR_BYTES]),
                    full_page.clone(),
                ),
                None,
            )
            .unwrap();
        assert_eq!(full.next_cursor, vec![255; MAX_TRIGGER_CURSOR_BYTES]);
        assert_eq!(full.requests.len(), MAX_TRIGGER_REQUESTS);
        assert_eq!(full.requests[0].catalog_cut().unwrap(), Some(cut.as_str()));
        let mut oversized_page = full_page;
        oversized_page.push(request("extra"));
        for invalid in [
            wire(json!(vec![0u8; MAX_TRIGGER_CURSOR_BYTES + 1]), vec![]),
            wire(json!([256]), vec![]),
            wire(json!([]), oversized_page),
            wire(json!([]), vec![request("dup"), request("dup")]),
            wire(json!([]), vec![request("schedule-tick-v1:test")]),
            wire(json!([]), vec![json!({"key": "x", "payload": "opaque"})]),
            wire(
                json!([]),
                vec![json!({"key": "x", "catalog_cut": "latest"})],
            ),
            br#"{"format":"sensor-evaluation-v1","next_cursor":[],"requests":[],"occurrence":"forged"}"#
                .to_vec(),
            br#"{"format":"sensor-evaluation-v1","next_cursor":[],"next_cursor":[0],"requests":[]}"#
                .to_vec(),
            vec![b' '; WIRE.bytes + 1],
        ] {
            assert!(matches!(
                origin.decode(&invalid, None),
                Err(CommandError::Rejected(Rejection::Invalid))
            ));
        }
        assert!(
            origin
                .decode(&wire(json!([]), vec![]), None)
                .unwrap()
                .requests
                .is_empty()
        );
    }
}
