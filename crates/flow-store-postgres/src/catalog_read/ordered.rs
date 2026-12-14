//! A bounded catalog cut of the original local ordered merge and audit.
use super::*;
use crate::ordered_consumption::{LOCAL_ORDERS_INBOX, LOCAL_ORDERS_MERGE, OrderedStatusEvidence};
use flow_model::{native_consumption::ConsumptionScope, native_task::EmptyCapture};
use flow_store::native_task::{
    CatalogConfirmedConsumption, CatalogConsumptionEvidence, CatalogConsumptionPoint,
    CatalogConsumptionSelection,
};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Expected {
    Accepted { commit: String },
    Held { generation: i64 },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Point {
    scope: ConsumptionScope,
    invocation: InvocationId,
    producer_commit: String,
    materialization: String,
    attempt: String,
    expected: Expected,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogOrderedSelection {
    original: Point,
    audit: Point,
    changed: Option<Point>,
    completed_empty: Option<String>,
}

pub struct CatalogOrderedRead {
    pub original: CatalogOrderedPoint,
    pub audit: CatalogOrderedPoint,
    pub changed: Option<CatalogOrderedPoint>,
    pub completed_empty: Option<(String, EmptyCapture)>,
}

pub struct CatalogOrderedPoint {
    pub input: CatalogConsumptionPoint,
    pub fence: Fence,
    pub hold_generation: Option<i64>,
}

impl PostgresTasks {
    /// Read exact named attempts and their original ordered declarations
    /// using one passive snapshot. No current business state or artifact IO.
    pub fn read_catalog_local_ordered(
        client: &mut Client,
        deployment: &Deployment,
        selection: &CatalogOrderedSelection,
    ) -> Result<(CatalogAcceptedRun, CatalogOrderedRead), Error> {
        let CatalogOrderedSelection {
            original,
            audit,
            changed,
            completed_empty,
        } = selection;
        validate(
            valid_deployment(deployment)
                && original.scope.target() == LOCAL_ORDERS_MERGE
                && audit.scope.target() == LOCAL_ORDERS_INBOX
                && original.materialization == audit.materialization
                && original.producer_commit == audit.producer_commit
                && changed.as_ref().is_none_or(|point| {
                    point.scope == original.scope
                        && point.materialization != original.materialization
                        && point.invocation != original.invocation
                }),
        )?;
        let mut tx = read_transaction(client)?;
        let captured_at = pin(&mut tx, deployment)?;
        verify_attach_format(&mut tx)?;
        let original = point_at(&mut tx, deployment, original)?;
        let audit = point_at(&mut tx, deployment, audit)?;
        let changed = changed
            .as_ref()
            .map(|point| point_at(&mut tx, deployment, point))
            .transpose()?;
        validate(
            original.changed_rows().is_none_or(|rows| rows == 0)
                && audit.changed_rows().is_some()
                && changed.as_ref().is_none_or(|point| {
                    original.changed_rows() == Some(0)
                        && point.changed_rows() == Some(1)
                        && point.source_revision() > original.source_revision()
                }),
        )?;
        let completed_empty = completed_empty
            .as_deref()
            .map(|commit| empty_at(&mut tx, deployment, &original, commit))
            .transpose()?;
        let tasks = std::iter::once(&original)
            .chain(changed.iter())
            .filter_map(|point| {
                let CatalogConsumptionEvidence::Confirmed(confirmed) = &point.input.evidence else {
                    return None;
                };
                Some(CatalogAcceptedTask {
                    receipt: confirmed.consumer_receipt.clone(),
                    attempts: vec![(point.fence.attempt.clone(), "accepted success".into())],
                })
            })
            .collect();
        tx.commit()?;
        let run = CatalogAcceptedRun {
            deployment: deployment.clone(),
            captured_at,
            tasks,
            assets: vec![],
            archives: vec![],
        };
        Ok((
            run,
            CatalogOrderedRead {
                original,
                audit,
                changed,
                completed_empty,
            },
        ))
    }
}

impl CatalogOrderedPoint {
    fn source_revision(&self) -> i64 {
        // The stock exact resolver verified a singleton at after + 1.
        self.input.requested.capture.as_request().after + 1
    }

    fn changed_rows(&self) -> Option<u64> {
        match &self.input.evidence {
            CatalogConsumptionEvidence::Unknown => None,
            CatalogConsumptionEvidence::Confirmed(point) => Some(point.confirmation.changed_rows()),
        }
    }
}

fn point_at(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    point: &Point,
) -> Result<CatalogOrderedPoint, Error> {
    validate(valid_key(&point.attempt))?;
    let (exact, intent, producer, status) = PostgresTasks::read_catalog_local_ordered_at(
        tx,
        deployment,
        &point.invocation,
        &point.scope,
        &point.producer_commit,
        &point.materialization,
    )?;
    let row = tx.query_one(LOOKUP, &[&producer.commit])?;
    let producer_receipt = receipt(row, &deployment.namespace);
    validate(producer_receipt.completion.fence.deployment == *deployment)?;
    let (fence, hold_generation, evidence) = match (status, &point.expected) {
        (OrderedStatusEvidence::Accepted(receipt, confirmation), Expected::Accepted { commit })
            if &receipt.completion.commit == commit =>
        {
            (
                receipt.completion.fence.clone(),
                None,
                CatalogConsumptionEvidence::Confirmed(Box::new(CatalogConfirmedConsumption {
                    consumer_receipt: receipt,
                    confirmation,
                })),
            )
        }
        (OrderedStatusEvidence::Held { hold, fence }, Expected::Held { generation })
            if hold.summary.generation == *generation =>
        {
            (
                fence,
                Some(*generation),
                CatalogConsumptionEvidence::Unknown,
            )
        }
        _ => return Err(Rejection::Conflict.into()),
    };
    validate(fence.attempt == point.attempt)?;
    let [materialization] = producer
        .materializations
        .try_into()
        .map_err(|_| Error::Invariant)?;
    Ok(CatalogOrderedPoint {
        fence,
        hold_generation,
        input: CatalogConsumptionPoint {
            requested: CatalogConsumptionSelection {
                deployment: deployment.clone(),
                capture: exact,
                producer_commit: producer.commit,
                consumer_invocation: point.invocation.clone(),
                operation: intent.operation().into(),
            },
            input_selection_digest: intent.selection_digest().into(),
            producer_receipt,
            materialization,
            evidence,
        },
    })
}

fn empty_at(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    original: &CatalogOrderedPoint,
    commit: &str,
) -> Result<(String, EmptyCapture), Error> {
    validate(valid_key(commit))?;
    let source = original.input.requested.capture.as_request().source;
    let row = tx
        .query_opt(
            "SELECT revision,next_cursor,window_digest,schema_digest
         FROM flow_native_v1.source_capture
         WHERE commit_id = $1 AND source = $2 AND revision > 0 AND revision < $3
           AND batch_digest IS NULL",
            &[&commit, &source, &original.source_revision()],
        )?
        .ok_or(Rejection::Conflict)?;
    let capture = EmptyCapture {
        source: source.into(),
        expected_revision: row.try_get::<_, i64>(0)? - 1,
        next_cursor: row.try_get(1)?,
        window: row.try_get(2)?,
        schema: row.try_get(3)?,
    };
    checkpoint::validate_ordered_history(tx, &deployment.namespace, commit, &capture, None)?;
    let accepted = receipt(tx.query_one(LOOKUP, &[&commit])?, &deployment.namespace);
    validate(accepted.completion.fence.deployment == *deployment)?;
    Ok((commit.into(), capture))
}
