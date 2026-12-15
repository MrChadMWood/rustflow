//! Exact SQLite civil and mixed sinks and their inline scalar DATA roots.
use super::*;
use flow_model::{
    Limits,
    asset::{AssetKey, AssetPayload, DeploymentScope, PartitionCoordinate, PartitionSpace},
    calendar::{OffsetInterval, PinnedCalendar},
    identity::{blob_digest, canonical, content_id},
    partition::window::{LocalGrain, LocalWindow},
    protected_admission::{StableKey, WriteSet},
    release::AssetCoordinate,
    result_bundle::{
        AssetWriteScope, Coverage, MaterializedOutputContract, NativeMaterialization, ResultBundle,
        ScopedOutputSlot,
    },
};
use local_preview::{MAX_TASKS, NAMESPACE, RUN, input_bindings_digest, require_fresh};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

const PREFIX: &[u8] = br#"{"mapped_window_sink_v1":"#;
const MIXED_PREFIX: &[u8] = br#"{"mapped_window_sink_v2":"#;
const LIMITS: Limits = Limits {
    bytes: 64 * 1024,
    depth: 16,
    nodes: 4096,
    integer_digits: 20,
};
const MAX_TZIF: usize = 16 * 1024;
pub const MAX_OUTPUT_BYTES: u64 = 64 * 1024;
// Only a newly submitted mapped graph installs this extension, in its pin
// transaction. Older pin-only graphs remain readable but cannot claim a sink.
pub(super) const CLAIM_SCHEMA: &str = "
CREATE TABLE mapped_window_sink_claim (
    attempt TEXT PRIMARY KEY NOT NULL REFERENCES attempt (id),
    generation INTEGER NOT NULL UNIQUE REFERENCES write_reservation (generation),
    commitment TEXT NOT NULL CHECK (length(commitment) = 71)
) STRICT, WITHOUT ROWID;
CREATE TRIGGER mapped_window_sink_claim_no_update BEFORE UPDATE ON mapped_window_sink_claim
BEGIN SELECT RAISE(ABORT, 'mapped sink claim is immutable'); END;
CREATE TRIGGER mapped_window_sink_claim_no_delete BEFORE DELETE ON mapped_window_sink_claim
BEGIN SELECT RAISE(ABORT, 'mapped sink claim is immutable'); END;
CREATE TRIGGER mapped_window_sink_claim_no_replace BEFORE INSERT ON mapped_window_sink_claim
WHEN EXISTS (SELECT 1 FROM mapped_window_sink_claim)
BEGIN SELECT RAISE(ABORT, 'mapped sink claim is immutable'); END;";

/// Trusted mapped planner input. Input mapping is computed by the planner;
/// the store binds precisely these named edges and resolves the output day.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MappedWindowSink {
    pub graph_revision: String,
    pub window_pin: String,
    pub exact_input_pin: Option<String>,
    pub sink: String,
    pub inputs: BTreeMap<String, String>,
    pub asset: String,
    pub anchor_local_seconds: i64,
    pub day_start_local_seconds: i64,
    pub tzif_hex: String,
    pub horizon_start_utc: i64,
    pub horizon_end_utc: i64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Retained<T> {
    mapped_window_sink_v1: T,
}

/// One indivisible civil + whole-asset result on the same mapped invocation.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MappedWindowMixedSink {
    pub civil: MappedWindowSink,
    pub unpartitioned_asset: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RetainedMixed<T> {
    mapped_window_sink_v2: T,
}

/// Requested slot projection, not a receipt, coverage result, or dispatch grant.
#[derive(Debug, PartialEq, Serialize)]
pub struct MappedWindowSinkPin {
    pub invocation: InvocationId,
    pub inputs: BTreeMap<String, String>,
    pub coordinate: AssetCoordinate,
    pub slot: ScopedOutputSlot,
    pub calendar_contract_id: String,
    pub utc_intervals: Vec<OffsetInterval>,
    pub output_contract: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mixed: Option<MappedWindowMixedSlots>,
}

#[derive(Debug, PartialEq, Serialize)]
pub struct MappedWindowMixedSlots {
    pub civil_asset: String,
    pub unpartitioned_asset: String,
    pub coordinate: AssetCoordinate,
    pub slot: ScopedOutputSlot,
}

/// Passive native evidence; a request is never used as acceptance evidence.
#[derive(Debug, PartialEq)]
pub struct MappedWindowSinkEvidence {
    pub requested_coverage: MappedWindowSinkPin,
    pub accepted_coverage: Option<MappedWindowSinkAcceptance>,
    pub inputs: BTreeMap<String, Option<Completion>>,
}

#[derive(Debug, PartialEq)]
pub struct MappedWindowSinkAcceptance {
    pub receipt: Receipt,
    pub materialization: NativeMaterialization,
    pub unpartitioned: Option<NativeMaterialization>,
}

struct Prepared {
    pin: MappedWindowSinkPin,
    roots: Vec<Invocation>,
    sink: Invocation,
    predecessors: Vec<String>,
    contract: MaterializedOutputContract,
    writes: WriteSet,
}

fn invalid(_: flow_model::Error) -> CommandError {
    Rejection::Invalid.into()
}

fn tzif(hex: &str) -> Result<Vec<u8>> {
    require(hex.len() <= MAX_TZIF * 2 && hex.len().is_multiple_of(2))?;
    let nibble = |b| match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        _ => Err(CommandError::from(Rejection::Invalid)),
    };
    hex.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| Ok(nibble(pair[0])? * 16 + nibble(pair[1])?))
        .collect()
}

impl MappedWindowSink {
    /// Resolve a declaration without creating a deployment or granting a fence.
    pub fn requested_pin(&self) -> Result<MappedWindowSinkPin> {
        Ok(self.prepare()?.pin)
    }

    fn prepare(&self) -> Result<Prepared> {
        self.prepare_outputs(
            None,
            &json!(Retained {
                mapped_window_sink_v1: self
            }),
        )
    }

    fn prepare_outputs(
        &self,
        sibling: Option<&str>,
        declaration: &serde_json::Value,
    ) -> Result<Prepared> {
        require(
            valid_digest(&self.graph_revision)
                && valid_digest(&self.window_pin)
                && self.exact_input_pin.as_deref().is_none_or(valid_digest)
                && valid_key(&self.sink)
                && self.inputs.len() < MAX_TASKS as usize
                && self.inputs.len() <= flow_model::native_task::MAX_PREDECESSORS
                && !self.inputs.is_empty()
                && self.inputs.keys().all(|name| valid_key(name))
                && self
                    .inputs
                    .values()
                    .all(|task| valid_key(task) && task != &self.sink)
                && local_preview::valid_preview_asset_key(&self.asset),
        )?;
        let producers: BTreeSet<_> = self.inputs.values().cloned().collect();
        require(self.inputs.len() == producers.len())?;
        let month = LocalWindow::containing(LocalGrain::Month, self.anchor_local_seconds, 0)
            .map_err(invalid)?;
        let day = LocalWindow::containing(LocalGrain::Day, self.day_start_local_seconds, 0)
            .map_err(invalid)?;
        require(
            month.start() == self.anchor_local_seconds
                && day.start() == self.day_start_local_seconds
                && day.start() >= month.start()
                && day.end() <= month.end(),
        )?;
        let mut budget = 128 * 1024usize;
        let mut charge = |units| {
            budget = budget
                .checked_sub(units)
                .ok_or(flow_model::Error("RESOURCE_LIMIT"))?;
            Ok(())
        };
        let calendar = PinnedCalendar::from_tzif_with_future_rules(
            &tzif(&self.tzif_hex)?,
            self.horizon_start_utc,
            self.horizon_end_utc,
            LIMITS,
            &mut charge,
        )
        .map_err(invalid)?;
        let utc_intervals = calendar
            .resolve_local_window_unique_boundaries(day, LIMITS, &mut charge)
            .map_err(invalid)?;

        let values: BTreeMap<String, _> = BTreeMap::from([
            (
                "calendar_digest".into(),
                json!({"tag": "text", "value": calendar.source_digest()}),
            ),
            (
                "day_start_local".into(),
                json!({"tag": "int", "decimal": day.start().to_string()}),
            ),
        ]);
        let space = AssetPayload::Partitions(PartitionSpace {
            axes: values.keys().cloned().collect(),
            members: vec![values.clone()],
            axis_definitions: BTreeMap::new(),
        })
        .record(LIMITS)
        .map_err(invalid)?;
        let revision = blob_digest(&canonical(declaration, LIMITS).map_err(invalid)?);
        let (coordinate, slot) = self.output(
            &self.asset,
            Some(PartitionCoordinate {
                space_revision_id: space["record_id"]
                    .as_str()
                    .ok_or(CommandError::Format)?
                    .into(),
                values,
            }),
            Some(StableKey::new(&format!("civil-day:{}", day.start())).map_err(invalid)?),
            &revision,
        )?;
        let mut slots = vec![slot.clone()];
        let mixed = if let Some(asset) = sibling {
            let (coordinate, sibling_slot) = self.output(asset, None, None, &revision)?;
            require(slot.scope.asset != sibling_slot.scope.asset)?;
            slots.push(sibling_slot.clone());
            Some(MappedWindowMixedSlots {
                civil_asset: self.asset.clone(),
                unpartitioned_asset: asset.into(),
                coordinate,
                slot: sibling_slot,
            })
        } else {
            None
        };
        let contract = MaterializedOutputContract::new_scoped(slots).map_err(invalid)?;
        let writes = contract.writes(NAMESPACE).map_err(invalid)?;
        let make = |task, inputs, output_contract| Invocation {
            id: InvocationId {
                run: RUN.into(),
                revision: revision.clone(),
                task,
            },
            definition: revision.clone(),
            inputs,
            output_contract,
            loss_policy: LossPolicy::Hold,
        };
        let empty_inputs = input_bindings_digest(&BTreeMap::new())?;
        let roots = producers
            .iter()
            .map(|task| {
                make(
                    task.clone(),
                    empty_inputs.clone(),
                    local_preview::output_contract(),
                )
            })
            .collect::<Vec<_>>();
        let sink = make(
            self.sink.clone(),
            input_bindings_digest(&self.inputs)?,
            contract.digest(),
        );
        let pin = MappedWindowSinkPin {
            invocation: sink.id.clone(),
            inputs: self.inputs.clone(),
            coordinate,
            slot,
            calendar_contract_id: calendar.contract_id().into(),
            utc_intervals,
            output_contract: sink.output_contract.clone(),
            mixed,
        };
        Ok(Prepared {
            pin,
            roots,
            sink,
            predecessors: producers.into_iter().collect(),
            contract,
            writes,
        })
    }

    fn output(
        &self,
        key: &str,
        partition: Option<PartitionCoordinate>,
        slice: Option<StableKey>,
        revision: &str,
    ) -> Result<(AssetCoordinate, ScopedOutputSlot)> {
        require(local_preview::valid_preview_asset_key(key))?;
        let (namespace, path) = key.split_once(':').ok_or(Rejection::Invalid)?;
        let asset = AssetKey::new(
            namespace,
            &path.split('/').map(str::to_owned).collect::<Vec<_>>(),
            LIMITS,
        )
        .map_err(invalid)?;
        let asset_id = content_id("asset_key", &json!(asset), LIMITS).map_err(invalid)?;
        let coordinate = AssetCoordinate {
            asset_key_id: asset_id.clone(),
            scope: DeploymentScope {
                name: vec!["local_preview".into()],
                account_scope: "local".into(),
                resource_scope: "preview".into(),
            },
            partition,
        };
        let coord_id = coordinate.id(LIMITS).map_err(invalid)?;
        let binding = content_id(
            "asset_binding",
            &json!({"mapped_window_sink": RUN, "coordinate": coord_id,
                    "revision": revision, "task": self.sink}),
            LIMITS,
        )
        .map_err(invalid)?;
        Ok((
            coordinate,
            ScopedOutputSlot {
                coordinate: coord_id,
                binding,
                scope: AssetWriteScope {
                    asset: StableKey::new(&asset_id).map_err(invalid)?,
                    partition: slice,
                },
            },
        ))
    }
}

impl MappedWindowMixedSink {
    pub fn requested_pin(&self) -> Result<MappedWindowSinkPin> {
        Ok(self.prepare()?.pin)
    }

    fn prepare(&self) -> Result<Prepared> {
        require(self.civil.inputs.len() >= 2 && self.civil.exact_input_pin.is_some())?;
        self.civil.prepare_outputs(
            Some(&self.unpartitioned_asset),
            &json!(RetainedMixed {
                mapped_window_sink_v2: self
            }),
        )
    }
}

/// Check the reserved envelope, not the general scalar/named plan encodings.
pub(super) fn present(tx: &Connection) -> Result<bool> {
    if tx.pragma_query_value(None, "user_version", |row| row.get::<_, i32>(0))?
        != ORDINARY_FORMAT_VERSION
    {
        return Ok(false);
    }
    Ok(tx.query_row(
        "SELECT coalesce(substr(ordinary_input_bindings, 1, length(?1)) = ?1
                 OR substr(ordinary_input_bindings, 1, length(?2)) = ?2, 0)
         FROM deployment WHERE singleton = 1",
        [PREFIX, MIXED_PREFIX],
        |row| row.get(0),
    )?)
}

impl Prepared {
    fn verify(&self, tx: &Connection) -> Result<()> {
        require(preview_retry::unconfigured_route(tx)?)?;
        require(tx.query_row(
            "SELECT count(*) = ?1 FROM (SELECT 1 FROM invocation LIMIT ?2)",
            params![self.roots.len() as i64 + 1, MAX_TASKS + 1],
            |row| row.get(0),
        )?)?;
        for root in &self.roots {
            preview_retry::verify_pins(tx, root, &[], None, None)?;
            require(write_scope::matches_declaration(tx, &root.id, None)?)?;
        }
        let id = &self.sink.id;
        let stored = read_invocation(tx, id)?.ok_or(CommandError::Format)?;
        let expected =
            serde_json::to_string(&self.predecessors).map_err(|_| CommandError::Format)?;
        let scoped = tx.query_row(
            "SELECT scope_count = ?4 AND capture_contract IS NULL AND consumption_contract IS NULL
                AND protected_binding IS NULL AND protected_consumption IS NULL
                AND once_only = 0 AND gated_dispatch = 0 AND gated_recipe IS NULL
                AND named_returns IS NULL AND named_only = 0 AND combined_plan IS NULL
                AND preview_materialization_assets IS NULL
             FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
            params![id.run, id.revision, id.task, self.slot_count() as i64],
            |row| row.get::<_, bool>(0),
        )?;
        require(
            scoped
                && stored.invocation == self.sink
                && stored.predecessors == expected
                && stored.retry.is_none()
                && stored.placement.is_none()
                && !stored.all_done
                && stored.deadline_at_ms.is_none()
                && !executable_origin::guarded(tx, id)?
                && coverage::read_contract(tx, id)?.as_deref()
                    == Some(&self.contract.canonical_json())
                && write_scope::matches_declaration(tx, id, Some(&self.writes))?,
        )
    }

    fn data_receipts(
        &self,
        tx: &Connection,
        deployment: &Deployment,
    ) -> Result<Option<Vec<Receipt>>> {
        self.roots
            .iter()
            .map(|root| Self::data_receipt(tx, deployment, &root.id))
            .collect::<Result<Vec<_>>>()
            .map(|receipts| receipts.into_iter().collect())
    }

    fn data_receipt(
        tx: &Connection,
        deployment: &Deployment,
        id: &InvocationId,
    ) -> Result<Option<Receipt>> {
        let row = tx.query_row(
                "SELECT a.commit_id, a.digest, a.bundle, t.id, t.worker
                 FROM accepted a JOIN invocation i USING (run, revision, task, epoch)
                 JOIN attempt t USING (run, revision, task, epoch)
                 JOIN worker w ON w.incarnation = t.worker AND w.deployment = t.deployment
                 WHERE (a.run, a.revision, a.task) = (?1, ?2, ?3)
                   AND a.epoch = 1 AND i.state = 'accepted' AND t.state = 'accepted'
                   AND t.deployment = ?4 AND t.placement_revision IS NULL AND t.dispatch_gate IS NULL
                   AND t.named_input IS NULL AND a.succeeded = 1 AND length(a.bundle) <= 512
                   AND a.captured = 0 AND a.reconciled = 0 AND a.consumption IS NULL
                   AND a.named_bundle = 0 AND a.named_input IS NULL",
                params![id.run, id.revision, id.task, deployment.incarnation],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, Vec<u8>>(2)?,
                         r.get::<_, String>(3)?, r.get::<_, String>(4)?)),
            ).optional()?;
        let Some((commit, outcome, bytes, attempt, worker_incarnation)) = row else {
            return Ok(None);
        };
        let fence = Fence {
            deployment: deployment.clone(),
            invocation: id.clone(),
            epoch: 1,
            attempt,
            worker_incarnation,
        };
        require(
            valid_fence(&fence)
                && valid_key(&commit)
                && bundle::decode_retained_bundle(&bytes, true, &outcome, NAMESPACE)?
                    .is_inline_ordinary(),
        )?;
        Ok(Some(Receipt {
            completion: Completion {
                fence,
                commit,
                outcome,
                status: OutcomeStatus::Succeeded,
            },
        }))
    }

    fn check_output(&self, bundle: &ResultBundle) -> Result<()> {
        require(
            bundle.workspace() == NAMESPACE
                && self.contract.matches(bundle)
                && materialization::local_outputs(bundle).is_some_and(|outputs| {
                    outputs.len() == self.slot_count()
                        && outputs
                            .iter()
                            .try_fold(MAX_OUTPUT_BYTES, |remaining, output| {
                                match &output.coverage {
                                    Coverage::Materialized(reference) => {
                                        remaining.checked_sub(reference.byte_count())
                                    }
                                    _ => None,
                                }
                            })
                            .is_some()
                }),
        )
    }

    fn slot_count(&self) -> usize {
        1 + usize::from(self.pin.mixed.is_some())
    }
}

fn retained(tx: &Connection, deployment: &Deployment, revision: Option<&str>) -> Result<Prepared> {
    require(deployment.namespace == NAMESPACE && present(tx)?)?;
    require_active(tx, deployment)?;
    let raw = ordinary_inputs::read_bytes(tx)?.ok_or(CommandError::Format)?;
    require(raw.len() <= LIMITS.bytes)?;
    fn decode<T: serde::de::DeserializeOwned + Serialize>(raw: &[u8]) -> Result<T> {
        let retained = serde_json::from_slice(&raw).map_err(|_| CommandError::Format)?;
        require(serde_json::to_vec(&retained).map_err(|_| CommandError::Format)? == raw)?;
        Ok(retained)
    }
    let plan = if raw.starts_with(MIXED_PREFIX) {
        decode::<RetainedMixed<MappedWindowMixedSink>>(&raw)?
            .mapped_window_sink_v2
            .prepare()?
    } else {
        decode::<Retained<MappedWindowSink>>(&raw)?
            .mapped_window_sink_v1
            .prepare()?
    };
    require(revision.is_none_or(|rev| plan.sink.id.revision == rev))?;
    plan.verify(tx)?;
    Ok(plan)
}

pub(super) fn check_claim(
    tx: &Connection,
    deployment: &Deployment,
    id: &InvocationId,
    expected: Option<&MappedWindowSinkPin>,
) -> Result<bool> {
    if expected.is_none() && (id.run != RUN || !present(tx)?) {
        return Ok(true);
    }
    let plan = retained(tx, deployment, Some(&id.revision))?;
    if let Some(expected) = expected {
        require(&plan.pin == expected && &plan.sink.id == id)?;
        return Ok(plan.data_receipts(tx, deployment)?.is_some());
    }
    // The scalar roots remain ordinary; the sink requires the explicit route.
    Ok(plan.roots.iter().any(|root| &root.id == id))
}

fn commitment(fence: &Fence, generation: i64, receipts: &[Receipt]) -> Result<String> {
    let bytes = serde_json::to_vec(&("mapped_window_sink_claim_v1", fence, generation, receipts))
        .map_err(|_| CommandError::Format)?;
    Ok(blob_digest(&bytes))
}

pub(super) fn retain_claim(
    tx: &Connection,
    fence: &Fence,
    generation: i64,
    evidence: &[PredecessorEvidence],
) -> Result<()> {
    require(fence.epoch == 1)?;
    let plan = retained(tx, &fence.deployment, Some(&fence.invocation.revision))?;
    let receipts = plan
        .data_receipts(tx, &fence.deployment)?
        .ok_or(CommandError::Format)?;
    require(
        fence.invocation == plan.sink.id
            && receipts.len() == evidence.len()
            && receipts.iter().zip(evidence).all(|(r, e)| {
                let c = &r.completion;
                c.fence.invocation.task == e.task && c.commit == e.commit && c.outcome == e.outcome
            }),
    )?;
    tx.execute(
        "INSERT INTO mapped_window_sink_claim VALUES (?1, ?2, ?3)",
        params![
            fence.attempt,
            generation,
            commitment(fence, generation, &receipts)?
        ],
    )?;
    Ok(())
}

fn verify_claim(tx: &Connection, plan: &Prepared, fence: &Fence, released: bool) -> Result<()> {
    require(fence.epoch == 1 && fence.invocation == plan.sink.id)?;
    let receipts = plan
        .data_receipts(tx, &fence.deployment)?
        .ok_or(CommandError::Format)?;
    let (generation, retained): (i64, String) = tx
        .query_row(
            "SELECT r.generation, c.commitment
             FROM mapped_window_sink_claim c JOIN write_reservation r USING (generation)
             JOIN attempt t USING (run,revision,task,epoch)
             JOIN invocation i USING (run,revision,task,epoch)
             JOIN worker w ON w.incarnation = t.worker AND w.deployment = t.deployment
             WHERE c.attempt = ?1 AND t.id = c.attempt AND t.worker = ?2 AND t.deployment = ?3
                AND (r.run,r.revision,r.task,r.epoch) = (?4,?5,?6,1) AND r.released = ?7
                AND t.state = ?8 AND i.state = ?9 AND t.placement_revision IS NULL
                AND t.dispatch_gate IS NULL AND t.named_input IS NULL",
            params![
                fence.attempt,
                fence.worker_incarnation,
                fence.deployment.incarnation,
                fence.invocation.run,
                fence.invocation.revision,
                fence.invocation.task,
                released,
                if released { "accepted" } else { "dispatch" },
                if released { "accepted" } else { "claimed" },
            ],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?
        .ok_or(Rejection::Stale)?;
    require(retained == commitment(fence, generation, &receipts)?)
}

/// Called within common fenced completion, including exact replay. No new
/// output route is admitted by the generic sliced-contract validator.
pub(super) fn validate_completion(
    tx: &Connection,
    deployment: &Deployment,
    completion: &Completion,
    bundle: Option<&ResultBundle>,
    replay: bool,
) -> Result<bool> {
    let fence = &completion.fence;
    if fence.invocation.run != RUN || !present(tx)? {
        return Ok(false);
    }
    let plan = retained(tx, deployment, Some(&fence.invocation.revision))?;
    if fence.invocation != plan.sink.id {
        return Ok(false);
    }
    if &fence.deployment != deployment {
        return Err(Rejection::Stale.into());
    }
    if !replay {
        active_deadline(tx, deployment, fence, now(tx)?)?;
    }
    match completion.status {
        OutcomeStatus::Succeeded => plan.check_output(bundle.ok_or(Rejection::Conflict)?)?,
        OutcomeStatus::Failed => require(bundle.is_none() && plan.pin.mixed.is_none())?,
    }
    // A v1 failed completion leaves the exclusion held. Its exact replay
    // publishes nothing and is checked by the ordinary full command comparison.
    if !replay || completion.status == OutcomeStatus::Succeeded {
        verify_claim(tx, &plan, fence, replay)?;
    }
    Ok(true)
}

impl SqliteTaskStore {
    /// Atomically stage one output authority and its exact same-run edges in a
    /// fresh ordinary SQLite deployment. Does not grant a live sink fence.
    pub fn submit_mapped_window_sink(
        &mut self,
        request: &MappedWindowSink,
    ) -> Result<MappedWindowSinkPin> {
        self.submit_mapped_window_plan(
            request.prepare()?,
            &Retained {
                mapped_window_sink_v1: request,
            },
        )
    }

    pub fn submit_mapped_window_mixed_sink(
        &mut self,
        request: &MappedWindowMixedSink,
    ) -> Result<MappedWindowSinkPin> {
        self.submit_mapped_window_plan(
            request.prepare()?,
            &RetainedMixed {
                mapped_window_sink_v2: request,
            },
        )
    }

    fn submit_mapped_window_plan(
        &mut self,
        plan: Prepared,
        request: &impl Serialize,
    ) -> Result<MappedWindowSinkPin> {
        require(
            self.deployment.namespace == NAMESPACE
                && matches!(self.schema, NativeSchema::Configured),
        )?;
        let contract = plan.contract.canonical_json();
        self.write(|tx, deployment| {
            require_fresh(tx)?;
            require(
                tx.query_row("SELECT highwater = 0 FROM write_generation", [], |r| {
                    r.get(0)
                })?,
            )?;
            for root in &plan.roots {
                Self::prepare_bound_submission(root, None, &[], None, None, None)?(tx, deployment)?;
            }
            Self::prepare_bound_submission(
                &plan.sink,
                None,
                &plan.predecessors,
                Some(&plan.writes),
                Some(&contract),
                None,
            )?(tx, deployment)?;
            ordinary_inputs::write(tx, request)?;
            tx.execute_batch(CLAIM_SCHEMA)?;
            plan.verify(tx)
        })?;
        Ok(plan.pin)
    }

    /// Passive read of only the requested native authority, with no worker or CAS.
    pub fn read_mapped_window_sink_pin(
        &self,
        incarnation: &str,
        revision: &str,
    ) -> Result<MappedWindowSinkPin> {
        require(
            self.conn.is_readonly(rusqlite::MAIN_DB)?
                && self.deployment.namespace == NAMESPACE
                && self.deployment.incarnation == incarnation
                && valid_digest(revision),
        )?;
        let tx = self.conn.unchecked_transaction()?;
        let plan = retained(&tx, &self.deployment, Some(revision))?;
        tx.commit()?;
        Ok(plan.pin)
    }

    /// Claim only a previously read exact pin, in the caller's exact
    /// incarnation. Scalar readiness cannot be used as sink authority.
    pub fn claim_mapped_window_sink(
        &mut self,
        incarnation: &str,
        expected: &MappedWindowSinkPin,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<Admission>> {
        require(self.deployment.incarnation == incarnation)?;
        self.claim_inner(
            &expected.invocation,
            worker,
            lease_ms,
            None,
            None,
            protected::ClaimRoute::MappedWindowSink(expected),
        )
    }

    /// For the exact mapped cohort only: wait for original dispatches to
    /// settle or recover, or for claimable work. Generic preview stays closed.
    pub fn mapped_window_sink_has_work(&self, expected: &MappedWindowSinkPin) -> Result<bool> {
        let tx = self.conn.unchecked_transaction()?;
        let plan = retained(&tx, &self.deployment, Some(&expected.invocation.revision))?;
        require(&plan.pin == expected)?;
        let active: bool = tx.query_row(
            "SELECT EXISTS (SELECT 1 FROM attempt WHERE state = 'dispatch')",
            [],
            |row| row.get(0),
        )?;
        let page = ready_page(&tx, ORDINARY_READY_SQL, None, MAX_TASKS)?;
        let ready = if !active && page.ready == std::slice::from_ref(&plan.sink.id) {
            plan.data_receipts(&tx, &self.deployment)?.is_some()
        } else {
            !page.ready.is_empty()
        };
        tx.commit()?;
        Ok(active || ready)
    }

    /// Resolve request and actual accepted output in the same snapshot. No CAS
    /// access, task code, or latest-materialization lookup is performed.
    pub fn read_mapped_window_sink_evidence(
        &self,
        incarnation: &str,
        revision: &str,
    ) -> Result<MappedWindowSinkEvidence> {
        require(
            self.conn.is_readonly(rusqlite::MAIN_DB)? && self.deployment.incarnation == incarnation,
        )?;
        let tx = self.conn.unchecked_transaction()?;
        let plan = retained(&tx, &self.deployment, Some(revision))?;
        let id = &plan.sink.id;
        let commit: Option<String> = tx.query_row(
            "SELECT commit_id FROM accepted WHERE (run,revision,task) = (?1,?2,?3) AND succeeded = 1",
            params![id.run, id.revision, id.task],
            |r| r.get(0),
        ).optional()?;
        let accepted_coverage = if let Some(commit) = commit {
            let receipt = lookup(&tx, NAMESPACE, &commit)?.ok_or(CommandError::Format)?;
            let bundle =
                Self::read_bundle_at(&tx, NAMESPACE, &commit)?.ok_or(CommandError::Format)?;
            require(
                valid_key(&commit)
                    && receipt.completion.fence.deployment == self.deployment
                    && receipt.completion.outcome == bundle.outcome_digest(),
            )?;
            plan.check_output(&bundle)?;
            verify_claim(&tx, &plan, &receipt.completion.fence, true)?;
            let mut outputs = NativeMaterialization::from_accepted_bundle(&commit, &bundle);
            let mut take = |slot: &ScopedOutputSlot| {
                let index = outputs
                    .iter()
                    .position(|row| {
                        row.coordinate == slot.coordinate && row.binding == slot.binding
                    })
                    .ok_or(CommandError::Format)?;
                Ok::<_, CommandError>(outputs.remove(index))
            };
            let materialization = take(&plan.pin.slot)?;
            let unpartitioned = plan
                .pin
                .mixed
                .as_ref()
                .map(|mixed| take(&mixed.slot))
                .transpose()?;
            require(outputs.is_empty())?;
            Some(MappedWindowSinkAcceptance {
                receipt,
                materialization,
                unpartitioned,
            })
        } else {
            None
        };
        let inputs = plan
            .pin
            .inputs
            .iter()
            .map(|(input, producer)| {
                let id = InvocationId {
                    task: producer.clone(),
                    ..id.clone()
                };
                Ok((
                    input.clone(),
                    Prepared::data_receipt(&tx, &self.deployment, &id)?
                        .map(|receipt| receipt.completion),
                ))
            })
            .collect::<Result<_>>()?;
        tx.commit()?;
        Ok(MappedWindowSinkEvidence {
            requested_coverage: plan.pin,
            accepted_coverage,
            inputs,
        })
    }
}

#[cfg(test)]
mod tests;
