//! Installed Linux preview for one producer of 1–4 declared, unpartitioned assets,
//! optionally followed by 1–3 ordinary scalar tasks connected by control edges.
//! A standalone producer can instead request one or two declared assets as a
//! proper subset. Only the selected scopes are reserved and credited.
//! A standalone single-output producer may instead pin completed-empty coverage
//! with no artifact, return value or checks.
//! Gated graphs support one ordinary prerequisite and up to two scalar followers;
//! the prerequisite can opt into a bounded local artifact return. Both stores
//! also support two scalar prerequisites and up to one scalar follower. No
//! producer attempt or write reservation precedes prerequisite success.
//! Native claim, coverage, receipt and outbox remain the sole admission and
//! publication model. This module binds and reads the narrow preview contract.
//! The dedicated graph does not support retries, continuation, or restore.
//! An accepted failure publishes no artifact and keeps its write reservation.

use super::{
    local_preview::{MAX_ARTIFACT_BYTES, NAMESPACE, require_fresh, valid_preview_asset_key},
    *,
};
use flow_model::{
    Limits,
    artifact_ref::ArtifactRef,
    asset::{AssetKey, DeploymentScope},
    identity::{blob_digest, content_id},
    release::AssetCoordinate,
    result_bundle::{
        Coverage, EmptyOutputContract, EmptyOutputSlot, MaterializedOutputContract,
        NativeMaterialization, OutputEvidence, ProposedOutcome, ResultBundle,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;

pub(super) mod dag;
pub use dag::Plan as PreviewMaterializationDag;
pub use dag::RetainedPlan as RetainedMaterializationDag;
pub use dag::{InstalledMaterializationGraphPlan, MaterializationGraphPlan};

pub const RUN: &str = "local-materialization-v1";
const MAX_OUTPUTS: usize = 4;
const ID_LIMITS: Limits = Limits {
    bytes: 4096,
    nodes: 256,
    depth: 64, // The 128-byte key admits up to 63 one-character path segments.
    integer_digits: 20,
};

pub struct PreviewMaterialization {
    pub invocation: Invocation,
    assets: Vec<String>,
    slots: Vec<EmptyOutputSlot>,
    contract: MaterializedOutputContract,
    completed_empty: Option<EmptyOutputContract>,
    selection: Option<PreviewMaterializationSelection>,
}

/// Exact declarations and request on the standalone subset route.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreviewMaterializationSelection {
    pub declared_assets: Vec<String>,
    pub requested_assets: Vec<String>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum RetainedAssets {
    All(Vec<String>),
    Subset(PreviewMaterializationSelection),
    CompletedEmpty(String),
}

fn no_inputs() -> String {
    blob_digest(b"rustflow/local-materialization/v1/no-inputs")
}

fn completed_empty_inputs() -> String {
    blob_digest(b"rustflow/local-materialization/v1/completed-empty/no-inputs")
}

impl PreviewMaterialization {
    /// The materialized output contract for these slots. On a completed-empty
    /// plan this is the unpinned artifact alternative, not admission authority.
    pub fn contract(&self) -> &MaterializedOutputContract {
        &self.contract
    }

    /// The first required output key. Use `assets` for the whole batch.
    pub fn asset(&self) -> &str {
        &self.assets[0]
    }

    /// The exact required output keys, sorted in lexical order.
    pub fn assets(&self) -> &[String] {
        &self.assets
    }

    /// The declarations and request for a subset plan, if any.
    pub fn selection(&self) -> Option<&PreviewMaterializationSelection> {
        self.selection.as_ref()
    }

    /// Bind an exact single-output no-input invocation.
    pub fn new(task: &str, revision: &str, asset: &str) -> Result<Self> {
        Self::new_batch(task, revision, &[asset.into()])
    }

    /// Bind one standalone no-input invocation to explicit completed-empty
    /// coverage of its sole declared unpartitioned asset.
    pub fn new_completed_empty(task: &str, revision: &str, asset: &str) -> Result<Self> {
        let mut plan = Self::new(task, revision, asset)?;
        let contract =
            EmptyOutputContract::new(plan.slots.clone()).map_err(|_| Rejection::Invalid)?;
        plan.invocation.inputs = completed_empty_inputs();
        plan.invocation.output_contract = contract.digest();
        plan.completed_empty = Some(contract);
        Ok(plan)
    }

    pub fn is_completed_empty(&self) -> bool {
        self.completed_empty.is_some()
    }

    /// The pinned coverage contract, present only for explicit completed-empty plans.
    pub fn completed_empty_contract(&self) -> Option<&EmptyOutputContract> {
        self.completed_empty.as_ref()
    }

    /// Build the exact no-artifact proposal; acceptance still requires a live
    /// native fence and the pinned write reservation.
    pub fn completed_empty_bundle(&self) -> Result<ResultBundle> {
        require(self.is_completed_empty())?;
        self.coverage_bundle([Coverage::CompletedEmpty])
    }

    fn canonical_contract(&self) -> String {
        self.completed_empty.as_ref().map_or_else(
            || self.contract.canonical_json(),
            EmptyOutputContract::canonical_json,
        )
    }

    fn writes(&self) -> Result<flow_model::protected_admission::WriteSet> {
        self.completed_empty
            .as_ref()
            .map_or_else(
                || self.contract.writes(NAMESPACE),
                |contract| contract.writes(NAMESPACE),
            )
            .map_err(|_| CommandError::Format)
    }

    /// Bind exactly one requested output, independently pinning the full
    /// declaration. Only standalone materialization accepts this plan.
    pub fn new_subset(
        task: &str,
        revision: &str,
        declared: &[String],
        requested: &str,
    ) -> Result<Self> {
        Self::new_subset_batch(task, revision, declared, &[requested.into()])
    }

    /// Bind one or two distinct requested outputs, strictly fewer than the
    /// 2–4 declared keys. Both lists are sorted and pinned to this standalone
    /// invocation, whose contract and write scopes cover only the request.
    pub fn new_subset_batch(
        task: &str,
        revision: &str,
        declared: &[String],
        requested: &[String],
    ) -> Result<Self> {
        let declared_assets = Self::canonical_keys(declared)?;
        require((1..=2).contains(&requested.len()) && requested.len() < declared_assets.len())?;
        let mut plan = Self::new_batch(task, revision, requested)?;
        require(
            plan.assets()
                .iter()
                .all(|key| declared_assets.binary_search(key).is_ok()),
        )?;
        let selection = PreviewMaterializationSelection {
            declared_assets,
            requested_assets: plan.assets.clone(),
        };
        let canonical = serde_json::to_string(&selection).map_err(|_| CommandError::Format)?;
        plan.invocation.inputs = blob_digest(
            format!("rustflow/local-materialization/v1/subset\0{canonical}").as_bytes(),
        );
        plan.selection = Some(selection);
        Ok(plan)
    }

    /// Bind one indivisible no-input invocation. Asset and coordinate identities
    /// do not depend on the producer revision; the output bindings do.
    pub fn new_batch(task: &str, revision: &str, assets: &[String]) -> Result<Self> {
        require(valid_key(task) && valid_digest(revision))?;
        let assets = Self::canonical_keys(assets)?;
        let slots = assets
            .iter()
            .map(|asset| Self::slot(task, revision, asset))
            .collect::<Result<Vec<_>>>()?;
        let contract =
            MaterializedOutputContract::new(slots.clone()).map_err(|_| Rejection::Invalid)?;
        Ok(Self {
            invocation: Invocation {
                id: InvocationId {
                    run: RUN.into(),
                    revision: revision.into(),
                    task: task.into(),
                },
                definition: revision.into(),
                inputs: no_inputs(),
                output_contract: contract.digest(),
                loss_policy: LossPolicy::Hold,
            },
            assets,
            slots,
            contract,
            completed_empty: None,
            selection: None,
        })
    }

    fn canonical_keys(assets: &[String]) -> Result<Vec<String>> {
        require(
            (1..=MAX_OUTPUTS).contains(&assets.len())
                && assets.iter().all(|asset| valid_preview_asset_key(asset)),
        )?;
        let mut assets = assets.to_vec();
        assets.sort_unstable();
        require(assets.windows(2).all(|pair| pair[0] != pair[1]))?;
        Ok(assets)
    }

    fn retained_assets(&self) -> Result<Option<String>> {
        if self.is_completed_empty() {
            // A canonical JSON string denotes the dedicated single-asset
            // completed-empty route, not an all-required array or subset object.
            serde_json::to_string(self.asset())
        } else if let Some(selection) = self.selection() {
            serde_json::to_string(selection)
        } else if self.assets().len() > 1 {
            serde_json::to_string(self.assets())
        } else {
            return Ok(None);
        }
        .map(Some)
        .map_err(|_| CommandError::Format)
    }

    fn parse_retained_assets(id: &InvocationId, raw: &str) -> Result<Self> {
        let retained: RetainedAssets =
            serde_json::from_str(raw).map_err(|_| CommandError::Format)?;
        let plan = match retained {
            RetainedAssets::All(keys) => Self::new_batch(&id.task, &id.revision, &keys),
            RetainedAssets::Subset(selection) => Self::new_subset_batch(
                &id.task,
                &id.revision,
                &selection.declared_assets,
                &selection.requested_assets,
            ),
            RetainedAssets::CompletedEmpty(asset) => {
                Self::new_completed_empty(&id.task, &id.revision, &asset)
            }
        }
        .map_err(|_| CommandError::Format)?;
        if plan.retained_assets()?.as_deref() != Some(raw) {
            return Err(CommandError::Format);
        }
        Ok(plan)
    }

    fn slot(task: &str, revision: &str, asset: &str) -> Result<EmptyOutputSlot> {
        let (namespace, path) = asset.split_once(':').ok_or(Rejection::Invalid)?;
        let key = AssetKey::new(
            namespace,
            &path.split('/').map(str::to_owned).collect::<Vec<_>>(),
            ID_LIMITS,
        )
        .map_err(|_| Rejection::Invalid)?;
        let asset_id =
            content_id("asset_key", &json!(key), ID_LIMITS).map_err(|_| Rejection::Invalid)?;
        let coordinate = AssetCoordinate {
            asset_key_id: asset_id.clone(),
            scope: DeploymentScope {
                name: vec!["local_preview".into()],
                account_scope: "local".into(),
                resource_scope: "preview".into(),
            },
            partition: None,
        }
        .id(ID_LIMITS)
        .map_err(|_| Rejection::Invalid)?;
        let binding = content_id(
            "asset_binding",
            &json!({"preview":RUN,"coordinate":coordinate,"revision":revision,"task":task}),
            ID_LIMITS,
        )
        .map_err(|_| Rejection::Invalid)?;
        Ok(EmptyOutputSlot {
            asset: asset_id,
            coordinate,
            binding,
        })
    }

    /// Make a proposal from exact local artifact metadata. Native completion
    /// must independently verify durability and commit under the live fence.
    pub fn bundle(&self, reference: ArtifactRef) -> Result<ResultBundle> {
        self.bundle_batch(BTreeMap::from([(self.asset().into(), reference)]))
    }

    /// Build the exact full proposal; no sibling may be omitted or added.
    pub fn bundle_batch(&self, references: BTreeMap<String, ArtifactRef>) -> Result<ResultBundle> {
        require(
            !self.is_completed_empty()
                && references.keys().eq(self.assets.iter())
                && valid_references(references.values()),
        )?;
        self.coverage_bundle(references.into_values().map(Coverage::Materialized))
    }

    fn coverage_bundle(
        &self,
        coverage: impl IntoIterator<Item = Coverage>,
    ) -> Result<ResultBundle> {
        let outputs = self
            .slots
            .iter()
            .zip(coverage)
            .map(|(slot, coverage)| OutputEvidence {
                binding: slot.binding.clone(),
                coordinate: slot.coordinate.clone(),
                coverage,
            })
            .collect();
        ResultBundle::new(
            NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: None,
                outputs,
                checks: vec![],
            },
        )
        .map_err(|_| Rejection::Invalid.into())
    }

    /// Project the exact accepted contract into evidence keyed by required output.
    /// The caller supplies the accepted commit and bundle from the native receipt.
    pub fn evidence(
        &self,
        commit: &str,
        bundle: &ResultBundle,
    ) -> Result<BTreeMap<String, PreviewMaterializationEvidence>> {
        require(
            !self.is_completed_empty()
                && valid_key(commit)
                && preview_outputs(bundle).is_some()
                && self.contract.matches(bundle),
        )?;
        NativeMaterialization::from_accepted_bundle(commit, bundle)
            .into_iter()
            .map(|record| {
                let index = self
                    .slots
                    .iter()
                    .position(|slot| slot.coordinate == record.coordinate)
                    .ok_or(CommandError::Format)?;
                Ok((
                    self.assets[index].clone(),
                    PreviewMaterializationEvidence {
                        id: record.id,
                        commit: record.commit,
                        artifact: record.artifact.to_value(),
                    },
                ))
            })
            .collect()
    }
}

#[derive(Debug, Serialize)]
pub struct PreviewMaterializationReport {
    pub version: u8,
    pub task: String,
    pub asset: String,
    pub status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub selection: Option<PreviewMaterializationSelection>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub materialization: Option<PreviewMaterializationEvidence>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub materializations: Option<BTreeMap<String, PreviewMaterializationEvidence>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed_empty: Option<PreviewCompletedEmptyEvidence>,
}

/// Exact native acceptance of completed-empty coverage, not a materialization.
#[derive(Debug, Serialize)]
pub struct PreviewCompletedEmptyEvidence {
    pub commit: String,
}

#[derive(Debug, Serialize)]
pub struct PreviewMaterializationEvidence {
    pub id: String,
    pub commit: String,
    pub artifact: Value,
}

impl SqliteTaskStore {
    /// Fence a completed-empty worker whose reply was lost. The exact live
    /// claim is required; this does not release its reservation or accept an
    /// outcome, and does not authorize generic cancellation or redispatch.
    pub fn hold_preview_completed_empty(&mut self, fence: &Fence) -> Result<()> {
        require(valid_fence(fence) && self.deployment.namespace == NAMESPACE)?;
        let id = &fence.invocation;
        self.write(|tx, deployment| {
            require(
                id.run == RUN && matches!(dag::role(tx, id)?, dag::Role::CompletedEmptyProducer),
            )?;
            active_deadline(tx, deployment, fence, now(tx)?)?;
            let attempt = tx.execute(
                "UPDATE attempt SET state = 'held' WHERE id = ?1 AND state = 'dispatch'",
                [&fence.attempt],
            )?;
            let invocation = tx.execute(
                "UPDATE invocation SET state = 'held' WHERE (run, revision, task, epoch) = (?1, ?2, ?3, ?4) AND state = 'claimed'",
                params![id.run, id.revision, id.task, fence.epoch],
            )?;
            if attempt != 1 || invocation != 1 {
                return Err(CommandError::Format);
            }
            Ok(())
        })
    }

    /// Create-only publication of the preview graph, contract and write
    /// declaration. Use ordinary native claim and verified local completion.
    pub fn submit_preview_materialization(&mut self, plan: &PreviewMaterialization) -> Result<()> {
        self.submit_materialization_graph(plan, None)
    }

    /// Atomically install a root and 1–3 scalar tasks. Each follower lists its
    /// required successful `after` predecessors by task name in this graph.
    pub fn submit_preview_materialization_dag(
        &mut self,
        plan: &PreviewMaterialization,
        followers: &[(String, Vec<String>)],
    ) -> Result<()> {
        let dag = dag::Plan::new(plan, followers)?;
        self.submit_materialization_graph(
            plan,
            Some(InstalledMaterializationGraphPlan::Shared(
                MaterializationGraphPlan::Shared(dag::RetainedPlan::Root(dag)),
            )),
        )
    }

    /// Atomically install one scalar prerequisite, the producer directly after
    /// it, and zero to two scalar followers transitively after the producer.
    /// All dependencies are required-success control edges, not data inputs.
    pub fn submit_preview_gated_materialization_dag(
        &mut self,
        plan: &PreviewMaterialization,
        prerequisite: &str,
        followers: &[(String, Vec<String>)],
    ) -> Result<()> {
        let dag = dag::RetainedPlan::gated(plan, prerequisite, followers)?;
        self.submit_materialization_graph(
            plan,
            Some(InstalledMaterializationGraphPlan::Shared(
                MaterializationGraphPlan::Shared(dag),
            )),
        )
    }

    /// Atomically install a required-output producer gated by one ordinary
    /// prerequisite that may return either an inline scalar or a verified local
    /// preview artifact. Any followers remain scalar and follow the producer.
    /// This binds the native graph and return contract, not the producer's bytes.
    pub fn submit_preview_artifact_input_materialization_dag(
        &mut self,
        plan: &PreviewMaterialization,
        prerequisite: &str,
        followers: &[(String, Vec<String>)],
    ) -> Result<()> {
        let dag = MaterializationGraphPlan::artifact_input(plan, prerequisite, followers)?;
        self.submit_materialization_graph(
            plan,
            Some(InstalledMaterializationGraphPlan::Shared(dag)),
        )
    }

    /// Atomically install two distinct ordinary scalar roots, a producer that
    /// requires both to succeed, and at most one scalar control descendant.
    /// If present, the descendant must follow the producer and may also follow
    /// the roots. Input names and value delivery are the caller's responsibility.
    pub fn submit_preview_two_scalar_materialization_dag(
        &mut self,
        plan: &PreviewMaterialization,
        prerequisites: &[String],
        followers: &[(String, Vec<String>)],
    ) -> Result<()> {
        let dag = InstalledMaterializationGraphPlan::two_scalar(plan, prerequisites, followers)?;
        self.submit_materialization_graph(plan, Some(dag))
    }

    fn submit_materialization_graph(
        &mut self,
        plan: &PreviewMaterialization,
        dag: Option<InstalledMaterializationGraphPlan>,
    ) -> Result<()> {
        let id = &plan.invocation.id;
        require(dag.is_none() || (!plan.is_completed_empty() && plan.selection().is_none()))?;
        let expected = if plan.is_completed_empty() {
            PreviewMaterialization::new_completed_empty(&id.task, &id.revision, plan.asset())?
        } else if let Some(selection) = plan.selection() {
            PreviewMaterialization::new_subset_batch(
                &id.task,
                &id.revision,
                &selection.declared_assets,
                &selection.requested_assets,
            )?
        } else {
            PreviewMaterialization::new_batch(&id.task, &id.revision, plan.assets())?
        };
        require(self.deployment.namespace == NAMESPACE && plan.invocation == expected.invocation)?;
        let retained_assets = expected.retained_assets()?;
        let contract = expected.canonical_contract();
        let writes = expected.writes()?;
        let after = dag
            .as_ref()
            .map_or(&[][..], InstalledMaterializationGraphPlan::producer_after);
        let submit = Self::prepare_bound_submission(
            &plan.invocation,
            None,
            after,
            Some(&writes),
            Some(&contract),
            Some(placement::CompletionPin::PreviewMaterialization),
        )?;
        self.write(|tx, deployment| {
            require_fresh(tx)?;
            let highwater: i64 =
                tx.query_row("SELECT highwater FROM write_generation", [], |r| r.get(0))?;
            if highwater != 0 {
                return Err(Rejection::Conflict.into());
            }
            if let Some(dag) = &dag {
                dag.submit_prerequisites(tx, deployment, &expected)?;
            }
            submit(tx, deployment)?;
            if let Some(retained_assets) = &retained_assets {
                let updated = tx.execute(
                    "UPDATE invocation SET preview_materialization_assets = ?4
                     WHERE (run, revision, task) = (?1, ?2, ?3)",
                    params![id.run, id.revision, id.task, retained_assets],
                )?;
                if updated != 1 {
                    return Err(CommandError::Format);
                }
            }
            if let Some(dag) = &dag {
                dag.submit(tx, deployment, &expected)?;
            }
            Ok(())
        })
    }

    /// Inspect one exact reserved graph with native receipt and outbox metadata.
    /// Either selected key shows the entire accepted batch; unrequested keys
    /// show no evidence, but only after the same full proof has been checked.
    /// Does not verify CAS bytes, mutate lease state, or grant dispatch.
    pub fn inspect_preview_materialization(
        &self,
        asset: &str,
    ) -> Result<PreviewMaterializationReport> {
        require(self.deployment.namespace == NAMESPACE && valid_preview_asset_key(asset))?;
        let tx = self.conn.unchecked_transaction()?;
        let report = inspect(&tx, &self.deployment, asset)?;
        tx.commit()?;
        Ok(report)
    }
}

fn valid_references<'a>(references: impl IntoIterator<Item = &'a ArtifactRef>) -> bool {
    let mut remaining = MAX_ARTIFACT_BYTES;
    references.into_iter().all(|reference| {
        if reference.workspace_id() != NAMESPACE || reference.s3_object().is_some() {
            return false;
        }
        let Some(rest) = remaining.checked_sub(reference.byte_count()) else {
            return false;
        };
        remaining = rest;
        true
    })
}

/// Recognize 1–4 materialized local outputs (at most 2 KiB in total), with no
/// return value or checks. This does not validate the pinned binding or durability.
pub fn preview_outputs(bundle: &ResultBundle) -> Option<&[OutputEvidence]> {
    let outputs = bundle.materialized_outputs()?;
    (bundle.workspace() == NAMESPACE
        && outputs.len() <= MAX_OUTPUTS
        && valid_references(outputs.iter().filter_map(|output| match &output.coverage {
            Coverage::Materialized(reference) => Some(reference),
            Coverage::CompletedEmpty => None,
        })))
    .then_some(outputs)
}

/// Recognize the original single-output preview shape.
pub fn preview_output(bundle: &ResultBundle) -> Option<&ArtifactRef> {
    let [output] = preview_outputs(bundle)? else {
        return None;
    };
    match &output.coverage {
        Coverage::Materialized(reference) => Some(reference),
        Coverage::CompletedEmpty => None,
    }
}

pub(super) fn exists(tx: &Connection) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM invocation WHERE run = ?1)",
        [RUN],
        |r| r.get(0),
    )?)
}

/// The DAG and the completed-empty standalone route are closed to generic
/// submission, placement, and assessed release. Preserve legacy standalone paths.
pub(super) fn closed(tx: &Connection) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM preview_materialization_dag)
          OR EXISTS (SELECT 1 FROM invocation WHERE run = ?1 AND
              (inputs = ?2 OR json_type(preview_materialization_assets) = 'text'))",
        params![RUN, completed_empty_inputs()],
        |r| r.get(0),
    )?)
}

/// Recognize the route before a wrong artifact completion can touch the CAS.
pub(super) fn completed_empty_route(tx: &Connection, id: &InvocationId) -> Result<bool> {
    Ok(id.run == RUN
        && tx.query_row(
            "SELECT EXISTS (SELECT 1 FROM invocation WHERE (run, revision, task) = (?1, ?2, ?3)
          AND (inputs = ?4 OR json_type(preview_materialization_assets) = 'text'))",
            params![id.run, id.revision, id.task, completed_empty_inputs()],
            |r| r.get(0),
        )?)
}

fn inspect(
    tx: &Connection,
    deployment: &Deployment,
    asset: &str,
) -> Result<PreviewMaterializationReport> {
    let (plan, stored, counts) = if let Some(graph) = dag::Graph::read(tx)? {
        let counts = graph.ordinary_counts(tx, deployment)?;
        (graph.producer, graph.producer_row, counts)
    } else {
        let plan = read_single_producer(tx, asset)?;
        let stored = read_invocation(tx, &plan.invocation.id)?.ok_or(CommandError::Format)?;
        if stored.predecessors != "[]" {
            return Err(CommandError::Format);
        }
        (plan, stored, (0, 0))
    };
    inspect_producer(tx, deployment, asset, &plan, &stored, counts)
}

fn read_single_producer(tx: &Connection, asset: &str) -> Result<PreviewMaterialization> {
    let mut graph = tx.prepare("SELECT run, revision, task FROM invocation LIMIT 2")?;
    let mut rows = graph.query([])?;
    let id = read_id(rows.next()?.ok_or(Rejection::Conflict)?)?;
    if id.run != RUN || rows.next()?.is_some() {
        return Err(Rejection::Conflict.into());
    }
    match read_retained_assets(tx, &id)? {
        Some(retained) => PreviewMaterialization::parse_retained_assets(&id, &retained),
        None => PreviewMaterialization::new(&id.task, &id.revision, asset),
    }
}

fn read_retained_assets(tx: &Connection, id: &InvocationId) -> Result<Option<String>> {
    Ok(tx.query_row(
        "SELECT preview_materialization_assets FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
        params![id.run, id.revision, id.task],
        |r| r.get(0),
    )?)
}

fn inspect_producer(
    tx: &Connection,
    deployment: &Deployment,
    asset: &str,
    plan: &PreviewMaterialization,
    stored: &StoredInvocation,
    (ordinary_attempts, ordinary_accepted): (i64, i64),
) -> Result<PreviewMaterializationReport> {
    let id = &plan.invocation.id;
    let writes = plan.writes()?;
    let (active, exact): (bool, bool) = tx.query_row(
        include_str!("preview_materialization.sql"),
        params![
            deployment.namespace,
            deployment.incarnation,
            plan.canonical_contract(),
            plan.assets().len() as i64,
            id.run,
            id.revision,
            id.task,
            ordinary_attempts,
            ordinary_accepted,
        ],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    if stored.invocation != plan.invocation
        || stored.retry.is_some()
        || stored.placement.is_some()
        || !exact
        || !write_scope::matches_declaration(tx, id, Some(&writes))?
        || (stored.epoch == 1 && predecessors::successful(tx, id, &stored.predecessors)?.is_none())
    {
        return Err(CommandError::Format);
    }

    let attempt = tx
        .query_row(
            "SELECT a.state, a.deadline, a.id, a.worker
         FROM attempt a JOIN worker w ON w.incarnation = a.worker
         WHERE (a.run,a.revision,a.task,a.epoch) = (?1,?2,?3,?4)
           AND a.deployment = ?5 AND w.deployment = a.deployment
           AND a.placement_revision IS NULL AND a.dispatch_gate IS NULL",
            params![
                id.run,
                id.revision,
                id.task,
                stored.epoch,
                deployment.incarnation
            ],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                ))
            },
        )
        .optional()?;
    let released: Option<bool> = tx.query_row(
        "SELECT released FROM write_reservation WHERE (run,revision,task,epoch) = (?1,?2,?3,?4) AND generation = 1",
        params![id.run, id.revision, id.task, stored.epoch], |r| r.get(0),
    ).optional()?;
    if attempt.as_ref().is_some_and(|(_, deadline, id, worker)| {
        *deadline <= 0 || !valid_key(id) || !valid_key(worker)
    }) {
        return Err(CommandError::Format);
    }
    let mut evidence = None;
    let mut completed_empty = None;
    let mut status = match (
        stored.epoch,
        stored.state.as_str(),
        attempt.as_ref(),
        released,
    ) {
        (0, "ready", None, None) => "pending",
        (1, "claimed", Some((state, deadline, _, _)), Some(false)) if state == "dispatch" => {
            if active && *deadline > now(tx)? {
                "in_flight"
            } else {
                "held"
            }
        }
        (1, "held" | "cancel_held", Some((state, _, _, _)), Some(false)) if state == "held" => {
            "held"
        }
        (1, "accepted", Some((state, _, attempt_id, worker)), Some(released))
            if state == "accepted" =>
        {
            let (completion, bytes) = accepted(tx, deployment, id, attempt_id, worker)?;
            match (completion.status, bytes, released) {
                (OutcomeStatus::Failed, None, false) => "failed",
                (OutcomeStatus::Succeeded, Some(bytes), true) => {
                    let bundle = bundle::decode_retained_bundle(
                        &bytes,
                        true,
                        &completion.outcome,
                        NAMESPACE,
                    )?;
                    if let Some(contract) = &plan.completed_empty {
                        if !contract.matches(&bundle) {
                            return Err(CommandError::Format);
                        }
                        completed_empty = Some(PreviewCompletedEmptyEvidence {
                            commit: completion.commit,
                        });
                    } else {
                        evidence = Some(
                            plan.evidence(&completion.commit, &bundle)
                                .map_err(|_| CommandError::Format)?,
                        );
                    }
                    "succeeded"
                }
                _ => return Err(CommandError::Format),
            }
        }
        _ => return Err(CommandError::Format),
    };
    // A negative projection must not hide corrupt pins or accepted evidence.
    let selection = plan.selection();
    let declared = selection.map_or(plan.assets(), |s| s.declared_assets.as_slice());
    if !declared.iter().any(|key| key == asset) {
        return Err(Rejection::Conflict.into());
    }
    let (mut materialization, mut materializations) = (None, None);
    if !plan.assets().iter().any(|key| key == asset) {
        status = "unrequested";
    } else if let Some(mut evidence) = evidence {
        if plan.assets().len() == 1 {
            materialization = Some(evidence.remove(asset).ok_or(CommandError::Format)?);
        } else {
            materializations = Some(evidence);
        }
    }
    Ok(PreviewMaterializationReport {
        version: 1,
        task: id.task.clone(),
        asset: asset.into(),
        status,
        selection: selection.cloned(),
        materialization,
        materializations,
        completed_empty,
    })
}

fn accepted(
    tx: &Connection,
    deployment: &Deployment,
    id: &InvocationId,
    attempt: &str,
    worker: &str,
) -> Result<(Completion, Option<Vec<u8>>)> {
    let (commit, bytes): (String, Option<Vec<u8>>) = tx
        .query_row(
            "SELECT a.commit_id, a.bundle FROM accepted a JOIN outcome_outbox o USING (commit_id)
         WHERE (a.run,a.revision,a.task,a.epoch) = (?1,?2,?3,1)
         AND a.captured = 0 AND a.consumption IS NULL AND a.reconciled = 0
         AND a.bundled = (a.bundle IS NOT NULL) AND o.pending IN (0,1)",
            params![id.run, id.revision, id.task],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?
        .ok_or(CommandError::Format)?;
    if !valid_key(&commit) {
        return Err(CommandError::Format);
    }
    let completion = lookup(tx, NAMESPACE, &commit)?
        .ok_or(CommandError::Format)?
        .completion;
    let fence = &completion.fence;
    if &fence.invocation != id
        || &fence.deployment != deployment
        || fence.epoch != 1
        || fence.attempt != attempt
        || fence.worker_incarnation != worker
    {
        return Err(CommandError::Format);
    }
    Ok((completion, bytes))
}

#[cfg(test)]
mod tests;
