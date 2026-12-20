//! Installed Linux preview for one producer of 1–4 declared, unpartitioned assets,
//! optionally followed by 1–3 ordinary scalar tasks connected by control edges.
//! A standalone producer can instead request one or two declared assets as a
//! proper subset. Only the selected scopes are reserved and credited.
//! A standalone single-output producer may instead pin completed-empty coverage
//! with no artifact, return value or checks. SQLite also pins a standalone
//! pair with one materialization and one completed-empty slot.
//! Gated graphs support one ordinary prerequisite and up to two scalar followers;
//! the prerequisite can opt into a bounded local artifact return. Both stores
//! also support two scalar prerequisites and up to one scalar follower. No
//! producer attempt or write reservation precedes prerequisite success.
//! Native claim, coverage, receipt and outbox remain the sole admission and
//! publication model. This module binds and reads the narrow preview contract.
//! The dedicated graph does not support retries, continuation, or database restore.
//! An accepted failure publishes no artifact and keeps its write reservation.

use super::{
    local_preview::{MAX_ARTIFACT_BYTES, NAMESPACE, require_fresh, valid_preview_asset_key},
    materialization::local_text_check::{
        PREVIEW_CHECK_RUN, read_preview_check, retained_preview_asset,
    },
    *,
};
use flow_model::{
    Limits,
    artifact_ref::ArtifactRef,
    asset::DeploymentScope,
    identity::{blob_digest, content_id},
    release::AssetCoordinate,
    result_bundle::{
        AssetOutputContract, CheckSeverity, Coverage, DeclaredAssetCheck, EmptyOutputContract,
        EmptyOutputSlot, MaterializedOutputContract, MixedOutputContract, NativeMaterialization,
        OutputEvidence, ProposedOutcome, ResultBundle, asset_key_id,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;

pub(super) mod dag;
pub mod monthly;
pub(super) mod retry;
#[cfg(target_os = "linux")]
mod staging;
pub use dag::Plan as PreviewMaterializationDag;
pub use dag::RetainedPlan as RetainedMaterializationDag;
pub use dag::{DependentScalarPlan, InstalledMaterializationGraphPlan, MaterializationGraphPlan};
#[cfg(target_os = "linux")]
pub use staging::StoppedPreviewMaterialization;

pub const RUN: &str = "local-materialization-v1";
/// Declared assets of one materialized task.
pub const MAX_OUTPUTS: usize = 4;
/// Declared assets per ordinary `flow run` task (the plan's per-task bound).
pub const MAX_ORDINARY_OUTPUTS: usize = 16;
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
    mixed: Option<(PreviewMixedPin, MixedOutputContract)>,
}

/// Exact declarations and request on the standalone subset route.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreviewMaterializationSelection {
    pub declared_assets: Vec<String>,
    pub requested_assets: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PreviewMixedPin {
    declared_assets: Vec<String>,
    empty_asset: String,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum RetainedAssets {
    All(Vec<String>),
    Subset(PreviewMaterializationSelection),
    Mixed(PreviewMixedPin),
    CompletedEmpty(String),
}

fn no_inputs() -> String {
    blob_digest(b"rustflow/local-materialization/v1/no-inputs")
}

fn completed_empty_inputs() -> String {
    blob_digest(b"rustflow/local-materialization/v1/completed-empty/no-inputs")
}

fn mixed_inputs() -> String {
    blob_digest(b"rustflow/local-materialization/v1/mixed/no-inputs")
}

impl PreviewMaterialization {
    /// The all-materialized alternative for these slots. On a completed-empty
    /// or mixed plan it is not the pinned contract or admission authority.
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

    /// Whether this key belongs to the ordinary all-required materialization contract.
    /// Whether this plan may pin the classified staging retry: one
    /// fixed-delay retry on a standalone all-required batch of 2–4 outputs.
    pub fn supports_staging_retry(&self, policy: RetryPolicy) -> bool {
        policy.is_valid()
            && !policy.is_extended()
            && !self.is_completed_empty()
            && self.selection().is_none()
            && self.mixed.is_none()
            && (2..=MAX_OUTPUTS).contains(&self.assets().len())
    }

    pub fn requires_whole_materialization(&self, asset: &str) -> bool {
        self.selection.is_none()
            && !self.is_completed_empty()
            && self.mixed.is_none()
            && self.assets.iter().any(|key| key == asset)
    }

    /// Check whether this key has an artifact role in a supported repair
    /// shape. Repair still verifies the complete accepted output contract.
    pub fn has_restore_artifact_slot(&self, asset: &str) -> bool {
        !self.is_completed_empty()
            && self.mixed_empty_asset() != Some(asset)
            && self.selection().is_none_or(|selection| {
                matches!(
                    (
                        selection.declared_assets.len(),
                        selection.requested_assets.len()
                    ),
                    (2, 1) | (3 | 4, 2)
                )
            })
            && self.assets.iter().any(|key| key == asset)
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

    /// Bind exactly two standalone SQLite output keys and pin which one is empty.
    pub fn new_mixed(
        task: &str,
        revision: &str,
        declared: &[String],
        empty_asset: &str,
    ) -> Result<Self> {
        require(declared.len() == 2)?;
        let mut plan = Self::new_batch(task, revision, declared)?;
        let index = plan
            .assets
            .iter()
            .position(|key| key == empty_asset)
            .ok_or(Rejection::Invalid)?;
        let contract = MixedOutputContract::new(plan.slots.clone(), &plan.slots[index].coordinate)
            .map_err(|_| Rejection::Invalid)?;
        plan.invocation.inputs = mixed_inputs();
        plan.invocation.output_contract = contract.digest();
        let pin = PreviewMixedPin {
            declared_assets: plan.assets.clone(),
            empty_asset: empty_asset.into(),
        };
        plan.mixed = Some((pin, contract));
        Ok(plan)
    }

    pub fn mixed_empty_asset(&self) -> Option<&str> {
        self.mixed.as_ref().map(|(pin, _)| pin.empty_asset.as_str())
    }

    /// Exact native output contract for a standalone mixed producer.
    pub fn mixed_contract(&self) -> Option<&MixedOutputContract> {
        self.mixed.as_ref().map(|(_, contract)| contract)
    }

    /// Verify both pinned roles in a mixed bundle from one retained receipt.
    pub fn mixed_records(
        &self,
        commit: &str,
        bundle: &ResultBundle,
    ) -> Result<PreviewMixedOutputRecords> {
        let (pin, contract) = self.mixed.as_ref().ok_or(CommandError::Format)?;
        if !valid_key(commit) || !valid_mixed_bundle(bundle) || !contract.matches(bundle) {
            return Err(CommandError::Format);
        }
        Ok(PreviewMixedOutputRecords {
            materialized: self.materializations_by_asset(commit, bundle)?,
            empty_asset: pin.empty_asset.clone(),
            commit: commit.into(),
        })
    }

    /// Make a two-slot proposal with one exact local artifact and one empty slot.
    pub fn mixed_bundle(&self, reference: ArtifactRef) -> Result<ResultBundle> {
        let empty_asset = self.mixed_empty_asset().ok_or(Rejection::Invalid)?;
        require(valid_references([&reference]))?;
        self.coverage_bundle(self.assets.iter().map(|asset| {
            if asset == empty_asset {
                Coverage::CompletedEmpty
            } else {
                Coverage::Materialized(reference.clone())
            }
        }))
    }

    fn canonical_contract(&self) -> String {
        if let Some((_, contract)) = &self.mixed {
            return contract.canonical_json();
        }
        self.completed_empty.as_ref().map_or_else(
            || self.contract.canonical_json(),
            EmptyOutputContract::canonical_json,
        )
    }

    fn writes(&self) -> Result<flow_model::protected_admission::WriteSet> {
        if let Some((_, contract)) = &self.mixed {
            return contract.writes(NAMESPACE).map_err(|_| CommandError::Format);
        }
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
            mixed: None,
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
        } else if let Some((pin, _)) = &self.mixed {
            serde_json::to_string(pin)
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
            RetainedAssets::Mixed(pin) => Self::new_mixed(
                &id.task,
                &id.revision,
                &pin.declared_assets,
                &pin.empty_asset,
            ),
        }
        .map_err(|_| CommandError::Format)?;
        if plan.retained_assets()?.as_deref() != Some(raw) {
            return Err(CommandError::Format);
        }
        Ok(plan)
    }

    fn slot(task: &str, revision: &str, asset: &str) -> Result<EmptyOutputSlot> {
        Self::route_slot(RUN, task, revision, asset)
    }

    /// The same unpartitioned asset coordinate, bound to a producer on `run`.
    /// Asset and coordinate identities do not depend on the route.
    fn route_slot(run: &str, task: &str, revision: &str, asset: &str) -> Result<EmptyOutputSlot> {
        let asset_id = asset_key_id(asset).map_err(|_| Rejection::Invalid)?;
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
            &json!({"preview":run,"coordinate":coordinate,"revision":revision,"task":task}),
            ID_LIMITS,
        )
        .map_err(|_| Rejection::Invalid)?;
        Ok(EmptyOutputSlot {
            asset: asset_id,
            coordinate,
            binding,
        })
    }

    /// Pin the declared outputs of one ordinary `flow run` asset task: the
    /// standalone route's slots, bound to the ordinary run, with explicit
    /// completeness and named checks. `checks` holds (name, asset, severity).
    pub fn ordinary_contract(
        task: &str,
        revision: &str,
        assets: &[String],
        subset: bool,
        checks: &[(String, String, CheckSeverity)],
    ) -> Result<AssetOutputContract> {
        require(
            valid_key(task)
                && valid_digest(revision)
                && (1..=MAX_ORDINARY_OUTPUTS).contains(&assets.len())
                && assets.iter().all(|asset| valid_preview_asset_key(asset)),
        )?;
        let slots = assets
            .iter()
            .map(|asset| {
                Self::route_slot(super::local_preview::RUN, task, revision, asset)
                    .map(|slot| (asset.clone(), slot))
            })
            .collect::<Result<Vec<_>>>()?;
        let checks = checks
            .iter()
            .map(|(name, asset, severity)| {
                let (_, slot) = slots
                    .iter()
                    .find(|(key, _)| key == asset)
                    .ok_or(Rejection::Invalid)?;
                let contract = content_id(
                    "contract",
                    &json!({"ordinary_asset_check":name,"binding":slot.binding}),
                    ID_LIMITS,
                )
                .map_err(|_| Rejection::Invalid)?;
                Ok(DeclaredAssetCheck {
                    coordinate: slot.coordinate.clone(),
                    name: name.clone(),
                    contract,
                    severity: *severity,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        AssetOutputContract::new(slots, subset, checks).map_err(|_| Rejection::Invalid.into())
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
                && self.mixed.is_none()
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
        Ok(report_materializations(
            self.materialized_records(commit, bundle)?,
        ))
    }

    /// Map the complete accepted bundle to typed records only after checking
    /// every required output binding and its exact local artifact contract.
    pub fn materialized_records(
        &self,
        commit: &str,
        bundle: &ResultBundle,
    ) -> Result<BTreeMap<String, NativeMaterialization>> {
        require(
            !self.is_completed_empty()
                && self.mixed.is_none()
                && valid_key(commit)
                && preview_outputs(bundle).is_some()
                && self.contract.matches(bundle),
        )?;
        self.materializations_by_asset(commit, bundle)
    }

    fn materializations_by_asset(
        &self,
        commit: &str,
        bundle: &ResultBundle,
    ) -> Result<BTreeMap<String, NativeMaterialization>> {
        NativeMaterialization::from_accepted_bundle(commit, bundle)
            .into_iter()
            .map(|record| {
                let index = self
                    .slots
                    .iter()
                    .position(|slot| slot.coordinate == record.coordinate)
                    .ok_or(CommandError::Format)?;
                Ok((self.assets[index].clone(), record))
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mixed_outputs: Option<PreviewMixedOutputEvidence>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supplied_inputs: Option<Vec<PreviewSuppliedInput>>,
}

/// Exact named input and retained scalar receipt on the closed materialization chain.
#[derive(Debug, Serialize)]
pub struct PreviewSuppliedInput {
    pub(in crate::native_task) consumer: String,
    consumer_attempt: String,
    pub(in crate::native_task) consumer_commit: String,
    pub(in crate::native_task) input: String,
    pub(in crate::native_task) upstream: String,
    upstream_attempt: String,
    pub(in crate::native_task) upstream_commit: String,
    upstream_outcome: String,
}

/// Materialized and completed-empty coverage from one accepted native batch.
#[derive(Debug, Serialize)]
pub struct PreviewMixedOutputEvidence {
    pub materialized: BTreeMap<String, PreviewMaterializationEvidence>,
    pub completed_empty: BTreeMap<String, PreviewCompletedEmptyEvidence>,
}

/// One verified materialization and one completed-empty slot from the same commit.
pub struct PreviewMixedOutputRecords {
    materialized: BTreeMap<String, NativeMaterialization>,
    empty_asset: String,
    commit: String,
}

impl PreviewMixedOutputRecords {
    pub fn into_materialization(mut self, asset: &str) -> Option<NativeMaterialization> {
        self.materialized.remove(asset)
    }

    pub fn into_evidence(self) -> PreviewMixedOutputEvidence {
        PreviewMixedOutputEvidence {
            materialized: report_materializations(self.materialized),
            completed_empty: BTreeMap::from([(
                self.empty_asset,
                PreviewCompletedEmptyEvidence {
                    commit: self.commit,
                },
            )]),
        }
    }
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

#[doc(hidden)]
pub fn report_materializations(
    records: BTreeMap<String, NativeMaterialization>,
) -> BTreeMap<String, PreviewMaterializationEvidence> {
    records
        .into_iter()
        .map(|(asset, record)| {
            (
                asset,
                PreviewMaterializationEvidence {
                    id: record.id,
                    commit: record.commit,
                    artifact: record.artifact.to_value(),
                },
            )
        })
        .collect()
}

impl SqliteTaskStore {
    /// Fence a completed-empty worker whose reply was lost. The exact live
    /// claim is required; this does not release its reservation or accept an
    /// outcome, and does not authorize generic cancellation or redispatch.
    pub fn hold_preview_completed_empty(&mut self, fence: &Fence) -> Result<()> {
        self.hold_preview_coverage(fence, dag::Role::CompletedEmptyProducer)
    }

    /// Fence a mixed producer after a lost reply without accepting or releasing it.
    pub fn hold_preview_mixed(&mut self, fence: &Fence) -> Result<()> {
        self.hold_preview_coverage(fence, dag::Role::MixedProducer)
    }

    fn hold_preview_coverage(&mut self, fence: &Fence, role: dag::Role) -> Result<()> {
        require(valid_fence(fence) && self.deployment.namespace == NAMESPACE)?;
        let id = &fence.invocation;
        self.write(|tx, deployment| {
            require(
                id.run == RUN && dag::role(tx, id)? == role,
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
        self.submit_materialization_graph(plan, None, None, None)
            .map(|_| ())
    }

    /// Create-only publication of one standalone all-required batch of 2–4
    /// outputs with an immutable one-retry fixed-delay policy. Only a trusted
    /// staging error recorded on the live fence spends the retry; a new native
    /// attempt then takes a new fence once the delay has elapsed. The original
    /// write reservation spans both attempts and is released only by success.
    pub fn submit_preview_materialization_with_retry(
        &mut self,
        plan: &PreviewMaterialization,
        retry: RetryPolicy,
    ) -> Result<()> {
        self.submit_materialization_graph(plan, None, None, Some(retry))
            .map(|_| ())
    }

    /// Create-only publication of one standalone all-required producer bound
    /// to a fresh placement policy. The producer is one indivisible task:
    /// its binding covers every output and the snapshot names logical slots,
    /// which this transaction registers as fresh worker incarnations before
    /// activating revision 1. Ordinary native claim then enforces the policy;
    /// a denied worker takes no attempt. Returns the revision and incarnations.
    /// Placement replacement, selection, mixed, completed-empty and graph
    /// routes are not supported.
    pub fn submit_placed_preview_materialization(
        &mut self,
        plan: &PreviewMaterialization,
        binding: &TaskPlacement,
        snapshot: &PolicySnapshot,
    ) -> Result<(i64, BTreeMap<String, String>)> {
        self.submit_placed_preview_materialization_with(plan, binding, snapshot, None)
    }

    /// The placed standalone batch with the same staging retry policy as
    /// [`Self::submit_preview_materialization_with_retry`]. Every attempt is
    /// admitted under the sole placement revision.
    pub fn submit_placed_preview_materialization_with_retry(
        &mut self,
        plan: &PreviewMaterialization,
        binding: &TaskPlacement,
        snapshot: &PolicySnapshot,
        retry: RetryPolicy,
    ) -> Result<(i64, BTreeMap<String, String>)> {
        self.submit_placed_preview_materialization_with(plan, binding, snapshot, Some(retry))
    }

    fn submit_placed_preview_materialization_with(
        &mut self,
        plan: &PreviewMaterialization,
        binding: &TaskPlacement,
        snapshot: &PolicySnapshot,
        retry: Option<RetryPolicy>,
    ) -> Result<(i64, BTreeMap<String, String>)> {
        let id = &plan.invocation.id;
        require(
            !plan.is_completed_empty()
                && plan.selection().is_none()
                && plan.mixed.is_none()
                && binding.task == id.task
                && snapshot.tasks.len() == 1
                && snapshot.tasks.contains(&id.task)
                && snapshot
                    .workers
                    .iter()
                    .all(|(slot, facts)| slot == &facts.slot),
        )?;
        snapshot.verify_offline_definitions(&plan.invocation.definition)?;
        let bytes = binding.encode_for_submit()?;
        self.submit_materialization_graph(plan, None, Some((&bytes, snapshot)), retry)?
            .ok_or(CommandError::Format)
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
            None,
            None,
        )
        .map(|_| ())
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
            None,
            None,
        )
        .map(|_| ())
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
            None,
            None,
        )
        .map(|_| ())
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
        self.submit_materialization_graph(plan, Some(dag), None, None)
            .map(|_| ())
    }

    /// Install the closed SQLite scalar chain with both named DATA inputs.
    pub fn submit_preview_dependent_scalar_materialization_dag(
        &mut self,
        plan: &PreviewMaterialization,
        chain: DependentScalarPlan,
    ) -> Result<()> {
        require(ordinary_deferral::enabled(&self.conn)?)?;
        self.submit_materialization_graph(
            plan,
            Some(InstalledMaterializationGraphPlan::dependent(plan, chain)?),
            None,
            None,
        )
        .map(|_| ())
    }

    fn submit_materialization_graph(
        &mut self,
        plan: &PreviewMaterialization,
        dag: Option<InstalledMaterializationGraphPlan>,
        placed: Option<(&[u8], &PolicySnapshot)>,
        retry: Option<RetryPolicy>,
    ) -> Result<Option<(i64, BTreeMap<String, String>)>> {
        let id = &plan.invocation.id;
        require(
            (dag.is_none() && placed.is_none())
                || (!plan.is_completed_empty()
                    && plan.selection().is_none()
                    && plan.mixed.is_none()
                    && (dag.is_none() || placed.is_none())),
        )?;
        require(retry.is_none_or(|policy| dag.is_none() && retry::supports(plan, policy)))?;
        let expected = if plan.is_completed_empty() {
            PreviewMaterialization::new_completed_empty(&id.task, &id.revision, plan.asset())?
        } else if let Some(empty_asset) = plan.mixed_empty_asset() {
            PreviewMaterialization::new_mixed(&id.task, &id.revision, plan.assets(), empty_asset)?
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
        let invocation = match &dag {
            Some(dag) => dag.producer_invocation(&expected)?,
            None => expected.invocation.clone(),
        };
        let submit = Self::prepare_bound_submission(
            &invocation,
            placed.map(|(bytes, _)| bytes),
            after,
            Some(&writes),
            Some(&contract),
            Some(placement::CompletionPin::PreviewMaterialization(retry)),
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
            let Some((_, snapshot)) = placed else {
                return Ok(None);
            };
            // Same incarnation rewrite as the configured ordinary preview,
            // without its preview_placement marker: this graph is not an
            // ordinary preview and has no replacement route.
            let mut policy = snapshot.clone();
            policy.workers.clear();
            let mut incarnations = BTreeMap::new();
            for (index, (slot, facts)) in snapshot.workers.iter().enumerate() {
                let incarnation = register_worker_in_transaction(
                    tx,
                    deployment,
                    slot,
                    snapshot.registration_runtimes.get(slot),
                    &flow_model::native_lifecycle::WorkerHost::detect_slot(
                        index,
                        snapshot.workers.len(),
                    ),
                )?;
                policy.workers.insert(incarnation.clone(), facts.clone());
                incarnations.insert(slot.clone(), incarnation);
            }
            let revision = placement::activate_in_transaction(tx, deployment, None, &policy)?;
            Ok(Some((revision, incarnations)))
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

    /// Stopped CLI projection; keep passive observations out of outcome and
    /// catalog reports. Both reads share the exact same native snapshot.
    #[cfg(target_os = "linux")]
    pub fn inspect_stopped_preview_materialization(
        &self,
        asset: &str,
    ) -> Result<StoppedPreviewMaterialization> {
        require(self.deployment.namespace == NAMESPACE && valid_preview_asset_key(asset))?;
        let tx = self.conn.unchecked_transaction()?;
        let (report, observation) = inspect_with(&tx, &self.deployment, asset, staging::read)?;
        tx.commit()?;
        Ok(StoppedPreviewMaterialization::new(report, observation))
    }

    /// Read the exact accepted local artifact (task, commit, reference) for one
    /// artifact output of a standalone whole, subset or mixed producer, or the dependent scalar chain.
    /// Checks the same native proof as inspection in one read snapshot. It never accesses the
    /// CAS, changes metadata, or grants execution or publication authority.
    pub fn preview_materialization_restore_target(
        &self,
        asset: &str,
    ) -> Result<(String, String, ArtifactRef)> {
        require(self.deployment.namespace == NAMESPACE && valid_preview_asset_key(asset))?;
        let tx = self.conn.unchecked_transaction()?;
        let (task, record) = if let Some(graph) = dag::Graph::read(&tx)? {
            if graph.dependent_chain().is_none() || !single_required_output(&graph.producer, asset)
            {
                return Err(Rejection::Conflict.into());
            }
            let ProducerInspection::Materialized(mut records) =
                inspect_graph_producer(&tx, &self.deployment, &graph)?
            else {
                return Err(Rejection::Conflict.into());
            };
            let record = records.remove(asset).ok_or(CommandError::Format)?;
            graph
                .supplied_inputs(&tx, &record.commit)?
                .ok_or(CommandError::Format)?;
            (graph.producer.invocation.id.task, record)
        } else {
            let (plan, stored, check) = read_standalone_producer(&tx, asset)?;
            if !plan.has_restore_artifact_slot(asset) {
                return Err(Rejection::Conflict.into());
            }
            let (inspected, _) =
                inspect_standalone(&tx, &self.deployment, asset, &plan, &stored, check)?;
            let record = match inspected {
                ProducerInspection::Materialized(mut records) => records.remove(asset),
                ProducerInspection::Mixed(records) => records.into_materialization(asset),
                _ => return Err(Rejection::Conflict.into()),
            }
            .ok_or(CommandError::Format)?;
            (plan.invocation.id.task, record)
        };
        tx.commit()?;
        Ok((task, record.commit, record.artifact))
    }
}

/// Read one required output only after verifying the closed graph, including
/// its original attempt, write reservation, acceptance and outbox.
pub(super) fn read_single_materialized_producer(
    tx: &Connection,
    deployment: &Deployment,
    asset: &str,
) -> Result<(
    Receipt,
    NativeMaterialization,
    Option<PreviewLocalTextCheckBinding>,
)> {
    require(deployment.namespace == NAMESPACE && valid_preview_asset_key(asset))?;
    if tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM preview_materialization_dag)",
        [],
        |r| r.get::<_, bool>(0),
    )? {
        return Err(Rejection::Conflict.into());
    }
    let (plan, stored, check) = read_standalone_producer(tx, asset)?;
    if !single_required_output(&plan, asset) {
        return Err(Rejection::Conflict.into());
    }
    let (inspected, binding) = inspect_standalone(tx, deployment, asset, &plan, &stored, check)?;
    let ProducerInspection::Materialized(mut records) = inspected else {
        return Err(Rejection::Conflict.into());
    };
    let record = records.remove(asset).ok_or(CommandError::Format)?;
    let receipt = match &binding {
        Some(binding) => binding.producer.clone(),
        None => producer_receipt(tx, &plan, &record)?,
    };
    Ok((receipt, record, binding))
}

/// Resolve the persisted selector, then revalidate the entire graph. A v1
/// approval with no selector has never dispatched and needs the owner key.
pub(super) fn read_bound_preview_check(
    tx: &Connection,
    deployment: &Deployment,
) -> Result<Option<PreviewLocalTextCheckBinding>> {
    let mut statement =
        tx.prepare("SELECT required_outputs, epoch FROM invocation WHERE run = ?1 LIMIT 2")?;
    let mut rows = statement.query([PREVIEW_CHECK_RUN])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let raw: String = row.get(0)?;
    let epoch: i64 = row.get(1)?;
    if rows.next()?.is_some() {
        return Err(CommandError::Format);
    }
    let Some(asset) = retained_preview_asset(&raw)? else {
        return if epoch == 0 {
            Ok(None)
        } else {
            Err(CommandError::Format)
        };
    };
    let (_, _, binding) = read_single_materialized_producer(tx, deployment, &asset)?;
    Ok(Some(binding.ok_or(CommandError::Format)?))
}

fn single_required_output(plan: &PreviewMaterialization, asset: &str) -> bool {
    plan.assets().len() == 1 && plan.requires_whole_materialization(asset)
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

pub(super) fn valid_mixed_bundle(bundle: &ResultBundle) -> bool {
    bundle.workspace() == NAMESPACE
        && bundle.mixed_outputs().is_some()
        && valid_references(bundle.artifacts())
}

/// Recognize 1–4 materialized local outputs (at most 2 KiB in total), with no
/// return value or checks. This does not validate the pinned binding or durability.
pub fn preview_outputs(bundle: &ResultBundle) -> Option<&[OutputEvidence]> {
    let outputs = bundle.materialized_outputs()?;
    (bundle.workspace() == NAMESPACE
        && outputs.len() <= MAX_OUTPUTS
        && valid_references(outputs.iter().filter_map(|output| match &output.coverage {
            Coverage::Materialized(reference) => Some(reference),
            Coverage::CompletedEmpty | Coverage::LateReportedMaterialization { .. } => None,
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
        Coverage::CompletedEmpty | Coverage::LateReportedMaterialization { .. } => None,
    }
}

pub(super) fn exists(tx: &Connection) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM invocation WHERE run = ?1)",
        [RUN],
        |r| r.get(0),
    )?)
}

/// The DAG and the pinned standalone coverage routes are closed to generic
/// submission, placement, and assessed release. Preserve legacy standalone paths.
pub(super) fn closed(tx: &Connection) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM preview_materialization_dag)
          OR EXISTS (SELECT 1 FROM invocation WHERE run = ?4
              AND EXISTS (SELECT 1 FROM deployment WHERE namespace = ?5))
          OR EXISTS (SELECT 1 FROM invocation WHERE run = ?1 AND
              (inputs IN (?2, ?3) OR json_type(preview_materialization_assets) = 'text'
               OR json_type(preview_materialization_assets, '$.empty_asset') IS NOT NULL))",
        params![
            RUN,
            completed_empty_inputs(),
            mixed_inputs(),
            PREVIEW_CHECK_RUN,
            NAMESPACE
        ],
        |r| r.get(0),
    )?)
}

/// Recognize the route before a wrong artifact completion can touch the CAS.
pub(super) fn standalone_coverage_route(tx: &Connection, id: &InvocationId) -> Result<bool> {
    Ok(id.run == RUN
        && tx.query_row(
            "SELECT EXISTS (SELECT 1 FROM invocation WHERE (run, revision, task) = (?1, ?2, ?3)
           AND (inputs IN (?4, ?5) OR json_type(preview_materialization_assets) = 'text'
                OR json_type(preview_materialization_assets, '$.empty_asset') IS NOT NULL))",
            params![
                id.run,
                id.revision,
                id.task,
                completed_empty_inputs(),
                mixed_inputs()
            ],
            |r| r.get(0),
        )?)
}

pub(super) fn mixed_route(tx: &Connection, id: &InvocationId) -> Result<bool> {
    Ok(id.run == RUN
        && tx.query_row(
            "SELECT EXISTS (SELECT 1 FROM invocation WHERE (run, revision, task) = (?1, ?2, ?3)
             AND (inputs = ?4 OR json_type(preview_materialization_assets, '$.empty_asset') IS NOT NULL))",
            params![id.run, id.revision, id.task, mixed_inputs()],
            |r| r.get(0),
        )?)
}

/// Asset keys of the retained materialization DAG producer, for a workspace
/// catalog read in the caller's snapshot. `None` without a retained DAG.
pub(super) fn catalog_dag_assets(tx: &Connection) -> Result<Option<Vec<String>>> {
    Ok(dag::Graph::read(tx)?.map(|graph| graph.producer.assets.clone()))
}

pub(super) fn inspect(
    tx: &Connection,
    deployment: &Deployment,
    asset: &str,
) -> Result<PreviewMaterializationReport> {
    inspect_with(tx, deployment, asset, |_, _, _, _, _| Ok(())).map(|(report, ())| report)
}

fn inspect_with<T>(
    tx: &Connection,
    deployment: &Deployment,
    asset: &str,
    extra: impl FnOnce(
        &Connection,
        &Deployment,
        &PreviewMaterialization,
        &StoredInvocation,
        &PreviewMaterializationReport,
    ) -> Result<T>,
) -> Result<(PreviewMaterializationReport, T)> {
    if let Some(graph) = dag::Graph::read(tx)? {
        let inspected = inspect_graph_producer(tx, deployment, &graph)?;
        let mut report = inspected.report(&graph.producer, asset)?;
        if let Some(materialization) = &report.materialization {
            report.supplied_inputs = graph.supplied_inputs(tx, &materialization.commit)?;
        }
        let extra = extra(
            tx,
            deployment,
            &graph.producer,
            &graph.producer_row,
            &report,
        )?;
        Ok((report, extra))
    } else {
        let (plan, stored, check) = read_standalone_producer(tx, asset)?;
        let (inspected, _) = inspect_standalone(tx, deployment, asset, &plan, &stored, check)?;
        let report = inspected.report(&plan, asset)?;
        let extra = extra(tx, deployment, &plan, &stored, &report)?;
        Ok((report, extra))
    }
}

fn inspect_graph_producer(
    tx: &Connection,
    deployment: &Deployment,
    graph: &dag::Graph,
) -> Result<ProducerInspection> {
    let (attempts, receipts) = graph.ordinary_counts(tx, deployment)?;
    inspect_producer(
        tx,
        deployment,
        &graph.producer,
        &graph.producer_row,
        (attempts, receipts, 0, 0),
    )
}

fn read_standalone_producer(
    tx: &Connection,
    asset: &str,
) -> Result<(
    PreviewMaterialization,
    StoredInvocation,
    Option<StoredInvocation>,
)> {
    let mut graph = tx.prepare("SELECT run, revision, task FROM invocation LIMIT 3")?;
    let mut rows = graph.query([])?;
    let first = read_id(rows.next()?.ok_or(Rejection::Conflict)?)?;
    let second = rows.next()?.map(read_id).transpose()?;
    let (id, check) = match (first, second) {
        (producer, None) if producer.run == RUN => (producer, None),
        (producer, Some(check)) if producer.run == RUN && check.run == PREVIEW_CHECK_RUN => {
            (producer, Some(check))
        }
        (check, Some(producer)) if producer.run == RUN && check.run == PREVIEW_CHECK_RUN => {
            (producer, Some(check))
        }
        _ => return Err(Rejection::Conflict.into()),
    };
    if rows.next()?.is_some() {
        return Err(Rejection::Conflict.into());
    }
    let plan = match read_retained_assets(tx, &id)? {
        Some(retained) => PreviewMaterialization::parse_retained_assets(&id, &retained),
        None => PreviewMaterialization::new(&id.task, &id.revision, asset),
    }?;
    let stored = read_invocation(tx, &id)?.ok_or(CommandError::Format)?;
    if stored.predecessors != "[]" {
        return Err(CommandError::Format);
    }
    let check = check
        .map(|id| read_invocation(tx, &id)?.ok_or(CommandError::Format))
        .transpose()?;
    Ok((plan, stored, check))
}

fn inspect_standalone(
    tx: &Connection,
    deployment: &Deployment,
    asset: &str,
    plan: &PreviewMaterialization,
    stored: &StoredInvocation,
    check: Option<StoredInvocation>,
) -> Result<(ProducerInspection, Option<PreviewLocalTextCheckBinding>)> {
    let (check_attempts, check_receipts) = check.as_ref().map_or((0, 0), |row| {
        (row.epoch, i64::from(row.state == "accepted"))
    });
    let inspected = inspect_producer(
        tx,
        deployment,
        plan,
        stored,
        (
            check_attempts,
            check_receipts,
            i64::from(check.is_some()),
            check_attempts,
        ),
    )?;
    let Some(check) = check else {
        return Ok((inspected, None));
    };
    if !single_required_output(plan, asset) {
        return Err(Rejection::Conflict.into());
    }
    let ProducerInspection::Materialized(records) = &inspected else {
        return Err(CommandError::Format);
    };
    let subject = records.get(asset).ok_or(CommandError::Format)?;
    let producer = producer_receipt(tx, plan, subject)?;
    let epoch = check.epoch;
    let state = check.state.clone();
    let mut binding = read_preview_check(tx, producer, subject.clone(), asset, check)?;
    binding.state = inspect_check_attempt(tx, deployment, &binding, epoch, &state, Some(2))?;
    Ok((inspected, Some(binding)))
}

fn producer_receipt(
    tx: &Connection,
    plan: &PreviewMaterialization,
    subject: &NativeMaterialization,
) -> Result<Receipt> {
    let receipt = lookup(tx, NAMESPACE, &subject.commit)?.ok_or(CommandError::Format)?;
    if receipt.completion.fence.invocation != plan.invocation.id {
        return Err(CommandError::Format);
    }
    Ok(receipt)
}

fn read_retained_assets(tx: &Connection, id: &InvocationId) -> Result<Option<String>> {
    Ok(tx.query_row(
        "SELECT preview_materialization_assets FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
        params![id.run, id.revision, id.task],
        |r| r.get(0),
    )?)
}

enum ProducerInspection {
    NoSuccess(&'static str),
    Materialized(BTreeMap<String, NativeMaterialization>),
    CompletedEmpty(PreviewCompletedEmptyEvidence),
    Mixed(PreviewMixedOutputRecords),
}

impl ProducerInspection {
    fn report(
        self,
        plan: &PreviewMaterialization,
        asset: &str,
    ) -> Result<PreviewMaterializationReport> {
        // A negative projection must not hide corrupt pins or accepted evidence.
        let selection = plan.selection();
        let declared = selection.map_or(plan.assets(), |s| s.declared_assets.as_slice());
        if !declared.iter().any(|key| key == asset) {
            return Err(Rejection::Conflict.into());
        }
        let mut report = PreviewMaterializationReport {
            version: 1,
            task: plan.invocation.id.task.clone(),
            asset: asset.into(),
            status: "succeeded",
            selection: selection.cloned(),
            materialization: None,
            materializations: None,
            completed_empty: None,
            mixed_outputs: None,
            supplied_inputs: None,
        };
        if !plan.assets().iter().any(|key| key == asset) {
            report.status = "unrequested";
        } else {
            match self {
                Self::NoSuccess(status) => report.status = status,
                Self::Materialized(records) => {
                    let mut evidence = report_materializations(records);
                    if plan.assets().len() == 1 {
                        report.materialization =
                            Some(evidence.remove(asset).ok_or(CommandError::Format)?);
                    } else {
                        report.materializations = Some(evidence);
                    }
                }
                Self::CompletedEmpty(evidence) => report.completed_empty = Some(evidence),
                Self::Mixed(records) => report.mixed_outputs = Some(records.into_evidence()),
            }
        }
        Ok(report)
    }
}

fn inspect_producer(
    tx: &Connection,
    deployment: &Deployment,
    plan: &PreviewMaterialization,
    stored: &StoredInvocation,
    (extra_attempts, extra_accepted, check_writes, check_reservations): (i64, i64, i64, i64),
) -> Result<ProducerInspection> {
    use ProducerInspection::*;
    let id = &plan.invocation.id;
    let writes = plan.writes()?;
    let placement_revision = placed_revision(tx, plan, stored)?;
    if placement_revision.is_some()
        && (
            extra_attempts,
            extra_accepted,
            check_writes,
            check_reservations,
        ) != (0, 0, 0, 0)
    {
        return Err(CommandError::Format);
    }
    // A retried standalone batch keeps its original reservation; every
    // earlier attempt (or the waiting current one) is a classified failure.
    let attempt = read_scoped_attempt(tx, deployment, id, stored.epoch, placement_revision)?;
    let waiting = attempt
        .as_ref()
        .is_some_and(|attempt| attempt.state == "retry_failed");
    let failures = retry::failures(tx, deployment, plan, stored, waiting, placement_revision)?;
    if stored.epoch > failures + 1 || (waiting && stored.epoch != failures) {
        return Err(CommandError::Format);
    }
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
            extra_attempts,
            extra_accepted,
            check_writes,
            check_reservations,
            i64::from(placement_revision.is_some()),
            failures,
        ],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    if stored.invocation != plan.invocation
        || !exact
        || !write_scope::matches_declaration(tx, id, Some(&writes))?
        || (stored.epoch >= 1 && predecessors::successful(tx, id, &stored.predecessors)?.is_none())
    {
        return Err(CommandError::Format);
    }

    let released = reservation_released(tx, id, stored.epoch.min(1), Some(1))?;
    let inspected = match (
        stored.epoch,
        stored.state.as_str(),
        attempt.as_ref(),
        released,
    ) {
        (0, "ready", None, None) => NoSuccess("pending"),
        // Only a classified staging failure with remaining budget waits here.
        (1.., "ready", Some(attempt), Some(false)) if attempt.state == "retry_failed" => {
            NoSuccess("retry_waiting")
        }
        (1.., "cancel_held", Some(attempt), Some(false)) if attempt.state == "retry_failed" => {
            NoSuccess("held")
        }
        (1.., "claimed", Some(attempt), Some(false)) if attempt.state == "dispatch" => {
            if active && attempt.deadline > now(tx)? {
                NoSuccess("in_flight")
            } else {
                NoSuccess("held")
            }
        }
        (1.., "held" | "cancel_held", Some(attempt), Some(false)) if attempt.state == "held" => {
            NoSuccess("held")
        }
        (epoch @ 1.., "accepted", Some(attempt), Some(released)) if attempt.state == "accepted" => {
            let (completion, bytes) =
                accepted_at(tx, deployment, id, epoch, &attempt.id, &attempt.worker)?;
            match (completion.status, bytes, released) {
                (OutcomeStatus::Failed, None, false) => NoSuccess("failed"),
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
                        CompletedEmpty(PreviewCompletedEmptyEvidence {
                            commit: completion.commit,
                        })
                    } else if plan.mixed.is_some() {
                        Mixed(plan.mixed_records(&completion.commit, &bundle)?)
                    } else {
                        Materialized(
                            plan.materialized_records(&completion.commit, &bundle)
                                .map_err(|_| CommandError::Format)?,
                        )
                    }
                }
                _ => return Err(CommandError::Format),
            }
        }
        _ => return Err(CommandError::Format),
    };
    Ok(inspected)
}

pub(super) fn inspect_check_attempt(
    tx: &Connection,
    deployment: &Deployment,
    binding: &PreviewLocalTextCheckBinding,
    epoch: i64,
    state: &str,
    generation: Option<i64>,
) -> Result<PreviewTextCheckState> {
    use PreviewTextCheckState::*;
    let id = &binding.evaluation.id;
    let attempt = read_scoped_attempt(tx, deployment, id, epoch, None)?;
    let released = reservation_released(tx, id, epoch, generation)?;
    if generation.is_none() {
        // A scheduled workspace may have many other attempts and write
        // generations. Require the exact evaluator's own bounded history.
        let expected = (epoch, i64::from(state == "accepted"), i64::from(epoch == 1));
        let actual = tx.query_row(
            "SELECT (SELECT count(*) FROM attempt WHERE (run,revision,task) = (?1,?2,?3)),
                    (SELECT count(*) FROM accepted WHERE (run,revision,task) = (?1,?2,?3)),
                    (SELECT count(*) FROM write_reservation WHERE (run,revision,task) = (?1,?2,?3))",
            params![id.run, id.revision, id.task],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;
        if expected != actual || attempt.is_some() != (epoch == 1) {
            return Err(CommandError::Format);
        }
    }
    match (epoch, state, attempt, released) {
        (0, "ready", None, None) => Ok(Pending),
        (0, "cancelled", None, None) => Ok(Cancelled),
        (1, "claimed", Some(attempt), Some(false)) if attempt.state == "dispatch" => {
            let active: bool =
                tx.query_row("SELECT active FROM deployment", [], |row| row.get(0))?;
            Ok(if active && attempt.deadline > now(tx)? {
                InFlight
            } else {
                Held
            })
        }
        (1, "held" | "cancel_held", Some(attempt), Some(false)) if attempt.state == "held" => {
            Ok(Held)
        }
        (1, "accepted", Some(attempt), Some(true)) if attempt.state == "accepted" => {
            let (completion, bytes) = accepted(tx, deployment, id, &attempt.id, &attempt.worker)?;
            if completion.commit != binding.evaluation_commit.as_str()
                || completion.status != OutcomeStatus::Succeeded
            {
                return Err(CommandError::Format);
            }
            let bundle = bundle::decode_retained_bundle(
                &bytes.ok_or(CommandError::Format)?,
                true,
                &completion.outcome,
                &deployment.namespace,
            )?;
            let (report, verdict) = binding.report_evidence(&bundle)?;
            Ok(Accepted {
                receipt: Box::new(Receipt { completion }),
                report,
                verdict,
            })
        }
        _ => Err(CommandError::Format),
    }
}

struct ScopedAttempt {
    state: String,
    deadline: i64,
    id: String,
    worker: String,
}

/// The sole placement revision of a placed standalone all-required producer,
/// or `None` for the unplaced routes. A placed producer has no graph, check,
/// selection, mixed or completed-empty pin, no ordinary preview marker and
/// exactly one activated policy; there is no replacement route.
pub(super) fn placed_revision(
    tx: &Connection,
    plan: &PreviewMaterialization,
    stored: &StoredInvocation,
) -> Result<Option<i64>> {
    let head = placement::head(tx)?;
    match (&stored.placement, head) {
        (None, None) => Ok(None),
        (Some(_), Some(1))
            if plan.invocation.id.run == RUN
                && !plan.is_completed_empty()
                && plan.selection().is_none()
                && plan.mixed.is_none()
                && stored.predecessors == "[]"
                && super::preview_placement::installed(tx)?.is_none()
                && !dag::installed(tx)? =>
        {
            Ok(Some(1))
        }
        _ => Err(CommandError::Format),
    }
}

/// A placed standalone producer was admitted only under its sole policy.
fn read_scoped_attempt(
    tx: &Connection,
    deployment: &Deployment,
    id: &InvocationId,
    epoch: i64,
    placement_revision: Option<i64>,
) -> Result<Option<ScopedAttempt>> {
    let attempt = tx
        .query_row(
            "SELECT a.state, a.deadline, a.id, a.worker
         FROM attempt a JOIN worker w ON w.incarnation = a.worker
         WHERE (a.run,a.revision,a.task,a.epoch) = (?1,?2,?3,?4)
           AND a.deployment = ?5 AND w.deployment = a.deployment
           AND a.placement_revision IS ?6 AND a.dispatch_gate IS NULL",
            params![
                id.run,
                id.revision,
                id.task,
                epoch,
                deployment.incarnation,
                placement_revision
            ],
            |r| {
                Ok(ScopedAttempt {
                    state: r.get(0)?,
                    deadline: r.get(1)?,
                    id: r.get(2)?,
                    worker: r.get(3)?,
                })
            },
        )
        .optional()?;
    if attempt.as_ref().is_some_and(|attempt| {
        attempt.deadline <= 0 || !valid_key(&attempt.id) || !valid_key(&attempt.worker)
    }) {
        return Err(CommandError::Format);
    }
    Ok(attempt)
}

fn reservation_released(
    tx: &Connection,
    id: &InvocationId,
    epoch: i64,
    generation: Option<i64>,
) -> Result<Option<bool>> {
    Ok(tx
        .query_row(
            "SELECT released FROM write_reservation WHERE (run,revision,task,epoch) = (?1,?2,?3,?4)
            AND (?5 IS NULL OR generation = ?5)",
            params![id.run, id.revision, id.task, epoch, generation],
            |r| r.get(0),
        )
        .optional()?)
}

fn accepted(
    tx: &Connection,
    deployment: &Deployment,
    id: &InvocationId,
    attempt: &str,
    worker: &str,
) -> Result<(Completion, Option<Vec<u8>>)> {
    accepted_at(tx, deployment, id, 1, attempt, worker)
}

/// The exact accepted receipt of one epoch's attempt.
fn accepted_at(
    tx: &Connection,
    deployment: &Deployment,
    id: &InvocationId,
    epoch: i64,
    attempt: &str,
    worker: &str,
) -> Result<(Completion, Option<Vec<u8>>)> {
    let (commit, bytes): (String, Option<Vec<u8>>) = tx
        .query_row(
            "SELECT a.commit_id, a.bundle FROM accepted a JOIN outcome_outbox o USING (commit_id)
         WHERE (a.run,a.revision,a.task,a.epoch) = (?1,?2,?3,?4)
         AND a.captured = 0 AND a.consumption IS NULL AND a.reconciled = 0
         AND a.named_bundle = 0 AND a.cutoff_accepted_at_ms IS NULL
         AND a.bundled = (a.bundle IS NOT NULL) AND o.pending IN (0,1)",
            params![id.run, id.revision, id.task, epoch],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?
        .ok_or(CommandError::Format)?;
    if !valid_key(&commit) {
        return Err(CommandError::Format);
    }
    let completion = lookup(tx, &deployment.namespace, &commit)?
        .ok_or(CommandError::Format)?
        .completion;
    let fence = &completion.fence;
    if &fence.invocation != id
        || &fence.deployment != deployment
        || fence.epoch != epoch
        || fence.attempt != attempt
        || fence.worker_incarnation != worker
    {
        return Err(CommandError::Format);
    }
    Ok((completion, bytes))
}

#[cfg(test)]
mod tests;
