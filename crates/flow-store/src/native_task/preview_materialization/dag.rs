//! Dedicated graph binding; execution still uses ordinary native commands.

use super::*;
use serde::Deserialize;
use std::collections::BTreeSet;

const MAX_FOLLOWERS: usize = 3;
const MAX_GATED_FOLLOWERS: usize = 2;

impl PreviewMaterialization {
    /// Bind an ordinary scalar task to this producer and task name. Only
    /// identities/digests travel in the invocation; there are no data inputs.
    pub fn follower(&self, task: &str) -> Invocation {
        self.ordinary(task, false)
    }

    /// Bind the sole artifact-capable prerequisite to this producer and task
    /// name. Its return contract also permits inline scalars.
    pub fn artifact_prerequisite(&self, task: &str) -> Invocation {
        self.ordinary(task, true)
    }

    fn ordinary(&self, task: &str, artifact: bool) -> Invocation {
        let revision = &self.invocation.id.revision;
        let role = if artifact {
            "rustflow/local-materialization/v1/artifact-prerequisite"
        } else {
            "rustflow/local-materialization/v1/follower"
        };
        Invocation {
            id: InvocationId {
                run: RUN.into(),
                revision: revision.clone(),
                task: task.into(),
            },
            definition: blob_digest(
                json!([
                    role,
                    revision,
                    self.invocation.id.task,
                    self.contract.digest(),
                    task,
                ])
                .to_string()
                .as_bytes(),
            ),
            inputs: blob_digest(format!("{role}/no-inputs").as_bytes()),
            output_contract: if artifact {
                local_preview::artifact_output_contract()
            } else {
                local_preview::output_contract()
            },
            loss_policy: LossPolicy::Hold,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
/// Canonical bounded materialization graph shared by the local backends.
pub struct Plan {
    assets: Vec<String>,
    // Canonical order is topological, breaking ties by name.
    followers: Vec<(String, Vec<String>)>,
}

impl Plan {
    /// Validate the followers and pin them to the single root.
    pub fn new(root: &PreviewMaterialization, followers: &[(String, Vec<String>)]) -> Result<Self> {
        require(
            !root.is_completed_empty()
                && root.mixed_empty_asset().is_none()
                && root.selection().is_none()
                && (1..=MAX_FOLLOWERS).contains(&followers.len()),
        )?;
        Ok(Self {
            assets: root.assets().to_vec(),
            followers: order_followers(root, None, followers)?,
        })
    }

    /// Serialize the exact graph in canonical order.
    pub fn canonical(&self) -> Result<String> {
        serde_json::to_string(self).map_err(|_| CommandError::Format)
    }

    /// Validated follower task names and control predecessors.
    pub fn followers(&self) -> &[(String, Vec<String>)] {
        &self.followers
    }
}

fn order_followers(
    producer: &PreviewMaterialization,
    prerequisite: Option<&str>,
    followers: &[(String, Vec<String>)],
) -> Result<Vec<(String, Vec<String>)>> {
    let producer_key = producer.invocation.id.task.as_str();
    let mut pending = BTreeMap::new();
    for (task, after) in followers {
        require(
            valid_key(task)
                && task != producer_key
                && Some(task.as_str()) != prerequisite
                && (1..=MAX_FOLLOWERS).contains(&after.len())
                // A dependency on the prerequisite alone does not make this a
                // producer descendant. Every other visited node does.
                && after.iter().any(|task| Some(task.as_str()) != prerequisite),
        )?;
        let after =
            canonical_predecessors(&producer.follower(task).id, after).ok_or(Rejection::Invalid)?;
        require(pending.insert(task.clone(), after).is_none())?;
    }
    let mut ordered = Vec::with_capacity(pending.len());
    let mut visited = BTreeSet::from([producer_key.to_owned()]);
    visited.extend(prerequisite.map(str::to_owned));
    while !pending.is_empty() {
        let next = pending
            .iter()
            .find(|(_, after)| after.iter().all(|key| visited.contains(key)))
            .map(|(task, _)| task.clone())
            .ok_or(Rejection::Invalid)?;
        let after = pending.remove(&next).ok_or(CommandError::Format)?;
        visited.insert(next.clone());
        ordered.push((next, after));
    }
    Ok(ordered)
}

/// Retained extension for a producer with one ordinary prerequisite.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GatedPlan {
    assets: Vec<String>,
    prerequisite: String,
    followers: Vec<(String, Vec<String>)>,
}

impl GatedPlan {
    fn new(
        producer: &PreviewMaterialization,
        prerequisite: &str,
        followers: &[(String, Vec<String>)],
    ) -> Result<Self> {
        require(
            !producer.is_completed_empty()
                && producer.mixed_empty_asset().is_none()
                && producer.selection().is_none()
                && valid_key(prerequisite)
                && prerequisite != producer.invocation.id.task
                && followers.len() <= MAX_GATED_FOLLOWERS,
        )?;
        Ok(Self {
            assets: producer.assets().to_vec(),
            prerequisite: prerequisite.into(),
            followers: order_followers(producer, Some(prerequisite), followers)?,
        })
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
/// Exact retained materialization graph, with or without a prerequisite.
pub enum RetainedPlan {
    /// The producer is the root.
    Root(Plan),
    /// One ordinary task gates the producer.
    Gated(GatedPlan),
}

impl RetainedPlan {
    /// Validate a bounded graph with one ordinary prerequisite.
    pub fn gated(
        producer: &PreviewMaterialization,
        prerequisite: &str,
        followers: &[(String, Vec<String>)],
    ) -> Result<Self> {
        GatedPlan::new(producer, prerequisite, followers).map(Self::Gated)
    }

    /// Required-success predecessors of the producer.
    pub fn producer_after(&self) -> &[String] {
        match self {
            Self::Root(_) => &[],
            Self::Gated(plan) => std::slice::from_ref(&plan.prerequisite),
        }
    }

    fn assets(&self) -> &[String] {
        match self {
            Self::Root(plan) => &plan.assets,
            Self::Gated(plan) => &plan.assets,
        }
    }

    /// Ordinary descendants and their required-success predecessors.
    pub fn followers(&self) -> &[(String, Vec<String>)] {
        match self {
            Self::Root(plan) => plan.followers(),
            Self::Gated(plan) => &plan.followers,
        }
    }

    /// Serialize the exact graph in its canonical representation.
    pub fn canonical(&self) -> Result<String> {
        match self {
            Self::Root(plan) => plan.canonical(),
            Self::Gated(plan) => serde_json::to_string(plan).map_err(|_| CommandError::Format),
        }
    }

    /// Revalidate retained bytes against the exact producer and canonical form.
    pub fn parse(producer: &PreviewMaterialization, raw: &str) -> Result<Self> {
        let retained: Self = serde_json::from_str(raw).map_err(|_| CommandError::Format)?;
        retained.validate(producer, raw)
    }

    fn validate(self, producer: &PreviewMaterialization, raw: &str) -> Result<Self> {
        let expected = match self {
            Self::Root(plan) => Plan::new(producer, plan.followers()).map(Self::Root),
            Self::Gated(plan) => Self::gated(producer, &plan.prerequisite, &plan.followers),
        }
        .map_err(|_| CommandError::Format)?;
        if raw != expected.canonical()? {
            return Err(CommandError::Format);
        }
        Ok(expected)
    }
}

/// The distinct wrapper is not part of the shared/PostgreSQL retained format.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArtifactInputPlan {
    artifact_input: GatedPlan,
}

#[derive(Deserialize)]
#[serde(untagged)]
/// Retained graph for either local store, including an artifact-capable prerequisite.
pub enum MaterializationGraphPlan {
    Shared(RetainedPlan),
    ArtifactInput(ArtifactInputPlan),
}

impl MaterializationGraphPlan {
    /// Bind one artifact-capable prerequisite to a bounded required-output producer.
    pub fn artifact_input(
        producer: &PreviewMaterialization,
        prerequisite: &str,
        followers: &[(String, Vec<String>)],
    ) -> Result<Self> {
        Ok(Self::ArtifactInput(ArtifactInputPlan {
            artifact_input: GatedPlan::new(producer, prerequisite, followers)?,
        }))
    }

    /// Required-success predecessor of the producer, if any.
    pub fn producer_after(&self) -> &[String] {
        match self {
            Self::Shared(plan) => plan.producer_after(),
            Self::ArtifactInput(plan) => std::slice::from_ref(&plan.artifact_input.prerequisite),
        }
    }

    fn assets(&self) -> &[String] {
        match self {
            Self::Shared(plan) => plan.assets(),
            Self::ArtifactInput(plan) => &plan.artifact_input.assets,
        }
    }

    /// Ordinary descendants and their required-success predecessors.
    pub fn followers(&self) -> &[(String, Vec<String>)] {
        match self {
            Self::Shared(plan) => plan.followers(),
            Self::ArtifactInput(plan) => &plan.artifact_input.followers,
        }
    }

    /// Serialize the exact retained graph.
    pub fn canonical(&self) -> Result<String> {
        match self {
            Self::Shared(plan) => plan.canonical(),
            Self::ArtifactInput(plan) => {
                serde_json::to_string(plan).map_err(|_| CommandError::Format)
            }
        }
    }

    /// Parse retained bytes and revalidate the exact graph against the producer.
    pub fn parse(producer: &PreviewMaterialization, raw: &str) -> Result<Self> {
        let retained: Self = serde_json::from_str(raw).map_err(|_| CommandError::Format)?;
        retained.validate(producer, raw)
    }

    /// Whether the prerequisite is pinned to the verified local return route.
    pub fn has_artifact_input(&self) -> bool {
        matches!(self, Self::ArtifactInput(_))
    }

    fn validate(self, producer: &PreviewMaterialization, raw: &str) -> Result<Self> {
        match self {
            Self::Shared(plan) => plan.validate(producer, raw).map(Self::Shared),
            Self::ArtifactInput(plan) => {
                let plan = plan.artifact_input;
                let expected = Self::artifact_input(producer, &plan.prerequisite, &plan.followers)
                    .map_err(|_| CommandError::Format)?;
                if raw != expected.canonical()? {
                    return Err(CommandError::Format);
                }
                Ok(expected)
            }
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
/// Canonical retained graph with two scalar prerequisites.
pub struct TwoScalarPlan {
    assets: Vec<String>,
    two_scalar_inputs: [String; 2],
    followers: Vec<(String, Vec<String>)>,
}

/// Complete retained graph for installed materialization on either local store.
#[derive(Deserialize)]
#[serde(untagged)]
pub enum InstalledMaterializationGraphPlan {
    Shared(MaterializationGraphPlan),
    TwoScalar(TwoScalarPlan),
    Dependent(DependentScalarBinding),
}

impl InstalledMaterializationGraphPlan {
    /// Bind two distinct scalar roots and an optional control-only follower.
    pub fn two_scalar(
        producer: &PreviewMaterialization,
        prerequisites: &[String],
        followers: &[(String, Vec<String>)],
    ) -> Result<Self> {
        require(
            !producer.is_completed_empty()
                && producer.mixed_empty_asset().is_none()
                && producer.selection().is_none()
                && prerequisites.len() == 2
                && followers.len() <= 1,
        )?;
        let id = &producer.invocation.id;
        let roots = canonical_predecessors(id, prerequisites).ok_or(Rejection::Invalid)?;
        let followers = if let Some((task, after)) = followers.first() {
            require(
                valid_key(task)
                    && task != &id.task
                    && !roots.contains(task)
                    && after.len() <= 3
                    && after.contains(&id.task)
                    && after
                        .iter()
                        .all(|key| key == &id.task || roots.contains(key)),
            )?;
            let after = canonical_predecessors(&producer.follower(task).id, after)
                .ok_or(Rejection::Invalid)?;
            vec![(task.clone(), after)]
        } else {
            Vec::new()
        };
        Ok(Self::TwoScalar(TwoScalarPlan {
            assets: producer.assets().to_vec(),
            two_scalar_inputs: roots.try_into().map_err(|_| CommandError::Format)?,
            followers,
        }))
    }

    fn assets(&self) -> &[String] {
        match self {
            Self::Shared(plan) => plan.assets(),
            Self::TwoScalar(plan) => &plan.assets,
            Self::Dependent(binding) => &binding.dependent_scalar.assets,
        }
    }

    /// Canonically ordered prerequisite task names.
    pub fn producer_after(&self) -> &[String] {
        match self {
            Self::Shared(plan) => plan.producer_after(),
            Self::TwoScalar(plan) => &plan.two_scalar_inputs,
            Self::Dependent(binding) => std::slice::from_ref(&binding.dependent_scalar.second),
        }
    }

    /// Ordinary descendants with their required-success predecessors.
    pub fn followers(&self) -> &[(String, Vec<String>)] {
        match self {
            Self::Shared(plan) => plan.followers(),
            Self::TwoScalar(plan) => &plan.followers,
            Self::Dependent(_) => &[],
        }
    }

    /// Serialize the pinned plan without changing its retained representation.
    pub fn canonical(&self) -> Result<String> {
        match self {
            Self::Shared(plan) => plan.canonical(),
            Self::TwoScalar(plan) => serde_json::to_string(plan).map_err(|_| CommandError::Format),
            Self::Dependent(binding) => {
                serde_json::to_string(binding).map_err(|_| CommandError::Format)
            }
        }
    }

    /// Parse and verify the exact retained graph against its producer.
    pub fn parse(producer: &PreviewMaterialization, raw: &str) -> Result<Self> {
        let retained: Self = serde_json::from_str(raw).map_err(|_| CommandError::Format)?;
        retained.validate(producer, raw)
    }

    /// Whether the prerequisite can return a bounded local artifact.
    pub fn has_artifact_input(&self) -> bool {
        matches!(self, Self::Shared(plan) if plan.has_artifact_input())
    }

    /// Number of topologically ordered scalar prerequisites whose exact
    /// receipts must be checked before this invocation can claim.
    pub fn scalar_gate(&self, producer: &InvocationId, id: &InvocationId) -> usize {
        match self {
            Self::TwoScalar(_) | Self::Dependent(_) if producer == id => 2,
            Self::Dependent(binding) if binding.dependent_scalar.second == id.task => 1,
            _ => 0,
        }
    }

    /// The named scalar chain, when this plan binds one.
    pub fn dependent_chain(&self) -> Option<&DependentScalarPlan> {
        match self {
            Self::Dependent(binding) => Some(&binding.dependent_scalar),
            _ => None,
        }
    }

    /// Revalidate a chain against the exact producer before admission.
    pub fn dependent(producer: &PreviewMaterialization, plan: DependentScalarPlan) -> Result<Self> {
        let retained = Self::Dependent(DependentScalarBinding {
            dependent_scalar: plan,
        });
        let raw = retained.canonical()?;
        retained.validate(producer, &raw)
    }

    /// Reconstruct the producer with its exact named input digest.
    pub fn producer_invocation(&self, producer: &PreviewMaterialization) -> Result<Invocation> {
        match self.dependent_chain() {
            Some(plan) => plan.invocation(producer, &producer.invocation.id.task),
            None => Ok(producer.invocation.clone()),
        }
    }

    fn validate(self, producer: &PreviewMaterialization, raw: &str) -> Result<Self> {
        match self {
            Self::Shared(plan) => plan.validate(producer, raw).map(Self::Shared),
            Self::TwoScalar(plan) => {
                let expected = Self::two_scalar(producer, &plan.two_scalar_inputs, &plan.followers)
                    .map_err(|_| CommandError::Format)?;
                if raw != expected.canonical()? {
                    return Err(CommandError::Format);
                }
                Ok(expected)
            }
            Self::Dependent(binding) => {
                let plan = &binding.dependent_scalar;
                let expected = Self::Dependent(DependentScalarBinding {
                    dependent_scalar: DependentScalarPlan::new(
                        producer,
                        &plan.first,
                        &plan.second,
                        &plan.second_inputs,
                        &plan.producer_inputs,
                    )
                    .map_err(|_| CommandError::Format)?,
                });
                require(raw == expected.canonical()?)?;
                Ok(expected)
            }
        }
    }

    /// Reconstruct prerequisite invocations and their own required-success edges.
    pub fn prerequisite_bindings<'a>(
        &'a self,
        producer: &PreviewMaterialization,
    ) -> Result<Vec<(Invocation, &'a [String])>> {
        if let Some(plan) = self.dependent_chain() {
            return Ok(vec![
                (plan.invocation(producer, &plan.first)?, &[]),
                (
                    plan.invocation(producer, &plan.second)?,
                    std::slice::from_ref(&plan.first),
                ),
            ]);
        }
        Ok(self
            .producer_after()
            .iter()
            .map(|task| {
                let invocation = if self.has_artifact_input() {
                    producer.artifact_prerequisite(task)
                } else {
                    producer.follower(task)
                };
                (invocation, &[][..])
            })
            .collect())
    }
}

/// The single-output scalar chain. Names and bindings are
/// checked against each other before being pinned to native invocations.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DependentScalarPlan {
    assets: Vec<String>,
    first: String,
    second: String,
    second_inputs: BTreeMap<String, String>,
    producer_inputs: BTreeMap<String, String>,
}

impl DependentScalarPlan {
    pub fn new(
        producer: &PreviewMaterialization,
        first: &str,
        second: &str,
        second_inputs: &BTreeMap<String, String>,
        producer_inputs: &BTreeMap<String, String>,
    ) -> Result<Self> {
        let task = producer.invocation.id.task.as_str();
        let binds = |inputs: &BTreeMap<String, String>, upstream: &str| {
            matches!(inputs.iter().next(), Some((name, producer)) if
                inputs.len() == 1 && valid_key(name) && producer == upstream)
        };
        require(
            !producer.is_completed_empty()
                && producer.mixed_empty_asset().is_none()
                && producer.selection().is_none()
                && producer.assets().len() == 1
                && valid_key(first)
                && valid_key(second)
                && first != second
                && first != task
                && second != task
                && binds(second_inputs, first)
                && binds(producer_inputs, second),
        )?;
        Ok(Self {
            assets: producer.assets().to_vec(),
            first: first.into(),
            second: second.into(),
            second_inputs: second_inputs.clone(),
            producer_inputs: producer_inputs.clone(),
        })
    }

    /// Reconstruct the exact invocation for one admitted chain member.
    pub fn invocation(&self, producer: &PreviewMaterialization, task: &str) -> Result<Invocation> {
        let empty = BTreeMap::new();
        let (mut invocation, inputs) = if task == self.first {
            (producer.follower(task), &empty)
        } else if task == self.second {
            (producer.follower(task), &self.second_inputs)
        } else {
            require(task == producer.invocation.id.task)?;
            (producer.invocation.clone(), &self.producer_inputs)
        };
        invocation.inputs = local_preview::input_bindings_digest(inputs)?;
        Ok(invocation)
    }

    /// Project the named edges from exact receipts verified in one native snapshot.
    pub fn supplied_inputs(
        &self,
        first: &Completion,
        second: &Completion,
        producer: &Completion,
    ) -> Result<Vec<PreviewSuppliedInput>> {
        [
            (second, first, &self.second_inputs),
            (producer, second, &self.producer_inputs),
        ]
        .into_iter()
        .map(|(consumer, upstream, names)| {
            let (name, task) = names.iter().next().ok_or(CommandError::Format)?;
            let id = &consumer.fence.invocation;
            let upstream_id = &upstream.fence.invocation;
            require(
                upstream_id.task == *task
                    && upstream_id.run == id.run
                    && upstream_id.revision == id.revision
                    && upstream.fence.deployment == consumer.fence.deployment
                    && upstream.status == OutcomeStatus::Succeeded
                    && consumer.status == OutcomeStatus::Succeeded,
            )?;
            Ok(PreviewSuppliedInput {
                consumer: id.task.clone(),
                consumer_attempt: consumer.fence.attempt.clone(),
                consumer_commit: consumer.commit.clone(),
                input: name.clone(),
                upstream: task.clone(),
                upstream_attempt: upstream.fence.attempt.clone(),
                upstream_commit: upstream.commit.clone(),
                upstream_outcome: upstream.outcome.clone(),
            })
        })
        .collect()
    }
}

/// Canonical retained wire wrapper for the dependent scalar chain.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DependentScalarBinding {
    dependent_scalar: DependentScalarPlan,
}

impl InstalledMaterializationGraphPlan {
    pub(super) fn submit(
        &self,
        tx: &Connection,
        deployment: &Deployment,
        producer: &PreviewMaterialization,
    ) -> Result<()> {
        for (task, after) in self.followers() {
            submit_ordinary(tx, deployment, &producer.follower(task), after)?;
        }
        let id = &producer.invocation.id;
        tx.execute(
            "INSERT INTO preview_materialization_dag VALUES (1,?1,?2,?3,?4)",
            params![id.run, id.revision, id.task, self.canonical()?],
        )?;
        Ok(())
    }

    pub(super) fn submit_prerequisites(
        &self,
        tx: &Connection,
        deployment: &Deployment,
        producer: &PreviewMaterialization,
    ) -> Result<()> {
        for (invocation, after) in self.prerequisite_bindings(producer)? {
            submit_ordinary(tx, deployment, &invocation, after)?;
        }
        Ok(())
    }
}

fn submit_ordinary(
    tx: &Connection,
    deployment: &Deployment,
    invocation: &Invocation,
    after: &[String],
) -> Result<()> {
    SqliteTaskStore::prepare_bound_submission(
        invocation,
        None,
        after,
        None,
        None,
        Some(placement::CompletionPin::PreviewMaterializationFollower),
    )?(tx, deployment)
}

pub(super) fn installed(tx: &Connection) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM preview_materialization_dag)",
        [],
        |r| r.get(0),
    )?)
}

pub(super) struct Graph {
    pub(super) producer: PreviewMaterialization,
    pub(super) producer_row: StoredInvocation,
    ordinary: Vec<(StoredInvocation, Role)>,
    plan: InstalledMaterializationGraphPlan,
}

impl Graph {
    /// Validate the canonical retained graph and every immutable native pin.
    pub(super) fn read(tx: &Connection) -> Result<Option<Self>> {
        let Some((id, raw)) = tx.query_row(
            "SELECT run,revision,task,plan FROM preview_materialization_dag WHERE singleton = 1",
            [], |r| Ok((read_id(r)?, r.get::<_, String>(3)?)),
        ).optional()? else { return Ok(None) };
        let retained: InstalledMaterializationGraphPlan =
            serde_json::from_str(&raw).map_err(|_| CommandError::Format)?;
        if retained.dependent_chain().is_some() && !ordinary_deferral::enabled(tx)? {
            return Err(CommandError::Format);
        }
        let mut producer =
            PreviewMaterialization::new_batch(&id.task, &id.revision, retained.assets())
                .map_err(|_| CommandError::Format)?;
        let expected = retained.validate(&producer, &raw)?;
        let after = expected.producer_after();
        let prerequisites = expected.prerequisite_bindings(&producer)?;
        if id != producer.invocation.id
            || !tx.query_row(
                "SELECT count(*) = ?1 FROM (SELECT 1 FROM invocation LIMIT 5)",
                [1 + prerequisites.len() as i64 + expected.followers().len() as i64],
                |r| r.get::<_, bool>(0),
            )?
        {
            return Err(CommandError::Format);
        }
        let writes = producer
            .contract
            .writes(NAMESPACE)
            .map_err(|_| CommandError::Format)?;
        let assets = producer.retained_assets()?;
        producer.invocation = expected.producer_invocation(&producer)?;
        let producer_row = check_binding(
            tx,
            &producer.invocation,
            after,
            Some(&writes),
            Some(&producer.contract.canonical_json()),
            assets.as_deref(),
        )?;
        let ordinary = prerequisites
            .into_iter()
            .map(|(invocation, after)| {
                let role = if expected.has_artifact_input() {
                    Role::ArtifactPrerequisite
                } else {
                    Role::Scalar
                };
                (invocation, after, role)
            })
            .chain(
                expected
                    .followers()
                    .iter()
                    .map(|(task, after)| (producer.follower(task), after.as_slice(), Role::Scalar)),
            )
            .map(|(invocation, after, role)| {
                check_binding(tx, &invocation, after, None, None, None).map(|stored| (stored, role))
            })
            .collect::<Result<_>>()?;
        Ok(Some(Self {
            producer,
            producer_row,
            ordinary,
            plan: expected,
        }))
    }

    /// Validate ordinary attempts/receipts so inspection can account for every
    /// row, while projecting only the producer's own state and evidence.
    pub(super) fn ordinary_counts(
        &self,
        tx: &Connection,
        deployment: &Deployment,
    ) -> Result<(i64, i64)> {
        let (mut attempts, mut accepted) = (0, 0);
        for (stored, role) in &self.ordinary {
            let (has_attempt, outcome) = ordinary_state(tx, deployment, stored, *role)?;
            attempts += i64::from(has_attempt);
            accepted += i64::from(outcome.is_some());
        }
        Ok((attempts, accepted))
    }

    fn role(&self, id: &InvocationId) -> Result<Role> {
        if self.producer.invocation.id == *id {
            return Ok(Role::Producer);
        }
        self.ordinary
            .iter()
            .find(|(stored, _)| stored.invocation.id == *id)
            .map(|(_, role)| *role)
            .ok_or(CommandError::Format)
    }

    /// This is called only after the complete closed graph and its accepted
    /// output bundle were verified in this same read transaction.
    pub(super) fn supplied_inputs(
        &self,
        tx: &Connection,
        materialization_commit: &str,
    ) -> Result<Option<Vec<PreviewSuppliedInput>>> {
        let Some(chain) = self.dependent_chain() else {
            return Ok(None);
        };
        let producer = lookup(tx, NAMESPACE, materialization_commit)?
            .ok_or(CommandError::Format)?
            .completion;
        let upstream = |row: &StoredInvocation, consumer: &Completion| {
            let id = &row.invocation.id;
            let evidence =
                predecessors::successful(tx, id, &row.predecessors)?.ok_or(CommandError::Format)?;
            let [evidence] = evidence.as_slice() else {
                return Err(CommandError::Format);
            };
            let upstream = lookup(tx, NAMESPACE, &evidence.commit)?
                .ok_or(CommandError::Format)?
                .completion;
            require(
                &consumer.fence.invocation == id
                    && upstream.fence.invocation.task == evidence.task
                    && upstream.outcome == evidence.outcome,
            )?;
            Ok::<_, CommandError>(upstream)
        };
        let second = upstream(&self.producer_row, &producer)?;
        let first = upstream(&self.ordinary[1].0, &second)?;
        Ok(Some(chain.supplied_inputs(&first, &second, &producer)?))
    }

    pub(super) fn dependent_chain(&self) -> Option<&DependentScalarPlan> {
        self.plan.dependent_chain()
    }
}

fn ordinary_state(
    tx: &Connection,
    deployment: &Deployment,
    stored: &StoredInvocation,
    role: Role,
) -> Result<(bool, Option<OutcomeStatus>)> {
    let id = &stored.invocation.id;
    let attempt: Option<(String, String, String)> = tx
        .query_row(
            "SELECT a.state,a.id,a.worker FROM attempt a JOIN worker w ON w.incarnation = a.worker
                 WHERE (a.run,a.revision,a.task,a.epoch) = (?1,?2,?3,1)
                 AND a.deadline > 0 AND a.deployment = ?4 AND w.deployment = a.deployment
                 AND a.placement_revision IS NULL AND a.dispatch_gate IS NULL",
            params![id.run, id.revision, id.task, deployment.incarnation],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    if attempt
        .as_ref()
        .is_some_and(|(_, key, worker)| !valid_key(key) || !valid_key(worker))
        || (stored.epoch == 1 && predecessors::successful(tx, id, &stored.predecessors)?.is_none())
    {
        return Err(CommandError::Format);
    }
    match (stored.epoch, stored.state.as_str(), attempt.as_ref()) {
        (0, "ready" | "cancelled", None) => Ok((false, None)),
        (1, "claimed", Some((state, _, _))) if state == "dispatch" => Ok((true, None)),
        (1, "held" | "cancel_held", Some((state, _, _))) if state == "held" => Ok((true, None)),
        (1, "accepted", Some((state, key, worker))) if state == "accepted" => {
            let (completion, bytes) = super::accepted(tx, deployment, id, key, worker)?;
            match (completion.status, bytes) {
                (OutcomeStatus::Failed, None) => (),
                (OutcomeStatus::Succeeded, Some(bytes))
                    if role.accepts(
                        &bundle::decode_retained_bundle(
                            &bytes,
                            true,
                            &completion.outcome,
                            NAMESPACE,
                        )?,
                        true,
                    ) => {}
                _ => return Err(CommandError::Format),
            }
            Ok((true, Some(completion.status)))
        }
        _ => Err(CommandError::Format),
    }
}

fn check_binding(
    tx: &Connection,
    expected: &Invocation,
    after: &[String],
    writes: Option<&flow_model::protected_admission::WriteSet>,
    outputs: Option<&str>,
    assets: Option<&str>,
) -> Result<StoredInvocation> {
    check_placed_binding(tx, expected, after, writes, outputs, assets, false)
}

/// A standalone all-required producer may also carry a placement binding.
fn check_placed_binding(
    tx: &Connection,
    expected: &Invocation,
    after: &[String],
    writes: Option<&flow_model::protected_admission::WriteSet>,
    outputs: Option<&str>,
    assets: Option<&str>,
    placeable: bool,
) -> Result<StoredInvocation> {
    let id = &expected.id;
    let stored = read_invocation(tx, id)?.ok_or(CommandError::Format)?;
    let canonical_after = serde_json::to_string(after).map_err(|_| CommandError::Format)?;
    if &stored.invocation != expected
        || (stored.placement.is_some() && !placeable)
        || (stored.retry.is_some() && !placeable)
         || stored.predecessors != canonical_after
        || !write_scope::matches_declaration(tx, id, writes)?
        || !tx.query_row(
            "SELECT scope_count = ?4 AND required_outputs IS ?5 AND preview_materialization_assets IS ?6
             AND capture_contract IS NULL AND consumption_contract IS NULL AND protected_binding IS NULL
             AND protected_consumption IS NULL AND gated_dispatch = 0 AND gated_recipe IS NULL
             AND once_only = 0 AND combined_plan IS NULL
             FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
            params![id.run, id.revision, id.task, writes.map_or(0, |w| w.scopes().len() as i64), outputs, assets],
            |r| r.get::<_, bool>(0),
        )?
    {
        return Err(CommandError::Format);
    }
    Ok(stored)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::native_task) enum Role {
    Producer,
    CompletedEmptyProducer,
    MixedProducer,
    Scalar,
    ArtifactPrerequisite,
}

impl Role {
    /// Metadata-only shape check; artifact admission must also verify bytes.
    pub(in crate::native_task) fn accepts(
        self,
        bundle: &ResultBundle,
        allow_artifact: bool,
    ) -> bool {
        match self {
            Self::Producer => preview_outputs(bundle).is_some(),
            Self::CompletedEmptyProducer => {
                bundle.workspace() == NAMESPACE && bundle.empty_outputs().is_some()
            }
            Self::MixedProducer => allow_artifact && valid_mixed_bundle(bundle),
            Self::Scalar => bundle.is_inline_ordinary(),
            Self::ArtifactPrerequisite => {
                bundle.is_inline_ordinary()
                    || (allow_artifact && local_preview::preview_artifact(bundle).is_some())
            }
        }
    }
}

/// Determine the reserved-run role and assert all bound graph contracts.
/// The one-producer route has no DAG plan and cannot contain any other task.
pub(in crate::native_task) fn role(tx: &Connection, id: &InvocationId) -> Result<Role> {
    if let Some(graph) = Graph::read(tx)? {
        return graph.role(id);
    }
    single_producer_role(tx, id)
}

fn single_producer_role(tx: &Connection, id: &InvocationId) -> Result<Role> {
    // Missing DAG metadata must not downgrade a gated graph to a bare producer.
    let contract = coverage::read_contract(tx, id)?.ok_or(CommandError::Format)?;
    if !tx.query_row(
        "SELECT count(*) = 1 AND min(predecessors) = '[]'
             FROM (SELECT predecessors FROM invocation LIMIT 2)",
        [],
        |r| r.get::<_, bool>(0),
    )? {
        return Err(CommandError::Format);
    }
    let retained = read_retained_assets(tx, id)?;
    if let Some(raw) = &retained {
        let plan = PreviewMaterialization::parse_retained_assets(id, raw)?;
        let writes = plan.writes()?;
        let stored = check_placed_binding(
            tx,
            &plan.invocation,
            &[],
            Some(&writes),
            Some(&plan.canonical_contract()),
            Some(raw),
            true,
        )?;
        // Checks that only an all-required batch under its sole policy is placed.
        super::placed_revision(tx, &plan, &stored)?;
        // Only the standalone all-required batch may pin a staging retry.
        if stored
            .retry
            .is_some_and(|policy| !super::retry::supports(&plan, policy))
        {
            return Err(CommandError::Format);
        }
        if plan.is_completed_empty() {
            return Ok(Role::CompletedEmptyProducer);
        }
        if plan.mixed_empty_asset().is_some() {
            return Ok(Role::MixedProducer);
        }
    } else {
        // Only the original all-required single-output route omits key metadata.
        // Do not downgrade a missing subset object, completed-empty key or
        // all-required batch.
        let digest = MaterializedOutputContract::parse(&contract)
            .map_err(|_| CommandError::Format)?
            .digest();
        if !tx.query_row(
            "SELECT scope_count = 1 AND inputs = ?4 AND output_contract = ?5
             AND retry_delay_ms IS NULL FROM invocation
             WHERE (run, revision, task) = (?1, ?2, ?3)",
            params![id.run, id.revision, id.task, no_inputs(), digest],
            |r| r.get::<_, bool>(0),
        )? {
            return Err(CommandError::Format);
        }
    }
    Ok(Role::Producer)
}

/// Require exact scalar acceptance before a two-input producer can claim.
/// The same writer transaction subsequently captures predecessor evidence and
/// reserves the producer's scopes; no observation here grants dispatch itself.
pub(in crate::native_task) fn check_claim(
    tx: &Connection,
    deployment: &Deployment,
    id: &InvocationId,
) -> Result<bool> {
    let Some(graph) = Graph::read(tx)? else {
        single_producer_role(tx, id)?;
        return Ok(true);
    };
    graph.role(id)?;
    let gates = graph.plan.scalar_gate(&graph.producer.invocation.id, id);
    // Graph::read binds prerequisites first, then the optional descendant.
    let mut ready = true;
    for (stored, role) in &graph.ordinary[..gates] {
        let (_, outcome) = ordinary_state(tx, deployment, stored, *role)?;
        ready &= outcome == Some(OutcomeStatus::Succeeded);
    }
    Ok(ready)
}
