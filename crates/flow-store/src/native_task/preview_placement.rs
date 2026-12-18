//! Install and replace placement for one ordinary preview graph.

use super::{
    local_named_input::NamedSubmission,
    local_preview::{NAMESPACE, OrdinaryInputBindings, TaskSnapshot, output_contract},
    ordinary_inputs::StockNamed,
    preview_rerun_target::read_link,
    preview_retry::{validate_checkpoint_request, validate_request, verify_pins},
    *,
};
use flow_model::{
    ordinary_object::ObjectPlan,
    preview_submission::{
        PreviewSubmission, validate_checkpoint_preview_plan, validate_named_preview_plan,
        validate_preview_plan,
    },
};
use std::collections::BTreeMap;

pub(super) fn stock_schema(schema: String) -> Result<String> {
    const UNPLACED: &str = "AND placement IS NULL AND predecessors = '[]' AND scope_count = 0";
    if schema.matches(UNPLACED).count() != 1 {
        return Err(CommandError::Format);
    }
    Ok(schema.replacen(
        UNPLACED,
        "AND (placement IS NULL OR (run = 'local-preview-v1' AND origin_required = 0))
        AND predecessors = '[]' AND scope_count = 0",
        1,
    ))
}

enum PlacedGraph<'a> {
    Scalar(Option<&'a InvocationId>),
    Objects(
        &'a ObjectPins<'a>,
        Option<&'a [TaskSnapshot]>,
        Option<&'a InvocationId>,
    ),
    Named(NamedSubmission<'a>, StockNamed),
}

impl SqliteTaskStore {
    /// Bind a fresh scalar/control graph or replace the policy for the exact
    /// retained graph at `expected`. The caller supplies exact executable
    /// support, keyed by logical worker slot. This transaction assigns fresh
    /// incarnations and publishes the rewritten snapshot using native CAS.
    /// No replacement changes the authority of an already admitted attempt.
    /// Linked reruns and restore are outside this route.
    pub fn configure_local_preview(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        expected: Option<i64>,
        snapshot: &PolicySnapshot,
    ) -> Result<(i64, BTreeMap<String, String>)> {
        self.configure_preview(
            tasks,
            bindings,
            expected,
            snapshot,
            PlacedGraph::Scalar(None),
        )
    }

    /// Bind or replace the cohort for an exact authored scalar deferral root.
    #[doc(hidden)]
    pub fn configure_local_preview_deferral(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        expected: Option<i64>,
        snapshot: &PolicySnapshot,
        root: &InvocationId,
    ) -> Result<(i64, BTreeMap<String, String>)> {
        require(
            tasks
                .iter()
                .any(|task| &task.invocation.id == root && task.predecessors.is_empty()),
        )?;
        self.configure_preview(
            tasks,
            bindings,
            expected,
            snapshot,
            PlacedGraph::Scalar(Some(root)),
        )
    }

    /// Read the exact retained object graph and task cut for CAS byte preflight.
    /// The runner verifies that cut's required objects outside the transaction.
    pub fn verify_local_object_placement(
        &self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        expected: i64,
        objects: &ObjectPlan,
    ) -> Result<Vec<TaskSnapshot>> {
        self.verify_placed_objects(tasks, bindings, expected, objects, None)
    }

    #[doc(hidden)]
    pub fn verify_local_object_checkpoint_placement(
        &self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        expected: i64,
        objects: &ObjectPlan,
        consumer: &InvocationId,
    ) -> Result<Vec<TaskSnapshot>> {
        self.verify_placed_objects(tasks, bindings, expected, objects, Some(consumer))
    }

    fn verify_placed_objects(
        &self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        expected: i64,
        objects: &ObjectPlan,
        consumer: Option<&InvocationId>,
    ) -> Result<Vec<TaskSnapshot>> {
        let pins = object_pins(&self.deployment, tasks, objects, None, consumer)?;
        let placements = encode_bindings(tasks, bindings)?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let cut = verify_replacement(
            &tx,
            tasks,
            &placements,
            expected,
            Some(&pins),
            consumer.map(|id| (&self.deployment, id)),
            None,
        )?;
        tx.commit()?;
        Ok(cut)
    }

    /// Install a fresh placed ordinary object plan, or replace it only if the
    /// exact task cut checked by the caller's byte preflight is still current.
    pub fn configure_local_object_placement(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        expected: Option<(i64, &[TaskSnapshot])>,
        snapshot: &PolicySnapshot,
        objects: &ObjectPlan,
        inputs: Option<&OrdinaryInputBindings>,
    ) -> Result<(i64, BTreeMap<String, String>)> {
        let pins = object_pins(&self.deployment, tasks, objects, inputs, None)?;
        self.configure_preview(
            tasks,
            bindings,
            expected.map(|(revision, _)| revision),
            snapshot,
            PlacedGraph::Objects(&pins, expected.map(|(_, cut)| cut), None),
        )
    }

    #[doc(hidden)]
    pub fn configure_local_object_checkpoint_placement(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        expected: Option<(i64, &[TaskSnapshot])>,
        snapshot: &PolicySnapshot,
        inputs: (&ObjectPlan, &OrdinaryInputBindings, &InvocationId),
    ) -> Result<(i64, BTreeMap<String, String>)> {
        let (objects, bindings_by_task, consumer) = inputs;
        let args = bindings_by_task
            .get(&consumer.task)
            .ok_or(Rejection::Invalid)?;
        require(
            !args.contains_key("checkpoint")
                && args.values().any(|key| {
                    objects.outputs.get(key).is_some_and(|codec| {
                        codec.id == flow_model::ordinary_object::CodecId::Custom
                    })
                })
                && !objects.outputs.contains_key(&consumer.task)
                && tasks
                    .iter()
                    .any(|task| &task.invocation.id == consumer && task.retry.is_none()),
        )?;
        let pins = object_pins(
            &self.deployment,
            tasks,
            objects,
            Some(bindings_by_task),
            Some(consumer),
        )?;
        self.configure_preview(
            tasks,
            bindings,
            expected.map(|(revision, _)| revision),
            snapshot,
            PlacedGraph::Objects(&pins, expected.map(|(_, cut)| cut), Some(consumer)),
        )
    }

    /// Install or replace placement for the exact stock named JSON graph.
    #[doc(hidden)]
    pub fn configure_local_named_placement(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        expected: Option<i64>,
        snapshot: &PolicySnapshot,
        named: NamedSubmission<'_>,
    ) -> Result<(i64, BTreeMap<String, String>)> {
        let (producer, contract, consumers) = named;
        let plan = StockNamed::new(&producer.id, consumers)?;
        require(
            self.deployment.namespace == NAMESPACE
                && flow_model::result_bundle::NamedReturnContract::is_builtin_pair(
                    contract.slots(),
                )
                && plan.supports_placement(contract)
                && tasks.len() == consumers.len() + 1
                && tasks.iter().all(|task| {
                    task.retry.is_none()
                        && if task.invocation == producer {
                            task.predecessors.is_empty()
                                && super::named_return_evidence::matches_invocation(
                                    contract, producer,
                                )
                                && producer.loss_policy == LossPolicy::Hold
                        } else {
                            task.predecessors == [producer.id.task.as_str()]
                                && task.invocation.output_contract == output_contract()
                                && consumers.iter().any(|(consumer, input)| {
                                    task.invocation == *consumer && input.matches_edge(consumer)
                                })
                        }
                }),
        )?;
        self.configure_preview(
            tasks,
            bindings,
            expected,
            snapshot,
            PlacedGraph::Named(named, plan),
        )
    }

    fn configure_preview(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        expected: Option<i64>,
        snapshot: &PolicySnapshot,
        graph: PlacedGraph<'_>,
    ) -> Result<(i64, BTreeMap<String, String>)> {
        let (objects, root, named) = match graph {
            PlacedGraph::Scalar(root) => (None, root, None),
            PlacedGraph::Objects(pins, cut, root) => (Some((pins, cut)), root, None),
            PlacedGraph::Named(submission, plan) => (None, None, Some((submission, plan))),
        };
        if let Some(((producer, _, _), _)) = &named {
            validate_named_preview_plan(tasks, producer)?;
        } else if let Some(root) = root {
            validate_checkpoint_preview_plan(tasks, root)?;
        } else {
            validate_preview_plan(tasks)?;
        }
        require(
            expected.is_none_or(|revision| revision > 0)
                && snapshot.tasks.len() == tasks.len()
                && tasks
                    .iter()
                    .all(|task| snapshot.tasks.contains(&task.invocation.id.task))
                && snapshot
                    .workers
                    .iter()
                    .all(|(slot, facts)| slot == &facts.slot),
        )?;
        if objects.is_none() && named.is_none() {
            let contract = output_contract();
            for task in tasks {
                if root == Some(&task.invocation.id) {
                    validate_checkpoint_request(&self.deployment, task.invocation, task.retry)?;
                } else {
                    validate_request(&self.deployment, task.invocation, task.retry)?;
                }
                require(task.invocation.output_contract == contract)?;
            }
        }
        let placements = encode_bindings(tasks, bindings)?;
        let graph_revision = &tasks[0].invocation.id.revision;
        snapshot.verify_offline_definitions(graph_revision)?;

        self.write(|tx, deployment| {
            if let Some(expected) = expected {
                let current = verify_replacement(
                    tx,
                    tasks,
                    &placements,
                    expected,
                    objects.map(|(pins, _)| pins),
                    root.map(|root| (deployment, root)),
                    named.as_ref().map(|(_, plan)| plan),
                )?;
                if objects.is_some_and(|(_, cut)| cut != Some(current.as_slice())) {
                    return Err(Rejection::Conflict.into());
                }
            } else {
                super::local_preview::require_fresh(tx)?;
                if named.is_none() {
                    for (task, placement) in tasks.iter().zip(&placements) {
                        Self::prepare_bound_submission(
                            task.invocation,
                            Some(placement),
                            task.predecessors,
                            None,
                            None,
                            Some(placement::CompletionPin::FreshPreview(task.retry)),
                        )?(tx, deployment)?;
                    }
                }
                if let Some((pins, _)) = objects {
                    ordinary_object::insert(tx, graph_revision, &pins.digest, &pins.bytes)?;
                }
            }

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
            let revision = placement::activate_in_transaction(tx, deployment, expected, &policy)?;
            if expected.is_none() {
                tx.execute(
                    "INSERT INTO preview_placement VALUES (1, ?1, ?2, ?3)",
                    params![revision, graph_revision, tasks.len() as u32],
                )?;
                if let Some((submission, plan)) = named {
                    let by_task = tasks
                        .iter()
                        .zip(&placements)
                        .map(|(task, bytes)| (task.invocation.id.task.as_str(), bytes.as_slice()))
                        .collect();
                    Self::write_named_dependencies(tx, deployment, submission, Some(&by_task))?;
                    plan.pin(tx)?;
                    Self::read_local_preview(tx)?;
                }
                if let Some(root) = root {
                    if !super::ordinary_deferral::enabled(tx)? {
                        return Err(CommandError::Format);
                    }
                    // Bind the root first: its RetrySafe declaration permits
                    // only checkpoint re-entry and does not close input pins.
                    tx.execute(
                        "INSERT INTO placed_deferral_root VALUES (1, ?1, ?2, ?3)",
                        params![root.run, root.revision, root.task],
                    )?;
                }
                if let Some((pins, _)) = objects {
                    super::ordinary_inputs::pin(tx, graph_revision, pins.inputs)?;
                }
                if let Some(root) = root {
                    Self::read_preview(tx, Some((deployment, Some(root))), now(tx)?)?;
                }
            }
            Ok((revision, incarnations))
        })
    }

    /// Read the current installed placement revision without changing admission.
    /// An unconfigured preview reports `None`; a generic native placement
    /// policy is not an installed preview.
    pub fn local_preview_placement_revision(&self) -> Result<Option<i64>> {
        require(self.deployment.namespace == NAMESPACE)?;
        let tx = self.conn.unchecked_transaction()?;
        let revision = mode(&tx)?.map(|(_, revision)| revision);
        tx.commit()?;
        Ok(revision)
    }
}

struct ObjectPins<'a> {
    digest: String,
    bytes: Vec<u8>,
    inputs: Option<&'a OrdinaryInputBindings>,
}

fn object_pins<'a>(
    deployment: &Deployment,
    tasks: &[PreviewSubmission<'_>],
    objects: &ObjectPlan,
    inputs: Option<&'a OrdinaryInputBindings>,
    checkpoint_root: Option<&InvocationId>,
) -> Result<ObjectPins<'a>> {
    let (digest, bytes) =
        ordinary_object::validate_request(deployment, tasks, objects, checkpoint_root)?;
    Ok(ObjectPins {
        digest,
        bytes,
        inputs,
    })
}

fn encode_bindings(
    tasks: &[PreviewSubmission<'_>],
    bindings: &BTreeMap<String, TaskPlacement>,
) -> Result<Vec<Vec<u8>>> {
    require(bindings.len() == tasks.len())?;
    tasks
        .iter()
        .map(|task| {
            let name = &task.invocation.id.task;
            let binding = bindings.get(name).ok_or(Rejection::Invalid)?;
            require(binding.task == *name)?;
            Ok(binding.encode_for_submit()?)
        })
        .collect()
}

fn verify_replacement(
    tx: &Connection,
    tasks: &[PreviewSubmission<'_>],
    placements: &[Vec<u8>],
    expected: i64,
    objects: Option<&ObjectPins<'_>>,
    deferral: Option<(&Deployment, &InvocationId)>,
    named: Option<&StockNamed>,
) -> Result<Vec<TaskSnapshot>> {
    let (installed, head) = mode(tx)?.ok_or(Rejection::Conflict)?;
    let revision = &tasks[0].invocation.id.revision;
    let retained = ordinary_object::read(tx)?;
    let object_match = match (retained, objects) {
        (None, None) => true,
        (Some(retained), Some(pins)) => {
            retained.matches_pins(revision, &pins.digest, &pins.bytes)
                && (deferral.is_none()
                    || pins.inputs.is_none()
                    || ordinary_inputs::read(tx)?.as_ref() == pins.inputs)
        }
        _ => false,
    };
    if head != expected
        || installed.graph_revision != *revision
        || usize::try_from(installed.task_count).ok() != Some(tasks.len())
        || !object_match
        || super::named_returns::local_graph(tx)? != named.is_some()
        || (named.is_some() && ordinary_inputs::read_named(tx)?.as_ref() != named)
    {
        return Err(Rejection::Conflict.into());
    }
    for (task, placement) in tasks.iter().zip(placements) {
        verify_pins(
            tx,
            task.invocation,
            task.predecessors,
            task.retry,
            Some(placement),
        )?;
    }
    if super::ordinary_deferral::placed_root(tx)?.as_ref() != deferral.map(|(_, root)| root) {
        return Err(Rejection::Conflict.into());
    }
    let cut = if let Some((deployment, root)) = deferral {
        SqliteTaskStore::read_preview(tx, Some((deployment, Some(root))), now(tx)?)?.1
    } else {
        SqliteTaskStore::read_local_preview(tx)?.1
    };
    if cut.len() != tasks.len() {
        return Err(Rejection::Conflict.into());
    }
    Ok(cut)
}

pub(super) struct Installed {
    pub graph_revision: String,
    pub task_count: u32,
}

pub(super) fn installed(tx: &Connection) -> Result<Option<Installed>> {
    Ok(tx
        .query_row(
            "SELECT graph_revision, task_count FROM preview_placement WHERE singleton = 1",
            [],
            |r| {
                Ok(Installed {
                    graph_revision: r.get(0)?,
                    task_count: r.get(1)?,
                })
            },
        )
        .optional()?)
}

pub(super) fn mode(tx: &Connection) -> Result<Option<(Installed, i64)>> {
    match (installed(tx)?, placement::head(tx)?) {
        (None, None) => Ok(None),
        (Some(installed), Some(head)) if read_link(tx)?.is_none() => Ok(Some((installed, head))),
        _ => Err(CommandError::Format),
    }
}
