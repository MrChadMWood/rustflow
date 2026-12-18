//! Closed-graph configuration for installed local workers.

use super::*;
use crate::ordinary_object::ObjectPlanPins;
use flow_model::ordinary_object::ObjectPlan;
use flow_model::preview_submission::validate_scalar_preview_plan;
#[cfg(target_os = "linux")]
use flow_store::native_task::NamedSubmission;

struct PlacedJson<'a, 'plan> {
    pins: ObjectPlanPins<'a, 'plan>,
    checked_cut: Option<&'a [TaskSnapshot]>,
    inputs: Option<&'a OrdinaryInputBindings>,
}

enum PlacedGraph<'a, 'plan> {
    Scalar(Option<&'a InvocationId>),
    /// Fixed domains over a scalar graph or a fresh local managed-object
    /// graph. Objects use the same pins, claims and acceptance as shared
    /// placed objects; only the admitting grant differs.
    Owned(
        Vec<owned_domain::BoundDomain<'a>>,
        Option<PlacedJson<'a, 'plan>>,
    ),
    Json(PlacedJson<'a, 'plan>),
    #[cfg(target_os = "linux")]
    Named(NamedSubmission<'a>),
}

impl PostgresTasks {
    /// Validate a proposal before initializing a fresh dedicated database.
    pub fn validate_owned_local_preview(
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        snapshot: &PolicySnapshot,
        domains: &BTreeMap<String, DomainSpec>,
    ) -> Result<(), Error> {
        Self::validate_owned_local_objects(tasks, bindings, snapshot, domains, None)
    }

    /// Validate an owned proposal whose graph may hand off managed local
    /// objects. `None` is the scalar graph.
    pub fn validate_owned_local_objects(
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        snapshot: &PolicySnapshot,
        domains: &BTreeMap<String, DomainSpec>,
        objects: Option<&ObjectPlan>,
    ) -> Result<(), Error> {
        match objects {
            None => validate_scalar_preview_plan(tasks)?,
            Some(objects) => ObjectPlanPins::validate_placed_local(tasks, objects)?,
        }
        owned_domain::bind(tasks, bindings, snapshot, domains)?;
        Ok(())
    }

    /// Verify the same owned graph and authored profiles, then return its current
    /// applied grants. This comparison does not register workers or move a domain.
    pub fn reopen_owned_local_preview(
        &self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        snapshot: &PolicySnapshot,
        domains: &BTreeMap<String, DomainSpec>,
        expected: i64,
    ) -> Result<OwnedPlacement, Error> {
        self.reopen_owned_local_objects(tasks, bindings, snapshot, domains, expected, None)
            .map(|(owned, _)| owned)
    }

    /// Reopen an owned graph, including its exact retained object plan and
    /// input pins. Also return the verified task cut so the caller can
    /// preflight required managed bytes before any worker claims.
    pub fn reopen_owned_local_objects(
        &self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        snapshot: &PolicySnapshot,
        domains: &BTreeMap<String, DomainSpec>,
        expected: i64,
        objects: Option<&ObjectPlan>,
    ) -> Result<(OwnedPlacement, Vec<TaskSnapshot>), Error> {
        let pins = match objects {
            None => {
                validate_scalar_preview_plan(tasks)?;
                None
            }
            Some(objects) => Some(ObjectPlanPins::placed_local_json(
                &self.deployment,
                tasks,
                objects,
                self.object_storage,
            )?),
        };
        let bound = owned_domain::bind(tasks, bindings, snapshot, domains)?;
        let bindings = encode_bindings(tasks, bindings)?;
        self.inspect_preview(|tx| {
            let retained = owned_domain::read_placement(tx)?;
            if retained.revision != expected {
                return Err(Rejection::Conflict.into());
            }
            let initial = placement::read_policy(tx, owned_domain::INITIAL_REVISION)?;
            let authored =
                PolicySnapshot::decode_retained(&initial).map_err(|_| Error::Invariant)?;
            if authored.workers.len() != snapshot.workers.len() {
                return Err(Rejection::Conflict.into());
            }
            let mut proposed = snapshot.clone();
            proposed.workers = authored
                .workers
                .iter()
                .map(|(id, facts)| {
                    let proposed = snapshot
                        .workers
                        .get(&facts.slot)
                        .ok_or(Rejection::Conflict)?;
                    Ok((id.clone(), proposed.clone()))
                })
                .collect::<Result<_, Error>>()?;
            if proposed.encode_for_activation()? != initial {
                return Err(Rejection::Conflict.into());
            }
            if ordinary_object::exists(tx)? != pins.is_some() {
                return Err(Rejection::Conflict.into());
            }
            let cut = verify_replacement(tx, &self.deployment, tasks, &bindings, pins.as_ref())?;
            owned_domain::verify_domains(&bound, &retained)?;
            Ok((retained, cut))
        })
    }

    /// Install a fresh, closed scalar graph in owned mode. Every invocation
    /// must be selected by exactly one domain. Shared policy replacement cannot
    /// convert this graph or replace its accepted profile roster.
    pub fn configure_owned_local_preview(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        snapshot: &PolicySnapshot,
        domains: &BTreeMap<String, DomainSpec>,
    ) -> Result<(i64, BTreeMap<String, String>), Error> {
        validate_scalar_preview_plan(tasks)?;
        let bound = owned_domain::bind(tasks, bindings, snapshot, domains)?;
        self.configure_preview(
            tasks,
            bindings,
            None,
            snapshot,
            PlacedGraph::Owned(bound, None),
        )
    }

    /// Install a fresh owned graph that hands off managed local objects. The
    /// object plan, input pins and per-task derived capabilities are the
    /// same as for a shared placed object graph; every invocation must still
    /// belong to exactly one domain.
    pub fn configure_owned_local_objects(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        snapshot: &PolicySnapshot,
        domains: &BTreeMap<String, DomainSpec>,
        objects: &ObjectPlan,
        inputs: Option<&OrdinaryInputBindings>,
    ) -> Result<(i64, BTreeMap<String, String>), Error> {
        let pins = ObjectPlanPins::placed_local_json(
            &self.deployment,
            tasks,
            objects,
            self.object_storage,
        )?;
        let bound = owned_domain::bind(tasks, bindings, snapshot, domains)?;
        self.configure_preview(
            tasks,
            bindings,
            None,
            snapshot,
            PlacedGraph::Owned(
                bound,
                Some(PlacedJson {
                    pins,
                    checked_cut: None,
                    inputs,
                }),
            ),
        )
    }

    /// Atomically install a fresh bound DAG and policy, or replace the policy
    /// of the exact retained DAG by CAS. Worker keys in the proposal are
    /// logical slots; the accepted snapshot uses freshly registered process
    /// incarnations. Replacement affects only new admissions.
    ///
    /// `None` requires an empty, unlinked preview. `Some(revision)` requires
    /// the installed graph, retry policies and task bindings to match exactly.
    /// This command never converts an existing unconfigured or linked run.
    pub fn configure_local_preview(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        expected: Option<i64>,
        snapshot: &PolicySnapshot,
    ) -> Result<(i64, BTreeMap<String, String>), Error> {
        self.configure_preview(
            tasks,
            bindings,
            expected,
            snapshot,
            PlacedGraph::Scalar(None),
        )
    }

    /// Publish a scalar cohort for an exact authored checkpoint graph.
    pub fn configure_local_preview_deferral(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        expected: Option<i64>,
        snapshot: &PolicySnapshot,
        root: &InvocationId,
    ) -> Result<(i64, BTreeMap<String, String>), Error> {
        ordinary_deferral::validate_plan(tasks, &BTreeMap::new(), root)?;
        self.configure_preview(
            tasks,
            bindings,
            expected,
            snapshot,
            PlacedGraph::Scalar(Some(root)),
        )
    }

    /// Read the exact bound JSON plan and task cut for same-host CAS preflight.
    pub fn verify_local_json_placement(
        &self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        expected: i64,
        objects: &ObjectPlan,
    ) -> Result<Vec<TaskSnapshot>, Error> {
        let pins = ObjectPlanPins::placed_local_json(
            &self.deployment,
            tasks,
            objects,
            self.object_storage,
        )?;
        let bindings = encode_bindings(tasks, bindings)?;
        self.inspect_preview(|tx| {
            let head = placement::read_head_state(tx)?;
            check_route(tx, &head, Some(expected), true, false)?;
            verify_replacement(tx, &self.deployment, tasks, &bindings, Some(&pins))
        })
    }

    /// Install a bound local JSON graph or replace only the policy for the
    /// exact task cut whose required bytes the caller verified outside SQL.
    pub fn configure_local_json_placement(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        expected: Option<(i64, &[TaskSnapshot])>,
        snapshot: &PolicySnapshot,
        objects: &ObjectPlan,
        inputs: Option<&OrdinaryInputBindings>,
    ) -> Result<(i64, BTreeMap<String, String>), Error> {
        let pins = ObjectPlanPins::placed_local_json(
            &self.deployment,
            tasks,
            objects,
            self.object_storage,
        )?;
        self.configure_preview(
            tasks,
            bindings,
            expected.map(|(revision, _)| revision),
            snapshot,
            PlacedGraph::Json(PlacedJson {
                pins,
                checked_cut: expected.map(|(_, cut)| cut),
                inputs,
            }),
        )
    }

    /// Read the exact bound local-CAS object graph whose scalar-output
    /// consumer is the authored checkpoint root, and its task cut for CAS
    /// preflight of the retained object inputs.
    #[doc(hidden)]
    pub fn verify_local_object_checkpoint_placement(
        &self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        expected: i64,
        objects: &ObjectPlan,
        consumer: &InvocationId,
    ) -> Result<Vec<TaskSnapshot>, Error> {
        let pins = ObjectPlanPins::placed_local_checkpoint(
            &self.deployment,
            tasks,
            objects,
            self.object_storage,
            consumer,
        )?;
        let bindings = encode_bindings(tasks, bindings)?;
        self.inspect_preview(|tx| {
            let head = placement::read_head_state(tx)?;
            check_route(tx, &head, Some(expected), true, false)?;
            if ordinary_deferral::root(tx)?.as_ref() != Some(consumer) {
                return Err(Rejection::Conflict.into());
            }
            verify_replacement(tx, &self.deployment, tasks, &bindings, Some(&pins))
        })
    }

    /// Install a bound local-CAS object graph whose scalar-output consumer of
    /// a custom-codec object is the authored checkpoint root, or replace only
    /// the policy for the exact task cut the caller's byte preflight checked.
    #[doc(hidden)]
    pub fn configure_local_object_checkpoint_placement(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        expected: Option<(i64, &[TaskSnapshot])>,
        snapshot: &PolicySnapshot,
        inputs: (&ObjectPlan, &OrdinaryInputBindings, &InvocationId),
    ) -> Result<(i64, BTreeMap<String, String>), Error> {
        let (objects, by_task, consumer) = inputs;
        let args = by_task.get(&consumer.task).ok_or(Rejection::Invalid)?;
        validate(
            !args.contains_key("checkpoint")
                && args.values().any(|key| {
                    objects.outputs.get(key).is_some_and(|codec| {
                        codec.id == flow_model::ordinary_object::CodecId::Custom
                    })
                }),
        )?;
        let pins = ObjectPlanPins::placed_local_checkpoint(
            &self.deployment,
            tasks,
            objects,
            self.object_storage,
            consumer,
        )?;
        self.configure_preview(
            tasks,
            bindings,
            expected.map(|(revision, _)| revision),
            snapshot,
            PlacedGraph::Json(PlacedJson {
                pins,
                checked_cut: expected.map(|(_, cut)| cut),
                inputs: Some(by_task),
            }),
        )
    }

    /// Install or replace the policy of an exact stock named JSON graph.
    #[cfg(target_os = "linux")]
    #[doc(hidden)]
    pub fn configure_local_named_placement(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        expected: Option<i64>,
        snapshot: &PolicySnapshot,
        named: NamedSubmission<'_>,
    ) -> Result<(i64, BTreeMap<String, String>), Error> {
        stock_named::validate_placed_submission(tasks, named)?;
        self.configure_preview(
            tasks,
            bindings,
            expected,
            snapshot,
            PlacedGraph::Named(named),
        )
    }

    fn configure_preview(
        &self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        expected: Option<i64>,
        snapshot: &PolicySnapshot,
        graph: PlacedGraph<'_, '_>,
    ) -> Result<(i64, BTreeMap<String, String>), Error> {
        let objects = match &graph {
            PlacedGraph::Json(json) | PlacedGraph::Owned(_, Some(json)) => Some(json),
            _ => None,
        };
        let checkpoint = match &graph {
            PlacedGraph::Scalar(checkpoint) => *checkpoint,
            PlacedGraph::Json(json) => json.pins.checkpoint_root(),
            _ => None,
        };
        #[cfg(target_os = "linux")]
        let named = matches!(graph, PlacedGraph::Named(_));
        #[cfg(not(target_os = "linux"))]
        let named = false;
        if matches!(graph, PlacedGraph::Scalar(_) | PlacedGraph::Owned(_, None)) {
            validate_scalar_preview_plan(tasks)?;
            let first = tasks[0].invocation;
            validate(first.id.run == RUN && first.output_contract == output_contract())?;
        }
        validate(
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
        let bindings = encode_bindings(tasks, bindings)?;
        snapshot.encode_for_activation()?;
        snapshot.verify_offline_definitions(&tasks[0].invocation.id.revision)?;

        self.command(|tx| {
            require_preview(tx, &self.deployment)?;
            if named {
                require_preview_socket(tx)?;
            }
            let head = placement::lock_head_state(tx, true)?;
            check_route(tx, &head, expected, objects.is_some(), named)?;
            if expected.is_none() {
                require_empty_invocations(tx)?;
            }

            // The head lock excludes claims. The invocation table lock waits
            // for state writers and excludes inserts and completions through
            // commit. These reads take no row locks: a completion may already
            // hold an invocation row lock and still need to update its state.
            lock_plan_table(tx)?;
            if checkpoint.is_none() && ordinary_deferral::has_evidence(tx)? {
                return Err(Rejection::Conflict.into());
            }
            if expected.is_none() {
                require_empty_invocations(tx)?;
            } else {
                if ordinary_deferral::root(tx)?.as_ref() != checkpoint {
                    return Err(Rejection::Conflict.into());
                }
                #[cfg(target_os = "linux")]
                if let PlacedGraph::Named((producer, contract, dependencies)) = &graph {
                    stock_named::read_execution(tx, &self.deployment)?
                        .ok_or(Rejection::Conflict)?
                        .verify_expected(producer, contract, dependencies)?;
                }
                let current = verify_replacement(
                    tx,
                    &self.deployment,
                    tasks,
                    &bindings,
                    objects.as_ref().map(|json| &json.pins),
                )?;
                if objects
                    .as_ref()
                    .is_some_and(|json| json.checked_cut != Some(current.as_slice()))
                {
                    return Err(Rejection::Conflict.into());
                }
            }

            let mut accepted = snapshot.clone();
            accepted.workers.clear();
            let mut incarnations = BTreeMap::new();
            for (index, (slot, facts)) in snapshot.workers.iter().enumerate() {
                let incarnation = register_worker_in(
                    tx,
                    &self.deployment,
                    slot,
                    snapshot.registration_runtimes.get(slot),
                    &flow_model::native_lifecycle::WorkerHost::detect_slot(
                        index,
                        snapshot.workers.len(),
                    ),
                )?;
                accepted.workers.insert(incarnation.clone(), facts.clone());
                incarnations.insert(slot.clone(), incarnation);
            }
            let bytes = accepted.encode_for_activation()?;
            let revision = placement::publish_locked(
                tx,
                &self.deployment,
                head.revision,
                &accepted,
                &bytes,
                true,
            )?;
            if expected.is_none() {
                match &graph {
                    PlacedGraph::Json(json) | PlacedGraph::Owned(_, Some(json)) => {
                        json.pins.insert(tx, &bindings)?;
                        ordinary_inputs::pin(
                            tx,
                            &self.deployment,
                            &tasks[0].invocation.id.revision,
                            json.inputs,
                        )?;
                        if let PlacedGraph::Owned(domains, _) = &graph {
                            owned_domain::install(tx, domains, &incarnations)?;
                        }
                    }
                    #[cfg(target_os = "linux")]
                    PlacedGraph::Named(submission) => {
                        stock_named::insert(tx, &self.deployment, *submission, Some(&bindings))?;
                        snapshot_in(tx, &self.deployment)?;
                    }
                    PlacedGraph::Scalar(_) | PlacedGraph::Owned(_, None) => {
                        insert_plan_with(tx, tasks, &bindings, |task| {
                            if checkpoint == Some(&task.invocation.id) {
                                placement::CompletionPin::PreviewDeferral(None)
                            } else {
                                placement::CompletionPin::PreviewRetry(task.retry)
                            }
                        })?;
                        if let PlacedGraph::Owned(domains, None) = &graph {
                            owned_domain::install(tx, domains, &incarnations)?;
                        }
                    }
                }
            }
            Ok((revision, incarnations))
        })
    }

    /// Read the current configured revision, or `None` for a legacy preview.
    pub fn local_preview_placement_revision(&self) -> Result<Option<i64>, Error> {
        self.inspect_preview(|tx| placement::read_head_state(tx)?.preview_revision())
    }
}

fn encode_bindings(
    tasks: &[PreviewSubmission<'_>],
    bindings: &BTreeMap<String, TaskPlacement>,
) -> Result<BTreeMap<String, Vec<u8>>, Error> {
    validate(bindings.len() == tasks.len())?;
    tasks
        .iter()
        .map(|task| {
            let name = &task.invocation.id.task;
            let binding = bindings.get(name).ok_or(Rejection::Invalid)?;
            validate(binding.task == *name)?;
            Ok((name.clone(), binding.encode_for_submit()?))
        })
        .collect()
}

fn check_route(
    tx: &mut impl TransactionSql,
    head: &placement::Head,
    expected: Option<i64>,
    objects: bool,
    named: bool,
) -> Result<(), Error> {
    if head.owned_domains
        || head.revision != expected
        || head.installed_preview != expected.is_some()
        || rerun_target::read_link(tx)?.is_some()
        // Ordinary asset tasks run only in a fresh unconfigured graph.
        || ordinary_assets::present(tx)?
        || ordinary_object::exists(tx)? != (expected.is_some() && objects)
        || stock_named::present(tx)? != (expected.is_some() && named)
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

fn verify_replacement(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    tasks: &[PreviewSubmission<'_>],
    bindings: &BTreeMap<String, Vec<u8>>,
    objects: Option<&ObjectPlanPins<'_, '_>>,
) -> Result<Vec<TaskSnapshot>, Error> {
    let objects = objects.map(|pins| pins.read_retained(tx)).transpose()?;
    if let Some(objects) = &objects {
        ordinary_inputs::read(tx, deployment, Some(objects))?;
    }
    let cut = read_tasks_with_objects(tx, deployment, None, objects.as_ref())?;
    if cut.len() != tasks.len() {
        return Err(Rejection::Conflict.into());
    }
    for task in tasks {
        let binding = bindings[&task.invocation.id.task].as_slice();
        if task.invocation.loss_policy == LossPolicy::RetrySafe {
            // The validated snapshot already checked the scalar route and
            // attempt history. Check the exact immutable graph and binding
            // here, without using the classified-retry route's Hold predicate.
            let prior =
                read_invocation(tx, &task.invocation.id, false)?.ok_or(Rejection::Conflict)?;
            if &prior.invocation != task.invocation
                || prior.predecessors != task.predecessors
                || prior.placement.as_deref() != Some(binding)
            {
                return Err(Rejection::Conflict.into());
            }
            continue;
        }
        ordinary_retry::verify_preview_pins(
            tx,
            task.invocation,
            task.predecessors,
            task.retry,
            Some(binding),
        )
        .map_err(|error| match error {
            Error::Rejected(Rejection::Stale) => Rejection::Conflict.into(),
            other => other,
        })?;
    }
    Ok(cut)
}
