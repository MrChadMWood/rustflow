//! Read-only proof of supplied ordinary task inputs, including direct rerun pins.

use super::*;
use flow_model::result_bundle::stock_capture_landing_slot;
use local_preview::{NAMESPACE, OrdinaryInputBindings, PreviewRerun, RUN, TaskSnapshot, TaskState};
use ordinary_inputs::StockNamed;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

const MAX_EDGES: usize = 512;

/// Original per-parameter DATA bindings selected alongside exact receipts.
#[doc(hidden)]
pub struct CatalogReceiptLineage {
    pub revision: String,
    pub inputs: OrdinaryInputBindings,
}

#[derive(Serialize)]
pub struct OrdinaryAncestry {
    deployment: Deployment,
    #[serde(skip_serializing_if = "Option::is_none")]
    receipt_origin: Option<Deployment>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    inactive_linked: bool,
    root: InvocationId,
    nodes: Vec<OrdinaryNode>,
    edges: Vec<DataEdge>,
    #[serde(skip_serializing_if = "Option::is_none")]
    parent: Option<RetainedParent>,
}

#[derive(Serialize)]
struct RetainedParent {
    deployment: Deployment,
    revision: String,
    nodes: Vec<RetainedNode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    original_failure: Option<RetainedNode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    capture: Option<RetainedCapture>,
}

#[derive(Serialize)]
struct RetainedCapture {
    alias: String,
    source: String,
    cursor_revision: String,
    next_cursor: String,
    window: String,
    schema: String,
    asset: String,
    binding: String,
    coordinate: String,
    materialization: String,
    blob_digest: String,
}

#[derive(Serialize)]
struct RetainedNode {
    invocation: InvocationId,
    deployment: Deployment,
    attempt: String,
    epoch: i64,
    commit: String,
    outcome: String,
}

impl From<&Completion> for RetainedNode {
    fn from(receipt: &Completion) -> Self {
        Self {
            invocation: receipt.fence.invocation.clone(),
            deployment: receipt.fence.deployment.clone(),
            attempt: receipt.fence.attempt.clone(),
            epoch: receipt.fence.epoch,
            commit: receipt.commit.clone(),
            outcome: receipt.outcome.clone(),
        }
    }
}

#[derive(Serialize)]
struct OrdinaryNode {
    task: String,
    attempt: String,
    commit: String,
    outcome: String,
    control_only: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    deployment: Option<Deployment>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    retained_control_only: Vec<String>,
}

#[derive(Serialize)]
struct DataEdge {
    consumer: String,
    input: String,
    upstream: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    upstream_scope: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    upstream_slot: Option<String>,
}

enum GraphScope<'a> {
    SameRun,
    Linked(&'a PreviewRerun),
    Named { producer: &'a str, slot: &'a str },
}

impl SqliteTaskStore {
    /// Select one settled stock ordinary revision, not adjacent runs or asset
    /// versions. Read original input bindings and accepted receipts at one cut.
    #[doc(hidden)]
    pub fn read_catalog_receipt_lineage(
        &self,
        run: &str,
        incarnation: &str,
        revision: &str,
    ) -> Result<(CatalogAcceptedRun, CatalogReceiptLineage)> {
        require(
            self.conn.is_readonly(rusqlite::MAIN_DB)?
                && self.deployment.namespace == NAMESPACE
                && self.deployment.incarnation == incarnation
                && run == RUN
                && valid_digest(revision),
        )?;
        let (read, _, inputs) =
            self.read_catalog_run_selection(run, &[], &[], &[], |tx, read| {
                require(
                    preview_rerun_target::read_validated_link(tx)?.is_none()
                        && preview_retry::unconfigured_route(tx)?
                        && !predecessors::control_graph(tx)?
                        && !predecessors::deadline_graph(tx)?
                        && !local_preview::loss_recovery_graph(tx)?,
                )?;
                let snapshot = Self::read_preview_with_inputs(tx, None, now(tx)?)?;
                let inputs = snapshot.inputs.ok_or(Rejection::Conflict)?;
                require(
                    snapshot.revision.as_deref() == Some(revision)
                        && snapshot.stock_named.is_none()
                        && snapshot.tasks.len() == read.tasks.len()
                        && inputs.len() == read.tasks.len()
                        && inputs.values().map(BTreeMap::len).sum::<usize>() <= MAX_EDGES,
                )?;
                let accepted_tasks: BTreeSet<_> = read
                    .tasks
                    .iter()
                    .map(|row| row.receipt.completion.fence.invocation.task.as_str())
                    .collect();
                for (task, row) in snapshot.tasks.iter().zip(&read.tasks) {
                    let completion = &row.receipt.completion;
                    let fence = &completion.fence;
                    let id = &fence.invocation;
                    require(
                        succeeded(task, None)
                            && id.task == task.name
                            && id.revision == revision
                            && id.run == run
                            && fence.deployment == read.deployment
                            && fence.epoch == 1
                            && completion.status == OutcomeStatus::Succeeded
                            && completion.commit == format!("local:{}", fence.attempt)
                            && accepted(tx, &read.deployment, id, None)? == *completion,
                    )?;
                    let bindings = inputs.get(&id.task).ok_or(Rejection::Conflict)?;
                    require(bindings.iter().all(|(input, upstream)| {
                        valid_key(input)
                            && upstream != &id.task
                            && accepted_tasks.contains(upstream.as_str())
                            && task.predecessors.contains(upstream)
                    }))?;
                }
                Ok(inputs)
            })?;
        Ok((
            read,
            CatalogReceiptLineage {
                revision: revision.into(),
                inputs,
            },
        ))
    }

    /// Reopen the exact same-run ordinary DATA inputs for a stopped window
    /// explanation. Matching a declaration is not an execution grant.
    pub fn read_ordinary_window_inputs(
        &self,
        incarnation: &str,
        revision: &str,
        consumer: &str,
        expected: &BTreeMap<String, String>,
    ) -> Result<BTreeMap<String, Option<Completion>>> {
        require(
            self.conn.is_readonly(rusqlite::MAIN_DB)?
                && self.deployment.namespace == NAMESPACE
                && self.deployment.incarnation == incarnation
                && valid_digest(revision)
                && valid_key(consumer),
        )?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        require(
            preview_retry::unconfigured_route(&tx)?
                && !predecessors::control_graph(&tx)?
                && !predecessors::deadline_graph(&tx)?
                && !local_preview::loss_recovery_graph(&tx)?
                && ordinary_object::read(&tx)?.is_none()
                && !named_returns::local_graph(&tx)?,
        )?;
        let snapshot = Self::read_preview_with_inputs(&tx, None, now(&tx)?)?;
        require(snapshot.revision.as_deref() == Some(revision))?;
        let root = InvocationId {
            run: RUN.into(),
            revision: revision.into(),
            task: consumer.into(),
        };
        let root = read_invocation(&tx, &root)?.ok_or(Rejection::Stale)?;
        require(
            root.invocation.output_contract == local_preview::output_contract()
                && root.retry.is_none()
                && snapshot
                    .inputs
                    .as_ref()
                    .and_then(|edges| edges.get(consumer))
                    == Some(expected),
        )?;
        let mut reports = BTreeMap::new();
        for (input, producer) in expected {
            let task = snapshot
                .tasks
                .iter()
                .find(|task| task.name == *producer)
                .ok_or(CommandError::Format)?;
            let id = InvocationId {
                run: RUN.into(),
                revision: revision.into(),
                task: producer.clone(),
            };
            require(
                read_invocation(&tx, &id)?
                    .ok_or(CommandError::Format)?
                    .retry
                    .is_none(),
            )?;
            let receipt = if let TaskState::Succeeded { bundle, .. } = &task.state {
                require(bundle.is_inline_ordinary())?;
                let completion = accepted(&tx, &self.deployment, &id, None)?;
                require(
                    completion.fence.invocation == id
                        && completion.fence.deployment == self.deployment,
                )?;
                Some(completion)
            } else {
                None
            };
            reports.insert(input.clone(), receipt);
        }
        tx.commit()?;
        Ok(reports)
    }

    /// Resolve one exact accepted attempt using the original retained input maps.
    #[doc(hidden)]
    pub fn read_ordinary_ancestry(&self, task: &str, attempt: &str) -> Result<OrdinaryAncestry> {
        require(self.conn.is_readonly(rusqlite::MAIN_DB)?)?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let ancestry = self.read_ordinary_ancestry_at(&tx, task, attempt, None)?;
        tx.commit()?;
        Ok(ancestry)
    }

    pub(super) fn read_ordinary_ancestry_at(
        &self,
        tx: &rusqlite::Transaction<'_>,
        task: &str,
        attempt: &str,
        catalog: Option<(&InvocationId, &CatalogAcceptedRun)>,
    ) -> Result<OrdinaryAncestry> {
        require(self.deployment.namespace == NAMESPACE && valid_key(task) && valid_key(attempt))?;
        let link = preview_rerun_target::read_validated_link(tx)?;
        require(
            (link.is_some() || preview_retry::unconfigured_route(tx)?)
                && !predecessors::control_graph(tx)?
                && !predecessors::deadline_graph(tx)?
                && !local_preview::loss_recovery_graph(tx)?,
        )?;
        let read = Self::read_preview_with_inputs(tx, None, now(tx)?)?;
        match (&link, &read.stock_named) {
            (Some(link), None) => {
                // Body repair preserves the named inputs and predecessor split.
                // Use the map sealed into the linked revision, including for repairs.
                require(read.inputs.is_none())?;
                let ancestry = OrdinaryAncestry::project_linked(
                    &self.deployment,
                    task,
                    attempt,
                    &read.tasks,
                    link,
                    |id| -> Result<Completion> {
                        let completion = accepted(tx, &self.deployment, id, None)?;
                        if let Some((selected, run)) = catalog {
                            if link.owned_capture().is_some() {
                                require(
                                    selected.run == id.run
                                        && selected.revision == id.revision
                                        && catalog_target_receipt(run, &completion),
                                )?;
                            } else {
                                OrdinaryAncestry::bind_named_linked_catalog_receipt(
                                    link,
                                    selected,
                                    run,
                                    &completion,
                                )?;
                            }
                        } else if link.owned_capture().is_some() {
                            require(completion.fence.deployment == self.deployment)?;
                        }
                        Ok(completion)
                    },
                )?;
                if catalog.is_some() && link.owned_capture().is_some() {
                    require(
                        ancestry
                            .parent
                            .as_ref()
                            .is_some_and(|p| p.capture.is_some()),
                    )?;
                }
                Ok(ancestry)
            }
            (None, named) => {
                let root = InvocationId {
                    run: RUN.into(),
                    revision: read.revision.ok_or(Rejection::Conflict)?,
                    task: task.into(),
                };
                if let Some(named) = named {
                    if let Some((selected, _)) = catalog {
                        require(selected == &root)?;
                    }
                    let binding = named.consumers.get(task).ok_or(Rejection::Conflict)?;
                    // The stock snapshot checked the immutable slot pin and
                    // the exact consumer link against the original receipt.
                    OrdinaryAncestry::project_named(
                        &self.deployment,
                        root,
                        attempt,
                        &read.tasks,
                        (&named.producer, &binding.parameter, &binding.slot),
                        |id| {
                            let completion = accepted(tx, &self.deployment, id, Some(named))?;
                            if let Some((_, run)) = catalog {
                                require(
                                    run.tasks
                                        .iter()
                                        .any(|task| task.receipt.completion == completion),
                                )?;
                            }
                            Ok(completion)
                        },
                    )
                } else {
                    require(catalog.is_none())?;
                    OrdinaryAncestry::project(
                        &self.deployment,
                        root,
                        attempt,
                        &read.tasks,
                        read.inputs.as_ref().ok_or(Rejection::Conflict)?,
                        |id| accepted(tx, &self.deployment, id, None),
                    )
                }
            }
            (Some(_), Some(_)) => Err(Rejection::Conflict.into()),
        }
    }
}

impl OrdinaryAncestry {
    /// A capture cut publishes only the traversed target receipts. The
    /// original capture stays in the retained parent, where it was verified.
    pub(super) fn select_capture_tasks(
        &self,
        run: &mut CatalogAcceptedRun,
        root: &InvocationId,
    ) -> Result<()> {
        require(&self.root == root)?;
        if self.parent.as_ref().is_some_and(|p| p.capture.is_some()) {
            let attempts: BTreeSet<_> = self.nodes.iter().map(|node| &node.attempt).collect();
            run.tasks
                .retain(|task| attempts.contains(&task.receipt.completion.fence.attempt));
        }
        Ok(())
    }

    /// Label a named linked projection after the adapter verifies the
    /// inactive target metadata in the same read snapshot.
    #[doc(hidden)]
    pub fn with_inactive_linked_target(mut self) -> std::result::Result<Self, Rejection> {
        if self.receipt_origin.is_some()
            || !self
                .parent
                .as_ref()
                .is_some_and(|parent| parent.original_failure.is_some())
        {
            return Err(Rejection::Conflict);
        }
        self.inactive_linked = true;
        Ok(self)
    }

    /// Only a validated stock named link can publish a linked ancestry cut.
    /// Its parent receipts must stay outside the accepted target attempt list.
    #[doc(hidden)]
    pub fn bind_named_linked_catalog_receipt(
        link: &PreviewRerun,
        selected: &InvocationId,
        run: &CatalogAcceptedRun,
        completion: &Completion,
    ) -> std::result::Result<(), Rejection> {
        let named = link.named_input.as_ref().ok_or(Rejection::Conflict)?;
        let inputs = link.supplied_inputs.as_ref().ok_or(Rejection::Conflict)?;
        let [target] = run.tasks.as_slice() else {
            return Err(Rejection::Conflict);
        };
        let [(attempt, status)] = target.attempts.as_slice() else {
            return Err(Rejection::Conflict);
        };
        if selected != &completion.fence.invocation
            || &target.receipt.completion != completion
            || completion.fence.deployment != run.deployment
            || attempt != &completion.fence.attempt
            || status != "accepted success"
            || completion.commit != format!("local:{attempt}")
            || completion.commit == named.failed_consumer().commit
            || inputs
                .parent_receipts()
                .values()
                .any(|producer| producer.commit == completion.commit)
        {
            return Err(Rejection::Conflict);
        }
        Ok(())
    }

    /// Attribute a named projection from a verified passive snapshot to its
    /// current read cut without changing the original receipt authority.
    #[doc(hidden)]
    pub fn with_passive_named_copy(
        mut self,
        copy: &Deployment,
    ) -> std::result::Result<Self, Rejection> {
        if self.receipt_origin.is_some()
            || self.parent.is_some()
            || copy.namespace != self.deployment.namespace
            || copy.incarnation == self.deployment.incarnation
            || self.edges.len() != 1
            || self.edges[0].upstream_slot.is_none()
        {
            return Err(Rejection::Conflict);
        }
        self.receipt_origin = Some(std::mem::replace(&mut self.deployment, copy.clone()));
        Ok(self)
    }

    /// Project one named consumer and the original accepted producer. The
    /// adapter verifies the retained slot binding and both receipts in the
    /// same native snapshot before returning the projection.
    #[doc(hidden)]
    pub fn project_named<E: From<Rejection>>(
        deployment: &Deployment,
        root: InvocationId,
        attempt: &str,
        tasks: &[TaskSnapshot],
        (producer, parameter, slot): (&str, &str, &str),
        accepted: impl FnMut(&InvocationId) -> std::result::Result<Completion, E>,
    ) -> std::result::Result<Self, E> {
        let bindings = BTreeMap::from([
            (producer.into(), BTreeMap::new()),
            (
                root.task.clone(),
                BTreeMap::from([(parameter.into(), producer.into())]),
            ),
        ]);
        Self::project_cut(
            deployment,
            root,
            attempt,
            tasks,
            &bindings,
            GraphScope::Named { producer, slot },
            accepted,
        )
    }

    /// Traverse already verified graph pins. The adapter resolves each DATA
    /// node's precise accepted receipt in the same read-only store snapshot.
    /// Every receipt is of epoch one.
    #[doc(hidden)]
    pub fn project<E: From<Rejection>>(
        deployment: &Deployment,
        root: InvocationId,
        attempt: &str,
        tasks: &[TaskSnapshot],
        bindings: &OrdinaryInputBindings,
        accepted: impl FnMut(&InvocationId) -> std::result::Result<Completion, E>,
    ) -> std::result::Result<Self, E> {
        Self::project_cut(
            deployment,
            root,
            attempt,
            tasks,
            bindings,
            GraphScope::SameRun,
            accepted,
        )
    }

    /// Project the exact target receipts and stop at the direct parent
    /// receipts sealed in the validated link. The adapter must verify the
    /// link against the target graph in the same native read snapshot.
    #[doc(hidden)]
    pub fn project_linked<E: From<Rejection>>(
        deployment: &Deployment,
        task: &str,
        attempt: &str,
        tasks: &[TaskSnapshot],
        link: &PreviewRerun,
        accepted: impl FnMut(&InvocationId) -> std::result::Result<Completion, E>,
    ) -> std::result::Result<Self, E> {
        let inputs = link.supplied_inputs.as_ref().ok_or(Rejection::Conflict)?;
        let root = InvocationId {
            run: RUN.into(),
            revision: link.revision().map_err(|_| Rejection::Conflict)?,
            task: task.into(),
        };
        Self::project_cut(
            deployment,
            root,
            attempt,
            tasks,
            &inputs.bindings,
            GraphScope::Linked(link),
            accepted,
        )
    }

    fn project_cut<E: From<Rejection>>(
        deployment: &Deployment,
        root: InvocationId,
        attempt: &str,
        tasks: &[TaskSnapshot],
        bindings: &OrdinaryInputBindings,
        scope: GraphScope<'_>,
        mut accepted: impl FnMut(&InvocationId) -> std::result::Result<Completion, E>,
    ) -> std::result::Result<Self, E> {
        let (link, named) = match scope {
            GraphScope::SameRun => (None, None),
            GraphScope::Linked(link) => (Some(link), None),
            GraphScope::Named { producer, slot } => (None, Some((producer, slot))),
        };
        let tasks: BTreeMap<_, _> = tasks.iter().map(|row| (row.name.as_str(), row)).collect();
        let linked_tasks: BTreeMap<_, _> = link
            .iter()
            .flat_map(|link| link.tasks.iter().map(|row| (row.name.as_str(), row)))
            .collect();
        let parent_receipts = link
            .and_then(|link| link.supplied_inputs.as_ref())
            .map(|inputs| &inputs.parent_receipts);
        let task = root.task.as_str();
        let mut seen = BTreeSet::from([task]);
        let mut pending = VecDeque::from([task]);
        let mut nodes = Vec::new();
        let mut edges = Vec::new();
        let mut parent_nodes = BTreeMap::new();
        while let Some(name) = pending.pop_front() {
            let row = tasks.get(name).ok_or(Rejection::Conflict)?;
            let id = InvocationId {
                task: name.into(),
                ..root.clone()
            };
            let named_producer = named.map(|(producer, _)| producer);
            if !succeeded(row, named_producer) {
                return Err(Rejection::Conflict.into());
            }
            let completion = accepted(&id)?;
            if completion.fence.deployment.namespace != deployment.namespace
                || (link.is_none() && completion.fence.deployment != *deployment)
                || completion.fence.invocation != id
                || ((link.is_some() || named.is_some()) && completion.fence.epoch != 1)
                || completion.status != OutcomeStatus::Succeeded
                || (name == task && completion.fence.attempt != attempt)
            {
                return Err(Rejection::Conflict.into());
            }
            let inputs = bindings.get(name).ok_or(Rejection::Conflict)?;
            if inputs.len() > MAX_EDGES - edges.len() {
                return Err(Rejection::Conflict.into());
            }

            let supplied: BTreeSet<_> = inputs.values().collect();
            let mut control_only = Vec::new();
            for parent in &row.predecessors {
                // Admission required success of this exact same-revision key.
                // The unique, immutable accepted receipt cannot be superseded.
                if !tasks
                    .get(parent.as_str())
                    .is_some_and(|row| succeeded(row, named_producer))
                {
                    return Err(Rejection::Conflict.into());
                }
                if !supplied.contains(parent) {
                    control_only.push(parent.clone());
                }
            }
            for (input, upstream) in inputs {
                let from_parent = linked_tasks
                    .get(name)
                    .is_some_and(|task| task.retained.contains_key(upstream));
                if from_parent {
                    let retained = parent_receipts
                        .and_then(|receipts| receipts.get(upstream))
                        .ok_or(Rejection::Conflict)?;
                    parent_nodes
                        .entry(upstream)
                        .or_insert_with(|| RetainedNode::from(retained));
                } else if seen.insert(upstream.as_str()) {
                    pending.push_back(upstream.as_str());
                }
                edges.push(DataEdge {
                    consumer: name.into(),
                    input: input.clone(),
                    upstream: upstream.clone(),
                    upstream_scope: link.map(|_| {
                        if from_parent {
                            "retained-parent"
                        } else {
                            "target"
                        }
                    }),
                    upstream_slot: named
                        .map(|(_, slot)| slot)
                        .or_else(|| {
                            link.and_then(|link| link.named_input.as_ref())
                                .map(|input| input.slot())
                        })
                        .map(str::to_owned),
                });
            }
            nodes.push(OrdinaryNode {
                task: name.into(),
                attempt: completion.fence.attempt,
                commit: completion.commit,
                outcome: completion.outcome,
                control_only,
                deployment: link.map(|_| completion.fence.deployment),
                retained_control_only: linked_tasks
                    .get(name)
                    .into_iter()
                    .flat_map(|task| task.retained.keys())
                    .filter(|key| !supplied.contains(key))
                    .cloned()
                    .collect(),
            });
        }
        let capture = if let (Some(pin), Some((alias, _))) = (
            link.and_then(PreviewRerun::owned_capture),
            parent_nodes.first_key_value(),
        ) {
            let landing = pin.landing().map_err(|_| Rejection::Conflict)?;
            let cut = pin.capture();
            Some(RetainedCapture {
                alias: (*alias).clone(),
                source: cut.source.clone(),
                cursor_revision: cut.revision().ok_or(Rejection::Conflict)?.to_string(),
                next_cursor: cut.next_cursor.clone(),
                window: cut.window.clone(),
                schema: cut.schema.clone(),
                asset: stock_capture_landing_slot(&cut.source).asset,
                binding: landing.binding,
                coordinate: landing.coordinate,
                materialization: landing.id,
                blob_digest: landing.artifact.blob_digest().into(),
            })
        } else {
            None
        };
        Ok(Self {
            deployment: deployment.clone(),
            receipt_origin: None,
            inactive_linked: false,
            root,
            nodes,
            edges,
            parent: link.map(|link| RetainedParent {
                deployment: link.parent.clone(),
                revision: link.parent_revision.clone(),
                nodes: parent_nodes.into_values().collect(),
                original_failure: link
                    .named_input
                    .as_ref()
                    .map(|input| RetainedNode::from(input.failed_consumer())),
                capture,
            }),
        })
    }
}

fn catalog_target_receipt(run: &CatalogAcceptedRun, completion: &Completion) -> bool {
    completion.fence.deployment == run.deployment
        && completion.commit == format!("local:{}", completion.fence.attempt)
        && run.tasks.iter().any(|task| {
            &task.receipt.completion == completion
                && matches!(task.attempts.as_slice(), [(id, status)]
                    if id == &completion.fence.attempt && status == "accepted success")
        })
}

fn succeeded(row: &TaskSnapshot, named_producer: Option<&str>) -> bool {
    if let Some(producer) = named_producer {
        return if row.name == producer {
            matches!(row.state, TaskState::StockNamedSucceeded { .. })
        } else {
            matches!(&row.state, TaskState::Succeeded { bundle, .. } if bundle.is_inline_ordinary())
        };
    }
    matches!(
        row.state,
        TaskState::Succeeded { .. } | TaskState::ObjectSucceeded { .. }
    )
}

fn accepted(
    tx: &Connection,
    deployment: &Deployment,
    id: &InvocationId,
    named: Option<&StockNamed>,
) -> Result<Completion> {
    let named_producer = named.is_some_and(|plan| plan.is_producer(id));
    let named_consumer = named.is_some() && !named_producer;
    let commit: String = tx
        .query_row(
            "SELECT a.commit_id
             FROM accepted a JOIN invocation i USING (run, revision, task, epoch)
             JOIN outcome_outbox o USING (commit_id)
             JOIN attempt t USING (run, revision, task, epoch)
             WHERE (a.run, a.revision, a.task) = (?1, ?2, ?3)
               AND i.state = 'accepted' AND t.state = 'accepted'
               AND a.epoch = 1 AND a.succeeded = 1 AND a.bundled = 1
               AND a.captured = 0 AND a.consumption IS NULL AND a.reconciled = 0
               AND (a.named_input IS NOT NULL) = ?4 AND a.named_bundle = ?5
               AND (NOT (?4 OR ?5) OR (a.commit_id = 'local:' || t.id
                   AND t.dispatch_gate IS NULL
                   AND t.named_input IS NULL AND t.deadline > 0))
               AND a.cutoff_accepted_at_ms IS NULL
               AND i.origin_required = 0 AND i.executable_origin IS NULL",
            params![id.run, id.revision, id.task, named_consumer, named_producer],
            |r| r.get(0),
        )
        .optional()?
        .ok_or(Rejection::Conflict)?;
    Ok(lookup(tx, &deployment.namespace, &commit)?
        .ok_or(CommandError::Format)?
        .completion)
}
