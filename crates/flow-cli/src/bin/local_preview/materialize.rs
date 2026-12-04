//! Explicit required outputs over the native scoped publication commands.

use super::{
    Args, Backend, Error, MAX_ARTIFACT_BYTES, Mode, Plan, Result, SocketEndpoint, accept_return,
    child, store,
    wire::{AttemptReply, Request, Scalar, Task, WireValue},
    write_response,
};
use flow_model::{
    native_task::{Admission, Completion, InvocationId, OutcomeStatus, Receipt, TaskCommands},
    result_bundle::ResultBundle,
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{
        SqliteTaskStore,
        local_preview::{NAMESPACE, failed_outcome, valid_preview_asset_key},
        preview_materialization::{PreviewMaterialization, PreviewMaterializationReport},
    },
};
use flow_store_postgres::PostgresTasks;
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    io,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

pub(super) fn run(args: impl Iterator<Item = OsString>) -> Result<u8> {
    #[cfg(feature = "sqlite-semantic-yield-candidate")]
    let (args, semantic_yield) = {
        let mut args = args.peekable();
        let opted_in = args
            .next_if(|arg| arg == "--semantic-yield-candidate")
            .is_some();
        (args, opted_in)
    };
    let Args::Execute {
        mode: Mode::Run,
        backend,
        artifact_root,
        python,
        workers: 1,
        stop_after_attempt: false,
        environment: None,
    } = Args::parse(std::iter::once(OsString::from("run")).chain(args))?
    else {
        return Err(Error::Usage);
    };
    let plan = Plan::read_materialization(io::stdin().lock())?;
    let (prerequisites, task, followers) = materialization_order(&plan)?;
    #[cfg(feature = "sqlite-semantic-yield-candidate")]
    validate_semantic_yield(&backend, &plan, task, &prerequisites, semantic_yield)?;
    if plan.completed_empty {
        if artifact_root.is_some() {
            return Err(Error::Contract);
        }
        child::verify_declarations(&python, &plan)?;
        let publication = PreviewMaterialization::new_completed_empty(
            &task.name,
            &plan.digest()?,
            &task.assets[0],
        )?;
        let completion = match &backend {
            Backend::Sqlite(db) => {
                store::require_fresh_sqlite(db)?;
                let mut store = store::initialize_sqlite(db)?;
                store.submit_preview_materialization(&publication)?;
                execute_completed_empty(store, &publication, &plan, &python)?
            }
            Backend::Postgres => {
                let endpoint = SocketEndpoint::from_env()?;
                PostgresTasks::require_fresh_preview_materialization(&mut endpoint.connect(true)?)?;
                let store = PostgresTasks::initialize_preview_materialization(
                    endpoint.connect(false)?,
                    &publication,
                )?;
                execute_completed_empty(store, &publication, &plan, &python)?
            }
        };
        let report =
            inspect_backend(&backend, publication.asset()).map_err(|_| Error::Materialization)?;
        let succeeded = completion.status == OutcomeStatus::Succeeded;
        if report.task != task.name
            || report.asset != publication.asset()
            || report.status != if succeeded { "succeeded" } else { "failed" }
            || report.selection.is_some()
            || report.materialization.is_some()
            || report.materializations.is_some()
            || report.mixed_outputs.is_some()
            || report
                .completed_empty
                .as_ref()
                .map(|row| row.commit.as_str())
                != succeeded.then_some(completion.commit.as_str())
        {
            return Err(Error::Materialization);
        }
        write_response(&report)?;
        return Ok(u8::from(!succeeded));
    }
    let root = artifact_root.ok_or(Error::Usage)?;
    let two_roots = (prerequisites.len() == 2).then(|| {
        prerequisites
            .iter()
            .map(|root| root.name.clone())
            .collect::<Vec<_>>()
    });
    let artifact_input = task.inputs.len() == 1;
    let prerequisite = prerequisites.first().copied();
    let inputs = Prerequisites {
        tasks: &prerequisites,
        artifact_input,
    };
    child::verify_declarations(&python, &plan)?;
    let revision = plan.digest()?;
    let publication = if let Some(empty_asset) = &plan.empty_asset {
        PreviewMaterialization::new_mixed(&task.name, &revision, &task.assets, empty_asset)?
    } else if let Some(requested) = selected_assets(&plan) {
        PreviewMaterialization::new_subset_batch(&task.name, &revision, &task.assets, requested)?
    } else {
        PreviewMaterialization::new_batch(&task.name, &revision, &task.assets)?
    };
    let bindings = followers
        .iter()
        .map(|task| (task.name.clone(), task.predecessors()))
        .collect::<Vec<_>>();
    let (completion, downstream) = match &backend {
        Backend::Sqlite(db) => {
            store::require_fresh_sqlite(db)?;
            let cas = initialize_cas(&root)?;
            let mut store = store::initialize_sqlite(db)?;
            if let Some(roots) = &two_roots {
                store.submit_preview_two_scalar_materialization_dag(
                    &publication,
                    roots,
                    &bindings,
                )?;
            } else if artifact_input {
                let prerequisite = prerequisite.ok_or(Error::Contract)?;
                store.submit_preview_artifact_input_materialization_dag(
                    &publication,
                    &prerequisite.name,
                    &bindings,
                )?;
            } else if let Some(prerequisite) = prerequisite {
                store.submit_preview_gated_materialization_dag(
                    &publication,
                    &prerequisite.name,
                    &bindings,
                )?;
            } else if followers.is_empty() {
                store.submit_preview_materialization(&publication)?;
            } else {
                store.submit_preview_materialization_dag(&publication, &bindings)?;
            }
            execute(
                store,
                &publication,
                inputs,
                &followers,
                &cas,
                &plan,
                &python,
            )?
        }
        Backend::Postgres => {
            let endpoint = SocketEndpoint::from_env()?;
            PostgresTasks::require_fresh_preview_materialization(&mut endpoint.connect(true)?)?;
            let cas = initialize_cas(&root)?;
            let client = endpoint.connect(false)?;
            let store = if let Some(roots) = &two_roots {
                PostgresTasks::initialize_preview_two_scalar_materialization_dag(
                    client,
                    &publication,
                    roots,
                    &bindings,
                )?
            } else if artifact_input {
                let prerequisite = prerequisite.ok_or(Error::Contract)?;
                PostgresTasks::initialize_preview_artifact_input_materialization_dag(
                    client,
                    &publication,
                    &prerequisite.name,
                    &bindings,
                )?
            } else if let Some(prerequisite) = prerequisite {
                PostgresTasks::initialize_preview_gated_materialization_dag(
                    client,
                    &publication,
                    &prerequisite.name,
                    &bindings,
                )?
            } else if followers.is_empty() {
                PostgresTasks::initialize_preview_materialization(client, &publication)?
            } else {
                PostgresTasks::initialize_preview_materialization_dag(
                    client,
                    &publication,
                    &bindings,
                )?
            };
            execute(
                store,
                &publication,
                inputs,
                &followers,
                &cas,
                &plan,
                &python,
            )?
        }
    };
    let accepted_commit = completion
        .as_ref()
        .filter(|row| row.status == OutcomeStatus::Succeeded)
        .map(|row| row.commit.as_str());
    let succeeded = accepted_commit.is_some();
    let expected_status = if succeeded {
        "succeeded"
    } else if completion.is_some() {
        "failed"
    } else {
        "pending"
    };
    let asset = publication.asset();
    let report = inspect_backend(&backend, asset).map_err(|_| Error::Materialization)?;
    if report.task != task.name
        || report.asset != asset
        || report.status != expected_status
        || report.selection.as_ref() != publication.selection()
        || report.completed_empty.is_some()
        || !match (
            &report.materialization,
            &report.materializations,
            &report.mixed_outputs,
        ) {
            (None, None, Some(rows)) => publication.mixed_empty_asset().is_some_and(|empty| {
                let materialized = publication
                    .assets()
                    .iter()
                    .find(|key| key.as_str() != empty);
                succeeded
                    && rows.materialized.len() == 1
                    && rows.completed_empty.len() == 1
                    && materialized
                        .and_then(|key| rows.materialized.get(key))
                        .map(|row| row.commit.as_str())
                        == accepted_commit
                    && rows
                        .completed_empty
                        .get(empty)
                        .map(|row| row.commit.as_str())
                        == accepted_commit
            }),
            (None, None, None) => !succeeded,
            (Some(row), None, None) => {
                publication.mixed_empty_asset().is_none()
                    && publication.assets().len() == 1
                    && Some(row.commit.as_str()) == accepted_commit
            }
            (None, Some(rows), None) => {
                publication.mixed_empty_asset().is_none()
                    && succeeded
                    && publication.assets().len() > 1
                    && rows.keys().eq(publication.assets())
                    && rows
                        .values()
                        .all(|row| Some(row.commit.as_str()) == accepted_commit)
            }
            _ => false,
        }
    {
        return Err(Error::Materialization);
    }
    let complete = succeeded && downstream.values().all(FollowerOutcome::succeeded);
    if downstream.is_empty() {
        write_response(&report)?;
    } else {
        write_response(&DagReport {
            version: 1,
            producer: report,
            downstream,
        })?;
    }
    Ok(u8::from(!complete))
}

#[cfg(feature = "sqlite-semantic-yield-candidate")]
fn validate_semantic_yield(
    backend: &Backend,
    plan: &Plan,
    producer: &Task,
    prerequisites: &[&Task],
    opted_in: bool,
) -> Result<()> {
    let declared = plan
        .tasks
        .iter()
        .filter(|task| task.semantic_yield.is_some());
    if opted_in {
        if !matches!(backend, Backend::Sqlite(_))
            || !plan.artifacts
            || plan.completed_empty
            || plan.empty_asset.is_some()
            || selected_assets(plan).is_some()
            || !prerequisites.is_empty()
            || !(2..=4).contains(&producer.assets.len())
            || !declared.map(|task| &task.name).eq([&producer.name])
        {
            return Err(Error::Contract);
        }
    } else if declared.count() != 0 {
        return Err(Error::Contract);
    }
    Ok(())
}

type MaterializationOrder<'a> = (Vec<&'a Task>, &'a Task, Vec<&'a Task>);

fn execute_completed_empty<S: MaterializationStore>(
    mut store: S,
    publication: &PreviewMaterialization,
    plan: &Plan,
    python: &Path,
) -> Result<Completion>
where
    Error: From<S::Error>,
{
    let worker = store.register_worker("local-materializer")?;
    let id = &publication.invocation.id;
    let started = Instant::now();
    let claim = store
        .claim_materialization(id, &worker)?
        .ok_or(Error::Materialization)?;
    if claim.invocation != publication.invocation
        || &claim.fence.invocation != id
        || !claim.predecessors.is_empty()
    {
        return Err(Error::Materialization);
    }
    let request = Request {
        version: 1,
        source: &plan.source,
        task: &id.task,
        inputs: BTreeMap::new(),
        object_io: None,
        artifacts: false,
        materialization_assets: &[],
        requested_asset: None,
        requested_assets: None,
        completed_empty: true,
        empty_asset: None,
    };
    let bundle = match child::run(python, &request, started, claim.lease_until_ms) {
        Ok(AttemptReply::CompletedEmpty) => Some(publication.completed_empty_bundle()?),
        Ok(AttemptReply::Failed) => None,
        _ => {
            store.hold_completed_empty(&claim.fence)?;
            return Err(Error::Materialization);
        }
    };
    let completion = Completion {
        commit: format!("local:{}", claim.fence.attempt),
        fence: claim.fence,
        status: if bundle.is_some() {
            OutcomeStatus::Succeeded
        } else {
            OutcomeStatus::Failed
        },
        outcome: bundle
            .as_ref()
            .map_or_else(failed_outcome, ResultBundle::outcome_digest),
    };
    let receipt = if let Some(bundle) = &bundle {
        store.accept_completed_empty(&completion, bundle)?
    } else {
        store.complete(&completion)?
    };
    if receipt.completion != completion {
        return Err(Error::Materialization);
    }
    Ok(completion)
}

fn selected_assets(plan: &Plan) -> Option<&[String]> {
    plan.requested_assets
        .as_ref()
        .map(|pair| pair.as_slice())
        .or_else(|| plan.requested_asset.as_ref().map(std::slice::from_ref))
}

fn materialization_order(plan: &Plan) -> Result<MaterializationOrder<'_>> {
    if plan.placement.is_some()
        || plan.repair_source.is_some()
        || plan.tasks.len() > 4
        || plan.tasks.iter().any(|task| task.retry.is_some())
    {
        return Err(Error::Contract);
    }
    if plan.completed_empty {
        let [producer] = plan.tasks.as_slice() else {
            return Err(Error::Contract);
        };
        if plan.artifacts
            || plan.empty_asset.is_some()
            || selected_assets(plan).is_some()
            || producer.subsettable
            || producer.assets.len() != 1
            || !producer.inputs.is_empty()
            || !producer.after.is_empty()
        {
            return Err(Error::Contract);
        }
        return Ok((vec![], producer, vec![]));
    }
    if !plan.artifacts {
        return Err(Error::Contract);
    }
    if let Some(empty) = &plan.empty_asset {
        let [producer] = plan.tasks.as_slice() else {
            return Err(Error::Contract);
        };
        if selected_assets(plan).is_some()
            || producer.subsettable
            || producer.assets.len() != 2
            || !producer.assets.contains(empty)
            || !producer.inputs.is_empty()
            || !producer.after.is_empty()
        {
            return Err(Error::Contract);
        }
        return Ok((vec![], producer, vec![]));
    }
    if let Some(requested) = selected_assets(plan) {
        let [producer] = plan.tasks.as_slice() else {
            return Err(Error::Contract);
        };
        if !producer.subsettable
            || producer.assets.len() <= requested.len()
            || producer.assets.len() > 4
            || !requested.iter().all(|key| producer.assets.contains(key))
            || !producer.inputs.is_empty()
            || !producer.after.is_empty()
        {
            return Err(Error::Contract);
        }
        return Ok((vec![], producer, vec![]));
    }
    if plan.tasks.iter().any(|task| task.subsettable) {
        return Err(Error::Contract);
    }
    let order = plan.topological()?;
    let index = order
        .iter()
        .position(|task| !task.assets.is_empty())
        .ok_or(Error::Contract)?;
    let producer = order[index];
    let prerequisites = &order[..index];
    match prerequisites {
        [] if producer.after.is_empty() && producer.inputs.is_empty() => (),
        [task]
            if task.after.is_empty()
                && task.inputs.is_empty()
                && (producer.inputs.is_empty() && producer.after == [task.name.as_str()]
                    || producer.after.is_empty()
                        && producer
                            .inputs
                            .values()
                            .map(String::as_str)
                            .eq([task.name.as_str()])) => {}
        [first, second]
            if [first, second]
                .iter()
                .all(|root| root.after.is_empty() && root.inputs.is_empty())
                && producer.after.is_empty()
                && producer.inputs.len() == 2
                && producer.inputs.values().collect::<BTreeSet<_>>()
                    == BTreeSet::from([&first.name, &second.name]) => {}
        _ => return Err(Error::Contract),
    };
    if producer.assets.len() > 4 {
        return Err(Error::Contract);
    }
    let mut downstream = BTreeSet::from([producer.name.as_str()]);
    let followers = &order[index + 1..];
    for task in followers {
        if !task.assets.is_empty()
            || !task.inputs.is_empty()
            || !task
                .after
                .iter()
                .any(|name| downstream.contains(name.as_str()))
        {
            return Err(Error::Contract);
        }
        downstream.insert(&task.name);
    }
    Ok((prerequisites.to_vec(), producer, followers.to_vec()))
}

#[derive(Serialize)]
struct DagReport {
    version: u8,
    producer: PreviewMaterializationReport,
    downstream: BTreeMap<String, FollowerOutcome>,
}

#[derive(Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum FollowerOutcome {
    Succeeded {
        value: Scalar,
    },
    #[serde(rename = "succeeded")]
    Artifact {
        artifact: serde_json::Value,
    },
    Failed,
    Blocked,
}

impl FollowerOutcome {
    fn succeeded(&self) -> bool {
        matches!(self, Self::Succeeded { .. } | Self::Artifact { .. })
    }
}

type MaterializationOutcome = (Option<Completion>, BTreeMap<String, FollowerOutcome>);

struct Prerequisites<'a> {
    tasks: &'a [&'a Task],
    artifact_input: bool,
}

fn execute<S: MaterializationStore>(
    mut store: S,
    publication: &PreviewMaterialization,
    prerequisites: Prerequisites<'_>,
    followers: &[&Task],
    cas: &LocalArtifacts,
    plan: &Plan,
    python: &Path,
) -> Result<MaterializationOutcome>
where
    Error: From<S::Error>,
{
    let worker = store.register_worker("local-materializer")?;
    let mut successes = BTreeSet::new();
    let mut outcomes = BTreeMap::new();
    let artifact_input = prerequisites.artifact_input;
    for task in prerequisites.tasks {
        let outcome = run_ordinary(
            &mut store,
            &worker,
            publication,
            task,
            plan,
            python,
            artifact_input.then_some(cas),
        )?;
        if outcome.succeeded() {
            successes.insert(task.name.as_str());
        }
        outcomes.insert(task.name.clone(), outcome);
    }
    let completion = if prerequisites
        .tasks
        .iter()
        .all(|task| successes.contains(task.name.as_str()))
    {
        Some(publish(
            &mut store,
            &worker,
            publication,
            cas,
            plan,
            python,
            artifact_input,
        )?)
    } else {
        None
    };
    if completion
        .as_ref()
        .is_some_and(|row| row.status == OutcomeStatus::Succeeded)
    {
        successes.insert(publication.invocation.id.task.as_str());
    }
    for task in followers {
        let predecessors = task.predecessors();
        let outcome = if predecessors
            .iter()
            .all(|task| successes.contains(task.as_str()))
        {
            let outcome = run_ordinary(&mut store, &worker, publication, task, plan, python, None)?;
            if outcome.succeeded() {
                successes.insert(&task.name);
            }
            outcome
        } else {
            FollowerOutcome::Blocked
        };
        outcomes.insert(task.name.clone(), outcome);
    }
    Ok((completion, outcomes))
}

fn run_ordinary<S: MaterializationStore>(
    store: &mut S,
    worker: &str,
    publication: &PreviewMaterialization,
    task: &Task,
    plan: &Plan,
    python: &Path,
    cas: Option<&LocalArtifacts>,
) -> Result<FollowerOutcome>
where
    Error: From<S::Error>,
{
    let predecessors = task.predecessors();
    let invocation = if cas.is_some() {
        publication.artifact_prerequisite(&task.name)
    } else {
        publication.follower(&task.name)
    };
    let started = Instant::now();
    let claim = store
        .claim_materialization(&invocation.id, worker)?
        .ok_or(Error::Materialization)?;
    if claim.invocation != invocation
        || claim.fence.invocation != invocation.id
        || !claim
            .predecessors
            .iter()
            .map(|evidence| &evidence.task)
            .eq(&predecessors)
    {
        return Err(Error::Materialization);
    }
    let request = Request {
        version: 1,
        source: &plan.source,
        task: &task.name,
        inputs: BTreeMap::new(),
        object_io: None,
        artifacts: cas.is_some(),
        materialization_assets: &[],
        requested_asset: None,
        requested_assets: None,
        completed_empty: false,
        empty_asset: None,
    };
    let value = match child::run(python, &request, started, claim.lease_until_ms) {
        Ok(AttemptReply::Succeeded(value)) => Some(value),
        Ok(AttemptReply::Failed) => None,
        _ => {
            store.cancel(&invocation.id)?;
            return Err(Error::Materialization);
        }
    };
    let scalar = match value.as_ref() {
        Some(WireValue::Scalar(value)) => Some(*value),
        _ => None,
    };
    let artifact = accept_return(store, &claim, value, cas, started)?;
    Ok(match (scalar, artifact) {
        (Some(value), None) => FollowerOutcome::Succeeded { value },
        (None, Some(artifact)) => FollowerOutcome::Artifact {
            artifact: artifact.to_value(),
        },
        (None, None) => FollowerOutcome::Failed,
        _ => return Err(Error::Materialization),
    })
}

fn initialize_cas(root: &Path) -> Result<LocalArtifacts> {
    LocalArtifacts::initialize(root, NAMESPACE).map_err(|_| Error::Artifact)
}

trait MaterializationStore: store::PreviewStore {
    fn hold_mixed(&mut self, fence: &flow_model::native_task::Fence) -> Result<()>;
    fn accept_mixed(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        cas: &LocalArtifacts,
        deadline: Instant,
    ) -> Result<Receipt>;
    fn hold_completed_empty(&mut self, fence: &flow_model::native_task::Fence) -> Result<()>;
    fn accept_completed_empty(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
    ) -> Result<Receipt>;
    fn claim_materialization(
        &mut self,
        id: &InvocationId,
        worker: &str,
    ) -> Result<Option<Admission>>;
    fn accept_local(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        cas: &LocalArtifacts,
        deadline: Instant,
    ) -> Result<Receipt>;
}

macro_rules! materialization_store {
    ($store:ty, $claim:ident) => {
        impl MaterializationStore for $store {
            fn hold_mixed(&mut self, fence: &flow_model::native_task::Fence) -> Result<()> {
                Ok(self.hold_preview_mixed(fence)?)
            }
            fn accept_mixed(
                &mut self,
                completion: &Completion,
                bundle: &ResultBundle,
                cas: &LocalArtifacts,
                deadline: Instant,
            ) -> Result<Receipt> {
                Ok(self.complete_preview_mixed(
                    completion,
                    bundle,
                    cas,
                    MAX_ARTIFACT_BYTES,
                    deadline,
                )?)
            }
            fn hold_completed_empty(
                &mut self,
                fence: &flow_model::native_task::Fence,
            ) -> Result<()> {
                Ok(self.hold_preview_completed_empty(fence)?)
            }
            fn accept_completed_empty(
                &mut self,
                completion: &Completion,
                bundle: &ResultBundle,
            ) -> Result<Receipt> {
                Ok(self.complete_empty_outputs(completion, bundle)?)
            }
            fn claim_materialization(
                &mut self,
                id: &InvocationId,
                worker: &str,
            ) -> Result<Option<Admission>> {
                self.$claim(id, worker, child::LEASE_MS)
                    .map_err(|_| Error::Materialization)
            }
            fn accept_local(
                &mut self,
                completion: &Completion,
                bundle: &ResultBundle,
                cas: &LocalArtifacts,
                deadline: Instant,
            ) -> Result<Receipt> {
                self.complete_local_materializations(
                    completion,
                    bundle,
                    cas,
                    MAX_ARTIFACT_BYTES,
                    deadline,
                )
                .map_err(|_| Error::Materialization)
            }
        }
    };
}
materialization_store!(SqliteTaskStore, claim);
materialization_store!(PostgresTasks, claim_preview_materialization);

fn publish<S: MaterializationStore>(
    store: &mut S,
    worker: &str,
    publication: &PreviewMaterialization,
    cas: &LocalArtifacts,
    plan: &Plan,
    python: &Path,
    artifact_input: bool,
) -> Result<Completion>
where
    Error: From<S::Error>,
{
    let task = plan
        .tasks
        .iter()
        .find(|task| task.name == publication.invocation.id.task)
        .ok_or(Error::Contract)?;
    let predecessors = task.predecessors();
    let started = Instant::now();
    let claim = store
        .claim_materialization(&publication.invocation.id, worker)?
        .ok_or(Error::Materialization)?;
    if claim.invocation != publication.invocation
        || claim.fence.invocation != publication.invocation.id
        || !claim
            .predecessors
            .iter()
            .map(|row| &row.task)
            .eq(&predecessors)
    {
        return Err(Error::Materialization);
    }
    let mut inputs = BTreeMap::new();
    for (parameter, upstream) in &task.inputs {
        // Resolve the admitted receipt, not the prerequisite's in-memory return.
        let input = (|| {
            let evidence = claim
                .predecessors
                .iter()
                .find(|row| &row.task == upstream)
                .ok_or(Error::Materialization)?;
            super::verify_predecessor(store, &claim, evidence, false)?;
            let bundle = super::predecessor_bundle(store, evidence)?;
            if artifact_input && let Some(reference) = super::preview_artifact(&bundle) {
                super::read_artifact(Some(cas), reference, started + Duration::from_secs(30))
            } else {
                Ok(WireValue::Scalar(Scalar::from_bundle(&bundle)?))
            }
        })();
        let value = match input {
            Ok(value) => value,
            Err(error) => {
                store.cancel(&publication.invocation.id)?;
                return Err(error);
            }
        };
        inputs.insert(parameter.as_str(), value);
    }
    let request = Request {
        version: 1,
        source: &plan.source,
        task: &publication.invocation.id.task,
        inputs,
        object_io: None,
        artifacts: true,
        materialization_assets: if publication.selection().is_none()
            && publication.assets().len() > 1
        {
            publication.assets()
        } else {
            &[]
        },
        requested_asset: publication
            .selection()
            .filter(|_| publication.assets().len() == 1)
            .map(|_| publication.asset()),
        requested_assets: publication
            .selection()
            .filter(|_| publication.assets().len() == 2)
            .map(|_| publication.assets()),
        completed_empty: false,
        empty_asset: publication.mixed_empty_asset(),
    };
    let bytes = match child::run(python, &request, started, claim.lease_until_ms) {
        Ok(AttemptReply::Succeeded(WireValue::Bytes(bytes))) => Some(BTreeMap::from([(
            publication.assets()[0].clone(),
            bytes.into_bytes(),
        )])),
        Ok(AttemptReply::Materialized(outputs)) => Some(outputs),
        Ok(AttemptReply::Mixed { asset, bytes, .. }) => {
            Some(BTreeMap::from([(asset, bytes.into_bytes())]))
        }
        Ok(AttemptReply::Succeeded(WireValue::Scalar(_)) | AttemptReply::Failed) => None,
        _ => {
            // No retry route: cancellation fences acceptance and retains the
            // scope without claiming that the task stopped.
            if publication.mixed_empty_asset().is_some() {
                store.hold_mixed(&claim.fence)?;
            } else {
                store
                    .cancel(&publication.invocation.id)
                    .map_err(|_| Error::Materialization)?;
            }
            return Err(Error::Materialization);
        }
    };
    let commit = format!("local:{}", claim.fence.attempt);
    let deadline = started + Duration::from_secs(30);
    let bundle = bytes
        .map(|outputs| {
            // The worker wire validates every key and the aggregate before
            // installing anything. A failed install can leave an orphan, but
            // no reference reaches acceptance until every install succeeds.
            let references: BTreeMap<_, _> = outputs
                .into_iter()
                .map(|(asset, bytes)| {
                    cas.install(bytes.as_slice(), MAX_ARTIFACT_BYTES, deadline)
                        .map(|reference| (asset, reference))
                        .map_err(|_| Error::Materialization)
                })
                .collect::<Result<_>>()?;
            if publication.mixed_empty_asset().is_some() {
                if references.len() != 1 {
                    return Err(Error::Materialization);
                }
                publication.mixed_bundle(
                    references
                        .into_values()
                        .next()
                        .ok_or(Error::Materialization)?,
                )
            } else {
                publication.bundle_batch(references)
            }
            .map_err(|_| Error::Materialization)
        })
        .transpose()?;
    let completion = Completion {
        fence: claim.fence,
        commit,
        status: if bundle.is_some() {
            OutcomeStatus::Succeeded
        } else {
            OutcomeStatus::Failed
        },
        outcome: bundle
            .as_ref()
            .map_or_else(failed_outcome, ResultBundle::outcome_digest),
    };
    let receipt = match &bundle {
        Some(bundle) if publication.mixed_empty_asset().is_some() => {
            store.accept_mixed(&completion, bundle, cas, deadline)
        }
        Some(bundle) => store.accept_local(&completion, bundle, cas, deadline),
        None => store
            .complete(&completion)
            .map_err(|_| Error::Materialization),
    }?;
    if receipt.completion != completion {
        return Err(Error::Materialization);
    }
    Ok(completion)
}

fn inspect_args(mut args: impl Iterator<Item = OsString>) -> Result<(String, Backend)> {
    let asset = args
        .next()
        .and_then(|value| value.into_string().ok())
        .filter(|asset| valid_preview_asset_key(asset))
        .ok_or(Error::Usage)?;
    let backend = match args.next().as_deref().and_then(|value| value.to_str()) {
        Some("--db") => Backend::Sqlite(
            args.next()
                .filter(|value| !value.is_empty() && !value.as_encoded_bytes().starts_with(b"--"))
                .map(PathBuf::from)
                .ok_or(Error::Usage)?,
        ),
        Some("--postgres") => Backend::Postgres,
        _ => return Err(Error::Usage),
    };
    if args.next().is_some() {
        return Err(Error::Usage);
    }
    Ok((asset, backend))
}

pub(super) fn inspect(args: impl Iterator<Item = OsString>) -> Result<u8> {
    let (asset, backend) = inspect_args(args)?;
    let report = inspect_backend(&backend, &asset)?;
    write_response(&report)?;
    Ok(0)
}

fn inspect_backend(backend: &Backend, asset: &str) -> Result<PreviewMaterializationReport> {
    match backend {
        Backend::Sqlite(db) => {
            Ok(store::open_sqlite_read_only(db)?.inspect_preview_materialization(asset)?)
        }
        Backend::Postgres => Ok(PostgresTasks::inspect_preview_materialization(
            &mut SocketEndpoint::from_env()?.connect(true)?,
            asset,
        )?),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "sqlite-semantic-yield-candidate")]
    #[test]
    fn semantic_yield_opt_in_pins_plan_and_output_bindings() {
        let parse =
            |value: &serde_json::Value| Plan::read_materialization(value.to_string().as_bytes());
        let mut raw = serde_json::json!({
            "version": 1, "source": "same exact source in both plans", "artifacts": true,
            "tasks": [{"name": "producer", "inputs": {}, "assets": ["ns:b", "ns:a"]}],
        });
        let ordinary = parse(&raw).unwrap();
        raw["tasks"][0]["semantic_yield"] = serde_json::json!("bytes_v1");
        let opted_in = parse(&raw).unwrap();
        assert!(Plan::read(raw.to_string().as_bytes()).is_err());
        let publication = |plan: &Plan| {
            PreviewMaterialization::new_batch(
                "producer",
                &plan.digest().unwrap(),
                &plan.tasks[0].assets,
            )
            .unwrap()
        };
        let original = publication(&ordinary).invocation;
        let candidate = publication(&opted_in).invocation;
        assert_ne!(original.id, candidate.id);
        assert_eq!(candidate.definition, opted_in.digest().unwrap());
        assert_ne!(original.output_contract, candidate.output_contract);
        for invalid in [
            serde_json::Value::Null,
            serde_json::json!(true),
            serde_json::json!("other"),
        ] {
            raw["tasks"][0]["semantic_yield"] = invalid;
            assert!(parse(&raw).is_err());
        }
    }

    #[test]
    fn artifact_prerequisite_success_contains_metadata_not_a_scalar_value() {
        let artifact = serde_json::json!({"format": "artifact-ref-v1"});
        let outcome = FollowerOutcome::Artifact {
            artifact: artifact.clone(),
        };
        assert!(outcome.succeeded());
        assert_eq!(
            serde_json::to_value(outcome).unwrap(),
            serde_json::json!({"status": "succeeded", "artifact": artifact}),
        );
    }

    #[test]
    fn all_control_paths_start_at_the_producer() {
        let parse = |tasks: &str| {
            Plan::read(
                format!(r#"{{"version":1,"source":"...","artifacts":true,"tasks":[{tasks}]}}"#)
                    .as_bytes(),
            )
            .unwrap()
        };
        let producer = r#"{"name":"z_root","inputs":{},"assets":["ns:key"]}"#;
        let first = r#"{"name":"b","inputs":{},"after":["z_root"]}"#;
        let next = r#"{"name":"a","inputs":{},"after":["b"]}"#;
        let plan = parse(&format!("{next},{producer},{first}"));
        let (prerequisite, root, followers) = materialization_order(&plan).unwrap();
        assert!(prerequisite.is_empty());
        assert_eq!(root.name, "z_root");
        assert!(
            followers
                .iter()
                .map(|task| task.name.as_str())
                .eq(["b", "a"])
        );
        for excluded in [
            r#"{"name":"a","inputs":{}}"#,
            r#"{"name":"a","inputs":{"arg":"z_root"}}"#,
            r#"{"name":"a","inputs":{},"after":["z_root"],"assets":["ns:other"]}"#,
            r#"{"name":"a","inputs":{},"after":["a"]}"#,
        ] {
            assert!(materialization_order(&parse(&format!("{producer},{excluded}"))).is_err());
        }
        let prerequisite = r#"{"name":"p","inputs":{}}"#;
        let gated = r#"{"name":"z_root","inputs":{},"assets":["ns:key"],"after":["p"]}"#;
        let plan = parse(&format!("{first},{gated},{prerequisite}"));
        let (gate, root, followers) = materialization_order(&plan).unwrap();
        assert_eq!(gate[0].name, "p");
        assert_eq!(root.name, "z_root");
        assert_eq!(followers[0].name, "b");
        let bypass = r#"{"name":"a","inputs":{},"after":["p"]}"#;
        assert!(
            materialization_order(&parse(&format!("{gated},{prerequisite},{bypass}"))).is_err()
        );
        let scalar = r#"{"name":"z_root","inputs":{"value":"p"},"assets":["ns:key"]}"#;
        let plan = parse(&format!("{first},{scalar},{prerequisite}"));
        let (gate, producer, followers) = materialization_order(&plan).unwrap();
        assert_eq!(gate[0].name, "p");
        assert_eq!(producer.inputs["value"], "p");
        assert_eq!(followers[0].name, "b");
        let batch = r#"{"name":"z_root","inputs":{"value":"p"},"assets":["ns:key","ns:extra"]}"#;
        let plan = parse(&format!("{first},{batch},{prerequisite}"));
        let (gate, producer, followers) = materialization_order(&plan).unwrap();
        assert_eq!(gate[0].name, "p");
        assert_eq!(producer.inputs["value"], "p");
        assert_eq!(producer.assets, ["ns:extra", "ns:key"]);
        assert_eq!(followers[0].name, "b");
        let second_root = r#"{"name":"q","inputs":{}}"#;
        let two = r#"{"name":"z_root","inputs":{"a":"q","b":"p"},"assets":["ns:key","ns:extra"]}"#;
        let plan = parse(&format!("{first},{two},{second_root},{prerequisite}"));
        let (gate, producer, followers) = materialization_order(&plan).unwrap();
        assert!(gate.iter().map(|task| task.name.as_str()).eq(["p", "q"]));
        assert_eq!(producer.inputs["a"], "q");
        assert_eq!(followers[0].name, "b");
        for excluded in [
            r#"{"name":"z_root","inputs":{"value":"p"},"after":["p"],"assets":["ns:key"]}"#,
            r#"{"name":"z_root","inputs":{"a":"p","b":"p"},"assets":["ns:key"]}"#,
        ] {
            assert!(materialization_order(&parse(&format!("{excluded},{prerequisite}"))).is_err());
        }
    }

    #[test]
    fn subset_authority_is_materialization_only_and_pins_the_selected_key() {
        let raw = serde_json::json!({
            "version": 1, "source": "...", "artifacts": true,
            "requested_asset": "ns:z",
            "tasks": [{"name": "produce", "inputs": {}, "assets": ["ns:z", "ns:a"],
                       "subsettable": true}],
        });
        let parse = |raw: &serde_json::Value| {
            Plan::read_materialization(serde_json::to_vec(raw).unwrap().as_slice()).unwrap()
        };
        assert!(Plan::read(raw.to_string().as_bytes()).is_err());
        let plan = parse(&raw);
        let (roots, producer, followers) = materialization_order(&plan).unwrap();
        assert!(roots.is_empty() && followers.is_empty());
        assert_eq!(producer.assets, ["ns:a", "ns:z"]);
        let mut other = raw.clone();
        other["requested_asset"] = "ns:a".into();
        assert_ne!(plan.digest().unwrap(), parse(&other).digest().unwrap());
        other["requested_asset"] = "ns:missing".into();
        assert!(materialization_order(&parse(&other)).is_err());
        other.as_object_mut().unwrap().remove("requested_asset");
        assert!(materialization_order(&parse(&other)).is_err());
        assert!(Plan::read(other.to_string().as_bytes()).is_err());
        other = raw.clone();
        other["tasks"][0]["subsettable"] = false.into();
        assert!(materialization_order(&parse(&other)).is_err());
        other = raw;
        other["tasks"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({
                "name": "follow", "inputs": {}, "after": ["produce"],
            }));
        assert!(materialization_order(&parse(&other)).is_err());
    }

    #[test]
    fn mixed_output_pin_requires_one_standalone_producer_and_exact_declared_keys() {
        let raw = serde_json::json!({
            "version": 1, "source": "...", "artifacts": true, "empty_asset": "ns:b",
            "tasks": [{"name": "produce", "inputs": {}, "assets": ["ns:a", "ns:b"]}],
        });
        let parse = |value: &serde_json::Value| {
            Plan::read_materialization(value.to_string().as_bytes()).unwrap()
        };
        let plan = parse(&raw);
        assert!(materialization_order(&plan).is_ok());
        assert!(Plan::read(raw.to_string().as_bytes()).is_err());
        let mut other = raw.clone();
        other["empty_asset"] = "ns:a".into();
        assert_ne!(plan.digest().unwrap(), parse(&other).digest().unwrap());
        for (key, invalid) in [
            ("empty_asset", "ns:unknown".into()),
            ("completed_empty", true.into()),
            ("requested_asset", "ns:a".into()),
            ("artifacts", false.into()),
        ] {
            let mut changed = raw.clone();
            changed[key] = invalid;
            assert!(materialization_order(&parse(&changed)).is_err());
        }
        let mut changed = raw;
        changed["tasks"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({
                "name": "follow", "inputs": {}, "after": ["produce"],
            }));
        assert!(materialization_order(&parse(&changed)).is_err());
    }

    #[test]
    fn completed_empty_is_a_standalone_non_artifact_route() {
        let raw = serde_json::json!({
            "version": 1, "source": "...", "completed_empty": true,
            "tasks": [{"name": "produce", "inputs": {}, "assets": ["ns:empty"]}],
        });
        assert!(Plan::read(raw.to_string().as_bytes()).is_err());
        let parse = |value: &serde_json::Value| {
            Plan::read_materialization(value.to_string().as_bytes()).unwrap()
        };
        assert!(materialization_order(&parse(&raw)).is_ok());
        for (key, value) in [
            ("artifacts", true.into()),
            ("requested_asset", "ns:empty".into()),
        ] {
            let mut changed = raw.clone();
            changed[key] = value;
            assert!(materialization_order(&parse(&changed)).is_err());
        }
        let mut changed = raw;
        changed["tasks"][0]["assets"] = serde_json::json!(["ns:empty", "ns:other"]);
        assert!(materialization_order(&parse(&changed)).is_err());
    }

    #[test]
    fn selected_pair_requires_a_canonical_proper_subset() {
        let raw = serde_json::json!({
            "version": 1, "source": "...", "artifacts": true,
            "requested_assets": ["ns:a", "ns:c"],
            "tasks": [{"name": "produce", "inputs": {}, "subsettable": true,
                       "assets": ["ns:a", "ns:b", "ns:c"]}],
        });
        let parse =
            |raw: &serde_json::Value| Plan::read_materialization(raw.to_string().as_bytes());
        let plan = parse(&raw).unwrap();
        assert!(materialization_order(&plan).is_ok());
        assert!(Plan::read(raw.to_string().as_bytes()).is_err());
        let mut changed = raw.clone();
        changed["requested_assets"] = serde_json::json!(["ns:b", "ns:c"]);
        assert_ne!(
            plan.digest().unwrap(),
            parse(&changed).unwrap().digest().unwrap()
        );
        for invalid in [
            serde_json::Value::Null,
            serde_json::json!(["ns:a"]),
            serde_json::json!(["ns:a", "ns:a"]),
            serde_json::json!(["ns:c", "ns:a"]),
        ] {
            changed["requested_assets"] = invalid;
            assert!(parse(&changed).is_err());
        }
        changed = raw.clone();
        changed["requested_asset"] = "ns:a".into();
        assert!(parse(&changed).is_err());
        changed = raw;
        changed["tasks"][0]["assets"] = serde_json::json!(["ns:a", "ns:c"]);
        assert!(materialization_order(&parse(&changed).unwrap()).is_err());
    }

    #[test]
    fn passive_inspection_requires_one_exact_asset_and_backend() {
        let parse = |args: &[&str]| inspect_args(args.iter().copied().map(OsString::from));
        assert!(matches!(
            parse(&["sales:daily/totals", "--postgres"]),
            Ok((_, Backend::Postgres))
        ));
        assert!(matches!(
            parse(&["sales:daily/totals", "--db", "totals.sqlite"]),
            Ok((_, Backend::Sqlite(_)))
        ));
        for args in [
            &["sales:daily/totals"][..],
            &["sales:daily/totals", "--postgres", "--db", "totals.sqlite"],
            &["sales:daily/totals", "--db", "--postgres"],
            &[
                "sales:daily/totals",
                "--postgres",
                "--artifact-root",
                "/cas",
            ],
            &["sales:daily/totals@today", "--postgres"],
        ] {
            assert!(matches!(parse(args), Err(Error::Usage)), "{args:?}");
        }
    }
}
