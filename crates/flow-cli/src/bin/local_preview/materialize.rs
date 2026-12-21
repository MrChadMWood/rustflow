//! Explicit required outputs over the native scoped publication commands.

use super::{
    Args, AttemptResult, Backend, Entry, Error, Graph, MAX_ARTIFACT_BYTES, Mode, ObjectStore,
    OutcomeWriter, Plan, Preparation, Publication, Result, SocketEndpoint, StagedReply, child,
    exchange, finish,
    lease::postgres::{EXCHANGE_BUDGET, ReservedControl},
    placement::PlacedMaterialization,
    prepare_attempt, scalar_postgres, store,
    wire::{AttemptReply, Scalar, Task, WireValue},
    write_response,
};
use flow_model::{
    native_task::{
        Admission, Completion, Fence, Invocation, InvocationId, OutcomeStatus, Receipt,
        TaskCommands,
    },
    result_bundle::{ResultBundle, ReturnValue},
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{
        SqliteTaskStore,
        local_preview::{NAMESPACE, failed_outcome, valid_preview_asset_key},
        preview_materialization::{
            DependentScalarPlan, PreviewMaterialization, PreviewMaterializationReport,
        },
    },
};
use flow_store_postgres::{PostgresTasks, owned_control::Acceptance};
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    io,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

#[path = "materialize/yaml.rs"]
mod yaml;

pub(super) fn run(args: impl Iterator<Item = OsString>) -> Result<u8> {
    let mut args = args.peekable();
    let authored_yaml = args.next_if(|arg| arg == "--asset-yaml-frame").is_some();
    #[cfg(feature = "sqlite-semantic-yield-candidate")]
    let private_opt_in = args
        .next_if(|arg| arg == "--semantic-yield-candidate")
        .is_some();
    let Args::Execute {
        mode: Mode::Run,
        backend,
        artifact_root,
        object_store: None,
        python,
        workers: 1,
        stop_after_attempt: false,
        environment: None,
        expected_incarnation: None,
    } = Args::parse(std::iter::once(OsString::from("run")).chain(args))?
    else {
        return Err(Error::Usage);
    };
    let mut input = io::stdin().lock();
    let yaml_source = authored_yaml
        .then(|| yaml::read_source(&mut input))
        .transpose()?;
    let plan = Plan::read_materialization(input)?;
    let checked_publication = if let Some(source) = yaml_source {
        if !matches!(backend, Backend::Sqlite(_)) || artifact_root.is_none() {
            return Err(Error::Usage);
        }
        Some(yaml::publication(&source, &plan)?)
    } else {
        None
    };
    let (prerequisites, task, followers) = materialization_order(&plan)?;
    #[cfg(feature = "sqlite-semantic-yield-candidate")]
    if private_opt_in && task.semantic_yield.is_none() {
        return Err(Error::Contract);
    }
    validate_semantic_yield(&plan, task, &prerequisites)?;
    // Placement covers one standalone all-required producer: one invocation
    // and one executable unit, whatever its output count.
    if plan.placement.is_some()
        && (checked_publication.is_some()
            || plan.completed_empty
            || plan.empty_asset.is_some()
            || selected_assets(&plan).is_some()
            || !prerequisites.is_empty()
            || !followers.is_empty()
            || task.semantic_yield.is_some()
            || artifact_root.is_none())
    {
        return Err(Error::PlacementUnsupported);
    }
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
                let control = store::open_sqlite_worker(db, store.deployment())?;
                execute_completed_empty(
                    store,
                    Renewal::Standard(control),
                    &publication,
                    task,
                    &plan,
                    &python,
                )?
            }
            Backend::Postgres => {
                let endpoint = SocketEndpoint::from_env()?;
                PostgresTasks::require_fresh_preview_materialization(&mut endpoint.connect(true)?)?;
                let store = PostgresTasks::initialize_preview_materialization(
                    endpoint.connect(false)?,
                    &publication,
                )?;
                let renewal = Renewal::postgres(&endpoint, &store)?;
                execute_completed_empty(store, renewal, &publication, task, &plan, &python)?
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
    let artifact_input = prerequisites.len() == 1 && task.inputs.len() == 1;
    let prerequisite = prerequisites.first().copied();
    child::verify_declarations(&python, &plan)?;
    let publication = match checked_publication {
        Some(publication) => publication,
        None => {
            let revision = plan.digest()?;
            if let Some(empty_asset) = &plan.empty_asset {
                PreviewMaterialization::new_mixed(&task.name, &revision, &task.assets, empty_asset)?
            } else if let Some(requested) = selected_assets(&plan) {
                PreviewMaterialization::new_subset_batch(
                    &task.name,
                    &revision,
                    &task.assets,
                    requested,
                )?
            } else {
                PreviewMaterialization::new_batch(&task.name, &revision, &task.assets)?
            }
        }
    };
    let retry = task.retry;
    if retry.is_some_and(|policy| {
        !prerequisites.is_empty()
            || !followers.is_empty()
            || task.semantic_yield.is_some()
            || !publication.supports_staging_retry(policy)
    }) {
        return Err(Error::Contract);
    }
    let mut placed = plan
        .placement
        .as_ref()
        .map(|config| {
            let mut graph = Graph::new(&plan)?;
            // Bind the native materialization invocation, not the ordinary
            // lowering: exact support names this definition revision.
            let [entry] = graph.entries.as_mut_slice() else {
                return Err(Error::PlacementUnsupported);
            };
            entry.invocation = publication.invocation.clone();
            config.prepare_materialization(&graph)
        })
        .transpose()?;
    let chain = match prerequisites.as_slice() {
        [first, second] if !second.inputs.is_empty() => Some(DependentScalarPlan::new(
            &publication,
            &first.name,
            &second.name,
            &second.inputs,
            &task.inputs,
        )?),
        _ => None,
    };
    let inputs = Prerequisites {
        tasks: &prerequisites,
        artifact_input,
        chain: chain.as_ref(),
    };
    let bindings = followers
        .iter()
        .map(|task| (task.name.clone(), task.predecessors()))
        .collect::<Vec<_>>();
    let ((completion, downstream), workers) = match &backend {
        Backend::Sqlite(db) => {
            store::require_fresh_sqlite(db)?;
            let cas = initialize_cas(&root)?;
            let mut store = store::initialize_sqlite(db)?;
            let mut workers = Workers::Unplaced;
            if let Some(placed) = placed.take() {
                let (revision, incarnations) = match retry {
                    Some(policy) => store.submit_placed_preview_materialization_with_retry(
                        &publication,
                        &placed.binding,
                        &placed.snapshot,
                        policy,
                    ),
                    None => store.submit_placed_preview_materialization(
                        &publication,
                        &placed.binding,
                        &placed.snapshot,
                    ),
                }
                .map_err(|_| Error::PlacementConflict)?;
                workers = Workers::placed(placed, revision, incarnations)?;
            } else if let Some(chain) = &chain {
                store.submit_preview_dependent_scalar_materialization_dag(
                    &publication,
                    chain.clone(),
                )?;
            } else if let Some(roots) = &two_roots {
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
            } else if let Some(policy) = retry {
                store.submit_preview_materialization_with_retry(&publication, policy)?;
            } else if followers.is_empty() {
                store.submit_preview_materialization(&publication)?;
            } else {
                store.submit_preview_materialization_dag(&publication, &bindings)?;
            }
            let control = store::open_sqlite_worker(db, store.deployment())?;
            execute(
                (store, Renewal::Standard(control)),
                &mut workers,
                &publication,
                task,
                inputs,
                &followers,
                &cas,
                &plan,
                &python,
            )
            .map(|outcome| (outcome, workers))?
        }
        Backend::Postgres => {
            let endpoint = SocketEndpoint::from_env()?;
            PostgresTasks::require_fresh_preview_materialization(&mut endpoint.connect(true)?)?;
            let cas = initialize_cas(&root)?;
            let client = endpoint.connect(false)?;
            let mut workers = Workers::Unplaced;
            let store = if let Some(placed) = placed.take() {
                let (store, revision, incarnations) = match retry {
                    Some(policy) => {
                        PostgresTasks::initialize_placed_preview_materialization_with_retry(
                            client,
                            &publication,
                            &placed.binding,
                            &placed.snapshot,
                            policy,
                        )
                    }
                    None => PostgresTasks::initialize_placed_preview_materialization(
                        client,
                        &publication,
                        &placed.binding,
                        &placed.snapshot,
                    ),
                }
                .map_err(|_| Error::PlacementConflict)?;
                workers = Workers::placed(placed, revision, incarnations)?;
                store
            } else if let Some(chain) = &chain {
                PostgresTasks::initialize_preview_dependent_scalar_materialization_dag(
                    client,
                    &publication,
                    chain.clone(),
                )?
            } else if let Some(roots) = &two_roots {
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
            } else if let Some(policy) = retry {
                PostgresTasks::initialize_preview_materialization_with_retry(
                    client,
                    &publication,
                    policy,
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
            let renewal = Renewal::postgres(&endpoint, &store)?;
            execute(
                (store, renewal),
                &mut workers,
                &publication,
                task,
                inputs,
                &followers,
                &cas,
                &plan,
                &python,
            )
            .map(|outcome| (outcome, workers))?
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
        || report.supplied_inputs.is_some() != (succeeded && chain.is_some())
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
    if let Workers::Placed(placed) = workers {
        write_response(&PlacedReport {
            report,
            placement: placed.report(&publication.invocation.id)?,
        })?;
    } else if downstream.is_empty() {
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

fn validate_semantic_yield(plan: &Plan, producer: &Task, prerequisites: &[&Task]) -> Result<()> {
    let mut declared = plan
        .tasks
        .iter()
        .filter(|task| task.semantic_yield.is_some());
    if let Some(first) = declared.next()
        && (!plan.artifacts
            || plan.completed_empty
            || plan.empty_asset.is_some()
            || selected_assets(plan).is_some()
            || !prerequisites.is_empty()
            || !(2..=4).contains(&producer.assets.len())
            || first.name != producer.name
            || declared.next().is_some())
    {
        return Err(Error::Contract);
    }
    Ok(())
}

type MaterializationOrder<'a> = (Vec<&'a Task>, &'a Task, Vec<&'a Task>);

enum Renewal<S> {
    Standard(S),
    Postgres(Box<MaterializationOwners>),
}

struct MaterializationOwners {
    renewal: ReservedControl,
    acceptance: Acceptance,
    readback: std::cell::RefCell<Acceptance>,
}

impl Renewal<PostgresTasks> {
    fn postgres(endpoint: &SocketEndpoint, store: &PostgresTasks) -> Result<Self> {
        let pool = scalar_postgres::capacity(1)?;
        let (socket, config) = endpoint.owned_unix()?;
        let attach = |name| {
            ReservedControl::attach_with(&pool, None, |until| {
                Acceptance::attach_materialization(
                    &socket,
                    config.clone().application_name(name),
                    store.deployment().clone(),
                    until,
                )
            })
        };
        Ok(Self::Postgres(Box::new(MaterializationOwners {
            renewal: ReservedControl::attach_materialization(
                &pool,
                &socket,
                config
                    .clone()
                    .application_name("rustflow-materialization-renewal"),
                store.deployment().clone(),
            )?,
            acceptance: attach("rustflow-materialization-acceptance")?,
            readback: std::cell::RefCell::new(attach("rustflow-materialization-readback")?),
        })))
    }
}

impl<S: TaskCommands + Send> Renewal<S> {
    fn prepare<T>(
        &mut self,
        claim: &Admission,
        started: Instant,
        prepare: impl FnOnce(Preparation<'_>) -> Result<(T, bool)>,
    ) -> Result<(T, Publication)> {
        match self {
            Self::Standard(control) => {
                prepare_attempt(Some(control), claim, started, None, prepare)
            }
            Self::Postgres(owners) => {
                let ((value, artifact), window) = owners.renewal.supervise_attempt(
                    claim,
                    started,
                    child::LEASE_MS,
                    None,
                    |watch| prepare(Preparation::Renewing(watch)),
                )?;
                let window = owners
                    .renewal
                    .for_completion(claim, window, None, artifact)?;
                Ok((value, Publication::Fenced(window)))
            }
        }
    }
}

fn execute_completed_empty<S: MaterializationStore + Send>(
    mut store: S,
    mut control: Renewal<S>,
    publication: &PreviewMaterialization,
    task: &Task,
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
    let entry = member(plan, task, publication.invocation.clone());
    let prepared = control.prepare(&claim, started, |timing| {
        let reply = exchange(
            &store,
            child::Launch::Direct(python),
            &entry,
            &claim,
            timing,
            None,
            None,
            |request| request.completed_empty = true,
        )?;
        let bundle = match reply {
            StagedReply::Other(AttemptReply::CompletedEmpty) => {
                Some(publication.completed_empty_bundle()?)
            }
            StagedReply::Other(AttemptReply::Failed | AttemptReply::ResourceFailed(_)) => None,
            _ => return Err(Error::Child),
        };
        Ok((bundle, false))
    });
    let (bundle, timing) = match prepared {
        Ok(prepared) => prepared,
        Err(error) => {
            if !matches!(
                error,
                Error::LeaseLost | Error::ExchangeBudget | Error::LeaseRenewalStale
            ) {
                store.hold_completed_empty(&claim.fence)?;
            }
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
    timing.check()?;
    let mut writer = CompletionWriter {
        store: &mut store,
        renewal: &mut control,
        kind: CompletionKind::Empty,
    };
    let response = writer.write_outcome(&completion, bundle.as_ref(), None, timing);
    timing.confirm(&writer, &completion, bundle.as_ref(), response)?;
    Ok(completion)
}

fn selected_assets(plan: &Plan) -> Option<&[String]> {
    plan.requested_assets
        .as_ref()
        .map(|pair| pair.as_slice())
        .or_else(|| plan.requested_asset.as_ref().map(std::slice::from_ref))
}

fn materialization_order(plan: &Plan) -> Result<MaterializationOrder<'_>> {
    // Only a standalone all-required producer may declare the one fixed
    // staging retry; the native submission validates its exact pin.
    if plan.repair_source.is_some()
        || plan.tasks.len() > 4
        || (plan.tasks.iter().any(|task| task.retry.is_some())
            && (plan.tasks.len() != 1
                || plan.completed_empty
                || plan.empty_asset.is_some()
                || selected_assets(plan).is_some()))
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
            if order.len() == 3
                && producer.assets.len() == 1
                && [*first, *second, producer]
                    .iter()
                    .all(|task| task.after.is_empty())
                && first.inputs.is_empty()
                && second.inputs.values().eq([&first.name])
                && producer.inputs.values().eq([&second.name]) => {}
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
    chain: Option<&'a DependentScalarPlan>,
}

#[allow(clippy::too_many_arguments)]
fn execute<S: MaterializationStore + Send>(
    (mut store, mut control): (S, Renewal<S>),
    workers: &mut Workers,
    publication: &PreviewMaterialization,
    producer: &Task,
    prerequisites: Prerequisites<'_>,
    followers: &[&Task],
    cas: &LocalArtifacts,
    plan: &Plan,
    python: &Path,
) -> Result<MaterializationOutcome>
where
    Error: From<S::Error>,
{
    let worker = match workers {
        Workers::Unplaced => store.register_worker("local-materializer")?,
        Workers::Placed(placed) => {
            if !prerequisites.tasks.is_empty() || !followers.is_empty() {
                return Err(Error::PlacementUnsupported);
            }
            placed.admit(&mut store, &publication.invocation.id)?
        }
    };
    let mut outcomes = BTreeMap::new();
    let mut completion = None;
    // The fresh one-shot plan has no retry queue. Walk it in dependency order,
    // leaving readiness to the native claim transaction for every member.
    for task in prerequisites
        .tasks
        .iter()
        .copied()
        .chain(std::iter::once(producer))
        .chain(followers.iter().copied())
    {
        let artifact_input = prerequisites.artifact_input;
        if task.name == producer.name {
            let invocation = match prerequisites.chain {
                Some(chain) => chain.invocation(publication, &task.name)?,
                None => publication.invocation.clone(),
            };
            completion = publish(
                (&mut store, &mut control),
                &worker,
                publication,
                invocation,
                cas,
                plan,
                task,
                python,
                artifact_input,
            )?;
        } else {
            let passes_artifact = artifact_input && task.after.is_empty();
            let invocation = if let Some(chain) = prerequisites.chain {
                chain.invocation(publication, &task.name)?
            } else if passes_artifact {
                publication.artifact_prerequisite(&task.name)
            } else {
                publication.follower(&task.name)
            };
            let outcome = run_member(
                (&mut store, &mut control),
                &worker,
                invocation,
                task,
                plan,
                python,
                passes_artifact.then_some(cas),
            )?;
            outcomes.insert(task.name.clone(), outcome);
        }
    }
    Ok((completion, outcomes))
}

fn member<'a>(plan: &'a Plan, task: &'a Task, invocation: Invocation) -> Entry<'a> {
    Entry {
        task,
        source: &plan.source,
        invocation,
        predecessors: task.predecessors(),
        retained: BTreeMap::new(),
        retained_objects: BTreeMap::new(),
    }
}

fn run_member<S: MaterializationStore + Send>(
    (store, control): (&mut S, &mut Renewal<S>),
    worker: &str,
    invocation: Invocation,
    task: &Task,
    plan: &Plan,
    python: &Path,
    cas: Option<&LocalArtifacts>,
) -> Result<FollowerOutcome>
where
    Error: From<S::Error>,
{
    let started = Instant::now();
    let Some(claim) = store.claim_materialization(&invocation.id, worker)? else {
        if task.predecessors().is_empty() {
            return Err(Error::Materialization);
        }
        return Ok(FollowerOutcome::Blocked);
    };
    let entry = member(plan, task, invocation);
    let result = control.prepare(&claim, started, |timing| {
        let result = super::execute(
            store,
            child::Launch::Direct(python),
            &entry,
            &claim,
            timing,
            cas.map(ObjectStore::from),
            None,
        )?;
        let artifact = matches!(
            &result,
            AttemptResult::Finished(ReturnValue::Artifact(_), _)
        );
        Ok((result, artifact))
    });
    let (value, failure, timing) = match result {
        Ok((AttemptResult::Finished(value, None), timing)) => (Some(value), None, timing),
        Ok((AttemptResult::Failed(failure), timing)) => (None, failure, timing),
        Err(Error::LeaseLost | Error::ExchangeBudget | Error::LeaseRenewalStale) => {
            return Err(Error::Materialization);
        }
        _ => {
            store.cancel(&entry.invocation.id)?;
            return Err(Error::Materialization);
        }
    };
    finish(
        &mut CompletionWriter {
            store,
            renewal: control,
            kind: CompletionKind::Member,
        },
        &claim,
        value.clone(),
        failure,
        cas.map(ObjectStore::from),
        None,
        timing,
    )?;
    Ok(match value {
        Some(ReturnValue::Artifact(reference)) => FollowerOutcome::Artifact {
            artifact: reference.to_value(),
        },
        Some(value) => FollowerOutcome::Succeeded {
            value: Scalar::from_return(&value)?,
        },
        None => FollowerOutcome::Failed,
    })
}

fn initialize_cas(root: &Path) -> Result<LocalArtifacts> {
    LocalArtifacts::initialize(root, NAMESPACE).map_err(|_| Error::Artifact)
}

trait MaterializationStore: store::PreviewStore {
    fn observe_cas_staging_error(&mut self, _fence: &Fence) {}
    /// Spend the pinned staging retry on the exact live fence. `false`: no
    /// policy or budget, nothing changed.
    fn retry_staging(&mut self, fence: &Fence) -> Result<bool>;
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
    ($store:ty, $claim:ident, $denied:path $(, $observe:item)?) => {
        impl MaterializationStore for $store {
            $($observe)?
            fn retry_staging(&mut self, fence: &Fence) -> Result<bool> {
                self.record_preview_materialization_staging_retry(fence)
                    .map_err(|_| Error::MaterializationStaging)
            }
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
                    .map_err(|error| match error {
                        $denied(denial) => Error::PlacementDenied(denial),
                        _ => Error::Materialization,
                    })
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
                .map_err(|error| match Error::from(error) {
                    Error::CompletionStale => Error::CompletionStale,
                    _ => Error::Materialization,
                })
            }
        }
    };
}
materialization_store!(
    SqliteTaskStore,
    claim,
    flow_store::native_task::CommandError::PlacementDenied,
    fn observe_cas_staging_error(&mut self, fence: &Fence) {
        // A refused or unacknowledged recording is not proof of retention.
        // Keep the same immediate CAS error, irrespective of this write.
        let _ = self.record_preview_cas_staging_error(fence);
    }
);
materialization_store!(
    PostgresTasks,
    claim_preview_materialization,
    flow_store_postgres::Error::PlacementDenied
);

/// Local worker slots for one materialization run.
enum Workers {
    Unplaced,
    Placed(PlacedWorkers),
}

impl Workers {
    fn placed(
        placed: PlacedMaterialization,
        revision: i64,
        mut incarnations: BTreeMap<String, String>,
    ) -> Result<Self> {
        let slots = placed
            .rows
            .into_iter()
            .map(|row| {
                let incarnation = if row.online {
                    Some(
                        incarnations
                            .remove(&row.worker)
                            .ok_or(Error::Materialization)?,
                    )
                } else {
                    None
                };
                Ok(PlacedSlot {
                    worker: row.worker,
                    online: row.online,
                    compatible: row.compatible,
                    reasons: row.reasons,
                    worker_incarnation: incarnation,
                    admitted: false,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        if revision != 1 || !incarnations.is_empty() {
            return Err(Error::Materialization);
        }
        Ok(Self::Placed(PlacedWorkers { revision, slots }))
    }
}

struct PlacedWorkers {
    revision: i64,
    slots: Vec<PlacedSlot>,
}

#[derive(Serialize)]
struct PlacedSlot {
    worker: String,
    online: bool,
    compatible: bool,
    reasons: Vec<flow_core::worker_policy::prebound::CompatibilityReason>,
    #[serde(skip_serializing_if = "Option::is_none")]
    worker_incarnation: Option<String>,
    admitted: bool,
}

impl PlacedWorkers {
    /// Each online slot offers the native claim in the prepared order: every
    /// incompatible slot first. The store must refuse each with exactly the
    /// explained reasons, consuming no attempt, before one eligible slot
    /// claims the whole invocation. Returns that slot's incarnation.
    fn admit<S: MaterializationStore>(
        &mut self,
        store: &mut S,
        id: &InvocationId,
    ) -> Result<String> {
        use flow_core::worker_policy::prebound::{CompatibilityReason, PlacementDenial};
        for slot in self.slots.iter().filter(|slot| slot.online) {
            let incarnation = slot
                .worker_incarnation
                .as_deref()
                .ok_or(Error::Materialization)?;
            if slot.compatible {
                // The claim itself happens in the ordinary attempt path.
                return Ok(incarnation.to_owned());
            }
            let Err(Error::PlacementDenied(PlacementDenial::Incompatible(reasons))) =
                store.claim_materialization(id, incarnation)
            else {
                return Err(Error::Materialization);
            };
            let reasons: Vec<_> = reasons.into_iter().map(CompatibilityReason::from).collect();
            if reasons != slot.reasons {
                return Err(Error::Materialization);
            }
        }
        Err(Error::Materialization)
    }

    fn report(mut self, id: &InvocationId) -> Result<PlacementReport> {
        // The first compatible online slot is the one that offered the claim.
        let admitted = self
            .slots
            .iter_mut()
            .find(|slot| slot.online && slot.compatible)
            .ok_or(Error::Materialization)?;
        admitted.admitted = true;
        Ok(PlacementReport {
            placement_revision: self.revision,
            invocation: id.clone(),
            workers: self.slots,
        })
    }
}

#[derive(Serialize)]
struct PlacementReport {
    placement_revision: i64,
    invocation: InvocationId,
    workers: Vec<PlacedSlot>,
}

#[derive(Serialize)]
struct PlacedReport {
    #[serde(flatten)]
    report: PreviewMaterializationReport,
    placement: PlacementReport,
}

enum CompletionKind {
    Member,
    Empty,
    Output { mixed: bool },
}

struct CompletionWriter<'a, S> {
    store: &'a mut S,
    renewal: &'a mut Renewal<S>,
    kind: CompletionKind,
}

impl<S: MaterializationStore> OutcomeWriter for CompletionWriter<'_, S>
where
    Error: From<S::Error>,
{
    fn write_outcome(
        &mut self,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        artifact: Option<(ObjectStore<'_>, Option<u64>)>,
        timing: Publication,
    ) -> Result<Receipt> {
        // Materialization keeps its private local CAS.
        let local = match artifact {
            Some((store, limit)) => Some((store.local().ok_or(Error::Artifact)?, limit)),
            None => None,
        };
        if let Renewal::Postgres(owners) = self.renewal {
            let Publication::Fenced(window) = timing else {
                return Err(Error::LeaseLost);
            };
            window.check()?;
            return owners
                .acceptance
                .complete_preview_materialization(
                    completion,
                    bundle,
                    local.map(|(cas, _)| cas),
                    window.verification_deadline(),
                    || window.io_deadline().min(Instant::now() + EXCHANGE_BUDGET),
                )
                .map_err(|error| match error {
                    flow_store_postgres::Error::Rejected(
                        flow_model::native_task::Rejection::Stale,
                    ) => Error::CompletionStale,
                    _ => Error::CompletionUnknown,
                });
        }
        match (&self.kind, bundle) {
            (CompletionKind::Empty, Some(bundle)) => {
                self.store.accept_completed_empty(completion, bundle)
            }
            (CompletionKind::Output { mixed }, Some(bundle)) => {
                let (cas, _) = local.ok_or(Error::Artifact)?;
                if *mixed {
                    self.store
                        .accept_mixed(completion, bundle, cas, timing.verification_deadline())
                } else {
                    self.store
                        .accept_local(completion, bundle, cas, timing.verification_deadline())
                }
            }
            _ => self
                .store
                .write_outcome(completion, bundle, artifact, timing),
        }
    }

    fn retains_original(&self, completion: &Completion, bundle: Option<&ResultBundle>) -> bool {
        match &*self.renewal {
            Renewal::Postgres(owners) => matches!(
                owners.readback.borrow_mut().lookup_preview_materialization(
                    completion, bundle, Instant::now() + EXCHANGE_BUDGET,
                ),
                Ok(Some(receipt)) if receipt.completion == *completion
            ),
            Renewal::Standard(_) => self.store.retains_original(completion, bundle),
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn publish<S: MaterializationStore + Send>(
    (store, control): (&mut S, &mut Renewal<S>),
    worker: &str,
    publication: &PreviewMaterialization,
    invocation: Invocation,
    cas: &LocalArtifacts,
    plan: &Plan,
    task: &Task,
    python: &Path,
    artifact_input: bool,
) -> Result<Option<Completion>>
where
    Error: From<S::Error>,
{
    let entry = member(plan, task, invocation);
    let mut started = Instant::now();
    let mut claim = match store.claim_materialization(&entry.invocation.id, worker)? {
        Some(claim) => claim,
        None if task.predecessors().is_empty() => return Err(Error::Materialization),
        None => return Ok(None),
    };
    loop {
        let prepared = control.prepare(&claim, started, |timing| {
            let reply = exchange(
                store,
                child::Launch::Direct(python),
                &entry,
                &claim,
                timing,
                artifact_input.then_some(cas.into()),
                None,
                |request| {
                    request.artifacts = true;
                    if publication.selection().is_none() && publication.assets().len() > 1 {
                        request.materialization_assets = publication.assets();
                    } else if publication.selection().is_some() {
                        match publication.assets() {
                            [asset] => request.requested_asset = Some(asset),
                            assets => request.requested_assets = Some(assets),
                        }
                    }
                    request.empty_asset = publication.mixed_empty_asset();
                },
            )?;
            let bytes = match reply {
                StagedReply::Other(AttemptReply::Succeeded(WireValue::Bytes(bytes))) => Some(
                    BTreeMap::from([(publication.assets()[0].clone(), bytes.into_bytes())]),
                ),
                StagedReply::Other(AttemptReply::Materialized(outputs)) => Some(outputs),
                StagedReply::Other(AttemptReply::Mixed { asset, bytes, .. }) => {
                    Some(BTreeMap::from([(asset, bytes.into_bytes())]))
                }
                StagedReply::Other(
                    AttemptReply::Succeeded(WireValue::Scalar(_))
                    | AttemptReply::Failed
                    | AttemptReply::ResourceFailed(_),
                ) => None,
                _ => return Err(Error::Child),
            };
            // No reference reaches acceptance until all required bytes are durable.
            let deadline = timing.staging_deadline();
            let bundle = bytes
                .map(|outputs| {
                    let references = outputs
                        .into_iter()
                        .map(|(asset, bytes)| {
                            timing.check()?;
                            let reference = cas
                                .install(bytes.as_slice(), MAX_ARTIFACT_BYTES, deadline)
                                .map_err(|_| Error::MaterializationStaging)?;
                            Ok((asset, reference))
                        })
                        .collect::<Result<BTreeMap<_, _>>>()?;
                    if publication.mixed_empty_asset().is_some() && references.len() == 1 {
                        let reference = references
                            .into_values()
                            .next()
                            .ok_or(Error::Materialization)?;
                        publication.mixed_bundle(reference)
                    } else {
                        publication.bundle_batch(references)
                    }
                    .map_err(|_| Error::Materialization)
                })
                .transpose()?;
            let artifact = bundle.is_some();
            Ok((bundle, artifact))
        });
        let (bundle, timing) = match prepared {
            Ok(prepared) => prepared,
            // Staging may have installed blobs, and the producer already ran.
            // Leave the original reservation untouched without accepting an outcome.
            Err(Error::MaterializationStaging) => {
                let ordinary_batch = publication.assets().len() > 1
                    && publication.mixed_empty_asset().is_none()
                    && task.semantic_yield.is_none();
                // A classified staging error with remaining pinned budget ends
                // this attempt; only a new claim after the delay runs again.
                if let Some(policy) = task.retry.filter(|_| ordinary_batch)
                    && store.retry_staging(&claim.fence)?
                {
                    (claim, started) =
                        reclaim_after_delay(store, &entry.invocation.id, worker, policy)?;
                    continue;
                }
                if ordinary_batch {
                    store.observe_cas_staging_error(&claim.fence);
                }
                return Err(Error::MaterializationStaging);
            }
            Err(
                Error::LeaseLost
                | Error::ExchangeBudget
                | Error::LeaseRenewalStale
                | Error::Materialization,
            ) => {
                return Err(Error::Materialization);
            }
            Err(error) => {
                // No retry route: cancellation fences acceptance and retains the
                // scope without claiming that the task stopped.
                if publication.mixed_empty_asset().is_some() {
                    store.hold_mixed(&claim.fence)?;
                } else {
                    store
                        .cancel(&publication.invocation.id)
                        .map_err(|_| Error::Materialization)?;
                }
                return Err(error);
            }
        };
        let commit = format!("local:{}", claim.fence.attempt);
        timing.check()?;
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
        let mut writer = CompletionWriter {
            store,
            renewal: control,
            kind: CompletionKind::Output {
                mixed: publication.mixed_empty_asset().is_some(),
            },
        };
        let response = writer.write_outcome(
            &completion,
            bundle.as_ref(),
            Some((cas.into(), None)),
            timing,
        );
        timing.confirm(&writer, &completion, bundle.as_ref(), response)?;
        return Ok(Some(completion));
    }
}

/// After the policy delay the native claim alone decides eligibility; the
/// retried attempt takes a new fence and its own lease from that claim.
fn reclaim_after_delay<S: MaterializationStore>(
    store: &mut S,
    id: &InvocationId,
    worker: &str,
    policy: flow_model::ordinary_retry::RetryPolicy,
) -> Result<(Admission, Instant)>
where
    Error: From<S::Error>,
{
    let delay = Duration::from_millis(u64::from(policy.delay_ms));
    std::thread::sleep(delay);
    // Clock skew between this process and the store is bounded by polling.
    let until = Instant::now() + delay + Duration::from_secs(5);
    loop {
        let started = Instant::now();
        if let Some(claim) = store.claim_materialization(id, worker)? {
            return Ok((claim, started));
        }
        if Instant::now() >= until {
            return Err(Error::MaterializationStaging);
        }
        std::thread::sleep(Duration::from_millis(25));
    }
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
    match &backend {
        Backend::Sqlite(db) => write_response(
            &store::open_sqlite_read_only(db)?.inspect_stopped_preview_materialization(&asset)?,
        )?,
        Backend::Postgres => write_response(&inspect_backend(&backend, &asset)?)?,
    }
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
