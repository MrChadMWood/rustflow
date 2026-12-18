//! Adapt one verified capture to the local preview's existing linked graph.

use super::{Error, Result};
use crate::runner::{
    Graph, Workers, artifact_store, child, initialize_sqlite, preflight_linked_objects,
    run_workers, store, wire::Plan,
};
use flow_model::native_task::STOCK_ORDERS_SNAPSHOT_LIMIT;
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{
        OrdinaryCaptureInput,
        local_preview::{PreviewRerun, PreviewRerunTask, PreviewRetained},
    },
};
use std::{
    collections::BTreeMap,
    io::Read,
    path::Path,
    time::{Duration, Instant},
};

#[allow(clippy::too_many_arguments)]
pub(super) fn run(
    pin: OrdinaryCaptureInput,
    source_root: &Path,
    db: &Path,
    target_root: &Path,
    python: &Path,
    producer: &str,
    stop: &str,
    input: impl Read,
) -> Result<u8> {
    let stop_after_attempt = match stop {
        "0" => false,
        "1" => true,
        _ => return Err(Error::Usage),
    };
    store::require_fresh_sqlite(db)?;
    if !python.is_absolute()
        || source_root.canonicalize().map_err(|_| Error::Artifact)?
            == target_root.canonicalize().map_err(|_| Error::Artifact)?
    {
        return Err(Error::CaptureConfig);
    }
    let plan = Plan::read_linked(input)?;
    if !plan.artifacts
        || plan.placement.is_some()
        || plan.repair_source.is_some()
        || plan.has_named()
        || plan.has_all_done()
        || plan.has_deferral()
        || plan.has_deadlines()
        || plan.tasks.iter().any(|task| {
            task.retry.is_some() || task.loss_policy.is_some() || !task.assets.is_empty()
        })
    {
        return Err(Error::Contract);
    }
    child::verify_declarations(python, &plan)?;
    let original = Graph::new(&plan)?;
    let entry = original.by_name.get(producer).ok_or(Error::Contract)?;
    if !original.entries[*entry].predecessors.is_empty() {
        return Err(Error::Contract);
    }
    let landing = pin.landing()?;
    let receipt = &pin.receipt().completion;
    let retained = PreviewRetained {
        commit: receipt.commit.clone(),
        outcome: receipt.outcome.clone(),
        value: landing.artifact.to_value(),
    };
    let mut bindings = original.input_bindings();
    bindings.remove(producer);
    let link = PreviewRerun {
        parent: receipt.fence.deployment.clone(),
        parent_revision: plan.digest()?,
        tasks: original
            .entries
            .iter()
            .filter(|entry| entry.task.name != producer)
            .map(|entry| {
                let retained = if entry.predecessors.iter().any(|task| task == producer) {
                    BTreeMap::from([(producer.into(), retained.clone())])
                } else {
                    BTreeMap::new()
                };
                PreviewRerunTask {
                    name: entry.task.name.clone(),
                    source_inputs: entry.invocation.inputs.clone(),
                    predecessors: entry
                        .predecessors
                        .iter()
                        .filter(|task| task.as_str() != producer)
                        .cloned()
                        .collect(),
                    retry: None,
                    retained,
                }
            })
            .collect(),
        repair: None,
        artifacts: false,
        recomputed: BTreeMap::new(),
        asset_selection: None,
        objects: original.objects.clone(),
        supplied_inputs: None,
        named_input: None,
    }
    .with_owned_capture(bindings, producer, pin)?;
    let target_ref = link
        .retained_object(producer, &retained)
        .ok_or(Error::Contract)?;
    let mut graph = original.selected(&link, None, None)?;
    graph.stop_after_attempt = stop_after_attempt;
    let source =
        LocalArtifacts::open(source_root, &link.parent.namespace).map_err(|_| Error::Artifact)?;
    let deadline = Instant::now() + Duration::from_secs(5);
    let bytes = source
        .read_verified(&landing.artifact, STOCK_ORDERS_SNAPSHOT_LIMIT, deadline)
        .map_err(|_| Error::Artifact)?;
    let owned = artifact_store(&plan, Some(target_root), true)?.ok_or(Error::Artifact)?;
    let cas = owned.view().local().ok_or(Error::Artifact)?;
    if cas
        .install(bytes.as_slice(), STOCK_ORDERS_SNAPSHOT_LIMIT, deadline)
        .map_err(|_| Error::Artifact)?
        != target_ref
    {
        return Err(Error::Artifact);
    }
    preflight_linked_objects(&graph, &[], Some(cas.into()))?;
    let mut target = initialize_sqlite(db)?;
    target.submit_local_preview_rerun(&link)?;
    run_workers(
        &target,
        python,
        Workers::Unconfigured(1),
        &graph,
        Some(&link),
        (Some(cas.into()), None),
        |deployment| store::open_sqlite_worker(db, deployment),
    )
}
