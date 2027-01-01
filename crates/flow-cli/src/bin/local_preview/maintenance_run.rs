//! `rflow maintenance run`: the deployment's maintenance that deletes, now,
//! on demand.
//!
//! A deployment whose maintenance is not automatic (the default of a SQLite
//! target, `auto-maintenance: false`) never removes anything on its own:
//! its workers take only the kinds that delete nothing. This command takes
//! the kinds that delete, `workers.reap`, `retention.runs`,
//! `retention.values`, `retention.automation` and `artifacts.sweep`, and
//! the pruning of catalog
//! generations beyond `retention.catalog.keep-generations`, on any backend
//! and whatever the setting:
//!
//! - the jobs of those kinds that have work are made due now
//!   ([`flow_engine::Engine::due_now`]) and one worker that holds only
//!   `maintenance:KIND` roles takes each step of them through the same
//!   claim, lease, fence and step as every other worker, so every guard
//!   holds (pins, holds, reservations, tombstones, links, the schema's
//!   delete guards). It is drained when it exits, so the next reap
//!   removes its registration;
//! - catalog generations are pruned under the destination's own lock, as
//!   a publish prunes them after its head moved;
//! - `--dry-run` rehearses every step in a transaction that is rolled back
//!   ([`flow_engine::Engine::rehearse_maintenance`]), decides the sweep's
//!   pages without a claim ([`flow_engine::Engine::rehearse_sweep`]) and
//!   lists the catalog generations that would go. It writes nothing.
//!
//! The report names what was (or would be) removed, by kind.

use super::{
    Backend, Error, Mode, Options, Profile, Result, Served, automatic, engine_error, refused,
    serve_worker, write_response,
};
use flow_engine::{Engine, MaintenanceSettings, MaintenanceStatus};
use flow_model::native_task::MAX_DISCOVERY_PAGE;
use flow_runtime::flow_artifacts::{MAX_LIST, Stores};
use flow_store_api::{CondemnedState, MaintenanceKind, Store};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::Path;

/// The logical id of the worker a run registers.
const LOGICAL_ID: &str = "flow-maintenance-run";

/// The kinds a run takes: every kind that deletes, and `catalog.export` for
/// its generation pruning.
fn eligible(kind: MaintenanceKind) -> bool {
    kind.deletes() || kind == MaintenanceKind::CatalogExport
}

fn kinds(jobs: &[String]) -> Result<Vec<MaintenanceKind>> {
    if jobs.is_empty() {
        return Ok(MaintenanceKind::ALL
            .iter()
            .copied()
            .filter(|kind| eligible(*kind))
            .collect());
    }
    let mut kinds = Vec::new();
    for job in jobs {
        let kind = MaintenanceKind::parse(job)
            .filter(|kind| eligible(*kind))
            .ok_or_else(|| {
                refused(
                    "MAINTENANCE_JOB",
                    format!(
                        "{job} is not a maintenance job that removes anything; name one of \
                         artifacts.sweep, catalog.export, retention.runs, retention.values \
                         and workers.reap; nothing was written"
                    ),
                )
            })?;
        if !kinds.contains(&kind) {
            kinds.push(kind);
        }
    }
    kinds.sort();
    Ok(kinds)
}

/// The settings the steps apply: the applied project's, with the test
/// options of `rflow worker`.
fn settings(options: &Options, applied: MaintenanceSettings) -> MaintenanceSettings {
    MaintenanceSettings {
        worker_idle_ms: options.reap_idle_ms.unwrap_or(applied.worker_idle_ms),
        retention_interval_ms: options
            .retention_interval_ms
            .unwrap_or(applied.retention_interval_ms),
        sweep_interval_ms: options
            .sweep_interval_ms
            .unwrap_or(applied.sweep_interval_ms),
        ..applied
    }
}

/// Why a kind had nothing it could do, as `{code, message}`.
fn skipped(code: &str, message: &str) -> Value {
    json!({"code": code, "message": message})
}

/// One kind's entry of the report.
fn job(kind: MaintenanceKind, removed: Vec<String>, more: bool, skip: Option<Value>) -> Value {
    json!({
        "kind": kind.as_str(),
        "removed": removed,
        "more": more,
        "skipped": skip,
    })
}

/// `rflow maintenance run`.
pub(super) fn command(mut options: Options) -> Result<u8> {
    let kinds = kinds(&options.jobs)?;
    let dry_run = options.dry_run;
    let artifacts = super::engine::configured_stores(
        options.artifact_root.as_deref(),
        options.object_store.as_deref(),
        options.artifact_s3.as_deref(),
    )
    .map_err(|error| {
        refused(
            "ARTIFACTS_UNREACHABLE",
            format!("the configured artifact store cannot be used: {error}"),
        )
    })?;
    let profile = Profile::load(&Profile::locate(
        options.profile.clone(),
        options.backend.clone(),
    )?)?;
    let overrides = |applied| settings(&options, applied);
    let (status, applied) = with_profile!(profile, |engine| prepare(engine, &overrides))?;
    let (automatic, origin) = automatic(&profile, applied);
    let mut report = BTreeMap::new();
    let mut worker = None;
    if dry_run {
        with_profile!(profile, |engine| {
            prepare(engine, &overrides)?;
            rehearse(engine, &kinds, &status, &artifacts, &mut report)
        })?;
    } else {
        let stepped: Vec<MaintenanceKind> = kinds
            .iter()
            .copied()
            .filter(|kind| *kind != MaintenanceKind::CatalogExport)
            .collect();
        if !stepped.is_empty() {
            with_profile!(profile, |engine| engine
                .due_now(&stepped)
                .map_err(engine_error))?;
            worker = run(&mut options, &stepped, &mut report)?;
        }
        if kinds.contains(&MaintenanceKind::CatalogExport) {
            report.insert(MaintenanceKind::CatalogExport, catalog(&status, false));
        }
    }
    for kind in &kinds {
        report
            .entry(*kind)
            .or_insert_with(|| job(*kind, Vec::new(), false, None));
    }
    write_response(&json!({
        "version": 1,
        "deployment": profile.describe(),
        "dry_run": dry_run,
        "automatic": {"value": automatic, "origin": origin},
        "worker": worker,
        "jobs": report.into_values().collect::<Vec<_>>(),
    }))?;
    Ok(0)
}

/// Apply the run's settings to `engine`: the status and applied
/// `auto-maintenance` they are read with.
fn prepare<S: Store>(
    engine: &mut Engine<S>,
    overrides: &dyn Fn(MaintenanceSettings) -> MaintenanceSettings,
) -> Result<(MaintenanceStatus, Option<bool>)> {
    let applied = engine.applied_maintenance().map_err(engine_error)?;
    engine.set_maintenance(overrides(applied)).map_err(|_| {
        refused(
            "MAINTENANCE_SETTINGS",
            "the maintenance settings are out of range",
        )
    })?;
    Ok((
        engine.maintenance().map_err(engine_error)?,
        engine.applied_automatic().map_err(engine_error)?,
    ))
}

/// Serve one maintenance-only worker for `kinds` and record what each
/// step removed. The worker's incarnation, when it registered.
fn run(
    options: &mut Options,
    kinds: &[MaintenanceKind],
    report: &mut BTreeMap<MaintenanceKind, Value>,
) -> Result<Option<String>> {
    if options.python.is_none() {
        return Err(Error::Usage);
    }
    let worker = Options {
        profile: options.profile.take(),
        backend: options.backend.take(),
        python: options.python.take(),
        lease_ms: options.lease_ms,
        reap_idle_ms: options.reap_idle_ms,
        retention_interval_ms: options.retention_interval_ms,
        sweep_interval_ms: options.sweep_interval_ms,
        artifact_root: options.artifact_root.take(),
        object_store: options.object_store.take(),
        artifact_s3: options.artifact_s3.take(),
        roles: kinds
            .iter()
            .map(|kind| format!("maintenance:{}", kind.as_str()))
            .collect(),
        logical_id: Some(LOGICAL_ID.to_owned()),
        once: true,
        ..Options::default()
    };
    let Served {
        profile,
        report: served,
        publication,
        ..
    } = serve_worker(worker, &Mode::MaintenanceRun(kinds.to_vec()))?;
    let Some(served) = served else {
        // Nothing was due: no worker registered and nothing was written.
        return Ok(None);
    };
    let mut removed: BTreeMap<MaintenanceKind, Vec<String>> = BTreeMap::new();
    for step in served.maintenance.iter().filter(|step| !step.refused) {
        removed
            .entry(step.kind)
            .or_default()
            .extend(step.items.iter().cloned());
    }
    for kind in kinds {
        let items = removed.remove(kind).unwrap_or_default();
        report.insert(*kind, job(*kind, items, false, None));
    }
    let incarnation = served.incarnation.clone();
    with_profile!(profile, |engine| {
        // Its registration is reaped by the next run.
        engine.drain_worker(&incarnation).map_err(engine_error)?;
        if kinds.contains(&MaintenanceKind::ArtifactsSweep) {
            match &publication {
                Some(identity) => {
                    let condemned = condemned(engine, identity)?;
                    if let Some(entry) = report.get_mut(&MaintenanceKind::ArtifactsSweep) {
                        entry["condemned"] = json!(condemned);
                    }
                }
                None => {
                    report.insert(MaintenanceKind::ArtifactsSweep, no_store());
                }
            }
        }
        Ok(())
    })?;
    Ok(Some(incarnation))
}

fn no_store() -> Value {
    job(
        MaintenanceKind::ArtifactsSweep,
        Vec::new(),
        false,
        Some(skipped(
            "NO_ARTIFACT_STORE",
            "the sweep lists an artifact store; pass --artifact-root or --object-store",
        )),
    )
}

/// The objects of `store` condemned and not yet deleted: a later run
/// deletes them once they stayed unreferenced for the sweep interval.
fn condemned<S: Store>(engine: &mut Engine<S>, store: &str) -> Result<Vec<String>> {
    let mut out = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let rows = engine
            .condemned(store, after.as_deref(), MAX_DISCOVERY_PAGE)
            .map_err(engine_error)?;
        out.extend(
            rows.iter()
                .filter(|row| row.state == CondemnedState::Condemned)
                .map(|row| row.digest.clone()),
        );
        match rows.last() {
            Some(last) if rows.len() == MAX_DISCOVERY_PAGE as usize => {
                after = Some(last.digest.clone());
            }
            _ => return Ok(out),
        }
    }
}

/// `--dry-run`: what each kind would remove now.
fn rehearse<S: Store>(
    engine: &mut Engine<S>,
    kinds: &[MaintenanceKind],
    status: &MaintenanceStatus,
    artifacts: &Stores,
    report: &mut BTreeMap<MaintenanceKind, Value>,
) -> Result<()> {
    for kind in kinds {
        let entry = match kind {
            MaintenanceKind::CatalogExport => catalog(status, true),
            MaintenanceKind::ArtifactsSweep => sweep(engine, status, artifacts)?,
            _ => match engine.rehearse_maintenance(*kind).map_err(engine_error)? {
                Some((items, more)) => job(*kind, items, more, None),
                None => job(*kind, Vec::new(), false, None),
            },
        };
        report.insert(*kind, entry);
    }
    Ok(())
}

/// The sweep's decision over every page of the publication store, without
/// a claim: what it would condemn now and what it would delete.
fn sweep<S: Store>(
    engine: &mut Engine<S>,
    status: &MaintenanceStatus,
    artifacts: &Stores,
) -> Result<Value> {
    let kind = MaintenanceKind::ArtifactsSweep;
    if !status.sweep_due {
        return Ok(job(
            kind,
            Vec::new(),
            false,
            Some(skipped(
                "SWEEP_OFF",
                "retention.orphans.sweep is off: no artifact object is removed",
            )),
        ));
    }
    let Some(store) = artifacts.publication() else {
        return Ok(no_store());
    };
    let limit = engine.maintenance_settings().batch.min(MAX_LIST);
    let identity = store.identity().to_owned();
    let (mut delete, mut condemned) = (Vec::new(), Vec::new());
    let mut after: Option<String> = None;
    loop {
        let listed = store.list(after.as_deref(), limit).map_err(|_| {
            refused(
                "ARTIFACT_STORE_LIST_FAILED",
                "the artifact store could not be listed",
            )
        })?;
        let next = (listed.len() >= limit as usize)
            .then(|| listed.last().map(|object| object.digest.clone()))
            .flatten();
        let objects: Vec<flow_engine::values::ListedObject> = listed
            .into_iter()
            .map(|object| flow_engine::values::ListedObject {
                digest: object.digest,
                size: i64::try_from(object.size).unwrap_or(i64::MAX),
                modified_at_ms: object.modified_at_ms,
            })
            .collect();
        let page = engine
            .rehearse_sweep(&identity, &objects, next.as_deref())
            .map_err(engine_error)?;
        delete.extend(page.delete);
        condemned.extend(page.condemned);
        match next {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    let mut entry = job(kind, delete, false, None);
    entry["condemned"] = json!(condemned);
    Ok(entry)
}

/// The catalog generations beyond `retention.catalog.keep-generations` in
/// each applied catalog destination: pruned, or with `dry_run` listed, as
/// `DESTINATION/GENERATION`.
fn catalog(status: &MaintenanceStatus, dry_run: bool) -> Value {
    let kind = MaintenanceKind::CatalogExport;
    let Some(export) = &status.catalog else {
        return job(
            kind,
            Vec::new(),
            false,
            Some(skipped(
                "NO_CATALOG_DESTINATION",
                "no applied catalog destination: no generation to prune",
            )),
        );
    };
    let Some(prune) = pruner() else {
        return job(
            kind,
            Vec::new(),
            false,
            Some(skipped(
                "NO_CATALOG_EXPORTER",
                "this build has no catalog exporter",
            )),
        );
    };
    let mut removed = Vec::new();
    for destination in &export.destinations {
        match prune(
            Path::new(&destination.directory),
            export.keep_generations,
            dry_run,
        ) {
            Ok(generations) => removed.extend(
                generations
                    .into_iter()
                    .map(|generation| format!("{}/{generation}", destination.name)),
            ),
            Err(error) => {
                return job(
                    kind,
                    removed,
                    false,
                    Some(skipped(
                        error.0,
                        &format!(
                            "catalog destination {} could not be pruned",
                            destination.name
                        ),
                    )),
                );
            }
        }
    }
    job(kind, removed, false, None)
}

/// Remove (or only list) a catalog destination's generations beyond `keep`:
/// the installed exporter's `prune`.
type Prune = fn(&Path, Option<u32>, bool) -> std::result::Result<Vec<String>, flow_model::Error>;

/// The installed exporter's catalog pruning, when this binary links one.
#[cfg(all(target_os = "linux", not(test)))]
fn pruner() -> Option<Prune> {
    super::super::engine_read::INSTALLED
        .get()
        .map(|exporters| exporters.prune)
}

#[cfg(not(all(target_os = "linux", not(test))))]
fn pruner() -> Option<Prune> {
    None
}
