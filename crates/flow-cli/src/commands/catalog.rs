//! Read-only native catalog queries and local snapshot publication.
use flow_inspect::catalog::{self, FORMAT, MemberKind, PageKind};
use flow_model::{Error, identity, native_history::OutcomeBatch, native_task::InvocationId};
use flow_store::{
    native_history::HistoryArchive,
    native_task::{
        CatalogAcceptedRun, CatalogAncestryScope, CatalogReceiptLineage, CatalogSuppliedInputs,
        MAX_CATALOG_BATCHES, OrdinaryAncestry, SqliteTaskStore,
        history_scope::{CatalogFrontend, UnregisteredGuard},
    },
};
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
};

const IO: Error = Error("CATALOG_DESTINATION_FAILED");
const INACTIVE_LINKED: &str = "--inactive-linked-incarnation";
const RETAINED_UPSTREAM: &str = "--retained-upstream";
#[cfg(target_os = "linux")]
const INACTIVE_ATTESTED_CAPTURE: &str = "--inactive-attested-capture";

fn has_ordinary_ancestry(args: &[OsString]) -> bool {
    args.iter()
        .any(|arg| arg == "--ancestry" || arg == INACTIVE_LINKED || arg == RETAINED_UPSTREAM)
}

const ARCHIVE_UNAVAILABLE: Error = Error("CATALOG_ARCHIVE_UNAVAILABLE");
const PUBLICATION_UNKNOWN: Error = Error("CATALOG_PUBLICATION_UNKNOWN");
const FRONTEND: CatalogFrontend = CatalogFrontend {
    index_html: include_bytes!("../../../../web/catalog/index.html"),
    catalog_js: include_bytes!("../../../../web/catalog/catalog.js"),
    source_js: include_bytes!("../../../../web/catalog/source.js"),
    catalog_css: include_bytes!("../../../../web/catalog/catalog.css"),
};
/// The `rustflow.read/2` web app: the committed, reproducible build of
/// `web/app` (see `web/app/tools/check-dist.ts`). It is the whole frontend of
/// a read-model (workspace) export. Single-run evidence exports keep the
/// legacy reader above, which no longer reads the read model.
const READ_APP: [(&str, &[u8]); 4] = [
    (
        "index.html",
        include_bytes!("../../../../web/app/dist/index.html"),
    ),
    ("app.js", include_bytes!("../../../../web/app/dist/app.js")),
    (
        "app.css",
        include_bytes!("../../../../web/app/dist/app.css"),
    ),
    (
        "app-layout.js",
        include_bytes!("../../../../web/app/dist/app-layout.js"),
    ),
];
#[cfg(target_os = "linux")]
pub(crate) mod capture_window;
mod checked;
pub(crate) use checked::execute as check_sqlite;
#[cfg(test)]
mod composition;
// Reached from the installed flow-local reader; the source-only `rflow`
// binary uses them only in tests.
#[cfg_attr(
    not(test),
    allow(dead_code, reason = "installed flow-local entry point")
)]
pub(crate) mod engine_lineage;
#[cfg_attr(
    not(test),
    allow(dead_code, reason = "installed flow-local entry point")
)]
pub(crate) mod engine_source;
mod exact_check;
#[cfg(target_os = "linux")]
mod exact_consumption;
mod invocation_detail;
#[cfg(target_os = "linux")]
pub(crate) mod managed;
mod observed;
#[cfg_attr(
    not(test),
    allow(dead_code, reason = "installed flow-local entry point")
)]
pub(crate) mod plan_facts;
#[cfg(target_os = "linux")]
#[allow(
    dead_code,
    reason = "the archive retention reader is installed only in flow-local"
)]
pub(crate) mod postgres_archive_retention;
#[cfg(test)]
mod postgres_fixture;
mod receipt_lineage;
#[cfg(all(
    test,
    target_os = "linux",
    feature = "sqlite-reconciled-sensor-static-fixture"
))]
mod reconciled_sensor;
#[cfg(target_os = "linux")]
mod retained_ancestry;
#[cfg(target_os = "linux")]
mod workspace;

#[derive(Clone, Copy)]
enum NativeBackend {
    Sqlite,
    #[cfg(any(test, target_os = "linux"))]
    #[allow(
        dead_code,
        reason = "installed flow-local and native invocation fixture"
    )]
    Postgres,
}

impl NativeBackend {
    fn selection_domain(self) -> &'static str {
        match self {
            Self::Sqlite => "rustflow.sqlite-accepted-catalog/1",
            #[cfg(any(test, target_os = "linux"))]
            Self::Postgres => "rustflow.postgres-accepted-catalog/1",
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Sqlite => "SQLite",
            #[cfg(any(test, target_os = "linux"))]
            Self::Postgres => "PostgreSQL",
        }
    }
}

#[cfg(test)]
#[test]
#[ignore = "explicit disposable archive export fixture for the static browser integration"]
fn catalog_archive_browser_fixture() {
    use flow_store::native_history::HistoryOutbox;
    let mut store =
        SqliteTaskStore::open(Path::new(&std::env::var_os("CATALOG_TEST_DB").unwrap())).unwrap();
    let archive = HistoryArchive::open(Path::new(
        &std::env::var_os("CATALOG_TEST_ARCHIVE").unwrap(),
    ))
    .unwrap();
    let batch = store.reserve_history(1).unwrap().unwrap();
    let durable = archive.publish(&batch).unwrap();
    if std::env::var_os("CATALOG_TEST_ACK").is_some() {
        store.acknowledge_history(&durable).unwrap();
    }
    println!("CATALOG_FIXTURE_BATCH {}", batch.batch_id);
}

pub(super) fn execute(args: &[OsString]) -> Result<Value, Error> {
    if let [verb, keys @ ..] = args
        && verb == "check-sqlite"
    {
        return check_sqlite(keys);
    }
    if let [verb, keys @ ..] = args
        && verb == "invocation-sqlite"
    {
        return invocation_detail::execute(keys);
    }
    #[cfg(target_os = "linux")]
    if let [verb, rest @ ..] = args
        && verb == "export-workspace-sqlite"
    {
        let (options, rest) = export_options(rest)?;
        let [destination, dbs @ ..] = rest else {
            return Err(Error("INVALID_ARGUMENTS"));
        };
        return workspace::export(Path::new(destination), dbs, false, &options);
    }
    let [verb, db, destination, run, rest @ ..] = args else {
        return Err(Error("INVALID_ARGUMENTS"));
    };
    if verb == "export-sqlite" {
        refuse_engine_source(Path::new(db))?;
    }
    if verb == "export-sqlite"
        && (has_ordinary_ancestry(rest) || rest.iter().any(|arg| arg == "--receipt-lineage"))
    {
        return export_sqlite(Path::new(db), Path::new(destination), run, rest, false);
    }
    if verb == "export-sqlite"
        && rest.iter().any(|arg| {
            arg == "--exact-capture-window-check" || arg == "--exact-capture-window-delivery"
        })
    {
        #[cfg(target_os = "linux")]
        return capture_window::execute(Path::new(db), Path::new(destination), run, rest);
        #[cfg(not(target_os = "linux"))]
        return Err(Error("INVALID_ARGUMENTS"));
    }
    if verb == "export-sqlite" && rest.iter().any(|arg| arg == "--exact-consumption") {
        #[cfg(target_os = "linux")]
        return exact_consumption::execute(Path::new(db), Path::new(destination), run, rest);
        #[cfg(not(target_os = "linux"))]
        return Err(Error("INVALID_ARGUMENTS"));
    }
    if verb == "export-sqlite" && rest.iter().any(|arg| arg == "--exact-check") {
        return exact_check::execute(Path::new(db), Path::new(destination), run, rest);
    }
    #[cfg(target_os = "linux")]
    if verb == "export-sqlite" && rest.iter().any(|arg| arg == "--exact-capture-window") {
        return capture_window::execute(Path::new(db), Path::new(destination), run, rest);
    }
    if verb != "export-sqlite" {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    export_sqlite(Path::new(db), Path::new(destination), run, rest, false)
}

#[cfg(target_os = "linux")]
#[allow(dead_code, reason = "installed flow-local entry point")]
pub(crate) fn publish_postgres_installed(
    destination: &Path,
    run: &str,
    read: CatalogAcceptedRun,
    details: Details,
    archive: Option<(&str, ArchiveReader<'_>)>,
) -> Result<Value, Error> {
    export_with_archive_reader(
        NativeBackend::Postgres,
        destination,
        run,
        read,
        archive.map(|(binding, verify)| (verify, Some(binding))),
        None,
        details,
    )
}

#[cfg(target_os = "linux")]
#[allow(dead_code, reason = "installed flow-local entry point")]
pub(crate) fn publish_postgres_packed(
    destination: &Path,
    run: &str,
    read: CatalogAcceptedRun,
    archive: &flow_store::native_task::history_scope::LocalHistoryArchive,
    binding: &str,
    layout: &flow_model::native_history::ObjectPin,
) -> Result<Value, Error> {
    use flow_store::native_task::history_scope::packed_run_detail;
    let verify = |batch: &OutcomeBatch| {
        archive
            .read_acknowledged_manifest(batch)
            .map_err(|_| ARCHIVE_UNAVAILABLE)
    };
    let (rows, _) = archive
        .read_acknowledged_pack(layout, &read.archives)
        .map_err(|_| ARCHIVE_UNAVAILABLE)?;
    let detail = packed_run_detail(run, &read.archives, rows).map_err(|_| ARCHIVE_UNAVAILABLE)?;
    let generation = new_generation()?;
    let mut pages = Vec::new();
    let run_ranges = seal_run(&mut pages, &generation, run, detail.clone())?;
    let mut manifests = Vec::new();
    let mut acks = Vec::new();
    for batch in &read.archives {
        let bytes = verify(batch)?;
        let reference =
            catalog::member_reference(&generation, MemberKind::ArchiveManifest, &bytes)?;
        manifests.push((bytes, reference));
        acks.push((
            &batch.batch_id,
            batch.manifest.as_ref().ok_or(ARCHIVE_UNAVAILABLE)?,
        ));
    }
    let selection = json!([
        "rustflow.postgres-packed-static-selection/1",
        read.deployment,
        binding,
        layout,
        detail,
        acks,
    ]);
    let bytes = serde_json::to_vec(&selection).map_err(|_| ARCHIVE_UNAVAILABLE)?;
    let cut = identity::blob_digest(&bytes);
    let root = json!({"format":FORMAT,"mode":"export","generation":generation,
        "native":{"workspace":read.deployment.namespace,"incarnation":read.deployment.incarnation,
            "read_cut":&cut[7..],"cut_kind":"selected-native-sha256"},
        "freshness":{"captured_at":read.captured_at,"stale_after_seconds":null},
        "coverage":{"native":"partial","archive":"partial","observed":"unknown",
            "archive_watermark":null,"observed_watermark":null,
            "note":"Selected packed PostgreSQL outcomes only; original ACK copies remain retained."},
        "observation":null,"archives":manifests.iter().map(|(_, pin)| pin).collect::<Vec<_>>(),
        "indexes":{"asset":[],"run":run_ranges,"observed":[]},
        "packed_layout":layout,"postgres_archive_retention":{"binding":binding,"run":run,"previous":null},
    });
    let prepared = prepare_root(destination, &generation, &pages, &manifests, &root)?;
    archive
        .read_acknowledged_pack(layout, &read.archives)
        .map_err(|_| ARCHIVE_UNAVAILABLE)?;
    if archive.binding().map_err(|_| ARCHIVE_UNAVAILABLE)? != binding {
        return Err(ARCHIVE_UNAVAILABLE);
    }
    switch_root(&prepared, Some((&verify, &read.archives)), sync_dir)?;
    Ok(
        json!({"generation":generation,"native":root["native"],"observation":null,
        "coverage":root["coverage"]}),
    )
}

#[cfg(target_os = "linux")]
#[allow(dead_code, reason = "installed flow-local entry point")]
pub(crate) fn export_sqlite_installed(args: &[OsString]) -> Result<Value, Error> {
    let [db, destination, run, rest @ ..] = args else {
        return Err(Error("INVALID_ARGUMENTS"));
    };
    let db = Path::new(db);
    crate::private_operator_config::validate_private_database(
        db,
        rustix::process::geteuid().as_raw(),
    )
    .map_err(|_| Error("CATALOG_SOURCE_FAILED"))?;
    refuse_engine_source(db)?;
    export_sqlite(db, Path::new(destination), run, rest, true)
}

/// `export-sqlite` reads old-route stores only. An execution-engine database
/// holds every run in one deployment: its runs, receipts, supplied DATA
/// inputs and their impact are published by `export-workspace`, and one
/// consumer's exact ancestry is `rflow catalog upstream`. Nothing is written.
pub(crate) const ENGINE_SOURCE: Error = Error(
    "CATALOG_ENGINE_SOURCE: an execution-engine database is published with \
     `rflow catalog export-workspace DIRECTORY DB...`; its run view shows each \
     receipt's lineage and impact, and `rflow catalog upstream DB TASK ATTEMPT` \
     returns one consumer's exact ancestry",
);

fn refuse_engine_source(db: &Path) -> Result<(), Error> {
    match flow_store::v2::SqliteStore::open_read_only(db) {
        Ok(_) => Err(ENGINE_SOURCE),
        Err(_) => Ok(()),
    }
}

/// Installed entry point for already-read PostgreSQL workspace sources.
#[cfg(target_os = "linux")]
#[allow(dead_code, reason = "installed flow-local entry point")]
pub(crate) fn publish_workspace_postgres(
    destination: &Path,
    sources: Vec<flow_store::native_task::CatalogWorkspaceSource>,
    options: &ExportOptions,
) -> Result<Value, Error> {
    workspace::publish(destination, sources, options)
}

pub(crate) use workspace::ExportOptions;

/// The leading options of a workspace export, in any order, each at most
/// once: `--failure-messages` (publish each failed attempt's redacted
/// message beside its class; by default only the class),
/// `--runs-per-flow N` and `--days N` (the run window; both default to the
/// project defaults, 200 and 30) and `--keep-generations N` (prune after
/// the head moves; by default keep every complete generation).
pub(crate) fn export_options(args: &[OsString]) -> Result<(ExportOptions, &[OsString]), Error> {
    const USAGE: Error = Error("INVALID_ARGUMENTS");
    let mut options = ExportOptions::default();
    let mut seen = std::collections::BTreeSet::new();
    let mut rest = args;
    loop {
        let number = |value: Option<&OsString>, max: u32| {
            value
                .and_then(|v| v.to_str())
                .filter(|v| !v.is_empty() && v.bytes().all(|b| b.is_ascii_digit()))
                .and_then(|v| v.parse::<u32>().ok())
                .filter(|n| *n <= max)
                .ok_or(USAGE)
        };
        let Some(flag) = rest.first().and_then(|f| f.to_str()) else {
            break;
        };
        let taken = match flag {
            "--failure-messages" => {
                options.failure_messages = true;
                1
            }
            "--runs-per-flow" => {
                options.window.runs_per_flow = number(rest.get(1), workspace::MAX_WINDOW_RUNS)?;
                2
            }
            "--days" => {
                options.window.days = number(rest.get(1), workspace::MAX_WINDOW_DAYS)?;
                2
            }
            "--keep-generations" => {
                let keep = number(rest.get(1), 1_000_000)?;
                if keep == 0 {
                    return Err(USAGE);
                }
                options.keep_generations = Some(keep);
                2
            }
            _ => break,
        };
        if !seen.insert(flag) {
            return Err(USAGE);
        }
        rest = &rest[taken..];
    }
    if !options.window.valid() {
        return Err(USAGE);
    }
    Ok((options, rest))
}

/// Installed entry point: one workspace catalog from execution-engine (v2)
/// deployment snapshots read by the shared reader, `(snapshot, backend)`,
/// with the export options `options` (as [`export_options`] reads them).
#[cfg(target_os = "linux")]
#[allow(dead_code, reason = "installed flow-local entry point")]
pub(crate) fn publish_engine_workspace(
    destination: &Path,
    snapshots: &[(flow_store_api::read::Snapshot, &'static str)],
    options: &[OsString],
) -> Result<Value, Error> {
    let (options, []) = export_options(options)? else {
        return Err(Error("INVALID_ARGUMENTS"));
    };
    let sources = snapshots
        .iter()
        .map(|(snapshot, backend)| engine_source::source(snapshot, backend))
        .collect::<Result<Vec<_>, _>>()?;
    workspace::publish(destination, sources, &options)
}

/// Installed entry point: whether [`publish_engine_workspace`] with these
/// snapshots and options would change `destination`. Reads only.
#[cfg(target_os = "linux")]
#[allow(dead_code, reason = "installed flow-local entry point")]
pub(crate) fn pending_engine_workspace(
    destination: &Path,
    snapshots: &[(flow_store_api::read::Snapshot, &'static str)],
    options: &[OsString],
) -> Result<bool, Error> {
    let (options, []) = export_options(options)? else {
        return Err(Error("INVALID_ARGUMENTS"));
    };
    let sources = snapshots
        .iter()
        .map(|(snapshot, backend)| engine_source::source(snapshot, backend))
        .collect::<Result<Vec<_>, _>>()?;
    workspace::pending(destination, sources, &options)
}

/// Installed entry point: prune the generations of `destination` beyond
/// `keep`, or with `dry_run` list them (`rflow maintenance run`).
#[cfg(target_os = "linux")]
#[allow(dead_code, reason = "installed flow-local entry point")]
pub(crate) fn prune_engine_workspace(
    destination: &Path,
    keep: Option<u32>,
    dry_run: bool,
) -> Result<Vec<String>, Error> {
    workspace::prune(destination, keep, dry_run)
}

/// Installed entry point: one multi-run workspace catalog from owner-private
/// native SQLite sources.
#[cfg(target_os = "linux")]
#[allow(dead_code, reason = "installed flow-local entry point")]
pub(crate) fn export_workspace_installed(args: &[OsString]) -> Result<Value, Error> {
    let (options, args) = export_options(args)?;
    let [destination, dbs @ ..] = args else {
        return Err(Error("INVALID_ARGUMENTS"));
    };
    workspace::export(Path::new(destination), dbs, true, &options)
}

fn export_sqlite(
    db: &Path,
    destination: &Path,
    run: &OsString,
    rest: &[OsString],
    installed: bool,
) -> Result<Value, Error> {
    if rest.iter().any(|arg| arg == "--receipt-lineage") {
        let [flag, incarnation, revision] = rest else {
            return Err(Error("INVALID_ARGUMENTS"));
        };
        if flag != "--receipt-lineage" {
            return Err(Error("INVALID_ARGUMENTS"));
        }
        return receipt_lineage::export(
            db,
            destination,
            run.to_str().ok_or(Error("INVALID_ARGUMENTS"))?,
            incarnation.to_str().ok_or(Error("INVALID_ARGUMENTS"))?,
            revision.to_str().ok_or(Error("INVALID_ARGUMENTS"))?,
        );
    }
    #[cfg(target_os = "linux")]
    if installed && rest.iter().any(|arg| arg == INACTIVE_ATTESTED_CAPTURE) {
        return export_inactive_attested_capture(db, destination, run, rest);
    }
    if has_ordinary_ancestry(rest) {
        let [flag, revision, task, attempt, inactive @ ..] = rest else {
            return Err(Error("INVALID_ARGUMENTS"));
        };
        if flag != "--ancestry" {
            return Err(Error("INVALID_ARGUMENTS"));
        }
        let [run, revision, task, attempt] = [run, revision, task, attempt]
            .map(|word| word.to_str().ok_or(Error("INVALID_ARGUMENTS")));
        let (scope, retained) = match inactive {
            [] => (CatalogAncestryScope::Active, None),
            #[cfg(target_os = "linux")]
            [flag, input, pin] if flag == RETAINED_UPSTREAM => (
                CatalogAncestryScope::Active,
                Some((
                    input.to_str().ok_or(Error("INVALID_ARGUMENTS"))?,
                    Path::new(pin),
                )),
            ),
            [flag, incarnation] if flag == INACTIVE_LINKED => (
                CatalogAncestryScope::InactiveLinked(
                    incarnation.to_str().ok_or(Error("INVALID_ARGUMENTS"))?,
                ),
                None,
            ),
            _ => return Err(Error("INVALID_ARGUMENTS")),
        };
        let root = InvocationId {
            run: run?.into(),
            revision: revision?.into(),
            task: task?.into(),
        };
        let store =
            SqliteTaskStore::open_read_only(db).map_err(|_| Error("CATALOG_SOURCE_FAILED"))?;
        let (read, ancestry) = store
            .read_catalog_export_with_ordinary_ancestry(&root, attempt?, scope)
            .map_err(|_| Error("CATALOG_SELECTION_UNAVAILABLE"))?;
        drop(store);
        let retained_upstream = retained
            .map(|(input, pin)| {
                #[cfg(target_os = "linux")]
                {
                    let current = serde_json::to_value(&ancestry)
                        .map_err(|_| Error("INVALID_CATALOG_PAGE"))?;
                    retained_ancestry::link(destination, pin, input, &current)
                }
                #[cfg(not(target_os = "linux"))]
                {
                    let (_input, _pin): (&str, &Path) = (input, pin);
                    Err(Error("INVALID_ARGUMENTS"))
                }
            })
            .transpose()?;
        return export_selected_with_invocations(
            NativeBackend::Sqlite,
            destination,
            &root.run,
            read,
            None,
            None,
            Details {
                ordinary_ancestry: Some(ancestry),
                retained_upstream,
                ..Details::default()
            },
        );
    }
    if rest.iter().any(|arg| arg == "--supplied-inputs") {
        let [flag, asset, materialization, commit] = rest else {
            return Err(Error("INVALID_ARGUMENTS"));
        };
        if flag != "--supplied-inputs" {
            return Err(Error("INVALID_ARGUMENTS"));
        }
        let [run, asset, materialization, commit] = [run, asset, materialization, commit]
            .map(|word| word.to_str().ok_or(Error("INVALID_ARGUMENTS")));
        let (run, asset, materialization, commit) = (run?, asset?, materialization?, commit?);
        let store =
            SqliteTaskStore::open_read_only(db).map_err(|_| Error("CATALOG_SOURCE_FAILED"))?;
        let (read, supplied_inputs) = store
            .read_catalog_export_with_supplied_inputs(run, asset, materialization, commit, &[])
            .map_err(|_| Error("CATALOG_SELECTION_UNAVAILABLE"))?;
        drop(store);
        return export_selected_with_invocations(
            NativeBackend::Sqlite,
            destination,
            run,
            read,
            None,
            None,
            Details {
                supplied_inputs: Some(supplied_inputs),
                ..Details::default()
            },
        );
    }
    let (assets, observation) = match rest.iter().position(|a| a == "--observation") {
        Some(i) => (&rest[..i], Some(&rest[i + 1..])),
        None => (rest, None),
    };
    let (assets, archive_root, ids) = match assets.iter().position(|a| a == "--archive") {
        Some(i) => {
            let [dir, ids @ ..] = &assets[i + 1..] else {
                return Err(Error("INVALID_ARGUMENTS"));
            };
            if ids.is_empty() || ids.len() > MAX_CATALOG_BATCHES {
                return Err(Error("INVALID_ARGUMENTS"));
            }
            (&assets[..i], Some(Path::new(dir)), ids)
        }
        None => (assets, None, &[][..]),
    };
    let (assets, invocation_args) = match assets.iter().position(|a| a == "--invocations") {
        Some(i) => (&assets[..i], Some(&assets[i + 1..])),
        None => (assets, None),
    };
    if assets.len() > 4 || installed && archive_root.is_some() {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    let run = run.to_str().ok_or(Error("INVALID_ARGUMENTS"))?;
    let invocations = invocation_args
        .map(|args| invocation_detail::selection(run, args))
        .transpose()?
        .unwrap_or_default();
    let mut assets = assets
        .iter()
        .map(|s| {
            s.to_str()
                .map(str::to_owned)
                .ok_or(Error("INVALID_ARGUMENTS"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    assets.sort_unstable();
    if assets.windows(2).any(|w| w[0] == w[1]) {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    let mut batches = ids
        .iter()
        .map(|s| {
            s.to_str()
                .filter(|id| flow_model::native_task::valid_digest(id))
                .map(str::to_owned)
                .ok_or(Error("INVALID_ARGUMENTS"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    batches.sort_unstable();
    if batches.windows(2).any(|w| w[0] == w[1]) {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    let store = SqliteTaskStore::open_read_only(db).map_err(|_| Error("CATALOG_SOURCE_FAILED"))?;
    let (read, points) = store
        .read_catalog_export(run, &assets, &batches, &invocations)
        .map_err(|_| Error("CATALOG_SELECTION_UNAVAILABLE"))?;
    drop(store);
    let invocation_evidence = invocation_detail::project_selection(&invocations, &points);
    let observation = observation
        .map(|args| observed::capture(args, installed, destination))
        .transpose()?;
    export_selected_with_invocations(
        NativeBackend::Sqlite,
        destination,
        run,
        read,
        archive_root,
        observation,
        Details {
            invocations: invocation_evidence,
            ..Details::default()
        },
    )
}

#[cfg(target_os = "linux")]
fn export_inactive_attested_capture(
    db: &Path,
    destination: &Path,
    run: &OsString,
    args: &[OsString],
) -> Result<Value, Error> {
    use flow_model::native_task::{Deployment, valid_digest};
    use flow_runtime::operator_recovery::unix_inbox::trusted_parents;
    use flow_store::native_task::capture_event_time::{CatalogAttestedCaptureSelection, RUN};

    const INVALID: Error = Error("INVALID_ATTESTED_CAPTURE_PINS");
    let [scope, namespace, incarnation, archive, batch, flag, pins] = args else {
        return Err(INVALID);
    };
    if scope != INACTIVE_ATTESTED_CAPTURE || run != RUN || flag != "--attested-capture-pins" {
        return Err(INVALID);
    }
    let expected = Deployment {
        namespace: namespace.to_str().ok_or(INVALID)?.into(),
        incarnation: incarnation.to_str().ok_or(INVALID)?.into(),
    };
    let batch = batch
        .to_str()
        .filter(|id| valid_digest(id))
        .ok_or(INVALID)?;
    let uid = rustix::process::geteuid().as_raw();
    let archive = Path::new(archive);
    trusted_parents(&archive.join("manifest"), uid).map_err(|_| ARCHIVE_UNAVAILABLE)?;
    trusted_parents(&destination.join("catalog-v1.json"), uid).map_err(|_| IO)?;
    let destination = fs::canonicalize(destination).map_err(|_| IO)?;
    let copy_root = db.parent().ok_or(INVALID)?;
    if [copy_root, archive]
        .into_iter()
        .any(|path| path.starts_with(&destination) || destination.starts_with(path))
    {
        return Err(IO);
    }
    let pins: CatalogAttestedCaptureSelection =
        crate::private_operator_config::read_private_config(Path::new(pins), uid, 4096)
            .map_err(|_| INVALID)?;
    let store = SqliteTaskStore::open_read_only(db).map_err(|_| Error("CATALOG_SOURCE_FAILED"))?;
    let (read, point) = store
        .read_inactive_attested_capture_catalog(&expected, &pins, batch)
        .map_err(|_| Error("CATALOG_SELECTION_UNAVAILABLE"))?;
    drop(store);
    export_selected_with_invocations(
        NativeBackend::Sqlite,
        &destination,
        RUN,
        read,
        Some(archive),
        None,
        Details {
            attested_capture: Some(point),
            inactive_attested_capture: true,
            ..Details::default()
        },
    )
}

/// Installed entry point for the exact joined delivery publication.
#[cfg(target_os = "linux")]
#[allow(dead_code, reason = "installed flow-local entry point")]
pub(crate) fn export_capture(args: &[OsString]) -> Result<Value, Error> {
    let [db, destination, run, flag, pins] = args else {
        return Err(Error("INVALID_ARGUMENTS"));
    };
    if flag != "--pins" {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    let db = Path::new(db);
    crate::private_operator_config::validate_private_database(
        db,
        rustix::process::geteuid().as_raw(),
    )
    .map_err(|_| Error("CATALOG_SOURCE_FAILED"))?;
    capture_window::export_delivery(db, Path::new(destination), run, Path::new(pins))
}

#[derive(Default)]
pub(crate) struct Details {
    invocations: Option<Value>,
    exact_check: Option<exact_check::Projection>,
    consumption: Option<Value>,
    ordered_pass: Option<Value>,
    postgres_ordered: Option<Value>,
    #[cfg(target_os = "linux")]
    capture_window: Option<capture_window::Projection>,
    cross_run_delivery: Option<Value>,
    independent_delivery: Option<Value>,
    capture_lineage: Option<Value>,
    supplied_inputs: Option<CatalogSuppliedInputs>,
    ordinary_ancestry: Option<OrdinaryAncestry>,
    receipt_lineage: Option<CatalogReceiptLineage>,
    retained_upstream: Option<Value>,
    attested_capture: Option<Value>,
    inactive_attested_capture: bool,
}

#[cfg(target_os = "linux")]
impl Details {
    #[allow(dead_code, reason = "installed flow-local entry point")]
    pub(crate) fn postgres_ordered(
        read: flow_store_postgres::CatalogOrderedRead,
        merge_destination: Option<&Path>,
    ) -> Result<Self, Error> {
        use flow_model::protected_admission::{StableKey, WriteScope, WriteSet};
        use flow_store::{
            destination_inbox::{Inbox, orders::ReaderPins},
            native_task::CatalogConsumptionEvidence,
        };
        use flow_store_postgres::CatalogOrderedPoint;

        const UNAVAILABLE: Error = Error("CATALOG_SELECTION_UNAVAILABLE");
        let point = |point: &CatalogOrderedPoint,
                     destination: Option<&Path>|
         -> Result<Value, Error> {
            let input = exact_consumption::project(&point.input)?;
            let request = point.input.requested.capture.as_request();
            let effect = match &point.input.evidence {
                CatalogConsumptionEvidence::Unknown if destination.is_some() => {
                    return Err(UNAVAILABLE);
                }
                CatalogConsumptionEvidence::Unknown => Value::Null,
                CatalogConsumptionEvidence::Confirmed(proof) => {
                    let confirmation = &proof.confirmation;
                    let mut effect = json!({
                        "receipt_digest": confirmation.receipt_digest(),
                        "changed_rows": confirmation.changed_rows(),
                        "output_materialization": null,
                    });
                    if let Some(path) = destination {
                        let mut readers = request.readers.iter();
                        let (schema, reader) = readers.next().ok_or(UNAVAILABLE)?;
                        if readers.next().is_some() {
                            return Err(UNAVAILABLE);
                        }
                        let writes = WriteSet::new(
                            StableKey::new(confirmation.scope().namespace())?,
                            &[WriteScope::Resource(StableKey::new(request.target)?)],
                        )?;
                        let observation = Inbox::read_orders_merge_observation(
                            path,
                            &writes,
                            &ReaderPins {
                                source_schema: schema.clone(),
                                reader: reader.clone(),
                            },
                            confirmation,
                        )
                        .map_err(|_| UNAVAILABLE)?;
                        effect["target_observation"] = json!(observation);
                    }
                    effect
                }
            };
            Ok(json!({
                "input": input,
                "scope": {
                    "consumer": request.consumer, "target": request.target,
                    "target_incarnation": request.target_incarnation,
                    "generation": request.generation.to_string(), "digest": input["scope_digest"],
                },
                "attempt": point.fence.attempt, "epoch": point.fence.epoch.to_string(),
                "hold_generation": point.hold_generation.map(|generation| generation.to_string()),
                "effect": effect,
            }))
        };
        let completed_empty = read.completed_empty.map(|(commit, empty)| {
            json!({
                "commit": commit, "revision": empty.revision().map(|revision| revision.to_string()),
                "window": empty.window, "schema": empty.schema,
            })
        });
        Ok(Self {
            postgres_ordered: Some(json!({
                "format": "rustflow.catalog-postgres-ordered/1",
                "original": point(&read.original, merge_destination)?,
                "audit": point(&read.audit, None)?,
                "changed": read.changed.as_ref().map(|changed| point(changed, merge_destination)).transpose()?,
                "completed_empty": completed_empty,
            })),
            ..Self::default()
        })
    }

    #[allow(dead_code, reason = "installed flow-local entry point")]
    pub(crate) fn postgres(
        invocations: &[flow_model::native_task::InvocationId],
        points: &[Option<flow_store::native_task::CatalogInvocationEvidence>],
        supplied_inputs: Option<CatalogSuppliedInputs>,
        ordinary_ancestry: Option<OrdinaryAncestry>,
    ) -> Self {
        Self {
            invocations: invocation_detail::project_selection(invocations, points),
            supplied_inputs,
            ordinary_ancestry,
            ..Self::default()
        }
    }
}

type ArchiveReader<'a> = &'a dyn Fn(&OutcomeBatch) -> Result<Vec<u8>, Error>;

// The authenticated store read has already committed its read transaction.
// No backend connection enters projection/publication. The matching archive
// stays append-only; its directory handle is reused for both verifications.
fn export_selected_with_invocations(
    backend: NativeBackend,
    destination: &Path,
    run: &str,
    read: CatalogAcceptedRun,
    archive_root: Option<&Path>,
    observation: Option<observed::Capture>,
    details: Details,
) -> Result<Value, Error> {
    let archive = archive_root
        .map(HistoryArchive::open)
        .transpose()
        .map_err(|_| ARCHIVE_UNAVAILABLE)?;
    let verify = |batch: &OutcomeBatch| {
        archive
            .as_ref()
            .ok_or(ARCHIVE_UNAVAILABLE)?
            .read_acknowledged_manifest(batch)
            .map_err(|_| ARCHIVE_UNAVAILABLE)
    };
    export_with_archive_reader(
        backend,
        destination,
        run,
        read,
        archive
            .as_ref()
            .map(|_| (&verify as ArchiveReader<'_>, None)),
        observation,
        details,
    )
}

fn export_with_archive_reader(
    backend: NativeBackend,
    destination: &Path,
    run: &str,
    read: CatalogAcceptedRun,
    archive: Option<(ArchiveReader<'_>, Option<&str>)>,
    observation: Option<observed::Capture>,
    details: Details,
) -> Result<Value, Error> {
    if archive.is_some() == read.archives.is_empty() {
        return Err(ARCHIVE_UNAVAILABLE);
    }
    let generation = new_generation()?;
    let manifest_bytes = match archive {
        Some((verify, _)) => read.archives.iter().map(verify).collect::<Result<_, _>>()?,
        None => Vec::new(),
    };
    let mut projection = project_with_invocations(
        backend,
        &generation,
        run,
        &read,
        manifest_bytes,
        observation,
        details,
    )?;
    if let Some((_, Some(binding))) = archive {
        projection.root["postgres_archive_retention"] =
            json!({"binding":binding,"run":run,"previous":null});
    }
    publish_projection(
        destination,
        &generation,
        projection,
        archive.map(|(verify, _)| (verify, read.archives.as_slice())),
    )
}

fn new_generation() -> Result<String, Error> {
    let mut nonce = [0; 16];
    File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut nonce))
        .map_err(|_| Error("ENTROPY_FAILED"))?;
    Ok(format!("native-{}", identity::hex(&nonce)))
}

// Only typed, backend-specific projection happens above this boundary.
// The byte checks, durable staging and root switch are shared.
fn publish_projection(
    destination: &Path,
    generation: &str,
    Projection {
        pages,
        manifests,
        root,
    }: Projection,
    archive: Option<(ArchiveReader<'_>, &[OutcomeBatch])>,
) -> Result<Value, Error> {
    let prepared = prepare_root(destination, generation, &pages, &manifests, &root)?;
    switch_root(&prepared, archive, sync_dir)?;
    Ok(
        json!({"generation":generation,"native":root["native"],"observation":root["observation"],
        "coverage":root["coverage"]}),
    )
}

struct Projection {
    pages: Pages,
    manifests: Vec<(Vec<u8>, Value)>,
    root: Value,
}

fn project_with_invocations(
    backend: NativeBackend,
    generation: &str,
    run: &str,
    read: &CatalogAcceptedRun,
    manifest_bytes: Vec<Vec<u8>>,
    observation: Option<observed::Capture>,
    details: Details,
) -> Result<Projection, Error> {
    let manifests = manifest_bytes
        .into_iter()
        .map(|bytes| {
            let reference =
                catalog::member_reference(generation, MemberKind::ArchiveManifest, &bytes)?;
            Ok((bytes, reference))
        })
        .collect::<Result<Vec<_>, Error>>()?;
    let member_count: usize = read.archives.iter().map(|batch| batch.events.len()).sum();
    let mut pages = Vec::new();
    let mut asset_rows = Vec::new();
    let mut attempts = Vec::new();
    let mut receipts = Vec::new();
    for task in &read.tasks {
        let completion = &task.receipt.completion;
        let invocation = &completion.fence.invocation;
        for (id, status) in &task.attempts {
            attempts
                .push(json!({"id":id, "status": format!("{status} (task {})", invocation.task)}));
        }
        // Exact metadata identities used for the cut, not placed on the web.
        receipts.push(json!([
            invocation.revision,
            invocation.task,
            completion.commit,
            completion.outcome,
            completion.status
        ]));
    }
    let mut run_detail = json!({"id":run,"label":run,"status":"Retained accepted tasks only; overall run state not evaluated",
        "source_url":null,"attempts":attempts,"lineage":null});
    let exact_points = details.invocations.is_some();
    if let Some(evidence) = details.invocations {
        run_detail["status"] = json!(
            "Retained accepted tasks and exact invocation points only; overall run state not evaluated"
        );
        run_detail["invocation_evidence"] = evidence;
    }
    let exact_consumption = details.consumption.is_some();
    if let Some(evidence) = details.consumption {
        run_detail["consumption_evidence"] = evidence;
    }
    if let Some(evidence) = details.ordered_pass {
        run_detail["ordered_pass"] = evidence;
    }
    let postgres_ordered = details.postgres_ordered.is_some();
    if let Some(evidence) = details.postgres_ordered {
        run_detail["status"] =
            json!("Exact local ordered deliveries only; overall run state not evaluated");
        run_detail["postgres_ordered"] = evidence;
    }
    #[cfg(target_os = "linux")]
    if let Some(point) = details.capture_window {
        run_detail["capture_window"] =
            serde_json::to_value(point).map_err(|_| Error("INVALID_CATALOG_PAGE"))?;
    }
    if let Some(point) = details.cross_run_delivery {
        run_detail["status"] = json!(
            "Retained accepted tasks and one exact cross-run delivery hold; overall run state not evaluated"
        );
        run_detail["cross_run_delivery"] = point;
    }
    let independent_delivery = details.independent_delivery.is_some();
    if let Some(point) = details.independent_delivery {
        run_detail["status"] = json!(
            "Retained accepted tasks and two exact ordered deliveries; overall run state not evaluated"
        );
        run_detail["independent_delivery"] = point;
    }
    if let Some(point) = details.capture_lineage {
        run_detail["capture_lineage"] = point;
    }
    let exact_attested_capture = details.attested_capture.is_some();
    if let Some(point) = details.attested_capture {
        run_detail["status"] = if details.inactive_attested_capture {
            json!(
                "Original attested acceptance from an inactive SQLite deployment; overall run state not evaluated"
            )
        } else {
            json!("One original attested acceptance; overall run state not evaluated")
        };
        run_detail["attested_capture"] = point;
    }
    let exact_ancestry = details.ordinary_ancestry.is_some();
    let exact_receipt_lineage = details.receipt_lineage.is_some();
    if let Some(ancestry) = details.ordinary_ancestry {
        let mut ancestry =
            serde_json::to_value(ancestry).map_err(|_| Error("INVALID_CATALOG_PAGE"))?;
        if let Some(link) = details.retained_upstream {
            ancestry["retained_upstream"] = link;
        }
        run_detail["ordinary_ancestry"] = ancestry;
    }
    let exact_capture_window = run_detail.get("capture_window").is_some();
    // Hash the exact detail we will seal, including selected misses, holds,
    // and any checked passive points (including backlog gap annotations).
    let mut selection = vec![
        json!(backend.selection_domain()),
        json!(read.deployment),
        run_detail.clone(),
        json!(receipts),
        json!(read.assets),
        json!(
            read.archives
                .iter()
                .map(|b| (&b.batch_id, &b.manifest))
                .collect::<Vec<_>>()
        ),
    ];
    if let Some(graph) = details.receipt_lineage {
        let (directory, pinned_graph) =
            receipt_lineage::seal_graph(&mut pages, generation, read, graph)?;
        run_detail["receipt_lineage"] = directory;
        selection.push(pinned_graph);
    }
    let exact_check = details.exact_check.is_some();
    if let Some(check) = &details.exact_check {
        selection.push(json!([
            "rustflow.catalog-exact-check/1",
            check.evidence,
            check.asset_detail
        ]));
    }
    let supplied_inputs = details
        .supplied_inputs
        .map(serde_json::to_value)
        .transpose()
        .map_err(|_| Error("INVALID_CATALOG_PAGE"))?;
    if let Some(inputs) = &supplied_inputs {
        let [(_, version)] = read.assets.as_slice() else {
            return Err(Error("INVALID_CATALOG_PAGE"));
        };
        if inputs["materialization"] != *version {
            return Err(Error("INVALID_CATALOG_PAGE"));
        }
        selection.push(json!(["rustflow.catalog-supplied-inputs/1", inputs]));
    }
    let selected = serde_json::to_vec(&selection).map_err(|_| Error("INVALID_CATALOG_PAGE"))?;
    let digest = identity::blob_digest(&selected);
    let cut = &digest["sha256:".len()..];
    for (asset, version) in &read.assets {
        let mut detail = json!({
            "id":asset,"label":asset,"status":"Accepted native materialization (metadata only)",
            "source_url":null,"partitions":[{"key":"unpartitioned","version":version,"schema":null,"checks":null}],"lineage":null
        });
        if let Some(inputs) = &supplied_inputs {
            detail["supplied_inputs"] = inputs.clone();
        }
        let detail = seal(&mut pages, generation, PageKind::AssetDetail, detail)?;
        asset_rows.push(json!({"id":asset, "label":asset, "detail":detail}));
    }
    if let Some(check) = details.exact_check {
        let id = check.asset_detail["id"].clone();
        let detail = seal(
            &mut pages,
            generation,
            PageKind::AssetDetail,
            check.asset_detail,
        )?;
        asset_rows.push(json!({"id":id, "label":id, "detail":detail}));
    }
    let asset_ranges = ranges(&mut pages, generation, PageKind::AssetIndex, asset_rows)?;
    let run_ranges = seal_run(&mut pages, generation, run, run_detail)?;
    let (observation_cut, observed_ranges) = match observation {
        Some(capture) => capture.seal(&mut pages, generation)?,
        None => (Value::Null, Vec::new()),
    };
    let combined = !observation_cut.is_null();
    let archived = !manifests.is_empty();
    let source = backend.label();
    let note = format!(
        "One selected {source} run's accepted tasks{scope}. {}{}{} {} {}",
        if exact_points {
            "Exact invocation points only; unlisted invocations unknown. "
        } else {
            ""
        },
        if exact_consumption {
            "One exact retained consumption point only; independent destination finality not checked. "
        } else {
            ""
        },
        if exact_check && exact_capture_window {
            "One exact source capture window, independently scoped pending page, and exact materialization and evaluation selection from the same SQLite snapshot. Only verdicts for that version are shown; otherwise Unknown. General native lineage, checks and schemas not evaluated."
        } else if exact_check {
            "One exact materialization and evaluation selection, shown by native binding and coordinate. Only verdicts for that version are shown; otherwise Unknown. Native lineage and schema not evaluated."
        } else if exact_capture_window {
            "One exact source capture window and independently scoped pending page. General native lineage, checks and schemas not evaluated."
        } else if exact_attested_capture {
            "Original attested source prefix at the pinned evaluation second. No actual reads, version checks, consumption or general lineage evaluated."
        } else if independent_delivery {
            "One exact accepted source input and two independently scoped ordered deliveries. Independent destination finality, backlog, checks and general lineage not evaluated."
        } else if postgres_ordered {
            "Exact local merge and audit attempts with retained consumption, effect and hold evidence. Historical target observations are shown only when verified against the accepted merge receipt."
        } else if supplied_inputs.is_some() {
            "Two verified supplied execution inputs for one exact materialization. General native lineage, checks and schemas not evaluated."
        } else if exact_receipt_lineage {
            "Exact accepted task receipts and supplied DATA bindings for one revision. Actual reads, asset-version lineage, checks and schemas not evaluated."
        } else if exact_ancestry {
            "Supplied DATA ancestry for one exact attempt. Actual reads, general lineage, checks and schemas not evaluated."
        } else {
            "Native lineage, checks and schemas not evaluated."
        },
        if archived {
            format!(
                "Selected SQL-acknowledged archive manifests cover {member_count} accepted outcomes at the same native read cut; no completeness or archive watermark claimed."
            )
        } else {
            "No archive join.".into()
        },
        if observation_cut.is_array() {
            "Two independently registered observation sources at one observation cut, captured separately from native state; no cross-source identity join."
        } else if combined {
            "Observation source captured independently: no shared observation snapshot or cross-source identity join."
        } else {
            "No observation join."
        },
        scope = if exact_check
            || exact_consumption
            || exact_capture_window
            || exact_attested_capture
            || exact_ancestry
            || exact_receipt_lineage
            || independent_delivery
        {
            ""
        } else {
            " and explicitly selected unpartitioned materializations"
        },
    );
    let root = json!({"format":FORMAT,"mode":"export","generation":generation,
        "native":{"workspace":read.deployment.namespace,"incarnation":read.deployment.incarnation,
                  "read_cut":cut,"cut_kind":"selected-native-sha256"},
        "freshness":{"captured_at":read.captured_at,"stale_after_seconds":null},
        "coverage":{"native":"partial","archive":if archived {"partial"} else {"unknown"},"observed":if combined {"partial"} else {"unknown"},"archive_watermark":null,
                    "observed_watermark":null,"note":note},
        "observation":observation_cut,
        "archives":manifests.iter().map(|(_, r)| r).collect::<Vec<_>>(),"indexes":{"asset":asset_ranges,"run":run_ranges,"observed":observed_ranges}});
    Ok(Projection {
        pages,
        manifests,
        root,
    })
}

type Pages = Vec<(PageKind, Vec<u8>, Value)>;

fn seal_run(
    pages: &mut Pages,
    generation: &str,
    run: &str,
    run_detail: Value,
) -> Result<Vec<Value>, Error> {
    let detail = seal(pages, generation, PageKind::RunDetail, run_detail)?;
    ranges(
        pages,
        generation,
        PageKind::RunIndex,
        vec![json!({"id":run,"label":run,"detail":detail})],
    )
}

fn seal(pages: &mut Pages, generation: &str, kind: PageKind, data: Value) -> Result<Value, Error> {
    let (bytes, reference) = catalog::encode_page(generation, kind, data)?;
    pages.push((kind, bytes, reference.clone()));
    Ok(reference)
}

fn ranges(
    pages: &mut Pages,
    generation: &str,
    kind: PageKind,
    rows: Vec<Value>,
) -> Result<Vec<Value>, Error> {
    let Some(first) = rows.first().map(|row| row["id"].clone()) else {
        return Ok(Vec::new());
    };
    let last = rows.last().expect("nonempty")["id"].clone();
    let reference = seal(pages, generation, kind, Value::Array(rows))?;
    Ok(vec![json!({"first":first,"last":last,"ref":reference})])
}

fn create_file(path: &Path, bytes: &[u8]) -> Result<(), Error> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|_| IO)?;
    file.write_all(bytes)
        .and_then(|()| file.sync_all())
        .map_err(|_| IO)
}

fn sync_dir(path: &Path) -> Result<(), Error> {
    File::open(path).and_then(|f| f.sync_all()).map_err(|_| IO)
}

struct PreparedRoot {
    destination: PathBuf,
    generation_dir: PathBuf,
    guard: UnregisteredGuard,
}

fn prepare_root(
    destination: &Path,
    generation: &str,
    pages: &Pages,
    manifests: &[(Vec<u8>, Value)],
    root: &Value,
) -> Result<PreparedRoot, Error> {
    // Destination must be an existing trusted dedicated directory. No writers
    // outside the exporter may modify paths served by the static host.
    if !fs::symlink_metadata(destination).map_err(|_| IO)?.is_dir() {
        return Err(IO);
    }
    // The shared lock takes an exact absolute locator. Keep accepting ordinary
    // relative paths, but do not accept a symlink at the destination itself.
    let destination = fs::canonicalize(destination).map_err(|_| IO)?;
    let guard = UnregisteredGuard::acquire(&destination).map_err(|_| IO)?;
    #[cfg(target_os = "linux")]
    observed::reserve_transform_output(&destination, &guard, root)?;
    #[cfg(target_os = "linux")]
    let linked_root;
    #[cfg(target_os = "linux")]
    let root = if root.get("postgres_archive_retention").is_some() {
        linked_root = postgres_archive_retention::link_previous(&destination, root)?;
        &linked_root
    } else {
        root
    };
    let dir = destination.join("generations");
    match fs::create_dir(&dir) {
        Ok(()) => (),
        Err(error)
            if error.kind() == std::io::ErrorKind::AlreadyExists
                && fs::symlink_metadata(&dir).map_err(|_| IO)?.is_dir() => {}
        Err(_) => return Err(IO),
    }
    let generation_dir = dir.join(generation);
    fs::create_dir(&generation_dir).map_err(|_| IO)?;
    let page_dir = generation_dir.join("pages");
    fs::create_dir(&page_dir).map_err(|_| IO)?;
    for (kind, bytes, reference) in pages {
        let path = destination.join(catalog::member_path(
            generation,
            MemberKind::Page,
            reference,
        )?);
        create_file(&path, bytes)?;
        catalog::read_page(
            File::open(path).map_err(|_| IO)?,
            generation,
            *kind,
            reference,
        )?;
    }
    if !manifests.is_empty() {
        let directory = generation_dir.join("manifests");
        fs::create_dir(&directory).map_err(|_| IO)?;
        for (bytes, reference) in manifests {
            let relative =
                catalog::member_path(generation, MemberKind::ArchiveManifest, reference)?;
            let path = destination.join(relative);
            create_file(&path, bytes)?;
            let staged =
                flow_inspect::header::read_bounded(File::open(path).map_err(|_| IO)?, bytes.len())?;
            if staged != *bytes {
                return Err(IO);
            }
        }
        sync_dir(&directory)?;
    }
    for (name, bytes) in FRONTEND.files() {
        let path = destination.join(name);
        if path.exists() {
            // Do not replace the deployed reader in an existing view.
            let metadata = fs::symlink_metadata(&path).map_err(|_| IO)?;
            if !metadata.is_file()
                || metadata.len() != bytes.len() as u64
                || fs::read(path).map_err(|_| IO)? != bytes
            {
                return Err(IO);
            }
        } else {
            create_file(&path, bytes)?;
        }
    }
    let bytes = serde_json::to_vec(root).map_err(|_| IO)?;
    let sealed = generation_dir.join("root.json");
    create_file(&sealed, &bytes)?;
    fs::hard_link(sealed, generation_dir.join("root.tmp")).map_err(|_| IO)?;
    for path in [&page_dir, &generation_dir, &dir, &destination] {
        sync_dir(path)?;
    }
    Ok(PreparedRoot {
        destination,
        generation_dir,
        guard,
    })
}

fn switch_root(
    prepared: &PreparedRoot,
    selection: Option<(ArchiveReader<'_>, &[OutcomeBatch])>,
    sync_destination: impl FnOnce(&Path) -> Result<(), Error>,
) -> Result<(), Error> {
    if let Some((verify, batches)) = selection {
        for batch in batches {
            // The manifest pin binds the exact Parquet pin; the read verifies
            // both objects. Visibility still relies on append-only writers.
            verify(batch)?;
        }
    }
    prepared.guard.verify().map_err(|_| IO)?;
    fs::rename(
        prepared.generation_dir.join("root.tmp"),
        prepared.destination.join("catalog-v1.json"),
    )
    .map_err(|_| IO)?;
    // The new root may already have been served, even if the rename is not
    // durable. Never infer rejection or clean up on a lost final sync.
    sync_destination(&prepared.destination).map_err(|_| PUBLICATION_UNKNOWN)
}
