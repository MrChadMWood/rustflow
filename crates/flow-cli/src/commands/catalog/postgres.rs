//! One-shot export using an owner-provisioned Unix-socket reader.
use super::catalog::{
    Details,
    postgres_archive_retention::{RequiredArchiveObjects, UNAVAILABLE, read_chain, verify_head},
    publish_postgres_installed, publish_postgres_packed,
};
use crate::{
    private_operator_config::{read_private_config, validate_private_database},
    private_postgres_reader::SocketReader,
};
use flow_model::{
    Error,
    native_history::{MAX_MANIFEST_BYTES, ObjectPin, OutcomeBatch},
    native_task::{Deployment, InvocationId, valid_digest, valid_key},
};
use flow_runtime::operator_recovery::unix_inbox::trusted_parents;
use flow_store::{
    native_history::{MAX_PACK_BATCHES, PinnedBatchReadError},
    native_task::{
        CatalogAcceptedRun, CatalogAncestryScope, CatalogSuppliedInputSelection,
        MAX_CATALOG_BATCHES, MAX_CATALOG_INVOCATIONS, OrdinaryAncestry,
        history_scope::{LocalHistoryArchive, UnregisteredGuard},
        local_preview::valid_preview_asset_key,
        preview_materialization,
    },
};
use flow_store_postgres::{CatalogOrderedSelection, LOCAL_ORDERS_MERGE, PostgresTasks};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    path::{Path, PathBuf},
};

const INVALID: Error = Error("INVALID_CATALOG_POSTGRES_PROFILE");
const SOURCE: Error = Error("CATALOG_SOURCE_FAILED");
const SELECTION: Error = Error("CATALOG_SELECTION_UNAVAILABLE");
const ARCHIVE: Error = Error("CATALOG_ARCHIVE_UNAVAILABLE");
// Room for 64 exact triples with three maximum-length native keys each.
const MAX_PROFILE_BYTES: u64 = 32 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckProfile {
    version: u8,
    reader: SocketReader,
    namespace: String,
    deployment_incarnation: String,
    subject_commit: String,
    materialization_id: String,
    evaluation_commit: String,
}

pub(crate) fn check_postgres(args: &[OsString]) -> Result<Value, Error> {
    let [path] = args else {
        return Err(Error("INVALID_ARGUMENTS"));
    };
    let uid = rustix::process::geteuid().as_raw();
    let profile: CheckProfile =
        read_private_config(Path::new(path), uid, 8192).map_err(|_| INVALID)?;
    if profile.version != 1
        || !profile.reader.is_valid()
        || ![
            &profile.namespace,
            &profile.deployment_incarnation,
            &profile.subject_commit,
            &profile.evaluation_commit,
        ]
        .into_iter()
        .all(|key| valid_key(key))
        || !profile
            .materialization_id
            .strip_prefix("materialization:")
            .is_some_and(valid_digest)
    {
        return Err(INVALID);
    }
    let deployment = Deployment {
        namespace: profile.namespace,
        incarnation: profile.deployment_incarnation,
    };
    let mut client = profile
        .reader
        .connect("rustflow_exact_version_check", SOURCE)?;
    let (materialization, evaluation) = PostgresTasks::read_catalog_version_check(
        &mut client,
        &deployment,
        &profile.subject_commit,
        &profile.materialization_id,
        &profile.evaluation_commit,
    )
    .map_err(|_| SOURCE)?
    .ok_or(Error("CATALOG_VERSION_UNAVAILABLE"))?;
    flow_inspect::catalog::version_check_detail(
        &materialization,
        &profile.evaluation_commit,
        evaluation
            .as_ref()
            .map(|(receipt, checks)| (receipt, checks.as_slice())),
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProfileInvocation {
    run: String,
    revision: String,
    task: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AncestrySelection {
    run: String,
    revision: String,
    task: String,
    attempt: String,
    // Absence means the existing active route. An explicit null is invalid.
    #[serde(default, deserialize_with = "select_origin")]
    receipt_origin_incarnation: Option<String>,
    #[serde(default)]
    inactive_linked: bool,
}

fn select_origin<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Option<String>, D::Error> {
    String::deserialize(input).map(Some)
}

impl AncestrySelection {
    fn scope<'a>(&'a self, incarnation: &'a str) -> Result<CatalogAncestryScope<'a>, Error> {
        use CatalogAncestryScope::*;
        match (
            self.receipt_origin_incarnation.as_deref(),
            self.inactive_linked,
        ) {
            (None, false) => Ok(Active),
            (None, true) => Ok(InactiveLinked(incarnation)),
            (Some(origin), false) if valid_key(origin) && origin != incarnation => {
                Ok(PassiveNamedCopy(origin))
            }
            _ => Err(SELECTION),
        }
    }

    fn read(
        &self,
        client: &mut ::postgres::Client,
        deployment: &Deployment,
    ) -> Result<(CatalogAcceptedRun, OrdinaryAncestry), Error> {
        let root = InvocationId {
            run: self.run.clone(),
            revision: self.revision.clone(),
            task: self.task.clone(),
        };
        PostgresTasks::read_catalog_export_with_ordinary_ancestry(
            client,
            deployment,
            &root,
            &self.attempt,
            self.scope(&deployment.incarnation)?,
        )
        .map_err(|_| SELECTION)
    }
}

fn select_ancestry<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> Result<Option<AncestrySelection>, D::Error> {
    AncestrySelection::deserialize(input).map(Some)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ArchiveSelection {
    root: PathBuf,
    batches: Vec<ArchiveBatch>,
    packed_layout: Option<ObjectPin>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ArchiveBatch {
    batch_id: String,
    manifest: ObjectPin,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    version: u8,
    socket_dir: PathBuf,
    socket_owner_uid: u32,
    port: u16,
    database: String,
    reader_role: String,
    namespace: String,
    deployment_incarnation: String,
    run: String,
    assets: Vec<String>,
    #[serde(default)]
    invocations: Vec<ProfileInvocation>,
    supplied_inputs: Option<CatalogSuppliedInputSelection>,
    #[serde(default, deserialize_with = "select_ancestry")]
    ordinary_ancestry: Option<AncestrySelection>,
    ordered_consumption: Option<CatalogOrderedSelection>,
    ordered_merge_destination: Option<PathBuf>,
    archive: Option<ArchiveSelection>,
}

impl Profile {
    fn load(path: &Path) -> Result<Self, Error> {
        let uid = rustix::process::geteuid().as_raw();
        let mut profile: Self =
            read_private_config(path, uid, MAX_PROFILE_BYTES).map_err(|_| INVALID)?;
        if profile.version != 1
            || !profile.reader().is_valid()
            || ![&profile.namespace, &profile.deployment_incarnation]
                .into_iter()
                .all(|key| valid_key(key))
        {
            return Err(INVALID);
        }
        profile.assets.sort_unstable();
        if let Some(archive) = &mut profile.archive {
            archive
                .batches
                .sort_unstable_by(|a, b| a.batch_id.cmp(&b.batch_id));
        }
        if !valid_key(&profile.run)
            || profile.assets.len() > 4
            || (!profile.assets.is_empty() && profile.run != preview_materialization::RUN)
            || profile
                .assets
                .iter()
                .any(|key| !valid_preview_asset_key(key))
            || profile.assets.windows(2).any(|keys| keys[0] == keys[1])
            || profile.supplied_inputs.as_ref().is_some_and(|pins| {
                profile.run != preview_materialization::RUN
                    || profile.assets.len() != 1
                    || !profile.invocations.is_empty()
                    || !pins.is_valid()
            })
            || profile.archive.as_ref().is_some_and(|archive| {
                profile.run == preview_materialization::RUN
                    || !profile.assets.is_empty()
                    || profile.supplied_inputs.is_some()
                    || !(1..=MAX_CATALOG_BATCHES).contains(&archive.batches.len())
                    || archive.packed_layout.is_some()
                        && (!profile.invocations.is_empty()
                            || !(2..=MAX_PACK_BATCHES).contains(&archive.batches.len()))
                    || archive
                        .batches
                        .windows(2)
                        .any(|pair| pair[0].batch_id == pair[1].batch_id)
                    || archive.batches.iter().any(|batch| {
                        OutcomeBatch::manifest_path(&batch.batch_id).as_ref()
                            != Some(&batch.manifest.path)
                            || !valid_digest(&batch.manifest.sha256)
                            || !(1..=MAX_MANIFEST_BYTES).contains(&batch.manifest.size)
                    })
            })
            || profile.ordinary_ancestry.as_ref().is_some_and(|root| {
                profile.run != flow_store::native_task::local_preview::RUN
                    || root.run != profile.run
                    || !valid_digest(&root.revision)
                    || !valid_key(&root.task)
                    || !valid_key(&root.attempt)
                    || root.scope(&profile.deployment_incarnation).is_err()
                    || !profile.assets.is_empty()
                    || !profile.invocations.is_empty()
                    || profile.supplied_inputs.is_some()
                    || profile.archive.is_some()
            })
            || profile.ordered_consumption.is_some()
                && (profile.run != LOCAL_ORDERS_MERGE
                    || !profile.assets.is_empty()
                    || !profile.invocations.is_empty()
                    || profile.supplied_inputs.is_some()
                    || profile.ordinary_ancestry.is_some()
                    || profile.archive.is_some())
            || profile.ordered_merge_destination.is_some() && profile.ordered_consumption.is_none()
        {
            return Err(SELECTION);
        }
        Ok(profile)
    }

    fn reader(&self) -> SocketReader {
        SocketReader {
            socket_dir: self.socket_dir.clone(),
            socket_owner_uid: self.socket_owner_uid,
            port: self.port,
            database: self.database.clone(),
            reader_role: self.reader_role.clone(),
        }
    }

    fn deployment(&self) -> Deployment {
        Deployment {
            namespace: self.namespace.clone(),
            incarnation: self.deployment_incarnation.clone(),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkspaceProfile {
    version: u8,
    socket_dir: PathBuf,
    socket_owner_uid: u32,
    port: u16,
    database: String,
    reader_role: String,
    namespace: String,
    deployment_incarnation: String,
}

impl WorkspaceProfile {
    fn read(path: &Path) -> Result<flow_store::native_task::CatalogWorkspaceSource, Error> {
        let uid = rustix::process::geteuid().as_raw();
        let profile: Self = read_private_config(path, uid, 8192).map_err(|_| INVALID)?;
        let reader = SocketReader {
            socket_dir: profile.socket_dir,
            socket_owner_uid: profile.socket_owner_uid,
            port: profile.port,
            database: profile.database,
            reader_role: profile.reader_role,
        };
        if profile.version != 1
            || !reader.is_valid()
            || ![&profile.namespace, &profile.deployment_incarnation]
                .into_iter()
                .all(|key| valid_key(key))
        {
            return Err(INVALID);
        }
        let deployment = Deployment {
            namespace: profile.namespace,
            incarnation: profile.deployment_incarnation,
        };
        let client = reader.connect("rustflow_workspace_catalog", SOURCE)?;
        // The pinned deployment is the database's execution-engine
        // deployment or one in the old schema; a database may hold both.
        let mut client = match super::catalog::engine_source::postgres(client, &deployment)? {
            Ok(source) => return Ok(source),
            Err(client) => client,
        };
        PostgresTasks::read_workspace_catalog_source(&mut client, &deployment)
            .map_err(|_| SELECTION)
    }
}

/// Every run of up to eight PostgreSQL deployments of one workspace
/// (execution-engine or PreviewStore), each read by its SELECT-only Unix-socket
/// login in one snapshot, sealed as one workspace catalog generation.
pub(crate) fn export_workspace(args: &[OsString]) -> Result<serde_json::Value, Error> {
    let (options, args) = super::catalog::export_options(args)?;
    let [destination, profiles @ ..] = args else {
        return Err(Error("INVALID_ARGUMENTS"));
    };
    // Task source is an execution-engine export's (`export-engine`).
    if options.source {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    if profiles.is_empty() || profiles.len() > 8 {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    let sources = profiles
        .iter()
        .map(|profile| WorkspaceProfile::read(Path::new(profile)))
        .collect::<Result<Vec<_>, _>>()?;
    super::catalog::publish_workspace_postgres(Path::new(destination), sources, &options)
}

pub(crate) fn execute(args: &[OsString]) -> Result<serde_json::Value, Error> {
    let [profile, destination] = args else {
        return Err(Error("INVALID_ARGUMENTS"));
    };
    let profile = Profile::load(Path::new(profile))?;
    let reader = profile.reader();
    let deployment = profile.deployment();
    let mut invocations: Vec<_> = profile
        .invocations
        .into_iter()
        .map(|point| InvocationId {
            run: point.run,
            revision: point.revision,
            task: point.task,
        })
        .collect();
    invocations.sort_unstable();
    if invocations.len() > MAX_CATALOG_INVOCATIONS
        || (!invocations.is_empty() && profile.run == preview_materialization::RUN)
        || invocations
            .iter()
            .any(|id| id.run != profile.run || !id.is_valid())
        || invocations.windows(2).any(|ids| ids[0] == ids[1])
    {
        return Err(SELECTION);
    }
    let mut client = reader.connect("rustflow_static_catalog", SOURCE)?;
    if let Some(archive) = profile.archive {
        return export_archive(
            client,
            &deployment,
            &profile.run,
            Path::new(destination),
            archive,
            &invocations,
        );
    }
    let (read, details) = if let Some(selection) = profile.ordered_consumption {
        let (read, proof) =
            PostgresTasks::read_catalog_local_ordered(&mut client, &deployment, &selection)
                .map_err(|_| SELECTION)?;
        if let Some(path) = profile.ordered_merge_destination.as_deref() {
            validate_private_database(path, rustix::process::geteuid().as_raw())
                .map_err(|_| SELECTION)?;
        }
        (
            read,
            Details::postgres_ordered(proof, profile.ordered_merge_destination.as_deref())?,
        )
    } else if let Some(selection) = profile.ordinary_ancestry {
        let (read, ancestry) = selection.read(&mut client, &deployment)?;
        (read, Details::postgres(&[], &[], None, Some(ancestry)))
    } else if let Some(selection) = &profile.supplied_inputs {
        let [asset] = profile.assets.as_slice() else {
            return Err(SELECTION);
        };
        let (read, proof) = PostgresTasks::read_catalog_export_with_supplied_inputs(
            &mut client,
            &deployment,
            &profile.run,
            asset,
            selection,
        )
        .map_err(|_| SELECTION)?;
        (read, Details::postgres(&[], &[], Some(proof), None))
    } else {
        let (read, points) = PostgresTasks::read_catalog_export(
            &mut client,
            &deployment,
            &profile.run,
            &profile.assets,
            &invocations,
        )
        .map_err(|_| SELECTION)?;
        (read, Details::postgres(&invocations, &points, None, None))
    };
    drop(client);
    publish_postgres_installed(Path::new(destination), &profile.run, read, details, None)
}

pub(crate) fn passive_ordinary_upstream(args: &[OsString]) -> Result<Value, Error> {
    let [path, task, attempt] = args else {
        return Err(Error("INVALID_ARGUMENTS"));
    };
    let profile = Profile::load(Path::new(path))?;
    let deployment = profile.deployment();
    let reader = profile.reader();
    let selection = profile.ordinary_ancestry.ok_or(SELECTION)?;
    if selection.receipt_origin_incarnation.is_none()
        || task != selection.task.as_str()
        || attempt != selection.attempt.as_str()
    {
        return Err(SELECTION);
    }
    let mut client = reader.connect("rustflow_ordinary_ancestry", SOURCE)?;
    let (_, ancestry) = selection.read(&mut client, &deployment)?;
    Ok(json!({"scope": "ORDINARY_ACCEPTED_TASK_DATA", "ancestry": ancestry}))
}

fn export_archive(
    mut client: ::postgres::Client,
    deployment: &Deployment,
    run: &str,
    destination: &Path,
    selection: ArchiveSelection,
    invocations: &[InvocationId],
) -> Result<serde_json::Value, Error> {
    trusted_parents(&selection.root, rustix::process::geteuid().as_raw()).map_err(|_| ARCHIVE)?;
    let archive = LocalHistoryArchive::acquire(&selection.root, false).map_err(|_| ARCHIVE)?;
    let canonical_destination = std::fs::canonicalize(destination).map_err(|_| ARCHIVE)?;
    if canonical_destination.starts_with(&selection.root)
        || selection.root.starts_with(&canonical_destination)
    {
        return Err(ARCHIVE);
    }
    let binding = archive.binding().map_err(|_| ARCHIVE)?;
    let batches: Vec<_> = selection
        .batches
        .into_iter()
        .map(|batch| (batch.batch_id, batch.manifest))
        .collect();
    let (read, points) = PostgresTasks::read_catalog_export_with_archive(
        &mut client,
        deployment,
        run,
        &binding,
        &batches,
        invocations,
    )
    .map_err(|_| SELECTION)?;
    drop(client);
    if let Some(layout) = selection.packed_layout {
        return publish_postgres_packed(destination, run, read, &archive, &binding, &layout);
    }
    // The SQL reader is closed; this lock and descriptor stay pinned through
    // staging and the final check before renaming the head.
    let verify = |batch: &OutcomeBatch| {
        let bytes = archive
            .read_acknowledged_manifest(batch)
            .map_err(|_| ARCHIVE)?;
        if archive.binding().map_err(|_| ARCHIVE)? != binding {
            return Err(ARCHIVE);
        }
        Ok(bytes)
    };
    publish_postgres_installed(
        destination,
        run,
        read,
        Details::postgres(invocations, &points, None, None),
        Some((&binding, &verify)),
    )
}

pub(crate) fn inspect_retention(args: &[OsString]) -> Result<Value, Error> {
    let [profile, destination, option @ ..] = args else {
        return Err(Error("INVALID_ARGUMENTS"));
    };
    let include_older = match option {
        [] => false,
        [flag] if flag == "--include-older" => true,
        _ => return Err(Error("INVALID_ARGUMENTS")),
    };
    let profile = Profile::load(Path::new(profile))?;
    let selection = profile.archive.as_ref().ok_or(UNAVAILABLE)?;
    let destination = Path::new(destination);
    let uid = rustix::process::geteuid().as_raw();
    trusted_parents(&selection.root, uid).map_err(|_| UNAVAILABLE)?;
    trusted_parents(destination, uid).map_err(|_| UNAVAILABLE)?;
    let archive = LocalHistoryArchive::acquire(&selection.root, false).map_err(|_| UNAVAILABLE)?;
    let guard = UnregisteredGuard::inspect(destination).map_err(|_| UNAVAILABLE)?;
    let binding = archive.binding().map_err(|_| UNAVAILABLE)?;
    let deployment = profile.deployment();
    let chain = read_chain(destination, &deployment, &binding, include_older)?;
    let head = &chain[0];
    if head.run != profile.run
        || head.packed_layout != selection.packed_layout
        || !head.pins.iter().map(|(id, pin)| (id, pin)).eq(selection
            .batches
            .iter()
            .map(|batch| (&batch.batch_id, &batch.manifest)))
    {
        return Err(UNAVAILABLE);
    }
    let mut client = profile
        .reader()
        .connect("rustflow_catalog_retention", UNAVAILABLE)?;
    let selections: Vec<_> = chain
        .iter()
        .map(|item| (item.run.as_str(), item.pins.as_slice()))
        .collect();
    let batches = PostgresTasks::read_catalog_archive_retention(
        &mut client,
        &deployment,
        &binding,
        &selections,
    )
    .map_err(|_| UNAVAILABLE)?;
    let verify = |batch: &OutcomeBatch| {
        archive
            .inspect_acknowledged_manifest(batch)
            .map_err(|failure| {
                if let PinnedBatchReadError::Object { pin, error } = failure {
                    let reason = match error.kind() {
                        std::io::ErrorKind::NotFound => "missing",
                        std::io::ErrorKind::InvalidData => "wrong_version_or_corrupt",
                        _ => "unreadable",
                    };
                    // Only report the authenticated expected pin, never paths
                    // or data from the unexpected object or the OS error.
                    eprintln!(
                        "HISTORY_POSTGRES_RETENTION_OBJECT {}",
                        json!({"status":reason,"batch_id":batch.batch_id,"expected":pin})
                    );
                }
                UNAVAILABLE
            })
    };
    let mut reports = chain.iter().zip(&batches);
    let verify_pack = |layout: &ObjectPin, batches: &[OutcomeBatch]| {
        archive
            .read_acknowledged_pack(layout, batches)
            .map(|(_, parquet)| parquet)
            .map_err(|_| UNAVAILABLE)
    };
    let mut required = RequiredArchiveObjects::new();
    let mut report = json!({
        "format":"rustflow.postgres-catalog-archive-retention/1",
        "verification":"selected_acknowledged_archive_objects",
        "archive_binding":binding,
        "removal_authority":false,
    });
    for side in ["head", "previous", "older"] {
        if let Some((generation, batches)) = reports.next() {
            report[side] = generation.report(batches, verify, verify_pack, &mut required)?;
        }
    }
    guard.verify().map_err(|_| UNAVAILABLE)?;
    if archive.binding().map_err(|_| UNAVAILABLE)? != binding {
        return Err(UNAVAILABLE);
    }
    verify_head(destination, head)?;
    report["required_archive_objects"] = json!(required.into_values().collect::<Vec<_>>());
    Ok(report)
}
