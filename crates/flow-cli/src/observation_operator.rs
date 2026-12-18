//! Stock Linux owner commands for a bounded OpenLineage catalog over local
//! producer directories and owner-sealed exact S3 object versions.
#[path = "commands/observation_indexed.rs"]
mod indexed;

use crate::{
    observation_local_profile::{self, supported_registration, supported_sealed_registration},
    private_operator_config::read_private_file,
};
use flow_model::{
    Error,
    artifact_ref::ArtifactRef,
    observation::indexed::{SealedS3, standard_bundle_digest},
    profile::OperationalProfile,
};
use flow_runtime::{
    observation::sealed_s3, operator_recovery::unix_inbox::trusted_parents, s3_client::S3Store,
};
use flow_store::{Store, artifact_verification::read_configured_s3_version};
use indexed::{Operation, registration};
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    os::unix::fs::MetadataExt,
    path::Path,
    time::{Duration, Instant},
};

const INVALID: Error = Error("INVALID_OBSERVATION_ARGUMENTS");
const UNSAFE_SOURCE: Error = Error("UNSAFE_OBSERVATION_SOURCE");
const INVALID_REGISTRATION: Error = Error("INVALID_OBSERVATION_REGISTRATION");
/// Bound for the one exact-version GET of a sealed turn (connect, request,
/// response and body). A slower read records a retryable access refusal.
const S3_READ_DEADLINE: Duration = Duration::from_secs(30);

/// The owner's exact seal: one existing object version at the managed key
/// derived from this workspace and the digest. Not a credential.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct SealedObject {
    bucket: String,
    version_id: String,
    blob_digest: String,
    byte_count: u64,
    frame_count: u64,
}

fn register_sealed(
    workspace: &Path,
    profile: &OperationalProfile,
    uid: u32,
    intent: &str,
    registration_file: &Path,
    object_file: &Path,
) -> Result<Value, Error> {
    let raw = read_private_file(registration_file, uid, 4096).map_err(|_| INVALID_REGISTRATION)?;
    let registration = registration(&raw, profile)?;
    if !supported_sealed_registration(registration.value(), profile) {
        return Err(Error("UNSUPPORTED_OBSERVATION_CONTRACT"));
    }
    let raw = read_private_file(object_file, uid, 4096).map_err(|_| INVALID_REGISTRATION)?;
    let object: SealedObject = serde_json::from_slice(&raw).map_err(|_| INVALID_REGISTRATION)?;
    let mut store = Store::open(workspace, profile)?;
    let workspace_id =
        store.observation_invocation(|store, budget| store.indexed_workspace_id(budget))?;
    let reference = ArtifactRef::s3(
        &workspace_id,
        &object.blob_digest,
        object.byte_count,
        &object.bucket,
        &object.version_id,
    )
    .map_err(|_| INVALID_REGISTRATION)?;
    let seal = SealedS3::new(reference, object.frame_count).map_err(|_| INVALID_REGISTRATION)?;
    let key = seal
        .reference()
        .s3_object()
        .ok_or(INVALID_REGISTRATION)?
        .key
        .to_owned();
    let receipt = sealed_s3::register(&mut store, intent, &registration, &seal)?;
    Ok(json!({"receipt": receipt, "bucket": object.bucket, "key": key}))
}

/// Step a catalog of local and/or sealed S3 sources. The object store
/// configuration (endpoint, bucket, credentials, CA) is read only from its
/// owner-private file; nothing from it is reported.
fn step(
    workspace: &Path,
    profile: &OperationalProfile,
    intent: &str,
    catalog: &str,
    directory: Option<&Path>,
    object_store: Option<&Path>,
) -> Result<Value, Error> {
    let s3 = object_store
        .map(|path| S3Store::from_file(path).map_err(Error))
        .transpose()?;
    let mut capture = |reference: &ArtifactRef| {
        let s3 = s3
            .as_ref()
            .ok_or(Error("OBSERVATION_SOURCE_NOT_CONFIGURED"))?;
        // Registration already bound the reference to this workspace.
        let reader = s3.reader(reference.workspace_id());
        let deadline = Instant::now() + S3_READ_DEADLINE;
        read_configured_s3_version(&reader, reference, reference.byte_count(), deadline)
            .map_err(|error| Error(reader.diagnose(error)))
    };
    let capture: Option<&mut sealed_s3::ExactCapture<'_>> = if s3.is_some() {
        Some(&mut capture)
    } else {
        None
    };
    sealed_s3::step_catalog(
        &mut Store::open(workspace, profile)?,
        intent,
        catalog,
        directory,
        capture,
    )
}

fn text(value: &OsString) -> Result<&str, Error> {
    value.to_str().ok_or(INVALID)
}

fn catalog_pair(
    workspace: &Path,
    profile: &OperationalProfile,
    intent: &str,
    sources: [&str; 2],
) -> Result<Value, Error> {
    Store::open(workspace, profile)?.observation_invocation(|store, budget| {
        let mut load = |id| {
            let receipt = store
                .observation_read(id, budget)?
                .ok_or(Error("OBSERVATION_SCOPE_MISMATCH"))?;
            let payload = &receipt["record"]["payload"];
            let registration = &payload["data"]["registration"];
            if payload["kind"] != "IGENERATION"
                || !(supported_registration(registration, profile)
                    || supported_sealed_registration(registration, profile))
            {
                return Err(Error("OBSERVATION_SCOPE_MISMATCH"));
            }
            Ok(receipt)
        };
        let [first, second] = [load(sources[0])?, load(sources[1])?];
        let [a, b] = [&first, &second].map(|receipt| &receipt["record"]["payload"]["data"]);
        // Distinct physical identity or exact object, producer attribution
        // and root grant.
        // The comparison uses enrolled evidence without opening either root.
        if !observation_local_profile::independent_registrations(a, b) {
            return Err(Error("OBSERVATION_SCOPE_MISMATCH"));
        }
        store.indexed_catalog(intent, &sources.map(Value::from), budget)
    })
}

pub(crate) fn execute(args: &[OsString]) -> Result<Value, Error> {
    let [action, workspace, operands @ ..] = args else {
        return Err(INVALID);
    };
    let workspace = Path::new(workspace);
    let uid = rustix::process::geteuid().as_raw();
    let profile = observation_local_profile::load(workspace)?;
    let operation = match (text(action)?, operands) {
        ("init", [intent]) => {
            let receipt = Operation::Init(text(intent)?).run(workspace, &profile)?;
            return Ok(json!({
                "receipt": receipt,
                "operational_profile_id": profile.profile_id,
                "openlineage_bundle_digest": standard_bundle_digest(),
            }));
        }
        ("register", [intent, directory, file]) => {
            let raw = read_private_file(Path::new(file), uid, 4096)
                .map_err(|_| Error("INVALID_OBSERVATION_REGISTRATION"))?;
            let registration = registration(&raw, &profile)?;
            if !supported_registration(registration.value(), &profile) {
                return Err(Error("UNSUPPORTED_OBSERVATION_CONTRACT"));
            }
            let directory = Path::new(directory);
            trusted_parents(directory, uid).map_err(|_| UNSAFE_SOURCE)?;
            let meta = std::fs::symlink_metadata(directory).map_err(|_| UNSAFE_SOURCE)?;
            if !meta.is_dir() || meta.uid() != uid || meta.mode() & 0o7777 != 0o700 {
                return Err(UNSAFE_SOURCE);
            }
            return Operation::Register(text(intent)?, directory, &registration)
                .run(workspace, &profile);
        }
        ("catalog", [intent, source]) => {
            return Operation::Catalog(text(intent)?, &[json!(text(source)?)])
                .run(workspace, &profile);
        }
        ("catalog", [intent, first, second]) => {
            return catalog_pair(
                workspace,
                &profile,
                text(intent)?,
                [text(first)?, text(second)?],
            );
        }
        ("register-s3", [intent, registration, object]) => {
            return register_sealed(
                workspace,
                &profile,
                uid,
                text(intent)?,
                Path::new(registration),
                Path::new(object),
            );
        }
        ("step", [intent, catalog, rest @ ..]) => {
            let (directory, object_store) = match rest {
                [directory] => (Some(directory), None),
                [flag, config] if flag == "--object-store" => (None, Some(config)),
                [directory, flag, config] if flag == "--object-store" => {
                    (Some(directory), Some(config))
                }
                _ => return Err(INVALID),
            };
            return step(
                workspace,
                &profile,
                text(intent)?,
                text(catalog)?,
                directory.map(Path::new),
                object_store.map(Path::new),
            );
        }
        ("inspect", [catalog]) => Operation::Inspect(text(catalog)?),
        ("lineage-snapshot", [catalog, source]) => {
            Operation::Lineage(text(catalog)?, text(source)?)
        }
        ("intent", [intent]) => Operation::Intent(text(intent)?),
        _ => return Err(INVALID),
    };
    operation.run(workspace, &profile)
}
