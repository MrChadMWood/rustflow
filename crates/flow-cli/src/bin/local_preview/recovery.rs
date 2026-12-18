//! Recovery administration never loads user source or launches a worker.

use super::{Error, NAMESPACE, Result, absolute_path, store, write_response};
use flow_model::native_task::{Deployment, TaskCommands, valid_key};
use flow_store::{native_artifacts::LocalArtifacts, native_task::SqliteTaskStore};
use flow_store_postgres::{PostgresTasks, RetainedObjects};
use serde::Serialize;
use std::{
    ffi::{OsStr, OsString},
    path::PathBuf,
};
use store::{Backend, SocketEndpoint};

// Like owned_control::Acceptance, this boundary has no installed selector.
#[cfg(any(test, feature = "operator-shared-worker"))]
#[path = "recovery/prepared_ordinary.rs"]
pub(super) mod prepared_ordinary;

#[derive(Clone, Copy)]
pub(super) enum Operation {
    Status,
    Deactivate,
    Copy,
    Validate,
    Activate,
}

impl Operation {
    pub(super) fn parse(name: &OsStr) -> Option<Self> {
        Some(match name.to_str()? {
            "recovery-status" => Self::Status,
            "recovery-deactivate" => Self::Deactivate,
            "recovery-copy" => Self::Copy,
            "recovery-validate" => Self::Validate,
            "recovery-activate" => Self::Activate,
            _ => return None,
        })
    }
}

struct Request {
    backend: Backend,
    expected: Option<String>,
    target: Option<PathBuf>,
    root: Option<PathBuf>,
    /// Versioned S3 store configuration for a PostgreSQL cut whose accepted
    /// objects live in the configured bucket.
    object_store: Option<PathBuf>,
}

impl Request {
    fn parse(op: Operation, mut args: impl Iterator<Item = OsString>) -> Result<Self> {
        let (mut backend, mut expected, mut target, mut root) = (None, None, None, None);
        let mut object_store = None;
        while let Some(flag) = args.next() {
            let mut value = || {
                args.next()
                    .filter(|arg| !arg.is_empty() && !arg.as_encoded_bytes().starts_with(b"--"))
                    .ok_or(Error::Usage)
            };
            match flag.to_str() {
                Some("--db") if backend.is_none() => {
                    backend = Some(Backend::Sqlite(value()?.into()))
                }
                Some("--postgres") if backend.is_none() => backend = Some(Backend::Postgres),
                Some("--expect-incarnation")
                    if expected.is_none() && !matches!(op, Operation::Status) =>
                {
                    expected = Some(
                        value()?
                            .into_string()
                            .ok()
                            .filter(|id| valid_key(id))
                            .ok_or(Error::Usage)?,
                    );
                }
                Some("--target-db") if target.is_none() && matches!(op, Operation::Copy) => {
                    target = Some(value()?.into())
                }
                Some("--artifact-root")
                    if root.is_none()
                        && matches!(
                            op,
                            Operation::Copy | Operation::Validate | Operation::Activate
                        ) =>
                {
                    root = Some(absolute_path(value()?)?)
                }
                Some("--object-store")
                    if object_store.is_none()
                        && matches!(op, Operation::Validate | Operation::Activate) =>
                {
                    object_store = Some(absolute_path(value()?)?)
                }
                _ => return Err(Error::Usage),
            }
        }
        let backend = backend.ok_or(Error::Usage)?;
        let invalid_copy = matches!(op, Operation::Copy)
            && match &backend {
                Backend::Sqlite(_) => target.is_none(),
                Backend::Postgres => target.is_some(),
            };
        let invalid_store =
            object_store.is_some() && (root.is_some() || !matches!(backend, Backend::Postgres));
        if (!matches!(op, Operation::Status) && expected.is_none()) || invalid_copy || invalid_store
        {
            return Err(Error::Usage);
        }
        Ok(Self {
            backend,
            expected,
            target,
            root,
            object_store,
        })
    }
}

#[derive(Serialize)]
struct Report {
    version: u8,
    namespace: String,
    incarnation: String,
    active: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    source_incarnation: Option<String>,
}

pub(super) fn provision_postgres(mut args: impl Iterator<Item = OsString>) -> Result<u8> {
    if args.next().as_deref() != Some(OsStr::new("--artifact-root")) {
        return Err(Error::Usage);
    }
    let root = absolute_path(args.next().ok_or(Error::Usage)?)?;
    if args.next().is_some() {
        return Err(Error::Usage);
    }
    let endpoint = SocketEndpoint::from_env()?;
    endpoint.require_fresh()?;
    LocalArtifacts::initialize(&root, NAMESPACE).map_err(|_| Error::Artifact)?;
    let deployment = PostgresTasks::provision_local_json_preview(endpoint.connect(false)?)
        .map_err(|_| Error::PostgresProvision)?;
    write_response(&Report {
        version: 1,
        namespace: deployment.namespace,
        incarnation: deployment.incarnation,
        active: true,
        source_incarnation: None,
    })
    .map_err(|_| Error::PostgresProvision)?;
    Ok(0)
}

pub(super) fn run(op: Operation, args: impl Iterator<Item = OsString>) -> Result<u8> {
    let Request {
        backend,
        expected,
        target,
        root,
        object_store,
    } = Request::parse(op, args)?;
    let open_cas = |namespace: &str| {
        root.as_deref()
            .map(|path| LocalArtifacts::open(path, namespace))
            .transpose()
            .map_err(|_| Error::Artifact)
    };
    let expected = expected.as_deref().unwrap_or_default();
    let (deployment, active) = match backend {
        Backend::Sqlite(path) => match op {
            Operation::Status => store::open_sqlite_read_only(&path)?
                .local_preview_recovery_status()
                .map_err(|_| Error::Recovery)?,
            Operation::Copy => {
                let source = path.canonicalize().map_err(|_| Error::Recovery)?;
                let target = store::rerun_target(&source, &target.ok_or(Error::Usage)?)?;
                store::require_fresh_sqlite(&target)?;
                let cas = if root.is_some() {
                    let reader = store::open_sqlite_read_only(&source)?;
                    open_cas(&reader.deployment().namespace)?
                } else {
                    None
                };
                (
                    SqliteTaskStore::copy_local_preview(&source, &target, expected, cas.as_ref())
                        .map_err(|_| Error::Recovery)?,
                    false,
                )
            }
            _ => {
                let mut store = if matches!(op, Operation::Validate) {
                    SqliteTaskStore::open_read_only(&path)
                } else {
                    SqliteTaskStore::open(&path)
                }
                .map_err(|_| Error::Recovery)?;
                let cas = open_cas(&store.deployment().namespace)?;
                let deployment = match op {
                    Operation::Deactivate => store.deactivate_local_preview(expected),
                    Operation::Validate => {
                        store.validate_local_preview_restore(expected, cas.as_ref())
                    }
                    Operation::Activate => {
                        store.activate_local_preview_restore(expected, cas.as_ref())
                    }
                    _ => return Err(Error::Usage),
                }
                .map_err(|_| Error::Recovery)?;
                (deployment, matches!(op, Operation::Activate))
            }
        },
        Backend::Postgres => {
            let cas = open_cas(NAMESPACE)?;
            let bucket = object_store
                .as_deref()
                .map(super::object_io::s3::S3Store::from_file)
                .transpose()
                .map_err(Error::ObjectStore)?;
            let verify = |reference: &flow_model::artifact_ref::ArtifactRef,
                          limit: u64,
                          deadline: std::time::Instant| {
                let store = bucket
                    .as_ref()
                    .ok_or(flow_model::Error("OBJECT_STORE_REQUIRED"))?;
                super::object_io::ObjectStore::S3(store).verify(reference, limit, deadline)
            };
            let objects = if bucket.is_some() {
                RetainedObjects::VersionedS3(&verify)
            } else {
                RetainedObjects::Local(cas.as_ref())
            };
            let endpoint = SocketEndpoint::from_env()?;
            let mut client =
                endpoint.connect(matches!(op, Operation::Status | Operation::Validate))?;
            match op {
                Operation::Status => PostgresTasks::local_preview_recovery_status(&mut client)
                    .map_err(|_| Error::Recovery)?,
                _ => {
                    let deployment = match op {
                        Operation::Copy => PostgresTasks::stage_local_preview_copy(
                            &mut client,
                            expected,
                            cas.as_ref(),
                        ),
                        Operation::Deactivate => {
                            PostgresTasks::deactivate_local_preview(&mut client, expected)
                        }
                        Operation::Validate => {
                            PostgresTasks::validate_retained_restore(&mut client, expected, objects)
                        }
                        Operation::Activate => {
                            PostgresTasks::activate_retained_restore(&mut client, expected, objects)
                        }
                        _ => return Err(Error::Usage),
                    }
                    .map_err(|_| Error::Recovery)?;
                    (deployment, matches!(op, Operation::Activate))
                }
            }
        }
    };
    let Deployment {
        namespace,
        incarnation,
    } = deployment;
    write_response(&Report {
        version: 1,
        namespace,
        source_incarnation: (matches!(op, Operation::Copy) && incarnation != expected)
            .then(|| expected.to_owned()),
        incarnation,
        active,
    })?;
    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recovery_requires_exact_backend_and_explicit_mutation_pins() {
        let parse =
            |op, args: &[&str]| Request::parse(op, args.iter().copied().map(OsString::from));
        assert!(parse(Operation::Status, &["--postgres"]).is_ok());
        assert!(
            parse(
                Operation::Activate,
                &[
                    "--db",
                    "copy",
                    "--expect-incarnation",
                    "old",
                    "--artifact-root",
                    "/cas"
                ]
            )
            .is_ok()
        );
        for (op, args) in [
            (Operation::Status, &["--postgres", "--db", "copy"][..]),
            (Operation::Status, &["--db", "--postgres"]),
            (
                Operation::Status,
                &["--postgres", "--expect-incarnation", "old"],
            ),
            (
                Operation::Deactivate,
                &[
                    "--postgres",
                    "--expect-incarnation",
                    "old",
                    "--artifact-root",
                    "/cas",
                ],
            ),
            (
                Operation::Copy,
                &[
                    "--postgres",
                    "--target-db",
                    "copy",
                    "--expect-incarnation",
                    "old",
                ],
            ),
            (
                Operation::Copy,
                &["--db", "original", "--expect-incarnation", "old"],
            ),
            (Operation::Activate, &["--postgres"]),
            (
                Operation::Validate,
                &[
                    "--postgres",
                    "--expect-incarnation",
                    "old",
                    "--artifact-root",
                    "relative",
                ],
            ),
        ] {
            assert!(parse(op, args).is_err(), "{args:?}");
        }
    }
}
