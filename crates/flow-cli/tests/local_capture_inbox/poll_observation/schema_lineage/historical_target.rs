//! Private warehouse-owner handoff for one sealed SQLite image, not a
//! consumption receipt or write grant. The inspector cannot supply a path.
use super::{
    DeclaredTransform, LIMIT, NAMESPACE, NativePoint, Refusal, deadline,
    owner_retention::{FencedResult, contract},
    schema_id,
};
use flow_model::{Error, artifact_ref::ArtifactRef};
use flow_store::{native_artifacts::LocalArtifacts, native_task::SqliteTaskStore};
use rustix::fs::{MemfdFlags, SealFlags, fcntl_add_seals, memfd_create};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    fs::{DirBuilder, File},
    io::{Seek, Write},
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
};

const OWNER: &str = "sample-orders-target-custody/v1";
const TASK: &str = "retain-orders-target-image";
const SLOT: &str = "target-image-descriptor";
const READER: &str = "sample-sqlite-orders-query-only-table-xinfo/v1";
pub(super) const ORIGINAL: &str = "sample-target-owner-original";
pub(super) const OTHER: &str = "sample-target-owner-other";
const IMAGE_LIMIT: u64 = 64 * 1024;
const QUERY: &str = "PRAGMA main.table_xinfo('orders');";

#[derive(Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Column {
    pub(super) cid: i64,
    pub(super) name: String,
    #[serde(rename = "type")]
    pub(super) affinity: String,
    pub(super) notnull: i64,
    pub(super) dflt_value: Option<String>,
    pub(super) pk: i64,
    pub(super) hidden: i64,
}

pub(super) struct TargetObservation {
    pub(super) version: String,
    pub(super) columns: Vec<Column>,
}

fn subject(native: &NativePoint, transform: &DeclaredTransform, incarnation: &str) -> String {
    schema_id(
        OWNER,
        &(
            native.digest(),
            &transform.binding,
            native.request.as_request().target,
            incarnation,
            READER,
        ),
    )
}

fn descriptor(subject: &str, image: &ArtifactRef) -> Vec<u8> {
    serde_json::to_vec(&(subject, image.to_value())).unwrap()
}

pub(super) struct TargetReader {
    root: PathBuf,
    sqlite: PathBuf,
    owner: FencedResult,
}

impl TargetReader {
    pub(super) fn observe(
        &self,
        store: &SqliteTaskStore,
        native: &NativePoint,
        transform: &DeclaredTransform,
        offered_commit: &str,
    ) -> Result<TargetObservation, Refusal> {
        let expected = subject(
            native,
            transform,
            native.request.as_request().target_incarnation,
        );
        if !self.owner.matches_subject(&expected) {
            return Err(Refusal::UnboundOwner);
        }
        let bundle = self
            .owner
            .lookup(store, offered_commit, &contract(OWNER, TASK, &[SLOT]))?;
        let reference = &bundle.proposal().slots()[SLOT];
        let held = LocalArtifacts::open(&self.root, NAMESPACE).map_err(target_io)?;
        let raw =
            held.read_verified(reference, LIMIT, deadline())
                .map_err(|error| match target_io(error) {
                    Refusal::UnavailableTarget => Refusal::UnavailableTarget,
                    _ => Refusal::UnboundOwner,
                })?;
        let (bound, image): (&str, Value) =
            serde_json::from_slice(&raw).map_err(|_| Refusal::UnboundOwner)?;
        let image = ArtifactRef::parse(&serde_json::to_vec(&image).unwrap())
            .map_err(|_| Refusal::UnboundOwner)?;
        if bound != expected
            || image.workspace_id() != reference.workspace_id()
            || image.local_blob_name().is_none()
            || descriptor(bound, &image) != raw
        {
            return Err(Refusal::UnboundOwner);
        }
        let bytes = held
            .read_verified(&image, IMAGE_LIMIT, deadline())
            .map_err(target_io)?;
        // Deserialize the actual verified slice, not a reopened name. A WAL
        // image cannot stand in for a self-contained rollback-mode snapshot.
        let columns = read_schema(&self.sqlite, &bytes)?;
        Ok(TargetObservation {
            version: image.blob_digest().into(),
            columns,
        })
    }
}

fn target_io(error: Error) -> Refusal {
    match error.0 {
        "ARTIFACT_UNAVAILABLE" | "ARTIFACT_IO" | "ARTIFACT_DEADLINE" => Refusal::UnavailableTarget,
        "ARTIFACT_LENGTH_MISMATCH"
        | "ARTIFACT_DIGEST_MISMATCH"
        | "ARTIFACT_CHANGED_DURING_VERIFY" => Refusal::WrongTargetVersion,
        _ => Refusal::IncompatibleTarget,
    }
}

fn read_schema(sqlite: &Path, bytes: &[u8]) -> Result<Vec<Column>, Refusal> {
    if !bytes.starts_with(b"SQLite format 3\0") || bytes.get(18..20) != Some(&[1, 1]) {
        return Err(Refusal::IncompatibleTarget);
    }
    let result = query_image(sqlite, bytes, QUERY).map_err(|_| Refusal::UnavailableTarget)?;
    if !result.status.success() {
        return Err(Refusal::IncompatibleTarget);
    }
    serde_json::from_slice(&result.stdout).map_err(|_| Refusal::IncompatibleTarget)
}

fn query_image(sqlite: &Path, bytes: &[u8], sql: &str) -> std::io::Result<Output> {
    let mut image = File::from(memfd_create(
        "sample-orders-verified-target",
        MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING,
    )?);
    image.write_all(bytes)?;
    image.rewind()?;
    fcntl_add_seals(
        &image,
        SealFlags::WRITE | SealFlags::GROW | SealFlags::SHRINK | SealFlags::SEAL,
    )?;
    sqlite_command(sqlite)
        .args(["-readonly", "-deserialize", "-json"])
        // Make the deserialized connection query-only after opening it.
        // -readonly alone does not do this; -cmd runs before deserialization.
        .args(["/proc/self/fd/0", "PRAGMA query_only=ON;", sql])
        .stdin(Stdio::from(image))
        .output()
}

fn sqlite_command(sqlite: &Path) -> Command {
    let mut command = Command::new(sqlite);
    command.args(["-batch", "-bail", "-init", "/dev/null"]);
    command
}

/// Kept by the fixture's fault injector, never used as reader inputs.
pub(super) struct Fixture {
    pub(super) reader: TargetReader,
    pub(super) other_reader: TargetReader,
    pub(super) db: PathBuf,
    pub(super) other_db: PathBuf,
    pub(super) image: PathBuf,
    pub(super) other_image: PathBuf,
    pub(super) descriptor: PathBuf,
    pub(super) other_descriptor: PathBuf,
}

impl Fixture {
    pub(super) fn provision(
        sqlite: &Path,
        root: &Path,
        store: &mut SqliteTaskStore,
        native: &NativePoint,
        transform: &DeclaredTransform,
    ) -> Self {
        let db = root.join("warehouse.sqlite");
        let other_db = root.join("other-warehouse.sqlite");
        let custody = root.join("warehouse-image-custody");
        DirBuilder::new().mode(0o700).create(&custody).unwrap();
        File::open(root).unwrap().sync_all().unwrap();
        let held = LocalArtifacts::initialize(&custody, NAMESPACE).unwrap();
        // The fixture supplier creates two databases before any observer
        // runs. Neither their shape nor their rows are derived from capture.
        let ddl = "CREATE TABLE orders(\
                   order_id INTEGER PRIMARY KEY, units INTEGER NOT NULL, warehouse_note TEXT\
                   ) STRICT;";
        let populate = |path: &Path, rows: &str| {
            let output = sqlite_command(sqlite)
                .arg(path)
                .arg(format!("{ddl}{rows}"))
                .output()
                .unwrap();
            assert!(output.status.success(), "{:?}", output.stderr);
            flow_inspect::header::read_bounded(File::open(path).unwrap(), IMAGE_LIMIT as usize)
                .unwrap()
        };
        let bytes = populate(&db, "");
        let other_bytes = populate(&other_db, "INSERT INTO orders VALUES(99, 1, NULL);");
        assert_ne!(bytes, other_bytes);
        assert_eq!(bytes.len(), other_bytes.len());
        assert_eq!(
            read_schema(sqlite, &bytes).unwrap(),
            read_schema(sqlite, &other_bytes).unwrap()
        );
        let refused_write =
            query_image(sqlite, &bytes, "INSERT INTO orders VALUES(17, 2, NULL);").unwrap();
        assert!(!refused_write.status.success());
        assert!(String::from_utf8_lossy(&refused_write.stderr).contains("readonly database"));
        let mut publish = |commit: &str, incarnation: &str, image: &[u8]| {
            let pin = held.install(image, IMAGE_LIMIT, deadline()).unwrap();
            let revision = subject(native, transform, incarnation);
            let manifest = held
                .install(descriptor(&revision, &pin).as_slice(), LIMIT, deadline())
                .unwrap();
            let contract = contract(OWNER, TASK, &[SLOT]);
            let owner = FencedResult::accept(
                store,
                &held,
                &contract,
                revision,
                commit,
                vec![(SLOT.into(), manifest.clone())],
            );
            let object_path = |reference: ArtifactRef| {
                custody
                    .join(reference.workspace_id())
                    .join(reference.local_blob_name().unwrap())
            };
            (
                TargetReader {
                    root: custody.clone(),
                    sqlite: sqlite.into(),
                    owner,
                },
                object_path(pin),
                object_path(manifest),
            )
        };
        let (reader, image, descriptor) = publish(
            ORIGINAL,
            native.request.as_request().target_incarnation,
            &bytes,
        );
        let (other_reader, other_image, other_descriptor) =
            publish(OTHER, "sample-warehouse-2", &other_bytes);
        Self {
            reader,
            other_reader,
            db,
            other_db,
            image,
            other_image,
            descriptor,
            other_descriptor,
        }
    }
}
