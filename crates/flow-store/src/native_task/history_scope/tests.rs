use std::{
    fs::{self, DirBuilder},
    os::unix::fs::{DirBuilderExt, PermissionsExt, symlink},
};

use flow_model::{
    native_history::{BatchManifest, OutcomeBatch},
    native_task::{
        Completion, Invocation, InvocationId, LossPolicy, OutcomeStatus, Rejection, TaskCommands,
    },
};

use super::*;
use crate::test_scratch::Scratch;

mod managed_catalog;

struct Fixture {
    root: Scratch,
    paths: Locators,
    deployment: Deployment,
    format: SidecarFormat,
}

impl Fixture {
    fn new() -> Self {
        Self::new_format(SidecarFormat::Managed)
    }

    fn new_format(format: SidecarFormat) -> Self {
        Self::with_namespace(format, "scope-test")
    }

    fn with_namespace(format: SidecarFormat, namespace: &str) -> Self {
        let root = Scratch::new("history-scope");
        let paths = Locators {
            native: root.path().join("native.sqlite"),
            archive: root.path().join("archive"),
            destination: root.path().join("catalog"),
            control: root.path().join("control"),
        };
        for dir in [&paths.archive, &paths.destination, &paths.control] {
            DirBuilder::new().mode(0o700).create(dir).unwrap();
        }
        let store = SqliteTaskStore::initialize(&paths.native, namespace).unwrap();
        let deployment = store.deployment().clone();
        Self {
            root,
            paths,
            deployment,
            format,
        }
    }

    fn enroll(&self) -> Result<String> {
        match self.format {
            SidecarFormat::Managed => enroll(self.paths.clone(), &self.deployment),
            _ => enroll_format(self.paths.clone(), &self.deployment, self.format),
        }
    }

    fn acquire(&self, scope: &str) -> Result<ScopeGuard> {
        match self.format {
            SidecarFormat::Managed => {
                ScopeGuard::acquire(self.paths.clone(), scope, &self.deployment)
            }
            _ => {
                ScopeGuard::acquire_format(self.paths.clone(), scope, &self.deployment, self.format)
            }
        }
    }

    fn accept(&self, task: &str) -> SqliteTaskStore {
        self.accept_in_run("run", task)
    }

    fn accept_in_run(&self, run: &str, task: &str) -> SqliteTaskStore {
        let mut store = SqliteTaskStore::open(&self.paths.native).unwrap();
        let worker = store.register_worker("export-fixture-worker").unwrap();
        let id = InvocationId {
            run: run.into(),
            revision: "revision".into(),
            task: task.into(),
        };
        store
            .submit(&Invocation {
                id: id.clone(),
                definition: blob_digest(b"definition"),
                inputs: blob_digest(b"inputs"),
                output_contract: blob_digest(b"ordinary"),
                loss_policy: LossPolicy::Hold,
            })
            .unwrap();
        let fence = store.claim(&id, &worker, 60_000).unwrap().unwrap().fence;
        store
            .complete(&Completion {
                fence,
                commit: task.into(),
                status: OutcomeStatus::Succeeded,
                outcome: blob_digest(task.as_bytes()),
            })
            .unwrap();
        store
    }
}

#[test]
fn run_export_bounds_the_whole_accepted_run_before_making_a_reservation() {
    let f = Fixture::new();
    let scope = f.enroll().unwrap();
    for index in 0..64 {
        f.accept(&format!("bounded-{index:02}"));
    }
    f.accept_in_run("other", "unrelated");
    let mut guard = f.acquire(&scope).unwrap();
    io_kind(
        guard.export_selected(64, Some("run"), |at| {
            if at == ExportBoundary::BeforeAck {
                return Err(io::Error::other("lost acknowledgement").into());
            }
            Ok(())
        }),
        io::ErrorKind::Other,
    );
    f.accept("new-65th");
    let RunHistoryExport::Acknowledged(pin) = guard.export_next_for_run(1, "run").unwrap() else {
        panic!("the original 64-member reservation must replay after the run grows");
    };
    let batch =
        BatchManifest::decode_pinned(&pin, &fs::read(f.paths.archive.join(&pin.path)).unwrap())
            .unwrap();
    assert_eq!(batch.member_ids.len(), 64);
    assert_eq!(
        guard.export_next_for_run(1, "run").unwrap(),
        RunHistoryExport::RunTooLarge
    );
    assert_eq!(
        guard.export_next_for_run(1, "missing").unwrap(),
        RunHistoryExport::NoWork
    );
    let pin = guard.export_next(2).unwrap().unwrap();
    let batch =
        BatchManifest::decode_pinned(&pin, &fs::read(f.paths.archive.join(&pin.path)).unwrap())
            .unwrap();
    assert_eq!(batch.member_ids, ["new-65th", "unrelated"]);
}

fn io_kind<T>(result: Result<T>, kind: io::ErrorKind) {
    assert!(matches!(result, Err(CommandError::Io(error)) if error.kind() == kind));
}

#[test]
fn exact_scope_reopens_and_serializes_independently_opened_handles() {
    let f = Fixture::new();
    let unregistered = UnregisteredGuard::acquire(&f.paths.destination).unwrap();
    io_kind(f.enroll(), io::ErrorKind::WouldBlock);
    io_kind(
        UnregisteredGuard::acquire(&f.paths.destination),
        io::ErrorKind::WouldBlock,
    );
    unregistered.verify().unwrap();
    drop(unregistered);

    let scope = f.enroll().unwrap();
    let mut guard = f.acquire(&scope).unwrap();
    io_kind(f.acquire(&scope), io::ErrorKind::WouldBlock);
    io_kind(
        UnregisteredGuard::acquire(&f.paths.destination),
        io::ErrorKind::WouldBlock,
    );
    assert!(!f.paths.destination.join("catalog-v1.json").exists());
    assert_eq!(guard.export_next(1).unwrap(), None);
    drop(guard);

    io_kind(
        UnregisteredGuard::acquire(&f.paths.destination),
        io::ErrorKind::PermissionDenied,
    );
    let fresh = f.acquire(&scope).unwrap();
    assert_eq!(
        fresh.open_active_native(true).unwrap().deployment(),
        &f.deployment,
    );
    drop(fresh);
    assert!(f.enroll().is_err());
    assert!(f.acquire(&scope).is_ok());
}

#[test]
fn refuses_unprovisioned_aliased_and_stale_requests() {
    let f = Fixture::new();
    let empty = "00000000000000000000000000000000";
    assert!(f.acquire(empty).is_err());
    assert!(!f.paths.destination.join(LOCK).exists());
    let scope = f.enroll().unwrap();
    assert!(f.acquire("unknown").is_err());
    let other = format!(
        "{}{}",
        if scope.starts_with('0') { '1' } else { '0' },
        &scope[1..]
    );
    assert!(f.acquire(&other).is_err());
    let mut stale = f.deployment.clone();
    stale.incarnation = "older-incarnation".into();
    assert!(ScopeGuard::acquire(f.paths.clone(), &scope, &stale).is_err());

    let mut paths = f.paths.clone();
    paths.archive = f.paths.archive.join(".");
    assert!(ScopeGuard::acquire(paths, &scope, &f.deployment).is_err());
    let alias = f.root.path().join("alias");
    symlink(f.root.path(), &alias).unwrap();
    let mut paths = f.paths.clone();
    paths.archive = alias.join("archive");
    assert!(ScopeGuard::acquire(paths, &scope, &f.deployment).is_err());
    let mut paths = f.paths.clone();
    paths.native = f.root.path().join("native-copy");
    fs::copy(&f.paths.native, &paths.native).unwrap();
    assert_eq!(
        SqliteTaskStore::open_read_only(&paths.native)
            .unwrap()
            .deployment(),
        &f.deployment
    );
    assert!(ScopeGuard::acquire(paths, &scope, &f.deployment).is_err());

    let hard = f.root.path().join("native-hardlink");
    fs::hard_link(&f.paths.native, &hard).unwrap();
    assert!(f.acquire(&scope).is_err());
}

#[test]
fn refuses_substitution_on_a_held_guard_and_on_reopen() {
    for entry_path in ["archive", "catalog", LOCK, MARKER, SIDECAR, "native.sqlite"] {
        let f = Fixture::new();
        let scope = f.enroll().unwrap();
        let guard = f.acquire(&scope).unwrap();
        let path = match entry_path {
            LOCK | MARKER => f.paths.destination.join(entry_path),
            SIDECAR => f.paths.control.join(entry_path),
            _ => f.root.path().join(entry_path),
        };
        let old = f.root.path().join("old-inode");
        fs::rename(&path, &old).unwrap();
        if old.is_dir() {
            DirBuilder::new().mode(0o700).create(&path).unwrap();
            if entry_path == "catalog" {
                // Even a directory with copied lock and managed marker bytes
                // cannot stand in for the originally provisioned destination.
                for name in [LOCK, MARKER] {
                    fs::copy(old.join(name), path.join(name)).unwrap();
                }
            }
        } else {
            fs::copy(&old, &path).unwrap();
        }
        assert!(guard.verify().is_err(), "{entry_path}");
        drop(guard);
        assert!(f.acquire(&scope).is_err(), "{entry_path}");
    }
}

#[test]
fn partial_enrollment_and_already_used_roots_fail_closed() {
    let f = Fixture::new();
    let visible = f.paths.destination.join("catalog-v1.json");
    symlink("missing", &visible).unwrap();
    assert!(f.enroll().is_err());
    assert!(!f.paths.destination.join(MARKER).exists());

    let f = Fixture::new();
    fs::set_permissions(&f.paths.control, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(f.enroll().is_err());
    assert!(!f.paths.destination.join(MARKER).exists());

    let f = Fixture::new();
    // An interrupted enrollment may have durably created just the marker,
    // or the marker and an empty/unreadable sidecar. Neither may fall back.
    drop(UnregisteredGuard::acquire(&f.paths.destination).unwrap());
    let scope = "00000000000000000000000000000000";
    let marker = f.paths.destination.join(MARKER);
    File::create(&marker).unwrap().sync_all().unwrap();
    io_kind(
        UnregisteredGuard::acquire(&f.paths.destination),
        io::ErrorKind::PermissionDenied,
    );
    fs::write(&marker, scope).unwrap();
    assert!(f.acquire(scope).is_err());
    fs::write(f.paths.control.join(SIDECAR), b"not an authority database").unwrap();
    assert!(f.acquire(scope).is_err());
    assert!(f.enroll().is_err());
    io_kind(
        UnregisteredGuard::acquire(&f.paths.destination),
        io::ErrorKind::PermissionDenied,
    );
}

#[test]
fn persisted_enrollment_does_not_grant_authority_to_an_inactive_native_file() {
    let f = Fixture::new();
    let scope = f.enroll().unwrap();
    let mut guard = f.acquire(&scope).unwrap();
    // Drive only the negative boundary in this disposable file, with the lock
    // held. No scoped deactivation, copy, or activation API is provided.
    guard
        .open_active_native(false)
        .unwrap()
        .deactivate()
        .unwrap();
    assert!(matches!(
        guard.export_next(1),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    drop(guard);
    assert!(matches!(
        f.acquire(&scope),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
}

#[test]
fn guarded_publish_and_reopen_ack_the_exact_batch_without_replacing_history() {
    let f = Fixture::new();
    let scope = f.enroll().unwrap();
    let mut native = f.accept("z-first");
    let raw = HistoryArchive::open(&f.paths.archive).unwrap();
    assert!(matches!(
        raw.export_next(&mut native, 1),
        Err(crate::native_history::ExportError::Archive(error))
            if error.kind() == io::ErrorKind::PermissionDenied
    ));
    let guard = f.acquire(&scope).unwrap();
    // Lose the command result after durable publish and before ACK.
    io_kind(
        guard.export(1, |at| {
            if at == ExportBoundary::BeforeAck {
                return Err(io::Error::other("injected lost publish result").into());
            }
            Ok(())
        }),
        io::ErrorKind::Other,
    );
    let reserved = native.reserve_history(256).unwrap().unwrap();
    assert_eq!(reserved.member_ids(), ["z-first"]);
    assert_eq!(reserved.source, f.deployment);
    assert!(reserved.manifest.is_none());
    assert_eq!(
        raw.publish(&reserved).err().unwrap().kind(),
        io::ErrorKind::PermissionDenied
    );
    let pins = raw.read_batch_references(&reserved).unwrap().unwrap();
    let snapshot = |pin: &ObjectPin| {
        let path = f.paths.archive.join(&pin.path);
        (fs::metadata(&path).unwrap(), fs::read(path).unwrap())
    };
    let original = snapshot(&pins.manifest);
    let parquet = snapshot(&pins.parquet);
    assert_eq!(
        BatchManifest::decode_pinned(&pins.manifest, &original.1)
            .unwrap()
            .member_ids,
        ["z-first"]
    );
    drop(guard);
    let native = f.accept("a-late");
    let mut fresh = f.acquire(&scope).unwrap();
    assert_eq!(
        fresh.export_next_for_run(1, "run").unwrap(),
        RunHistoryExport::Acknowledged(pins.manifest.clone())
    );
    let acknowledged = native.history_batch(&reserved.batch_id).unwrap().unwrap();
    assert_eq!(acknowledged.events, reserved.events);
    assert_eq!(acknowledged.manifest.as_ref(), Some(&pins.manifest));
    let late = fresh.export_next(1).unwrap().unwrap();
    assert_ne!(late, pins.manifest);
    let late = BatchManifest::decode_pinned(&late, &snapshot(&late).1).unwrap();
    assert_eq!(late.member_ids, ["a-late"]);
    assert!(fresh.export_next(1).unwrap().is_none());
    use std::os::unix::fs::MetadataExt;
    for (pin, before) in [(&pins.manifest, original), (&pins.parquet, parquet)] {
        let after = snapshot(pin);
        assert_eq!(before.0.ino(), after.0.ino());
        assert_eq!(before.1, after.1);
    }
}

#[test]
fn incarnation_transition_between_links_refuses_manifest_and_ack() {
    let f = Fixture::new();
    let scope = f.enroll().unwrap();
    let mut lifecycle = f.accept("race");
    lifecycle
        .conn
        .busy_timeout(std::time::Duration::ZERO)
        .unwrap();
    let guard = f.acquire(&scope).unwrap();
    let mut links = 0;
    let mut new = None;
    let result = guard.export(1, |at| {
        match at {
            ExportBoundary::LinkFenced => {
                // Independent SQLite handle: even the raw lifecycle write
                // cannot commit between the live epoch check and the link.
                assert!(matches!(
                    lifecycle.deactivate(),
                    Err(CommandError::Sqlite(rusqlite::Error::SqliteFailure(err, _)))
                        if err.code == rusqlite::ErrorCode::DatabaseBusy
                ));
            }
            ExportBoundary::BeforeLink => {
                links += 1;
                if links == 2 {
                    lifecycle.deactivate().unwrap();
                    new = Some(lifecycle.activate_restored().unwrap());
                }
            }
            ExportBoundary::LinkInstalled => {}
            ExportBoundary::BeforeAck => panic!("old epoch reached ACK"),
        }
        Ok(())
    });
    assert!(matches!(
        result,
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    let names: Vec<_> = fs::read_dir(&f.paths.archive)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(names.len(), 2);
    assert!(names.iter().any(|name| name.ends_with(".parquet")));
    assert!(names.iter().any(|name| name == MARKER));
    let mut new_store = SqliteTaskStore::open(&f.paths.native).unwrap();
    let reserved = new_store.reserve_history(1).unwrap().unwrap();
    assert_eq!(reserved.source, f.deployment);
    assert!(reserved.manifest.is_none());
    let path = OutcomeBatch::manifest_path(&reserved.batch_id).unwrap();
    drop(guard);
    assert!(f.acquire(&scope).is_err());
    assert!(ScopeGuard::acquire(f.paths.clone(), &scope, &new.unwrap()).is_err());
    assert!(!f.paths.archive.join(path).exists());
    assert_eq!(fs::read_dir(&f.paths.archive).unwrap().count(), 2);
}

#[test]
fn refuses_a_second_pairing_and_nonfresh_native_archive_history() {
    let f = Fixture::new();
    let scope = f.enroll().unwrap();
    let mut paths = f.paths.clone();
    for (dir, label) in [
        (&mut paths.archive, "archive2"),
        (&mut paths.destination, "catalog2"),
        (&mut paths.control, "control2"),
    ] {
        *dir = f.root.path().join(label);
        DirBuilder::new().mode(0o700).create(dir).unwrap();
    }
    assert!(enroll(paths.clone(), &f.deployment).is_err());
    assert!(f.acquire(&scope).is_ok());
    let other = SqliteTaskStore::initialize(&f.root.path().join("other.sqlite"), "other").unwrap();
    paths.native = f.root.path().join("other.sqlite");
    paths.archive = f.paths.archive.clone();
    assert!(enroll(paths, other.deployment()).is_err());

    let f = Fixture::new();
    let mut native = f.accept("old-batch");
    assert!(native.reserve_history(1).unwrap().is_some());
    assert!(f.enroll().is_err());
    assert!(!f.paths.archive.join(MARKER).exists());
}

#[test]
fn enrollment_respects_archive_lock_and_reopen_checks_sidecar_version() {
    let f = Fixture::new();
    // Release on the description, as product guards do: closing alone leaves
    // the lock held by a copy in a child another test thread is spawning.
    let existing_writer =
        crate::advisory_lock::Locked::shared(File::open(&f.paths.archive).unwrap()).unwrap();
    io_kind(f.enroll(), io::ErrorKind::WouldBlock);
    assert!(!f.paths.archive.join(MARKER).exists());
    drop(existing_writer);

    let scope = f.enroll().unwrap();
    let db = Connection::open(f.paths.control.join(SIDECAR)).unwrap();
    db.pragma_update(None, "user_version", VERSION + 1).unwrap();
    drop(db);
    assert!(matches!(f.acquire(&scope), Err(CommandError::Format)));
    assert_eq!(fs::read_dir(&f.paths.archive).unwrap().count(), 1);
}

/// Dropped destination, scope and local archive locks are released even while
/// a child spawned by another thread still holds a copy before `exec`.
#[test]
fn destination_and_archive_locks_reacquire_beside_spawning_children() {
    use crate::advisory_lock::tests::{RELEASE_CYCLES, refused_reacquires};
    let f = Fixture::new();
    let unregistered = refused_reacquires(|| UnregisteredGuard::acquire(&f.paths.destination));
    let local = f.root.path().join("local-archive");
    DirBuilder::new().mode(0o700).create(&local).unwrap();
    let archive = refused_reacquires(|| LocalHistoryArchive::acquire(&local, true));
    let scope = f.enroll().unwrap();
    let managed = refused_reacquires(|| f.acquire(&scope));
    assert_eq!(
        (unregistered, archive, managed),
        (0, 0, 0),
        "refused of {RELEASE_CYCLES} uncontended cycles each"
    );
}

#[test]
fn other_process_destination_holder_is_still_refused() {
    use crate::advisory_lock::tests::with_other_process_holder;
    let f = Fixture::new();
    let local = f.root.path().join("local-archive");
    DirBuilder::new().mode(0o700).create(&local).unwrap();
    with_other_process_holder(
        "native_task::history_scope::tests::destination_holder_child",
        &[
            ("RF_DESTINATION_LOCK_PATH", f.paths.destination.as_os_str()),
            ("RF_LOCAL_ARCHIVE_LOCK_PATH", local.as_os_str()),
        ],
        || {
            io_kind(
                UnregisteredGuard::acquire(&f.paths.destination),
                io::ErrorKind::WouldBlock,
            );
            io_kind(f.enroll(), io::ErrorKind::WouldBlock);
            io_kind(
                LocalHistoryArchive::acquire(&local, true),
                io::ErrorKind::WouldBlock,
            );
        },
    );
    drop(UnregisteredGuard::acquire(&f.paths.destination).unwrap());
    drop(LocalHistoryArchive::acquire(&local, true).unwrap());
}

#[test]
fn destination_holder_child() {
    let (Some(destination), Some(local)) = (
        std::env::var_os("RF_DESTINATION_LOCK_PATH"),
        std::env::var_os("RF_LOCAL_ARCHIVE_LOCK_PATH"),
    ) else {
        return;
    };
    let _destination = UnregisteredGuard::acquire(Path::new(&destination)).unwrap();
    let _archive = LocalHistoryArchive::acquire(Path::new(&local), true).unwrap();
    crate::advisory_lock::tests::hold_until_released();
}
