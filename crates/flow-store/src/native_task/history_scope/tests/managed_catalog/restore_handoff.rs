//! Owner-private inactive restore and real native activation fixtures.

use super::*;
use crate::native_task::{
    history_scope::restore_handoff::{
        self as scoped, Handoff, Prepared, pending, preparation, prepare, reopen_source,
    },
    restore,
};

fn fixture() -> Fixture {
    Fixture::new_format(SidecarFormat::RestoreFixture)
}

fn active(store: &SqliteTaskStore) -> bool {
    scoped::active(store).unwrap()
}

#[test]
fn restore_sidecar_requires_explicit_opt_in_in_both_directions() {
    #[cfg(feature = "sqlite-deferral-candidate")]
    let native_version = 72;
    #[cfg(feature = "sqlite-mapped-admission-candidate")]
    let native_version = 73;
    #[cfg(all(
        feature = "sqlite-mapped-claim-candidate",
        not(feature = "sqlite-mapped-result-candidate")
    ))]
    let native_version = 74;
    #[cfg(feature = "sqlite-mapped-result-candidate")]
    let native_version = 75;
    #[cfg(not(any(
        feature = "sqlite-deferral-candidate",
        feature = "sqlite-mapped-admission-candidate",
        feature = "sqlite-mapped-claim-candidate"
    )))]
    let native_version = 70;
    for (f, version, restore_tables, staging_tables) in [
        (Fixture::new(), 2, 0, 0),
        (fixture(), 3, 2, 0),
        (
            Fixture::new_format(SidecarFormat::PreparedRestoreFixture),
            4,
            2,
            2,
        ),
    ] {
        let scope = f.enroll().unwrap();
        let sidecar = Connection::open(f.paths.control.join(SIDECAR)).unwrap();
        assert_eq!(
            sidecar
                .pragma_query_value(None, "user_version", |r| r.get::<_, i32>(0))
                .unwrap(),
            version
        );
        assert_eq!(
            sidecar.query_row(
                "SELECT count(*) FROM sqlite_schema WHERE name IN ('restore_intent', 'restore_completion')",
                [],
                |r| r.get::<_, i32>(0),
            ).unwrap(),
            restore_tables
        );
        assert_eq!(
            sidecar.query_row(
                "SELECT count(*) FROM sqlite_schema WHERE name IN ('restore_preparation', 'restore_staged_seal')",
                [],
                |r| r.get::<_, i32>(0),
            ).unwrap(),
            staging_tables
        );
        for format in [
            SidecarFormat::RestoreFixture,
            SidecarFormat::PreparedRestoreFixture,
        ] {
            assert_eq!(
                ScopeGuard::acquire_format(f.paths.clone(), &scope, &f.deployment, format).is_ok(),
                f.format == format
            );
        }
        let source = SqliteTaskStore::open_read_only(&f.paths.native).unwrap();
        assert_eq!(
            source
                .conn
                .pragma_query_value(None, "user_version", |r| r.get::<_, i32>(0))
                .unwrap(),
            native_version
        );
        if version == 2 {
            assert!(with_target(&f, &f.paths.native, &scope, &f.deployment).is_err());
            let guard = f.acquire(&scope).unwrap();
            let target = f.root.path().join("not-created.sqlite");
            assert!(Handoff::begin(&guard, &target).is_err());
            assert!(!target.exists());
        } else {
            assert!(matches!(
                ScopeGuard::acquire(f.paths.clone(), &scope, &f.deployment),
                Err(CommandError::Format)
            ));
            assert!(f.acquire(&scope).is_ok());
        }
        assert!(active(&source));
    }
}

fn with_target(
    f: &Fixture,
    target: &Path,
    scope: &str,
    deployment: &Deployment,
) -> Result<ScopeGuard> {
    let mut paths = f.paths.clone();
    paths.native = target.into();
    ScopeGuard::acquire_format(paths, scope, deployment, SidecarFormat::RestoreFixture)
}

#[test]
fn checked_inactive_copy_preserves_catalog_and_pending_batch_but_has_no_authority() {
    let f = fixture();
    let scope = f.enroll().unwrap();
    let batch = selection(&f, &scope, "accepted");
    let first = request("first", &batch, None);
    let mut guard = f.acquire(&scope).unwrap();
    guard
        .publish_catalog(&first, |read, bytes| render(&first, read, bytes))
        .unwrap();
    let mut worker = f.accept("pending");
    assert!(
        guard
            .export(1, |at| {
                if at == ExportBoundary::BeforeAck {
                    Err(CommandError::Format)
                } else {
                    Ok(())
                }
            })
            .is_err()
    );
    let reserved = pending(&worker).unwrap().unwrap();
    assert_eq!(reserved.events[0].event_id, "pending");
    assert_eq!(reserved.source, f.deployment);
    assert!(reserved.manifest.is_none());
    let objects = guard
        .archive
        .read_batch_references(&reserved)
        .unwrap()
        .unwrap();
    let head = f.paths.destination.join("catalog-v1.json");
    let served = fs::read(&head).unwrap();
    let sidecar = f.paths.control.join(SIDECAR);
    let registered = fs::read(&sidecar).unwrap();
    let target = f.root.path().join("checked.sqlite");
    let Prepared {
        source: original,
        copy,
        batch: retained,
        ..
    } = prepare(&guard, &target).unwrap();
    assert_eq!(retained.as_ref(), Some(&reserved));
    assert!(matches!(
        worker.reserve_history(1),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    assert_eq!(fs::read(&head).unwrap(), served);
    assert_eq!(fs::read(&sidecar).unwrap(), registered);
    assert!(guard.export_next(1).is_err());
    assert!(
        guard
            .publish_catalog(&first, |_, _| panic!("inactive source must not render"))
            .is_err()
    );
    drop(guard);

    // A restarted owner has no enrolled active file, even with the exact
    // target and its old identity in hand. Nothing created an activation intent.
    assert!(f.acquire(&scope).is_err());
    assert!(with_target(&f, &target, &scope, copy.deployment()).is_err());
    {
        let restart = reopen_source(f.paths.clone(), &scope, &f.deployment).unwrap();
        assert!(Handoff::reopen(&restart, &target).is_err());
    }
    assert!(!active(&original));
    assert!(!active(&copy));
    assert_eq!(pending(&copy).unwrap(), retained);

    // Fault injection only: model a commit that returned no fresh pin to
    // the scoped owner. Do not use the return to drive any recovery decision.
    // An independent alternate gets the same retained history and a different
    // native-generated incarnation. Neither has a scoped activation fact.
    let lock = DestinationLock::acquire(&f.paths.destination, false).unwrap();
    let alternate = f.root.path().join("alternate.sqlite");
    let mut other = SqliteTaskStore::restore_inactive(&f.paths.native, &alternate).unwrap();
    let native_parent = open_directory(f.paths.native.parent().unwrap()).unwrap();
    let identity = Identity::from(entry(&native_parent, "checked.sqlite").unwrap());
    drop(copy);
    drop(
        SqliteTaskStore::open(&target)
            .unwrap()
            .activate_restored()
            .unwrap(),
    );
    drop(other.activate_restored().unwrap());
    drop(other);
    assert!(Identity::from(entry(&native_parent, "checked.sqlite").unwrap()) == identity);
    drop(lock);

    let exact = SqliteTaskStore::open_read_only(&target).unwrap();
    let other = SqliteTaskStore::open_read_only(&alternate).unwrap();
    assert!(active(&exact) && active(&other));
    assert_ne!(exact.deployment(), &f.deployment);
    assert_ne!(exact.deployment(), other.deployment());
    for (path, candidate) in [(&target, &exact), (&alternate, &other)] {
        assert_eq!(
            candidate.history_batch(&batch).unwrap(),
            original.history_batch(&batch).unwrap()
        );
        assert_eq!(pending(candidate).unwrap().as_ref(), Some(&reserved));
        assert!(with_target(&f, path, &scope, &f.deployment).is_err());
        assert!(with_target(&f, path, &scope, candidate.deployment()).is_err());
    }
    assert!(f.acquire(&scope).is_err());
    assert!(!active(&original));
    assert_eq!(pending(&original).unwrap().as_ref(), Some(&reserved));
    // The alternate also refuses at the enrolled pathname, where the
    // original managed marker *does* exist, even with the fresh deployment.
    let other_deployment = other.deployment().clone();
    drop((original, worker, other));
    let parked = f.root.path().join("original.sqlite");
    fs::rename(&f.paths.native, &parked).unwrap();
    fs::rename(&alternate, &f.paths.native).unwrap();
    assert!(f.acquire(&scope).is_err());
    assert!(with_target(&f, &f.paths.native, &scope, &other_deployment).is_err());
    fs::rename(&f.paths.native, &alternate).unwrap();
    fs::rename(&parked, &f.paths.native).unwrap();
    assert!(!active(
        &SqliteTaskStore::open_read_only(&f.paths.native).unwrap()
    ));
    assert_eq!(fs::read(head).unwrap(), served);
    assert_eq!(fs::read(sidecar).unwrap(), registered);
    assert_eq!(
        blob_digest(&fs::read(f.paths.archive.join(objects.manifest.path)).unwrap()),
        objects.manifest.sha256
    );
    assert_eq!(
        blob_digest(&fs::read(f.paths.archive.join(objects.parquet.path)).unwrap()),
        objects.parquet.sha256
    );
}

#[test]
fn unresolved_switch_or_unregistered_head_refuses_before_deactivation() {
    let f = fixture();
    let scope = f.enroll().unwrap();
    let batch = selection(&f, &scope, "first");
    let req = request("first", &batch, None);
    let guard = f.acquire(&scope).unwrap();
    let target = f.root.path().join("checked.sqlite");
    let head = f.paths.destination.join("catalog-v1.json");
    fs::write(&head, b"unregistered head").unwrap();
    assert!(prepare(&guard, &target).is_err());
    assert_eq!(fs::read(&head).unwrap(), b"unregistered head");
    fs::remove_file(head).unwrap();
    assert!(
        guard
            .catalog(
                &req,
                |read, bytes| render(&req, read, bytes),
                |at| {
                    if at == Boundary::Intent {
                        Err(CommandError::Format)
                    } else {
                        Ok(())
                    }
                }
            )
            .is_err()
    );
    assert!(prepare(&guard, &target).is_err());
    assert!(!target.exists());
    assert!(active(&guard.open_active_native(true).unwrap()));
}

const CHILD_ENV: &str = "RUSTFLOW_TEST_SCOPED_RESTORE_CHILD";
const CHILD_STAGE: &str = "RUSTFLOW_TEST_SCOPED_RESTORE_STAGE";
const CHILD_TEST: &str =
    "native_task::history_scope::tests::managed_catalog::restore_handoff::restore_loss_child";
const CRASH: i32 = 72;

#[test]
fn restore_loss_child() {
    let Some(root) = std::env::var_os(CHILD_ENV).map(PathBuf::from) else {
        return;
    };
    let paths = Locators {
        native: root.join("native.sqlite"),
        archive: root.join("archive"),
        destination: root.join("catalog"),
        control: root.join("control"),
    };
    let source = Deployment {
        namespace: std::env::var("RUSTFLOW_TEST_SCOPED_RESTORE_NAMESPACE").unwrap(),
        incarnation: std::env::var("RUSTFLOW_TEST_SCOPED_RESTORE_INCARNATION").unwrap(),
    };
    let scope = std::env::var("RUSTFLOW_TEST_SCOPED_RESTORE_SCOPE").unwrap();
    let target = root.join("target.sqlite");
    let stage = std::env::var(CHILD_STAGE).unwrap();
    if stage == "sealed-before-intent" {
        let guard = preparation::reopen_source(paths, &scope, &source).unwrap();
        let _ = preparation::resume(&guard, &target, || std::process::exit(CRASH)).unwrap();
        panic!("must exit before recording intent");
    }
    if stage == "pre-intent" {
        let guard =
            ScopeGuard::acquire_format(paths, &scope, &source, SidecarFormat::RestoreFixture)
                .unwrap();
        // The first phase of Handoff::begin, not a simulation with inactive
        // files assembled by the parent. Exit before creating the marker or
        // intent, with the guard and native handles still live.
        let prepared = prepare(&guard, &target).unwrap();
        assert!(!active(&prepared.source) && !active(&prepared.copy));
        std::process::exit(CRASH);
    }
    let guard = if stage.starts_with("prepared-") {
        preparation::reopen_source(paths, &scope, &source).unwrap()
    } else {
        reopen_source(paths, &scope, &source).unwrap()
    };
    let handoff = Handoff::reopen(&guard, &target).unwrap();
    let _keep_wal = SqliteTaskStore::open_read_only(&target).unwrap();
    match stage.as_str() {
        "native" | "prepared-native" => drop(restore::activate_scoped(&handoff).unwrap()),
        "completion" | "prepared-completion" => drop(handoff.settle().unwrap()),
        _ => panic!("unknown restore loss boundary"),
    }
    // A real commit has returned inside the child. The owner receives no
    // activation/settlement result, and guard destructors don't run.
    std::process::exit(CRASH);
}

fn lose_reply(f: &Fixture, scope: &str, stage: &str) {
    let outcome = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", CHILD_TEST])
        .env(CHILD_ENV, f.root.path())
        .env(CHILD_STAGE, stage)
        .env("RUSTFLOW_TEST_SCOPED_RESTORE_SCOPE", scope)
        .env(
            "RUSTFLOW_TEST_SCOPED_RESTORE_NAMESPACE",
            &f.deployment.namespace,
        )
        .env(
            "RUSTFLOW_TEST_SCOPED_RESTORE_INCARNATION",
            &f.deployment.incarnation,
        )
        .output()
        .unwrap();
    assert_eq!(outcome.status.code(), Some(CRASH), "{outcome:?}");
}

#[test]
fn pre_intent_process_loss_leaves_only_passive_custody() {
    let f = fixture();
    let scope = f.enroll().unwrap();
    let publish = |generation, event, expected| {
        let batch = selection(&f, &scope, event);
        let req = request(generation, &batch, expected);
        f.acquire(&scope)
            .unwrap()
            .publish_catalog(&req, |read, bytes| render(&req, read, bytes))
            .unwrap()
    };
    let old = publish("first", "accepted", None);
    let head_path = f.paths.destination.join("catalog-v1.json");
    let mut reader = File::open(&head_path).unwrap();
    let head = publish("next", "successor", Some(old.clone()));
    let mut writer = f.accept("pending");
    let guard = f.acquire(&scope).unwrap();
    assert!(matches!(
        guard.export(1, |at| if at == ExportBoundary::BeforeAck {
            Err(CommandError::Format)
        } else {
            Ok(())
        }),
        Err(CommandError::Format)
    ));
    let reserved = pending(&writer).unwrap().unwrap();
    assert_eq!(reserved.events[0].event_id, "pending");
    let archive = guard
        .archive
        .read_batch_references(&reserved)
        .unwrap()
        .unwrap();
    let sidecar = f.paths.control.join(SIDECAR);
    let facts = fs::read(&sidecar).unwrap();
    drop(guard);

    let target = f.root.path().join("target.sqlite");
    assert!(!target.exists());
    lose_reply(&f, &scope, "pre-intent");
    assert!(matches!(
        writer.reserve_history(1),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    assert!(f.acquire(&scope).is_err());

    // The separately trusted restarter already has the enrollment inputs
    // and exact target locator. Reopening that enrollment recovers custody
    // of the lock, not active authority; no file is consulted to pick a target.
    let restart = reopen_source(f.paths.clone(), &scope, &f.deployment).unwrap();
    io_kind(
        DestinationLock::acquire(&f.paths.destination, false),
        io::ErrorKind::WouldBlock,
    );
    assert!(matches!(
        HistoryArchive::open(&f.paths.archive).unwrap().publish(&reserved),
        Err(error) if error.kind() == io::ErrorKind::PermissionDenied
    ));
    let source = SqliteTaskStore::open_read_only(&f.paths.native).unwrap();
    let check_passive = |path: &Path| {
        let copy = SqliteTaskStore::open_read_only(path).unwrap();
        assert!(!active(&copy));
        assert_eq!(copy.deployment(), &f.deployment);
        restore::validate_history(&copy.conn).unwrap();
        assert_eq!(pending(&copy).unwrap().as_ref(), Some(&reserved));
        // Verifies both completed generations, including the sealed roots,
        // pages, manifest copies and original archived batches against SQL.
        assert_eq!(
            restart.check_restore_catalog(&source, &copy).unwrap(),
            Some(head.clone())
        );
    };
    let check_missing_intent = |path: &Path| {
        assert!(matches!(
            Handoff::reopen(&restart, path),
            Err(CommandError::Format)
        ));
    };
    check_passive(&target);
    check_missing_intent(&target);
    assert!(matches!(
        Handoff::begin(&restart, &target),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    let guess = f.root.path().join("guessed.sqlite");
    check_missing_intent(&guess);
    assert!(matches!(
        Handoff::begin(&restart, &guess),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    assert!(!guess.exists());

    // Present the same bytes at the preselected pathname on another inode.
    // Keep the original inode alive and test guesses for both locators.
    let dir = open_directory(f.root.path()).unwrap();
    let inode = Identity::from(entry(&dir, "target.sqlite").unwrap());
    let parked = f.root.path().join("other.sqlite");
    fs::rename(&target, &parked).unwrap();
    fs::copy(&parked, &target).unwrap();
    assert_eq!(fs::read(&parked).unwrap(), fs::read(&target).unwrap());
    assert!(Identity::from(entry(&dir, "target.sqlite").unwrap()) != inode);
    for candidate in [&target, &parked] {
        check_missing_intent(candidate);
        check_passive(candidate);
    }
    fs::rename(parked, &target).unwrap();
    assert!(Identity::from(entry(&dir, "target.sqlite").unwrap()) == inode);
    check_passive(&target);
    drop(restart);
    for candidate in [&target, &f.paths.native] {
        assert!(with_target(&f, candidate, &scope, &f.deployment).is_err());
    }
    assert!(matches!(
        ScopeGuard::rebind(f.paths.clone(), &scope, &f.deployment, &target),
        Err(CommandError::Format)
    ));

    // Owner disposition: leave both native files inactive and keep all the
    // evidence, not even an ACK or a retry with a newly guessed pathname.
    assert!(!active(&source));
    assert_eq!(pending(&source).unwrap().as_ref(), Some(&reserved));
    let mut observed = Vec::new();
    reader.read_to_end(&mut observed).unwrap();
    assert_eq!(blob_digest(&observed), old.sha256);
    assert_eq!(
        observed,
        fs::read(f.paths.destination.join(old.path)).unwrap()
    );
    assert_eq!(blob_digest(&fs::read(head_path).unwrap()), head.sha256);
    for pin in [archive.manifest, archive.parquet] {
        let bytes = fs::read(f.paths.archive.join(pin.path)).unwrap();
        assert_eq!(bytes.len() as u64, pin.size);
        assert_eq!(blob_digest(&bytes), pin.sha256);
    }
    assert_eq!(fs::read(sidecar).unwrap(), facts);
}

#[test]
fn sealed_pre_intent_process_loss_recovers_only_the_original_target() {
    let f = Fixture::new_format(SidecarFormat::PreparedRestoreFixture);
    let scope = f.enroll().unwrap();
    let publish = |generation, event, expected| {
        let batch = selection(&f, &scope, event);
        let req = request(generation, &batch, expected);
        f.acquire(&scope)
            .unwrap()
            .publish_catalog(&req, |read, bytes| render(&req, read, bytes))
            .unwrap()
    };
    let old = publish("first", "accepted", None);
    let head_path = f.paths.destination.join("catalog-v1.json");
    let mut reader = File::open(&head_path).unwrap();
    let head = publish("next", "successor", Some(old.clone()));
    let mut writer = f.accept("pending");
    let target = f.root.path().join("target.sqlite");
    let guess = f.root.path().join("guess.sqlite");
    let marker = f.root.path().join(native_marker(&target).unwrap());
    let acquire = |target, replay| {
        preparation::acquire_current(f.paths.clone(), &scope, &f.deployment, target, replay)
    };
    let passive =
        |target| preparation::read_current(f.paths.clone(), &scope, &f.deployment, target);
    let both_refuse = |target| {
        assert!(acquire(target, None).is_err());
        assert!(passive(target).is_err());
    };
    both_refuse(&target);
    assert!(!target.exists());
    let guard = f.acquire(&scope).unwrap();
    assert!(matches!(
        guard.export(1, |at| if at == ExportBoundary::BeforeAck {
            Err(CommandError::Format)
        } else {
            Ok(())
        }),
        Err(CommandError::Format)
    ));
    let batch = pending(&writer).unwrap().unwrap();
    let objects = guard
        .archive
        .read_batch_references(&batch)
        .unwrap()
        .unwrap();
    let bytes_at = |pin: &ObjectPin| {
        let bytes = fs::read(f.paths.archive.join(&pin.path)).unwrap();
        assert_eq!(
            (blob_digest(&bytes), bytes.len() as u64),
            (pin.sha256.clone(), pin.size)
        );
        bytes
    };
    let original_objects = (bytes_at(&objects.manifest), bytes_at(&objects.parquet));
    let sidecar_path = f.paths.control.join(SIDECAR);
    let facts = || {
        Connection::open(&sidecar_path)
            .unwrap()
            .query_row(
                "SELECT (SELECT count(*) FROM restore_preparation),
                    (SELECT count(*) FROM restore_staged_seal),
                    (SELECT count(*) FROM restore_intent),
                    (SELECT count(*) FROM restore_completion)",
                [],
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, i64>(3)?,
                    ))
                },
            )
            .unwrap()
    };
    // Occupied target/journal paths cannot reserve the operation.
    let journal = target.with_file_name("target.sqlite-wal");
    fs::write(&journal, b"occupied").unwrap();
    assert!(preparation::begin(&guard, &target).is_err());
    assert_eq!(fs::read(&journal).unwrap(), b"occupied");
    assert_eq!(facts(), (0, 0, 0, 0));
    fs::remove_file(journal).unwrap();
    preparation::begin(&guard, &target).unwrap();
    assert!(!target.exists() && !marker.exists() && active(&writer));
    assert_eq!(facts(), (1, 0, 0, 0));
    let prepared: Vec<u8> = Connection::open(&sidecar_path)
        .unwrap()
        .query_row("SELECT record FROM restore_preparation", [], |r| r.get(0))
        .unwrap();
    let selected: serde_json::Value = serde_json::from_slice(&prepared).unwrap();
    assert!(
        guard
            .export(1, |_| panic!("prepared scope cannot export"))
            .is_err()
    );
    drop(guard);
    assert!(f.acquire(&scope).is_err());
    both_refuse(&target);
    assert_eq!(facts(), (1, 0, 0, 0));
    assert!(preparation::reopen_source(f.paths.clone(), &"0".repeat(32), &f.deployment).is_err());
    let reopen = || preparation::reopen_source(f.paths.clone(), &scope, &f.deployment).unwrap();
    let guard = reopen();
    assert!(matches!(
        Handoff::reopen(&guard, &target),
        Err(CommandError::Format)
    ));
    assert!(preparation::resume(&guard, &guess, || panic!("wrong target")).is_err());
    fs::write(&target, b"not a staged copy").unwrap();
    assert!(preparation::resume(&guard, &target, || panic!("unsealed occupant")).is_err());
    assert!(active(&writer));
    assert_eq!(fs::read(&target).unwrap(), b"not a staged copy");
    assert_eq!(facts(), (1, 0, 0, 0));
    fs::remove_file(&target).unwrap();
    drop(guard);

    lose_reply(&f, &scope, "sealed-before-intent");
    assert_eq!(facts(), (1, 1, 0, 0));
    both_refuse(&target);
    assert!(matches!(
        writer.reserve_history(1),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    let guard = reopen();
    let source = SqliteTaskStore::open_read_only(&f.paths.native).unwrap();
    let check_inactive = |path: &Path| {
        // Inspect the closed pre-intent bytes without attaching SQLite at
        // the reserved target: even a read-only WAL client can leave journals.
        let snapshot = Scratch::new("managed-restore-inspection");
        let inspection = snapshot.path().join("inspection.sqlite");
        fs::copy(path, &inspection).unwrap();
        let copy = SqliteTaskStore::open_read_only(&inspection).unwrap();
        assert!(!active(&copy));
        assert_eq!(copy.deployment(), &f.deployment);
        restore::validate_history(&copy.conn).unwrap();
        assert_eq!(pending(&copy).unwrap().as_ref(), Some(&batch));
        assert_eq!(
            guard.check_restore_catalog(&source, &copy).unwrap(),
            Some(head.clone())
        );
    };
    check_inactive(&target);
    assert!(matches!(
        Handoff::reopen(&guard, &target),
        Err(CommandError::Format)
    ));
    let recorded = fs::read(&sidecar_path).unwrap();
    let parked = f.root.path().join("parked.sqlite");
    fs::rename(&target, &parked).unwrap();
    fs::copy(&parked, &target).unwrap();
    assert_eq!(fs::read(&target).unwrap(), fs::read(&parked).unwrap());
    check_inactive(&target);
    assert!(preparation::resume(&guard, &target, || panic!("substituted file")).is_err());
    assert!(preparation::resume(&guard, &parked, || panic!("wrong locator")).is_err());
    check_inactive(&target);
    fs::rename(&parked, &target).unwrap();

    let parked_marker = f.root.path().join("parked-marker");
    fs::rename(&marker, &parked_marker).unwrap();
    fs::copy(&parked_marker, &marker).unwrap();
    assert_eq!(
        fs::read(&marker).unwrap(),
        fs::read(&parked_marker).unwrap()
    );
    assert!(preparation::resume(&guard, &target, || panic!("substituted marker")).is_err());
    fs::rename(&parked_marker, &marker).unwrap();

    let original = fs::read(&target).unwrap();
    fs::OpenOptions::new()
        .append(true)
        .open(&target)
        .unwrap()
        .write_all(b"changed")
        .unwrap();
    assert!(preparation::resume(&guard, &target, || panic!("sealed digest changed")).is_err());
    fs::write(&target, &original).unwrap();
    assert_eq!(fs::read(&sidecar_path).unwrap(), recorded);
    assert_eq!(facts(), (1, 1, 0, 0));
    check_inactive(&target);

    // An absent link (unlike an occupant) may be finished from staging.
    let dir = open_directory(f.root.path()).unwrap();
    let inode = Identity::from(
        rustix::fs::statat(&dir, "target.sqlite", AtFlags::SYMLINK_NOFOLLOW).unwrap(),
    );
    fs::remove_file(&target).unwrap();
    let expected = preparation::resume(&guard, &target, || ())
        .unwrap()
        .incarnation()
        .to_owned();
    assert_eq!(selected["intended"]["incarnation"], expected);
    assert_eq!(facts(), (1, 1, 1, 0));
    assert!(
        Identity::from(
            rustix::fs::statat(&dir, "target.sqlite", AtFlags::SYMLINK_NOFOLLOW).unwrap()
        ) == inode
    );
    check_inactive(&target);
    drop(guard);
    both_refuse(&target);
    assert_eq!(facts(), (1, 1, 1, 0));
    assert!(!active(&SqliteTaskStore::open_read_only(&target).unwrap()));
    lose_reply(&f, &scope, "prepared-native");
    both_refuse(&target);
    assert_eq!(facts(), (1, 1, 1, 0));
    {
        let active_copy = SqliteTaskStore::open_read_only(&target).unwrap();
        assert!(active(&active_copy));
        assert_eq!(active_copy.deployment().incarnation, expected);
    }
    lose_reply(&f, &scope, "prepared-completion");
    assert_eq!(facts(), (1, 1, 1, 1));
    let completed_bytes = fs::read(&sidecar_path).unwrap();
    let selected_head = passive(&target).unwrap().unwrap();
    assert_eq!(selected_head.root, head);
    assert_eq!(selected_head.archives.len(), 1);
    assert_eq!(fs::read(&sidecar_path).unwrap(), completed_bytes);
    both_refuse(&guess);
    assert!(!guess.exists());
    let mut wrong_old = f.deployment.clone();
    wrong_old.incarnation = expected.clone();
    assert!(preparation::read_current(f.paths.clone(), &scope, &wrong_old, &target).is_err());
    assert!(
        preparation::acquire_current(f.paths.clone(), &scope, &wrong_old, &target, None).is_err()
    );

    // Neither byte-identical copies at the right path nor the old served
    // generation can stand in for the enrolled identities/current head.
    for path in [&target, &marker, &sidecar_path] {
        let parked = path.with_extension("parked");
        fs::rename(path, &parked).unwrap();
        fs::copy(&parked, path).unwrap();
        assert_eq!(fs::read(path).unwrap(), fs::read(&parked).unwrap());
        both_refuse(&target);
        fs::rename(parked, path).unwrap();
    }
    let saved_head = f.paths.destination.join("parked-head");
    fs::rename(&head_path, &saved_head).unwrap();
    fs::hard_link(f.paths.destination.join(&old.path), &head_path).unwrap();
    both_refuse(&target);
    fs::rename(&saved_head, &head_path).unwrap();

    // Mutate one record at a time on the same control inode. Restore its
    // exact value before probing the next contradiction.
    let sidecar = Connection::open(&sidecar_path).unwrap();
    sidecar.execute_batch("PRAGMA foreign_keys=OFF").unwrap();
    sidecar
        .set_db_config(
            rusqlite::config::DbConfig::SQLITE_DBCONFIG_ENABLE_TRIGGER,
            false,
        )
        .unwrap();
    for (table, column) in [
        ("restore_preparation", "record"),
        ("restore_staged_seal", "record"),
        ("restore_intent", "intent"),
        ("restore_completion", "intent_digest"),
    ] {
        let value: rusqlite::types::Value = sidecar
            .query_row(&format!("SELECT {column} FROM {table}"), [], |r| r.get(0))
            .unwrap();
        sidecar
            .execute(&format!("DELETE FROM {table}"), [])
            .unwrap();
        both_refuse(&target);
        sidecar
            .execute(&format!("INSERT INTO {table} VALUES (1, ?1)"), [&value])
            .unwrap();
        let changed = match &value {
            rusqlite::types::Value::Blob(bytes) => {
                let mut changed = bytes.clone();
                changed.push(b' ');
                rusqlite::types::Value::Blob(changed)
            }
            _ => rusqlite::types::Value::Text(blob_digest(b"wrong intent")),
        };
        sidecar
            .execute(&format!("UPDATE {table} SET {column} = ?1"), [changed])
            .unwrap();
        both_refuse(&target);
        sidecar
            .execute(&format!("UPDATE {table} SET {column} = ?1"), [value])
            .unwrap();
    }
    // A fresh matching completion digest can't make a different canonical
    // intent agree with the immutable preparation and seal.
    let intent: Vec<u8> = sidecar
        .query_row("SELECT intent FROM restore_intent", [], |r| r.get(0))
        .unwrap();
    let changed = String::from_utf8(intent.clone())
        .unwrap()
        .replace(&head.sha256, &blob_digest(b"wrong head"))
        .into_bytes();
    assert_ne!(changed, intent);
    let write_intent = |bytes: &[u8]| {
        sidecar
            .execute("UPDATE restore_intent SET intent = ?1", [bytes])
            .unwrap();
        sidecar
            .execute(
                "UPDATE restore_completion SET intent_digest = ?1",
                [blob_digest(bytes)],
            )
            .unwrap();
    };
    write_intent(&changed);
    both_refuse(&target);
    write_intent(&intent);
    // A dangling latest catalog completion must not select an older root.
    let latest_key = "next";
    let candidate: Vec<u8> = sidecar
        .query_row(
            "SELECT candidate FROM catalog_intent WHERE generation = ?1",
            [latest_key],
            |r| r.get(0),
        )
        .unwrap();
    sidecar
        .execute(
            "DELETE FROM catalog_intent WHERE generation = ?1",
            [latest_key],
        )
        .unwrap();
    both_refuse(&target);
    sidecar
        .execute(
            "INSERT INTO catalog_intent VALUES (?1, ?2)",
            rusqlite::params![latest_key, candidate],
        )
        .unwrap();
    drop(sidecar);

    // On the exact database inode, an active deployment at the wrong pin
    // and a missing history key are both refused, without attempting repair.
    let native = Connection::open(&target).unwrap();
    native
        .execute(
            "UPDATE deployment SET incarnation = ?1",
            [&f.deployment.incarnation],
        )
        .unwrap();
    both_refuse(&target);
    native
        .execute("UPDATE deployment SET incarnation = ?1", [&expected])
        .unwrap();
    let (sequence, floor): (i64, i64) = native
        .query_row(
            "DELETE FROM deployment_history WHERE incarnation = ?1
             RETURNING sequence, generation_floor",
            [&expected],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    both_refuse(&target);
    native
        .execute(
            "INSERT INTO deployment_history (sequence, incarnation, generation_floor)
             VALUES (?1, ?2, ?3)",
            rusqlite::params![sequence, expected, floor],
        )
        .unwrap();
    drop(native);

    let mut rebound = acquire(&target, None).unwrap();
    let live = SqliteTaskStore::open_read_only(&target).unwrap();
    assert!(active(&live));
    assert_eq!(live.deployment().incarnation, expected);
    assert_eq!(pending(&live).unwrap().as_ref(), Some(&batch));
    assert_eq!(
        rebound.export_next(1).unwrap(),
        Some(objects.manifest.clone())
    );
    let ack = live.history_batch(&batch.batch_id).unwrap().unwrap();
    assert_eq!(
        (ack.source, ack.events, ack.manifest),
        (
            batch.source.clone(),
            batch.events.clone(),
            Some(objects.manifest.clone())
        )
    );
    assert!(!active(&source));
    assert_eq!(pending(&source).unwrap().as_ref(), Some(&batch));
    let req = request("rebound", &batch.batch_id, Some(head.clone()));
    let next = rebound
        .publish_catalog(&req, |read, bytes| {
            assert_eq!(read.deployment, *live.deployment());
            render(&req, read, bytes)
        })
        .unwrap();
    assert_eq!(blob_digest(&fs::read(&head_path).unwrap()), next.sha256);
    let mut served = Vec::new();
    reader.read_to_end(&mut served).unwrap();
    assert_eq!(
        served,
        fs::read(f.paths.destination.join(&old.path)).unwrap()
    );
    assert_eq!(blob_digest(&served), old.sha256);
    assert_eq!(
        blob_digest(&fs::read(f.paths.destination.join(&head.path)).unwrap()),
        head.sha256
    );
    assert_eq!(
        (bytes_at(&objects.manifest), bytes_at(&objects.parquet)),
        original_objects
    );
    let retained = rebound.retention_after_rebind(&head).unwrap();
    assert_eq!(retained.previous.root, head);
    assert_eq!(retained.head.root, next);
    assert!(matches!(retained.pending_export, PendingExport::Absent));
    drop(rebound);
    let selected_head = passive(&target).unwrap().unwrap();
    assert_eq!(selected_head.root, next);
    assert_eq!(selected_head.archives[0].batch.batch_id, batch.batch_id);
    assert_eq!(selected_head.archives[0].archive.manifest, objects.manifest);
    assert!(acquire(&target, None).is_ok());

    // A lost successor catalog completion is not passive current evidence.
    // Only the exact registered replay can regain the writer after rename.
    let replay = request("after-rebound", &batch.batch_id, Some(next));
    assert!(matches!(
        acquire(&target, None).unwrap().catalog(
            &replay,
            |read, bytes| render(&replay, read, bytes),
            |at| if at == Boundary::Renamed {
                Err(CommandError::Format)
            } else {
                Ok(())
            }
        ),
        Err(CatalogPublicationError::Unknown(_))
    ));
    both_refuse(&target);
    let wrong_request = CatalogRequest {
        run: "wrong".into(),
        ..replay.clone()
    };
    assert!(acquire(&target, Some(&wrong_request)).is_err());
    let replayed = acquire(&target, Some(&replay))
        .unwrap()
        .publish_catalog(&replay, |_, _| panic!("cannot recapture a pending intent"))
        .unwrap();
    assert_eq!(passive(&target).unwrap().unwrap().root, replayed);
    assert_eq!(facts(), (1, 1, 1, 1));
    assert_eq!(
        live.conn
            .query_row("SELECT count(*) FROM deployment_history", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        2
    );
}

#[test]
fn completed_selection_distinguishes_no_catalog_from_no_completion() {
    let f = Fixture::new_format(SidecarFormat::PreparedRestoreFixture);
    let scope = f.enroll().unwrap();
    let target = f.root.path().join("target.sqlite");
    let passive = || preparation::read_current(f.paths.clone(), &scope, &f.deployment, &target);
    let guard = f.acquire(&scope).unwrap();
    preparation::begin(&guard, &target).unwrap();
    preparation::resume(&guard, &target, || ()).unwrap();
    drop(guard);
    assert!(passive().is_err());
    let guard = preparation::reopen_source(f.paths.clone(), &scope, &f.deployment).unwrap();
    let handoff = Handoff::reopen(&guard, &target).unwrap();
    handoff.settle().unwrap();
    drop(guard);
    assert!(passive().unwrap().is_none());
    assert!(
        preparation::acquire_current(f.paths.clone(), &scope, &f.deployment, &target, None).is_ok()
    );
}

#[test]
fn exact_activation_survives_native_commit_without_owner_reply() {
    let f = fixture();
    let scope = f.enroll().unwrap();
    let batch = selection(&f, &scope, "accepted");
    let req = request("first", &batch, None);
    let mut guard = f.acquire(&scope).unwrap();
    let first = guard
        .publish_catalog(&req, |read, bytes| render(&req, read, bytes))
        .unwrap();
    let head = f.paths.destination.join("catalog-v1.json");
    let served = fs::read(&head).unwrap();
    assert_eq!(
        (blob_digest(&served), served.len() as u64),
        (first.sha256.clone(), first.size)
    );
    let sealed = f.paths.destination.join(&first.path);
    let mut old_reader = File::open(&head).unwrap();
    let prior = serde_json::from_slice::<serde_json::Value>(&served).unwrap();
    let prior_manifest = f
        .paths
        .destination
        .join(prior["archives"][0]["path"].as_str().unwrap());
    let prior_manifest_bytes = fs::read(&prior_manifest).unwrap();
    let prior_page = f.paths.destination.join(format!(
        "generations/first/pages/{}.json",
        &blob_digest(b"exact page bytes")[7..]
    ));
    let prior_page_bytes = fs::read(&prior_page).unwrap();
    let sidecar = Connection::open(f.paths.control.join(SIDECAR)).unwrap();
    let enrollment = || -> Vec<u8> {
        sidecar
            .query_row("SELECT binding FROM enrollment", [], |r| r.get(0))
            .unwrap()
    };
    let original_binding = enrollment();
    let mut writer = f.accept("pending");
    assert!(
        guard
            .export(1, |at| {
                if at == ExportBoundary::BeforeAck {
                    Err(CommandError::Format)
                } else {
                    Ok(())
                }
            })
            .is_err()
    );
    let reservation = pending(&writer).unwrap().unwrap();
    let objects = guard
        .archive
        .read_batch_references(&reservation)
        .unwrap()
        .unwrap();
    let archive_manifest = f.paths.archive.join(&objects.manifest.path);
    let archive_parquet = f.paths.archive.join(&objects.parquet.path);
    let pre_ack_bytes = (
        fs::read(&archive_manifest).unwrap(),
        fs::read(&archive_parquet).unwrap(),
    );
    let id = InvocationId {
        run: "run".into(),
        revision: "revision".into(),
        task: "running".into(),
    };
    writer
        .submit(&Invocation {
            id: id.clone(),
            definition: blob_digest(b"running"),
            inputs: blob_digest(b"inputs"),
            output_contract: blob_digest(b"ordinary"),
            loss_policy: LossPolicy::RetrySafe,
        })
        .unwrap();
    let worker = writer.register_worker("not-confirmed-stopped").unwrap();
    let permit = writer.claim(&id, &worker, 60_000).unwrap().unwrap();
    let target = f.root.path().join("target.sqlite");
    let pin = Handoff::begin(&guard, &target)
        .unwrap()
        .incarnation()
        .to_owned();
    let mut stale = SqliteTaskStore::open(&target).unwrap();
    assert!(!active(&stale));
    assert!(
        guard
            .export(1, |_| panic!("incomplete intent must not export"))
            .is_err()
    );
    assert!(
        guard
            .publish_catalog(&req, |_, _| panic!("incomplete intent must not publish"))
            .is_err()
    );
    drop((guard, writer));

    lose_reply(&f, &scope, "native");
    assert!(matches!(
        stale.register_worker("old-inactive-handle"),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    drop(stale);

    assert!(f.acquire(&scope).is_err());
    let exact = SqliteTaskStore::open(&target).unwrap();
    let expected = Deployment {
        namespace: f.deployment.namespace.clone(),
        incarnation: pin.clone(),
    };
    assert!(active(&exact));
    assert_eq!(exact.deployment(), &expected);
    assert!(with_target(&f, &target, &scope, &expected).is_err());
    assert_eq!(
        sidecar
            .query_row("SELECT count(*) FROM restore_completion", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    let restart = reopen_source(f.paths.clone(), &scope, &f.deployment).unwrap();
    let handoff = Handoff::reopen(&restart, &target).unwrap();
    assert_eq!(handoff.incarnation(), pin);
    assert!(restore::activate_scoped(&handoff).is_err());

    // A conflicting current root does not get adopted as the restore base.
    let foreign_head = f.root.path().join("foreign-head");
    fs::write(&foreign_head, b"unknown current head").unwrap();
    fs::rename(&foreign_head, &head).unwrap();
    assert!(handoff.settle().is_err());
    assert_eq!(fs::read(&head).unwrap(), b"unknown current head");
    fs::remove_file(&head).unwrap();
    fs::hard_link(&sealed, &head).unwrap();

    // Even a byte-identical active file claiming the exact fresh pin is
    // foreign at the target locator. Keep the genuine inode alive.
    exact
        .conn
        .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
        .unwrap();
    drop(exact);
    let original_inode = f.root.path().join("activated-inode");
    fs::rename(&target, &original_inode).unwrap();
    assert!(Handoff::reopen(&restart, &original_inode).is_err());
    fs::copy(&original_inode, &target).unwrap();
    let foreign = SqliteTaskStore::open_read_only(&target).unwrap();
    assert!(active(&foreign));
    assert_eq!(foreign.deployment(), &expected);
    assert!(handoff.settle().is_err());
    drop(foreign);
    fs::rename(&original_inode, &target).unwrap();
    drop(restart);

    // Lose the settlement acknowledgement too. The original intent and
    // completion reopen after dropping the guard; no new native history.
    lose_reply(&f, &scope, "completion");
    assert_eq!(
        sidecar
            .query_row("SELECT count(*) FROM restore_completion", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
    let reopen = |target: &Path| ScopeGuard::rebind(f.paths.clone(), &scope, &f.deployment, target);
    let mut rebound = reopen(&target).unwrap();
    assert!(Handoff::begin(&rebound, &f.root.path().join("second.sqlite")).is_err());
    let mut live = SqliteTaskStore::open(&target).unwrap();
    assert_eq!(
        live.conn
            .prepare("SELECT incarnation FROM deployment_history ORDER BY sequence")
            .unwrap()
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap(),
        [
            f.deployment.incarnation.clone(),
            expected.incarnation.clone()
        ]
    );
    assert_eq!(pending(&live).unwrap().unwrap(), reservation);
    assert_eq!(
        live.recover_expired(&id).unwrap(),
        flow_model::native_task::Recovery::Held
    );
    assert_eq!(
        live.conn
            .query_row(
                "SELECT state, epoch FROM attempt WHERE id = ?1",
                [&permit.fence.attempt],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
            )
            .unwrap(),
        ("held".into(), permit.fence.epoch)
    );
    assert!(matches!(
        live.claim(&id, &worker, 60_000),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(
        rebound.export_next(4).unwrap(),
        Some(objects.manifest.clone())
    );
    let acknowledged = live.history_batch(&reservation.batch_id).unwrap().unwrap();
    assert_eq!(acknowledged.manifest, Some(objects.manifest));
    assert_eq!(acknowledged.source, reservation.source);
    assert_eq!(acknowledged.events, reservation.events);
    assert_eq!(pending(&live).unwrap(), None);
    assert_eq!(
        (
            fs::read(archive_manifest).unwrap(),
            fs::read(archive_parquet).unwrap()
        ),
        pre_ack_bytes
    );

    let next = request("next", &reservation.batch_id, Some(first.clone()));
    assert!(
        rebound
            .publish_catalog(
                &request("stale", &reservation.batch_id, None),
                |_, _| panic!("stale predecessor must not render"),
            )
            .is_err()
    );
    let next_pin = rebound
        .publish_catalog(&next, |read, bytes| {
            assert_eq!(read.deployment, expected);
            assert_eq!(bytes, std::slice::from_ref(&pre_ack_bytes.0));
            render(&next, read, bytes)
        })
        .unwrap();
    let next_bytes = fs::read(&head).unwrap();
    assert_eq!(blob_digest(&next_bytes), next_pin.sha256);
    assert_ne!(next_bytes, served);
    let mut old_bytes = Vec::new();
    old_reader.read_to_end(&mut old_bytes).unwrap();
    assert_eq!(old_bytes, served);
    assert_eq!(fs::read(sealed).unwrap(), served);
    assert_eq!(fs::read(prior_manifest).unwrap(), prior_manifest_bytes);
    assert_eq!(fs::read(&prior_page).unwrap(), prior_page_bytes);
    let sidecar_path = f.paths.control.join(SIDECAR);
    let facts_before_read = fs::read(&sidecar_path).unwrap();
    let report = rebound.retention_after_rebind(&first).unwrap();
    assert_eq!(report.previous.root, first);
    assert_eq!(report.head.root, next_pin);
    assert_eq!(
        report.previous.pages[0].path,
        prior_page
            .strip_prefix(&f.paths.destination)
            .unwrap()
            .to_str()
            .unwrap()
    );
    assert_eq!(report.previous.archives[0].batch.source, f.deployment);
    assert_eq!(report.head.archives[0].batch, acknowledged);
    assert!(matches!(report.pending_export, PendingExport::Absent));
    let wrong = ObjectPin {
        sha256: blob_digest(b"wrong observed pin"),
        ..first.clone()
    };
    assert!(rebound.retention_after_rebind(&wrong).is_err());
    assert_eq!(fs::read(sidecar_path).unwrap(), facts_before_read);
    assert_eq!(enrollment(), original_binding);
    for (table, count) in [
        ("restore_intent", 1),
        ("restore_completion", 1),
        ("catalog_completion", 2),
    ] {
        assert_eq!(
            sidecar
                .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            count
        );
    }
    let original = SqliteTaskStore::open_read_only(&f.paths.native).unwrap();
    assert!(!active(&original));
    assert_eq!(original.deployment(), &f.deployment);
    assert_eq!(pending(&original).unwrap().as_ref(), Some(&reservation));
    drop((rebound, live));

    // After progress, reopen doesn't demand the pre-restore head or a still
    // pending reservation. A renamed original inode and an independent active
    // copy remain ineligible.
    let alternate = f.root.path().join("alternate.sqlite");
    let mut other = SqliteTaskStore::restore_inactive(&f.paths.native, &alternate).unwrap();
    assert_ne!(other.activate_restored().unwrap(), expected);
    assert!(reopen(&alternate).is_err());
    fs::rename(&target, &original_inode).unwrap();
    assert!(reopen(&original_inode).is_err());
    assert!(reopen(&target).is_err());
    fs::rename(&original_inode, &target).unwrap();
    assert_eq!(
        reopen(&target)
            .unwrap()
            .publish_catalog(&next, |_, _| panic!("completed successor must not render"))
            .unwrap(),
        next_pin
    );
    assert!(with_target(&f, &target, &scope, &expected).is_err());
}

#[test]
fn original_inactive_target_and_unrecorded_candidate_are_required() {
    let f = fixture();
    let scope = f.enroll().unwrap();
    let guard = f.acquire(&scope).unwrap();
    let target = f.root.path().join("target.sqlite");
    let handoff = Handoff::begin(&guard, &target).unwrap();
    let pin = handoff.incarnation().to_owned();
    let original = f.root.path().join("original-inode");
    fs::rename(&target, &original).unwrap();
    fs::copy(&original, &target).unwrap();
    let foreign = SqliteTaskStore::open_read_only(&target).unwrap();
    assert!(!active(&foreign));
    assert_eq!(foreign.deployment(), &f.deployment);
    assert!(restore::activate_scoped(&handoff).is_err());
    drop(foreign);
    fs::rename(original, &target).unwrap();

    let inactive = SqliteTaskStore::open(&target).unwrap();
    // Place the collision in valid *prior* history, not at the tip. The
    // current inactive deployment must still agree with the history tip.
    let tx = inactive.conn.unchecked_transaction().unwrap();
    tx.execute("UPDATE deployment_history SET sequence = 2", [])
        .unwrap();
    tx.execute(
        "INSERT INTO deployment_history (sequence, incarnation, generation_floor) VALUES (1, ?1, 0)",
        [&pin],
    ).unwrap();
    tx.commit().unwrap();
    restore::validate_history(&inactive.conn).unwrap();
    assert!(matches!(
        restore::activate_scoped(&handoff),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(!active(&inactive));
    assert_eq!(inactive.deployment(), &f.deployment);
    drop(inactive);
}

#[test]
fn pending_intent_can_activate_exact_inactive_target_after_reopen() {
    let f = fixture();
    let scope = f.enroll().unwrap();
    let target = f.root.path().join("target.sqlite");
    let pin = {
        let guard = f.acquire(&scope).unwrap();
        Handoff::begin(&guard, &target)
            .unwrap()
            .incarnation()
            .to_owned()
    };
    let guard = reopen_source(f.paths.clone(), &scope, &f.deployment).unwrap();
    let handoff = Handoff::reopen(&guard, &target).unwrap();
    let fresh = handoff.settle().unwrap();
    assert_eq!(fresh.incarnation, pin);
    let mut live = SqliteTaskStore::open(&target).unwrap();
    assert!(active(&live));
    assert_eq!(live.deployment(), &fresh);
    live.deactivate().unwrap();
    assert!(handoff.settle().is_err());
    assert!(!active(&live));
}

#[test]
fn same_target_activated_outside_intent_cannot_settle() {
    let f = fixture();
    let scope = f.enroll().unwrap();
    let guard = f.acquire(&scope).unwrap();
    let target = f.root.path().join("target.sqlite");
    let handoff = Handoff::begin(&guard, &target).unwrap();
    let foreign = SqliteTaskStore::open(&target)
        .unwrap()
        .activate_restored()
        .unwrap();
    assert_ne!(handoff.incarnation(), foreign.incarnation);
    assert!(handoff.settle().is_err());
    let sidecar = Connection::open(f.paths.control.join(SIDECAR)).unwrap();
    assert_eq!(
        sidecar
            .query_row("SELECT count(*) FROM restore_completion", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    drop(guard);
    assert!(ScopeGuard::rebind(f.paths.clone(), &scope, &f.deployment, &target).is_err());
}
