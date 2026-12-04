//! Owner-private inactive restore and real native activation fixtures.

use super::*;
use crate::native_task::{
    history_scope::restore_handoff::{
        self as scoped, Handoff, Prepared, pending, prepare, reopen_source,
    },
    restore,
};

fn active(store: &SqliteTaskStore) -> bool {
    scoped::active(store).unwrap()
}

fn with_target(
    f: &Fixture,
    target: &Path,
    scope: &str,
    deployment: &Deployment,
) -> Result<ScopeGuard> {
    let mut paths = f.paths.clone();
    paths.native = target.into();
    ScopeGuard::acquire(paths, scope, deployment)
}

#[test]
fn checked_inactive_copy_preserves_catalog_and_pending_batch_but_has_no_authority() {
    let f = Fixture::new();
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
    assert!(ScopeGuard::acquire(f.paths.clone(), &scope, &other_deployment).is_err());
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
    let f = Fixture::new();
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
const CHILD_TEST: &str = "native_task::history_scope::tests::managed_catalog::restore_handoff::native_commit_without_reply_child";
const CRASH: i32 = 72;

#[test]
fn native_commit_without_reply_child() {
    let Some(root) = std::env::var_os(CHILD_ENV).map(PathBuf::from) else {
        return;
    };
    let paths = Locators {
        native: root.join("native.sqlite"),
        archive: root.join("archive"),
        destination: root.join("catalog"),
        control: root.join("control"),
    };
    let source = SqliteTaskStore::open_read_only(&paths.native)
        .unwrap()
        .deployment()
        .clone();
    let scope = std::env::var("RUSTFLOW_TEST_SCOPED_RESTORE_SCOPE").unwrap();
    let guard = reopen_source(paths, &scope, &source).unwrap();
    let target = root.join("target.sqlite");
    let handoff = Handoff::reopen(&guard, &target).unwrap();
    let _keep_wal = SqliteTaskStore::open_read_only(&target).unwrap();
    drop(restore::activate_scoped(&handoff).unwrap());
    // Commit returned inside the native executor. Do not return success to
    // the owner, write completion, or run guard destructors.
    std::process::exit(CRASH);
}

#[test]
fn exact_activation_survives_native_commit_without_owner_reply() {
    let f = Fixture::new();
    let scope = f.enroll().unwrap();
    let batch = selection(&f, &scope, "accepted");
    let req = request("first", &batch, None);
    let mut guard = f.acquire(&scope).unwrap();
    guard
        .publish_catalog(&req, |read, bytes| render(&req, read, bytes))
        .unwrap();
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
    drop((guard, writer));

    let outcome = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", CHILD_TEST])
        .env(CHILD_ENV, f.root.path())
        .env("RUSTFLOW_TEST_SCOPED_RESTORE_SCOPE", &scope)
        .output()
        .unwrap();
    assert_eq!(outcome.status.code(), Some(CRASH), "{outcome:?}");
    assert!(matches!(
        stale.register_worker("old-inactive-handle"),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    drop(stale);

    let restart = reopen_source(f.paths.clone(), &scope, &f.deployment).unwrap();
    let handoff = Handoff::reopen(&restart, &target).unwrap();
    assert_eq!(handoff.incarnation(), pin);
    let exact = SqliteTaskStore::open(&target).unwrap();
    let expected = Deployment {
        namespace: f.deployment.namespace.clone(),
        incarnation: pin,
    };
    assert!(active(&exact));
    assert_eq!(exact.deployment(), &expected);
    assert!(restore::activate_scoped(&handoff).is_err());

    // Even a byte-identical active file claiming the exact fresh pin is
    // foreign at the target locator. Keep the genuine inode alive.
    exact
        .conn
        .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
        .unwrap();
    drop(exact);
    let original_inode = f.root.path().join("activated-inode");
    fs::rename(&target, &original_inode).unwrap();
    fs::copy(&original_inode, &target).unwrap();
    let foreign = SqliteTaskStore::open_read_only(&target).unwrap();
    assert!(active(&foreign));
    assert_eq!(foreign.deployment(), &expected);
    assert!(handoff.settle().is_err());
    drop(foreign);
    fs::rename(&original_inode, &target).unwrap();
    assert_eq!(handoff.settle().unwrap(), expected);
    drop(restart);

    // Lose the settlement acknowledgement too. The original intent and
    // completion reopen after dropping the guard; no new native history.
    let restart = reopen_source(f.paths.clone(), &scope, &f.deployment).unwrap();
    assert_eq!(
        Handoff::reopen(&restart, &target)
            .unwrap()
            .settle()
            .unwrap(),
        expected
    );
    let mut live = SqliteTaskStore::open(&target).unwrap();
    assert_eq!(
        live.conn
            .query_row("SELECT count(*) FROM deployment_history", [], |r| r
                .get::<_, u32>(0))
            .unwrap(),
        2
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
    assert!(!active(
        &SqliteTaskStore::open_read_only(&f.paths.native).unwrap()
    ));
    drop(restart);
    assert!(with_target(&f, &target, &scope, &expected).is_err());
}

#[test]
fn original_inactive_target_and_unrecorded_candidate_are_required() {
    let f = Fixture::new();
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
    let f = Fixture::new();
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
    let f = Fixture::new();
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
}
