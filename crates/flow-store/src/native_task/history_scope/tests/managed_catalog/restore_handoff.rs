//! Offline proof up to the missing authoritative activation join. Nothing
//! here is an enrolled operator route, including the raw-activation fault.

use super::*;
use crate::native_task::{outbox::load_batch, require};

fn active(store: &SqliteTaskStore) -> bool {
    store
        .conn
        .query_row(
            "SELECT active FROM deployment WHERE singleton = 1",
            [],
            |r| r.get(0),
        )
        .unwrap()
}

fn pending(store: &SqliteTaskStore) -> Result<Option<OutcomeBatch>> {
    let tx = store.conn.unchecked_transaction()?;
    let mut statement =
        tx.prepare("SELECT id FROM history_batch WHERE manifest_hash IS NULL LIMIT 2")?;
    let ids = statement
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    require(ids.len() <= 1)?;
    ids.first()
        .map(|id| load_batch(&tx, &store.deployment().namespace, id)?.ok_or(CommandError::Format))
        .transpose()
}

fn prepare(
    guard: &ScopeGuard,
    target: &Path,
) -> Result<(SqliteTaskStore, SqliteTaskStore, Option<OutcomeBatch>)> {
    require(
        target.parent() == guard.opened.paths.native.parent()
            && exact_locator(target)
            && dir_stat(&guard.opened.native_parent)?.st_mode & 0o077 == 0
            && absent(
                &guard.opened.native_parent,
                target
                    .file_name()
                    .and_then(|name| name.to_str())
                    .ok_or(CommandError::Format)?,
            )?,
    )?;
    let mut original = guard.open_active_native(false)?;
    guard.check_restore_catalog(&original, &original)?;
    original.deactivate()?;
    let copy = SqliteTaskStore::restore_inactive(&guard.opened.paths.native, target)?;
    require(!active(&original) && !active(&copy) && copy.deployment() == original.deployment())?;
    guard.check_restore_catalog(&original, &copy)?;
    let reservation = pending(&original)?;
    require(pending(&copy)? == reservation)?;
    if let Some(batch) = &reservation {
        guard.archive.read_batch_references(batch)?;
    }
    Ok((original, copy, reservation))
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
    let (original, copy, retained) = prepare(&guard, &target).unwrap();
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
