use std::{
    fs::{self, DirBuilder},
    os::unix::fs::{DirBuilderExt, PermissionsExt, symlink},
};

use flow_model::native_task::{Rejection, TaskCommands};

use super::*;
use crate::test_scratch::Scratch;

struct Fixture {
    root: Scratch,
    paths: Locators,
    deployment: Deployment,
}

impl Fixture {
    fn new() -> Self {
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
        let store = SqliteTaskStore::initialize(&paths.native, "scope-test").unwrap();
        let deployment = store.deployment().clone();
        Self {
            root,
            paths,
            deployment,
        }
    }

    fn enroll(&self) -> Result<String> {
        enroll(self.paths.clone(), &self.deployment)
    }

    fn acquire(&self, scope: &str) -> Result<ScopeGuard> {
        ScopeGuard::acquire(self.paths.clone(), scope, &self.deployment)
    }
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
    let guard = f.acquire(&scope).unwrap();
    io_kind(f.acquire(&scope), io::ErrorKind::WouldBlock);
    io_kind(
        UnregisteredGuard::acquire(&f.paths.destination),
        io::ErrorKind::WouldBlock,
    );
    let mut native = guard.open_active_native(false).unwrap();
    let (archive, dest) = guard.directories().unwrap();
    assert!(absent(dest, "catalog-v1.json").unwrap());
    assert_eq!(archive.export_next(&mut native, 1).unwrap(), None);
    drop(native);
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
    let guard = f.acquire(&scope).unwrap();
    // Drive only the negative boundary in this disposable file, with the lock
    // held. No scoped deactivation, copy, or activation API is provided.
    guard
        .open_active_native(false)
        .unwrap()
        .deactivate()
        .unwrap();
    assert!(matches!(
        guard.open_active_native(true),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    drop(guard);
    assert!(matches!(
        f.acquire(&scope),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
}
