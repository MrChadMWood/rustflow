use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    path::PathBuf,
};

static NEXT: AtomicUsize = AtomicUsize::new(0);

struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        let base = std::env::var_os("RUSTFLOW_OBSERVATION_TEST_ROOT")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("/tmp/opencode"));
        let path = base.join(format!(
            "observation-capture-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
        eprintln!("OWNED_OBSERVATION_FIXTURE {}", path.display());
        Self(path)
    }
    fn put(&self, name: &str, bytes: &[u8]) {
        fs::write(self.0.join(name), bytes).unwrap();
    }
}
// Retain fresh owned fixtures, including failures, for coordinator inspection.
fn budget() -> CaptureBudget {
    CaptureBudget {
        work: 100_000,
        retained: 4096,
        object_bytes: 4096,
        handles: 128,
    }
}

#[test]
fn actual_read_only_descriptors_capture_without_chmod_or_source_writes() {
    let fixture = Fixture::new();
    fixture.put("complete", b"completed producer bytes");
    let path = fixture.0.join("complete");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o400)).unwrap();
    fs::set_permissions(&fixture.0, fs::Permissions::from_mode(0o500)).unwrap();
    let before = fs::metadata(&path).unwrap();
    let mut budget = budget();
    let scope = ReadScope::open(&fixture.0, &mut budget).unwrap();
    let capture = scope
        .capture(
            "complete",
            24,
            &identity::blob_digest(b"completed producer bytes"),
            &mut budget,
        )
        .unwrap();
    assert_eq!(capture.bytes(), b"completed producer bytes");
    let flags = rustix::fs::fcntl_getfl(&capture.file).unwrap();
    assert_eq!(flags & OFlags::ACCMODE, OFlags::RDONLY);
    capture.recheck(&scope, &mut budget).unwrap();
    let after = fs::metadata(&path).unwrap();
    assert_eq!(
        (
            before.mode(),
            before.mtime(),
            before.mtime_nsec(),
            before.ctime(),
            before.ctime_nsec()
        ),
        (
            after.mode(),
            after.mtime(),
            after.mtime_nsec(),
            after.ctime(),
            after.ctime_nsec()
        )
    );
    assert_eq!(fs::read(path).unwrap(), capture.bytes());
}

#[test]
fn source_replacement_truncation_growth_and_foreign_scope_refuse() {
    for change in ["replace", "truncate", "grow", "foreign"] {
        let fixture = Fixture::new();
        fixture.put("object", b"data");
        let mut budget = budget();
        let scope = ReadScope::open(&fixture.0, &mut budget).unwrap();
        let capture = scope
            .capture("object", 4, &identity::blob_digest(b"data"), &mut budget)
            .unwrap();
        match change {
            "replace" => {
                fixture.put("successor", b"data");
                fs::rename(fixture.0.join("successor"), fixture.0.join("object")).unwrap();
            }
            "truncate" => fixture.put("object", b"d"),
            "grow" => fixture.put("object", b"data2"),
            _ => {
                let foreign = Fixture::new();
                foreign.put("object", b"data");
                let other = ReadScope::open(&foreign.0, &mut budget).unwrap();
                assert_eq!(
                    capture.recheck(&other, &mut budget),
                    Err(Error("OBSERVATION_SCOPE_MISMATCH"))
                );
                continue;
            }
        }
        assert_eq!(
            capture.recheck(&scope, &mut budget),
            Err(Error("OBSERVATION_SOURCE_CHANGED"))
        );
        // Captured bytes remain usable as evidence of bytes read, not of seal.
        assert_eq!(capture.bytes(), b"data");
    }
}

#[test]
fn traversal_symlink_hardlink_and_nonregular_inputs_refuse() {
    let fixture = Fixture::new();
    fixture.put("regular", b"data");
    symlink("regular", fixture.0.join("link")).unwrap();
    fs::hard_link(fixture.0.join("regular"), fixture.0.join("hard")).unwrap();
    fs::create_dir(fixture.0.join("directory")).unwrap();
    let mut budget = budget();
    let scope = ReadScope::open(&fixture.0, &mut budget).unwrap();
    for name in [
        "../regular",
        "/regular",
        "a/b",
        "a\\b",
        ".",
        "..",
        "",
        "link",
        "hard",
        "regular",
        "directory",
    ] {
        assert!(
            scope
                .capture(name, 4, &identity::blob_digest(b"data"), &mut budget)
                .is_err(),
            "{name}"
        );
    }
    assert!(ReadScope::open(&fixture.0.join("."), &mut budget).is_err());
    let outer = Fixture::new();
    symlink(&fixture.0, outer.0.join("linked-root")).unwrap();
    assert!(ReadScope::open(&outer.0.join("linked-root"), &mut budget).is_err());
}

#[test]
fn corruption_and_size_mismatch_do_not_return_captures() {
    let fixture = Fixture::new();
    fixture.put("object", b"data");
    let mut budget = budget();
    let scope = ReadScope::open(&fixture.0, &mut budget).unwrap();
    assert!(matches!(
        scope.capture("object", 4, &identity::blob_digest(b"evil"), &mut budget),
        Err(Error("OBSERVATION_SOURCE_CORRUPT"))
    ));
    assert!(matches!(
        scope.capture("object", 3, &identity::blob_digest(b"dat"), &mut budget),
        Err(Error("OBSERVATION_SOURCE_CHANGED"))
    ));
    assert!(matches!(
        scope.capture("object", 4, "sha256:no", &mut budget),
        Err(Error("INVALID_OBSERVATION_DIGEST"))
    ));
}

#[test]
fn aggregate_byte_and_work_limits_are_not_renewed_per_capture() {
    let fixture = Fixture::new();
    fixture.put("object", b"data");
    let mut budget = budget();
    budget.retained = 4;
    let scope = ReadScope::open(&fixture.0, &mut budget).unwrap();
    let _capture = scope
        .capture("object", 4, &identity::blob_digest(b"data"), &mut budget)
        .unwrap();
    assert!(matches!(
        scope.capture("object", 4, &identity::blob_digest(b"data"), &mut budget),
        Err(Error("RESOURCE_LIMIT"))
    ));
    budget.work = 1;
    assert_eq!(budget.charge(2), Err(Error("RESOURCE_LIMIT")));
    assert_eq!(budget.charge(1), Err(Error("RESOURCE_LIMIT")));
}

#[test]
fn descriptor_admission_and_oversize_refusal_precede_byte_allocation() {
    let fixture = Fixture::new();
    fixture.put("large", &[0; 4097]);
    fixture.put("empty", b"");
    let mut budget = budget();
    let scope = ReadScope::open(&fixture.0, &mut budget).unwrap();
    assert!(matches!(
        scope.capture(
            "large",
            4097,
            &identity::blob_digest(&[0; 4097]),
            &mut budget
        ),
        Err(Error("RESOURCE_LIMIT"))
    ));
    assert_eq!(budget.retained, 4096);
    budget.handles = 1;
    let empty = scope
        .capture("empty", 0, &identity::blob_digest(b""), &mut budget)
        .unwrap();
    assert!(empty.bytes().is_empty());
    assert!(matches!(
        scope.capture("empty", 0, &identity::blob_digest(b""), &mut budget),
        Err(Error("RESOURCE_LIMIT"))
    ));
}

#[test]
fn direct_read_does_not_demand_ambient_ancestor_list_permissions() {
    let fixture = Fixture::new();
    fixture.put("object", b"data");
    fs::set_permissions(&fixture.0, fs::Permissions::from_mode(0o100)).unwrap();
    let mut budget = budget();
    let scope = ReadScope::open(&fixture.0, &mut budget).unwrap();
    let captured = scope
        .capture("object", 4, &identity::blob_digest(b"data"), &mut budget)
        .unwrap();
    assert_eq!(captured.bytes(), b"data");
    assert_eq!(fs::metadata(&fixture.0).unwrap().mode() & 0o777, 0o100);
    drop(captured);
    drop(scope);
    // Fixture-owner cleanup only, after the permission-preservation assertion
    // and handle closure; leave evidence accessible to ordinary backups.
    fs::set_permissions(&fixture.0, fs::Permissions::from_mode(0o700)).unwrap();
}
