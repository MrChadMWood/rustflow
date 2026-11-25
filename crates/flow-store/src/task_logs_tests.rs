use super::*;
use crate::test_scratch::{Scratch, copy_store_fixture};
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};

pub(super) fn profile() -> OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}

#[test]
fn attestation_checks_closed_report_not_arbitrary_worker_properties() {
    let p = profile();
    let summary = object!({"kind":"TASK_LOG_SUMMARY","coverage":"THIS_INVOCATION","reason":null,"observed_tasks":1,"dropped_entries":1,"dropped_log_bytes":10,"truncated":true,"retained_report_bytes":0,"report_byte_limit":report_capacity(&p).unwrap()-512});
    let encode = |v: &Value| {
        let mut b = serde_json::to_vec(v).unwrap();
        b.push(b'\n');
        b
    };
    assert!(ControllerAttestedTaskLogs::attest(encode(&summary), &p).is_ok());
    for field in [
        "unexpected",
        "reason",
        "observed_tasks",
        "retained_report_bytes",
        "truncated",
    ] {
        let mut bad = summary.clone();
        bad[field] = "worker supplied".into();
        assert!(ControllerAttestedTaskLogs::attest(encode(&bad), &p).is_err());
    }
    assert!(
        ControllerAttestedTaskLogs::attest(vec![b'x'; report_capacity(&p).unwrap() + 1], &p)
            .is_err()
    );
    let mut low = p.clone();
    low.query_bytes = 2047;
    assert!(report_capacity(&low).is_err());
    let mut no_new = summary;
    no_new["observed_tasks"] = 0.into();
    assert!(ControllerAttestedTaskLogs::attest(encode(&no_new), &p).is_err());
}

#[test]
fn inventory_charges_empty_files_and_refuses_before_unbounded_metadata_work() {
    let p = profile();
    // Test-owned fixture intentionally retained for physical-boundary inspection.
    let path = Scratch::new("task-log-inventory").retain();
    let root = Root::open(&path, false).unwrap();
    let dir = root.diagnostic_directory(true).unwrap().unwrap();
    for i in 0..p.limit("log_spool_bytes").unwrap() / RESERVATION {
        let name = format!("command:r128:{i:032x}.report");
        let file = std::fs::File::create(dir.path(&name)).unwrap();
        file.set_permissions(std::fs::Permissions::from_mode(0o600))
            .unwrap();
    }
    assert_eq!(inventory(&root, &p).unwrap().reserved, 65536);
    let extra = dir.path("command:r128:ffffffffffffffffffffffffffffffff.report");
    let file = std::fs::File::create(extra).unwrap();
    file.set_permissions(std::fs::Permissions::from_mode(0o600))
        .unwrap();
    assert_eq!(inventory(&root, &p).err(), Some(Error("RESOURCE_LIMIT")));
}

#[test]
fn versions_share_one_spool_and_file_count_allowance_at_exact_limits() {
    let p = profile();
    let scratch = Scratch::new("task-log-quota");
    let root = Root::open(scratch.path(), false).unwrap();
    let v1 = root.diagnostic_directory(true).unwrap().unwrap();
    let v2 = root.diagnostic_directory_version(2, true).unwrap().unwrap();
    for i in 0..128 {
        let (dir, name) = if i % 2 == 0 {
            (&v1, format!("command:r128:{i:032x}.report"))
        } else {
            (
                &v2,
                format!("command:r128:{i:032x}.command:r128:{i:032x}.report"),
            )
        };
        publish(dir, &name, b"", b"").unwrap();
    }
    let inventory_at_limit = inventory(&root, &p).unwrap();
    assert_eq!(inventory_at_limit.files.len(), 128);
    assert_eq!(inventory_at_limit.reserved, 65536);
    let mut low = p.clone();
    low.payload["limits"]["log_spool_bytes"] = "65535".into();
    assert_eq!(inventory(&root, &low).err(), Some(Error("RESOURCE_LIMIT")));
    publish(&v2, "command:r128:ffffffffffffffffffffffffffffffff.command:r128:ffffffffffffffffffffffffffffffff.report", b"", b"").unwrap();
    assert_eq!(inventory(&root, &p).err(), Some(Error("RESOURCE_LIMIT")));
}

fn segment(task: &str, hex: &str) -> Vec<u8> {
    report(task, hex, "COMPLETED_TASK_SEGMENT")
}

fn report(task: &str, hex: &str, coverage: &str) -> Vec<u8> {
    let p = profile();
    let entry = object!({"kind":"TASK_LOG","coverage":coverage,"command_id":task,
        "log_policy":"RAW_BOUNDED_NO_CREDENTIAL_PATTERNS","log_hex":hex,"raw_log_bytes":null,
        "redacted_log_bytes":null,"discarded_log_bytes":null,"fallback_reason":null});
    let mut bytes = serde_json::to_vec(&entry).unwrap();
    bytes.push(b'\n');
    let summary = object!({"kind":"TASK_LOG_SUMMARY","coverage":coverage,"reason":null,
        "observed_tasks":1,"dropped_entries":0,"dropped_log_bytes":0,"truncated":false,
        "retained_report_bytes":bytes.len(),"report_byte_limit":report_capacity(&p).unwrap()-512});
    bytes.extend(serde_json::to_vec(&summary).unwrap());
    bytes.push(b'\n');
    bytes
}

#[test]
fn completed_segment_closed_grammar_and_exact_report_capacity() {
    let p = profile();
    let task = "command:r128:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let bytes = segment(task, "6869");
    assert!(ControllerAttestedCompletedTaskLogs::attest(&bytes, &p).is_ok());
    assert!(ControllerAttestedTaskLogs::attest(bytes.clone(), &p).is_err());
    for bad in [
        bytes[..bytes.len() - 1].to_vec(),
        segment("run:r128:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", ""),
        segment(task, "xz"),
    ] {
        assert!(ControllerAttestedCompletedTaskLogs::attest(&bad, &p).is_err());
    }
    let entry_size = segment(task, "").len();
    let cap = report_capacity(&p).unwrap();
    let empty_entry = segment(task, "").iter().position(|b| *b == b'\n').unwrap() + 1;
    let hex_size = (cap - 512 - empty_entry) / 2 * 2;
    for size in [hex_size - 2, hex_size, hex_size + 2] {
        let candidate = segment(task, &"a".repeat(size));
        assert_eq!(
            ControllerAttestedCompletedTaskLogs::attest(&candidate, &p).is_ok(),
            size <= hex_size
        );
    }
    assert!(entry_size < cap);
    let oversized = segment(task, &"a".repeat(cap));
    assert!(ControllerAttestedCompletedTaskLogs::attest(&oversized, &p).is_err());
    for (field, value) in [
        ("observed_tasks", object!(2)),
        ("dropped_log_bytes", object!(1)),
        ("truncated", object!(true)),
    ] {
        let mut lines: Vec<Value> = bytes
            .split(|b| *b == b'\n')
            .filter(|b| !b.is_empty())
            .map(|b| serde_json::from_slice(b).unwrap())
            .collect();
        lines[1][field] = value;
        let mut bad = Vec::new();
        for line in lines {
            bad.extend(serde_json::to_vec(&line).unwrap());
            bad.push(b'\n');
        }
        assert!(ControllerAttestedCompletedTaskLogs::attest(&bad, &p).is_err());
    }
}

// Captured by the preserved, hash-bound old public native CLI, not synthesized
// SQL. Copy into a fresh test-owned private workspace; never change the original.
fn legacy_workspace(target: &Path) {
    use std::io::Read;
    let from = std::path::PathBuf::from(
        std::env::var_os("FLOW_TASK_LOGS_V1_WORKSPACE")
            .expect("set FLOW_TASK_LOGS_V1_WORKSPACE to the preserved v1 fixture"),
    );
    assert!(from.is_absolute());
    let files = [
        (
            "owner.lock",
            0,
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        ),
        (
            "retention.lock",
            0,
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        ),
        (
            "init-request.json",
            1333,
            "c24bd8f6054911fb55cdec088e7f722fa94c05c166cc633d0ceaa8d0a8f4e5ae",
        ),
        (
            "metadata.sqlite",
            561152,
            "b47a171f208215d9c1328034a0ddc32fb7e54dd2d9993386361610d8f9bc3ca1",
        ),
        (
            "format.json",
            1351,
            "7c450f9860821a2b56c8b41a8c8d737fca4b5637ce0e596b0b355a295c185bc7",
        ),
        (
            "source-ccba5b26ce76c2dfafbe604bfbea323360d1e8d50c68ff64339862a84fb0df84.utf8",
            117,
            "ccba5b26ce76c2dfafbe604bfbea323360d1e8d50c68ff64339862a84fb0df84",
        ),
        (
            "task-logs-v1/command:r128:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb.report",
            40882,
            "4db380c38e80d4108f37b2628e4c97de73ed81372e949d620f10adf1b1648868",
        ),
    ];
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(target.join("task-logs-v1"))
        .unwrap();
    for (name, len, digest) in files {
        let mut bytes = Vec::new();
        std::fs::File::open(from.join(name))
            .unwrap()
            .take(len + 1)
            .read_to_end(&mut bytes)
            .unwrap();
        assert_eq!(bytes.len() as u64, len, "fixture size: {name}");
        assert_eq!(
            identity::blob_digest(&bytes),
            format!("sha256:{digest}"),
            "fixture bytes: {name}"
        );
        let path = target.join(name);
        std::fs::write(&path, bytes).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
}

#[test]
#[ignore = "requires an explicitly provisioned predecessor reader and v1 workspace"]
fn native_v1_compatibility_v2_binding_duplicates_stale_inventory_and_shared_quota() {
    let scratch = Scratch::new("task-log-compatibility");
    let reader = verified_old_reader();
    legacy_workspace(scratch.path());
    mixed_report_controls(
        scratch.path(),
        "command:r128:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
        |path, source, legacy| old_reader_sees_only_legacy_report(&reader, path, source, legacy),
    );
}

#[test]
fn current_native_v1_and_v2_reports_share_binding_inventory_and_quota() {
    let p = profile();
    let scratch = Scratch::new("task-log-current");
    let path = scratch.path().join("workspace");
    let input = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/store/source-authorization-controls-v1");
    let manifest = copy_store_fixture(&input, &path);
    let run = &manifest["scenarios"]["run"];
    let source = run["source_command_id"].as_str().unwrap();
    let task = run["public_envelope"]["data"]["workflow"]["tasks"]["unit"]["command_id"]
        .as_str()
        .unwrap();
    // Real SOURCE and task completion from the checked-in producer fixture;
    // use the current v1 writer with controller-attested diagnostic bytes.
    let mut store = Store::open(&path, &p).unwrap();
    let bytes = report(task, &"61".repeat(20_000), "THIS_INVOCATION");
    let attested = ControllerAttestedTaskLogs::attest(bytes, &p).unwrap();
    assert_eq!(
        store.retain_task_logs(source, attested),
        Ok("TASK_LOGS_RETAINED")
    );
    drop(store);
    mixed_report_controls(&path, source, |_, _, _| {});
}

fn mixed_report_controls(
    path: &Path,
    source: &str,
    compare_old_reader: impl FnOnce(&Path, &str, &Value),
) {
    let p = profile();
    let stale = Snapshot::open(path, &p).unwrap();
    let legacy = stale.task_logs(source).unwrap();
    assert_eq!(legacy["association"]["format"], "rustflow-task-logs/1");
    let task = legacy["entries"][0]["command_id"].as_str().unwrap();
    let bytes = segment(task, "6869");
    let mut store = Store::open(path, &p).unwrap();
    let native_before_optional = state(&store.connection).unwrap();
    let publish_segment = |store: &mut Store<'_>, bytes: &[u8]| {
        store.retain_completed_task_logs(
            source,
            ControllerAttestedCompletedTaskLogs::attest(bytes, &p).unwrap(),
        )
    };
    // The old native report reserves ~40KiB; another 40KiB v2 is refused, not
    // granted a separate per-version spool. Native state and old report survive.
    let large = segment(task, &"61".repeat(20000));
    assert_eq!(
        publish_segment(&mut store, &large).unwrap(),
        "TASK_LOGS_SPOOL_FULL"
    );
    assert_eq!(
        publish_segment(&mut store, &bytes).unwrap(),
        "TASK_LOGS_RETAINED"
    );
    assert_eq!(
        publish_segment(&mut store, &bytes).unwrap(),
        "TASK_LOGS_EXISTING_REPORT_PRESERVED"
    );
    assert_eq!(state(&store.connection).unwrap(), native_before_optional);
    assert_eq!(stale.task_logs(source).unwrap(), legacy); // future segment not imported
    let snapshot = Snapshot::open(path, &p).unwrap();
    let retained = snapshot.task_logs(source).unwrap();
    assert_eq!(retained["legacy_report"], legacy);
    assert_eq!(retained["associations"][0]["task_command_id"], task);
    compare_old_reader(path, source, &legacy);
    let wrong_task = segment("command:r128:ffffffffffffffffffffffffffffffff", "");
    assert_eq!(
        publish_segment(&mut store, &wrong_task),
        Err(Error("CORRUPT_TASK_LOGS"))
    );
    let root = Root::open(path, false).unwrap();
    let dir = root
        .diagnostic_directory_version(2, false)
        .unwrap()
        .unwrap();
    let target = dir.path(&format!("{source}.{task}.report"));
    let good = std::fs::read(&target).unwrap();
    let moved = target.with_extension("replaced-test-fixture");
    std::fs::rename(&target, &moved).unwrap();
    std::fs::write(&target, &good).unwrap();
    std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(
        snapshot.task_logs(source).err(),
        Some(Error("TASK_LOGS_CHANGED_SINCE_SNAPSHOT"))
    );
    std::fs::remove_file(&target).unwrap();
    std::fs::rename(&moved, &target).unwrap();
    std::fs::write(&target, b"torn").unwrap();
    assert_eq!(
        snapshot.task_logs(source).err(),
        Some(Error("TASK_LOGS_CHANGED_SINCE_SNAPSHOT"))
    );
    assert_eq!(
        publish_segment(&mut store, &bytes).err(),
        Some(Error("CORRUPT_TASK_LOGS"))
    );
    assert_eq!(std::fs::read(&target).unwrap(), b"torn");
    let split = good.iter().position(|b| *b == b'\n').unwrap();
    let header: Value = serde_json::from_slice(&good[..split]).unwrap();
    for (field, value) in [
        (
            "source_command_id",
            object!("command:r128:ffffffffffffffffffffffffffffffff"),
        ),
        (
            "task_command_id",
            object!("run:r128:ffffffffffffffffffffffffffffffff"),
        ),
        (
            "workspace_id",
            object!("workspace:r128:ffffffffffffffffffffffffffffffff"),
        ),
        (
            "incarnation",
            object!("incarnation:r128:ffffffffffffffffffffffffffffffff"),
        ),
        ("source_birth", object!("0")),
        ("native_cut", object!(i64::MAX)),
        ("completion_sequence", object!(0)),
        ("unexpected", object!(true)),
    ] {
        let mut bad = header.clone();
        bad[field] = value;
        let mut bytes = serde_json::to_vec(&bad).unwrap();
        bytes.extend_from_slice(&good[split..]);
        std::fs::write(&target, bytes).unwrap();
        let current = Snapshot::open(path, &p).unwrap();
        assert_eq!(
            current.task_logs(source).err(),
            Some(Error("CORRUPT_TASK_LOGS")),
            "{field}"
        );
        // Optional corruption is deferred; unrelated native inspection remains
        // valid and no optional JSON establishes native completion authority.
        assert!(current.source_outcome(source).unwrap().is_some());
    }
    std::fs::write(&target, good).unwrap();
}

fn verified_old_reader() -> std::path::PathBuf {
    use std::io::Read;
    let old_flow = std::path::PathBuf::from(
        std::env::var_os("FLOW_TASK_LOGS_V1_READER")
            .expect("set FLOW_TASK_LOGS_V1_READER to the pinned predecessor executable"),
    );
    assert!(old_flow.is_absolute());
    const BYTES: u64 = 244_846_944;
    let input = std::fs::File::open(&old_flow).unwrap();
    assert_eq!(input.metadata().unwrap().len(), BYTES);
    let mut input = input.take(BYTES + 1);
    let mut digest = identity::BlobHasher::default();
    let mut buffer = [0_u8; 65536];
    loop {
        let n = input.read(&mut buffer).unwrap();
        if n == 0 {
            break;
        }
        digest.update(&buffer[..n]).unwrap();
    }
    assert_eq!(
        digest.finish(),
        (
            "sha256:c84fc2b79a7b0b420a17fef6d5f0a0409202add3d88252f72173dbc7c8a35f4e".into(),
            BYTES
        )
    );
    old_flow
}

fn old_reader_sees_only_legacy_report(old_flow: &Path, path: &Path, source: &str, legacy: &Value) {
    let profile_path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../profiles/candidates/builder-linux.json");
    let old_read = std::process::Command::new(old_flow)
        .arg("inspect")
        .arg("--workspace")
        .arg(path)
        .arg("--profile")
        .arg(profile_path)
        .args([
            "--candidate-profile",
            "--intent",
            source,
            "--task-logs",
            "--json",
        ])
        .env_clear()
        .env("PATH", "/nonexistent")
        .output()
        .unwrap();
    assert!(
        old_read.status.success(),
        "{}",
        String::from_utf8_lossy(&old_read.stdout)
    );
    assert_eq!(
        &serde_json::from_slice::<Value>(&old_read.stdout).unwrap()["data"],
        legacy
    );
}

#[test]
fn exclusive_publish_preserves_existing_objects_and_detectable_partial_write() {
    let scratch = Scratch::new("task-log-publish");
    let root = Root::open(scratch.path(), false).unwrap();
    let dir = root.diagnostic_directory(true).unwrap().unwrap();
    let name = "command:r128:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb.report";
    publish(&dir, name, b"header", b"payload\n").unwrap();
    assert_eq!(dir.read(name, 64).unwrap().unwrap(), b"header\npayload\n");
    assert_eq!(
        publish(&dir, name, b"different", b"replacement"),
        Err(Error("TASK_LOGS_WRITE_FAILED"))
    );
    assert_eq!(dir.read(name, 64).unwrap().unwrap(), b"header\npayload\n");
    struct FullDisk {
        remaining: usize,
    }
    impl Write for FullDisk {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if self.remaining == 0 {
                return Err(std::io::Error::from_raw_os_error(28));
            }
            let size = bytes.len().min(self.remaining);
            self.remaining -= size;
            Ok(size)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    for remaining in 0..14 {
        assert_eq!(
            write_report(FullDisk { remaining }, b"header", b"payload\n"),
            Err(Error("TASK_LOGS_WRITE_FAILED"))
        );
    }
    assert_eq!(
        write_report(FullDisk { remaining: 15 }, b"header", b"payload\n"),
        Ok(())
    );
}

#[test]
fn actual_file_size_limit_failure_does_not_claim_complete_publication() {
    const CHILD: &str = "RUSTFLOW_TASK_LOG_FSIZE_CHILD";
    if let Some(path) = std::env::var_os(CHILD) {
        let root = Root::open(Path::new(&path), false).unwrap();
        let dir = root.diagnostic_directory(false).unwrap().unwrap();
        let name = "command:r128:cccccccccccccccccccccccccccccccc.report";
        assert_eq!(
            publish(&dir, name, b"header", b"payload\n"),
            Err(Error("TASK_LOGS_WRITE_FAILED"))
        );
        assert_eq!(dir.read(name, 64).unwrap().unwrap(), b"h");
        return;
    }
    let scratch = Scratch::new("task-log-file-size");
    let path = scratch.path();
    let root = Root::open(path, false).unwrap();
    root.diagnostic_directory(true).unwrap().unwrap();
    let output = std::process::Command::new("python3").args(["-B", "-c", "import os,resource,signal,sys; signal.signal(signal.SIGXFSZ,signal.SIG_IGN); resource.setrlimit(resource.RLIMIT_FSIZE,(1,1)); os.execv(sys.argv[1],sys.argv[1:])"])
        .arg(std::env::current_exe().unwrap())
        .args(["--exact", "workspace::task_logs::tests::actual_file_size_limit_failure_does_not_claim_complete_publication", "--nocapture"])
        .env(CHILD, path).output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
}
