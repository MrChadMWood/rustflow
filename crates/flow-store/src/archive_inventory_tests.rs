use super::*;

#[test]
fn sequence_match_preserves_exact_decimal_string_semantics() {
    for sequence in [i64::MIN, -1, 0, 1, 42, i64::MAX] {
        assert!(exact_sequence(
            Some(&object!(sequence.to_string())),
            sequence
        ));
        assert!(!exact_sequence(Some(&object!(sequence)), sequence));
    }
    for spelling in ["", "00", "-0", "+0", " 0", "0 ", "０"] {
        assert!(!exact_sequence(Some(&object!(spelling)), 0), "{spelling:?}");
    }
    for spelling in ["01", "+1", "18446744073709551616", "000000000000000000001"] {
        assert!(!exact_sequence(Some(&object!(spelling)), 1), "{spelling:?}");
    }
    assert!(!exact_sequence(None, 0));
    assert!(!exact_sequence(Some(&Value::Null), 0));
}

#[test]
fn unsigned_counters_match_only_canonical_decimal_strings() {
    for expected in [0, 1, i64::MAX as u64 + 1, u64::MAX] {
        let canonical = expected.to_string();
        for spelling in [
            canonical.clone(),
            format!("0{canonical}"),
            format!("+{canonical}"),
            format!("-{canonical}"),
            format!("{canonical} "),
            String::from("18446744073709551616"),
            String::from("０"),
        ] {
            assert_eq!(
                exact_unsigned_decimal(Some(&object!(spelling)), expected),
                spelling == canonical,
                "{spelling:?} against {expected}"
            );
        }
        assert!(!exact_unsigned_decimal(Some(&object!(expected)), expected));
    }
    let max_index = object!(usize::MAX.to_string());
    assert!(exact_unsigned_decimal(Some(&max_index), usize::MAX));
    assert!(!exact_unsigned_decimal(None, 0usize));
    assert!(!exact_unsigned_decimal(Some(&Value::Null), 0usize));
}
use crate::test_scratch::Scratch;
use std::{
    fs,
    path::PathBuf,
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

struct Running(std::process::Child);
impl std::ops::Deref for Running {
    type Target = std::process::Child;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
impl std::ops::DerefMut for Running {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}
impl Drop for Running {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
        }
        let _ = self.0.wait();
    }
}

#[test]
#[ignore = "requires a selected current-source CLI and Python; use tools/project.py test-native"]
fn running_cut_ignores_later_terminal_and_refuses_corrupt_old_reference() {
    running_cut(false, "builder-linux.json");
    running_cut(true, "builder-linux.json");
}

#[test]
#[ignore = "requires a selected current-source CLI and Python; use tools/project.py test-native"]
fn existing_200k_profile_preserves_running_cut_and_guard_lifetime() {
    // Separate matched-profile observation; the original 100k obligation above
    // remains unchanged and must not be relabeled by this positive.
    running_cut(false, "builder-linux-dx008.json");
    running_cut(true, "builder-linux-dx008.json");
}

fn running_cut(wait_in_producer: bool, profile_name: &str) {
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .unwrap();
    let binary = configured_file("FLOW_ARCHIVE_TEST_BINARY", "current-source flow CLI");
    let interpreter = configured_file("FLOW_ARCHIVE_TEST_PYTHON", "Python interpreter");
    let output = std::env::var_os("FLOW_ARCHIVE_TEST_OUTPUT_ROOT");
    let scratch = match &output {
        Some(parent) => Scratch::in_dir(Path::new(parent), "archive-cut"),
        None => Scratch::new("archive-cut"),
    };
    let root = scratch.path();
    let profile_path = repo.join("profiles/candidates").join(profile_name);
    let profile = flow_model::profile::parse(&fs::read(&profile_path).unwrap(), true).unwrap();
    let workspace = root.join("workspace");
    let source = root.join("workflow.py");
    let ready = root.join("ready");
    let release = root.join("release");
    let wait = format!(
        "    Path({:?}).touch()\n    while not Path({:?}).exists():\n        time.sleep(0.005)\n",
        ready.to_str().unwrap(),
        release.to_str().unwrap()
    );
    fs::write(&source, format!(
        "from flow_sdk import DAG, task\nfrom pathlib import Path\nimport time\n@task\ndef produce():\n{}    return 7\n@task\ndef consume(value):\n{}    return value+1\nwith DAG('archive-cut') as workflow:\n    consume(produce())\n",
        if wait_in_producer { &wait } else { "" }, if wait_in_producer { "" } else { &wait })).unwrap();
    initialize(&workspace, &event_id("command").unwrap(), &profile).unwrap();
    let stdout = File::create(root.join("run.stdout")).unwrap();
    let stderr = File::create(root.join("run.stderr")).unwrap();
    let mut child = Running(
        Command::new(&binary)
            .arg("run")
            .arg(&source)
            .arg("--workspace")
            .arg(&workspace)
            .arg("--profile")
            .arg(&profile_path)
            .arg("--candidate-profile")
            .arg("--interpreter")
            .arg(interpreter)
            .arg("--trust-project")
            .arg("--intent")
            .arg(event_id("command").unwrap())
            .arg("--json")
            .stdout(Stdio::from(stdout))
            .stderr(Stdio::from(stderr))
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    while !ready.exists() {
        if let Some(status) = child.try_wait().unwrap() {
            panic!("run ended before ready: {status}; {}", root.display());
        }
        if Instant::now() >= deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("ready timeout");
        }
        thread::sleep(Duration::from_millis(5));
    }
    let snapshot = Snapshot::open(&workspace, &profile).unwrap();
    let id: String = snapshot
        .connection
        .query_row(
            "SELECT entity_id FROM facts WHERE kind='WORKFLOW_INTENDED' AND sequence<=?1",
            [snapshot.cut],
            |row| row.get(0),
        )
        .unwrap();
    let before = snapshot.archive_workflow(&id, false, false).unwrap();
    assert!(before.view()["terminal"].is_null());
    assert_eq!(
        before.view()["tasks"].as_object().unwrap().len(),
        usize::from(!wait_in_producer)
    );
    let exported = Command::new(&binary)
        .args(["archive", "export", "--workspace"])
        .arg(&workspace)
        .arg("--workflow")
        .arg(&id)
        .arg("--output")
        .arg(root.join("export"))
        .arg("--profile")
        .arg(&profile_path)
        .args([
            "--candidate-profile",
            "--archive-budget",
            "development-20261116",
            "--json",
        ])
        .output()
        .unwrap();
    fs::write(root.join("export.stdout"), &exported.stdout).unwrap();
    fs::write(root.join("export.stderr"), &exported.stderr).unwrap();
    assert!(
        exported.status.success(),
        "{}",
        String::from_utf8_lossy(&exported.stdout)
    );
    fs::write(&release, b"release").unwrap();
    assert!(child.wait().unwrap().success());
    let after = snapshot.archive_workflow(&id, false, false).unwrap();
    assert_eq!(after.view(), before.view());
    assert_eq!(snapshot.connection.total_changes(), 0);
    // Native validated connection to this test-owned workspace only. Damage is
    // deliberately after the captured cut: it must not become an old dependency.
    let store = Store::open(&workspace, &profile).unwrap();
    store.connection.execute("UPDATE facts SET body_digest='corrupt-new-terminal' WHERE kind='WORKFLOW_COMPLETED' AND entity_id=?1", [&id]).unwrap();
    assert_eq!(
        snapshot.archive_workflow(&id, false, false).unwrap().view(),
        before.view()
    );
    // The old immutable Definition is required: damage must still refuse.
    let definition = before.view()["initial"]["construction"]["definition"]["record_id"]
        .as_str()
        .unwrap();
    store
        .connection
        .execute(
            "UPDATE records SET body_digest='corrupt-old-definition' WHERE record_id=?1",
            [definition],
        )
        .unwrap();
    assert!(snapshot.archive_workflow(&id, false, false).is_err());
    let inspected = Command::new(&binary)
        .args(["archive", "inspect", "--input"])
        .arg(root.join("export/archive.lfar"))
        .arg("--profile")
        .arg(&profile_path)
        .args([
            "--candidate-profile",
            "--archive-budget",
            "development-20261116",
            "--json",
        ])
        .env("PATH", "/nonexistent")
        .output()
        .unwrap();
    fs::write(root.join("inspect.stdout"), &inspected.stdout).unwrap();
    assert!(
        inspected.status.success(),
        "{}",
        String::from_utf8_lossy(&inspected.stdout)
    );
    let inspected: Value = serde_json::from_slice(&inspected.stdout).unwrap();
    assert_eq!(inspected["data"], *before.view());
    if wait_in_producer {
        crate::deadline_clock::elapse(Duration::from_millis(
            profile.limit("reader_lifetime_ms").unwrap() as u64,
        ));
        assert_eq!(before.ensure_live(), Err(Error("ARTIFACT_DEADLINE")));
        assert_eq!(
            ContentGuard::exclusive(&snapshot._root).err(),
            Some(Error("GC_BUSY"))
        );
    }
    if output.is_some() {
        scratch.retain();
    }
}

fn configured_file(name: &str, description: &str) -> PathBuf {
    let path = PathBuf::from(
        std::env::var_os(name)
            .unwrap_or_else(|| panic!("set {name} to the selected {description}")),
    );
    assert!(
        path.is_absolute() && path.is_file(),
        "{name}: {}",
        path.display()
    );
    path
}

#[test]
#[ignore = "requires a fresh private clone of a genuine 200k ordinary native workflow"]
fn composed_archive_inventory_requires_fact_projection_and_record_closure() {
    let workspace = PathBuf::from(std::env::var_os("FLOW_ARCHIVE_INVENTORY_FIXTURE").unwrap());
    let profile = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux-dx008.json"),
        true,
    )
    .unwrap();
    let snapshot = Snapshot::open(&workspace, &profile).unwrap();
    let id: String = snapshot
        .connection
        .query_row(
            "SELECT entity_id FROM facts WHERE kind='WORKFLOW_INTENDED'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let before = snapshot.archive_workflow(&id, false, false).unwrap();
    assert!(!before.view()["tasks"].as_object().unwrap().is_empty());
    let store = Store::open(&workspace, &profile).unwrap();
    // Use real executed rows, never a SQL-created positive. Every destructive
    // control below is confined to the explicitly supplied private fixture clone.
    // Disable FK enforcement only on the test injector so corruption reaches
    // the reader rather than being refused by the injector's own constraints.
    store
        .connection
        .execute_batch("PRAGMA foreign_keys=OFF")
        .unwrap();
    for (table, condition) in [
        ("facts", " WHERE kind='TASK_COMPLETED'"),
        ("task_completions", ""),
        ("records", " WHERE domain='definition'"),
    ] {
        let mut query = store
            .connection
            .prepare(&format!("SELECT * FROM {table}{condition}"))
            .unwrap();
        let columns = query.column_count();
        let rows = query
            .query_map([], |row| {
                (0..columns)
                    .map(|i| row.get::<_, rusqlite::types::Value>(i))
                    .collect::<Result<Vec<_>, _>>()
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        drop(query);
        assert!(
            store
                .connection
                .execute(&format!("DELETE FROM {table}{condition}"), [])
                .unwrap()
                > 0
        );
        let error = snapshot.archive_workflow(&id, false, false).err().unwrap();
        eprintln!("archive missing {table}: {}", error.0);
        assert_eq!(error, Error("CORRUPT_STORE"));
        let placeholders = vec!["?"; columns].join(",");
        for row in rows {
            store
                .connection
                .execute(
                    &format!("INSERT INTO {table} VALUES({placeholders})"),
                    rusqlite::params_from_iter(row),
                )
                .unwrap();
        }
        assert_eq!(
            snapshot.archive_workflow(&id, false, false).unwrap().view(),
            before.view()
        );
    }
}
