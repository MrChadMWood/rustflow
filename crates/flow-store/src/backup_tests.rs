use super::*;

#[path = "backup_registration_tests.rs"]
mod registration;
use std::{fs, ops::Deref, os::unix::fs::DirBuilderExt, path::PathBuf};

struct Scratch(PathBuf);

impl Deref for Scratch {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.0
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("backup test scratch retained at {}", self.display());
        } else {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
}

fn fixture() -> (Scratch, OperationalProfile) {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux-dx008.json"),
        true,
    )
    .unwrap();
    let tmp = std::env::temp_dir().canonicalize().unwrap();
    let path = tmp.join(format!("rustflow-backup-{}", event_id("command").unwrap()));
    fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
    let base = Scratch(path);
    initialize(&base.join("source"), &event_id("command").unwrap(), &p).unwrap();
    (base, p)
}

/// A fresh fixture bound to the private finite profile of `test_profiles`: only
/// the reader and owner wall-clock lifetimes are raised. For composed
/// registration proofs that keep one reader open across many unoptimized
/// phases and assert rows, bytes and refusals, never elapsed time, so a loaded
/// host cannot expire them before the oracle under test is reached.
fn long_fixture() -> (Scratch, OperationalProfile) {
    let p = crate::test_profiles::fixture_profile(include_bytes!(
        "../../../profiles/candidates/builder-linux-dx008.json"
    ));
    let tmp = std::env::temp_dir().canonicalize().unwrap();
    let path = tmp.join(format!("rustflow-backup-{}", event_id("command").unwrap()));
    fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
    let base = Scratch(path);
    initialize(&base.join("source"), &event_id("command").unwrap(), &p).unwrap();
    (base, p)
}

#[test]
fn opaque_authentication_uses_one_exact_processed_byte_allowance_and_shared_native_work() {
    let (base, p) = fixture();
    let source = base.join("source");
    let mut writer = Store::open(&source, &p).unwrap();
    capture(
        &mut writer,
        b"opaque_bytes_are_not_json_parser_units = True\n",
    );
    drop(writer);
    let snapshot = Snapshot::open(&source, &p).unwrap();
    let bytes: i64 = snapshot.connection.query_row(
        "SELECT (SELECT sum(length(canonical_body)) FROM records)+(SELECT sum(length(canonical_body)) FROM facts)+(SELECT sum(length(body)) FROM read_projection_versions)",
        [], |r| r.get(0)).unwrap();
    let bytes = u64::try_from(bytes).unwrap();
    let mut short = Budget::new(&p, Instant::now()).unwrap();
    short.remaining = bytes - 1;
    assert_eq!(
        inventory::collect(&snapshot, &mut short),
        Err(Error("RESOURCE_LIMIT"))
    );
    let mut exact = Budget::new(&p, Instant::now()).unwrap();
    exact.remaining = bytes;
    assert!(
        !inventory::collect(&snapshot, &mut exact)
            .unwrap()
            .is_empty()
    );
    assert_eq!(exact.remaining, 0);
    assert_eq!(
        inventory::collect(&snapshot, &mut exact),
        Err(Error("RESOURCE_LIMIT"))
    );
    let operation = snapshot.read_operation().unwrap();
    let remaining = read_operation::remaining_work(&snapshot.connection);
    read_operation::step(&snapshot.connection, remaining).unwrap();
    let mut full_bytes = Budget::new(&p, Instant::now()).unwrap();
    let result = inventory::collect(&snapshot, &mut full_bytes);
    assert_eq!(
        operation.finish(&snapshot.connection, result),
        Err(Error("RESOURCE_LIMIT"))
    );
    println!("OPAQUE_BYTE_BUDGET exact={bytes} short/nonrenewal/shared-native-work PASS");
}

/// Runner-only genuine native initializer, before any genesis/header exists.
/// Optional effect semantics are explicit fixture selection, not public default
/// activation or rewriting an already-initialized store with SQL.
#[test]
#[ignore = "requires explicit fresh owned effect fixture paths"]
fn initialize_effect_fixture() {
    let path = PathBuf::from(std::env::var_os("FLOW_BACKUP_INIT_WORKSPACE").unwrap());
    assert!(!path.exists());
    let p = flow_model::profile::parse(
        &fs::read(std::env::var_os("FLOW_BACKUP_INIT_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let mut contracts = crate::storage_format::manifest().unwrap();
    contracts["required_contracts"][crate::storage_format::EXTERNAL_EFFECTS] = object!(1);
    Initializer::prepare_contracts(&path, &event_id("command").unwrap(), &p, Some(contracts))
        .unwrap()
        .finish()
        .unwrap();
}

#[test]
#[ignore = "requires a fresh native publication candidate supplied by the runner"]
fn publication_race_fixture() {
    let source = PathBuf::from(std::env::var_os("FLOW_BACKUP_RACE_SOURCE").unwrap());
    let destination = PathBuf::from(std::env::var_os("FLOW_BACKUP_RACE_DESTINATION").unwrap());
    let p = flow_model::profile::parse(
        &fs::read(std::env::var_os("FLOW_BACKUP_INIT_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let candidate = std::env::var("FLOW_BACKUP_RACE_CANDIDATE").unwrap();
    let before = Snapshot::open(&source, &p).unwrap().summary().unwrap();
    let mut accepted = None;
    let mut added_source = None;
    let mut restarted = false;
    let mut previous = 0;
    let result = backup_with_step(&source, &destination, &p, |round, remaining| {
        if round == 3 {
            let mut store = Store::open(&source, &p)?;
            let owner = store.stamp();
            assert!(matches!(
                ContentGuard::exclusive(&store.root),
                Err(Error("GC_BUSY"))
            ));
            accepted = Some(store.accept_publication(&owner, &event_id("command")?, &candidate)?);
            added_source = Some(capture(
                &mut store,
                b"installed_between_online_copy_chunks = True\n",
            ));
        }
        if round > 3 && remaining >= previous {
            restarted = true;
        }
        previous = remaining;
        Ok(())
    })
    .unwrap();
    assert!(restarted);
    let raw = fs::read(destination.join("backup-manifest.json")).unwrap();
    let manifest: Manifest = serde_json::from_slice(&raw).unwrap();
    assert!(
        manifest
            .payloads
            .iter()
            .any(|p| Some(&p.subject) == added_source.as_ref())
    );
    assert!(manifest.cut > before["read_cut"].as_str().unwrap().parse::<i64>().unwrap());
    let c = sqlite::inactive(&destination.join("historical.sqlite"), &p).unwrap();
    let head: String = c
        .query_row("SELECT head_acceptance FROM workspace_header", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(
        Some(&Value::String(head)),
        accepted.as_ref().map(|a| &a["event_id"])
    );
    fs::write(destination.parent().unwrap().join("race-observations.json"), serde_json::to_vec_pretty(&object!({"before":before,"after":result,"accepted":accepted,"new_source":added_source,"engine_restarted":restarted,"exclusive_guard_blocked":true,"writer_progressed":true})).unwrap()).unwrap();
}

#[test]
#[ignore = "external runner kills this process at an explicit private fixture boundary"]
fn crash_fixture() {
    let base = PathBuf::from(std::env::var_os("FLOW_BACKUP_CRASH_ROOT").unwrap());
    let phase = std::env::var("FLOW_BACKUP_CRASH_PHASE").unwrap();
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux-dx008.json"),
        true,
    )
    .unwrap();
    let source = base.join("source");
    assert!(!source.exists());
    initialize(&source, &event_id("command").unwrap(), &p).unwrap();
    let mut writer = Store::open(&source, &p).unwrap();
    capture(&mut writer, b"retained_after_real_process_kill = True\n");
    drop(writer);
    let marker = base.join("paused.json");
    let notify = move |at: &str, path: &Path| -> Result<(), Error> {
        fs::write(
            &marker,
            serde_json::to_vec(&object!({"phase":at,"path":path})).unwrap(),
        )
        .unwrap();
        loop {
            std::thread::park();
        }
    };
    let directory_phase = phase.clone();
    crate::protected_publication::directory::with_control(
        Box::new(move |at, path| {
            if at == directory_phase {
                notify(at, path)?;
            }
            Ok(())
        }),
        || {
            backup_with_step(&source, &base.join("backup"), &p, |round, _| {
                if phase == "metadata" && round == 3 {
                    fs::write(base.join("paused.json"), b"{\"phase\":\"metadata\"}").unwrap();
                    loop {
                        std::thread::park();
                    }
                }
                Ok(())
            })
            .unwrap();
        },
    );
}

#[test]
fn published_sync_error_never_rolls_back_public_backup_and_collision_preserves_it() {
    let (base, p) = fixture();
    let source = base.join("source");
    let mut writer = Store::open(&source, &p).unwrap();
    capture(&mut writer, b"complete_before_sync_error = True\n");
    drop(writer);
    let destination = base.join("backup");
    let result = crate::protected_publication::directory::with_control(
        Box::new(|at, _| {
            if at == "published" {
                Err(Error("INJECTED_SYNC_ERROR"))
            } else {
                Ok(())
            }
        }),
        || backup(&source, &destination, &p),
    );
    assert_eq!(result, Err(Error("ARCHIVE_PUBLICATION_UNCERTAIN")));
    let before = fs::read(destination.join("format.json")).unwrap();
    super::super::restore::restore(&destination, &base.join("restored"), &p).unwrap();
    assert_eq!(
        backup(&source, &destination, &p),
        Err(Error("ARCHIVE_DESTINATION_EXISTS"))
    );
    assert_eq!(before, fs::read(destination.join("format.json")).unwrap());
}

#[test]
fn real_elapsed_deadline_aborts_without_renewal_or_complete_seal() {
    // Real-clock opt-in (see `deadline_clock`): the backup budget must expire on
    // real elapsed time. Either way the copy refuses with BACKUP_DEADLINE, so a
    // loaded setup cannot turn this into a false success or failure.
    let _clock = crate::deadline_clock::real_clock();
    let (base, p) = fixture();
    let lifetime = Duration::from_millis(p.limit("invocation_deadline_ms").unwrap() as u64 + 5);
    assert_eq!(
        backup_with_step(
            &base.join("source"),
            &base.join("timeout"),
            &p,
            |round, _| {
                if round == 1 {
                    std::thread::sleep(lifetime);
                }
                Ok(())
            }
        ),
        Err(Error("BACKUP_DEADLINE"))
    );
    assert!(!base.join("timeout").exists());
    let root = Root::open(&base.join("source"), false).unwrap();
    ContentGuard::exclusive(&root).unwrap();
}

fn capture(store: &mut Store<'_>, bytes: &[u8]) -> String {
    capture_phase(store, bytes, true)
}

fn capture_phase(store: &mut Store<'_>, bytes: &[u8], commit: bool) -> String {
    let owner = store.stamp();
    let policy = flow_model::capture_policy::record(store.profile).unwrap();
    store
        .register_source_capture_policy(&owner, &event_id("command").unwrap(), &policy)
        .unwrap();
    let capture = flow_model::source::CapturedSource::capture(
        bytes,
        "python",
        policy["record_id"].as_str().unwrap(),
        store.profile.limits,
        source_capture_budget(store.profile).unwrap(),
    )
    .unwrap();
    let id = capture.record()["record_id"].as_str().unwrap().to_owned();
    let mut prepared = store
        .prepare_source_capture(&owner, &event_id("command").unwrap(), capture)
        .unwrap();
    if commit {
        prepared.install().unwrap();
        prepared.commit().unwrap();
    }
    id
}

#[test]
fn online_restart_uses_final_cut_holds_guard_and_restores_inactive_history() {
    let (base, p) = fixture();
    let source = base.join("source");
    let mut writer = Store::open(&source, &p).unwrap();
    let first = capture(&mut writer, b"first = 1\n");
    let early = Snapshot::open(&source, &p).unwrap();
    let early_cut = early.cut;
    drop(early);
    let mut second = None;
    let mut previous_remaining = 0;
    let mut restarted = false;
    let result = backup_with_step(&source, &base.join("backup"), &p, |round, remaining| {
        assert!(matches!(
            ContentGuard::exclusive(&writer.root),
            Err(Error("GC_BUSY"))
        ));
        if round == 3 {
            second = Some(capture(&mut writer, b"second = 2\n"));
        }
        if round > 3 && remaining >= previous_remaining {
            restarted = true;
        }
        previous_remaining = remaining;
        Ok(())
    })
    .unwrap();
    assert!(
        restarted,
        "selected SQLite engine must restart after interleaved write"
    );
    assert!(result["read_cut"].as_str().unwrap().parse::<i64>().unwrap() > early_cut);
    drop(writer);
    let source_root = Root::open(&source, false).unwrap();
    ContentGuard::exclusive(&source_root).unwrap();
    let restored =
        super::super::restore::restore(&base.join("backup"), &base.join("restored"), &p).unwrap();
    assert_ne!(
        restored["restoration"]["incarnation"],
        restored["historical_incarnation"]
    );
    assert!(matches!(
        Store::open(&base.join("restored"), &p),
        Err(Error("INACTIVE_WORKSPACE"))
    ));
    let view = Snapshot::open(&base.join("restored"), &p).unwrap();
    assert_eq!(view.cut.to_string(), result["read_cut"]);
    for id in [first, second.unwrap()] {
        let operation = view.read_operation().unwrap();
        let record = context_records::read(
            &view.connection,
            &p,
            &stamp(&view.connection).unwrap(),
            view.cut,
            &id,
            context_records::Kind::SourceSnapshot,
        )
        .unwrap();
        source_capture::read_bytes(
            &view._root,
            record.into_owned(&view.connection).unwrap(),
            &p,
            p.limit("source_bytes").unwrap(),
        )
        .unwrap();
        operation.finish(&view.connection, Ok(())).unwrap();
    }
    assert_eq!(
        view.restoration_plan().unwrap()["automatic_continuation"],
        "FORBIDDEN"
    );
    assert!(!base.join("restored/owner.lock").exists());
    assert!(!base.join("restored/metadata.sqlite-wal").exists());
    assert!(!base.join("restored/metadata.sqlite-shm").exists());
}

fn clone_private(from: &Path, to: &Path) {
    fs::DirBuilder::new().mode(0o700).create(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            clone_private(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), target).unwrap();
        }
    }
}

fn file_state(path: &Path) -> std::collections::BTreeMap<String, (u32, String)> {
    use std::os::unix::fs::PermissionsExt;
    let mut state = std::collections::BTreeMap::new();
    for entry in fs::read_dir(path).unwrap() {
        let entry = entry.unwrap();
        let mode = entry.metadata().unwrap().permissions().mode();
        let name = entry.file_name().into_string().unwrap();
        if entry.file_type().unwrap().is_dir() {
            state.insert(name.clone(), (mode, "directory".into()));
            for (child, value) in file_state(&entry.path()) {
                state.insert(format!("{name}/{child}"), value);
            }
        } else {
            state.insert(
                name,
                (
                    mode,
                    identity::blob_digest(&fs::read(entry.path()).unwrap()),
                ),
            );
        }
    }
    state
}

#[test]
fn unused_capture_registration_missing_roots_refuse_source_and_resealed_restore() {
    let (base, p) = fixture();
    let source = base.join("source");
    let mut store = Store::open(&source, &p).unwrap();
    let id = capture(&mut store, b"unused_registered_capture = True\n");
    let pending = capture_phase(&mut store, b"intention_without_terminal = True\n", false);
    drop(store);
    backup(&source, &base.join("good"), &p).unwrap();
    let manifest: Manifest =
        serde_json::from_slice(&fs::read(base.join("good/backup-manifest.json")).unwrap()).unwrap();
    assert!(!manifest.payloads.iter().any(|e| e.subject == pending));
    let payload = manifest.payloads.iter().find(|e| e.subject == id).unwrap();
    assert_eq!(
        fs::read(base.join("good").join(&payload.locator)).unwrap(),
        b"unused_registered_capture = True\n"
    );
    super::super::restore::restore(&base.join("good"), &base.join("positive"), &p).unwrap();
    assert_eq!(
        fs::read(base.join("positive").join(&payload.locator)).unwrap(),
        b"unused_registered_capture = True\n"
    );
    assert!(fs::read_dir(base.join("positive")).unwrap().any(|e| {
        e.unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with("source-")
    }));
    for (case, sql) in [
        ("record", "DELETE FROM records WHERE record_id=?1"),
        (
            "fact",
            "DELETE FROM facts WHERE kind='SOURCE_SNAPSHOT_REGISTERED' AND entity_id=?1",
        ),
        (
            "projection",
            "DELETE FROM read_projection_versions WHERE entity_key=?1",
        ),
        (
            "receipt",
            "DELETE FROM intents WHERE operation='register_source_snapshot'",
        ),
    ] {
        for sealed in [false, true] {
            let damaged = base.join(format!("{case}-{sealed}"));
            clone_private(
                &if sealed {
                    base.join("good")
                } else {
                    source.clone()
                },
                &damaged,
            );
            let db = damaged.join(if sealed {
                "historical.sqlite"
            } else {
                "metadata.sqlite"
            });
            let c = Connection::open(&db).unwrap();
            c.pragma_update(None, "foreign_keys", false).unwrap();
            if case == "receipt" {
                c.execute(sql, []).unwrap();
            } else {
                c.execute(sql, [&id]).unwrap();
            }
            c.close().unwrap();
            if sealed {
                let mut manifest: Manifest = serde_json::from_slice(
                    &fs::read(damaged.join("backup-manifest.json")).unwrap(),
                )
                .unwrap();
                let raw = fs::read(&db).unwrap();
                let entry = manifest
                    .payloads
                    .iter_mut()
                    .find(|e| e.role == "native_metadata")
                    .unwrap();
                entry.digest = identity::blob_digest(&raw);
                entry.byte_count = raw.len() as u64;
                let bytes = canonical(&serde_json::to_value(manifest).unwrap(), &p).unwrap();
                fs::write(damaged.join("backup-manifest.json"), &bytes).unwrap();
                let mut format = BACKUP_MAGIC.to_vec();
                format.extend(canonical(&object!({"format":"rustflow-native-backup/2","manifest_digest":identity::blob_digest(&bytes)}), &p).unwrap());
                fs::write(damaged.join("format.json"), format).unwrap();
            }
            let before = file_state(&damaged);
            let output = base.join(format!("refused-{case}-{sealed}"));
            let result = if sealed {
                super::super::restore::restore(&damaged, &output, &p)
            } else {
                backup(&damaged, &output, &p)
            };
            let error = result.unwrap_err();
            println!(
                "capture_root_control case={case} sealed={sealed} error={error:?} fixture={}",
                damaged.display()
            );
            if case == "record" {
                assert_eq!(error, Error("SOURCE_SNAPSHOT_NOT_FOUND"));
            }
            assert!(
                matches!(
                    error.0,
                    "CORRUPT_STORE" | "SOURCE_SNAPSHOT_NOT_FOUND" | "STORAGE_IO"
                ),
                "{case}/{sealed}: {error:?}"
            );
            assert!(!output.exists());
            // Native source opens may manage WAL/SHM bookkeeping; immutable
            // sealed negatives must not change even those files.
            if sealed {
                assert_eq!(before, file_state(&damaged));
            }
        }
    }
}

#[test]
fn inactive_layout_survives_missing_renamed_and_substituted_envelopes() {
    let (base, p) = fixture();
    backup(&base.join("source"), &base.join("backup"), &p).unwrap();
    let first =
        super::super::restore::restore(&base.join("backup"), &base.join("first"), &p).unwrap();
    let second =
        super::super::restore::restore(&base.join("backup"), &base.join("second"), &p).unwrap();
    assert_ne!(
        first["restoration"]["incarnation"],
        second["restoration"]["incarnation"]
    );
    let view = Snapshot::open(&base.join("first"), &p).unwrap();
    assert_eq!(
        view.replay_source_command(&Value::Null),
        Err(Error("INACTIVE_WORKSPACE"))
    );
    drop(view);
    for case in ["missing", "renamed", "substituted"] {
        let path = base.join(case);
        clone_private(&base.join("first"), &path);
        fs::rename(path.join("format.json"), base.join(format!("saved-{case}"))).unwrap();
        if case == "renamed" {
            fs::copy(
                base.join(format!("saved-{case}")),
                path.join("wrapper-renamed.json"),
            )
            .unwrap();
        }
        if case == "substituted" {
            fs::copy(
                path.join("historical-format.json"),
                path.join("format.json"),
            )
            .unwrap();
        }
        let before = file_state(&path);
        assert!(matches!(
            Store::open(&path, &p),
            Err(Error("INACTIVE_WORKSPACE"))
        ));
        assert!(matches!(
            Store::recover_workflow_execution(&path, &p, &Value::Null),
            Err(Error("INACTIVE_WORKSPACE"))
        ));
        assert!(matches!(
            Store::recover_source_workflow_execution(&path, &p, &Value::Null),
            Err(Error("INACTIVE_WORKSPACE"))
        ));
        assert_eq!(
            Store::reconcile_external_effect_at(
                &path,
                &p,
                &event_id("command").unwrap(),
                "historical-key",
                flow_model::effects::EffectCertainty::Unknown,
                &object!({})
            ),
            Err(Error("INACTIVE_WORKSPACE"))
        );
        assert!(matches!(
            Snapshot::open(&path, &p),
            Err(Error("INACTIVE_WORKSPACE"))
        ));
        assert_eq!(
            initialize(&path, &event_id("command").unwrap(), &p),
            Err(Error("INACTIVE_WORKSPACE"))
        );
        assert!(Store::open(&path.join("historical.sqlite"), &p).is_err());
        assert!(Snapshot::open(&path.join("historical.sqlite"), &p).is_err());
        assert!(
            initialize(
                &path.join("historical.sqlite"),
                &event_id("command").unwrap(),
                &p
            )
            .is_err()
        );
        assert_eq!(before, file_state(&path));
    }
}

#[test]
fn online_growth_restart_consumes_remaining_copy_budget_before_seal() {
    let (base, p) = fixture();
    let source = base.join("source");
    let mut writer = Store::open(&source, &p).unwrap();
    let started = Instant::now();
    let mut budget = Budget::new(&p, started).unwrap();
    // Exact-short control: consume the existing allowance, never change profile
    // limits or renew it when SQLite restarts after native object installation.
    budget
        .charge(p.limit("staging_bytes").unwrap() as u64 - 4 * 4096)
        .unwrap();
    let mut before_restart = 0;
    let mut restarted = false;
    let mut added = None;
    let result = backup_with_copy_budget(
        &source,
        &base.join("exhausted"),
        &p,
        started,
        budget,
        |round, remaining| {
            if round == 3 {
                before_restart = remaining;
                added = Some(capture(&mut writer, b"new_source_during_copy = True\n"));
            }
            if round == 4 {
                restarted = remaining >= before_restart;
            }
            Ok(())
        },
    );
    assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
    assert!(restarted);
    assert!(added.is_some());
    assert!(!base.join("exhausted").exists());
    drop(writer);
    ContentGuard::exclusive(&Root::open(&source, false).unwrap()).unwrap();
    backup(&source, &base.join("full-allowance-neighbor"), &p).unwrap();
}

#[test]
fn missing_payload_and_deadline_leave_no_public_seal_or_source_owner_change() {
    let (base, p) = fixture();
    let source = base.join("source");
    let mut writer = Store::open(&source, &p).unwrap();
    let id = capture(&mut writer, b"missing = 1\n");
    let before = writer.stamp();
    let operation = read_operation::Operation::begin_at_root(
        &writer.connection,
        &p,
        &writer.root,
        Instant::now(),
    )
    .unwrap();
    let record = context_records::read(
        &writer.connection,
        &p,
        &before,
        publication::cut(&writer.connection).unwrap(),
        &id,
        context_records::Kind::SourceSnapshot,
    )
    .unwrap();
    let digest = record["payload"]["source_blob"].as_str().unwrap();
    let file = source.join(format!("source-{}.utf8", &digest[7..]));
    operation.finish(&writer.connection, Ok(())).unwrap();
    // Private fresh negative fixture only; preserve the bytes at a renamed name.
    fs::rename(&file, base.join("saved-source")).unwrap();
    assert!(backup(&source, &base.join("missing"), &p).is_err());
    assert!(!base.join("missing").exists());
    fs::rename(base.join("saved-source"), file).unwrap();
    assert_eq!(
        backup_with_step(&source, &base.join("timeout"), &p, |_, _| Err(Error(
            "BACKUP_DEADLINE"
        ))),
        Err(Error("BACKUP_DEADLINE"))
    );
    assert!(!base.join("timeout").exists());
    assert_eq!(stamp(&writer.connection).unwrap(), before);
}
