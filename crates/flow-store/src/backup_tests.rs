use super::*;
use std::{fs, os::unix::fs::DirBuilderExt, path::PathBuf};

fn fixture() -> (PathBuf, OperationalProfile) {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux-dx008.json"),
        true,
    )
    .unwrap();
    let base = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../ownlogs/management-20261111/backup-restore01")
        .canonicalize()
        .unwrap()
        .join(event_id("command").unwrap());
    fs::DirBuilder::new().mode(0o700).create(&base).unwrap();
    initialize(&base.join("source"), &event_id("command").unwrap(), &p).unwrap();
    (base, p)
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
    let c = sqlite::inactive(&destination.join("metadata.sqlite"), &p).unwrap();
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
    prepared.install().unwrap();
    prepared.commit().unwrap();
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
