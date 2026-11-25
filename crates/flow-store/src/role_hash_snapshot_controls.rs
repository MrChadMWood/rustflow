//! Native source witnesses only; SQL selectors below are candidate DATA.
use super::*;
use crate::test_scratch::Scratch;
use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf, time::Instant};

struct Fixture {
    root: Root,
    c: Connection,
    profile: OperationalProfile,
    workflows: Vec<String>,
    foreign: Value,
    _scratch: Scratch,
}

impl Fixture {
    fn open(label: &str) -> Self {
        let input = PathBuf::from(std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap());
        let scratch = Scratch::new("role-hash-snapshot");
        let path = scratch.path().join("workspace");
        fs::create_dir(&path).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
        for entry in fs::read_dir(input).unwrap() {
            let entry = entry.unwrap();
            assert!(entry.file_type().unwrap().is_file());
            fs::copy(entry.path(), path.join(entry.file_name())).unwrap();
        }
        eprintln!("ROLE_HASH_FIXTURE label={label} path={}", path.display());
        let profile = flow_model::profile::parse(
            &fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
            true,
        )
        .unwrap();
        let root = Root::open(&path.canonicalize().unwrap(), false).unwrap();
        let c = sqlite::connect(&root.sqlite_path().unwrap(), &profile, true, false).unwrap();
        sqlite::validate_schema(&c).unwrap();
        check_header(&c, &header(&root, &profile).unwrap().unwrap(), &profile).unwrap();
        let workflows = c
            .prepare("SELECT command_id FROM workflows ORDER BY intended_sequence")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<Vec<String>, _>>()
            .unwrap();
        assert_eq!(workflows.len(), 2);
        let bytes: Vec<u8> = c
            .query_row(
                "SELECT receipt_body FROM intents WHERE intent_id=?1",
                [&workflows[1]],
                |r| r.get(0),
            )
            .unwrap();
        let foreign = json::parse(&bytes, profile.limits).unwrap();
        Self {
            root,
            c,
            profile,
            workflows,
            foreign,
            _scratch: scratch,
        }
    }
}

struct Ordinary;
impl Ordinary {
    fn set(force: bool) -> Self {
        ROLE_HASH_FORCE_ORDINARY.with(|f| f.set(force));
        Self
    }
}
impl Drop for Ordinary {
    fn drop(&mut self) {
        ROLE_HASH_FORCE_ORDINARY.with(|f| f.set(false));
    }
}

fn verify(
    c: &Connection,
    p: &OperationalProfile,
    source: &WorkflowInitialView,
    candidate: &Value,
    offered: Option<&WorkflowInitialView>,
) -> Result<(), Error> {
    verify_initial_parts_with_identity(
        c,
        p,
        InitialRoleInputs {
            command: &candidate["command"],
            construction: &source.construction_proof()?,
            commands: &candidate["task_commands"],
            sequence: &candidate["committed_sequence"],
            roles: candidate
                .get("declared_expansions")
                .map(json::FieldRead::Value),
        },
        offered,
        None,
    )
    .map(|_| ())
}

fn run(
    c: &Connection,
    p: &OperationalProfile,
    source: &WorkflowInitialView,
    candidate: &Value,
    force: bool,
    offered: bool,
) -> (Result<(), Error>, usize, (usize, usize, usize)) {
    let _ordinary = Ordinary::set(force);
    ROLE_HASH_PROBE.with(std::cell::Cell::take);
    let before = read_operation::remaining_work(c);
    let result = verify(c, p, source, candidate, offered.then_some(source));
    let cost = before - read_operation::remaining_work(c);
    (result, cost, ROLE_HASH_PROBE.with(std::cell::Cell::take))
}

#[test]
#[ignore = "fresh native2 fixture and unchanged profile"]
fn role_hash_snapshot_native_old_new_and_fallback_lanes() {
    for mode in ["autocommit", "read", "cursor", "write", "write-source"] {
        let f = Fixture::open(mode);
        let c = &f.c;
        let operation =
            read_operation::Operation::begin_at_root(c, &f.profile, &f.root, Instant::now())
                .unwrap();
        let p = operation.created_profile().unwrap();
        if mode == "write-source" {
            c.execute_batch("BEGIN IMMEDIATE").unwrap();
        }
        let source = workflows::initial(c, p, &f.workflows[0]).unwrap().unwrap();
        let changes = c.total_changes();
        let cut = publication::cut(c).unwrap();
        if mode == "read" {
            c.execute_batch("BEGIN DEFERRED; SELECT count(*) FROM facts;")
                .unwrap();
        }
        if mode == "write" {
            c.execute_batch("BEGIN IMMEDIATE").unwrap();
        }
        let mut statement = c
            .prepare("SELECT sequence FROM facts ORDER BY sequence")
            .unwrap();
        let mut rows = if mode == "cursor" {
            Some(statement.query([]).unwrap())
        } else {
            None
        };
        if let Some(rows) = rows.as_mut() {
            assert!(rows.next().unwrap().is_some());
        }
        let state = c.transaction_state::<&str>(Some("main")).unwrap();
        let old = run(c, p, &source, &f.foreign, true, true);
        let new = run(c, p, &source, &f.foreign, false, true);
        assert_eq!(old.0, Ok(()));
        assert_eq!(new.0, old.0);
        assert!(old.2.0 > 0 && old.2.1 > 0 && old.2.2 == 0);
        if matches!(mode, "read" | "cursor" | "write" | "write-source") {
            assert_eq!(
                state,
                if mode.starts_with("write") {
                    rusqlite::TransactionState::Write
                } else {
                    rusqlite::TransactionState::Read
                }
            );
            assert_eq!(new.2, (old.2.0, 0, old.2.1));
            assert_eq!(old.1 - new.1, old.2.1);
        } else {
            assert_eq!(state, rusqlite::TransactionState::None);
            assert_eq!(new.2, old.2);
            assert_eq!(new.1, old.1);
        }
        let missing_old = run(c, p, &source, &f.foreign, true, false);
        let missing_new = run(c, p, &source, &f.foreign, false, false);
        assert_eq!(missing_old, missing_new);
        assert_eq!(missing_new.2.2, 0);
        eprintln!(
            "ROLE_HASH_LANES mode={mode} state={state:?} old={old:?} new={new:?} missing={missing_new:?}"
        );
        drop(rows);
        if matches!(mode, "read" | "write" | "write-source") {
            c.execute_batch("ROLLBACK").unwrap();
        }
        assert_eq!(c.total_changes(), changes);
        assert_eq!(publication::cut(c).unwrap(), cut);
        operation.finish(c, Ok(())).unwrap();
    }
}

fn foreign_key(f: &Fixture) -> String {
    slot(
        f.foreign["declared_expansions"]["templates"]["work"]["template_command_id"]
            .as_str()
            .unwrap(),
    )
}

#[test]
#[ignore = "fresh native2 fixture and unchanged profile"]
fn role_hash_snapshot_foreign_expected_and_global_source_errors() {
    for transaction in ["BEGIN; SELECT count(*) FROM facts;", "BEGIN IMMEDIATE"] {
        for mode in [
            "foreign-body",
            "foreign-missing",
            "foreign-orphan",
            "bad-digest",
            "bad-canonical",
        ] {
            let f = Fixture::open(mode);
            let c = &f.c;
            let key = foreign_key(&f);
            let bytes: Vec<u8> = c
                .query_row(
                    "SELECT body FROM read_projection_versions WHERE entity_key=?1",
                    [&key],
                    |r| r.get(0),
                )
                .unwrap();
            match mode {
                "foreign-missing" => {
                    c.execute(
                        "DELETE FROM read_projection_versions WHERE entity_key=?1",
                        [&key],
                    )
                    .unwrap();
                }
                "bad-digest" => {
                    c.execute(
                        "UPDATE read_projection_versions SET body_digest=?2 WHERE entity_key=?1",
                        params![key, format!("sha256:{}", "0".repeat(64))],
                    )
                    .unwrap();
                }
                _ => {
                    let mut body = json::parse(&bytes, f.profile.limits).unwrap();
                    body["task_path"] = "wrong".into();
                    let mut changed = canonical(&body, &f.profile).unwrap();
                    if mode == "bad-canonical" {
                        changed.push(b' ');
                    }
                    let digest = identity::blob_digest(&changed);
                    if mode == "foreign-orphan" {
                        c.execute("INSERT INTO read_projection_versions SELECT projection_name,projection_version,entity_key||':orphan',valid_from,valid_to,tombstone,?2,?3 FROM read_projection_versions WHERE entity_key=?1", params![key, changed, digest]).unwrap();
                    } else {
                        c.execute("UPDATE read_projection_versions SET body=?2,body_digest=?3 WHERE entity_key=?1", params![key, changed, digest]).unwrap();
                    }
                }
            }
            let changes = c.total_changes();
            let operation =
                read_operation::Operation::begin_at_root(c, &f.profile, &f.root, Instant::now())
                    .unwrap();
            let p = operation.created_profile().unwrap();
            ROLE_HASH_PROBE.with(std::cell::Cell::take);
            let source = workflows::initial(c, p, &f.workflows[0]);
            let source_probe = ROLE_HASH_PROBE.with(std::cell::Cell::take);
            if matches!(mode, "bad-digest" | "bad-canonical") {
                assert_eq!(source.err(), Some(Error("CORRUPT_STORE")));
                assert_eq!(source_probe.2, 0);
                assert_eq!(
                    operation.finish(c, Err::<(), _>(Error("CORRUPT_STORE"))),
                    Err(Error("CORRUPT_STORE"))
                );
            } else {
                let source = source.unwrap().unwrap();
                c.execute_batch(transaction).unwrap();
                let old = run(c, p, &source, &f.foreign, true, true);
                let new = run(c, p, &source, &f.foreign, false, true);
                assert_eq!(old.0, Err(Error("CORRUPT_STORE")));
                assert_eq!(new.0, old.0);
                assert!(
                    new.2.2 > 0 && new.2.1 == 0,
                    "must reach genuine SHA hit: {mode}"
                );
                assert_eq!(old.1 - new.1, new.2.2);
                eprintln!("ROLE_HASH_FOREIGN_GATE mode={mode} old={old:?} new={new:?}");
                c.execute_batch("ROLLBACK").unwrap();
                operation.finish(c, new.0).unwrap_err();
            }
            assert_eq!(c.total_changes(), changes);
        }
    }
}

#[test]
#[ignore = "fresh native2 fixture and unchanged profile"]
fn role_hash_snapshot_local_stale_and_wal_gap_or_held() {
    for mode in ["local-body", "local-digest", "wal-gap", "wal-held"] {
        let f = Fixture::open(mode);
        let c = &f.c;
        let key = foreign_key(&f);
        let operation =
            read_operation::Operation::begin_at_root(c, &f.profile, &f.root, Instant::now())
                .unwrap();
        let p = operation.created_profile().unwrap();
        let source = workflows::initial(c, p, &f.workflows[0]).unwrap().unwrap();
        if mode == "wal-held" {
            c.execute_batch("BEGIN; SELECT count(*) FROM facts;")
                .unwrap();
        }
        let other;
        let writer = if mode.starts_with("wal") {
            other =
                sqlite::connect(&f.root.sqlite_path().unwrap(), &f.profile, true, false).unwrap();
            &other
        } else {
            c
        };
        if mode == "local-body" {
            writer
                .execute(
                    "UPDATE read_projection_versions SET body=X'7b7d' WHERE entity_key=?1",
                    [&key],
                )
                .unwrap();
        } else {
            writer
                .execute(
                    "UPDATE read_projection_versions SET body_digest=?2 WHERE entity_key=?1",
                    params![key, format!("sha256:{}", "0".repeat(64))],
                )
                .unwrap();
        }
        if mode != "wal-held" {
            c.execute_batch("BEGIN; SELECT count(*) FROM facts;")
                .unwrap();
        }
        let old = run(c, p, &source, &f.foreign, true, true);
        let new = run(c, p, &source, &f.foreign, false, true);
        assert_eq!(old.0, new.0);
        if mode == "wal-held" && new.0.is_ok() {
            assert!(new.2.2 > 0 && new.2.1 == 0);
        } else {
            assert_eq!(new.0, Err(Error("CORRUPT_STORE")));
            assert_eq!(new.2.2, 0);
            assert_eq!(old, new);
        }
        eprintln!("ROLE_HASH_FRESHNESS mode={mode} old={old:?} new={new:?}");
        c.execute_batch("ROLLBACK").unwrap();
        operation.finish(c, new.0).ok();
        let digest: String = c
            .query_row(
                "SELECT body_digest FROM read_projection_versions WHERE entity_key=?1",
                [&key],
                |r| r.get(0),
            )
            .unwrap();
        if mode != "local-body" {
            assert_eq!(digest, format!("sha256:{}", "0".repeat(64)));
        }
    }
}

#[test]
#[ignore = "fresh native2 fixture and unchanged profile"]
fn role_hash_snapshot_write_freshness_mutations_rollback_and_competing_writer() {
    for mode in [
        "body",
        "digest",
        "missing",
        "orphan",
        "savepoint",
        "wal-gap",
        "wal-upgrade",
        "wal-blocked",
    ] {
        let f = Fixture::open(mode);
        let c = &f.c;
        let key = foreign_key(&f);
        let other =
            sqlite::connect(&f.root.sqlite_path().unwrap(), &f.profile, true, false).unwrap();
        other.busy_timeout(std::time::Duration::ZERO).unwrap();
        let operation =
            read_operation::Operation::begin_at_root(c, &f.profile, &f.root, Instant::now())
                .unwrap();
        let p = operation.created_profile().unwrap();
        let source = workflows::initial(c, p, &f.workflows[0]).unwrap().unwrap();
        let before_changes = c.total_changes();
        let cut = publication::cut(c).unwrap();
        if mode == "wal-upgrade" {
            c.execute_batch("BEGIN; SELECT count(*) FROM facts;")
                .unwrap();
        } else if mode != "wal-gap" {
            c.execute_batch("BEGIN IMMEDIATE").unwrap();
        }
        if mode == "savepoint" {
            c.execute_batch("SAVEPOINT changed").unwrap();
        }
        let writer = if mode.starts_with("wal") { &other } else { c };
        let changed = match mode {
            "body" => writer.execute("UPDATE read_projection_versions SET body=X'7b7d' WHERE entity_key=?1", [&key]),
            "missing" => writer.execute("DELETE FROM read_projection_versions WHERE entity_key=?1", [&key]),
            "orphan" => writer.execute("INSERT INTO read_projection_versions SELECT projection_name,projection_version,entity_key||':orphan',valid_from,valid_to,tombstone,body,body_digest FROM read_projection_versions WHERE entity_key=?1", [&key]),
            _ => writer.execute("UPDATE read_projection_versions SET body_digest=?2 WHERE entity_key=?1", params![key, format!("sha256:{}", "0".repeat(64))]),
        };
        if mode == "wal-blocked" {
            let error = changed.unwrap_err();
            assert_eq!(
                error.sqlite_error_code(),
                Some(rusqlite::ErrorCode::DatabaseBusy)
            );
        } else {
            assert_eq!(changed.unwrap(), 1);
        }
        if mode == "savepoint" {
            c.execute_batch("ROLLBACK TO changed; RELEASE changed")
                .unwrap();
            assert!(c.total_changes() > before_changes);
        }
        if mode == "wal-upgrade" {
            // An old held READ cannot silently become a new WRITE snapshot.
            let error = c
                .execute(
                    "UPDATE read_projection_versions SET tombstone=tombstone WHERE entity_key=?1",
                    [&key],
                )
                .unwrap_err();
            assert_eq!(
                error.sqlite_error_code(),
                Some(rusqlite::ErrorCode::DatabaseBusy)
            );
            c.execute_batch("ROLLBACK; BEGIN IMMEDIATE").unwrap();
        } else if mode == "wal-gap" {
            c.execute_batch("BEGIN IMMEDIATE").unwrap();
        }
        assert_eq!(
            c.transaction_state::<&str>(Some("main")).unwrap(),
            rusqlite::TransactionState::Write
        );
        let old = run(c, p, &source, &f.foreign, true, true);
        let new = run(c, p, &source, &f.foreign, false, true);
        assert_eq!(old.0, new.0);
        if mode == "wal-blocked" {
            assert_eq!(new.0, Ok(()));
            assert!(new.2.2 > 0 && new.2.1 == 0);
            assert_eq!(old.1 - new.1, new.2.2);
        } else {
            assert_eq!(new.2.2, 0, "stale source must not export hashes: {mode}");
            assert_eq!(old, new);
            assert_eq!(
                new.0,
                if mode == "savepoint" {
                    Ok(())
                } else {
                    Err(Error("CORRUPT_STORE"))
                }
            );
        }
        eprintln!("ROLE_HASH_WRITE_FRESHNESS mode={mode} old={old:?} new={new:?}");
        c.execute_batch("ROLLBACK").unwrap();
        assert_eq!(publication::cut(c).unwrap(), cut);
        operation.finish(c, new.0).ok();
    }
}

#[test]
#[ignore = "fresh native2 fixture and unchanged profile; exhaustive finite allowance sweep"]
fn role_hash_snapshot_every_native_corrupt_frontier_and_latch() {
    for transaction in ["BEGIN; SELECT count(*) FROM facts;", "BEGIN IMMEDIATE"] {
        let f = Fixture::open("every-allowance");
        let c = &f.c;
        // Source accepts this canonical foreign row as opaque DATA, but the foreign
        // workflow's native expected body must reject it after a real SHA skip.
        let key = foreign_key(&f);
        let bytes: Vec<u8> = c
            .query_row(
                "SELECT body FROM read_projection_versions WHERE entity_key=?1",
                [&key],
                |r| r.get(0),
            )
            .unwrap();
        let mut body = json::parse(&bytes, f.profile.limits).unwrap();
        body["task_path"] = "wrong".into();
        let bytes = canonical(&body, &f.profile).unwrap();
        c.execute(
            "UPDATE read_projection_versions SET body=?2,body_digest=?3 WHERE entity_key=?1",
            params![key, bytes, identity::blob_digest(&bytes)],
        )
        .unwrap();
        let changes = c.total_changes();
        let cut = publication::cut(c).unwrap();
        let evaluate = |force: bool, allowance: Option<usize>| {
            // A genuinely completed source in EACH finite operation. No forged raw
            // initial, renewed allowance, invented work or cross-operation witness.
            c.execute_batch(transaction).unwrap();
            let operation =
                read_operation::Operation::begin_at_root(c, &f.profile, &f.root, Instant::now())
                    .unwrap();
            let p = operation.created_profile().unwrap();
            let source = workflows::initial(c, p, &f.workflows[0]).unwrap().unwrap();
            if let Some(allowance) = allowance {
                let remaining = read_operation::remaining_work(c);
                read_operation::step(c, remaining - allowance).unwrap();
            }
            let mut result = run(c, p, &source, &f.foreign, force, true);
            // Native SQL helpers can translate an interrupted inner read before the
            // operation restores its authoritative failure latch. Compare the FINAL
            // outcome, just as the production caller does, not that inner mapping.
            let latch = read_operation::step(c, 0);
            result.0 = operation.finish(c, result.0);
            if latch == Err(Error("RESOURCE_LIMIT")) {
                assert_eq!(result.0, Err(Error("RESOURCE_LIMIT")));
            }
            c.execute_batch("ROLLBACK").unwrap();
            assert_eq!(c.total_changes(), changes);
            result
        };
        let old = evaluate(true, None);
        let new = evaluate(false, None);
        assert_eq!(old.0, Err(Error("CORRUPT_STORE")));
        assert_eq!(new.0, old.0);
        assert!(new.2.2 > 0 && new.2.1 == 0);
        assert_eq!(old.1 - new.1, new.2.2);
        let mut old_first = None;
        let mut new_first = None;
        for allowance in 0..=old.1 + 1 {
            let a = evaluate(true, Some(allowance));
            let b = evaluate(false, Some(allowance));
            assert!(matches!(
                a.0,
                Err(Error("RESOURCE_LIMIT" | "CORRUPT_STORE"))
            ));
            assert!(matches!(
                b.0,
                Err(Error("RESOURCE_LIMIT" | "CORRUPT_STORE"))
            ));
            if a.0 == Err(Error("CORRUPT_STORE")) {
                old_first.get_or_insert(allowance);
                assert_eq!(
                    b.0, a.0,
                    "new RESOURCE must not overtake old CERR at {allowance}"
                );
            }
            if b.0 == Err(Error("CORRUPT_STORE")) {
                new_first.get_or_insert(allowance);
            }
        }
        assert_eq!(old_first, Some(old.1));
        assert_eq!(new_first, Some(new.1));
        assert_eq!(publication::cut(c).unwrap(), cut);
        eprintln!(
            "ROLE_HASH_EVERY_ALLOWANCE transaction={transaction} old={old:?} new={new:?} old_first={old_first:?} new_first={new_first:?} inclusive_max={} latch=true rollback=true",
            old.1 + 1
        );
    }
}

#[test]
#[ignore = "fresh native2 fixture and unchanged profile"]
fn role_hash_snapshot_exact_source_guards_and_independent_foreign_initial() {
    for transaction in ["BEGIN; SELECT count(*) FROM facts;", "BEGIN IMMEDIATE"] {
        let f = Fixture::open("source-guards");
        let c = &f.c;
        let operation =
            read_operation::Operation::begin_at_root(c, &f.profile, &f.root, Instant::now())
                .unwrap();
        let p = operation.created_profile().unwrap();
        let source = workflows::initial(c, p, &f.workflows[0]).unwrap().unwrap();
        c.execute_batch(transaction).unwrap();
        let definition = &source["construction"]["definition"];
        let selected: Vec<_> = source["task_commands"]
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert!(
            prepared_static_plan(c, p, definition, Some(&source), &selected)
                .unwrap()
                .is_some()
        );
        let same_definition = definition.clone();
        let equal_profile = p.clone();
        for (label, offered_p, offered_d, offered_s, offered_selected) in [
            ("missing", p, definition, None, selected.as_slice()),
            (
                "owner",
                p,
                &same_definition,
                Some(&source),
                selected.as_slice(),
            ),
            (
                "profile-owner",
                &equal_profile,
                definition,
                Some(&source),
                selected.as_slice(),
            ),
            (
                "selection",
                p,
                definition,
                Some(&source),
                &selected[..selected.len() - 1],
            ),
        ] {
            assert!(
                prepared_static_plan(c, offered_p, offered_d, offered_s, offered_selected)
                    .unwrap()
                    .is_none(),
                "{label}"
            );
            eprintln!("ROLE_HASH_SOURCE_MISS label={label}");
        }
        ROLE_HASH_PROBE.with(std::cell::Cell::take);
        let foreign =
            workflows::initial_with_native_construction(c, p, &f.workflows[1], Some(&source))
                .unwrap()
                .unwrap();
        let probe = ROLE_HASH_PROBE.with(std::cell::Cell::take);
        assert!(probe.2 > 0 && probe.1 == 0);
        assert_eq!(foreign["command"], f.foreign["command"]);
        assert!(foreign.current_generation_initial(c, p).unwrap());
        assert_ne!(
            foreign["command"]["command_id"],
            source["command"]["command_id"]
        );
        eprintln!("ROLE_HASH_COMPLETE_FOREIGN_INITIAL transaction={transaction} probe={probe:?}");
        c.execute_batch("ROLLBACK").unwrap();
        operation.finish(c, Ok(())).unwrap();
    }
}
