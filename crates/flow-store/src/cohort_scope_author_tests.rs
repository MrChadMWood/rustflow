//! AUTHOR scope controls and explicitly ignored, genuine native2 fixture controls.
//! V1 scope carriers cannot authenticate a native2 seal or candidate. Native2
//! controls borrow only fully validated native owners, never positive SQL history.
use super::*;

#[test]
#[ignore = "fresh private pair148 cut107 INDEPENDENT_NATIVE2_FIXTURE and unchanged INDEPENDENT_NATIVE2_PROFILE"]
fn historical_completion_bootstrap_requires_native_checked_historical_scope() {
    use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf, sync::Arc, time::Instant};

    let input = PathBuf::from(std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap());
    let profile = flow_model::profile::parse(
        &fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    assert_eq!(profile.limits.nodes, 200_000);
    let parent = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../ownlogs/historical-completion-bootstrap-controls");
    fs::create_dir_all(&parent).unwrap();
    let parent = parent.canonicalize().unwrap();
    for mode in [
        "qualification-matrix",
        "native-guard-denials",
        "raw-membership-only",
        "stale-origin",
        "deleted-completion-fact",
        "mismatched-completion-fact",
        "deleted-completion-projection",
        "mismatched-completion-projection",
    ] {
        // Preserve every copy, including failures. Copy all native bytes before
        // opening SQLite; the input must be a private, quiescent fixture copy.
        let path = parent.join(format!("{mode}-{}", event_id("command").unwrap()));
        fs::create_dir(&path).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
        for entry in fs::read_dir(&input).unwrap() {
            let entry = entry.unwrap();
            assert!(entry.file_type().unwrap().is_file());
            fs::copy(entry.path(), path.join(entry.file_name())).unwrap();
        }
        eprintln!(
            "HISTORICAL_COMPLETION_CONTROL mode={mode} fixture={}",
            path.display()
        );
        let root = Root::open(&path, false).unwrap();
        let _owner = Owner::acquire(&root, false).unwrap();
        let _content = ContentGuard::shared(&root, false).unwrap();
        let descriptor = header(&root, &profile).unwrap().unwrap();
        let c = sqlite::connect(&root.sqlite_path().unwrap(), &profile, true, false).unwrap();
        sqlite::validate_schema(&c).unwrap();
        check_header(&c, &descriptor, &profile).unwrap();
        let workflows: Vec<String> = c
            .prepare("SELECT command_id FROM workflows ORDER BY intended_sequence")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(workflows.len(), 2);
        let workflow = &workflows[0];
        // Selectors identify the retained witness, not native authority. The
        // complete native prefix below authenticates all borrowed owners.
        let (command, sequence): (String, i64) = c.query_row(
            "SELECT t.command_id,t.committed_sequence FROM task_completions t JOIN workflow_tasks w USING(command_id) JOIN runtime_admissions a USING(command_id) WHERE w.workflow_id=?1 AND json_extract(CAST(a.body AS TEXT),'$.command.arguments.task_path') LIKE 'work.__map_%' ORDER BY t.committed_sequence LIMIT 1",
            [workflow], |row| Ok((row.get(0)?, row.get(1)?)),
        ).unwrap();
        assert_eq!(sequence, 43);
        let cut = publication::cut(&c).unwrap();
        assert_eq!(cut, 107);

        if mode.contains("completion-fact") || mode.contains("completion-projection") {
            // Exercise the actual history reader's immutable fact/projection
            // gate cold, before it can enter producer-prefix reconstruction.
            // No waiter or invented context is needed to check this early gate.
            // Deliberate deletion must survive the fixture's foreign key first;
            // restore enforcement before invoking any native reader.
            if mode == "deleted-completion-fact" {
                c.pragma_update(None, "foreign_keys", false).unwrap();
            }
            let changed = match mode {
                "deleted-completion-fact" => c.execute(
                    "DELETE FROM facts WHERE sequence=?1 AND kind='TASK_COMPLETED' AND entity_id=?2",
                    params![sequence, command],
                ),
                "mismatched-completion-fact" => c.execute(
                    "UPDATE facts SET entity_id=?2 WHERE sequence=?1 AND kind='TASK_COMPLETED'",
                    params![sequence, workflows[1]],
                ),
                "deleted-completion-projection" => c.execute(
                    "DELETE FROM task_completions WHERE command_id=?1",
                    [&command],
                ),
                "mismatched-completion-projection" => c.execute(
                    "UPDATE task_completions SET committed_sequence=(SELECT min(sequence) FROM facts WHERE kind='WORKFLOW_INTENDED') WHERE command_id=?1",
                    [&command],
                ),
                _ => unreachable!(),
            }
            .unwrap();
            if mode == "deleted-completion-fact" {
                c.pragma_update(None, "foreign_keys", true).unwrap();
            }
            assert_eq!(changed, 1);
            let changes = c.total_changes();
            use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
            let prefix_reads = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let observed = Arc::clone(&prefix_reads);
            c.authorizer(Some(move |context: AuthContext<'_>| {
                if matches!(
                    context.action,
                    AuthAction::Read {
                        table_name: "workflows" | "read_projection_versions",
                        ..
                    }
                ) {
                    observed.store(true, std::sync::atomic::Ordering::SeqCst);
                }
                Authorization::Allow
            }))
            .unwrap();
            let operation =
                read_operation::Operation::begin_at_root(&c, &profile, &root, Instant::now())
                    .unwrap();
            let p = operation.created_profile().unwrap();
            let result =
                task_completions::read_for_history(&c, p, &command, workflow, cut, sequence);
            assert_eq!(
                operation.finish(&c, result).err(),
                Some(Error("CORRUPT_STORE")),
                "{mode}"
            );
            c.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)
                .unwrap();
            assert!(
                !prefix_reads.load(std::sync::atomic::Ordering::SeqCst),
                "{mode} must fail before producer-prefix reconstruction"
            );
            assert_eq!(c.total_changes(), changes);
            assert_eq!(publication::cut(&c).unwrap(), cut);
            continue;
        }

        let changes = c.total_changes();
        // One finite operation covers complete native validation, subset
        // construction and the named control. Never renew its allowance.
        let operation =
            read_operation::Operation::begin_at_root(&c, &profile, &root, Instant::now()).unwrap();
        let p = operation.created_profile().unwrap();
        let (initial, guard) = load_workflow_context(&c, p, &root, workflow).unwrap();
        assert!(guard.is_some());
        let current = context(&c, p, workflow).unwrap().unwrap();
        assert!(!current.is_historical());
        assert_eq!(current.bindings.len(), 2);
        let historical_cut = current.bindings[1].birth - 1;
        assert!(sequence <= historical_cut && historical_cut < cut);
        let bindings = current.bindings.prefix(1).unwrap();
        assert!(bindings[0].sequence <= historical_cut);
        let children: Vec<_> = current
            .children
            .iter()
            .filter(|child| {
                let allocated: i64 = child["committed_sequence"]
                    .as_str()
                    .unwrap()
                    .parse()
                    .unwrap();
                allocated <= historical_cut
                    && child["child"]["seal_id"] == bindings[0].record["record_id"]
            })
            .cloned()
            .collect();
        let checked = children
            .iter()
            .find(|child| child["child"]["command_id"] == command)
            .unwrap();
        assert_eq!(checked["committed_sequence"], "33");
        let candidates: Vec<_> = current
            .candidates
            .iter()
            .filter(|candidate| bindings[0].record["record_id"] == candidate.seal_id)
            .cloned()
            .collect();
        assert!(!candidates.is_empty());
        // Exactly the earlier binding's already checked prefix. No candidate or
        // child is fabricated, and no later history proof is lent backwards.
        let historical = make_context_with_history(
            &c,
            p,
            &root,
            &initial,
            ContextEvidence {
                operation_cut: cut,
                evidence_cut: historical_cut,
                bindings: bindings.clone(),
                children: &children,
                candidates: &candidates,
            },
            &[],
            current.memberships.as_ref(),
            None,
        )
        .unwrap();
        assert!(historical.is_historical());
        assert_eq!(historical.bindings.len(), 1);
        assert!(std::sync::Arc::ptr_eq(
            &historical.bindings.owner,
            &current.bindings.owner
        ));
        assert!(historical.bindings.prefix(2).is_err());
        let later_id = current.bindings[1].record["record_id"].as_str().unwrap();
        assert!(historical.binding_for_id(&c, later_id).unwrap().is_none());
        if mode == "qualification-matrix" {
            assert!(
                !historical_completion_bootstrap(&c, p, workflow, &command, cut, sequence).unwrap(),
                "a current checked child is not historical qualification"
            );
        }
        read_operation::with_cohort_context(&c, Arc::clone(&historical), || {
            assert!(historical_completion_bootstrap(
                &c, p, workflow, &command, historical_cut, sequence,
            )?);
            match mode {
                "qualification-matrix" => {
                    for (offered_workflow, offered_cut, offered_sequence) in [
                        (workflows[1].as_str(), historical_cut, sequence),
                        (workflow.as_str(), historical_cut - 1, sequence),
                        (workflow.as_str(), historical_cut, 0),
                        (workflow.as_str(), historical_cut, historical_cut + 1),
                    ] {
                        assert!(!historical_completion_bootstrap(
                            &c, p, offered_workflow, &command, offered_cut, offered_sequence,
                        )?);
                    }
                }
                "native-guard-denials" => {
                    let first = read_operation::completion_frame(&c, &command)?;
                    // Install only the existing live guards, not a partial
                    // completion/proof. Qualification uses the real predicate.
                    let result = read_operation::memo_prepared(
                        &c,
                        &format!("completion:{command}"),
                        || {
                            let waiter =
                                read_operation::completion_bootstrap(&c, &command)?.unwrap();
                            assert_eq!(
                                task_completions::read(&c, p, &command).err(),
                                Some(Error("CORRUPT_STORE"))
                            );
                            let nested = read_operation::completion_frame_for_history(
                                &c,
                                &command,
                                || {
                                    historical_completion_bootstrap(
                                        &c, p, workflow, &command, historical_cut, sequence,
                                    )
                                },
                            )?;
                            assert!(read_operation::completion_bootstrap(&c, &command)?.is_none());
                            assert_eq!(
                                task_completions::read_for_history(
                                    &c, p, &command, workflow, historical_cut, sequence,
                                )
                                .err(),
                                Some(Error("CORRUPT_STORE")),
                                "third full entry remains strict"
                            );
                            drop(nested);
                            drop(waiter);
                            Err(Error("TEST_BOOTSTRAP_GUARD_ONLY"))
                        },
                    );
                    assert_eq!(result, Err(Error("TEST_BOOTSTRAP_GUARD_ONLY")));
                    drop(first);
                }
                "raw-membership-only" => {
                    let without_checked: Vec<_> = children
                        .iter()
                        .filter(|child| child["child"]["command_id"] != command)
                        .cloned()
                        .collect();
                    let without_candidate: Vec<_> = candidates
                        .iter()
                        .filter(|candidate| match &candidate.contents {
                            CandidateContents::Allocated(child) => {
                                child["child"]["command_id"] != command
                            }
                            CandidateContents::Unallocated { .. } => true,
                        })
                        .cloned()
                        .collect();
                    let raw_only = make_context_with_history(
                        &c,
                        p,
                        &root,
                        &initial,
                        ContextEvidence {
                            operation_cut: cut,
                            evidence_cut: historical_cut,
                            bindings: bindings.clone(),
                            children: &without_checked,
                            candidates: &without_candidate,
                        },
                        &[],
                        current.memberships.as_ref(),
                        None,
                    )?;
                    read_operation::with_cohort_context(&c, raw_only, || {
                        assert!(contextual_membership(&c, p, &command)?.is_some());
                        assert!(contextual_allocation(&c, p, &command)?.is_none());
                        assert!(!historical_completion_bootstrap(
                            &c, p, workflow, &command, historical_cut, sequence,
                        )?);
                        Ok(())
                    })?;
                }
                "stale-origin" => {
                    c.execute_batch("SAVEPOINT invalidate; UPDATE workspace_header SET last_sequence=last_sequence WHERE singleton=1; ROLLBACK TO invalidate; RELEASE invalidate;").unwrap();
                    assert!(!historical.is_current(&c)?);
                    assert!(!historical_completion_bootstrap(
                        &c, p, workflow, &command, historical_cut, sequence,
                    )?);
                    assert!(read_operation::cohort_context(&c)?.is_none());
                }
                _ => unreachable!(),
            }
            Ok(())
        })
        .unwrap();
        drop(guard);
        eprintln!(
            "HISTORICAL_COMPLETION_CONTROL mode={mode} remaining={}",
            read_operation::remaining_work(&c)
        );
        operation.finish(&c, Ok(())).unwrap();
        if mode != "stale-origin" {
            assert_eq!(c.total_changes(), changes);
        } else {
            assert_eq!(c.total_changes(), changes + 1);
        }
        assert_eq!(publication::cut(&c).unwrap(), cut);
    }
}

const ORIGINAL_ROLE_ROWS_QUERY: &str = "SELECT CASE WHEN length(CAST(entity_key AS BLOB))<=?1 THEN entity_key ELSE NULL END,projection_name,projection_version,valid_from,valid_to,tombstone,CASE WHEN length(body)<=?1 THEN body ELSE NULL END,CASE WHEN length(CAST(body_digest AS BLOB))=71 THEN body_digest ELSE NULL END FROM read_projection_versions WHERE entity_key GLOB 'declared-keyed-role:*' ORDER BY entity_key,valid_from";

fn rejected_indexed_role_rows_query() -> String {
    // Diagnostic-only rejected candidate. Do not use it in the native audit:
    // row equality and populated-history savings did not preserve error priority.
    let ranges = [
        "projection_name='metadata' AND projection_version='1'",
        "projection_name='metadata' AND projection_version<'1'",
        "projection_name='metadata' AND projection_version>'1'",
        "projection_name<'metadata'",
        "projection_name>'metadata'",
    ];
    let branches = ranges.map(|range| format!("SELECT rowid AS source_rowid,* FROM read_projection_versions WHERE {range} AND entity_key GLOB 'declared-keyed-role:*'"));
    let columns = ORIGINAL_ROLE_ROWS_QUERY
        .strip_prefix("SELECT ")
        .unwrap()
        .split(" FROM ")
        .next()
        .unwrap();
    format!(
        "WITH namespace_rows AS ({}) SELECT {columns} FROM namespace_rows ORDER BY entity_key,valid_from,source_rowid",
        branches.join(" UNION ALL ")
    )
}

fn role_query_rows(c: &Connection, sql: &str, bytes: i64) -> Vec<Vec<rusqlite::types::Value>> {
    c.prepare(sql)
        .unwrap()
        .query_map([bytes], |row| {
            (0..8).map(|column| row.get(column)).collect()
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[test]
fn rejected_indexed_role_query_preempts_original_digest_error() {
    assert_eq!(
        declared_expansions::ROLE_NAMESPACE_ROWS_QUERY,
        ORIGINAL_ROLE_ROWS_QUERY
            .replace(
                "length(CAST(entity_key AS BLOB))",
                "octet_length(entity_key)"
            )
            .replace(
                "length(CAST(body_digest AS BLOB))",
                "octet_length(+body_digest)"
            )
    );
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch("PRAGMA foreign_keys=ON;
        CREATE TABLE facts(sequence INTEGER PRIMARY KEY) STRICT;
        INSERT INTO facts VALUES(1);
        CREATE TABLE read_projection_versions(
            projection_name TEXT NOT NULL,projection_version TEXT NOT NULL,entity_key TEXT NOT NULL,
            valid_from INTEGER NOT NULL CHECK(valid_from>=1),
            valid_to INTEGER CHECK(valid_to IS NULL OR valid_to>valid_from),
            tombstone INTEGER NOT NULL CHECK(tombstone IN (0,1)),body BLOB NOT NULL,body_digest TEXT NOT NULL,
            PRIMARY KEY(projection_name,projection_version,entity_key,valid_from),
            FOREIGN KEY(valid_from) REFERENCES facts(sequence)) STRICT;
        CREATE UNIQUE INDEX read_projection_one_current ON read_projection_versions(projection_name,projection_version,entity_key) WHERE valid_to IS NULL;").unwrap();
    c.execute("INSERT INTO read_projection_versions VALUES('metadata','1','declared-keyed-role:bad',1,NULL,0,?1,?2)", params![b"{}".as_slice(),format!("sha256:{}", "0".repeat(64))]).unwrap();
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    // Negative SQL fixture: only the production row-reading/digest prefix is
    // needed. No initial, role membership or native positive authority is minted.
    let prefix = |sql: &str| -> Result<(), Error> {
        let mut statement = c.prepare(sql).map_err(db_error)?;
        let mut rows = statement
            .query([i64::try_from(p.limits.bytes).unwrap()])
            .map_err(db_error)?;
        while let Some(row) = rows.next().map_err(db_error)? {
            let key: String = row
                .get::<_, Option<String>>(0)
                .map_err(db_error)?
                .ok_or(Error("CORRUPT_STORE"))?;
            let _: String = row.get(1).map_err(db_error)?;
            let _: String = row.get(2).map_err(db_error)?;
            let _: i64 = row.get(3).map_err(db_error)?;
            let _: Option<i64> = row.get(4).map_err(db_error)?;
            let _: i64 = row.get(5).map_err(db_error)?;
            let bytes: Vec<u8> = row
                .get::<_, Option<Vec<u8>>>(6)
                .map_err(db_error)?
                .ok_or(Error("CORRUPT_STORE"))?;
            let digest: String = row
                .get::<_, Option<String>>(7)
                .map_err(db_error)?
                .ok_or(Error("CORRUPT_STORE"))?;
            read_operation::step(
                &c,
                bytes
                    .len()
                    .checked_mul(3)
                    .and_then(|n| n.checked_add(key.len()))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            if identity::blob_digest(&bytes) != digest {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        Ok(())
    };
    let operation = read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
    let before = read_operation::remaining_work(&c);
    assert_eq!(
        prefix(ORIGINAL_ROLE_ROWS_QUERY),
        Err(Error("CORRUPT_STORE"))
    );
    let original_cost = before - read_operation::remaining_work(&c);
    operation.finish(&c, Ok(())).unwrap();
    // The replacement removes actual VM work, not a debit. Keep the historical
    // indexed rejection below tied to the genuine old query. At every allowance
    // that reaches its digest error, the production query must reach it too.
    let check_priority = |cost| {
        for allowance in 0..=cost + 1 {
            let mut outcomes = Vec::new();
            for sql in [
                ORIGINAL_ROLE_ROWS_QUERY,
                declared_expansions::ROLE_NAMESPACE_ROWS_QUERY,
            ] {
                let operation =
                    read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
                let available = read_operation::remaining_work(&c);
                read_operation::step(&c, available - allowance).unwrap();
                let result = prefix(sql);
                outcomes.push(operation.finish(&c, result));
            }
            if outcomes[0] == Err(Error("CORRUPT_STORE")) {
                assert_eq!(outcomes[1], outcomes[0], "allowance={allowance}");
            }
        }
    };
    check_priority(original_cost);
    let indexed = rejected_indexed_role_rows_query();
    let operation = read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
    let before = read_operation::remaining_work(&c);
    assert_eq!(prefix(&indexed), Err(Error("CORRUPT_STORE")));
    let rejected_cost = before - read_operation::remaining_work(&c);
    operation.finish(&c, Ok(())).unwrap();
    assert!(rejected_cost > original_cost);
    eprintln!("ROLE_QUERY_SPARSE_FULL_COST original={original_cost} rejected={rejected_cost}");
    for sql in [ORIGINAL_ROLE_ROWS_QUERY, &indexed] {
        let operation =
            read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
        let available = read_operation::remaining_work(&c);
        read_operation::step(&c, available - original_cost).unwrap();
        let result = prefix(sql);
        let result = operation.finish(&c, result);
        eprintln!(
            "ROLE_QUERY_SPARSE_PRIORITY allowance={original_cost} original={} result={result:?}",
            sql == ORIGINAL_ROLE_ROWS_QUERY
        );
        assert_eq!(
            result,
            Err(Error(if sql == ORIGINAL_ROLE_ROWS_QUERY {
                "CORRUPT_STORE"
            } else {
                "RESOURCE_LIMIT"
            }))
        );
    }
    // Keep the original sparse indexed counterexample above unchanged. Then
    // independently reach a genuine late digest error after one accepted row.
    c.execute("INSERT INTO read_projection_versions VALUES('metadata','1','declared-keyed-role:aaa',1,NULL,0,?1,?2)", params![b"{}".as_slice(), identity::blob_digest(b"{}")]).unwrap();
    let operation = read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
    let before = read_operation::remaining_work(&c);
    assert_eq!(
        prefix(ORIGINAL_ROLE_ROWS_QUERY),
        Err(Error("CORRUPT_STORE"))
    );
    let late_cost = before - read_operation::remaining_work(&c);
    operation.finish(&c, Ok(())).unwrap();
    check_priority(late_cost);
}

#[test]
fn rejected_indexed_role_rows_preserve_ties_but_not_priority() {
    // SQL-shape oracle, not positive native history or authority. Match the
    // actual rowid table/primary key; deliberately insert ties out of index order.
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch("CREATE TABLE read_projection_versions(projection_name TEXT NOT NULL,projection_version TEXT NOT NULL,entity_key TEXT NOT NULL,valid_from INTEGER NOT NULL,valid_to INTEGER,tombstone INTEGER NOT NULL,body BLOB NOT NULL,body_digest TEXT NOT NULL,PRIMARY KEY(projection_name,projection_version,entity_key,valid_from)) STRICT;").unwrap();
    for name in ["zzz", "metadata", "aaa", "meta\0data", "λ"] {
        for version in ["2", "1", "", "0", "λ"] {
            for key in [
                "declared-keyed-role:same".to_owned(),
                "declared-keyed-role:x".repeat(128),
                "declared-keyed-role:\0tail".to_owned(),
                "unrelated:same".to_owned(),
            ] {
                for from in [2_i64, 1] {
                    c.execute(
                        "INSERT INTO read_projection_versions VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
                        params![
                            name,
                            version,
                            key,
                            from,
                            (from == 1).then_some(3_i64),
                            from % 2,
                            format!("{name}/{version}/{from}").as_bytes(),
                            if from == 1 {
                                "d".repeat(71)
                            } else {
                                "bad".to_owned()
                            }
                        ],
                    )
                    .unwrap();
                }
            }
        }
    }
    for index in 0..1024 {
        c.execute(
            "INSERT INTO read_projection_versions VALUES('metadata','1',?1,1,NULL,0,X'00','bad')",
            [format!("unrelated:{index:04}")],
        )
        .unwrap();
    }
    let indexed = rejected_indexed_role_rows_query();
    for bytes in [0, 16, 128, 4096] {
        assert_eq!(
            role_query_rows(&c, ORIGINAL_ROLE_ROWS_QUERY, bytes),
            role_query_rows(&c, declared_expansions::ROLE_NAMESPACE_ROWS_QUERY, bytes)
        );
        assert_eq!(
            role_query_rows(&c, ORIGINAL_ROLE_ROWS_QUERY, bytes),
            role_query_rows(&c, &indexed, bytes)
        );
    }
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let mut work = Vec::new();
    for sql in [ORIGINAL_ROLE_ROWS_QUERY, &indexed] {
        let operation =
            read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
        let before = read_operation::remaining_work(&c);
        role_query_rows(&c, sql, 4096);
        work.push(before - read_operation::remaining_work(&c));
        operation.finish(&c, Ok(())).unwrap();
    }
    eprintln!(
        "ROLE_QUERY_SYNTHETIC_WORK original={} indexed={}",
        work[0], work[1]
    );
    // This adversarial mix is an equivalence control, not a common-case saving.
}

#[test]
#[ignore = "requires genuine native producer history and its profile"]
fn rejected_indexed_role_rows_measure_actual_native_history() {
    let path = std::path::PathBuf::from(std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap());
    let p = flow_model::profile::parse(
        &std::fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let c = Connection::open_with_flags(
        path.join("metadata.sqlite"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let indexed = rejected_indexed_role_rows_query();
    let mut work = Vec::new();
    let mut results = Vec::new();
    for sql in [ORIGINAL_ROLE_ROWS_QUERY, &indexed] {
        let operation =
            read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
        let before = read_operation::remaining_work(&c);
        results.push(role_query_rows(&c, sql, p.limits.bytes.try_into().unwrap()));
        work.push(before - read_operation::remaining_work(&c));
        operation.finish(&c, Ok(())).unwrap();
    }
    assert_eq!(results[0], results[1]);
    assert_eq!(c.total_changes(), 0);
    assert!(work[1] < work[0], "native original/indexed work: {work:?}");
    eprintln!(
        "ROLE_QUERY_NATIVE_WORK rows={} original={} indexed={}",
        results[0].len(),
        work[0],
        work[1]
    );
}

#[test]
fn indexed_projection_namespace_keys_match_full_scan_and_reduce_vm_work() {
    // SQL-shape oracle only, not manufactured positive native authority.
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch("CREATE TABLE read_projection_versions(projection_name TEXT NOT NULL,projection_version TEXT NOT NULL,entity_key TEXT NOT NULL,valid_from INTEGER NOT NULL,PRIMARY KEY(projection_name,projection_version,entity_key,valid_from)) STRICT;").unwrap();
    let prefix = "declared-keyed-cohort-binding:example:";
    let names = ["aaa", "metadata", "zzz", "meta\0data", "λ"];
    let versions = ["", "0", "1", "2", "λ"];
    for name in names {
        for version in versions {
            for (index, suffix) in ["0".to_owned(), "1".to_owned(), "x".repeat(2048)]
                .iter()
                .enumerate()
            {
                c.execute(
                    "INSERT INTO read_projection_versions VALUES(?1,?2,?3,?4)",
                    params![
                        name,
                        version,
                        format!("{prefix}{suffix}"),
                        i64::try_from(index + 1).unwrap()
                    ],
                )
                .unwrap();
            }
        }
    }
    for index in 0..1024 {
        c.execute(
            "INSERT INTO read_projection_versions VALUES('metadata','1',?1,1)",
            [format!("unrelated:{index:04}")],
        )
        .unwrap();
    }
    let original = "SELECT CASE WHEN length(CAST(entity_key AS BLOB))<=?3 THEN entity_key ELSE NULL END FROM read_projection_versions WHERE entity_key GLOB ?1 ORDER BY entity_key,valid_from LIMIT ?2";
    let query = |sql: &str, limit, bytes| -> Vec<Option<String>> {
        c.prepare(sql)
            .unwrap()
            .query_map(params![format!("{prefix}*"), limit, bytes], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    };
    for limit in [1, 2, 7, 1000] {
        for bytes in [16, 128, 4096] {
            assert_eq!(
                query(BINDING_PROJECTION_KEYS_QUERY, limit, bytes),
                query(original, limit, bytes)
            );
        }
    }
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let mut work = Vec::new();
    for sql in [original, BINDING_PROJECTION_KEYS_QUERY] {
        let operation =
            read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
        let before = read_operation::remaining_work(&c);
        query(sql, 1000, 4096);
        work.push(before - read_operation::remaining_work(&c));
        operation.finish(&c, Ok(())).unwrap();
    }
    assert!(work[1] < work[0], "old/new SQLite work: {work:?}");
}

#[test]
fn sorted_projection_key_uniqueness_matches_counts_and_shared_work() {
    let c = Connection::open_in_memory().unwrap();
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    for raw in [
        vec![],
        vec![""],
        vec!["a", "a", "b"],
        vec!["a", "b", "b"],
        vec!["a", "a", "a"],
        vec!["a", "λ", "λ", "𐀀"],
    ] {
        let mut keys: Vec<String> = raw.into_iter().map(str::to_owned).collect();
        keys.sort();
        for expected in ["", "a", "b", "c", "λ", "𐀀"] {
            assert_eq!(
                projection_key_is_unique(&c, &keys, expected, 0).unwrap(),
                keys.iter().filter(|key| key.as_str() == expected).count() == 1
            );
        }
    }
    let prefix = format!(
        "declared-keyed-cohort-binding:command:r128:{}:",
        "1".repeat(32)
    );
    let keys: Vec<_> = (0..256)
        .map(|index| format!("{prefix}{index:04}"))
        .collect();
    let before_keys = keys.clone();
    let operation = read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
    let before = read_operation::remaining_work(&c);
    assert!(projection_key_is_unique(&c, &keys, &keys[127], prefix.len()).unwrap());
    let work = before - read_operation::remaining_work(&c);
    assert!(work > 0 && work < keys.len() * keys[127].len());
    operation.finish(&c, Ok(())).unwrap();
    for allowance in [work, work - 1, 0] {
        let operation =
            read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
        let available = read_operation::remaining_work(&c);
        read_operation::step(&c, available - allowance).unwrap();
        let result = projection_key_is_unique(&c, &keys, &keys[127], prefix.len());
        if allowance == work {
            assert_eq!(result, Ok(true));
            operation.finish(&c, Ok(())).unwrap();
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
            assert_eq!(operation.finish(&c, Ok(())), Err(Error("RESOURCE_LIMIT")));
        }
    }
    assert_eq!(keys, before_keys);
}

#[test]
#[ignore = "requires a private generation history with WF1 sealed and WF2 intended-only"]
fn foreign_initial_borrows_only_current_exact_construction() {
    use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf, time::Instant};
    let input = PathBuf::from(std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap());
    let p = flow_model::profile::parse(
        &fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let parent =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../ownlogs/foreign-seal-controls");
    fs::create_dir_all(&parent).unwrap();
    for mode in [
        "matching",
        "stale",
        "foreign-run-digest",
        "earlier-fact-error",
        "wrong-profile",
        "zero-work",
        "wrong-construction",
        "post-borrow-write",
        "foreign-role-copy",
        "matching-copied-profile",
    ] {
        let path = parent
            .canonicalize()
            .unwrap()
            .join(event_id("command").unwrap());
        fs::create_dir(&path).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
        for entry in fs::read_dir(&input).unwrap() {
            let entry = entry.unwrap();
            assert!(entry.file_type().unwrap().is_file());
            fs::copy(entry.path(), path.join(entry.file_name())).unwrap();
        }
        let reader = Snapshot::open(&path, &p).unwrap();
        let c = Connection::open(path.join("metadata.sqlite")).unwrap();
        let workflows: Vec<String> = c
            .prepare("SELECT command_id FROM workflows ORDER BY intended_sequence")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(workflows.len(), 2);
        if mode == "foreign-run-digest" {
            let raw: Vec<u8> = c.query_row("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED' AND entity_id=?1", [&workflows[0]], |r| r.get(0)).unwrap();
            let fact: Value = serde_json::from_slice(&raw).unwrap();
            c.execute(
                "UPDATE records SET body_digest=?2 WHERE record_id=?1",
                params![
                    fact["records"]["run"]["record_id"].as_str(),
                    format!("sha256:{}", "f".repeat(64))
                ],
            )
            .unwrap();
        } else if mode == "wrong-construction" || mode == "foreign-role-copy" {
            let raw: Vec<u8> = c.query_row("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED' AND entity_id=?1", [&workflows[0]], |r| r.get(0)).unwrap();
            let mut fact: Value = serde_json::from_slice(&raw).unwrap();
            if mode == "wrong-construction" {
                fact["command"]["arguments"]["construction_id"] =
                    format!("command:r128:{}", "f".repeat(32)).into();
            } else {
                let raw: Vec<u8> = c.query_row("SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED' AND entity_id=?1", [&workflows[1]], |r| r.get(0)).unwrap();
                let other: Value = serde_json::from_slice(&raw).unwrap();
                fact["declared_expansions"] = other["declared_expansions"].clone();
            }
            let request = identity::blob_digest(&canonical(&fact["command"], &p).unwrap());
            fact["request_digest"] = request.clone().into();
            let bytes = canonical(&fact, &p).unwrap();
            let digest = identity::blob_digest(&bytes);
            c.execute("UPDATE facts SET canonical_body=?2,body_digest=?3 WHERE kind='WORKFLOW_INTENDED' AND entity_id=?1", params![workflows[0], bytes, digest]).unwrap();
            c.execute("UPDATE intents SET request_digest=?2,receipt_body=?3,receipt_digest=?4 WHERE intent_id=?1", params![workflows[0], request, bytes, digest]).unwrap();
        } else if mode == "earlier-fact-error" {
            c.execute(
                "UPDATE facts SET body_digest=?2 WHERE kind='WORKFLOW_INTENDED' AND entity_id=?1",
                params![workflows[0], format!("sha256:{}", "f".repeat(64))],
            )
            .unwrap();
        }
        let operation =
            read_operation::Operation::begin_at_root(&c, &p, &reader._root, Instant::now())
                .unwrap();
        let source = workflows::initial(&c, &p, &workflows[1]).unwrap().unwrap();
        assert!(source.current_generation_initial(&c, &p).unwrap());
        let effective = source.generation_profile_owner(&c).unwrap().unwrap();
        workflows::take_native_construction_probes();
        let mutated = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        if mode == "post-borrow-write" {
            use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
            let writer = Connection::open(path.join("metadata.sqlite")).unwrap();
            let fired = mutated.clone();
            // This record-body read is after confirmed substitution but before
            // declared_expansions captures the foreign readiness origin. A later
            // workflow_tasks hook would not isolate the source postcheck.
            c.authorizer(Some(move |context: AuthContext<'_>| {
                if matches!(context.action, AuthAction::Read { table_name: "records", column_name: "canonical_body", .. })
                    && workflows::native_construction_borrows() > 0
                    && !fired.swap(true, std::sync::atomic::Ordering::SeqCst)
                {
                    writer.execute_batch("BEGIN IMMEDIATE; UPDATE workspace_header SET last_sequence=last_sequence+1 WHERE singleton=1; COMMIT; BEGIN IMMEDIATE; UPDATE workspace_header SET last_sequence=last_sequence-1 WHERE singleton=1; COMMIT;").unwrap();
                }
                Authorization::Allow
            })).unwrap();
        }
        let copied = (*effective).clone();
        let comparison_profile = if mode == "matching-copied-profile" {
            &copied
        } else {
            &*effective
        };
        let baseline = if mode == "matching" || mode == "matching-copied-profile" {
            let before = read_operation::remaining_work(&c);
            let baseline = workflows::initial(&c, comparison_profile, &workflows[0])
                .unwrap()
                .unwrap();
            Some((baseline, before - read_operation::remaining_work(&c)))
        } else {
            None
        };
        if mode == "stale" {
            c.execute_batch("SAVEPOINT invalidate; UPDATE workspace_header SET last_sequence=last_sequence WHERE singleton=1; ROLLBACK TO invalidate; RELEASE invalidate;").unwrap();
            assert!(!source.current_generation_initial(&c, &p).unwrap());
        }
        let mut different = (*effective).clone();
        different.query_bytes -= 1;
        let offered = if mode == "wrong-profile"
            || mode == "earlier-fact-error"
            || mode == "wrong-construction"
        {
            &different
        } else {
            comparison_profile
        };
        if mode == "zero-work" {
            let remaining = read_operation::remaining_work(&c);
            read_operation::step(&c, remaining).unwrap();
        }
        let before = read_operation::remaining_work(&c);
        let result =
            workflows::initial_with_native_construction(&c, offered, &workflows[0], Some(&source));
        let probes = workflows::take_native_construction_probes();
        if mode == "post-borrow-write" {
            use rusqlite::hooks::{AuthContext, Authorization};
            c.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)
                .unwrap();
            assert!(mutated.load(std::sync::atomic::Ordering::SeqCst));
            assert!(!source.current_generation_initial(&c, &p).unwrap());
            assert_eq!(
                probes,
                (1, 1, 1),
                "borrowed source must reach its final postcheck"
            );
        }
        match mode {
            "wrong-construction" => {
                assert_eq!(
                    probes,
                    (0, 0, 0),
                    "wrong ID must not check the source's conflicting profile"
                );
                let ordinary = workflows::initial(&c, offered, &workflows[0])
                    .err()
                    .unwrap();
                assert_eq!(result.err().unwrap(), ordinary, "{mode}");
            }
            "foreign-run-digest" | "earlier-fact-error" | "post-borrow-write"
            | "foreign-role-copy" => {
                assert_eq!(result.err().unwrap().0, "CORRUPT_STORE", "{mode}")
            }
            "wrong-profile" => assert_eq!(result.err().unwrap().0, "PROFILE_CONFLICT"),
            "zero-work" => assert!(matches!(
                result.err().unwrap().0,
                "RESOURCE_LIMIT" | "STORAGE_IO"
            )),
            _ => {
                let foreign = result.unwrap().unwrap();
                assert_eq!(foreign["command"]["command_id"], workflows[0]);
                assert_ne!(
                    foreign["records"]["run"]["record_id"],
                    source["records"]["run"]["record_id"]
                );
                if let Some((baseline, work)) = baseline {
                    let borrowed_work = before - read_operation::remaining_work(&c);
                    assert_eq!(foreign, baseline);
                    assert!(std::ptr::eq(
                        foreign.get("construction").unwrap(),
                        source.get("construction").unwrap()
                    ));
                    assert!(
                        borrowed_work < work,
                        "ordinary/borrowed work: {work}/{borrowed_work}"
                    );
                    eprintln!(
                        "FOREIGN_CONSTRUCTION_WORK mode={mode} ordinary={work} borrowed={borrowed_work}"
                    );
                }
            }
        }
        if mode == "zero-work" {
            assert_eq!(
                operation.finish(&c, Ok(())).err().unwrap().0,
                "RESOURCE_LIMIT"
            );
        } else {
            operation.finish(&c, Ok(())).unwrap();
        }
    }
}

#[test]
#[ignore = "requires a private generation history with WF1 sealed and WF2 intended-only"]
fn alternate_initial_keeps_native_selection_fallback_and_error_order() {
    use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf, time::Instant};
    let input = PathBuf::from(std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap());
    let p = flow_model::profile::parse(
        &fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let parent =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../ownlogs/foreign-seal-controls");
    fs::create_dir_all(&parent).unwrap();
    for mode in [
        "matching",
        "absent",
        "wrong-id",
        "stale",
        "transaction-gap",
        "external-gap",
        "first-output-write",
        "old-operation",
        "wrong-profile",
        "zero-work",
        "earlier-seal-error",
    ] {
        let path = parent
            .canonicalize()
            .unwrap()
            .join(event_id("command").unwrap());
        fs::create_dir(&path).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
        for entry in fs::read_dir(&input).unwrap() {
            let entry = entry.unwrap();
            assert!(entry.file_type().unwrap().is_file());
            fs::copy(entry.path(), path.join(entry.file_name())).unwrap();
        }
        let reader = Snapshot::open(&path, &p).unwrap();
        let c = Connection::open(path.join("metadata.sqlite")).unwrap();
        let workflows: Vec<String> = c
            .prepare("SELECT command_id FROM workflows ORDER BY intended_sequence")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(workflows.len(), 2);
        let id: String = c.query_row("SELECT record_id FROM records WHERE domain='expansion' ORDER BY created_sequence LIMIT 1", [], |r| r.get(0)).unwrap();
        let bytes: Vec<u8> = c
            .query_row(
                "SELECT canonical_body FROM records WHERE record_id=?1",
                [&id],
                |r| r.get(0),
            )
            .unwrap();
        let payload: Value = serde_json::from_slice(&bytes).unwrap();
        let record = object!({"schema_version":1,"record_type":"expansion","record_id":id,"payload":payload});
        let (record, contract) =
            WorkflowExpansionRecord::parse_with_contract(&record, p.limits).unwrap();
        if mode == "earlier-seal-error" {
            c.execute(
                "UPDATE records SET body_digest=?2 WHERE record_id=?1",
                params![id, format!("sha256:{}", "f".repeat(64))],
            )
            .unwrap();
        }
        let mut operation =
            read_operation::Operation::begin_at_root(&c, &p, &reader._root, Instant::now())
                .unwrap();
        let matching = workflows::initial(&c, &p, &workflows[0])
            .unwrap()
            .unwrap()
            .without_static_seal();
        let other = workflows::initial(&c, &p, &workflows[1])
            .unwrap()
            .unwrap()
            .without_static_seal();
        assert!(matching.current_generation_initial(&c, &p).unwrap());
        if mode == "transaction-gap" {
            c.execute_batch("BEGIN IMMEDIATE; COMMIT;").unwrap();
            // A write-free gap does not invalidate immutable data. The native
            // origin, not transaction identity, is the reuse boundary.
            assert!(matching.current_generation_initial(&c, &p).unwrap());
        } else if mode == "external-gap" {
            let writer = Connection::open(path.join("metadata.sqlite")).unwrap();
            writer.execute_batch("BEGIN IMMEDIATE; UPDATE workspace_header SET last_sequence=last_sequence+1 WHERE singleton=1; COMMIT; BEGIN IMMEDIATE; UPDATE workspace_header SET last_sequence=last_sequence-1 WHERE singleton=1; COMMIT;").unwrap();
        } else if mode == "stale" {
            c.execute_batch("SAVEPOINT invalidate; UPDATE workspace_header SET last_sequence=last_sequence WHERE singleton=1; ROLLBACK TO invalidate; RELEASE invalidate;").unwrap();
        } else if mode == "first-output-write" {
            // The first slot mutation invalidates the same SQL origin even if
            // the transaction is rolled back and the logical bytes are equal.
            c.execute_batch("BEGIN IMMEDIATE; UPDATE task_output_slots SET committed_sequence=committed_sequence; ROLLBACK;").unwrap();
        } else if mode == "old-operation" {
            operation.finish(&c, Ok(())).unwrap();
            operation =
                read_operation::Operation::begin_at_root(&c, &p, &reader._root, Instant::now())
                    .unwrap();
        }
        if matches!(
            mode,
            "stale" | "external-gap" | "first-output-write" | "old-operation"
        ) {
            assert!(
                !matching.current_generation_initial(&c, &p).unwrap(),
                "{mode}"
            );
        }
        let alternate = match mode {
            "absent" => None,
            "wrong-id" => Some(&other),
            _ => Some(&matching),
        };
        let mut offered = p.clone();
        if mode == "wrong-profile" || mode == "earlier-seal-error" {
            offered.query_bytes -= 1;
        }
        if mode == "zero-work" {
            let left = read_operation::remaining_work(&c);
            read_operation::step(&c, left).unwrap();
        }
        let result = if mode == "earlier-seal-error" {
            // Keep the alternate current: consuming it prematurely would raise
            // PROFILE_CONFLICT ahead of the original seal checksum error.
            assert!(matching.current_generation_initial(&c, &p).unwrap());
            seal_record_parts(&c, &offered, &id, Some(&other), alternate)
                .map(|(_, _, initial, _, _)| initial)
        } else {
            require_native_seal(
                &c,
                &offered,
                &record,
                Some(&other),
                Some(&contract),
                alternate,
            )
        };
        match mode {
            "wrong-profile" => assert_eq!(result.unwrap_err().0, "PROFILE_CONFLICT"),
            // SQLite's interrupted statement maps locally to STORAGE_IO; the
            // enclosing operation must retain RESOURCE_LIMIT at its boundary.
            "zero-work" => assert!(matches!(
                result.unwrap_err().0,
                "RESOURCE_LIMIT" | "STORAGE_IO"
            )),
            "earlier-seal-error" => assert_eq!(result.unwrap_err().0, "CORRUPT_STORE"),
            _ => {
                let returned = result.unwrap().unwrap();
                assert_eq!(returned["command"]["command_id"], workflows[0]);
                if mode == "matching" {
                    assert!(std::ptr::eq(
                        returned.get("construction").unwrap(),
                        matching.get("construction").unwrap()
                    ));
                }
            }
        }
        if mode == "zero-work" {
            assert_eq!(
                operation.finish(&c, Ok(())).unwrap_err().0,
                "RESOURCE_LIMIT"
            );
        } else {
            operation.finish(&c, Ok(())).unwrap();
        }
    }
}

#[test]
#[ignore = "requires a private generation history with WF1 sealed and WF2 intended-only"]
fn foreign_allocation_audit_keeps_independent_raw_fact_and_projection_checks() {
    use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf, time::Instant};
    let input = PathBuf::from(std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap());
    let p = flow_model::profile::parse(
        &fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    assert_eq!(p.limits.nodes, 200_000);
    let parent = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../ownlogs/foreign-allocation-raw-controls");
    fs::create_dir_all(&parent).unwrap();
    let parent = parent.canonicalize().unwrap();
    for mode in [
        "positive",
        "large-fact-owner",
        "large-projection-budget",
        "projection-owner-type",
        "projection-root-null",
        "projection-missing-owner",
        "projection-invalid-owner",
        "projection-duplicate",
        "projection-current-orphan",
        "fact-owner-mismatch",
        "projection-owner-not-fact",
        "fact-digest",
        "projection-digest",
        "fact-canonical",
        "projection-canonical",
        "current-orphan",
    ] {
        let path = parent.join(event_id("command").unwrap());
        fs::create_dir(&path).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
        for entry in fs::read_dir(&input).unwrap() {
            let entry = entry.unwrap();
            assert!(entry.file_type().unwrap().is_file());
            fs::copy(entry.path(), path.join(entry.file_name())).unwrap();
        }
        let root = Root::open(&path, false).unwrap();
        let c = Connection::open(root.sqlite_path().unwrap()).unwrap();
        let workflows: Vec<String> = c
            .prepare("SELECT command_id FROM workflows ORDER BY intended_sequence")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(workflows.len(), 2);
        let op = read_operation::Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
        let initial = workflows::initial(&c, &p, &workflows[1]).unwrap().unwrap();
        op.finish(&c, Ok(())).unwrap();
        let (sequence, id, original): (i64, String, Vec<u8>) = c.query_row("SELECT sequence,entity_id,canonical_body FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_ALLOCATED' ORDER BY entity_id LIMIT 1", [], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?))).unwrap();
        let mut body = json::parse(&original, p.limits).unwrap();
        let projection = mode.starts_with("projection-") || mode == "large-projection-budget";
        let mut raw = original;
        match mode {
            "large-fact-owner" | "large-projection-budget" => {
                body["child"]["workflow_id"] = object!([]);
                raw =
                    expansion_children::allocation_encoding_controls::fact_bytes_with_small_objects(
                        &body,
                        &["child", "workflow_id"],
                        99_900,
                        &p,
                    );
                assert_eq!(json::validate(&raw, p.limits), Ok(()));
                assert!(raw.len() <= p.limits.bytes);
            }
            "projection-owner-type" => {
                body["child"]["workflow_id"] = object!([]);
                raw = canonical(&body, &p).unwrap();
            }
            "projection-root-null" => {
                raw = b"null".to_vec();
            }
            "projection-missing-owner" => {
                body["child"].as_object_mut().unwrap().remove("workflow_id");
                raw = canonical(&body, &p).unwrap();
            }
            "projection-invalid-owner" => {
                body["child"]["workflow_id"] = object!("invalid");
                raw = canonical(&body, &p).unwrap();
            }
            "projection-duplicate" => {
                raw = br#"{"child":{"workflow_id":null},"x":0,"y":0,"x":1}"#.to_vec();
                assert_eq!(json::validate(&raw, p.limits), Err(Error("DUPLICATE_KEY")));
                assert_eq!(
                    json::parse(&raw, p.limits).err(),
                    Some(Error("DUPLICATE_KEY"))
                );
            }
            "fact-owner-mismatch" | "projection-owner-not-fact" => {
                body["owner_generation"] = object!("0");
                raw = canonical(&body, &p).unwrap();
            }
            "fact-canonical" | "projection-canonical" => {
                raw.insert(0, b' ');
            }
            "current-orphan" | "projection-current-orphan" => {
                body["child"]["workflow_id"] = object!(workflows[1]);
                raw = canonical(&body, &p).unwrap();
            }
            _ => (),
        }
        let digest = if matches!(mode, "fact-digest" | "projection-digest") {
            format!("sha256:{}", "0".repeat(64))
        } else {
            identity::blob_digest(&raw)
        };
        if mode != "positive" {
            if projection {
                c.execute("UPDATE read_projection_versions SET body=?1,body_digest=?2 WHERE projection_name='workflow-expansion-child' AND entity_key=?3 AND valid_from=?4", params![&raw,&digest,&id,sequence]).unwrap();
            } else {
                c.execute(
                    "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3",
                    params![&raw, &digest, sequence],
                )
                .unwrap();
            }
        }
        drop(raw);
        drop(body);
        let writes = c.total_changes();
        let op = read_operation::Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
        take_foreign_audit_rows();
        let result =
            audit_allocation_namespace(&c, &p, &initial, &std::collections::BTreeMap::new());
        let reads = take_foreign_audit_rows();
        let result = op.finish(&c, result);
        let expected = match mode {
            "positive" | "projection-owner-not-fact" => Ok(()),
            "large-projection-budget" => Err(Error("RESOURCE_LIMIT")),
            _ => Err(Error("CORRUPT_STORE")),
        };
        assert_eq!(result, expected, "{mode}");
        assert!(reads.0 > 0, "must reach foreign fact audit: {mode}");
        if projection && !matches!(mode, "large-projection-budget" | "projection-digest") {
            assert!(
                reads.1 > 0,
                "must reach independent projection decoder: {mode}"
            );
        }
        if mode == "large-projection-budget" {
            assert_eq!(
                reads.1, 0,
                "original 3*bytes charge must refuse before digest/decode"
            );
        }
        assert_eq!(c.total_changes(), writes);
        eprintln!(
            "FOREIGN_RAW_AUDIT mode={mode} fact_rows={} projection_decodes={} result={result:?}",
            reads.0, reads.1
        );
        // The optional equality route is retired. Exercise the complete native
        // decoder at finite thresholds, without pretending two toggles still
        // select different implementations or renewing an active allowance.
        let run = |allowance: usize| {
            let operation =
                read_operation::Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
            let remaining = read_operation::remaining_work(&c);
            read_operation::step(&c, remaining - allowance).unwrap();
            let result =
                audit_allocation_namespace(&c, &p, &initial, &std::collections::BTreeMap::new());
            let spent = allowance - read_operation::remaining_work(&c);
            let result = operation.finish(&c, result);
            (result, spent)
        };
        let (full, cost) = run(p.limits.nodes);
        assert_eq!(full, expected, "full fallback {mode}");
        for allowance in [
            0,
            1,
            cost.saturating_sub(1),
            cost,
            cost.saturating_add(1).min(p.limits.nodes),
        ] {
            let (result, _) = run(allowance);
            if allowance >= cost && expected != Err(Error("RESOURCE_LIMIT")) {
                assert_eq!(result, expected, "{mode}, allowance={allowance}");
            } else {
                assert!(
                    result == expected || result == Err(Error("RESOURCE_LIMIT")),
                    "{mode}, allowance={allowance}, result={result:?}"
                );
            }
        }
        assert_eq!(c.total_changes(), writes);
        eprintln!(
            "FOREIGN_THRESHOLD mode={mode} full_fallback_cost={cost} exact_short_zero=checked"
        );
    }
}

#[test]
#[ignore = "fresh genuine native07 fixture; retired foreign09 cross-row error-priority regression"]
fn foreign_projection_full_fallback_preserves_cross_row_error_priority() {
    use std::{fs, path::PathBuf, time::Instant};
    let path = PathBuf::from(std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap());
    let p = flow_model::profile::parse(
        &fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    assert_eq!(p.limits.nodes, 200_000);
    assert_eq!(p.limits.bytes, 1_048_576);
    let root = Root::open(&path, false).unwrap();
    let _owner = Owner::acquire(&root, false).unwrap();
    let _content = ContentGuard::shared(&root, false).unwrap();
    let descriptor = header(&root, &p).unwrap().unwrap();
    let c = sqlite::connect(&root.sqlite_path().unwrap(), &p, true, false).unwrap();
    sqlite::validate_schema(&c).unwrap();
    check_header(&c, &descriptor, &p).unwrap();
    let ids: Vec<String> = c
        .prepare("SELECT command_id FROM workflows ORDER BY intended_sequence")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(ids.len(), 2);
    let workflow = &ids[1];
    let op = read_operation::Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
    let initial = workflows::initial(&c, op.created_profile().unwrap(), workflow)
        .unwrap()
        .unwrap();
    assert_eq!(
        c.query_row(
            "SELECT count(*) FROM facts WHERE entity_id=?1 AND kind=?2",
            params![workflow, BINDING_KIND],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
    assert_eq!(c.query_row("SELECT count(*) FROM workflow_tasks WHERE workflow_id=?1 AND task_path LIKE '%.__map_%'",
        [workflow], |row| row.get::<_, i64>(0)).unwrap(), 0);
    audit_allocation_namespace(&c, &p, &initial, &std::collections::BTreeMap::new()).unwrap();
    op.finish(&c, Ok(())).unwrap();
    let image = || {
        let names = c
            .prepare("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")
            .unwrap()
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        names
            .into_iter()
            .map(|name| {
                let mut statement = c
                    .prepare(&format!("SELECT * FROM \"{}\"", name.replace('"', "\"\"")))
                    .unwrap();
                let columns = statement.column_count();
                let rows = statement
                    .query_map([], |row| {
                        (0..columns)
                            .map(|index| row.get::<_, rusqlite::types::Value>(index))
                            .collect::<Result<Vec<_>, _>>()
                    })
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap();
                (name, rows)
            })
            .collect::<Vec<_>>()
    };
    let baseline = image();
    let cut = publication::cut(&c).unwrap();
    let children: Vec<(String, i64, Vec<u8>)> = c.prepare("SELECT entity_key,valid_from,body FROM read_projection_versions WHERE projection_name='workflow-expansion-child' ORDER BY entity_key,valid_from")
        .unwrap().query_map([], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)))
        .unwrap().collect::<Result<_, _>>().unwrap();
    assert_eq!(children.len(), 2);
    c.execute_batch("SAVEPOINT foreign_projection_cross_row")
        .unwrap();
    // Preserve the exact negative fixture that exposed the retired shortcut:
    // both earlier child projections differed from native-valid facts, and the
    // false queries preempted the later syntax error. Facts stay untouched.
    for (key, sequence, bytes) in &children {
        let mut body = json::parse(bytes, p.limits).unwrap();
        assert_eq!(body["child"]["workflow_id"], ids[0]);
        body["child"]["task"]["configuration"] = object!({"cross_row_diagnostic":true});
        let raw = canonical(&body, &p).unwrap();
        assert_ne!(&raw, bytes);
        assert_eq!(c.execute("UPDATE read_projection_versions SET body=?1,body_digest=?2 WHERE projection_name='workflow-expansion-child' AND entity_key=?3 AND valid_from=?4",
            params![raw,identity::blob_digest(&raw),key,sequence]).unwrap(), 1);
    }
    let (slot_key, slot_sequence, slot): (String, i64, Vec<u8>) = c.query_row(
        "SELECT entity_key,valid_from,body FROM read_projection_versions WHERE projection_name='workflow-expansion-child-slot' ORDER BY entity_key,valid_from LIMIT 1",
        [], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?))).unwrap();
    assert_eq!(slot.last(), Some(&b'}'));
    let malformed = [
        slot[..slot.len() - 1].to_vec(),
        b",\"padding\":\"".to_vec(),
        vec![b'x'; 8192],
        b"\",\"late\":[0,]}".to_vec(),
    ]
    .concat();
    assert!(malformed.len() < p.limits.bytes);
    assert!(json::parse(&malformed, p.limits).is_err());
    assert_eq!(c.execute("UPDATE read_projection_versions SET body=?1,body_digest=?2 WHERE projection_name='workflow-expansion-child-slot' AND entity_key=?3 AND valid_from=?4",
        params![malformed,identity::blob_digest(&malformed),slot_key,slot_sequence]).unwrap(), 1);
    let corrupted = image();
    let writes = c.total_changes();
    eprintln!(
        "FOREIGN_CROSS_ROW_FIXTURE children={:?} slot_key={slot_key} slot_sequence={slot_sequence} malformed_bytes={} malformed_digest={}",
        children
            .iter()
            .map(|(key, seq, body)| (key, seq, body.len()))
            .collect::<Vec<_>>(),
        malformed.len(),
        identity::blob_digest(&malformed)
    );
    for owned in [false, true] {
        let run = |allowance: usize| {
            let op =
                read_operation::Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
            read_operation::step(&c, read_operation::remaining_work(&c) - allowance).unwrap();
            take_foreign_audit_rows();
            take_membership_gate_probe();
            let read =
                || audit_allocation_namespace(&c, &p, &initial, &std::collections::BTreeMap::new());
            let raw = if owned {
                with_owned_namespace_blobs(read)
            } else {
                read()
            };
            let remaining = read_operation::remaining_work(&c);
            let rows = take_foreign_audit_rows();
            let matches = take_membership_gate_probe().foreign_projection_matches;
            let latch = read_operation::step(&c, 0);
            let result = op.finish(&c, raw);
            (
                result,
                allowance - remaining,
                rows,
                matches,
                latch,
                remaining,
            )
        };
        let full = run(p.limits.nodes);
        eprintln!("FOREIGN_CROSS_ROW_FULL owned={owned} full_fallback={full:?}");
        assert_eq!(full.0, Err(Error("CORRUPT_STORE")));
        assert_eq!(full.2, (2, 3));
        assert_eq!(full.3, 0);
        let frontier = || {
            let mut low = 0;
            let mut high = p.limits.nodes;
            while high - low > 1 {
                let mid = low + (high - low) / 2;
                match run(mid).0 {
                    Err(Error("RESOURCE_LIMIT")) => low = mid,
                    Err(Error("CORRUPT_STORE")) => high = mid,
                    other => panic!("unexpected frontier result {other:?}"),
                }
            }
            high
        };
        let measured_frontier = frontier();
        // These are the independently executed original decoder frontiers in
        // foreign-projection-cross-row-01, not synthetic accounting targets.
        let original_frontier = if owned { 43_514 } else { 29_432 };
        assert_eq!(measured_frontier, original_frontier);
        assert_eq!(full.1, measured_frontier);
        for allowance in [
            0,
            1,
            measured_frontier - 1,
            measured_frontier,
            measured_frontier + 1,
        ] {
            let result = run(allowance);
            eprintln!(
                "FOREIGN_CROSS_ROW_FRONTIER owned={owned} allowance={allowance} full_fallback={result:?}"
            );
            if allowance < measured_frontier {
                assert_eq!(result.0, Err(Error("RESOURCE_LIMIT")));
                assert_eq!(result.4, Err(Error("RESOURCE_LIMIT")));
            } else {
                assert_eq!(result.0, Err(Error("CORRUPT_STORE")));
                assert_eq!(result.2, (2, 3));
                assert_eq!(result.4, Ok(()));
            }
            assert_eq!(result.3, 0);
        }
        eprintln!(
            "FOREIGN_CROSS_ROW_PRESERVED owned={owned} original_frontier={original_frontier} measured_frontier={measured_frontier}"
        );
    }
    assert_eq!(c.total_changes(), writes);
    assert_eq!(publication::cut(&c).unwrap(), cut);
    assert_eq!(
        image(),
        corrupted,
        "all typed logical tables unchanged by reads"
    );
    c.execute_batch(
        "ROLLBACK TO foreign_projection_cross_row; RELEASE foreign_projection_cross_row",
    )
    .unwrap();
    assert_eq!(image(), baseline, "all typed logical tables restored");
    assert_eq!(publication::cut(&c).unwrap(), cut);
    eprintln!(
        "FOREIGN_CROSS_ROW_ROLLBACK all_tables_restored=true reads_nonmutating=true error_priority_preserved=true"
    );
}

#[test]
fn optional_work_choice_never_refuses_or_renews_the_operation() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let c = Connection::open_in_memory().unwrap();
    assert!(!read_operation::work_available(&c, 0));
    let operation = read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
    let remaining = read_operation::remaining_work(&c);
    assert!(read_operation::work_available(&c, remaining));
    assert!(!read_operation::work_available(&c, remaining + 1));
    assert_eq!(read_operation::remaining_work(&c), remaining);
    read_operation::step(&c, remaining).unwrap();
    assert!(read_operation::work_available(&c, 0));
    assert!(!read_operation::work_available(&c, 1));
    assert_eq!(read_operation::step(&c, 1), Err(Error("RESOURCE_LIMIT")));
    assert!(!read_operation::work_available(&c, 0));
    assert_eq!(operation.finish(&c, Ok(())), Err(Error("RESOURCE_LIMIT")));
}

#[test]
#[ignore = "requires a private generation history with WF1 sealed and WF2 intended-only"]
fn foreign_seal_namespace_keeps_native_authentication_and_orphan_checks() {
    use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf};
    let input = PathBuf::from(std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap());
    let p = flow_model::profile::parse(
        &fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let parent =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../ownlogs/foreign-seal-controls");
    fs::create_dir_all(&parent).unwrap();
    for mode in [
        "positive",
        "record-digest",
        "fact-digest",
        "intent-digest",
        "missing-record",
        "own-orphan",
        "binding-projection-body",
        "binding-projection-digest",
        "binding-projection-closed",
        "binding-projection-tombstone",
        "binding-projection-version",
        "binding-projection-missing",
        "binding-projection-duplicate",
        "binding-fact-digest",
        "static-content-stale",
        "binding-tx-positive",
        "binding-tx-balanced-duplicate",
        "binding-tx-balanced-duplicate-primary-operation",
        "binding-primary-operation",
        "binding-tx-duplicate-before",
        "binding-tx-duplicate-after",
        "binding-tx-duplicate-low-version",
        "foreign-association-not-membership",
    ] {
        // Complete raw copy before any SQLite open. These are negative edits to
        // real writer history, never a positive native authority factory.
        let path = parent
            .canonicalize()
            .unwrap()
            .join(event_id("command").unwrap());
        fs::create_dir(&path).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
        for entry in fs::read_dir(&input).unwrap() {
            let entry = entry.unwrap();
            assert!(entry.file_type().unwrap().is_file());
            fs::copy(entry.path(), path.join(entry.file_name())).unwrap();
        }
        let reader = Snapshot::open(&path, &p).unwrap();
        let connection = Connection::open(path.join("metadata.sqlite")).unwrap();
        let c = &connection;
        let workflows: Vec<String> = c
            .prepare("SELECT command_id FROM workflows ORDER BY intended_sequence")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(workflows.len(), 2);
        let target_bindings: i64 = c
            .query_row(
                "SELECT count(*) FROM facts WHERE entity_id=?1 AND kind=?2",
                params![workflows[1], BINDING_KIND],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            target_bindings, 0,
            "fixture requires an intended-only second workflow; empty bindings cannot stand for its published seals"
        );
        let id: String = c.query_row("SELECT record_id FROM records WHERE domain='expansion' ORDER BY created_sequence LIMIT 1", [], |r| r.get(0)).unwrap();
        let bad = format!("sha256:{}", "f".repeat(64));
        if mode.starts_with("binding-") {
            let sequence: i64 = c
                .query_row(
                    "SELECT min(sequence) FROM facts WHERE kind=?1 AND entity_id=?2",
                    params![BINDING_KIND, workflows[0]],
                    |r| r.get(0),
                )
                .unwrap();
            let key: String = c.query_row(
                "SELECT entity_key FROM read_projection_versions WHERE valid_from=?1 AND entity_key GLOB 'declared-keyed-cohort-binding:*'",
                [sequence], |r| r.get(0),
            ).unwrap();
            match mode {
                "binding-tx-balanced-duplicate"
                | "binding-tx-balanced-duplicate-primary-operation"
                | "binding-tx-duplicate-before"
                | "binding-tx-duplicate-after"
                | "binding-tx-duplicate-low-version" => {
                    c.execute("DELETE FROM read_projection_versions WHERE entity_key GLOB ?1 AND entity_key!=?2", params![format!("declared-keyed-cohort-binding:{}:*", workflows[0]), key]).unwrap();
                    let (name, version) = match mode {
                        "binding-tx-duplicate-before" => ("aaa", "1"),
                        "binding-tx-duplicate-after" => ("zzz", "1"),
                        "binding-tx-duplicate-low-version" => ("metadata", "0"),
                        _ => ("metadata", "2"),
                    };
                    c.execute("INSERT INTO read_projection_versions SELECT ?2,?3,entity_key,valid_from,valid_to,tombstone,body,body_digest FROM read_projection_versions WHERE entity_key=?1", params![key, name, version]).unwrap();
                    let facts: i64 = c
                        .query_row(
                            "SELECT count(*) FROM facts WHERE entity_id=?1 AND kind=?2",
                            params![workflows[0], BINDING_KIND],
                            |r| r.get(0),
                        )
                        .unwrap();
                    let rows: i64 = c.query_row("SELECT count(*) FROM read_projection_versions WHERE entity_key GLOB ?1", [format!("declared-keyed-cohort-binding:{}:*", workflows[0])], |r| r.get(0)).unwrap();
                    assert_eq!(
                        rows, facts,
                        "balanced corruption must pass the earlier cardinality gate"
                    );
                    assert_eq!(
                        c.query_row(
                            "SELECT count(*) FROM read_projection_versions WHERE entity_key=?1",
                            [&key],
                            |r| r.get::<_, i64>(0)
                        )
                        .unwrap(),
                        2
                    );
                }
                "binding-primary-operation" | "binding-tx-positive" => {}
                "binding-projection-body" => {
                    c.execute(
                        "UPDATE read_projection_versions SET body=x'7b7d' WHERE entity_key=?1",
                        [&key],
                    )
                    .unwrap();
                }
                "binding-projection-digest" => {
                    c.execute(
                        "UPDATE read_projection_versions SET body_digest=?2 WHERE entity_key=?1",
                        params![key, bad],
                    )
                    .unwrap();
                }
                "binding-projection-closed" => {
                    c.execute("UPDATE read_projection_versions SET valid_to=valid_from+1 WHERE entity_key=?1", [&key]).unwrap();
                }
                "binding-projection-tombstone" => {
                    c.execute(
                        "UPDATE read_projection_versions SET tombstone=1 WHERE entity_key=?1",
                        [&key],
                    )
                    .unwrap();
                }
                "binding-projection-version" => {
                    c.execute("UPDATE read_projection_versions SET projection_version='2' WHERE entity_key=?1", [&key]).unwrap();
                }
                "binding-projection-missing" => {
                    c.execute(
                        "DELETE FROM read_projection_versions WHERE entity_key=?1",
                        [&key],
                    )
                    .unwrap();
                }
                "binding-projection-duplicate" => {
                    c.execute("INSERT INTO read_projection_versions SELECT projection_name,'2',entity_key,valid_from,valid_to,tombstone,body,body_digest FROM read_projection_versions WHERE entity_key=?1", [&key]).unwrap();
                }
                "binding-fact-digest" => {
                    c.execute(
                        "UPDATE facts SET body_digest=?2 WHERE sequence=?1",
                        params![sequence, bad],
                    )
                    .unwrap();
                }
                _ => unreachable!(),
            }
            if mode.ends_with("primary-operation") {
                let raw: Vec<u8> = c
                    .query_row(
                        "SELECT canonical_body FROM facts WHERE sequence=?1",
                        [sequence],
                        |r| r.get(0),
                    )
                    .unwrap();
                let body: Value = serde_json::from_slice(&raw).unwrap();
                c.execute(
                    "UPDATE intents SET operation='wrong_operation' WHERE intent_id=?1",
                    [body["seal_intent"].as_str().unwrap()],
                )
                .unwrap();
            }
        }
        match mode {
            "foreign-association-not-membership" => {
                // Negative-only edits to genuine native bytes. Keep both
                // primary copies canonical and mutually equal, but redirect the
                // first primary receipt to the other seal of this workflow.
                // A foreign audit authenticates these copies, not membership.
                let replacement: String = c.query_row("SELECT record_id FROM records WHERE domain='expansion' ORDER BY created_sequence DESC LIMIT 1", [], |r| r.get(0)).unwrap();
                assert_ne!(replacement, id);
                let (sequence, intent, raw): (i64, String, Vec<u8>) = c.query_row("SELECT sequence,entity_id,canonical_body FROM facts WHERE kind=?1 ORDER BY sequence LIMIT 1", [KIND], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap();
                let mut body: Value = serde_json::from_slice(&raw).unwrap();
                assert_eq!(body["record_id"], id);
                body["record_id"] = replacement.clone().into();
                let encoded = canonical(&body, &p).unwrap();
                let digest = identity::blob_digest(&encoded);
                c.execute(
                    "UPDATE facts SET canonical_body=?2,body_digest=?3 WHERE sequence=?1",
                    params![sequence, encoded, digest],
                )
                .unwrap();
                let request = context_request_digest(OPERATION, &replacement, &p).unwrap();
                c.execute("UPDATE intents SET request_digest=?2,receipt_body=?3,receipt_digest=?4 WHERE intent_id=?1", params![intent, request, encoded, digest]).unwrap();
                // All three physical-row cardinalities are still two. This
                // cannot replace fresh, injective binding authentication.
                let counts: (i64, i64, i64) = c.query_row("SELECT (SELECT count(*) FROM records WHERE domain='expansion'),(SELECT count(*) FROM facts WHERE kind=?1),(SELECT count(*) FROM intents WHERE operation=?2)", params![KIND, OPERATION], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap();
                assert_eq!(counts, (2, 2, 2));
            }
            "record-digest" => {
                c.execute(
                    "UPDATE records SET body_digest=?1 WHERE record_id=?2",
                    params![bad, id],
                )
                .unwrap();
            }
            "fact-digest" => {
                c.execute(
                    "UPDATE facts SET body_digest=?1 WHERE kind=?2",
                    params![bad, KIND],
                )
                .unwrap();
            }
            "intent-digest" => {
                c.execute(
                    "UPDATE intents SET receipt_digest=?1 WHERE operation=?2",
                    params![bad, OPERATION],
                )
                .unwrap();
            }
            "missing-record" => {
                c.execute("DELETE FROM records WHERE record_id=?1", [&id])
                    .unwrap();
            }
            _ => {}
        }
        if mode.starts_with("binding-tx-") {
            c.execute_batch("BEGIN IMMEDIATE").unwrap();
        }
        let operation = read_operation::Operation::begin_at_root(
            c,
            &p,
            &reader._root,
            std::time::Instant::now(),
        )
        .unwrap();
        let workflow = if mode == "own-orphan" || mode.starts_with("binding-") {
            &workflows[0]
        } else {
            &workflows[1]
        };
        let initial = workflows::initial(c, &p, workflow).unwrap().unwrap();
        let origin = read_operation::CohortOrigin::capture(c, &p, &reader._root).unwrap();
        let result = if mode.starts_with("binding-") {
            binding_metadata(c, &p, &initial).map(|_| None)
        } else {
            audit_seal_namespace(c, &p, &initial, &[], None)
        };
        if mode == "positive"
            || mode == "static-content-stale"
            || mode == "binding-tx-positive"
            || mode == "foreign-association-not-membership"
        {
            let foreign = result.unwrap();
            origin.check(c).unwrap();
            if mode == "foreign-association-not-membership" {
                let foreign = foreign.as_ref().unwrap();
                assert_eq!(foreign["command"]["command_id"], workflows[0]);
                assert_eq!(
                    binding_metadata(c, &p, foreign).err().unwrap().0,
                    "CORRUPT_STORE"
                );
            }
            if mode == "static-content-stale" {
                let foreign = foreign.unwrap();
                let owner = foreign.generation_profile_owner(c).unwrap().unwrap();
                let last: String = c.query_row(
                    "SELECT record_id FROM records WHERE domain='expansion' ORDER BY created_sequence DESC LIMIT 1",
                    [], |r| r.get(0),
                ).unwrap();
                let content = foreign
                    .static_seal_content(c, &owner, &last)
                    .unwrap()
                    .unwrap();
                let (record, _, _, contract, bytes) =
                    seal_record_parts(c, &owner, &last, Some(&foreign), None).unwrap();
                assert!(std::ptr::eq(&*record, &*content.record));
                assert!(std::sync::Arc::ptr_eq(
                    &contract.unwrap(),
                    &content.contract
                ));
                assert_eq!(bytes, content.payload_bytes);
                assert!(
                    foreign
                        .static_seal_content(c, &owner, &id)
                        .unwrap()
                        .is_none()
                );
                c.execute_batch("SAVEPOINT static_content; UPDATE workspace_header SET last_sequence=last_sequence WHERE singleton=1; ROLLBACK TO static_content; RELEASE static_content;").unwrap();
                assert!(
                    foreign
                        .static_seal_content(c, &owner, &last)
                        .unwrap()
                        .is_none()
                );
                c.execute(
                    "UPDATE records SET body_digest=?2 WHERE record_id=?1",
                    params![last, bad],
                )
                .unwrap();
                assert_eq!(
                    seal_record_parts(c, &owner, &last, Some(&foreign), None)
                        .err()
                        .unwrap()
                        .0,
                    "CORRUPT_STORE"
                );
            }
        } else {
            let error = result.unwrap_err();
            assert_ne!(
                error.0, "RESOURCE_LIMIT",
                "{mode} did not reach native validation"
            );
            if mode == "binding-primary-operation" {
                assert_eq!(error.0, "INTENT_COLLISION", "{mode}");
            } else if mode != "missing-record" {
                assert_eq!(error.0, "CORRUPT_STORE", "{mode}");
            }
        }
        operation.finish(c, Ok(())).unwrap();
        if mode.starts_with("binding-tx-") {
            c.execute_batch("ROLLBACK").unwrap();
        }
        if mode == "positive" {
            let operation = read_operation::Operation::begin_at_root(
                c,
                &p,
                &reader._root,
                std::time::Instant::now(),
            )
            .unwrap();
            let (initial, _guard) =
                load_workflow_context(c, &p, &reader._root, &workflows[0]).unwrap();
            let held = context(c, &p, &workflows[0]).unwrap().unwrap();
            let profile = held.profile_owner(c).unwrap();
            for metadata in held.bindings.iter() {
                let members = metadata.record["payload"]["templates"].as_array().unwrap();
                for (index, member) in members.iter().enumerate() {
                    let path = member["task_path"].as_str().unwrap();
                    let before = read_operation::remaining_work(c);
                    let viewed = held.template_binding(c, &profile, path).unwrap().unwrap();
                    let viewed_work = before - read_operation::remaining_work(c);
                    let before = read_operation::remaining_work(c);
                    let owned =
                        with_owned_template_members(|| held.template_binding(c, &profile, path))
                            .unwrap()
                            .unwrap();
                    let owned_work = before - read_operation::remaining_work(c);
                    assert_eq!(viewed.member().unwrap(), owned.member().unwrap());
                    assert!(std::ptr::eq(viewed.member().unwrap(), member));
                    assert!(!std::ptr::eq(owned.member().unwrap(), member));
                    let length = canonical(member, &profile).unwrap().len();
                    assert_eq!(
                        owned_work - viewed_work,
                        length - std::mem::size_of::<TemplateBinding>()
                    );
                    // The binding retains the exact owner after its source handle
                    // drops. Checked indexing cannot spill into another record.
                    let record = metadata.record.clone();
                    let retained =
                        TemplateBinding::record_member(record.clone(), index, metadata.sequence)
                            .unwrap();
                    drop(record);
                    assert_eq!(retained.member().unwrap(), member);
                    assert!(
                        TemplateBinding::record_member(
                            metadata.record.clone(),
                            members.len(),
                            metadata.sequence
                        )
                        .is_err()
                    );
                    assert!(
                        TemplateBinding::record_member(
                            metadata.record.clone(),
                            usize::MAX,
                            metadata.sequence
                        )
                        .is_err()
                    );
                    println!(
                        "TEMPLATE_MEMBER_DIRECT bytes={length} fixed={} saved={}",
                        std::mem::size_of::<TemplateBinding>(),
                        owned_work - viewed_work
                    );
                }
            }
            // Reach the exact live context origin with a same-ID offer whose
            // current canonical limits differ; no earlier reader gate intervenes.
            for field in 0..4 {
                let mut offered = (*profile).clone();
                match field {
                    0 => offered.limits.bytes -= 1,
                    1 => offered.limits.nodes -= 1,
                    2 => offered.limits.depth -= 1,
                    _ => offered.limits.integer_digits -= 1,
                }
                assert_eq!(offered.profile_id, profile.profile_id);
                assert_eq!(
                    context(c, &offered, &workflows[0]).err(),
                    Some(Error("PROFILE_CONFLICT"))
                );
            }
            let expected: std::collections::BTreeSet<_> = held
                .bindings
                .iter()
                .flat_map(|binding| binding.record["payload"]["templates"].as_array().unwrap())
                .map(|member| member["command_id"].as_str().unwrap())
                .collect();
            assert_eq!(expected.len(), 2);
            for id in initial["task_commands"].as_object().unwrap().values() {
                let id = id.as_str().unwrap();
                assert_eq!(
                    template_is_bound(c, &profile, &initial, id).unwrap(),
                    expected.contains(id)
                );
            }
            // Mutation must invalidate even a same-cut positive/negative carrier.
            c.execute(
                "UPDATE workspace_header SET last_sequence=last_sequence WHERE singleton=1",
                [],
            )
            .unwrap();
            assert!(context(c, &profile, &workflows[0]).unwrap().is_none());
            operation.finish(c, Ok(())).unwrap();
        }
    }
}

fn fixture() -> (OperationalProfile, std::path::PathBuf) {
    use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf};
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let source = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/store/workflow-members-one-reuse-meter-v2");
    let manifest: Value =
        serde_json::from_slice(&fs::read(source.join("manifest.json")).unwrap()).unwrap();
    let fixtures =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../ownlogs/cohort-scope-fixtures");
    fs::create_dir_all(&fixtures).unwrap();
    let path = fixtures
        .canonicalize()
        .unwrap()
        .join(event_id("command").unwrap());
    fs::create_dir(&path).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
    for (name, metadata) in manifest["files"].as_object().unwrap() {
        assert!(!name.contains('/') && !name.contains(".."));
        let bytes = fs::read(source.join(name)).unwrap();
        assert_eq!(
            identity::blob_digest(&bytes),
            format!("sha256:{}", metadata["sha256"].as_str().unwrap())
        );
        assert_eq!(bytes.len() as u64, metadata["size_bytes"].as_u64().unwrap());
        fs::write(path.join(name), bytes).unwrap();
        fs::set_permissions(path.join(name), fs::Permissions::from_mode(0o600)).unwrap();
    }
    (p, path)
}

#[test]
fn author_scope_nesting_restores_same_workflow_history_and_cross_workflow_on_all_exits() {
    let (p, path) = fixture();
    let store = Store::open(&path, &p).unwrap();
    let c = &store.connection;
    let op = read_operation::Operation::begin(c, &p, std::time::Instant::now()).unwrap();
    let ids: Vec<String> = c
        .prepare("SELECT command_id FROM workflows ORDER BY intended_sequence")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert!(ids.len() >= 2);
    let a = workflows::initial(c, &p, &ids[0]).unwrap().unwrap();
    let b = workflows::initial(c, &p, ids.last().unwrap())
        .unwrap()
        .unwrap();
    let cut = publication::cut(c).unwrap();
    let current = make_context(
        c,
        &p,
        &store.root,
        &a,
        ContextEvidence {
            operation_cut: cut,
            evidence_cut: cut,
            bindings: BindingPrefix::new(Vec::new()),
            children: &[],
            candidates: &[],
        },
    )
    .unwrap();
    let historical = make_context(
        c,
        &p,
        &store.root,
        &a,
        ContextEvidence {
            operation_cut: cut,
            evidence_cut: cut - 1,
            bindings: BindingPrefix::new(Vec::new()),
            children: &[],
            candidates: &[],
        },
    )
    .unwrap();
    let cross = make_context(
        c,
        &p,
        &store.root,
        &b,
        ContextEvidence {
            operation_cut: cut,
            evidence_cut: cut,
            bindings: BindingPrefix::new(Vec::new()),
            children: &[],
            candidates: &[],
        },
    )
    .unwrap();
    let guard = read_operation::enter_cohort_context(c, std::sync::Arc::clone(&current)).unwrap();
    read_operation::with_cohort_context(c, historical, || {
        assert_eq!(context(c, &p, &ids[0])?.unwrap().evidence_cut, cut - 1);
        Ok(())
    })
    .unwrap();
    assert!(std::sync::Arc::ptr_eq(
        &context(c, &p, &ids[0]).unwrap().unwrap(),
        &current
    ));
    let failure = read_operation::with_cohort_context(c, std::sync::Arc::clone(&cross), || {
        assert!(context(c, &p, &ids[0])?.is_none());
        assert!(context(c, &p, ids.last().unwrap())?.is_some());
        Err::<(), _>(Error("AUTHOR_SCOPE_ERROR"))
    });
    assert_eq!(failure, Err(Error("AUTHOR_SCOPE_ERROR")));
    assert!(std::sync::Arc::ptr_eq(
        &context(c, &p, &ids[0]).unwrap().unwrap(),
        &current
    ));
    let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = read_operation::with_cohort_context(c, cross, || -> Result<(), Error> {
            panic!("AUTHOR scope unwind")
        });
    }));
    assert!(unwind.is_err());
    assert!(std::sync::Arc::ptr_eq(
        &context(c, &p, &ids[0]).unwrap().unwrap(),
        &current
    ));
    drop(guard);
    assert!(read_operation::cohort_context(c).unwrap().is_none());
    op.finish(c, Ok(())).unwrap();
    let next = read_operation::Operation::begin(c, &p, std::time::Instant::now()).unwrap();
    assert_eq!(
        read_operation::enter_cohort_context(c, current)
            .err()
            .map(|e| e.0),
        Some("INVALID_READ_OPERATION")
    );
    next.finish(c, Ok(())).unwrap();
}

#[test]
fn author_same_cut_corruption_invalidates_context_and_cannot_reinstall_held_scope() {
    let (p, path) = fixture();
    let store = Store::open(&path, &p).unwrap();
    let c = &store.connection;
    let tree = object!({"a":[{"b":"text"}],"c":{}});
    let retained = candidate_copy_bytes(c, &p, &tree, 1).unwrap();
    assert!(retained > canonical(&tree, &p).unwrap().len() + std::mem::size_of::<Value>());
    assert_eq!(
        candidate_copy_bytes(c, &p, &tree, p.limits.depth + 1),
        Err(Error("RESOURCE_LIMIT"))
    );
    let op = read_operation::Operation::begin(c, &p, std::time::Instant::now()).unwrap();
    let id: String = c
        .query_row(
            "SELECT command_id FROM workflows ORDER BY intended_sequence LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let initial = workflows::initial(c, &p, &id).unwrap().unwrap();
    let cut = publication::cut(c).unwrap();
    let current = make_context(
        c,
        &p,
        &store.root,
        &initial,
        ContextEvidence {
            operation_cut: cut,
            evidence_cut: cut,
            bindings: BindingPrefix::new(Vec::new()),
            children: &[],
            candidates: &[],
        },
    )
    .unwrap();
    let guard = read_operation::enter_cohort_context(c, std::sync::Arc::clone(&current)).unwrap();
    assert!(context(c, &p, &id).unwrap().is_some());
    c.execute(
        "UPDATE workspace_header SET last_sequence=last_sequence WHERE singleton=1",
        [],
    )
    .unwrap();
    assert_eq!(publication::cut(c).unwrap(), cut);
    assert!(context(c, &p, &id).unwrap().is_none());
    assert_eq!(
        read_operation::enter_cohort_context(c, current)
            .err()
            .map(|e| e.0),
        Some("CORRUPT_STORE")
    );
    drop(guard);
    op.finish(c, Ok(())).unwrap();
}
#[test]
fn pure_digest_rows_identity_binds_values_order_count_and_not_page_copies() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux-dx008.json"),
        true,
    )
    .unwrap();
    let prepare = |rows: &[Value]| {
        let mut draft = crate::expansion_spool::KeyedRowsDraft::new(&p, &["chunk".into()]).unwrap();
        if !rows.is_empty() {
            draft.append_page(rows).unwrap();
        }
        draft.finish().unwrap()
    };
    let first = object!({"key":"one","inputs":{"chunk":{"tag":"text","value":"one"}}});
    let changed = object!({"key":"one","inputs":{"chunk":{"tag":"text","value":"two"}}});
    let second = object!({"key":"two","inputs":{"chunk":{"tag":"text","value":"two"}}});
    let a = prepare(&[first.clone()]);
    let b = prepare(&[changed]);
    assert_eq!(a.summary().key_set_digest, b.summary().key_set_digest);
    assert_eq!(a.summary().order_digest, b.summary().order_digest);
    assert_ne!(a.summary().rows_digest, b.summary().rows_digest);
    let ab = prepare(&[first.clone(), second.clone()]);
    let ba = prepare(&[second, first]);
    assert_eq!(ab.summary().key_set_digest, ba.summary().key_set_digest);
    assert_ne!(ab.summary().rows_digest, ba.summary().rows_digest);
    assert_ne!(a.summary().rows_digest, ab.summary().rows_digest);
    assert_ne!(a.summary().rows_digest, prepare(&[]).summary().rows_digest);
    let before = a.summary().rows_digest.clone();
    let mut copied = a.page(0, 1).unwrap()[0].value().clone();
    copied["inputs"]["chunk"]["value"] = object!("copied-page-only");
    assert_eq!(a.summary().rows_digest, before);
    assert_ne!(a.page(0, 1).unwrap()[0].value(), &copied);
}

#[test]
fn pure_loan_does_not_grow_ordinary_inventory_layout() {
    #[allow(dead_code)]
    struct OriginalInventory {
        definition_id: Value,
        workflow_id: Value,
        profile: std::sync::Arc<OperationalProfile>,
        templates: Vec<(flow_model::expansion_template::KeyedTemplate, u64)>,
        row_bytes: u64,
    }
    assert_eq!(
        std::mem::size_of::<CandidateInventory>(),
        std::mem::size_of::<OriginalInventory>()
    );
    assert_eq!(
        std::mem::align_of::<CandidateInventory>(),
        std::mem::align_of::<OriginalInventory>()
    );
    assert!(digest_loan_fixed_bytes() < 32 * 1024);
    assert_eq!(DIGEST_LOAN_WORK, 1088);
}

#[test]
#[ignore = "fresh private native-history-1; explicit lexical pure loan native controls, not combined/pair qualification"]
fn pure_completion_loan_reaches_fresh_foreign_raw_comparison() {
    use std::time::Instant;
    let path = std::path::PathBuf::from(std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap());
    let p = flow_model::profile::parse(
        &std::fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    assert_eq!(p.limit("parser_work").unwrap(), 200_000);
    let root = Root::open(&path, false).unwrap();
    let _owner = Owner::acquire(&root, false).unwrap();
    let _content = ContentGuard::shared(&root, false).unwrap();
    let c = sqlite::connect(&root.sqlite_path().unwrap(), &p, true, false).unwrap();
    sqlite::validate_schema(&c).unwrap();
    check_header(&c, &header(&root, &p).unwrap().unwrap(), &p).unwrap();
    let workflows = c
        .prepare("SELECT command_id FROM workflows ORDER BY intended_sequence")
        .unwrap()
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(workflows.len(), 2);
    let cut = publication::cut(&c).unwrap();
    assert_eq!(cut, 107);
    let image = || {
        let tables = c
            .prepare("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")
            .unwrap()
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        tables
            .into_iter()
            .map(|name| {
                let mut statement = c
                    .prepare(&format!("SELECT * FROM \"{}\"", name.replace('"', "\"\"")))
                    .unwrap();
                let columns = statement.column_count();
                let rows = statement
                    .query_map([], |row| {
                        (0..columns)
                            .map(|column| row.get::<_, rusqlite::types::Value>(column))
                            .collect::<Result<Vec<_>, _>>()
                    })
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap();
                (name, rows)
            })
            .collect::<Vec<_>>()
    };
    let original_image = image();
    for corrupt in [false, true] {
        c.execute_batch("SAVEPOINT pure_loan_fixture").unwrap();
        if corrupt {
            let (sequence, raw): (i64, Vec<u8>) = c.query_row("SELECT sequence,canonical_body FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_ALLOCATED' AND json_extract(canonical_body,'$.child.workflow_id')=?1 ORDER BY sequence LIMIT 1", [&workflows[0]], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
            let mut body = json::parse(&raw, p.limits).unwrap();
            body["child"]["task"]["configuration"] = object!({"raw_candidate_control":true});
            for (at, projection) in [
                (sequence, "workflow-expansion-child"),
                (sequence + 1, "workflow-expansion-child-slot"),
            ] {
                body["committed_sequence"] = at.to_string().into();
                let raw = canonical(&body, &p).unwrap();
                let digest = identity::blob_digest(&raw);
                assert_eq!(
                    c.execute(
                        "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3",
                        params![raw, digest, at]
                    )
                    .unwrap(),
                    1
                );
                assert_eq!(c.execute("UPDATE read_projection_versions SET body=?1,body_digest=?2 WHERE projection_name=?3 AND valid_from=?4", params![raw,digest,projection,at]).unwrap(), 1);
            }
        }
        let changes = c.total_changes();
        let before_read = image();
        let mut observations = Vec::new();
        for lane in ["view", "owned", "loan"] {
            let run = || {
                let operation =
                    read_operation::Operation::begin_at_root(&c, &p, &root, Instant::now())
                        .unwrap();
                let profile = operation.created_profile().unwrap();
                let initial = workflows::initial(&c, profile, &workflows[1])
                    .unwrap()
                    .unwrap();
                let (guard, mut loan) = if lane == "loan" {
                    enter_initial_dependency_capture(&c, profile, &initial).unwrap()
                } else {
                    (
                        enter_initial_dependency(&c, profile, &initial).unwrap(),
                        None,
                    )
                };
                if lane == "loan" {
                    assert!(
                        loan.is_some(),
                        "full current prefix must export a real pure owner"
                    );
                }
                let dependency_work = 200_000 - read_operation::remaining_work(&c);
                let context = read_operation::cohort_context(&c).unwrap().unwrap();
                let foreign = context.foreign_initial().unwrap().clone();
                let profile_owner = context.profile_owner(&c).unwrap();
                let profile = &*profile_owner;
                if lane == "loan" && !corrupt {
                    let offered = loan.as_ref().unwrap();
                    let definition = &foreign["construction"]["definition"];
                    assert!(offered.owners_match(&c, definition, profile));
                    let equal_definition = definition.clone();
                    let equal_profile = profile.clone();
                    assert!(!offered.owners_match(&c, &equal_definition, profile));
                    assert!(!offered.owners_match(&c, definition, &equal_profile));
                    assert!(!offered.owners_match(&c, &foreign["records"]["run"], profile));
                }
                let source_work = 200_000 - read_operation::remaining_work(&c);
                drop(context);
                drop(guard);
                super::super::take_raw_candidate_comparisons();
                super::super::take_digest_loan_hits();
                let result = enter_initial_dependency_with_pure(
                    &c,
                    profile,
                    &foreign,
                    Some(&initial),
                    &mut loan,
                );
                assert!(loan.is_none(), "the constructor consumes the single offer");
                let remaining = read_operation::remaining_work(&c);
                let result = operation.finish(&c, result.map(drop));
                let raw = super::super::take_raw_candidate_comparisons();
                let borrowed = super::super::take_digest_loan_hits();
                eprintln!(
                    "PURE_LOAN_NATIVE corrupt={corrupt} lane={lane} source_work={source_work} total_work={} result={result:?} raw={raw:?} borrowed={borrowed:?}",
                    200_000 - remaining
                );
                if lane == "loan" {
                    assert_eq!(borrowed, 1, "the hash loan must be exercised");
                    assert!(
                        raw[1][usize::from(corrupt)] > 0,
                        "fresh ordinary Model view must compare against independent FOREIGN RAW"
                    );
                }
                if corrupt {
                    assert_eq!(result, Err(Error("CORRUPT_STORE")));
                }
                assert_eq!(c.total_changes(), changes);
                assert_eq!(publication::cut(&c).unwrap(), cut);
                assert_eq!(
                    image(),
                    before_read,
                    "every typed table remains unchanged by the native read"
                );
                (result, 200_000 - remaining, raw, borrowed, dependency_work)
            };
            let result = if lane == "owned" {
                super::super::with_owned_seal_candidates(run)
            } else {
                run()
            };
            observations.push(result);
        }
        assert_eq!(observations[0].0, observations[2].0);
        assert!(
            observations[2].1 < observations[0].1,
            "remove real operations, no fake differential debit"
        );
        assert!(observations[0].2[1][usize::from(corrupt)] > 0);
        assert!(observations[1].2[0][usize::from(corrupt)] > 0);
        if !corrupt {
            let frontier = observations[0].4;
            for allowance in [frontier - 1, frontier, frontier + 1] {
                let operation =
                    read_operation::Operation::begin_at_root(&c, &p, &root, Instant::now())
                        .unwrap();
                read_operation::step(&c, read_operation::remaining_work(&c) - allowance).unwrap();
                let profile = operation.created_profile().unwrap();
                super::super::take_raw_candidate_comparisons();
                let result = (|| {
                    let initial = workflows::initial(&c, profile, &workflows[1])?
                        .ok_or(Error("CORRUPT_STORE"))?;
                    let (guard, loan) = enter_initial_dependency_capture(&c, profile, &initial)?;
                    drop(guard);
                    Ok(loan.is_some())
                })();
                let result = operation.finish(&c, result);
                let raw = super::super::take_raw_candidate_comparisons();
                eprintln!(
                    "PURE_LOAN_SOURCE_FRONTIER old={frontier} allowance={allowance} exported={result:?} raw={raw:?}"
                );
                assert!(
                    raw[1][0] > 0,
                    "late failure follows the actual source RAW candidate comparison"
                );
                if allowance < frontier {
                    assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
                } else {
                    assert_eq!(result, Ok(true));
                }
                assert_eq!(image(), before_read);
            }
        }
        if corrupt {
            // Locate thresholds ONLY from the genuine old full-operation lanes.
            // No search/calibration of the new lane, no fake debit or renewal.
            for (old_lane, frontier) in [("view", observations[0].1), ("owned", observations[1].1)]
            {
                for allowance in [
                    0,
                    1,
                    frontier / 3,
                    frontier / 2,
                    frontier - 1,
                    frontier,
                    frontier + 1,
                ] {
                    for lane in [old_lane, "loan"] {
                        let run = || {
                            let operation = read_operation::Operation::begin_at_root(
                                &c,
                                &p,
                                &root,
                                Instant::now(),
                            )
                            .unwrap();
                            let available = read_operation::remaining_work(&c);
                            read_operation::step(&c, available - allowance).unwrap();
                            let profile = operation.created_profile().unwrap();
                            super::super::take_raw_candidate_comparisons();
                            super::super::take_digest_loan_hits();
                            let result = (|| {
                                let initial = workflows::initial(&c, profile, &workflows[1])?
                                    .ok_or(Error("CORRUPT_STORE"))?;
                                let (guard, mut loan) = if lane == "loan" {
                                    enter_initial_dependency_capture(&c, profile, &initial)?
                                } else {
                                    (enter_initial_dependency(&c, profile, &initial)?, None)
                                };
                                let context = read_operation::cohort_context(&c)?
                                    .ok_or(Error("CORRUPT_STORE"))?;
                                let foreign = context
                                    .foreign_initial()
                                    .ok_or(Error("CORRUPT_STORE"))?
                                    .clone();
                                let profile_owner = context.profile_owner(&c)?;
                                drop(context);
                                drop(guard);
                                enter_initial_dependency_with_pure(
                                    &c,
                                    &profile_owner,
                                    &foreign,
                                    Some(&initial),
                                    &mut loan,
                                )
                                .map(drop)
                            })();
                            if result == Err(Error("RESOURCE_LIMIT")) {
                                assert_eq!(
                                    read_operation::step(&c, 0),
                                    Err(Error("RESOURCE_LIMIT")),
                                    "no allowance renewal after a failed debit"
                                );
                            }
                            let result = operation.finish(&c, result);
                            let raw = super::super::take_raw_candidate_comparisons();
                            let borrowed = super::super::take_digest_loan_hits();
                            eprintln!(
                                "PURE_LOAN_FRONTIER baseline={old_lane} frontier={frontier} lane={lane} allowance={allowance} result={result:?} raw={raw:?} borrowed={borrowed:?}"
                            );
                            assert!(matches!(
                                result,
                                Err(Error("RESOURCE_LIMIT" | "CORRUPT_STORE"))
                            ));
                            if allowance >= frontier {
                                assert_eq!(
                                    result,
                                    Err(Error("CORRUPT_STORE")),
                                    "new work cannot preempt the old native error"
                                );
                            } else if lane == old_lane {
                                assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
                            }
                            assert_eq!(c.total_changes(), changes);
                            assert_eq!(publication::cut(&c).unwrap(), cut);
                            assert_eq!(
                                image(),
                                before_read,
                                "frontier/latch refusals change no table"
                            );
                        };
                        if lane == "owned" {
                            super::super::with_owned_seal_candidates(run)
                        } else {
                            run()
                        }
                    }
                }
            }
        }
        c.execute_batch("ROLLBACK TO pure_loan_fixture; RELEASE pure_loan_fixture")
            .unwrap();
        assert_eq!(publication::cut(&c).unwrap(), cut);
        assert_eq!(
            image(),
            original_image,
            "rollback restores every typed table, including fixture damage"
        );
    }
}

#[test]
#[ignore = "fresh native-history-1; digest-only weak owner expiry and new-operation offers"]
fn pure_digest_loan_weak_owners_and_invocation() {
    let path = std::path::PathBuf::from(std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap());
    let p = flow_model::profile::parse(
        &std::fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let root = Root::open(&path, false).unwrap();
    let _owner = Owner::acquire(&root, false).unwrap();
    let _content = ContentGuard::shared(&root, false).unwrap();
    let c = sqlite::connect(&root.sqlite_path().unwrap(), &p, true, false).unwrap();
    let workflow: String = c
        .query_row(
            "SELECT command_id FROM workflows ORDER BY intended_sequence DESC LIMIT 1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let operation =
        read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now()).unwrap();
    let profile = operation.created_profile().unwrap();
    let initial = workflows::initial(&c, profile, &workflow).unwrap().unwrap();
    let (guard, loan) = enter_initial_dependency_capture(&c, profile, &initial).unwrap();
    let loan = loan.unwrap();
    let profile = read_operation::cohort_context(&c)
        .unwrap()
        .unwrap()
        .profile_owner(&c)
        .unwrap();
    drop(guard);
    assert!(loan.owners_match(&c, &initial["construction"]["definition"], &profile));
    let (loan, initial, profile) = operation.finish(&c, Ok((loan, initial, profile))).unwrap();
    let next =
        read_operation::Operation::begin_at_root(&c, &profile, &root, std::time::Instant::now())
            .unwrap();
    assert!(!loan.invocation.matches(&c));
    assert!(!loan.owners_match(&c, &initial["construction"]["definition"], &profile));
    next.finish(&c, Ok(())).unwrap();
    drop(initial);
    drop(profile);
    assert!(
        loan.owner.upgrade().is_none(),
        "weak metadata must not keep a construction tree alive"
    );
    assert!(
        loan.profile.upgrade().is_none(),
        "weak metadata must not keep a profile payload alive"
    );
}

#[test]
#[ignore = "fresh native-history-1; real prepared producer rows and independently finished changed-data scratch rows"]
fn pure_digest_loan_matches_only_fresh_computed_row_data() {
    let path = std::path::PathBuf::from(std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap());
    let p = flow_model::profile::parse(
        &std::fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let root = Root::open(&path, false).unwrap();
    let _owner = Owner::acquire(&root, false).unwrap();
    let _content = ContentGuard::shared(&root, false).unwrap();
    let c = sqlite::connect(&root.sqlite_path().unwrap(), &p, true, false).unwrap();
    let workflow: String = c
        .query_row(
            "SELECT command_id FROM workflows ORDER BY intended_sequence DESC LIMIT 1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let operation =
        read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now()).unwrap();
    let profile = operation.created_profile().unwrap();
    let initial = workflows::initial(&c, profile, &workflow).unwrap().unwrap();
    let (guard, loan) = enter_initial_dependency_capture(&c, profile, &initial).unwrap();
    let loan = loan.unwrap();
    let profile = read_operation::cohort_context(&c)
        .unwrap()
        .unwrap()
        .profile_owner(&c)
        .unwrap();
    let context = read_operation::cohort_context(&c).unwrap().unwrap();
    let member = &context.bindings.iter().next().unwrap().record["payload"]["templates"][0];
    let task_path = member["task_path"].as_str().unwrap();
    let discovery = discovery_publication::DiscoveryReader {
        connection: &c,
        profile: &profile,
        root: &root,
    }
    .read_prepared_with_producer(
        member["discovery_intent"].as_str().unwrap(),
        None,
        Some(&initial),
    )
    .unwrap()
    .unwrap();
    let names = discovery.prepared().input_names();
    let definition = &initial["construction"]["definition"];
    let plan = initial.generation_readiness(&c, &profile).unwrap().unwrap();
    let admitted =
        flow_model::expansion_template::ValidatedExpansionDefinition::from_generation(plan);
    let template = admitted
        .template_admitted(task_path, names, &mut |n| read_operation::step(&c, n))
        .unwrap();
    let count = discovery.prepared().summary().rows as u64;
    assert!(loan.matches(
        &c,
        definition,
        &profile,
        template.template(),
        discovery.prepared(),
        count
    ));
    assert!(!loan.matches(
        &c,
        definition,
        &profile,
        template.template(),
        discovery.prepared(),
        0
    ));
    assert!(!loan.matches(
        &c,
        definition,
        &profile,
        template.template(),
        discovery.prepared(),
        count + 1
    ));
    let mut rows = Vec::new();
    discovery
        .prepared()
        .visit_rows(&c, &root, &mut |row| {
            rows.push(row.clone());
            Ok(())
        })
        .unwrap();
    assert_eq!(rows.len(), 1);
    let prepare = |rows: &[Value]| {
        let mut draft = crate::expansion_spool::KeyedRowsDraft::new(&profile, names).unwrap();
        if !rows.is_empty() {
            draft.append_page(rows).unwrap();
        }
        draft.finish().unwrap()
    };
    let original = prepare(&rows);
    assert!(loan.computation_matches(
        template.template().contract_id(),
        &original.summary().rows_digest,
        1
    ));
    let mut changed = rows.clone();
    changed[0]["inputs"][&names[0]] = object!({"tag":"text","value":"changed-same-key"});
    let changed = prepare(&changed);
    assert_eq!(
        original.summary().key_set_digest,
        changed.summary().key_set_digest
    );
    assert!(!loan.computation_matches(
        template.template().contract_id(),
        &changed.summary().rows_digest,
        1
    ));
    let mut two = rows.clone();
    let mut second = rows[0].clone();
    second["key"] = object!("second-key");
    two.push(second);
    let two = prepare(&two);
    assert!(!loan.computation_matches(
        template.template().contract_id(),
        &two.summary().rows_digest,
        2
    ));
    assert!(!loan.computation_matches(
        template.template().contract_id(),
        &prepare(&[]).summary().rows_digest,
        0
    ));
    assert!(!loan.computation_matches("different-contract", &original.summary().rows_digest, 1));
    drop(context);
    drop(guard);
    operation.finish(&c, Ok(())).unwrap();
}
