//! Complete pre-copy work admission for the writer's selection-rejection body.
use super::*;

fn expected_body(
    p: &OperationalProfile,
    start: &Value,
    proof: &SelectionRejectionProof<'_>,
    sequence: i64,
) -> Value {
    // Independent of the production field tables/reservation implementation.
    let mut expected = object!({"command":start["command"],"request_digest":start["request_digest"],
        "source_status":"REJECTED","rejection_code":proof.code,"construction_id":proof.construction_id,
        "construction_sequence":proof.construction["committed_sequence"],"workflow":null,
        "execution":"NOT_STARTED","shutdown":"QUIESCENT","profile_id":p.profile_id,
        "incarnation":start["incarnation"],"owner_generation":start["owner_generation"],"committed_sequence":sequence.to_string()});
    if let Some(stage) = proof.stage {
        expected["refusal_stage"] = stage.into();
    }
    expected
}

#[test]
fn selection_rejection_body_reserves_generic_copy_cost_before_allocation_exact_short_zero() {
    let (p, path, manifest) = fixture();
    let mut store = Store::open(&path, &p).unwrap();
    let args =
        object!({"targets":[{"task_path":"missing","output_name":null}],"reuse_eligible":true});
    let (source, _, _) =
        prepare_live_source_construction(&mut store, &p, &manifest, "run", None, Some(&args));
    let c = &store.connection;
    let before = image(c);
    let writes = c.total_changes();
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    let start = initial(c, &p, source["command_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let sequence = state(c).unwrap()["last_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap()
        + 1;
    let mut proof =
        selection_rejection_proof(c, &p, &start, sequence, SelectionRejection::MissingTarget)
            .unwrap();
    operation.finish(c, Ok(())).unwrap();
    let mut measurements = Vec::new();
    for (code, stage) in [
        ("WORKFLOW_TARGET_NOT_FOUND", None),
        ("RESOURCE_LIMIT", Some("NATIVE_WORKFLOW_PREPARATION")),
        (
            "UNKNOWN_TASK_PARTITION_PATH",
            Some("ORIGINAL_SOURCE_PARTITION_SELECTION"),
        ),
    ] {
        // Only the first proof is natively derived here. The other two project
        // record layouts to test optional-stage copy accounting, not permission
        // to append a preparation/partition rejection. No candidate is written.
        proof.code = code;
        proof.stage = stage;
        for sequence in [0, 1, -1, 10, i64::MIN, i64::MAX] {
            let expected = expected_body(&p, &start, &proof, sequence);
            let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
            let budget = read_operation::remaining_work(c);
            read_operation::copy_value(c, &p, &expected, 0).unwrap();
            let required = budget - read_operation::remaining_work(c);
            operation.finish(c, Ok(())).unwrap();
            for allowed in [required, required - 1, 0] {
                let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
                let budget = read_operation::remaining_work(c);
                read_operation::step(c, budget - allowed).unwrap();
                take_selection_rejection_copies();
                let result = selection_rejection_body(c, &p, &start, sequence, &proof);
                assert_eq!(
                    operation.finish(c, result),
                    if allowed == required {
                        Ok(expected.clone())
                    } else {
                        Err(Error("RESOURCE_LIMIT"))
                    }
                );
                assert_eq!(
                    take_selection_rejection_copies(),
                    usize::from(allowed == required)
                );
                assert_eq!(c.total_changes(), writes);
                assert_eq!(image(c), before);
            }
            if sequence == 1 {
                measurements.push((code, required));
            }
        }
    }
    eprintln!(
        "selection_rejection_copy_work={measurements:?} exact_short_zero=true all_fields_reserved_before_clone=true layouts_only=true"
    );
}

#[test]
fn selection_rejection_body_preserves_caller_depth_before_any_clone() {
    let (p, path, manifest) = fixture();
    let mut store = Store::open(&path, &p).unwrap();
    let args = object!({"targets":[{"task_path":"missing","output_name":null}]});
    let (source, _, _) =
        prepare_live_source_construction(&mut store, &p, &manifest, "run", None, Some(&args));
    let c = &store.connection;
    let before = image(c);
    let writes = c.total_changes();
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    let start = initial(c, &p, source["command_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let sequence = state(c).unwrap()["last_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap()
        + 1;
    let proof =
        selection_rejection_proof(c, &p, &start, sequence, SelectionRejection::MissingTarget)
            .unwrap();
    operation.finish(c, Ok(())).unwrap();
    let expected = expected_body(&p, &start, &proof, sequence);
    for depth in [5, 4] {
        let mut bounded = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        bounded.limits.depth = depth;
        assert_eq!(
            identity::canonical(&expected, bounded.limits).is_ok(),
            depth == 5
        );
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        take_selection_rejection_copies();
        let result = selection_rejection_body(c, &bounded, &start, sequence, &proof);
        assert_eq!(
            operation.finish(c, result),
            if depth == 5 {
                Ok(expected.clone())
            } else {
                Err(Error("RESOURCE_LIMIT"))
            }
        );
        assert_eq!(take_selection_rejection_copies(), usize::from(depth == 5));
        assert_eq!(c.total_changes(), writes);
        assert_eq!(image(c), before);
    }
}

#[test]
fn rejection_writer_copy_refusal_rolls_back_before_clone_and_terminal_dml() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let (p, path, manifest) = fixture();
    let mut store = Store::open(&path, &p).unwrap();
    let args = object!({"targets":[{"task_path":"missing","output_name":null}]});
    let (source, _, _) =
        prepare_live_source_construction(&mut store, &p, &manifest, "run", None, Some(&args));
    let source_id = source["command_id"].as_str().unwrap();
    let operation =
        read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
    let start = initial(&store.connection, &p, source_id).unwrap().unwrap();
    let sequence = state(&store.connection).unwrap()["last_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap()
        + 1;
    let proof = selection_rejection_proof(
        &store.connection,
        &p,
        &start,
        sequence,
        SelectionRejection::MissingTarget,
    )
    .unwrap();
    let expected = expected_body(&p, &start, &proof, sequence);
    let work = read_operation::remaining_work(&store.connection);
    read_operation::copy_value(&store.connection, &p, &expected, 0).unwrap();
    let copy_work = work - read_operation::remaining_work(&store.connection);
    drop(proof);
    drop(start);
    operation.finish(&store.connection, Ok(())).unwrap();

    let hits = Arc::new(AtomicUsize::new(0));
    let observed = hits.clone();
    store
        .connection
        .update_hook(Some(
            move |_: rusqlite::hooks::Action, database: &str, table: &str, _: i64| {
                if database == "temp" && table == "rejection_write_probe" {
                    observed.fetch_add(1, Ordering::SeqCst);
                }
            },
        ))
        .unwrap();
    store.connection.execute_batch("CREATE TEMP TABLE rejection_write_probe (hit INTEGER); CREATE TEMP TRIGGER rejection_write_fault BEFORE INSERT ON facts WHEN NEW.kind='SOURCE_COMMAND_REJECTED' BEGIN INSERT INTO rejection_write_probe VALUES (1); SELECT RAISE(ABORT,'test rejection write fault'); END").unwrap();
    let before = image(&store.connection);
    take_rejection_copy_entry();
    take_selection_rejection_copies();
    let operation =
        read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
    let budget = read_operation::remaining_work(&store.connection);
    let result = store.reject_source_selection(source_id);
    let entry = take_rejection_copy_entry()
        .expect("writer must reach copy admission before the write fault");
    assert_eq!(
        operation.finish(&store.connection, result),
        Err(Error("STORAGE_IO"))
    );
    assert_eq!(take_selection_rejection_copies(), 1);
    assert_eq!(
        hits.load(Ordering::SeqCst),
        1,
        "must reach terminal fact INSERT"
    );
    assert_eq!(image(&store.connection), before);
    assert!(store.connection.is_autocommit());
    let before_copy_work = budget - entry;
    let one_short = before_copy_work + copy_work - 1;
    for allowed in [one_short, 0] {
        take_rejection_copy_entry();
        take_selection_rejection_copies();
        let operation =
            read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
        let budget = read_operation::remaining_work(&store.connection);
        read_operation::step(&store.connection, budget - allowed).unwrap();
        let writes = store.connection.total_changes();
        let result = store.reject_source_selection(source_id);
        assert_eq!(
            operation.finish(&store.connection, result),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(
            take_rejection_copy_entry(),
            if allowed == one_short {
                Some(copy_work - 1)
            } else {
                None
            }
        );
        assert_eq!(take_selection_rejection_copies(), 0);
        assert_eq!(
            hits.load(Ordering::SeqCst),
            1,
            "copy refusal must not reach terminal DML"
        );
        assert_eq!(store.connection.total_changes(), writes);
        assert_eq!(image(&store.connection), before);
        assert!(store.connection.is_autocommit());
        let terminal: Option<i64> = store
            .connection
            .query_row(
                "SELECT terminal_sequence FROM source_commands WHERE command_id=?1",
                [source_id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(terminal, None);
    }
    store
        .connection
        .update_hook(None::<fn(rusqlite::hooks::Action, &str, &str, i64)>)
        .unwrap();
    store
        .connection
        .execute_batch("DROP TRIGGER rejection_write_fault; DROP TABLE rejection_write_probe")
        .unwrap();
    take_selection_rejection_copies();
    let result = store.reject_source_selection(source_id).unwrap();
    assert_eq!(result, expected);
    assert_eq!(take_selection_rejection_copies(), 1);
    let after = image(&store.connection);
    let writes = store.connection.total_changes();
    assert_eq!(store.reject_source_selection(source_id).unwrap(), result);
    assert_eq!(take_selection_rejection_copies(), 0);
    assert_eq!(image(&store.connection), after);
    assert_eq!(store.connection.total_changes(), writes);
    assert_eq!(
        store
            .connection
            .query_row(
                "SELECT count(*) FROM facts WHERE entity_id=?1 AND kind='SOURCE_COMMAND_REJECTED'",
                [source_id],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
        1
    );
    drop(store);
    let reader = Snapshot::open(&path, &p).unwrap();
    let before = image(&reader.connection);
    assert_eq!(reader.replay_source_command(&source).unwrap(), Some(result));
    assert_eq!(reader.connection.total_changes(), 0);
    assert_eq!(image(&reader.connection), before);
    eprintln!(
        "rejection_writer_copy_rollback before_copy_work={before_copy_work} copy_work={copy_work} one_short_total={one_short} reached_fact_fault=true preclone_refusal=true rollback=true one_terminal_and_cold_replay=true synthetic_process_testimony=true total_write_commit_work=UNMEASURED"
    );
}

#[test]
#[ignore = "real writer command/history attribution; not profile, allocation or CPU calibration"]
fn diagnose_rejection_writer_command_and_history_costs() {
    let selected = std::env::var("RF_REJECTION_WRITER_DIAGNOSTIC_CASE").ok();
    let allowed: Vec<_> = [(1, 0), (1, 256), (8, 0)]
        .into_iter()
        .flat_map(|(targets, padding)| {
            [0, 64, 256]
                .into_iter()
                .map(move |history| format!("{targets}-{padding}-{history}"))
        })
        .collect();
    assert!(
        selected.as_ref().is_none_or(|case| allowed.contains(case)),
        "unknown diagnostic case"
    );
    let out = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .canonicalize()
        .unwrap()
        .join(format!(
            "rejection-writer-dimensions-{}",
            event_id("command").unwrap()
        ));
    fs::create_dir(&out).unwrap();
    fs::set_permissions(&out, fs::Permissions::from_mode(0o700)).unwrap();
    eprintln!("rejection_writer_dimensions_directory={}", out.display());
    let mut cases = Vec::new();
    for (targets, padding) in [(1, 0), (1, 256), (8, 0)] {
        for history in [0, 64, 256] {
            if selected
                .as_ref()
                .is_some_and(|case| case != &format!("{targets}-{padding}-{history}"))
            {
                continue;
            }
            let (p, path, manifest) = fixture();
            let mut store = Store::open(&path, &p).unwrap();
            for index in 0..history {
                let record = flow_model::asset::AssetPayload::parse(
                    "asset_key",
                    &object!({"namespace":"writer_diagnostic","path":[format!("h{index:04}")]}),
                    p.limits,
                )
                .unwrap()
                .record(p.limits)
                .unwrap();
                store
                    .register_asset_record(&store.stamp(), &event_id("command").unwrap(), &record)
                    .unwrap();
            }
            let selections: Vec<_> = (0..targets)
                .map(|index| object!({"task_path":format!("missing{index:03}{}", "x".repeat(padding)),"output_name":null}))
                .collect();
            let args = object!({"targets":selections});
            let (source, _, _) = prepare_live_source_construction(
                &mut store,
                &p,
                &manifest,
                "run",
                None,
                Some(&args),
            );
            let source_id = source["command_id"].as_str().unwrap();
            let input = out.join(format!("input-{targets}-{padding}-{history}.sqlite"));
            store
                .connection
                .backup(rusqlite::MAIN_DB, &input, None)
                .unwrap();
            let before = image(&store.connection);
            let writes = store.connection.total_changes();
            let io_before = fs::read_to_string("/proc/self/io").unwrap();
            let status_before = fs::read_to_string("/proc/self/status").unwrap();
            let cpu_before = fs::read_to_string("/proc/self/stat").unwrap();
            take_rejection_copy_entry();
            take_selection_rejection_copies();
            let started = Instant::now();
            let operation =
                read_operation::Operation::begin(&store.connection, &p, started).unwrap();
            let budget = read_operation::remaining_work(&store.connection);
            let phase_probe = rejection_writer_phase_probe::Probe::arm(&store.connection);
            let call_started = Instant::now();
            let result = store.reject_source_selection(source_id);
            let call_ns = call_started.elapsed().as_nanos().to_string();
            let phases = phase_probe.finish();
            // Preserve the original top-level interval totals while retaining
            // every nested capacity interval separately in the raw samples.
            let mut phase_totals = Vec::new();
            let mut elapsed = 0;
            let mut work = 0;
            for (phase, ns, units) in &phases {
                elapsed += ns;
                work += units;
                if !phase.starts_with("capacity:") {
                    phase_totals.push((*phase, elapsed, work));
                    elapsed = 0;
                    work = 0;
                }
            }
            let metered_work = budget - read_operation::remaining_work(&store.connection);
            let entry = take_rejection_copy_entry();
            let body_copies = take_selection_rejection_copies();
            let result = operation.finish(&store.connection, result);
            let operation_ns = started.elapsed().as_nanos().to_string();
            // Snapshot process counters before assertions, serialization or replay.
            let cpu_after = fs::read_to_string("/proc/self/stat").unwrap();
            let io_after = fs::read_to_string("/proc/self/io").unwrap();
            let status_after = fs::read_to_string("/proc/self/status").unwrap();
            assert!(store.connection.is_autocommit());
            let (error, body_bytes, copy_work, replay_error) = match result {
                Ok(body) => {
                    assert_eq!(
                        phase_totals
                            .iter()
                            .map(|(phase, _, _)| *phase)
                            .collect::<Vec<_>>(),
                        [
                            "owner",
                            "initial",
                            "prior_outcome",
                            "runtime_admissions",
                            "file_outputs",
                            "workflows",
                            "unfinished_launches",
                            "write_admission",
                            "transaction_stamp_and_sequence",
                            "selection_proof",
                            "body_reservation_and_construction",
                            "append",
                            "source_projection_and_handoff",
                            "commit",
                        ]
                    );
                    assert_eq!(phases.last().map(|(phase, _, _)| *phase), Some("commit"));
                    assert!(
                        phases
                            .iter()
                            .any(|(phase, _, _)| *phase == "capacity:completion_exit")
                    );
                    assert_eq!(
                        phases.iter().map(|(_, _, work)| work).sum::<usize>(),
                        metered_work
                    );
                    assert_eq!(body["source_status"], "REJECTED");
                    assert_eq!(body["rejection_code"], "WORKFLOW_TARGET_NOT_FOUND");
                    assert_eq!(body["command"], source);
                    assert_eq!(body_copies, 1);
                    let operation =
                        read_operation::Operation::begin(&store.connection, &p, Instant::now())
                            .unwrap();
                    let budget = read_operation::remaining_work(&store.connection);
                    read_operation::copy_value(&store.connection, &p, &body, 0).unwrap();
                    let copy_work = budget - read_operation::remaining_work(&store.connection);
                    operation.finish(&store.connection, Ok(())).unwrap();
                    let wire = canonical(&body, &p).unwrap();
                    fs::write(
                        out.join(format!("output-{targets}-{padding}-{history}.json")),
                        &wire,
                    )
                    .unwrap();
                    assert_eq!(store.connection.query_row("SELECT count(*) FROM facts WHERE entity_id=?1 AND kind='SOURCE_COMMAND_REJECTED'", [source_id], |row| row.get::<_, i64>(0)).unwrap(), 1);
                    let reader = Snapshot::open(&path, &p).unwrap();
                    let before_replay = image(&reader.connection);
                    let replay_error = match reader.replay_source_command(&source) {
                        Ok(value) => {
                            assert_eq!(value, Some(body));
                            None
                        }
                        Err(error) => Some(error.0),
                    };
                    assert_eq!(reader.connection.total_changes(), 0);
                    assert_eq!(image(&reader.connection), before_replay);
                    (None, Some(wire.len()), Some(copy_work), replay_error)
                }
                Err(error) => {
                    assert_eq!(image(&store.connection), before);
                    assert_eq!(store.connection.total_changes(), writes);
                    (Some(error.0), None, None, None)
                }
            };
            let row = object!({"target_count":targets,"path_padding_bytes":padding,
                "unrelated_registered_records":history,"workspace":path.to_str().unwrap(),
                "input_backup":input.file_name().unwrap().to_str().unwrap(),
                "input_backup_sha256":identity::blob_digest(&fs::read(&input).unwrap()),
                "original_parser_work":p.limit("parser_work").unwrap(),
                "command_bytes":canonical(&source,&p).unwrap().len(),"body_bytes":body_bytes,
                "metered_work_through_handoff_or_refusal":metered_work,
                "pre_copy_work":entry.map(|remaining| budget-remaining),"generic_body_copy_work":copy_work,
                "body_copies":body_copies,"error":error,"cold_snapshot_replay_error":replay_error,
                "writer_phases":phases.iter().map(|(phase, ns, work)| object!({"phase":phase,"elapsed_ns":ns.to_string(),"work":work})).collect::<Vec<_>>(),
                "writer_phase_totals":phase_totals.iter().map(|(phase, ns, work)| object!({"phase":phase,"elapsed_ns":ns.to_string(),"work":work})).collect::<Vec<_>>(),
                "writer_call_ns":call_ns,"outer_operation_ns":operation_ns,
                "process_stat_before":cpu_before,"process_stat_after":cpu_after,
                "process_io_before":io_before,"process_io_after":io_after,
                "process_status_before":status_before,"process_status_after":status_after});
            eprintln!(
                "rejection_writer_dimensions_case targets={targets} padding={padding} history={history} work={metered_work} error={error:?}"
            );
            cases.push(row);
            fs::write(out.join("measurements.json"), serde_json::to_vec_pretty(&object!({
                "scope":"REAL_REJECTION_WRITER_DIAGNOSTIC_NOT_QUALIFICATION","cases":cases,"selected_case":selected,
                "limitations":["fresh owned synthetic process testimony; no worker execution or resumed historical owner",
                "original profile and all charges retained; refusals are observations, not successful writes",
                "meter stops at commit handoff; actual commit cost is not metered",
                "opt-in test-only phase observation adds overhead; phase names describe intervals since previous marker, not isolated functions",
                "wall call includes commit and nested finish, outer time adds operation begin/finish but excludes result destruction and replay",
                "Linux process counters are coarse, sequential and include their own reads; no CPU weight, physical IO or memory qualification",
                "no allocation profiler, allocation traffic or hard concurrent-memory bound",
                "fixed shape/history order, one sample per fresh fixture, shared process and uncontrolled SQLite/OS caches",
                "backups restore inactive; selected table/counter checks do not prove filesystem or WAL equivalence"]})).unwrap()).unwrap();
        }
    }
    assert_eq!(cases.len(), if selected.is_some() { 1 } else { 9 });
}
