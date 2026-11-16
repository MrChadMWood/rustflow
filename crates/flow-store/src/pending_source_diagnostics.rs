//! Passive reconstruction only: no stale-owner recovery or durable completion.
use super::*;

#[test]
#[ignore = "passive pending SOURCE preparation through append preflight, not finalization/recovery/qualification"]
fn diagnose_pending_predecessor_source_without_owner_resume() {
    let input = PathBuf::from(
        std::env::var_os("RF_SOURCE_DIAGNOSTIC_WORKSPACE").expect("set retained pending workspace"),
    );
    let profile_path = PathBuf::from(
        std::env::var_os("RF_SOURCE_DIAGNOSTIC_PROFILE")
            .expect("set its original measurement profile"),
    );
    let profile_bytes = fs::read(&profile_path).unwrap();
    let p = flow_model::profile::parse(&profile_bytes, true).unwrap();
    assert_eq!(p.limit("parser_work").unwrap(), 100_000);
    let reader = Snapshot::open(&input, &p).unwrap();
    let c = &reader.connection;
    assert!(c.is_readonly(rusqlite::MAIN_DB).unwrap());
    let pending: i64 = c
        .query_row(
            "SELECT count(*) FROM source_commands WHERE terminal_sequence IS NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(pending, 1);
    let source: String = c
        .query_row(
            "SELECT command_id FROM source_commands WHERE terminal_sequence IS NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let completed: i64 = c.query_row("SELECT count(*) FROM task_completions WHERE json_extract(CAST(body AS TEXT),'$.execution')='SUCCEEDED' AND json_extract(CAST(body AS TEXT),'$.shutdown')='QUIESCENT' AND json_extract(CAST(body AS TEXT),'$.resources_released')=1", [], |row| row.get(0)).unwrap();
    assert_eq!(
        completed, 6,
        "retained first predecessor execution required"
    );
    let sequence = state(c).unwrap()["last_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap()
        .checked_add(1)
        .unwrap();
    let before = image(c);
    let out = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .canonicalize()
        .unwrap()
        .join(format!(
            "pending-predecessor-source-{}",
            event_id("command").unwrap()
        ));
    fs::create_dir(&out).unwrap();
    fs::set_permissions(&out, fs::Permissions::from_mode(0o700)).unwrap();
    eprintln!("pending_predecessor_source_directory={}", out.display());
    c.backup(rusqlite::MAIN_DB, out.join("input-metadata.sqlite"), None)
        .unwrap();
    fs::write(out.join("original-profile.json"), &profile_bytes).unwrap();
    let mut rows = Vec::new();
    for budget in [100_000, 200_000] {
        // Internal meter injection leaves the decoded structural limits and
        // metadata profile unchanged. It is not a valid successor profile.
        let mut outer = flow_model::profile::parse(&profile_bytes, true).unwrap();
        outer.payload["limits"]["parser_work"] = budget.to_string().into();
        assert_eq!(outer.profile_id, p.profile_id);
        assert_eq!(
            (
                outer.limits.bytes,
                outer.limits.nodes,
                outer.limits.depth,
                outer.query_rows
            ),
            (p.limits.bytes, p.limits.nodes, p.limits.depth, p.query_rows)
        );
        let started = Instant::now();
        let operation = read_operation::Operation::begin(c, &outer, started).unwrap();
        take_task_contract_copies();
        take_workflow_transfers();
        take_terminal_copies();
        let mut stages = Vec::new();
        let result = (|| {
            let start = initial(c, &p, &source)?.ok_or(Error("SOURCE_COMMAND_NOT_FOUND"))?;
            stages.push(
                object!({"stage":"initial","remaining_work":read_operation::remaining_work(c)}),
            );
            // Match the writer's pending-outcome lookup without acquiring its
            // authority. In particular, do not call admit_write: it may
            // checkpoint the WAL even though no terminal has been written.
            assert!(outcome(c, &p, &source)?.is_none());
            stages.push(
                object!({"stage":"pending_outcome","remaining_work":read_operation::remaining_work(c)}),
            );
            let joined = joined_prepared(c, &p, &start)?;
            stages.push(
                object!({"stage":"joined","remaining_work":read_operation::remaining_work(c)}),
            );
            let body = terminal_body(c, &p, &start, &joined, sequence)?;
            stages.push(
                object!({"stage":"terminal_body","remaining_work":read_operation::remaining_work(c)}),
            );
            let prepared = assemble_outcome(c, &p, start, joined, sequence)?;
            stages.push(
                object!({"stage":"assembled","remaining_work":read_operation::remaining_work(c)}),
            );
            let owned = prepared.into_owned(c)?;
            stages.push(
                object!({"stage":"owned","remaining_work":read_operation::remaining_work(c)}),
            );
            // This produces only a prepared append. Deliberately drop it:
            // no commit_handoff, write, SQL transaction or commit is allowed.
            drop(prepare_append(c, &p, &body, sequence)?);
            stages.push(
                object!({"stage":"append_preflight","remaining_work":read_operation::remaining_work(c)}),
            );
            Ok(owned)
        })();
        let remaining = read_operation::remaining_work(c);
        let raw_error = result.as_ref().err().map(|error: &Error| error.0);
        let result = operation.finish(c, result);
        let elapsed = started.elapsed().as_nanos();
        let mut row = object!({"scope":"PASSIVE_HYPOTHETICAL_APPEND_PREFLIGHT_NOT_DURABLE_RECEIPT",
            "original_work":p.limit("parser_work").unwrap(),"injected_outer_work":budget,
            "successfully_deducted_work":budget-remaining,"raw_error":raw_error,
            "error":result.as_ref().err().map(|error|error.0),"stages":stages,
            "native_call_and_finish_ns":elapsed.to_string(),
            "task_contract_entries_constructed":take_task_contract_copies(),
            "terminal_bodies_constructed":take_terminal_copies(),
            "source_workflow_transfers":take_workflow_transfers()});
        if budget == 200_000 {
            assert!(
                result.is_ok(),
                "headroom reconstruction did not complete: {result:?}"
            );
        }
        if let Ok(data) = result {
            // No command-success envelope: this sequence is hypothetical and
            // there is deliberately no authoritative SOURCE_COMPLETED fact.
            row["hypothetical_data_bytes"] = canonical(&data, &p).unwrap().len().into();
            fs::write(
                out.join(format!("hypothetical-data-{budget}.json")),
                canonical(&data, &p).unwrap(),
            )
            .unwrap();
        }
        assert_eq!(c.total_changes(), 0);
        assert_eq!(image(c), before);
        assert!(
            c.query_row(
                "SELECT terminal_sequence IS NULL FROM source_commands WHERE command_id=?1",
                [&source],
                |row| row.get::<_, bool>(0)
            )
            .unwrap()
        );
        eprintln!("pending_predecessor_source_measurement {row}");
        rows.push(row);
    }
    fs::write(out.join("measurements.json"), serde_json::to_vec_pretty(&object!({
        "scope":"READ_ONLY_RECONSTRUCTION_NOT_SOURCE_FINALIZATION_OR_RECOVERY",
        "input_workspace":input,"input_profile":profile_path,"source_id":source,
        "hypothetical_sequence":sequence,"measurements":rows,
        "input_metadata_sha256":identity::blob_digest(&fs::read(out.join("input-metadata.sqlite")).unwrap()),
        "profile_sha256":identity::blob_digest(&profile_bytes),
        "limitations":["no writer lease, transaction, append, commit, resumption or task execution",
            "hypothetical data is not a receipt and grants no publication/acceptance authority",
            "append preflight prepares and drops an append; no write admission or WAL checkpoint is called",
            "14 table images and SQL changes are selected no-mutation checks, not filesystem equivalence",
            "reconstruction is not full SOURCE finishing cost or exact live failure reproduction",
            "uncontrolled timing, no allocation/peak-memory or calibrated profile claim",
            "original profile unchanged; injected work is not a valid successor profile; backup restores inactive"]})).unwrap()).unwrap();
}
