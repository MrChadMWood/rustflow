//! Composed controls on a fresh real-worker selector fixture, never an archive.
use super::*;
use flow_model::{environment::Selection, worker::Binding};

fn read_check(
    store: &Store<'_>,
    workflow: &str,
    id: &str,
    sequence: i64,
    mode: &str,
) -> Result<(), Error> {
    let c = &store.connection;
    let p = store.profile;
    let operation =
        read_operation::Operation::begin_at_root(c, p, &store.root, std::time::Instant::now())?;
    let result = (|| {
        let cut = publication::cut(c)?;
        match mode {
            "owned" => task_completions::read(c, p, id).map(|_| ()),
            "raw" => {
                let (profile, _) = read_operation::generation_source(c, p)?;
                task_completions::read_data_for_history(c, &profile, id, workflow, cut, sequence)
                    .map(|_| ())
            }
            "inventory" => workflows::completion_sequences(c, p, id, cut).map(|_| ()),
            "history" => {
                let initial = workflows::initial(c, p, workflow)?.ok_or(Error("CORRUPT_STORE"))?;
                workflows::ValidatedHistory::load(c, p, &initial).map(|_| ())
            }
            "ready" => {
                let initial = workflows::initial(c, p, workflow)?.ok_or(Error("CORRUPT_STORE"))?;
                let tasks = workflows::task_views(c, p, &initial)?;
                workflows::require_task_ready(
                    c,
                    p,
                    &initial,
                    "left",
                    tasks.iter().map(|(path, value)| (path.as_str(), &**value)),
                )
            }
            _ => unreachable!(),
        }
    })();
    operation.finish(c, result)
}

fn generic_admission(
    store: &mut Store<'_>,
    initial: &WorkflowInitialView,
    donor: &Value,
) -> Result<AdmittedTask, Error> {
    let mut command = donor["command"].clone();
    command["command_id"] = initial["task_commands"]["right"].clone();
    command["arguments"]["task_path"] = "right".into();
    let owner = store.stamp();
    let bytes: Vec<u8> = store
        .connection
        .query_row(
            "SELECT canonical_body FROM records WHERE domain='environment'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let environment = json::parse(&bytes, store.profile.limits).unwrap();
    let binding = Binding {
        channel_id: format!("channel:r128:{}", "a".repeat(32)),
        incarnation: owner.incarnation.clone(),
        owner_generation: owner.generation as u64,
        run_id: initial["records"]["run"]["record_id"]
            .as_str()
            .unwrap()
            .to_owned(),
        attempt_id: format!("attempt:r128:{}", "b".repeat(32)),
        segment_id: format!("segment:r128:{}", "c".repeat(32)),
        task_path: "right".to_owned(),
    };
    store.admit_construction_task(
        &owner,
        AdmissionSpec {
            command: &command,
            selection: Selection {
                interpreter_identity: environment["interpreter_identity"].as_str().unwrap(),
                interpreter_digest: environment["interpreter_digest"].as_str().unwrap(),
                abi: environment["abi"].as_str().unwrap(),
                profile_id: &store.profile.profile_id.clone(),
            },
            binding: &binding,
            launch_intent_id: &format!("command:r128:{}", "d".repeat(32)),
            // Readiness/skip must refuse before any spawn permission is considered.
            spawn_request: &Value::Null,
        },
    )
}

#[test]
#[ignore = "requires a fresh completed-selector fixture from test_native_branches"]
fn native_raw_owned_inventory_and_skip_admission_contradictions() {
    let input: Value = serde_json::from_slice(
        &std::fs::read(std::env::var("RUSTFLOW_BRANCH_TEST_FIXTURE").unwrap()).unwrap(),
    )
    .unwrap();
    let p = flow_model::profile::parse(
        &std::fs::read(input["profile"].as_str().unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let mut store = Store::recover_workflow_execution(
        Path::new(input["workspace"].as_str().unwrap()),
        &p,
        &input["command"],
    )
    .unwrap();
    let workflow = input["command"]["command_id"].as_str().unwrap();
    let initial = workflows::initial(&store.connection, &p, workflow)
        .unwrap()
        .unwrap();
    let selector = initial["task_commands"]["select"].as_str().unwrap();
    let skipped = initial["task_commands"]["right"].as_str().unwrap();
    let donor: Vec<u8> = store
        .connection
        .query_row(
            "SELECT body FROM runtime_admissions WHERE command_id=?1",
            [selector],
            |r| r.get(0),
        )
        .unwrap();
    let donor = json::parse(&donor, p.limits).unwrap();
    let before = controls::image(&store.connection);
    assert_eq!(
        generic_admission(&mut store, &initial, &donor).err(),
        Some(Error("WORKFLOW_PARENT_NOT_COMPLETE"))
    );
    assert_eq!(controls::image(&store.connection), before);
    store.resolve_workflow_branches(workflow).unwrap();
    let before = controls::image(&store.connection);
    assert_eq!(
        generic_admission(&mut store, &initial, &donor).err(),
        Some(Error("WORKFLOW_TASK_SKIPPED"))
    );
    assert_eq!(controls::image(&store.connection), before);
    let sequence: i64 = store
        .connection
        .query_row(
            "SELECT committed_sequence FROM task_completions WHERE command_id=?1",
            [selector],
            |r| r.get(0),
        )
        .unwrap();
    for mode in ["owned", "raw", "inventory", "history", "ready"] {
        assert_eq!(
            read_check(&store, workflow, selector, sequence, mode),
            Ok(()),
            "positive {mode}"
        );
    }
    for (name, sql, id) in [
        (
            "completion fact without projection",
            "DELETE FROM task_completions WHERE command_id=?1",
            selector,
        ),
        (
            "completion contradicts skip",
            "UPDATE facts SET entity_id=?1 WHERE kind='WORKFLOW_BRANCH_TASK_SKIPPED'",
            selector,
        ),
        (
            "skip admission fact without projection",
            "UPDATE facts SET entity_id=?1 WHERE kind='TASK_ADMITTED'",
            skipped,
        ),
        (
            "skip admission projection",
            "UPDATE runtime_admissions SET command_id=?1",
            skipped,
        ),
    ] {
        store
            .connection
            .execute_batch("PRAGMA foreign_keys=OFF; SAVEPOINT branch_damage")
            .unwrap();
        store.connection.execute(sql, [id]).unwrap();
        let damaged = controls::image(&store.connection);
        for mode in ["owned", "raw", "inventory", "history", "ready"] {
            // Inventory validates absence and projection/fact agreement; a
            // present completion's semantic contradiction belongs to its reader.
            if name == "completion contradicts skip" && mode == "inventory" {
                continue;
            }
            assert_eq!(
                read_check(&store, workflow, id, sequence, mode),
                Err(Error("CORRUPT_STORE")),
                "{name}: {mode}"
            );
        }
        assert_eq!(
            store.workflow_progress(workflow).err(),
            Some(Error("CORRUPT_STORE")),
            "{name}: progress"
        );
        assert_eq!(
            store.finish_workflow(workflow).err(),
            Some(Error("CORRUPT_STORE")),
            "{name}: final"
        );
        assert_eq!(controls::image(&store.connection), damaged);
        store
            .connection
            .execute_batch("ROLLBACK TO branch_damage; RELEASE branch_damage")
            .unwrap();
        assert_eq!(controls::image(&store.connection), before);
    }
    // Reseal both decision copies and all dependent skip request/body digests.
    // Structural/digest agreement must not replace native semantic derivation.
    store
        .connection
        .execute_batch("SAVEPOINT branch_forgery")
        .unwrap();
    let mut decision = store.workflow_branch_decisions(workflow).unwrap()["select"].clone();
    decision["selected"] = object!(["left", "right"]);
    decision.as_object_mut().unwrap().remove("request_digest");
    decision["request_digest"] = identity::blob_digest(&canonical(&decision, &p).unwrap()).into();
    let mut skip = receipt(&store.connection, &p, skipped, SKIP, SKIPPED)
        .unwrap()
        .unwrap();
    skip["decision_digest"] = decision["request_digest"].clone();
    skip.as_object_mut().unwrap().remove("request_digest");
    skip["request_digest"] = identity::blob_digest(&canonical(&skip, &p).unwrap()).into();
    for body in [&decision, &skip] {
        let bytes = canonical(body, &p).unwrap();
        let digest = identity::blob_digest(&bytes);
        let id = body["intent_id"].as_str().unwrap();
        store
            .connection
            .execute(
                "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3",
                params![bytes, digest, body["committed_sequence"].as_str()],
            )
            .unwrap();
        store.connection.execute("UPDATE intents SET receipt_body=?1,receipt_digest=?2,request_digest=?3 WHERE intent_id=?4", params![bytes, digest, body["request_digest"].as_str(), id]).unwrap();
        // The ordinary copy/receipt reader accepts each fully resealed pair.
        assert_eq!(
            receipt(
                &store.connection,
                &p,
                id,
                if id == skipped { SKIP } else { DECIDE },
                if id == skipped { SKIPPED } else { DECIDED }
            )
            .unwrap()
            .as_ref(),
            Some(body)
        );
    }
    assert_eq!(
        store.workflow_branch_decisions(workflow),
        Err(Error("CORRUPT_STORE"))
    );
    store
        .connection
        .execute_batch("ROLLBACK TO branch_forgery; RELEASE branch_forgery")
        .unwrap();
    assert_eq!(controls::image(&store.connection), before);
    println!("RAW_OWNED_INVENTORY_HISTORY_READY_FINAL_GENERIC_ADMISSION=PASS");
}
