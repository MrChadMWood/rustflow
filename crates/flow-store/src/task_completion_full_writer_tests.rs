//! Private original-writer re-entry on an owned cut107 copy. The proposal is a
//! reconstruction, NOT a captured worker message or public recovery authority.
use super::*;

fn image(c: &Connection) -> Vec<(String, Vec<Vec<rusqlite::types::Value>>)> {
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
                .prepare(&format!(
                    "SELECT * FROM \"{}\" ORDER BY 1",
                    name.replace('"', "\"\"")
                ))
                .unwrap();
            let count = statement.column_count();
            let rows = statement
                .query_map([], |r| {
                    (0..count)
                        .map(|i| r.get(i))
                        .collect::<Result<Vec<rusqlite::types::Value>, _>>()
                })
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            (name, rows)
        })
        .collect()
}

#[test]
#[ignore = "requires a fresh owned cut107 INDEPENDENT_NATIVE2_FIXTURE copy; reconstructs proposal"]
fn reconstructed_full_writer_commits_under_original_shared_budget() {
    reconstructed_writer(WriterControl::Positive);
}

#[test]
#[ignore = "requires a fresh private-mode cut107 INDEPENDENT_NATIVE2_FIXTURE copy"]
fn reconstructed_full_writer_rejects_stale_owner_without_writes() {
    reconstructed_writer(WriterControl::StaleOwner);
}

#[test]
#[ignore = "requires a fresh private-mode cut107 INDEPENDENT_NATIVE2_FIXTURE copy"]
fn reconstructed_full_writer_rejects_foreign_projection_retargeting() {
    reconstructed_writer(WriterControl::ForeignProjection);
}

#[test]
#[ignore = "requires a fresh private-mode cut107 INDEPENDENT_NATIVE2_FIXTURE copy"]
fn reconstructed_full_writer_rejects_deleted_allocation_witness() {
    reconstructed_writer(WriterControl::DeletedWitness);
}

#[derive(Clone, Copy, Debug)]
enum WriterControl {
    Positive,
    StaleOwner,
    ForeignProjection,
    DeletedWitness,
}

fn reconstructed_writer(control: WriterControl) {
    let p = flow_model::profile::parse(
        &std::fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let root = Root::open(
        std::path::Path::new(&std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap()),
        false,
    )
    .unwrap();
    let owner = Owner::acquire(&root, false).unwrap();
    owner.verify(&root).unwrap();
    let guard = ContentGuard::shared(&root, false).unwrap();
    let connection = sqlite::connect(&root.sqlite_path().unwrap(), &p, true, false).unwrap();
    sqlite::validate_schema(&connection).unwrap();
    check_header(&connection, &header(&root, &p).unwrap().unwrap(), &p).unwrap();
    let current = stamp(&connection).unwrap();
    let mut store = Store {
        connection,
        _guard: guard,
        _owner: owner,
        root,
        profile: &p,
        stamp: current,
        owner_started: std::time::Instant::now(),
    };
    let id: String = store.connection.query_row("SELECT command_id FROM runtime_admissions WHERE state='ADMITTED' ORDER BY committed_sequence DESC LIMIT 1", [], |r| r.get(0)).unwrap();
    let op = read_operation::Operation::begin_at_root(
        &store.connection,
        &p,
        &store.root,
        std::time::Instant::now(),
    )
    .unwrap();
    let admission = runtime_admissions::load(&store.connection, &p, &id)
        .unwrap()
        .unwrap()
        .into_owned(&store.connection)
        .unwrap();
    op.finish(&store.connection, Ok(())).unwrap();
    let donor: Vec<u8> = store.connection.query_row(
        "SELECT t.body FROM task_completions t JOIN runtime_admissions a ON a.command_id=t.command_id WHERE json_extract(CAST(a.body AS TEXT),'$.command.arguments.task_path')=?1 ORDER BY t.committed_sequence LIMIT 1",
        [admission["command"]["arguments"]["task_path"].as_str().unwrap()], |r| r.get(0),
    ).unwrap();
    let donor: Value = serde_json::from_slice(&donor).unwrap();
    let mut proposal = donor["completion_proposal"].clone();
    for (field, value) in admission["binding"].as_object().unwrap() {
        proposal[field] = value.clone();
    }
    proposal["message_id"] = worker::message_id(
        admission["binding"]["channel_id"].as_str().unwrap(),
        Sender::Worker,
        1,
        p.limits,
    )
    .unwrap()
    .into();
    validate_proposal(&admission, &proposal, &p).unwrap();
    let process: Vec<u8> = store
        .connection
        .query_row(
            "SELECT body FROM launches WHERE launch_id=?1",
            [admission["launch_intent_id"].as_str().unwrap()],
            |r| r.get(0),
        )
        .unwrap();
    let process: Value = serde_json::from_slice(&process).unwrap();
    let expected_error = match control {
        WriterControl::Positive => None,
        WriterControl::StaleOwner => {
            store.stamp.generation += 1;
            Some("STALE_OWNER")
        }
        WriterControl::ForeignProjection => {
            let workflow = admission["command"]["arguments"]["workflow_id"]
                .as_str()
                .unwrap();
            let (key, sequence, bytes): (String, i64, Vec<u8>) = store.connection.query_row(
                "SELECT entity_key,valid_from,body FROM read_projection_versions WHERE projection_name='workflow-expansion-child' AND json_extract(CAST(body AS TEXT),'$.child.workflow_id')<>?1 ORDER BY valid_from LIMIT 1",
                [workflow], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            ).unwrap();
            let mut projection = json::parse(&bytes, p.limits).unwrap();
            projection["child"]["workflow_id"] = object!(workflow);
            let bytes = canonical(&projection, &p).unwrap();
            assert_eq!(store.connection.execute(
                "UPDATE read_projection_versions SET body=?1,body_digest=?2 WHERE projection_name='workflow-expansion-child' AND entity_key=?3 AND valid_from=?4",
                params![&bytes, identity::blob_digest(&bytes), key, sequence],
            ).unwrap(), 1);
            Some("CORRUPT_STORE")
        }
        WriterControl::DeletedWitness => {
            assert_eq!(store.connection.execute(
                "DELETE FROM read_projection_versions WHERE projection_name='workflow-expansion-child' AND entity_key=?1",
                [&id],
            ).unwrap(), 1);
            Some("CORRUPT_STORE")
        }
    };
    let token = AdmittedTask::original_writer_test_receipt(admission);
    let before = image(&store.connection);
    read_body::take_completion_data_probe();
    let outcome = store.commit_task_completion(&token, &proposal, &process);
    let (raw_completions, hydrated_completions) = read_body::take_completion_data_probe();
    eprintln!("FULL_WRITER_COMPLETION_DATA raw={raw_completions} hydrated={hydrated_completions}");
    assert_eq!(
        hydrated_completions, 0,
        "writer prefix must consume complete raw receipts"
    );
    if matches!(control, WriterControl::Positive) {
        assert!(
            raw_completions > 0,
            "positive must exercise the raw history route"
        );
    }
    eprintln!(
        "RECONSTRUCTED_FULL_WRITER control={control:?} outcome={:?}",
        outcome.as_ref().map(|v| &v["committed_sequence"])
    );
    if outcome.is_err() {
        assert_eq!(
            image(&store.connection),
            before,
            "full writer failure must roll back every typed table"
        );
    }
    if let Some(expected) = expected_error {
        assert_eq!(outcome.unwrap_err().0, expected);
        return;
    }
    let completion = outcome.unwrap();
    assert_eq!(completion["execution"], "SUCCEEDED");
    assert_eq!(completion["command_id"], id);
    assert_eq!(
        completion["outputs"]["result"]["result"],
        donor["outputs"]["result"]["result"]
    );
}
