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
    check_header(&connection, &header(&root, &p).unwrap().unwrap()).unwrap();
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
    let token = AdmittedTask::original_writer_test_receipt(admission);
    let before = image(&store.connection);
    let outcome = store.commit_task_completion(&token, &proposal, &process);
    eprintln!(
        "RECONSTRUCTED_FULL_WRITER outcome={:?}",
        outcome.as_ref().map(|v| &v["committed_sequence"])
    );
    if outcome.is_err() {
        assert_eq!(
            image(&store.connection),
            before,
            "full writer failure must roll back every typed table"
        );
    }
    let completion = outcome.unwrap();
    assert_eq!(completion["execution"], "SUCCEEDED");
    assert_eq!(completion["command_id"], id);
    assert_eq!(
        completion["outputs"]["result"]["result"],
        donor["outputs"]["result"]["result"]
    );
}
