//! Fresh-owned Store query boundaries; copied history supplies command shape only.
use super::*;

fn profile() -> OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}

fn fresh_missing_query(p: &OperationalProfile) -> (Store<'_>, Value) {
    let (_, history, _) = fixture();
    let reader = Snapshot::open(&history, p).unwrap();
    let raw: Vec<u8> = reader
        .connection
        .query_row(
            "SELECT body FROM task_completions ORDER BY command_id LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let mut command = json::parse(&raw, p.limits).unwrap()["command"].clone();
    drop(reader);
    // Never activate the copied history. This is a new empty, owned workspace;
    // its unresolved construction references grant no execution authority.
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .canonicalize()
        .unwrap()
        .join(format!(
            "store-completion-query-{}",
            event_id("command").unwrap()
        ));
    initialize(&root, &event_id("command").unwrap(), p).unwrap();
    let store = Store::open(&root, p).unwrap();
    command["command_id"] = event_id("command").unwrap().into();
    command["workspace"] = state(&store.connection).unwrap()["workspace_id"].clone();
    command["expected_incarnation"] = store.stamp().incarnation.into();
    flow_model::task_context::validate_run_intent(&command, p.limits).unwrap();
    assert_eq!(
        store
            .connection
            .query_row("SELECT count(*) FROM task_completions", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    (store, command)
}

#[test]
fn store_completion_owner_prefix_returns_raw_resource_refusal() {
    let p = profile();
    let mut one = profile();
    one.payload["limits"]["parser_work"] = "1".into();
    let (store, command) = fresh_missing_query(&p);
    let c = &store.connection;
    let before = image(c);
    let changes = c.total_changes();
    let operation = read_operation::Operation::begin(c, &one, Instant::now()).unwrap();
    let result = store.task_completion(&command);
    eprintln!("store_completion_prefix_one_work result={result:?}");
    assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
    assert_eq!(operation.finish(c, result), Err(Error("RESOURCE_LIMIT")));
    assert_eq!(store.task_completion(&command).unwrap(), None);
    assert_eq!(image(c), before);
    assert_eq!(c.total_changes(), changes);
}

#[test]
fn store_completion_missing_query_keeps_exact_short_and_none_semantics() {
    let p = profile();
    let mut exact = profile();
    let mut short = profile();
    let mut zero = profile();
    zero.payload["limits"]["parser_work"] = "0".into();
    let (mut store, command) = fresh_missing_query(&p);
    let c = &store.connection;
    let before_image = image(c);
    let changes = c.total_changes();
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    let start = read_operation::remaining_work(c);
    assert_eq!(store.task_completion(&command).unwrap(), None);
    let used = start - read_operation::remaining_work(c);
    operation.finish(c, Ok(())).unwrap();
    assert!(used > 0);
    exact.payload["limits"]["parser_work"] = used.to_string().into();
    short.payload["limits"]["parser_work"] = (used - 1).to_string().into();
    for (bounded, success) in [(&zero, false), (&short, false), (&exact, true)] {
        store.profile = bounded;
        let c = &store.connection;
        let operation = read_operation::Operation::begin(c, bounded, Instant::now()).unwrap();
        let result = store.task_completion(&command);
        if success {
            assert_eq!(operation.finish(c, result).unwrap(), None);
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
            assert_eq!(operation.finish(c, result), Err(Error("RESOURCE_LIMIT")));
        }
    }
    store.profile = &p;
    assert_eq!(store.task_completion(&command).unwrap(), None);
    assert_eq!(image(&store.connection), before_image);
    assert_eq!(store.connection.total_changes(), changes);
    eprintln!(
        "store_completion_missing_query exact={used} one_short={}",
        used - 1
    );
}

#[test]
fn store_completion_public_size_preflight_does_not_cap_private_authentication() {
    let p = profile();
    let mut exact = profile();
    let mut short = profile();
    let (mut store, command) = fresh_missing_query(&p);
    // Deliberately unauthenticated projection: this tests only gate order on an
    // already-open fresh owner, not successful replay or Store::open recovery.
    let bytes = vec![b' '; p.query_bytes + 1];
    let id = command["command_id"].as_str().unwrap();
    // Connection-local projection shadow leaves authoritative tables untouched.
    store
        .connection
        .execute_batch(
            "CREATE TEMP TABLE task_completions AS SELECT * FROM main.task_completions WHERE 0",
        )
        .unwrap();
    store.connection.execute(
        "INSERT INTO task_completions(command_id,message_id,message_digest,body,body_digest,committed_sequence) VALUES(?1,?2,?3,?4,?3,1)",
        params![id,event_id("message").unwrap(),identity::blob_digest(&bytes),bytes],
    ).unwrap();
    let before = image(&store.connection);
    let changes = store.connection.total_changes();
    exact.query_bytes = bytes.len();
    short.query_bytes = bytes.len() - 1;
    store.profile = &short;
    assert_eq!(
        store.task_completion(&command),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert!(matches!(
        task_completions::read(&store.connection, &short, id),
        Err(Error("CORRUPT_STORE"))
    ));
    store.profile = &exact;
    assert_eq!(store.task_completion(&command), Err(Error("CORRUPT_STORE")));
    store.profile = &short;
    assert_eq!(
        store.task_completion(&command),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(image(&store.connection), before);
    assert_eq!(store.connection.total_changes(), changes);
}
