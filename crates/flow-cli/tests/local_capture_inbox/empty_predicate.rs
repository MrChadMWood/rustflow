//! R32-W02 through the installed inbox operator: one accepted completed-empty
//! poll gives different answers to different declared predicates. A scope
//! rooted at that poll under `task_success` admits the next nonempty batch,
//! while a scope over the same poll under `materialization` keeps it waiting
//! with no attempt, application key or destination effect.
use super::*;

#[test]
fn completed_empty_poll_satisfies_task_success_but_not_materialization() {
    empty_predicate_journey(Path::new(env!("CARGO_BIN_EXE_flow-local")));
}

#[test]
#[ignore = "requires the independently verified wheel-installed flow-local executable"]
fn wheel_installed_completed_empty_poll_satisfies_task_success_but_not_materialization() {
    empty_predicate_journey(&installed_engine());
}

fn empty_predicate_journey(engine: &Path) {
    let parent = std::env::temp_dir().canonicalize().unwrap();
    let root = Scratch(parent.join(format!("rf-empty-predicate-{}", std::process::id())));
    fs::DirBuilder::new().mode(0o700).create(&root.0).unwrap();
    let db = root.0.join("native.sqlite");
    let cas_path = root.0.join("cas");
    fs::DirBuilder::new().mode(0o700).create(&cas_path).unwrap();
    LocalArtifacts::initialize(&cas_path, NAMESPACE).unwrap();
    let store = SqliteTaskStore::initialize(&db, NAMESPACE).unwrap();
    let deployment = store.deployment().clone();
    drop(store);
    let config = root.0.join("operation.json");
    let call = |descriptor: &Value, mode: &str, expected: i32| {
        fs::write(&config, serde_json::to_vec(descriptor).unwrap()).unwrap();
        fs::set_permissions(&config, fs::Permissions::from_mode(0o600)).unwrap();
        let output = Command::new(engine)
            .args(["operator-inbox-delivery", mode])
            .arg(&config)
            .current_dir(&root.0)
            .env_remove("PYTHONPATH")
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(expected),
            "{mode}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        if expected == 2 {
            assert!(output.stdout.is_empty());
            Value::Null
        } else {
            serde_json::from_slice(&output.stdout).unwrap()
        }
    };
    let source = "orders";
    let schema = blob_digest(b"orders-schema");
    let window = |day: &str| blob_digest(format!("orders-utc-v1:{day}").as_bytes());
    let capture = |expected: i64, day: &str, batch: bool| {
        let poll = if batch {
            json!({"kind":"batch","artifact_root":cas_path,"utf8":format!("{{\"day\":\"{day}\"}}")})
        } else {
            json!({"kind":"empty"})
        };
        let response = call(
            &json!({
                "version":1,"native_db":db,"namespace":NAMESPACE,"incarnation":deployment.incarnation,
                "source":source,"expected_revision":expected,
                "next_cursor":blob_digest(format!("offset-{expected}").as_bytes()),
                "window":window(day),"schema":schema,"poll":poll
            }),
            "capture",
            0,
        );
        assert_eq!(response["status"], "accepted");
        assert_eq!(response["revision"], expected + 1);
        response
    };
    // One history: an explicitly empty Monday poll, then Tuesday and
    // Wednesday batches.
    let monday = capture(0, "mon", false);
    assert!(monday["materializations"].as_array().unwrap().is_empty());
    let tuesday = capture(1, "tue", true);
    let wednesday = capture(2, "wed", true);
    let pin =
        |response: &Value| json!({"revision":response["revision"],"commit":response["commit"]});
    let ids = |response: &Value| -> Vec<String> {
        serde_json::from_value(response["materializations"].clone()).unwrap()
    };
    let readers = BTreeMap::from([(schema.clone(), blob_digest(b"reader"))]);
    let order = |condition| flow_store::native_task::capture_order::CompletedEmptyOrder {
        prior_window: window("mon"),
        next_window: window("tue"),
        condition,
    };
    use flow_store::native_task::capture_order::EmptyPredecessorCondition as Condition;
    let policy = |condition| order(condition).policy_digest().unwrap();
    let scope_for = |consumer: &str| {
        ConsumptionScope::new(
            NAMESPACE,
            consumer,
            "warehouse",
            "warehouse-v1",
            NonZeroU64::MIN,
        )
        .unwrap()
    };
    let writes_for = |resource: &str| {
        WriteSet::new(
            StableKey::new(NAMESPACE).unwrap(),
            &[WriteScope::Resource(StableKey::new(resource).unwrap())],
        )
        .unwrap()
    };
    let inbox_path = |consumer: &str| root.0.join(format!("{consumer}.sqlite"));
    let inboxes: BTreeMap<&str, Inbox> = ["task", "data"]
        .into_iter()
        .map(|consumer| {
            let inbox = Inbox::initialize(
                &inbox_path(consumer),
                &scope_for(consumer).digest(),
                &writes_for(consumer),
            )
            .unwrap();
            (consumer, inbox)
        })
        .collect();
    let descriptor = |consumer: &str,
                      policy: &str,
                      run: &str,
                      cut: i64,
                      input: &[String],
                      order: Value| {
        let selection = ExactCaptureRequest::from_request(&CaptureSelectionRequest {
            consumer,
            target: "warehouse",
            target_incarnation: "warehouse-v1",
            generation: NonZeroU64::MIN,
            policy,
            source,
            cut,
            after: 0,
            limit: 4,
            readers: &readers,
            exact_inputs: Some(input),
        })
        .unwrap();
        json!({"version":1,"native_db":db,"inbox_db":inbox_path(consumer),"artifact_root":cas_path,
            "namespace":NAMESPACE,"incarnation":deployment.incarnation,"revision":run,"task":"deliver",
            "selection":selection.canonical_json(),"destination_scope":scope_for(consumer).digest(),
            "resource":consumer,"byte_limit":4096,"order":order})
    };
    let after_empty = |condition: &str, prior_day: &str, empty: &Value| {
        json!({"kind":"after_completed_empty","empty":pin(empty),"first":pin(&tuesday),
            "prior_window":window(prior_day),"next_window":window("tue"),"condition":condition})
    };
    let after_tuesday = json!({"kind":"after","prior":pin(&tuesday),"first":pin(&wednesday)});
    let (tue_ids, wed_ids) = (ids(&tuesday), ids(&wednesday));
    let task_policy = policy(Condition::TaskSuccess);
    let data_policy = policy(Condition::Materialization);
    let task_tue = descriptor(
        "task",
        &task_policy,
        "task-tue",
        3,
        &tue_ids,
        after_empty("task_success", "mon", &monday),
    );
    let task_wed = descriptor(
        "task",
        &task_policy,
        "task-wed",
        3,
        &wed_ids,
        after_tuesday.clone(),
    );
    let data_tue = descriptor(
        "data",
        &data_policy,
        "data-tue",
        3,
        &tue_ids,
        after_empty("materialization", "mon", &monday),
    );
    let data_wed = descriptor(
        "data",
        &data_policy,
        "data-wed",
        3,
        &wed_ids,
        after_tuesday,
    );

    // The scope policy must be the order itself; a swapped predicate, a
    // wrong prior window or a nonempty batch as the empty origin cannot bind.
    call(
        &descriptor(
            "data",
            &task_policy,
            "data-tue",
            3,
            &tue_ids,
            after_empty("materialization", "mon", &monday),
        ),
        "bind",
        2,
    );
    let shifted = flow_store::native_task::capture_order::CompletedEmptyOrder {
        prior_window: window("sun"),
        next_window: window("tue"),
        condition: Condition::TaskSuccess,
    }
    .policy_digest()
    .unwrap();
    call(
        &descriptor(
            "task",
            &shifted,
            "task-tue",
            3,
            &tue_ids,
            after_empty("task_success", "sun", &monday),
        ),
        "bind",
        2,
    );
    call(
        &descriptor(
            "task",
            &task_policy,
            "task-tue",
            3,
            &tue_ids,
            after_empty("task_success", "mon", &tuesday),
        ),
        "bind",
        2,
    );
    assert_eq!(call(&task_tue, "bind", 0)["status"], "bound");
    assert_eq!(call(&data_tue, "bind", 0)["status"], "bound");
    // Neither scope accepts a plain initial declaration or the other's
    // predicate in place of its own.
    call(
        &descriptor(
            "data",
            &data_policy,
            "data-bypass",
            3,
            &tue_ids,
            json!({"kind":"initial","first":pin(&tuesday)}),
        ),
        "submit",
        2,
    );
    call(
        &descriptor(
            "data",
            &data_policy,
            "data-bypass",
            3,
            &tue_ids,
            after_empty("task_success", "mon", &monday),
        ),
        "submit",
        2,
    );
    for descriptor in [&task_tue, &task_wed, &data_tue, &data_wed] {
        assert_eq!(call(descriptor, "submit", 0)["status"], "submitted");
    }
    // Same history, different predicate.
    let task_tue_receipt = call(&task_tue, "run", 0);
    assert_eq!(task_tue_receipt["status"], "accepted");
    for _ in 0..2 {
        assert_eq!(call(&data_tue, "run", 1)["status"], "not_admitted");
        assert_eq!(call(&data_tue, "resolve", 1)["status"], "unconfirmed");
    }
    // Wednesday follows its own previous nonempty batch in each scope.
    let task_wed_receipt = call(&task_wed, "run", 0);
    assert_eq!(task_wed_receipt["status"], "accepted");
    assert_eq!(call(&data_wed, "run", 1)["status"], "not_admitted");
    assert_eq!(call(&task_tue, "resolve", 0), task_tue_receipt);
    assert_eq!(call(&task_tue, "run", 0), task_tue_receipt);

    // Independent read-only oracle over the same files.
    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    let monday_pin = flow_core::capture_order::InitialBoundary {
        revision: 1,
        commit: monday["commit"].as_str().unwrap(),
    };
    let empty = reader
        .read_completed_empty_capture(source, monday_pin, &window("mon"))
        .unwrap()
        .expect("exact Monday empty receipt");
    // The task succeeded, and it produced no materialization.
    assert_eq!(
        empty.completion.status,
        flow_model::native_task::OutcomeStatus::Succeeded
    );
    assert!(
        reader
            .materializations(&empty.completion.commit)
            .unwrap()
            .is_empty()
    );
    let task = scope_for("task");
    for (input, receipt) in [&tue_ids, &wed_ids]
        .into_iter()
        .zip([&task_tue_receipt, &task_wed_receipt])
    {
        assert_eq!(
            reader.consumed_input(&task, &input[0]).unwrap().as_deref(),
            receipt["commit"].as_str()
        );
        let accepted = reader
            .lookup(receipt["commit"].as_str().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(accepted.completion.fence.epoch, 1);
    }
    let data = scope_for("data");
    for input in [&tue_ids, &wed_ids] {
        assert!(reader.consumed_input(&data, &input[0]).unwrap().is_none());
    }
    assert_eq!(inboxes["task"].effect_count().unwrap(), 2);
    assert_eq!(inboxes["data"].effect_count().unwrap(), 0);
}
