//! R32-W23 through the installed inbox operator: sparse order skips a day
//! with no completed poll, while a dense-calendar scope waits for the exact
//! completed-empty receipt of every calendar slot between two batches.
use super::*;

#[test]
fn dense_calendar_waits_for_explicit_empty_coverage_while_sparse_proceeds() {
    dense_calendar_journey(Path::new(env!("CARGO_BIN_EXE_flow-local")));
}

#[test]
#[ignore = "requires the independently verified wheel-installed flow-local executable"]
fn wheel_installed_dense_calendar_waits_for_explicit_empty_coverage() {
    dense_calendar_journey(&installed_engine());
}

fn cas_files(root: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path);
            } else {
                files.push(path);
            }
        }
    }
    files.sort();
    files
}

fn dense_calendar_journey(engine: &Path) {
    let parent = std::env::temp_dir().canonicalize().unwrap();
    let root = Scratch(parent.join(format!("rf-dense-calendar-{}", std::process::id())));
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
    // Trusted schedule preparation pins one exact source window per civil day.
    let window = |day: &str| blob_digest(format!("orders-utc-v1:{day}").as_bytes());
    let calendar: Vec<String> = ["mon", "tue", "wed", "thu", "fri"]
        .into_iter()
        .map(window)
        .collect();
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
        assert_eq!(
            response["materializations"].as_array().unwrap().len(),
            usize::from(batch)
        );
        response
    };
    // Monday and Wednesday land; no Tuesday poll has completed.
    let monday = capture(0, "mon", true);
    let wednesday = capture(1, "wed", true);
    let pin =
        |response: &Value| json!({"revision":response["revision"],"commit":response["commit"]});
    let ids = |response: &Value| -> Vec<String> {
        serde_json::from_value(response["materializations"].clone()).unwrap()
    };
    let readers = BTreeMap::from([(schema.clone(), blob_digest(b"reader"))]);
    let sparse_policy = blob_digest(b"sparse-orders-policy");
    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    // Read the dense policy digest exactly as the native store derives it.
    let dense_calendar = flow_store::native_task::capture_order::DenseCalendarOrder {
        windows: calendar.clone(),
    };
    let dense_policy = dense_calendar.policy_digest().unwrap();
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
    let inboxes: BTreeMap<&str, Inbox> = ["sparse", "dense"]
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
    let dense_calendar_json = json!({"windows":calendar});
    let initial = |calendar: Option<&Value>| {
        let mut order = json!({"kind":"initial","first":pin(&monday)});
        if let Some(calendar) = calendar {
            order["calendar"] = calendar.clone();
        }
        order
    };
    let after = |calendar: Option<&Value>| {
        let mut order = json!({"kind":"after","prior":pin(&monday),"first":pin(&wednesday)});
        if let Some(calendar) = calendar {
            order["calendar"] = calendar.clone();
        }
        order
    };
    let (mon_ids, wed_ids) = (ids(&monday), ids(&wednesday));
    let dense = Some(&dense_calendar_json);
    let sparse_mon = descriptor(
        "sparse",
        &sparse_policy,
        "sparse-mon",
        1,
        &mon_ids,
        initial(None),
    );
    let sparse_wed = descriptor(
        "sparse",
        &sparse_policy,
        "sparse-wed",
        2,
        &wed_ids,
        after(None),
    );
    let dense_mon = descriptor(
        "dense",
        &dense_policy,
        "dense-mon",
        1,
        &mon_ids,
        initial(dense),
    );
    let dense_wed = descriptor(
        "dense",
        &dense_policy,
        "dense-wed",
        2,
        &wed_ids,
        after(dense),
    );

    // The dense selection policy must be the calendar; a shifted calendar
    // whose first slot is not the origin batch's window is refused.
    call(
        &descriptor(
            "dense",
            &sparse_policy,
            "dense-mon",
            1,
            &mon_ids,
            initial(dense),
        ),
        "bind",
        2,
    );
    let shifted = json!({"windows":calendar[1..]});
    let shifted_policy = flow_store::native_task::capture_order::DenseCalendarOrder {
        windows: calendar[1..].to_vec(),
    }
    .policy_digest()
    .unwrap();
    call(
        &descriptor(
            "dense",
            &shifted_policy,
            "dense-mon",
            1,
            &mon_ids,
            initial(Some(&shifted)),
        ),
        "bind",
        2,
    );
    assert_eq!(call(&dense_mon, "bind", 0)["status"], "bound");
    assert_eq!(call(&sparse_mon, "bind", 0)["status"], "bound");
    // A sparse declaration in the dense scope, a calendar omitting Tuesday,
    // or a dense recipe in the sparse scope cannot be submitted.
    call(
        &descriptor(
            "dense",
            &dense_policy,
            "dense-bypass",
            2,
            &wed_ids,
            after(None),
        ),
        "submit",
        2,
    );
    let without_tuesday: Vec<_> = [0, 2, 3, 4].map(|i| calendar[i].clone()).to_vec();
    let without_tuesday_policy = flow_store::native_task::capture_order::DenseCalendarOrder {
        windows: without_tuesday.clone(),
    }
    .policy_digest()
    .unwrap();
    call(
        &descriptor(
            "dense",
            &without_tuesday_policy,
            "dense-bypass",
            2,
            &wed_ids,
            after(Some(&json!({"windows":without_tuesday}))),
        ),
        "submit",
        2,
    );
    call(
        &descriptor(
            "sparse",
            &sparse_policy,
            "sparse-bypass",
            2,
            &wed_ids,
            after(dense),
        ),
        "submit",
        2,
    );
    for descriptor in [&sparse_mon, &sparse_wed, &dense_mon, &dense_wed] {
        assert_eq!(call(descriptor, "submit", 0)["status"], "submitted");
    }
    for successor in [&sparse_wed, &dense_wed] {
        assert_eq!(call(successor, "run", 1)["status"], "not_admitted");
    }
    let sparse_mon_receipt = call(&sparse_mon, "run", 0);
    let dense_mon_receipt = call(&dense_mon, "run", 0);
    assert_eq!(sparse_mon_receipt["status"], "accepted");
    assert_eq!(dense_mon_receipt["status"], "accepted");
    // Sparse order: an absent Tuesday poll is no fictitious required file.
    let sparse_wed_receipt = call(&sparse_wed, "run", 0);
    assert_eq!(sparse_wed_receipt["status"], "accepted");
    // Dense order: Monday is confirmed, but Tuesday lacks explicit coverage.
    assert_eq!(call(&dense_wed, "run", 1)["status"], "not_admitted");
    assert_eq!(call(&dense_wed, "resolve", 1)["status"], "unconfirmed");
    // A completed-empty poll of another day is not Tuesday's coverage, and
    // a proven empty poll installs no CAS file.
    let cas_before = cas_files(&cas_path);
    capture(2, "sat", false);
    assert_eq!(call(&dense_wed, "run", 1)["status"], "not_admitted");
    // Tuesday's exact completed-empty receipt is the explicit coverage.
    let tuesday = capture(3, "tue", false);
    assert_eq!(cas_files(&cas_path), cas_before);
    let dense_wed_receipt = call(&dense_wed, "run", 0);
    assert_eq!(dense_wed_receipt["status"], "accepted");
    assert_eq!(call(&dense_wed, "resolve", 0), dense_wed_receipt);
    assert_eq!(call(&dense_wed, "run", 0), dense_wed_receipt);

    // Independent read-only oracle over the same files.
    let tuesday_pin = flow_core::capture_order::InitialBoundary {
        revision: 4,
        commit: tuesday["commit"].as_str().unwrap(),
    };
    let empty = reader
        .read_completed_empty_capture(source, tuesday_pin, &window("tue"))
        .unwrap()
        .expect("exact Tuesday empty receipt");
    assert!(
        reader
            .materializations(&empty.completion.commit)
            .unwrap()
            .is_empty()
    );
    assert!(
        reader
            .lookup_bundle(&empty.completion.commit)
            .unwrap()
            .is_none()
    );
    for (consumer, receipts) in [
        ("sparse", [&sparse_mon_receipt, &sparse_wed_receipt]),
        ("dense", [&dense_mon_receipt, &dense_wed_receipt]),
    ] {
        let scope = scope_for(consumer);
        for (input, receipt) in [&mon_ids, &wed_ids].into_iter().zip(receipts) {
            assert_eq!(
                reader.consumed_input(&scope, &input[0]).unwrap().as_deref(),
                receipt["commit"].as_str()
            );
            let accepted = reader
                .lookup(receipt["commit"].as_str().unwrap())
                .unwrap()
                .unwrap();
            // Waiting spent no attempt.
            assert_eq!(accepted.completion.fence.epoch, 1);
        }
        assert_eq!(inboxes[consumer].effect_count().unwrap(), 2);
    }
}
