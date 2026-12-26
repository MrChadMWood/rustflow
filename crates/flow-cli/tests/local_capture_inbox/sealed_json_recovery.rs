use super::*;
use flow_runtime::capture_inbox::{InboxBinding, InboxDelivery};
use std::{
    fs::OpenOptions,
    os::unix::fs::OpenOptionsExt,
    process::{Child, Stdio},
};

// The stock append inbox derives these; the test re-derives them to admit
// one delivery exactly as `append-inbox-record` would and then lose it.
const INBOX: &str = "sealed-json-append-inbox-v1";
const POLICY: &[u8] = b"rustflow/sealed-json-inbox/append-once-per-materialization/v1";
const READER: &[u8] = b"rustflow/sealed-json-inbox/verified-landing-bytes/v1";
/// Outlives the test on a loaded host: the lease ends only when the test
/// expires it (`expire_leases`), never because process launches were slow.
const LEASE_MS: u32 = 600_000;

struct Service(Child);
impl Drop for Service {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Lost {
    inbox: PathBuf,
    incarnation: String,
    plan: PathBuf,
    commit: String,
    materialization: String,
    id: InvocationId,
    attempt: String,
    intent: ProtectedConsumptionIntent,
    writes: WriteSet,
    scope: String,
}

/// R32-P29/P30 native: an admitted SQLite append-inbox delivery whose worker
/// is lost becomes an inspectable `PriorDispatchUnresolved` hold through the
/// public `append-inbox-recover`. Existing operator paths then address the
/// hold: reconciliation returns the original receipt, and an operator seal
/// records non-start. No path dispatches the original operation again.
#[test]
fn lost_append_inbox_delivery_recovers_to_a_resolvable_hold() {
    let engine = Path::new(env!("CARGO_BIN_EXE_flow-local"));
    let operator = Path::new(env!("CARGO_BIN_EXE_rflow"));
    let parent = Path::new("/tmp/opencode");
    let parent = if parent.is_dir() {
        parent.to_owned()
    } else {
        std::env::temp_dir()
    }
    .canonicalize()
    .unwrap();
    let root = Scratch(parent.join(format!("rf-append-recover-{}", std::process::id())));
    fs::DirBuilder::new().mode(0o700).create(&root.0).unwrap();
    let workspace = root.0.join("capture");
    let db = workspace.join("native.sqlite");
    let declaration = root.0.join("declaration.py");
    private(&declaration, DECLARATION);
    let capture = |verb: &str, operands: &[&dyn AsRef<std::ffi::OsStr>], input, code| {
        let mut cmd = Command::new(engine);
        cmd.current_dir(&root.0)
            .args(["capture", verb])
            .arg(&workspace);
        for operand in operands {
            cmd.arg(operand);
        }
        run(cmd, input, code)
    };
    let recovery = |args: &[&dyn AsRef<std::ffi::OsStr>], code| {
        let mut cmd = Command::new(engine);
        cmd.current_dir(&root.0).arg("recovery");
        for arg in args {
            cmd.arg(arg);
        }
        cmd.arg("--json");
        run(cmd, None, code)
    };
    let init = capture("init", &[], None, 0);
    let deployment = json!({"namespace":init["namespace"],"incarnation":init["incarnation"]});
    let namespace = init["namespace"].as_str().unwrap().to_owned();

    // Regression: the installed adapter lists holds, also on an empty store.
    let empty = recovery(&[&"list", &db, &"--limit", &"8"], 0);
    assert_eq!(
        empty["data"],
        json!({"holds":[],"scanned":0,"next":null}),
        "{empty}"
    );
    for limit in ["0", "257"] {
        let refused = recovery(&[&"list", &db, &"--limit", &limit], 2);
        assert_eq!(refused["error"]["code"], "INVALID_ARGUMENTS");
    }

    let columns = json!([["available", "integer"], ["sku", "string"]]);
    let schema = blob_digest(
        &serde_json::to_vec(&json!(["rustflow/sealed-json-rows-schema/v1", columns])).unwrap(),
    );
    let cursor = |revision: i64| blob_digest(&revision.to_be_bytes());
    let snapshot = root.0.join("snapshot.json");
    let mut revision = 0;
    let mut poll = |name: &str, available: u32| {
        let bytes = format!("[{{\"sku\":\"A-17\",\"available\":{available}}}]");
        private(&snapshot, bytes.as_bytes());
        let plan = root.0.join(format!("{name}.plan.json"));
        let details = json!({
            "version":3, "mode":"sealed-json-rows-v1", "deployment":deployment,
            "source":SOURCE, "expected_revision":revision,
            "expected_cursor": (revision != 0).then(|| cursor(revision)),
            "next_cursor":cursor(revision + 1), "window":blob_digest(name.as_bytes()),
            "schema":schema, "columns":columns, "coverage":"batch",
            "declaration_sha256":blob_digest(DECLARATION), "snapshot":snapshot,
            "snapshot_sha256":blob_digest(bytes.as_bytes()), "snapshot_bytes":bytes.len(),
        });
        private(&plan, &serde_json::to_vec(&details).unwrap());
        let report = capture(
            "task-poll",
            &[&plan, &snapshot, &"sealed-json-declaration"],
            Some(DECLARATION),
            0,
        );
        revision += 1;
        assert_eq!(report["revision"], revision);
        (plan, report)
    };
    let landings: Vec<_> = ["reconcile", "seal", "authorized"]
        .iter()
        .zip([2, 3, 5])
        .map(|(name, available)| (*name, poll(name, available)))
        .collect();

    let readers = BTreeMap::from([(schema.clone(), blob_digest(READER))]);
    let policy = blob_digest(POLICY);
    let mut store = SqliteTaskStore::open(&db).unwrap();
    let worker = store.register_worker("lost-delivery").unwrap();
    let key = |value: &str| StableKey::new(value).unwrap();
    let lost: Vec<Lost> = landings
        .iter()
        .map(|(name, (plan, report))| {
            let inbox = root.0.join(format!("{name}.sqlite"));
            let binding = capture("append-inbox-init", &[&inbox], None, 0);
            let incarnation = binding["target_incarnation"].as_str().unwrap().to_owned();
            let materialization = report["materializations"][0].as_str().unwrap().to_owned();
            let cut = report["revision"].as_i64().unwrap();
            let scope =
                ConsumptionScope::new(&namespace, INBOX, INBOX, &incarnation, NonZeroU64::MIN)
                    .unwrap();
            let writes =
                WriteSet::new(key(&namespace), &[WriteScope::Resource(key(&incarnation))]).unwrap();
            let operation = scope.application_digest(&materialization).unwrap();
            let id = InvocationId {
                run: INBOX.into(),
                revision: operation.clone(),
                task: "record".into(),
            };
            let request = CaptureSelectionRequest {
                consumer: INBOX,
                target: INBOX,
                target_incarnation: &incarnation,
                generation: NonZeroU64::MIN,
                policy: &policy,
                source: SOURCE,
                cut,
                after: cut - 1,
                limit: 1,
                readers: &readers,
                exact_inputs: Some(std::slice::from_ref(&materialization)),
            };
            let exact = ExactCaptureRequest::from_request(&request).unwrap();
            let deployment = store.deployment().clone();
            InboxDelivery::submit(
                &mut store,
                InboxBinding {
                    deployment: &deployment,
                    path: &inbox,
                    scope: &scope,
                    writes: &writes,
                },
                id.clone(),
                policy.clone(),
                &exact,
            )
            .unwrap();
            let selection = store.plan_capture_inputs(&request).unwrap();
            let intent = ProtectedConsumptionIntent::for_selection(&selection, &operation).unwrap();
            let admission = protected_admission(&selection, &operation, writes.clone()).unwrap();
            // Admitted, and authorized except for "seal"; then the delivering
            // worker is lost. "seal" is lost between reservation and
            // authorization, so it never started.
            let fence = store
                .reserve_gated_consumption(&id, &worker, LEASE_MS, &admission, &intent)
                .unwrap()
                .unwrap();
            if *name != "seal" {
                assert!(store.authorize_gated_dispatch(&fence).unwrap());
            }
            assert_eq!(fence.epoch, 1);
            Lost {
                inbox,
                incarnation,
                plan: plan.clone(),
                commit: report["commit"].as_str().unwrap().to_owned(),
                materialization,
                id,
                attempt: fence.attempt,
                intent,
                writes,
                scope: scope.digest(),
            }
        })
        .collect();
    drop(store);
    let pins = |lost: &Lost| -> Vec<std::ffi::OsString> {
        vec![
            lost.plan.clone().into(),
            lost.commit.clone().into(),
            lost.materialization.clone().into(),
            lost.incarnation.clone().into(),
        ]
    };
    let recover = |lost: &Lost| {
        let mut cmd = Command::new(engine);
        cmd.current_dir(&root.0)
            .args(["capture", "append-inbox-recover"])
            .arg(&workspace)
            .args(pins(lost));
        run(cmd, None, 0)
    };
    let record = |lost: &Lost, code| {
        let mut cmd = Command::new(engine);
        cmd.current_dir(&root.0)
            .args(["capture", "append-inbox-record"])
            .arg(&workspace)
            .args(pins(lost))
            .arg(&lost.inbox);
        run(cmd, None, code)
    };
    let attempts = |lost: &Lost| {
        let reader = SqliteTaskStore::open_read_only(&db).unwrap();
        (
            reader.inspect_hold(&lost.id).unwrap(),
            reader.consumed_input(
                &ConsumptionScope::new(
                    &namespace,
                    INBOX,
                    INBOX,
                    &lost.incarnation,
                    NonZeroU64::MIN,
                )
                .unwrap(),
                &lost.materialization,
            ),
        )
    };
    let hold_record = |lost: &Lost| {
        let mut cmd = Command::new(engine);
        cmd.current_dir(&root.0)
            .arg("recovery")
            .arg("hold")
            .arg(&db)
            .args([&lost.id.run, &lost.id.revision, &lost.id.task])
            .arg("--json");
        run(cmd, None, 0)["data"].clone()
    };

    // Before lease expiry, nothing is converted and nothing is repeated.
    for lost in &lost {
        assert_eq!(
            recover(lost),
            json!({"version":1,"status":"unconfirmed","invocation":lost.id})
        );
        record(lost, 2);
        assert_eq!(hold_record(lost)["found"], false);
        let inbox = Inbox::open_reader(&lost.inbox, &lost.scope, &lost.writes).unwrap();
        assert_eq!(inbox.effect_count().unwrap(), 0);
    }
    // Lose the delivering worker's leases deterministically: move their
    // database-clock deadlines into the past instead of sleeping past them.
    expire_leases(&db, &lost);

    let mut holds = Vec::new();
    for lost in &lost {
        let held = recover(lost);
        assert_eq!(held["status"], "held", "{held}");
        assert_eq!(held["invocation"], json!(lost.id));
        assert_eq!(
            held["hold"],
            json!({"attempt":lost.attempt,"epoch":1,"generation":held["hold_generation"],
                "reason":"prior_dispatch_unresolved"})
        );
        // Idempotent: the same hold, no new attempt or generation.
        assert_eq!(recover(lost), held);
        let inspected = hold_record(lost);
        assert_eq!(inspected["found"], true);
        assert_eq!(
            inspected["record"]["summary"]["attempt"],
            json!(lost.attempt)
        );
        assert_eq!(inspected["record"]["summary"]["epoch"], 1);
        assert_eq!(
            inspected["record"]["summary"]["reason"]["kind"],
            "prior_dispatch_unresolved"
        );
        assert_eq!(
            inspected["record"]["scopes"],
            json!([{"kind":"resource","name":lost.incarnation}])
        );
        // The held write scope still refuses the original delivery.
        record(lost, 2);
        assert_eq!(recover(lost), held);
        holds.push(held["hold_generation"].as_i64().unwrap());
    }
    let listed = recovery(&[&"list", &db, &"--limit", &"16"], 0)["data"].clone();
    let mut listed_attempts: Vec<_> = listed["holds"]
        .as_array()
        .unwrap()
        .iter()
        .map(|hold| hold["attempt"].as_str().unwrap().to_owned())
        .collect();
    listed_attempts.sort();
    let mut expected: Vec<_> = lost.iter().map(|lost| lost.attempt.clone()).collect();
    expected.sort();
    assert_eq!(listed_attempts, expected, "{listed}");

    let uid = rustix::process::geteuid().as_raw();
    let socket = root.0.join("operator.sock");
    let config = root.0.join("operator.json");
    let incarnation = init["incarnation"].as_str().unwrap();
    // Reconciliation and seal run through the installed console (`flow-local`);
    // the assessed stop service exists only in the source-built `rflow`.
    let binary = |action: &str| {
        if action.contains("stop") {
            operator
        } else {
            engine
        }
    };
    let serve = |lost: &Lost, action: &str, extra: Option<(&str, Value)>, inbox: bool| {
        let mut document = json!({"version":1,"socket":socket,"native_db":db,"peer_uid":uid,
            "actor":"operator","reason":"reviewed","namespace":namespace,"incarnation":incarnation,
            "run":lost.id.run,"revision":lost.id.revision,"task":lost.id.task,
            "writes":[{"kind":"resource","name":lost.incarnation}]});
        if inbox {
            document["inbox_db"] = json!(lost.inbox);
            document["destination_scope"] = json!(lost.scope);
        }
        if let Some((field, value)) = extra {
            document[field] = value;
        }
        let _ = fs::remove_file(&config);
        OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&config)
            .unwrap()
            .write_all(&serde_json::to_vec(&document).unwrap())
            .unwrap();
        let server = Service(
            Command::new(binary(action))
                .arg("recovery")
                .arg(action)
                .arg(&config)
                .arg("--json")
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        while !fs::symlink_metadata(&socket).is_ok_and(|m| m.permissions().mode() & 0o7777 == 0o600)
        {
            assert!(Instant::now() < deadline, "operator service did not listen");
            std::thread::sleep(Duration::from_millis(10));
        }
        server
    };
    let client_result = |lost: &Lost, action: &str, generation: i64| {
        let output = Command::new(binary(action))
            .arg("recovery")
            .arg(action)
            .arg(&socket)
            .args([
                &uid.to_string(),
                &namespace,
                incarnation,
                &lost.id.run,
                &lost.id.revision,
                &lost.id.task,
                &lost.attempt,
                &generation.to_string(),
                "--json",
            ])
            .output()
            .unwrap();
        (
            output.status.success(),
            serde_json::from_slice::<Value>(&output.stdout).unwrap(),
        )
    };
    let client = |lost: &Lost, action: &str, generation: i64| {
        let (success, envelope) = client_result(lost, action, generation);
        assert!(success, "{envelope}");
        envelope["data"].clone()
    };

    // Reconcile: the destination committed the original operation but the
    // lost worker never confirmed it. Reconciliation accepts the original
    // attempt; the public route then replays its receipt.
    let original = &lost[0];
    let mut inbox = Inbox::open_writer(&original.inbox, &original.scope, &original.writes).unwrap();
    let confirmation = inbox.apply(&original.intent, &original.writes).unwrap();
    let mut server = serve(original, "serve-inbox-once", None, true);
    assert_eq!(
        client(original, "reconcile-inbox", holds[0])["reconciled"],
        true
    );
    assert!(server.0.wait().unwrap().success());
    let replay = record(original, 0);
    assert_eq!(replay["status"], "accepted");
    assert_eq!(
        replay["receipt"]["completion"]["fence"]["attempt"],
        json!(original.attempt)
    );
    assert_eq!(replay["receipt"]["completion"]["fence"]["epoch"], 1);
    assert_eq!(
        replay["confirmation"]["receipt_digest"],
        json!(confirmation.receipt_digest())
    );
    assert_eq!(recover(original), replay);
    assert_eq!(attempts(original).0, None);
    assert_eq!(inbox.effect_count().unwrap(), 1);
    let audit = recovery(
        &[
            &"reconciliation",
            &db,
            &original.id.run,
            &original.id.revision,
            &original.id.task,
        ],
        0,
    );
    assert_eq!(audit["data"]["found"], true, "{audit}");
    assert_eq!(
        audit["data"]["record"]["original"]["summary"]["attempt"],
        json!(original.attempt)
    );
    assert_eq!(audit["data"]["record"]["actor"], "operator");

    // Non-start: the gate was reserved but authorization never committed.
    // The operator seal records non-start for the exact hold. It keeps the
    // hold and its write scope; the original operation is not repeated.
    // (`stop-and-release-inbox` refuses a gated original by design.)
    let sealed = &lost[1];
    let mut server = serve(
        sealed,
        "serve-seal-once",
        Some((
            "seal",
            json!({"attempt":sealed.attempt,"hold_generation":holds[1],"epoch":1,
                "hold_reason":"prior_dispatch_unresolved"}),
        )),
        false,
    );
    assert_eq!(
        client(sealed, "seal-non-start", holds[1])["sealed_without_authorization"],
        true
    );
    assert!(server.0.wait().unwrap().success());
    let seal = recovery(
        &[
            &"seal",
            &db,
            &sealed.id.run,
            &sealed.id.revision,
            &sealed.id.task,
        ],
        0,
    );
    assert_eq!(
        seal["data"]["record"]["decision"],
        "sealed_without_authorization"
    );
    assert_eq!(
        seal["data"]["record"]["original"]["summary"]["attempt"],
        json!(sealed.attempt)
    );
    record(sealed, 2);
    let still = recover(sealed);
    assert_eq!(still["status"], "held");
    assert_eq!(still["hold_generation"], holds[1]);
    let inbox = Inbox::open_reader(&sealed.inbox, &sealed.scope, &sealed.writes).unwrap();
    assert_eq!(inbox.effect_count().unwrap(), 0);
    assert!(matches!(attempts(sealed).1, Ok(None)));

    // Exclusion-only release through the installed adapter is refused for
    // this dedicated destination-confirmation route: it keeps its own
    // operator lifecycle. The hold, its scope and the refusal all persist.
    let authorized = &lost[2];
    let held = recover(authorized);

    // Regression: the assessed stop refuses a gated original before writing
    // anything. It reports a definite route refusal, not an unknown outcome,
    // and leaves no inbox stop record, release audit or changed hold.
    let mut server = serve(
        authorized,
        "serve-inbox-stop-once",
        Some((
            "stop",
            json!({"attempt":authorized.attempt,"hold_generation":holds[2]}),
        )),
        true,
    );
    let (success, refused) = client_result(authorized, "stop-and-release-inbox", holds[2]);
    assert!(!success);
    assert_eq!(
        refused["error"]["code"], "INBOX_RELEASE_ROUTE_REFUSED",
        "{refused}"
    );
    assert!(server.0.wait().unwrap().success());
    let reader =
        Inbox::open_reader(&authorized.inbox, &authorized.scope, &authorized.writes).unwrap();
    assert_eq!(reader.terminal(&authorized.intent).unwrap(), None);
    assert_eq!(reader.effect_count().unwrap(), 0);
    assert_eq!(
        SqliteTaskStore::open_read_only(&db)
            .unwrap()
            .lookup_hold_release(&authorized.id)
            .unwrap(),
        None
    );
    assert_eq!(recover(authorized), held);
    let refused = recovery(
        &[
            &"release-without-repeat",
            &db,
            &namespace,
            &incarnation,
            &authorized.id.run,
            &authorized.id.revision,
            &authorized.id.task,
            &authorized.attempt,
            &holds[2].to_string(),
            &"operator",
            &"reviewed",
        ],
        2,
    );
    assert_eq!(refused["error"]["code"], "EXCLUSION_RELEASE_DENIED");
    record(authorized, 2);
    assert_eq!(recover(authorized), held);
    assert_eq!(hold_record(authorized)["found"], true);
    let inbox =
        Inbox::open_reader(&authorized.inbox, &authorized.scope, &authorized.writes).unwrap();
    assert_eq!(inbox.effect_count().unwrap(), 0);
    assert!(matches!(attempts(authorized).1, Ok(None)));
}

fn expire_leases(db: &Path, lost: &[Lost]) {
    let raw = rusqlite::Connection::open(db).unwrap();
    for lost in lost {
        assert_eq!(
            raw.execute(
                "UPDATE attempt SET deadline = 0 WHERE id = ?1",
                [&lost.attempt]
            )
            .unwrap(),
            1
        );
    }
}
