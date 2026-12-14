use super::*;
use std::io::Write;
use std::process::Stdio;

const SOURCE: &str = "sealed-json:inventory";
const DECLARATION: &[u8] = b"from flow_sdk.capture import sealed_json_rows\nfrom flow_sdk.local import task\n\n@task\ndef capture_rows():\n    return sealed_json_rows()\n";

#[test]
fn sealed_json_capture_reopens_and_feeds_exact_inbox() {
    let console = std::env::var_os("RUSTFLOW_TEST_SEALED_JSON_FLOW").map(PathBuf::from);
    journey(
        Path::new(env!("CARGO_BIN_EXE_flow-local")),
        console.as_deref(),
    );
}

#[test]
#[ignore = "requires the console and native engine from the same verified wheel"]
fn wheel_installed_sealed_json_capture_feeds_exact_inbox() {
    let engine = installed_engine();
    let console = PathBuf::from(
        std::env::var_os("RUSTFLOW_TEST_INSTALLED_CATALOG_FLOW").expect("verified flow console"),
    );
    assert!(console.is_absolute() && console.ends_with("bin/flow"));
    assert_eq!(console.ancestors().nth(2), engine.ancestors().nth(6));
    journey(&engine, Some(&console));
}

fn private(path: &Path, bytes: &[u8]) {
    fs::write(path, bytes).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

fn start(
    mut command: Command,
    bytes: Option<&[u8]>,
    code: i32,
    read_stdout: bool,
) -> std::process::Output {
    let mut child = command
        .stdin(if bytes.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(if read_stdout {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    if let Some(bytes) = bytes {
        child.stdin.take().unwrap().write_all(bytes).unwrap();
    }
    let output = child.wait_with_output().unwrap();
    assert_eq!(
        output.status.code(),
        Some(code),
        "{command:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

fn run(command: Command, bytes: Option<&[u8]>, code: i32) -> Value {
    let output = start(command, bytes, code, true);
    if code == 0 || !output.stdout.is_empty() {
        serde_json::from_slice(&output.stdout).unwrap()
    } else {
        Value::Null
    }
}

fn journey(engine: &Path, console: Option<&Path>) {
    let root = Scratch(std::env::temp_dir().canonicalize().unwrap().join(format!(
        "rf-sealed-json-cli-{}-{}",
        std::process::id(),
        console.is_some()
    )));
    fs::DirBuilder::new().mode(0o700).create(&root.0).unwrap();
    let workspace = root.0.join("capture");
    let db = workspace.join("native.sqlite");
    let cas = workspace.join("cas");
    let declaration = root.0.join("declaration.py");
    private(&declaration, DECLARATION);

    let capture_command = |verb, operands: &[&Path], declare: bool| {
        let mut cmd = Command::new(console.unwrap_or(engine));
        cmd.current_dir(&root.0)
            .args(["capture", verb])
            .arg(&workspace)
            .args(operands);
        let mut input = None;
        if declare {
            if console.is_some() {
                cmd.arg("--declaration").arg(&declaration);
            } else {
                cmd.arg("sealed-json-declaration");
                input = Some(DECLARATION);
            }
        }
        (cmd, input)
    };
    let capture = |verb, operands: &[&Path], declare: bool, code| {
        let (cmd, input) = capture_command(verb, operands, declare);
        run(cmd, input, code)
    };
    let init = capture("init", &[], false, 0);
    let deployment = json!({"namespace":init["namespace"],"incarnation":init["incarnation"]});
    let plan = root.0.join("plan.json");
    let passed = root.0.join("accepted-plan.json");
    let snapshot = root.0.join("snapshot.json");
    let other_snapshot = root.0.join("other.json");
    let columns = json!([["available", "integer"], ["sku", "string"]]);
    let schema = blob_digest(
        &serde_json::to_vec(&json!(["rustflow/sealed-json-rows-schema/v1", columns])).unwrap(),
    );
    let cursor = |revision: i64| blob_digest(&revision.to_be_bytes());
    let issue = |source: &str, revision: i64, coverage: &str, bytes: &[u8]| {
        json!({
            "version":3, "mode":"sealed-json-rows-v1", "deployment":deployment,
            "source":source, "expected_revision":revision,
            "expected_cursor": (revision != 0).then(|| cursor(revision)),
            "next_cursor":cursor(revision + 1), "window":blob_digest(b"owner-window"),
            "schema":schema, "columns":columns, "coverage":coverage,
            "declaration_sha256":blob_digest(DECLARATION), "snapshot":snapshot,
            "snapshot_sha256":blob_digest(bytes), "snapshot_bytes":bytes.len(),
        })
    };
    let put_plan = |path: &Path, value: &Value| private(path, &serde_json::to_vec(value).unwrap());
    let poll = |path: &Path, input: &Path, declare, code| {
        capture(
            "ordinary-poll",
            &[Path::new("--plan"), path, Path::new("--snapshot"), input],
            declare,
            code,
        )
    };
    let receipt = |path: &Path, code| {
        capture(
            "ordinary-receipt",
            &[Path::new("--plan"), path],
            false,
            code,
        )
    };
    let bytes = b"[ { \"sku\": \"A-17\", \"available\": 2 } ]\n";
    let first_plan = issue(SOURCE, 0, "batch", bytes);
    put_plan(&passed, &first_plan);
    private(&snapshot, bytes);
    private(&other_snapshot, bytes);
    let mut raw = Command::new(engine);
    raw.args(["capture", "record"]).arg(&workspace).args([
        SOURCE,
        "0",
        &cursor(1),
        &blob_digest(b"owner-window"),
        &schema,
        "empty",
    ]);
    assert!(run(raw, None, 2).is_null()); // Raw recording cannot take over an issued source.
    poll(&passed, &other_snapshot, true, 2);
    poll(&passed, &snapshot, false, 2);
    if console.is_some() {
        let effect = root.0.join("declaration-executed");
        let impure = format!(
            "from pathlib import Path\nPath({:?}).touch()\n{}",
            effect,
            String::from_utf8_lossy(DECLARATION)
        );
        private(&declaration, impure.as_bytes());
        let mut impure_plan = first_plan.clone();
        impure_plan["declaration_sha256"] = json!(blob_digest(impure.as_bytes()));
        put_plan(&plan, &impure_plan);
        poll(&plan, &snapshot, true, 2);
        assert!(!effect.exists());
        private(&declaration, DECLARATION);
    }
    assert_eq!(receipt(&passed, 0)["status"], "unissued");
    let (cmd, input) = capture_command(
        "ordinary-poll",
        &[
            Path::new("--plan"),
            &passed,
            Path::new("--snapshot"),
            &snapshot,
        ],
        true,
    );
    start(cmd, input, 0, false); // Discard the original acknowledgement.
    // Each command is a fresh process. Original acceptance reopens without
    // the source file, declaration or source CAS.
    fs::rename(&snapshot, root.0.join("offline-source")).unwrap();
    fs::rename(&declaration, root.0.join("offline-declaration")).unwrap();
    let offline = root.0.join("offline-cas");
    fs::rename(&cas, &offline).unwrap();
    let first = receipt(&passed, 0);
    assert_eq!(poll(&passed, &snapshot, false, 0), first);
    let mut crossed = first_plan.clone();
    crossed["window"] = json!(blob_digest(b"crossed-window"));
    put_plan(&plan, &crossed);
    assert!(receipt(&plan, 2).is_null());
    fs::rename(&offline, &cas).unwrap();
    fs::rename(root.0.join("offline-declaration"), &declaration).unwrap();
    let first_id = first["materializations"][0].as_str().unwrap().to_owned();

    let empty = b" [ ]\n";
    put_plan(&plan, &issue(SOURCE, 1, "empty", empty));
    private(&snapshot, empty);
    let empty = poll(&plan, &snapshot, true, 0);
    assert_eq!(empty["revision"], 2);
    assert_eq!(empty["materializations"], json!([]));
    let later_bytes = b"[{\"sku\":\"B-19\",\"available\":3}]";
    put_plan(&plan, &issue(SOURCE, 2, "batch", later_bytes));
    private(&snapshot, later_bytes);
    let later = poll(&plan, &snapshot, true, 0);
    let later_id = later["materializations"][0].as_str().unwrap().to_owned();
    let readers = BTreeMap::from([(schema.clone(), blob_digest(b"inventory reader"))]);

    let store = SqliteTaskStore::open_read_only(&db).unwrap();
    let namespace = store.deployment().namespace.as_str();
    let policy = blob_digest(b"identity inbox policy");
    let config = root.0.join("inbox-config.json");
    let operator = |mode, config_value: &Value, code| {
        put_plan(&config, config_value);
        let mut cmd = Command::new(engine);
        cmd.current_dir(&root.0)
            .args(["operator-inbox-delivery", mode])
            .arg(&config);
        run(cmd, None, code)
    };
    let writes = |name: &str| {
        WriteSet::new(
            StableKey::new(namespace).unwrap(),
            &[WriteScope::Resource(StableKey::new(name).unwrap())],
        )
        .unwrap()
    };
    let request = |consumer, cut, after, exact_inputs| CaptureSelectionRequest {
        consumer,
        target: "inventory-inbox",
        target_incarnation: "target-v1",
        generation: NonZeroU64::MIN,
        policy: &policy,
        source: SOURCE,
        cut,
        after,
        limit: 1,
        readers: &readers,
        exact_inputs,
    };
    let inputs = [first_id.clone()];
    let later_inputs = [later_id.clone()];
    let pending = store
        .plan_pending_capture_inputs(&request("ordered", 2, 0, None))
        .unwrap();
    assert_eq!(pending.batches()[0].batch.materializations[0].id, first_id);
    assert_eq!(
        pending.batches()[0].batch.materializations[0]
            .artifact
            .blob_digest(),
        blob_digest(bytes)
    );
    let descriptor = |consumer: &'static str, rev, path: &Path, cut, after, items| {
        let exact =
            ExactCaptureRequest::from_request(&request(consumer, cut, after, Some(items))).unwrap();
        let scope = ConsumptionScope::new(
            namespace,
            consumer,
            "inventory-inbox",
            "target-v1",
            NonZeroU64::MIN,
        )
        .unwrap();
        json!({"version":1,"native_db":db,"inbox_db":path,"artifact_root":cas,
            "namespace":namespace,"incarnation":deployment["incarnation"],"revision":rev,"task":"deliver",
            "selection":exact.canonical_json(),"destination_scope":scope.digest(),"resource":consumer,"byte_limit":4096})
    };
    let ordered = root.0.join("ordered.sqlite");
    let other = root.0.join("other.sqlite");
    let mut initial = descriptor("ordered", "first", &ordered, 2, 0, &inputs);
    initial["order"] = json!({"kind":"initial","first":{"revision":1,"commit":first["commit"]}});
    let mut successor = descriptor("ordered", "later", &ordered, 3, 2, &later_inputs);
    successor["order"] = json!({"kind":"after","prior":{"revision":1,"commit":first["commit"]},
        "first":{"revision":3,"commit":later["commit"]}});
    let independent = descriptor("other", "independent-first", &other, 2, 0, &inputs);
    let ordered_inbox = Inbox::initialize(
        &ordered,
        initial["destination_scope"].as_str().unwrap(),
        &writes("ordered"),
    )
    .unwrap();
    let other_inbox = Inbox::initialize(
        &other,
        independent["destination_scope"].as_str().unwrap(),
        &writes("other"),
    )
    .unwrap();
    assert_eq!(operator("bind", &initial, 0)["status"], "bound");
    assert_eq!(operator("submit", &successor, 0)["status"], "submitted");
    assert_eq!(operator("run", &successor, 1)["status"], "not_admitted");
    assert_eq!(operator("submit", &independent, 0)["status"], "submitted");
    assert_eq!(operator("run", &independent, 0)["status"], "accepted");
    assert_eq!(other_inbox.effect_count().unwrap(), 1);
    assert_eq!(ordered_inbox.effect_count().unwrap(), 0);
    assert_eq!(operator("submit", &initial, 0)["status"], "submitted");
    let delivery = operator("run", &initial, 0);
    assert_eq!(operator("resolve", &initial, 0), delivery);
    assert_eq!(operator("run", &successor, 0)["status"], "accepted");
    assert_eq!(ordered_inbox.effect_count().unwrap(), 2);

    let mut stale = issue(SOURCE, 3, "batch", bytes);
    stale["expected_cursor"] = json!(blob_digest(b"crossed predecessor"));
    put_plan(&plan, &stale);
    private(&snapshot, bytes);
    poll(&plan, &snapshot, true, 2);
    assert_eq!(receipt(&plan, 0)["status"], "unissued");

    let wrong_type = br#"[{"available":"2","sku":"A-17"}]"#;
    put_plan(&plan, &issue(SOURCE, 3, "batch", wrong_type));
    private(&snapshot, wrong_type);
    poll(&plan, &snapshot, true, 2);
    assert_eq!(receipt(&plan, 0)["status"], "held");
    put_plan(&plan, &issue(SOURCE, 3, "batch", bytes));
    private(&snapshot, bytes);
    poll(&plan, &snapshot, true, 2);
    assert_eq!(store.checkpoint(SOURCE).unwrap().revision, 3);
    assert_eq!(receipt(&passed, 0), first);

    put_plan(&plan, &issue("sealed-json:damaged", 0, "batch", bytes));
    let mut damaged = bytes.to_vec();
    damaged[0] = b'{';
    private(&snapshot, &damaged);
    poll(&plan, &snapshot, true, 2);
    assert_eq!(receipt(&plan, 0)["status"], "held");
    assert_eq!(
        store.checkpoint("sealed-json:damaged").unwrap(),
        Checkpoint::default()
    );

    put_plan(&plan, &issue("sealed-json:public-file", 0, "batch", bytes));
    private(&snapshot, bytes);
    fs::set_permissions(&snapshot, fs::Permissions::from_mode(0o644)).unwrap();
    poll(&plan, &snapshot, true, 2);
    assert_eq!(receipt(&plan, 0)["status"], "held");
    assert_eq!(
        store.checkpoint("sealed-json:public-file").unwrap(),
        Checkpoint::default()
    );

    fs::rename(&snapshot, root.0.join("missing-empty-source")).unwrap();
    put_plan(&plan, &issue("sealed-json:missing", 0, "empty", b"[]"));
    poll(&plan, &snapshot, true, 2);
    assert_eq!(receipt(&plan, 0)["status"], "held");
    assert_eq!(
        store.checkpoint("sealed-json:missing").unwrap(),
        Checkpoint::default()
    );
}
