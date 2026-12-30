use super::*;
use std::io::Write;
use std::process::Stdio;

const SOURCE: &str = "sealed-json:inventory";
const DECLARATION: &[u8] = b"from rflow.capture import sealed_json_rows\nfrom rflow.local import task\n\n@task\ndef capture_rows():\n    return sealed_json_rows()\n";

#[path = "sealed_json_recovery.rs"]
mod recovery;
#[path = "sealed_json_stopped.rs"]
mod stopped;

#[test]
fn sealed_json_capture_reopens_and_feeds_exact_inbox() {
    let console = std::env::var_os("RUSTFLOW_TEST_SEALED_JSON_FLOW").map(PathBuf::from);
    journey(
        Path::new(env!("CARGO_BIN_EXE_flow-local")),
        console.as_deref(),
        false,
    );
}

#[test]
fn scheduled_sealed_json_capture_reopens_and_feeds_exact_inbox() {
    let console = std::env::var_os("RUSTFLOW_TEST_SEALED_JSON_FLOW").map(PathBuf::from);
    journey(
        Path::new(env!("CARGO_BIN_EXE_flow-local")),
        console.as_deref(),
        true,
    );
}

#[test]
#[ignore = "requires the console and native engine from the same verified wheel"]
fn wheel_installed_sealed_json_capture_feeds_exact_inbox() {
    installed_journey(false);
}

#[test]
#[ignore = "requires the console and native engine from the same verified wheel"]
fn wheel_installed_scheduled_sealed_json_capture_feeds_exact_inbox() {
    installed_journey(true);
}

fn installed_journey(scheduled: bool) {
    let engine = installed_engine();
    let console = PathBuf::from(
        std::env::var_os("RUSTFLOW_TEST_INSTALLED_CATALOG_FLOW").expect("verified flow console"),
    );
    assert!(console.is_absolute() && console.ends_with("bin/rflow"));
    assert_eq!(console.ancestors().nth(2), engine.ancestors().nth(6));
    journey(&engine, Some(&console), scheduled);
}

fn private(path: &Path, bytes: &[u8]) {
    fs::write(path, bytes).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

fn watch_source(path: &Path) -> std::os::fd::OwnedFd {
    use rustix::fs::inotify::{CreateFlags, WatchFlags, add_watch, init};
    let watch = init(CreateFlags::NONBLOCK | CreateFlags::CLOEXEC).unwrap();
    add_watch(&watch, path, WatchFlags::OPEN).unwrap();
    watch
}

fn assert_source_unopened(watch: std::os::fd::OwnedFd) {
    assert_eq!(
        rustix::io::read(&watch, &mut [0; 256]),
        Err(rustix::io::Errno::AGAIN)
    );
}

fn start(
    command: Command,
    bytes: Option<&[u8]>,
    code: i32,
    read_stdout: bool,
) -> std::process::Output {
    let description = format!("{command:?}");
    let output = run_process(command, bytes, read_stdout);
    assert_eq!(
        output.status.code(),
        Some(code),
        "{description}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

fn run_process(command: Command, bytes: Option<&[u8]>, read_stdout: bool) -> std::process::Output {
    spawn_process(command, bytes, read_stdout)
        .wait_with_output()
        .unwrap()
}

fn spawn_process(
    mut command: Command,
    bytes: Option<&[u8]>,
    read_stdout: bool,
) -> std::process::Child {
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
    child
}

/// Wait until the live child `pid`, or a process it started (the console's
/// engine), has a thread sleeping in SQLite's busy handler
/// (`hrtimer_nanosleep`): it has done its unlocked reads and now waits for the
/// write lock another session holds. A child that has exited (a zombie until
/// its waiter reaps it) is not waited for. The handoff does not otherwise
/// sleep before its claim, so no elapsed time ends this wait. Returns the
/// live processes of that tree (none once the child has exited).
fn wait_for_write_lock(pid: u32) -> Vec<u32> {
    let state = |pid: u32| {
        let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        stat[stat.rfind(')')? + 2..].chars().next()
    };
    let threads = |pid: u32| {
        fs::read_dir(format!("/proc/{pid}/task"))
            .into_iter()
            .flatten()
            .flatten()
            .map(|task| task.path())
            .collect::<Vec<_>>()
    };
    loop {
        if state(pid).is_none_or(|state| matches!(state, 'Z' | 'X')) {
            return Vec::new();
        }
        let mut pending = vec![pid];
        let mut members = Vec::new();
        let mut sleeping = false;
        while let Some(member) = pending.pop() {
            members.push(member);
            for task in threads(member) {
                sleeping |= fs::read_to_string(task.join("wchan"))
                    .is_ok_and(|wchan| wchan == "hrtimer_nanosleep");
                pending.extend(
                    fs::read_to_string(task.join("children"))
                        .unwrap_or_default()
                        .split_whitespace()
                        .filter_map(|child| child.parse::<u32>().ok()),
                );
            }
        }
        if sleeping {
            return members;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}

/// Stop or continue the processes `members` (`STOP` or `CONT`). SQLite's busy
/// handler bounds a lock wait by the sleeps it has made, so a stopped waiter
/// spends none of that bound however long the other handoff takes to start.
fn signal(members: &[u32], signal: &str) {
    if members.is_empty() {
        return;
    }
    // A member may exit between the observation and the signal (kill then
    // reports it); that is not a failure of the race.
    let _ = Command::new("kill")
        .arg(format!("-{signal}"))
        .args(members.iter().map(u32::to_string))
        .status()
        .unwrap();
}

fn run(command: Command, bytes: Option<&[u8]>, code: i32) -> Value {
    let output = start(command, bytes, code, true);
    if code == 0 || !output.stdout.is_empty() {
        serde_json::from_slice(&output.stdout).unwrap()
    } else {
        Value::Null
    }
}

fn journey(engine: &Path, console: Option<&Path>, scheduled: bool) {
    let root = Scratch(std::env::temp_dir().canonicalize().unwrap().join(format!(
        "rf-sealed-json-cli-{}-{}-{scheduled}",
        std::process::id(),
        console.is_some()
    )));
    fs::DirBuilder::new().mode(0o700).create(&root.0).unwrap();
    let workspace = root.0.join("capture");
    let db = workspace.join("native.sqlite");
    let cas = workspace.join("cas");
    let declaration = root.0.join("declaration.py");
    private(&declaration, DECLARATION);

    // The public console translates named flags into positional engine operands.
    let capture_command = |verb, operands: &[(&str, &Path)], declare: bool| {
        let mut cmd = Command::new(console.unwrap_or(engine));
        cmd.current_dir(&root.0)
            .args(["capture", verb])
            .arg(&workspace);
        for (flag, value) in operands {
            if console.is_some() {
                cmd.arg(flag);
            }
            cmd.arg(value);
        }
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
    let capture = |verb, operands: &[(&str, &Path)], declare: bool, code| {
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
            "task-poll",
            &[("--plan", path), ("--snapshot", input)],
            declare,
            code,
        )
    };
    let receipt = |path: &Path, code| capture("task-receipt", &[("--plan", path)], false, code);
    let configure = |path: &Path, details: &Value, day: i64| {
        let mut scheduled_plan = details.clone();
        scheduled_plan["scheduled_day"] = json!(day);
        put_plan(path, &scheduled_plan);
        scheduled_plan
    };
    let register =
        |path: &Path, code| capture("scheduled-register", &[("--plan", path)], false, code);
    let wake = |path: &Path, day: i64| {
        capture(
            "scheduled-wake",
            &[
                ("--plan", path),
                ("--observed-utc", Path::new(&(day * 86400).to_string())),
            ],
            false,
            0,
        )
    };
    let scheduled_command = |path: &Path, evaluation: &str, declare| {
        capture_command(
            "scheduled-poll",
            &[
                ("--plan", path),
                ("--evaluation", Path::new(evaluation)),
                ("--snapshot", &snapshot),
            ],
            declare,
        )
    };
    let scheduled_poll = |path: &Path, evaluation: &str, declare, code| {
        let (cmd, input) = scheduled_command(path, evaluation, declare);
        run(cmd, input, code)
    };
    let enroll = |path: &Path, details: &Value, day| {
        configure(path, details, day);
        assert_eq!(register(path, 0)["status"], "registered");
        let evaluation = wake(path, day);
        assert_eq!(evaluation["status"], "evaluated");
        assert_eq!(evaluation["requests"], 1);
        evaluation["evaluation"].as_str().unwrap().to_owned()
    };
    let day = 21_000;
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
    let first_eval = scheduled.then(|| {
        let watch = watch_source(&snapshot);
        let evaluation = enroll(&passed, &first_plan, day);
        poll(&passed, &snapshot, true, 2);
        receipt(&passed, 2);
        assert_eq!(wake(&passed, day)["status"], "evaluation-replay");
        assert_eq!(wake(&passed, day)["evaluation"], evaluation);
        let another_day = configure(&plan, &first_plan, day + 1);
        assert!(register(&plan, 2).is_null());
        let mut another_plan = another_day;
        another_plan["scheduled_day"] = json!(day);
        another_plan["window"] = json!(blob_digest(b"another plan for this day"));
        put_plan(&plan, &another_plan);
        assert!(register(&plan, 2).is_null());
        assert!(scheduled_poll(&plan, &evaluation, true, 2).is_null());
        assert!(scheduled_poll(&passed, "crossed-evaluation", true, 2).is_null());
        assert_eq!(
            scheduled_poll(&passed, &evaluation, false, 0)["status"],
            "unissued"
        );
        assert_eq!(
            SqliteTaskStore::open_read_only(&db)
                .unwrap()
                .checkpoint(SOURCE)
                .unwrap(),
            Checkpoint::default()
        );
        assert_source_unopened(watch);
        evaluation
    });
    let (cmd, input) = if let Some(evaluation) = &first_eval {
        scheduled_command(&passed, evaluation, true)
    } else {
        capture_command(
            "task-poll",
            &[("--plan", &passed), ("--snapshot", &snapshot)],
            true,
        )
    };
    start(cmd, input, 0, false); // Discard the original acknowledgement.
    // Each command is a fresh process. Original acceptance reopens without
    // the source file, declaration or source CAS.
    fs::rename(&snapshot, root.0.join("offline-source")).unwrap();
    fs::rename(&declaration, root.0.join("offline-declaration")).unwrap();
    let offline = root.0.join("offline-cas");
    fs::rename(&cas, &offline).unwrap();
    let original = || match &first_eval {
        Some(evaluation) => scheduled_poll(&passed, evaluation, false, 0),
        None => receipt(&passed, 0),
    };
    let first = original();
    if first_eval.is_none() {
        assert_eq!(poll(&passed, &snapshot, false, 0), first);
    }
    let mut crossed = first_plan.clone();
    crossed["window"] = json!(blob_digest(b"crossed-window"));
    put_plan(&plan, &crossed);
    if let Some(evaluation) = &first_eval {
        configure(&plan, &crossed, day);
        assert!(scheduled_poll(&plan, evaluation, false, 2).is_null());
    } else {
        assert!(receipt(&plan, 2).is_null());
    }
    fs::rename(&offline, &cas).unwrap();
    fs::rename(root.0.join("offline-declaration"), &declaration).unwrap();
    let first_id = first["materializations"][0].as_str().unwrap().to_owned();

    let empty = b" [ ]\n";
    let empty_plan = issue(SOURCE, 1, "empty", empty);
    put_plan(&plan, &empty_plan);
    private(&snapshot, empty);
    let (empty, empty_eval) = if scheduled {
        let evaluation = enroll(&plan, &empty_plan, day + 1);
        let empty = scheduled_poll(&plan, &evaluation, true, 0);
        let offline_empty = root.0.join("offline-empty");
        fs::rename(&snapshot, &offline_empty).unwrap();
        fs::rename(&cas, &offline).unwrap();
        assert_eq!(scheduled_poll(&plan, &evaluation, false, 0), empty);
        assert_eq!(original(), first);
        fs::rename(&offline, &cas).unwrap();
        (empty, Some(evaluation))
    } else {
        (poll(&plan, &snapshot, true, 0), None)
    };
    assert_eq!(empty["revision"], 2);
    assert_eq!(empty["materializations"], json!([]));
    let later_bytes = b"[{\"sku\":\"B-19\",\"available\":3}]";
    let later_plan = issue(SOURCE, 2, "batch", later_bytes);
    put_plan(&plan, &later_plan);
    private(&snapshot, later_bytes);
    let later = if scheduled {
        let evaluation = enroll(&plan, &later_plan, day + 2);
        scheduled_poll(&plan, &evaluation, true, 0)
    } else {
        poll(&plan, &snapshot, true, 0)
    };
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
    let confirmation = operator("run", &independent, 0);
    assert_eq!(confirmation["status"], "accepted");
    assert_eq!(other_inbox.effect_count().unwrap(), 1);
    assert_eq!(ordered_inbox.effect_count().unwrap(), 0);
    if let Some(path) = std::env::var_os("RUSTFLOW_SEALED_JSON_STOPPED_FIXTURE") {
        let stage = PathBuf::from(path).join(if scheduled { "scheduled" } else { "manual" });
        stopped::stage(
            &stage,
            console.expect("use the exact wheel-installed console"),
            &db,
            &json!({
                "deployment": deployment,
                "batch": first,
                "empty": empty,
                "batch_evaluation": first_eval,
                "empty_evaluation": empty_eval,
                "confirmed_selection": independent["selection"],
                "pending_selection": initial["selection"],
                "confirmation": store.lookup(confirmation["commit"].as_str().unwrap()).unwrap().unwrap(),
            }),
        );
    }
    assert_eq!(operator("submit", &initial, 0)["status"], "submitted");
    let delivery = operator("run", &initial, 0);
    assert_eq!(operator("resolve", &initial, 0), delivery);
    assert_eq!(operator("run", &successor, 0)["status"], "accepted");
    assert_eq!(ordered_inbox.effect_count().unwrap(), 2);

    if scheduled {
        let manual = root.0.join("manual.json");
        for (coverage, rows) in [("empty", b" [] \n".as_slice()), ("batch", bytes.as_slice())] {
            // A failed read deliberately leaves the winner held with an unchanged
            // checkpoint. A valid snapshot would otherwise let the loser read.
            for manual_first in [true, false] {
                let source = format!("sealed-json:{coverage}-hold-{manual_first}");
                let details = issue(&source, 0, coverage, rows);
                let evaluation = enroll(&plan, &details, day);
                put_plan(&manual, &details);
                private(&snapshot, b"bad snapshot");
                if manual_first {
                    poll(&manual, &snapshot, true, 2);
                } else {
                    scheduled_poll(&plan, &evaluation, true, 2);
                }
                private(&snapshot, rows);
                let watch = watch_source(&snapshot);
                poll(&manual, &snapshot, true, 2);
                // A held scheduled attempt is a definite owner, not an
                // unconfirmed completion; manual ownership stays a refusal.
                let (cmd, input) = scheduled_command(&plan, &evaluation, true);
                let refused = start(cmd, input, if manual_first { 2 } else { 7 }, true);
                assert!(refused.stdout.is_empty());
                if !manual_first {
                    assert!(String::from_utf8_lossy(&refused.stderr).contains(
                        "HANDOFF_ALREADY_CLAIMED: another attempt already owns this request and it is held"
                    ));
                }
                assert_source_unopened(watch);
                assert_eq!(
                    receipt(&manual, 0)["status"],
                    if manual_first { "held" } else { "unissued" }
                );
                assert_eq!(
                    scheduled_poll(&plan, &evaluation, false, 0)["status"],
                    if manual_first { "unissued" } else { "held" }
                );
                assert_eq!(store.checkpoint(&source).unwrap(), Checkpoint::default());
            }

            let source = format!("sealed-json:{coverage}-stale");
            let details = issue(&source, 0, coverage, rows);
            let evaluation = enroll(&plan, &details, day);
            put_plan(&manual, &details);
            private(&snapshot, rows);
            assert_eq!(poll(&manual, &snapshot, true, 0)["status"], "accepted");
            scheduled_poll(&plan, &evaluation, true, 2);
            assert_eq!(
                scheduled_poll(&plan, &evaluation, false, 0)["status"],
                "unissued"
            );
            assert_eq!(store.checkpoint(&source).unwrap().revision, 1);

            let source = format!("sealed-json:{coverage}-race");
            let details = issue(&source, 0, coverage, rows);
            let evaluation = enroll(&plan, &details, day);
            let mut competing = details;
            competing["window"] = json!(blob_digest(b"manual race plan"));
            put_plan(&manual, &competing);
            private(&snapshot, rows);
            let (manual_cmd, manual_input) = capture_command(
                "task-poll",
                &[("--plan", &manual), ("--snapshot", &snapshot)],
                true,
            );
            let (schedule_cmd, schedule_input) = scheduled_command(&plan, &evaluation, true);
            let barrier = std::sync::Barrier::new(2);
            let (manual_result, schedule_result) = std::thread::scope(|scope| {
                let manual = scope.spawn(|| {
                    barrier.wait();
                    run_process(manual_cmd, manual_input, true)
                });
                barrier.wait();
                let scheduled = run_process(schedule_cmd, schedule_input, true);
                (manual.join().unwrap(), scheduled)
            });
            let mut exits = [manual_result.status.code(), schedule_result.status.code()];
            exits.sort();
            assert_eq!(
                exits,
                [Some(0), Some(2)],
                "manual: {}; scheduled: {}",
                String::from_utf8_lossy(&manual_result.stderr),
                String::from_utf8_lossy(&schedule_result.stderr)
            );
            assert_eq!(store.checkpoint(&source).unwrap().revision, 1);
            let manual_receipt = receipt(&manual, 0);
            let scheduled_receipt = scheduled_poll(&plan, &evaluation, false, 0);
            let (winner, loser) = if manual_result.status.success() {
                (manual_receipt, scheduled_receipt)
            } else {
                (scheduled_receipt, manual_receipt)
            };
            assert_eq!(winner["status"], "accepted");
            assert_eq!(loser["status"], "unissued");
            assert_eq!(
                winner["materializations"].as_array().unwrap().len(),
                usize::from(coverage == "batch")
            );

            // Two handoffs of the same scheduled occurrence at once. The claim
            // loser claims and reads nothing: it returns the winner's original
            // receipt once accepted, or the definite HANDOFF_ALREADY_CLAIMED
            // conflict while the winner is unsettled, never "not confirmed".
            // In the first rounds a separate session holds the SQLite write
            // lock until both handoffs have read the unissued occurrence and
            // wait in SQLite's busy handler for the claim's write lock (or
            // have exited), so both reach the claim and exactly one loses it.
            // That observed state, not a sleep, releases the lock.
            let mut outcomes = std::collections::BTreeSet::new();
            for round in 0..6 {
                let source = format!("sealed-json:{coverage}-same-race-{round}");
                let details = issue(&source, 0, coverage, rows);
                let evaluation = enroll(&plan, &details, day);
                private(&snapshot, rows);
                let gate = (round < 3).then(|| WriteGate::hold(&db));
                let barrier = std::sync::Barrier::new(2);
                let (started, pids) = std::sync::mpsc::channel();
                let results = std::thread::scope(|scope| {
                    let handoffs: Vec<_> = (0..2)
                        .map(|_| {
                            let (cmd, input) = scheduled_command(&plan, &evaluation, true);
                            let barrier = &barrier;
                            let started = started.clone();
                            scope.spawn(move || {
                                barrier.wait();
                                let child = spawn_process(cmd, input, true);
                                started.send(child.id()).unwrap();
                                child.wait_with_output().unwrap()
                            })
                        })
                        .collect();
                    if let Some(gate) = gate {
                        // Each waiter is paused once it is observed in the
                        // busy handler: the first does not spend its lock
                        // wait while a loaded host starts the second.
                        let mut paused = Vec::new();
                        for pid in [pids.recv().unwrap(), pids.recv().unwrap()] {
                            let members = wait_for_write_lock(pid);
                            signal(&members, "STOP");
                            paused.extend(members);
                        }
                        gate.release();
                        signal(&paused, "CONT");
                    }
                    handoffs
                        .into_iter()
                        .map(|handoff| handoff.join().unwrap())
                        .collect::<Vec<_>>()
                });
                let settled = scheduled_poll(&plan, &evaluation, false, 0);
                assert_eq!(settled["status"], "accepted");
                let mut winners = 0;
                for output in &results {
                    let stderr = String::from_utf8_lossy(&output.stderr);
                    match output.status.code() {
                        Some(0) => {
                            let report: Value = serde_json::from_slice(&output.stdout).unwrap();
                            assert_eq!(report, settled, "{stderr}");
                            winners += 1;
                        }
                        Some(7) => {
                            assert!(output.stdout.is_empty());
                            assert!(
                                stderr.contains(
                                    "HANDOFF_ALREADY_CLAIMED: another attempt already owns this request and it is unsettled"
                                ),
                                "{stderr}"
                            );
                        }
                        code => panic!("concurrent handoff exited {code:?}: {stderr}"),
                    }
                }
                assert!(winners >= 1, "no handoff reported the receipt");
                outcomes.insert(winners);
                assert_eq!(store.checkpoint(&source).unwrap().revision, 1);
                assert_eq!(scheduled_poll(&plan, &evaluation, true, 0), settled);
            }
            eprintln!("{coverage}: concurrent handoff receipt counts {outcomes:?}");
        }
    }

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
    assert_eq!(original(), first);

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

/// A separate SQLite session holding the database write lock (`BEGIN
/// IMMEDIATE`) until released; readers continue, writers wait for it.
struct WriteGate(std::process::Child);

impl WriteGate {
    fn hold(db: &Path) -> Self {
        let mut child = Command::new("/usr/bin/python3")
            .args([
                "-I",
                "-c",
                "import sqlite3, sys\n\
                 db = sqlite3.connect(sys.argv[1], isolation_level=None)\n\
                 db.execute('BEGIN IMMEDIATE')\n\
                 print('locked', flush=True)\n\
                 sys.stdin.readline()\n\
                 db.execute('ROLLBACK')\n",
            ])
            .arg(db)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut line = String::new();
        std::io::BufRead::read_line(
            &mut std::io::BufReader::new(child.stdout.as_mut().unwrap()),
            &mut line,
        )
        .unwrap();
        assert_eq!(line, "locked\n");
        Self(child)
    }

    fn release(mut self) {
        self.0.stdin.take().unwrap().write_all(b"\n").unwrap();
        assert!(self.0.wait().unwrap().success());
    }
}
