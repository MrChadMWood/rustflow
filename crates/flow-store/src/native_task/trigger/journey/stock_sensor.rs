//! Stock SQLite acceptance and a wheel-installed ordinary evaluator race.

use super::*;
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::PathBuf,
    process::{Child, Output, Stdio},
    thread,
};

const WORKSPACE: &str = "workspace:r128:f408e4db11eeed42cbbef7db64882fba";
const TRIGGER: &str = "ordinary-sensor-v1:orders";

#[path = "stock_sensor_dispatch.rs"]
mod dispatcher;
#[path = "stock_sensor_installed_cut.rs"]
mod installed_cut;
#[path = "stock_sensor_race.rs"]
mod race;

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

fn capture(store: &mut SqliteTaskStore) -> Checkpoint {
    let worker = store.register_worker("baseline-capture").unwrap();
    let capture = EmptyCapture {
        source: TRIGGER.into(),
        expected_revision: 0,
        next_cursor: blob_digest(b"source-offset-1"),
        window: blob_digest(b"source-window"),
        schema: blob_digest(b"source-schema"),
    };
    let fence = ordinary_claim(
        store,
        &worker,
        "baseline-capture",
        blob_digest(b"source-input"),
        capture.contract_digest().unwrap(),
    );
    store
        .complete_empty_capture(
            &Completion {
                fence,
                commit: "baseline-capture".into(),
                status: OutcomeStatus::Succeeded,
                outcome: capture.outcome_digest().unwrap(),
            },
            &capture,
        )
        .unwrap();
    let source = store.checkpoint(TRIGGER).unwrap();
    assert_eq!(source.revision, 1);
    assert_eq!(source.cursor, Some(capture.next_cursor));
    source
}

#[derive(Debug, PartialEq, Eq)]
struct Progress {
    cursor: TriggerCursor,
    checkpoint: Checkpoint,
    counts: [i64; 9],
}

fn progress(store: &SqliteTaskStore) -> Progress {
    Progress {
        cursor: store.trigger_cursor(TRIGGER).unwrap(),
        checkpoint: store.checkpoint(TRIGGER).unwrap(),
        counts: store
            .conn
            .query_row(
                "SELECT (SELECT count(*) FROM trigger_evaluation),
                    (SELECT count(*) FROM trigger_evaluation_request),
                    (SELECT count(*) FROM trigger_request_intent),
                    (SELECT count(*) FROM catalog_task_cut),
                    (SELECT count(*) FROM sensor_acceptance),
                    (SELECT count(*) FROM accepted),
                    (SELECT count(*) FROM outcome_outbox),
                    (SELECT count(*) FROM trigger_logical_run),
                    (SELECT count(*) FROM consumed_input)",
                [],
                |row| {
                    Ok([
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                        row.get(6)?,
                        row.get(7)?,
                        row.get(8)?,
                    ])
                },
            )
            .unwrap(),
    }
}

fn restart_and_admit(path: &Path, key: &str) {
    let store = SqliteTaskStore::open(path).unwrap();
    let pending = store.pending_trigger_requests(3).unwrap();
    assert_eq!(pending.len(), 1);
    let request = &pending[0];
    assert_eq!(request.trigger, TRIGGER);
    assert_eq!(request.request.key, key);
    assert_eq!(store.lookup_trigger_run(TRIGGER, key).unwrap(), None);
    drop(store);

    // The replacement receives only the database path and creates the run
    // from its durable queue. It exits at COMMIT before planning or ACK.
    lose_restart_reply(path, "create-stock", None);
    let mut store = SqliteTaskStore::open(path).unwrap();
    assert_eq!(store.pending_trigger_requests(3).unwrap(), pending);
    assert!(store.ready(None, 4).unwrap().ready.is_empty());
    let run = store.lookup_trigger_run(TRIGGER, key).unwrap().unwrap();
    assert_eq!(
        store
            .create_or_get_trigger_run(TRIGGER, &request.request)
            .unwrap(),
        run
    );
    let admitted = store.plan_catalog_trigger_task(&run).unwrap().unwrap();
    assert_eq!(admitted.id.run, run.id);
    assert_eq!(
        Some(admitted.id.revision.as_str()),
        request.request.catalog_cut().unwrap()
    );
    // Lose the dispatcher acknowledgement and reopen using the original request.
    drop(store);
    let mut store = SqliteTaskStore::open(path).unwrap();
    assert_eq!(store.pending_trigger_requests(3).unwrap(), pending);
    assert_eq!(
        store
            .create_or_get_trigger_run(TRIGGER, &request.request)
            .unwrap(),
        run
    );
    assert_eq!(
        store.plan_catalog_trigger_task(&run).unwrap(),
        Some(admitted.clone())
    );
    store.acknowledge_trigger_request(&run).unwrap();
    assert_eq!(store.lookup_trigger_run(TRIGGER, key).unwrap(), Some(run));
    assert!(store.pending_trigger_requests(3).unwrap().is_empty());
    assert_eq!(store.ready(None, 4).unwrap().ready, vec![admitted.id]);
    assert_eq!(progress(&store).counts[7], 1);
}

#[test]
fn atomic_sensor_stock_stages_catalog_and_acceptance_together() {
    let scratch = Scratch::new("stock-sensor-transaction");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, WORKSPACE).unwrap();
    let checkpoint = capture(&mut store);
    let before = progress(&store);
    let cas = LocalArtifacts::initialize(scratch.path(), WORKSPACE).unwrap();
    let cut = CatalogTaskCut {
        task: "load".into(),
        definition: blob_digest(b"load"),
        inputs: blob_digest(b"load-input"),
        output_contract: crate::native_task::local_preview::output_contract(),
    };
    let deployment = store.deployment().clone();
    let origin = SensorEvaluationOrigin {
        deployment: &deployment,
        trigger: TRIGGER,
        occurrence: "first",
        cursor: &before.cursor,
        source_input: &blob_digest(b"source-input"),
    };
    let invocation = origin
        .catalog_invocation("poll", &blob_digest(b"poll"), &[&cut])
        .unwrap();
    store.submit(&invocation).unwrap();
    let worker = store.register_worker("sensor-worker").unwrap();
    let claim = store
        .claim(&invocation.id, &worker, 30_000)
        .unwrap()
        .unwrap();
    let bytes = serde_json::to_vec(&json!({
        "format":"sensor-evaluation-v1", "next_cursor":[7],
        "requests":[{"key":"load-once","catalog_cut":cut.digest().unwrap()}],
    }))
    .unwrap();
    let bundle = ResultBundle::new(
        WORKSPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(
                cas.install(bytes.as_slice(), 2048, deadline()).unwrap(),
            )),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let completion = Completion {
        fence: claim.fence,
        commit: "sensor-first".into(),
        outcome: bundle.outcome_digest(),
        status: OutcomeStatus::Succeeded,
    };
    assert!(matches!(
        store.complete_local_bundle(&completion, &bundle, &cas, 2048, deadline()),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.complete_catalog_sensor(&origin, &[&cut], &invocation, &completion, &bundle, None),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.accept_trigger_evaluation(&TriggerEvaluation {
            trigger: TRIGGER.into(),
            id: "detached".into(),
            expected_revision: 0,
            next_cursor: vec![0],
            requests: vec![],
        }),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER refuse_stock_sensor BEFORE UPDATE OF state ON main.attempt
         WHEN NEW.state = 'accepted' BEGIN
           SELECT CASE WHEN
             (SELECT count(*) FROM trigger_evaluation) = 1
             AND (SELECT count(*) FROM trigger_evaluation_request) = 1
             AND (SELECT count(*) FROM trigger_request_intent) = 1
             AND (SELECT count(*) FROM catalog_task_cut) = 1
             AND (SELECT count(*) FROM sensor_acceptance) = 1
             AND (SELECT count(*) FROM accepted) = 2
             AND (SELECT count(*) FROM outcome_outbox) = 2
           THEN RAISE(ABORT,'sensor transaction fully staged')
           ELSE RAISE(ABORT,'sensor transaction incomplete') END;
         END;",
        )
        .unwrap();
    assert!(matches!(
        store.complete_catalog_sensor(&origin, &[&cut], &invocation, &completion, &bundle, Some((&cas, deadline()))),
        Err(CommandError::Sqlite(rusqlite::Error::SqliteFailure(_, Some(message))))
            if message == "sensor transaction fully staged"
    ));
    assert_eq!(
        progress(&SqliteTaskStore::open_read_only(&path).unwrap()),
        before
    );
    store
        .conn
        .execute_batch("DROP TRIGGER refuse_stock_sensor")
        .unwrap();
    let receipt = store
        .complete_catalog_sensor(
            &origin,
            &[&cut],
            &invocation,
            &completion,
            &bundle,
            Some((&cas, deadline())),
        )
        .unwrap();
    assert_eq!(
        store.catalog_sensor_cursor(TRIGGER, "first").unwrap(),
        (before.cursor.clone(), Some(receipt.clone()))
    );
    assert_eq!(
        store
            .complete_catalog_sensor(&origin, &[&cut], &invocation, &completion, &bundle, None)
            .unwrap(),
        receipt
    );
    assert_eq!(
        progress(&store),
        Progress {
            cursor: TriggerCursor {
                revision: 1,
                value: vec![7]
            },
            checkpoint,
            counts: [1, 1, 1, 1, 1, 2, 2, 0, 0],
        }
    );
    drop(store);
    restart_and_admit(&path, "load-once");
}

fn file(root: &Path, name: &str, bytes: &[u8]) -> PathBuf {
    let path = root.join(name);
    fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&path)
        .unwrap()
        .write_all(bytes)
        .unwrap();
    path
}

fn json_file(root: &Path, name: &str, value: Value) -> PathBuf {
    file(root, name, &serde_json::to_vec(&value).unwrap())
}

struct Installed {
    flow: OsString,
    python: OsString,
    profile: Value,
    scratch: Scratch,
    db: PathBuf,
}

impl Installed {
    fn new() -> Self {
        let flow =
            std::env::var_os("RF_SENSOR_INSTALLED_FLOW_LOCAL").expect("installed flow-local");
        let python = std::env::var_os("RF_SENSOR_INSTALLED_PYTHON").expect("installed Python");
        assert!(Path::new(&flow).is_absolute() && Path::new(&python).is_absolute());
        let scratch = Scratch::new("installed-sensor");
        let root = scratch.path();
        let db = root.join("tasks.db");
        let provisioned = Command::new(&flow)
            .args(["sensor", "initialize"])
            .arg(&db)
            .arg(WORKSPACE)
            .output()
            .unwrap();
        assert!(provisioned.status.success(), "{provisioned:?}");
        let mut store = SqliteTaskStore::open(&db).unwrap();
        capture(&mut store);
        let evaluator = r#"from flow_sdk.local import task

@task
def source_input():
    raise RuntimeError("sensor must not execute the virtual input task")

@task(inputs={"poll": "source_input"})
def evaluate(poll):
    import json
    from pathlib import Path
    from time import sleep
    data = json.loads(poll)
    choice = json.loads(data["source"])
    if "barrier" in choice:
        Path(choice["barrier"]).write_text(str(data["revision"]))
        for _ in range(600):
            if Path(choice.get("release", "release")).exists():
                break
            sleep(0.025)
        else:
            raise RuntimeError("barrier not released")
    if "prior" in choice and data["cursor"] != choice["prior"]:
        raise RuntimeError("wrong original cursor bytes")
    if "catalog_cuts" in data:
        cuts = data["catalog_cuts"]
        requests = [
            {"key": key, "catalog_cut": cuts[index] if index is not None else "sha256:" + "0" * 64}
            for key, index in choice["requests"]
        ]
    else:
        requests = [{"key": key, "catalog_cut": data["catalog_cut"]} for key in choice["keys"]]
    return json.dumps({
        "format": "sensor-evaluation-v1",
        "next_cursor": choice["next"],
        "requests": requests,
    }).encode()
"#;
        let evaluator = json_file(
            root,
            "evaluator.json",
            json!({
                "version":1, "source":evaluator, "tasks":[{"name":"source_input","inputs":{}},
                    {"name":"evaluate","inputs":{"poll":"source_input"}}],
            }),
        );
        let target_inputs = file(root, "target-inputs", b"{}");
        fs::create_dir(root.join("cas")).unwrap();
        fs::set_permissions(root.join("cas"), fs::Permissions::from_mode(0o700)).unwrap();
        let deployment = store.deployment();
        let profile = json!({
            "version":1,"database":db,"artifact_root":root.join("cas"),
            "namespace":deployment.namespace,"incarnation":deployment.incarnation,
            "trigger":TRIGGER,"evaluator_plan":evaluator,"evaluator_task":"evaluate",
            "target_task":"load","target_inputs":target_inputs,
        });
        Self {
            flow,
            python,
            profile,
            scratch,
            db,
        }
    }

    fn target(&self, name: &str, scalar: i64) -> PathBuf {
        let source =
            format!("from flow_sdk.local import task\n\n@task\ndef load():\n    return {scalar}\n");
        json_file(
            self.scratch.path(),
            name,
            json!({
                "version":1,"source":source,"tasks":[{"name":"load","inputs":{}}],
            }),
        )
    }

    fn profile(&self, name: &str, target: &Path, input: &Path) -> PathBuf {
        let mut config = self.profile.clone();
        config["occurrence"] = json!(name);
        config["source"] = json!(input);
        config["target_plan"] = json!(target);
        json_file(self.scratch.path(), &format!("{name}.profile"), config)
    }

    fn start(&self, profile: &Path) -> Child {
        Command::new(&self.flow)
            .args(["sensor", "evaluate"])
            .arg(profile)
            .arg("--python")
            .arg(&self.python)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    }

    fn reset(&self, filename: &str, id: &str, revision: i64, cursor: &[u8]) -> Output {
        let profile = json_file(
            self.scratch.path(),
            filename,
            json!({
                "version":1, "database":self.db, "namespace":self.profile["namespace"],
                "incarnation":self.profile["incarnation"], "trigger":TRIGGER,
                "reset_id":id, "expected_revision":revision, "expected_cursor":cursor,
            }),
        );
        Command::new(&self.flow)
            .args(["sensor", "reset-cursor"])
            .arg(profile)
            .output()
            .unwrap()
    }

    fn view(&self) -> SqliteTaskStore {
        SqliteTaskStore::open_read_only(&self.db).unwrap()
    }
}

#[test]
#[ignore = "requires one exact wheel-installed flow-local and its Python"]
fn atomic_sensor_stock_installed_cursor_reset_retains_request_identity() {
    let fixture = Installed::new();
    let root = fixture.scratch.path();
    let target = fixture.target("target", 11);
    let input = json_file(
        root,
        "first.input",
        json!({"prior":[], "next":[7], "keys":["load-once"]}),
    );
    let original_profile = fixture.profile("first", &target, &input);
    let original_receipt = accepted(&fixture.start(&original_profile).wait_with_output().unwrap());
    restart_and_admit(&fixture.db, "load-once");
    let original = progress(&fixture.view());
    let run = fixture
        .view()
        .lookup_trigger_run(TRIGGER, "load-once")
        .unwrap()
        .unwrap();
    let ready = fixture.view().ready(None, 4).unwrap().ready;

    let wrong = fixture.reset("wrong.profile", "reset", 1, &[8]);
    assert!(!wrong.status.success());
    assert_eq!(progress(&fixture.view()), original);
    let reset = fixture.reset("correct.profile", "reset", 1, &[7]);
    assert!(reset.status.success(), "{reset:?}");
    assert_eq!(
        serde_json::from_slice::<Value>(&reset.stdout).unwrap(),
        json!({"revision":2,"cursor":[]})
    );
    let after_reset = progress(&fixture.view());
    let mut expected_counts = original.counts;
    expected_counts[0] += 1;
    assert_eq!(after_reset.counts, expected_counts);
    assert_eq!(after_reset.checkpoint, original.checkpoint);
    assert!(
        !fixture
            .reset("stale.profile", "different-reset", 1, &[7])
            .status
            .success()
    );
    assert_eq!(
        accepted(&fixture.start(&original_profile).wait_with_output().unwrap()),
        original_receipt
    );
    assert_eq!(progress(&fixture.view()), after_reset);

    let wrong_target = fixture.target("other-target", 22);
    let conflict_input = json_file(
        root,
        "conflict.input",
        json!({"prior":[], "next":[8], "keys":["would-leak","load-once"]}),
    );
    let conflict = fixture.profile("conflict", &wrong_target, &conflict_input);
    let rejected = fixture.start(&conflict).wait_with_output().unwrap();
    assert!(!rejected.status.success());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("SENSOR_CONFLICT"));
    assert_eq!(progress(&fixture.view()), after_reset);

    let same = fixture.profile("new-poll", &target, &input);
    accepted(&fixture.start(&same).wait_with_output().unwrap());
    let view = fixture.view();
    assert_eq!(
        view.trigger_cursor(TRIGGER).unwrap(),
        TriggerCursor {
            revision: 3,
            value: vec![7]
        }
    );
    assert!(view.pending_trigger_requests(3).unwrap().is_empty());
    assert_eq!(
        view.lookup_trigger_run(TRIGGER, "load-once").unwrap(),
        Some(run)
    );
    assert_eq!(view.ready(None, 4).unwrap().ready, ready);
    let current = progress(&view);
    let replay = fixture.reset("retry.profile", "reset", 1, &[7]);
    assert!(replay.status.success(), "{replay:?}");
    assert_eq!(replay.stdout, reset.stdout);
    assert!(
        !fixture
            .reset("crossed.profile", "reset", 3, &[7])
            .status
            .success()
    );
    assert_eq!(progress(&fixture.view()), current);
}

fn accepted(output: &Output) -> Receipt {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let output: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(output["status"], "accepted");
    serde_json::from_value(output["receipt"].clone()).unwrap()
}

#[test]
#[ignore = "requires one exact wheel-installed flow-local and its Python"]
fn atomic_sensor_stock_installed_race_restart() {
    let f = Installed::new();
    let root = f.scratch.path();
    let before = progress(&f.view());
    assert_eq!(before.cursor, TriggerCursor::default());
    assert_eq!(before.counts, [0, 0, 0, 0, 0, 1, 1, 0, 0]);

    let targets = [f.target("target-a", 11), f.target("target-b", 22)];
    let inputs = ["a", "b"].map(|tag| {
        json_file(
            root,
            &format!("{tag}.input"),
            json!({
                "barrier":format!("{tag}.entered"),"next":[if tag == "a" { 1 } else { 2 }],
                "keys":[format!("load-{tag}")],
            }),
        )
    });
    let profiles = [
        f.profile("poll-a", &targets[0], &inputs[0]),
        f.profile("poll-b", &targets[1], &inputs[1]),
    ];
    let mut children = profiles.each_ref().map(|profile| f.start(profile));
    let until = Instant::now() + Duration::from_secs(10);
    let both_at_barrier = loop {
        if ["a.entered", "b.entered"]
            .into_iter()
            .all(|name| fs::read_to_string(root.join(name)).ok().as_deref() == Some("0"))
        {
            break true;
        }
        if Instant::now() >= until
            || children
                .iter_mut()
                .any(|child| child.try_wait().unwrap().is_some())
        {
            break false;
        }
        thread::sleep(Duration::from_millis(10));
    };
    let at_barrier = progress(&f.view());
    file(root, "release", b"");
    let replies = children.map(|child| child.wait_with_output().unwrap());
    assert!(
        both_at_barrier,
        "ordinary evaluators did not both observe cursor zero: {replies:?}"
    );
    assert_eq!(at_barrier, before);
    let [winner, loser] = match (replies[0].status.success(), replies[1].status.success()) {
        (true, false) => [0, 1],
        (false, true) => [1, 0],
        _ => panic!("expected one winner: {replies:?}"),
    };
    assert!(
        String::from_utf8_lossy(&replies[loser].stderr).contains("SENSOR_CURSOR_OR_FENCE_STALE")
    );
    let receipt = accepted(&replies[winner]);
    let tags = ["a", "b"];
    let key = format!("load-{}", tags[winner]);
    let cursor = TriggerCursor {
        revision: 1,
        value: vec![winner as u8 + 1],
    };
    {
        let view = f.view();
        assert_eq!(
            progress(&view),
            Progress {
                cursor: cursor.clone(),
                checkpoint: before.checkpoint.clone(),
                counts: [1, 1, 1, 1, 1, 2, 2, 0, 0],
            }
        );
        assert_eq!(
            view.lookup_trigger_evaluation(TRIGGER, &format!("poll-{}", tags[loser]))
                .unwrap(),
            None
        );
        let pending = view.pending_trigger_requests(3).unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].request.key, key);
        assert_eq!(
            view.lookup_trigger_evaluation(TRIGGER, &format!("poll-{}", tags[winner]))
                .unwrap()
                .unwrap()
                .requests,
            vec![pending[0].request.clone()],
        );
        assert_eq!(view.lookup_trigger_run(TRIGGER, &key).unwrap(), None);
    }

    // No evaluator/dispatcher process runs now. Reopening and inspecting does
    // not dispatch; the restarted installed evaluator recovers the receipt
    // without consuming the pending intent (or entering the task body again).
    let stopped = progress(&f.view());
    fs::remove_file(root.join(format!("{}.entered", tags[winner]))).unwrap();
    assert_eq!(
        accepted(&f.start(&profiles[winner]).wait_with_output().unwrap()),
        receipt
    );
    assert!(!root.join(format!("{}.entered", tags[winner])).exists());
    assert_eq!(progress(&f.view()), stopped);

    let replay = json_file(
        root,
        "replay.input",
        json!({
            "prior": cursor.value, "next":[7], "keys":[key],
        }),
    );
    let profile = f.profile("key-replay", &targets[winner], &replay);
    let replay_receipt = accepted(&f.start(&profile).wait_with_output().unwrap());
    assert_ne!(receipt, replay_receipt);
    {
        let view = f.view();
        assert_eq!(
            progress(&view),
            Progress {
                cursor: TriggerCursor {
                    revision: 2,
                    value: vec![7]
                },
                checkpoint: before.checkpoint.clone(),
                counts: [2, 2, 1, 1, 2, 3, 3, 0, 0],
            }
        );
        assert_eq!(
            view.lookup_trigger_evaluation(TRIGGER, "key-replay")
                .unwrap()
                .unwrap()
                .requests,
            view.pending_trigger_requests(3)
                .unwrap()
                .into_iter()
                .map(|r| r.request)
                .collect::<Vec<_>>()
        );
    }

    let conflict = json_file(
        root,
        "conflict.input",
        json!({
            "prior":[7], "next":[9], "keys":["would-leak",key],
        }),
    );
    let profile = f.profile("key-conflict", &targets[loser], &conflict);
    let before_conflict = progress(&f.view());
    let reply = f.start(&profile).wait_with_output().unwrap();
    assert!(!reply.status.success());
    assert!(String::from_utf8_lossy(&reply.stderr).contains("SENSOR_CONFLICT"));
    assert_eq!(progress(&f.view()), before_conflict);
    assert_eq!(
        f.view()
            .lookup_trigger_evaluation(TRIGGER, "key-conflict")
            .unwrap(),
        None
    );

    restart_and_admit(&f.db, &key);
    let after = progress(&f.view());
    assert_eq!(after.cursor, before_conflict.cursor);
    assert_eq!(after.checkpoint, before.checkpoint);
    assert_eq!(after.counts, [2, 2, 1, 1, 2, 3, 3, 1, 0]);
}

#[test]
#[ignore = "requires one exact wheel-installed flow-local and its Python"]
fn atomic_sensor_stock_installed_multiple_targets() {
    let f = Installed::new();
    let root = f.scratch.path();
    let targets =
        [("first", 5), ("second", 6), ("unused", 7)].map(|(name, value)| f.target(name, value));
    let target = |index: usize| {
        json!({
            "plan": targets[index],
            "task": f.profile["target_task"],
            "inputs": f.profile["target_inputs"],
        })
    };
    let profile = |name, occurrence, prior: &[u8], requests, targets: &[usize]| {
        let source = json_file(
            root,
            &format!("{name}.input"),
            json!({"prior":prior, "next":[7], "requests":requests}),
        );
        let mut config = f.profile.clone();
        let fields = config.as_object_mut().unwrap();
        fields.remove("target_task");
        fields.remove("target_inputs");
        config["version"] = json!(2);
        config["occurrence"] = json!(occurrence);
        config["source"] = json!(source);
        config["targets"] = json!(targets.iter().copied().map(target).collect::<Vec<_>>());
        json_file(root, &format!("{name}.profile"), config)
    };
    let evaluate = |profile: &Path| f.start(profile).wait_with_output().unwrap();
    let before = progress(&f.view());
    let duplicate = profile("duplicate", "duplicate", &[], json!([]), &[0, 0]);
    let refused = evaluate(&duplicate);
    assert!(String::from_utf8_lossy(&refused.stderr).contains("SENSOR_BINDING_MISMATCH"));
    assert_eq!(progress(&f.view()), before);

    let requests = json!([["alpha", 0], ["beta", 1]]);
    let original = profile("original", "multi", &[], requests.clone(), &[0, 1, 2]);
    let reply = evaluate(&original);
    let receipt = accepted(&reply);
    let initial: Value = serde_json::from_slice(&reply.stdout).unwrap();
    let after = progress(&f.view());
    assert_eq!(after.cursor.revision, 1);
    assert_eq!(after.cursor.value, [7]);
    assert_eq!(after.counts, [1, 2, 2, 2, 1, 2, 2, 0, 0]);
    assert_eq!(accepted(&evaluate(&original)), receipt);

    let crossed = profile("crossed", "multi", &[], requests, &[1, 0, 2]);
    let refused = evaluate(&crossed);
    assert!(String::from_utf8_lossy(&refused.stderr).contains("SENSOR_CONFLICT"));
    let foreign = profile(
        "foreign",
        "foreign",
        &[7],
        json!([["would-leak", 2], ["foreign", null]]),
        &[0, 1, 2],
    );
    let refused = evaluate(&foreign);
    assert!(String::from_utf8_lossy(&refused.stderr).contains("SENSOR_CONFLICT"));
    assert_eq!(progress(&f.view()), after);
    assert_eq!(
        f.view()
            .lookup_trigger_evaluation(TRIGGER, "foreign")
            .unwrap(),
        None
    );

    let pending = f.view().pending_trigger_requests(3).unwrap();
    let keys: Vec<_> = pending
        .iter()
        .map(|intent| intent.request.key.as_str())
        .collect();
    assert_eq!(keys, ["alpha", "beta"]);
    let inspect = |name, trigger, after: Option<&str>, limit| {
        let profile = json_file(
            root,
            name,
            json!({
                "version":1,"database":f.db,
                "namespace":f.profile["namespace"],"incarnation":f.profile["incarnation"],
                "trigger":trigger,"after":after,"limit":limit,
            }),
        );
        let output = Command::new(&f.flow)
            .args(["sensor", "requests"])
            .arg(profile)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        serde_json::from_slice::<Value>(&output.stdout).unwrap()
    };
    let first = inspect("first-page.json", TRIGGER, None, 1);
    let second = inspect("second-page.json", TRIGGER, Some("alpha"), 1);
    assert_eq!(first["next_after"], "alpha");
    assert_eq!(second["next_after"], Value::Null);
    for (page, intent) in [&first, &second].into_iter().zip(&pending) {
        assert_eq!(
            page["requests"],
            json!([{
                "key":intent.request.key,"catalog_cut":intent.request.catalog_cut().unwrap().unwrap(),
                "pending":true,"run":null,
            }])
        );
    }
    assert_eq!(
        inspect("other-sensor.json", "ordinary-sensor-v1:other", None, 1),
        json!({"requests":[],"next_after":null})
    );
    assert_eq!(progress(&f.view()), after);
    assert_eq!(
        initial["requests"],
        json!(
            pending
                .iter()
                .map(|intent| json!({
                    "key": intent.request.key,
                    "catalog_cut": intent.request.catalog_cut().unwrap().unwrap(),
                }))
                .collect::<Vec<_>>()
        )
    );
    for (index, intent) in pending.iter().enumerate() {
        let dispatch = json_file(
            root,
            &format!("dispatch-{index}.json"),
            json!({
                "version":1,"database":f.db,
                "namespace":f.profile["namespace"],"incarnation":f.profile["incarnation"],
                "trigger":TRIGGER,"request":intent.request.key,"target_plan":targets[index],
                "target_task":"load","target_inputs":f.profile["target_inputs"],
            }),
        );
        let result = Command::new(&f.flow)
            .args(["sensor", "dispatch"])
            .arg(dispatch)
            .arg("--python")
            .arg(&f.python)
            .output()
            .unwrap();
        let receipt = accepted(&result);
        let report: Value = serde_json::from_slice(&result.stdout).unwrap();
        assert_eq!(report["value"], 5 + index);
        let run = f
            .view()
            .lookup_trigger_run(TRIGGER, &intent.request.key)
            .unwrap()
            .unwrap();
        assert_eq!(receipt.completion.fence.invocation.run, run.id);
        assert_eq!(
            Some(receipt.completion.fence.invocation.revision.as_str()),
            intent.request.catalog_cut().unwrap()
        );
    }
    assert!(f.view().pending_trigger_requests(3).unwrap().is_empty());
    let delivered = inspect("delivered.json", TRIGGER, None, 2);
    assert_eq!(delivered["next_after"], Value::Null);
    for (entry, intent) in delivered["requests"]
        .as_array()
        .unwrap()
        .iter()
        .zip(&pending)
    {
        let run = f
            .view()
            .lookup_trigger_run(TRIGGER, &intent.request.key)
            .unwrap()
            .unwrap();
        assert_eq!(
            entry,
            &json!({
                "key":intent.request.key,"catalog_cut":intent.request.catalog_cut().unwrap().unwrap(),
                "pending":false,"run":run.id,
            })
        );
    }
    assert_eq!(delivered["requests"].as_array().unwrap().len(), 2);
    assert_eq!(progress(&f.view()).counts, [1, 2, 2, 2, 1, 4, 4, 2, 0]);
    let replay = evaluate(&original);
    assert!(replay.status.success(), "{replay:?}");
    assert_eq!(
        serde_json::from_slice::<Value>(&replay.stdout).unwrap(),
        initial
    );
}
