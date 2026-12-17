//! Installed sensor experiment backed by the genuine sparse workspace fixture.

use crate::{
    MappedConditionQuery,
    native_task::{CatalogRecoveryHold, CommandError, SqliteTaskStore, TriggerCursor},
    test_scratch::Scratch,
};
use flow_model::{
    native_task::{Rejection, TaskCommands},
    protected_admission::WriteScope,
};
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{Command, Output},
    thread,
    time::{Duration, Instant},
};

const TRIGGER: &str = "ordinary-sensor-v1:mapped-condition-v1:installed";
const SCOPED_TRIGGER: &str = "ordinary-sensor-v1:mapped-slice-v1:";
const EVALUATOR: &str = r#"from flow_sdk.local import task

@task
def source_input():
    raise RuntimeError("virtual sensor input")

@task(inputs={"poll": "source_input"})
def evaluate(poll):
    import json
    from pathlib import Path
    data = json.loads(poll)
    with Path("bodies").open("a") as log:
        log.write("evaluated\n")
    if data["source"] == "same-cut-wait":
        from time import monotonic, sleep
        if not data["mapped_request"]:
            raise RuntimeError("the same-cut contender did not receive the eligible request")
        waiting = Path("same-cut-proposal")
        waiting.write_text(json.dumps({"revision": data["revision"], "request": data["mapped_request"]}))
        waiting.rename("same-cut-ready")
        deadline = monotonic() + 20
        while not Path("same-cut-commit").exists():
            if monotonic() >= deadline:
                raise TimeoutError("same-cut winner did not commit")
            sleep(0.01)
    allowed = data["mapped_request"]
    requests = [allowed, allowed] if allowed else []
    if data["source"] == "wrong":
        requests.append({"key": allowed["key"], "catalog_cut": "sha256:" + "0" * 64})
    return json.dumps({
        "format": "sensor-evaluation-v1", "next_cursor": [data["revision"] + 1],
        "requests": requests,
    }).encode()
"#;

fn write(path: &Path, bytes: &[u8]) {
    fs::write(path, bytes).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

fn write_json(path: &Path, value: &Value) {
    write(path, &serde_json::to_vec(value).unwrap());
}

fn accepted(output: Output) -> Value {
    assert!(output.status.success(), "{output:?}");
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["status"], "accepted");
    value
}

pub(super) struct Journey {
    scratch: Scratch,
    flow: OsString,
    python: PathBuf,
    config: Value,
    original_selector: Value,
    original: Value,
}

impl Journey {
    fn file(&self, name: &str) -> PathBuf {
        self.scratch.path().join(name)
    }

    fn command(&self, verb: &str, profile: &Value, python: Option<&Path>) -> Output {
        self.command_at(verb, profile, python, "command.json")
    }

    fn command_at(
        &self,
        verb: &str,
        profile: &Value,
        python: Option<&Path>,
        filename: &str,
    ) -> Output {
        let path = self.file(filename);
        write_json(&path, profile);
        let mut command = Command::new(&self.flow);
        command.args(["sensor", verb]).arg(path);
        if let Some(python) = python {
            command.arg("--python").arg(python);
        }
        command.output().unwrap()
    }

    fn evaluate(&self, profile: &Value) -> Output {
        self.command("evaluate", profile, Some(&self.python))
    }

    fn selection(&self, query: MappedConditionQuery<'_>) -> Value {
        json!({
            "version":2, "workspace":self.original_selector["workspace"],
            "workspace_id":query.at.cut.namespace, "incarnation":query.at.incarnation,
            "workflow_id":query.workflow, "task":query.task, "input":query.input,
            "asset_binding":query.asset_binding, "materialization":query.materialization,
            "at":query.at.cut.sequence.to_string(), "since":query.since.to_string(),
        })
    }

    fn select(&self, selector: &Value) {
        write_json(&self.file("condition.json"), selector);
    }

    fn base(&self) -> Value {
        json!({
            "version":1, "database":self.config["database"], "namespace":self.config["namespace"],
            "incarnation":self.config["incarnation"], "trigger":TRIGGER,
        })
    }

    fn requests(&self) -> Value {
        let mut profile = self.base();
        profile["limit"] = json!(2);
        let output = self.command("requests", &profile, None);
        assert!(output.status.success(), "{output:?}");
        serde_json::from_slice(&output.stdout).unwrap()
    }

    fn cursor(&self) -> TriggerCursor {
        SqliteTaskStore::open_read_only(&self.file("native.db"))
            .unwrap()
            .trigger_cursor(TRIGGER)
            .unwrap()
    }

    fn refuse(&self, profile: &Value, python: &Path, code: &str) {
        let before = (self.cursor(), self.requests());
        let output = self.command("evaluate", profile, Some(python));
        assert!(!output.status.success(), "{output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(code),
            "{output:?}"
        );
        assert_eq!((self.cursor(), self.requests()), before);
    }

    fn accept_same_cut_race(&self) -> Value {
        let source = self.file("waiting-source");
        write(&source, b"same-cut-wait");
        let mut contender = self.config.clone();
        contender["occurrence"] = json!("same-cut-contender");
        contender["source"] = json!(source);
        thread::scope(|scope| {
            let loser = scope.spawn(|| {
                self.command_at("evaluate", &contender, Some(&self.python), "contender.json")
            });
            let deadline = Instant::now() + Duration::from_secs(12);
            while !self.file("same-cut-ready").exists() {
                assert!(
                    Instant::now() < deadline,
                    "same-cut contender did not start"
                );
                thread::sleep(Duration::from_millis(10));
            }
            // The contender holds a real evaluator fence and has already
            // observed the same cut/cursor when the other command commits.
            let winner = self.evaluate(&self.config);
            write(&self.file("same-cut-commit"), b"");
            let winner = accepted(winner);
            let proposed: Value =
                serde_json::from_slice(&fs::read(self.file("same-cut-ready")).unwrap()).unwrap();
            assert_eq!(proposed["revision"], 3);
            assert_eq!(winner["requests"], json!([proposed["request"]]));
            let loser = loser.join().unwrap();
            assert!(!loser.status.success(), "{loser:?}");
            assert!(
                String::from_utf8_lossy(&loser.stderr).contains("SENSOR_CURSOR_OR_FENCE_STALE"),
                "{loser:?}"
            );
            assert_eq!(self.cursor().revision, 4);
            let store = SqliteTaskStore::open_read_only(&self.file("native.db")).unwrap();
            assert!(
                store
                    .lookup_trigger_evaluation(TRIGGER, "same-cut-contender")
                    .unwrap()
                    .is_none()
            );
            winner
        })
    }

    fn scoped(&self, trigger: &str, occurrence: &str, partition: &str) -> Value {
        let mut profile = self.config.clone();
        profile["version"] = json!(4);
        profile["trigger"] = json!(format!("{SCOPED_TRIGGER}{trigger}"));
        profile["occurrence"] = json!(occurrence);
        profile["target_slice"] = json!({"asset":"load-output","partition":partition});
        profile
    }

    fn scoped_dispatch(&self, profile: &Value, key: &Value) -> Value {
        let mut dispatch = self.base();
        for field in ["trigger", "target_plan", "target_task", "target_inputs"] {
            dispatch[field] = profile[field].clone();
        }
        dispatch["request"] = key.clone();
        dispatch
    }

    fn scope_refusal(&self, profile: &Value, output: Output, error: &str) {
        assert!(
            !output.status.success() && String::from_utf8_lossy(&output.stderr).contains(error),
            "{output:?}"
        );
        let store = SqliteTaskStore::open_read_only(&self.file("native.db")).unwrap();
        let trigger = profile["trigger"].as_str().unwrap();
        let occurrence = profile["occurrence"].as_str().unwrap();
        assert_eq!(
            store.trigger_cursor(trigger).unwrap(),
            TriggerCursor::default()
        );
        assert!(
            store
                .lookup_trigger_evaluation(trigger, occurrence)
                .unwrap()
                .is_none()
        );
        let requests = store.catalog_sensor_requests(trigger, None, 2).unwrap();
        assert!(requests.requests.is_empty());
    }

    fn scoped_journey(&self, suppressed: [(MappedConditionQuery<'_>, &str); 3]) {
        self.select(&self.original_selector);
        // Different trigger/cursor and a different cut, but the same durable target.
        fs::remove_file(self.file("same-cut-ready")).unwrap();
        fs::remove_file(self.file("same-cut-commit")).unwrap();
        let first = self.scoped("first", "original", "day-1");
        let mut other = self.scoped("other", "racing", "day-1");
        other["target_plan"] = json!(self.file("crossed.json"));
        other["source"] = json!(self.file("waiting-source"));
        let original = thread::scope(|scope| {
            let loser = scope.spawn(|| {
                self.command_at("evaluate", &other, Some(&self.python), "scoped-racing.json")
            });
            let deadline = Instant::now() + Duration::from_secs(12);
            while !self.file("same-cut-ready").exists() {
                assert!(
                    Instant::now() < deadline,
                    "other scoped trigger did not start"
                );
                thread::sleep(Duration::from_millis(10));
            }
            let winner = self.evaluate(&first);
            write(&self.file("same-cut-commit"), b"");
            let winner = accepted(winner);
            let proposed: Value =
                serde_json::from_slice(&fs::read(self.file("same-cut-ready")).unwrap()).unwrap();
            assert_eq!(proposed["revision"], 0);
            assert_ne!(
                winner["requests"][0]["catalog_cut"],
                proposed["request"]["catalog_cut"]
            );
            self.scope_refusal(&other, loser.join().unwrap(), "SENSOR_TARGET_IN_FLIGHT");
            winner
        });
        for (query, decision) in suppressed {
            self.select(&self.selection(query));
            let reply = accepted(self.evaluate(&self.scoped("quiet", decision, "day-1")));
            assert_eq!(reply["condition"]["candidates"][0]["decision"], decision);
            assert_eq!(reply["requests"], json!([]));
        }
        self.select(&self.original_selector);
        let key = original["requests"][0]["key"].as_str().unwrap();
        let trigger = first["trigger"].as_str().unwrap();
        let mut store = SqliteTaskStore::open(&self.file("native.db")).unwrap();
        assert_eq!(
            store
                .trigger_cursor(&format!("{SCOPED_TRIGGER}quiet"))
                .unwrap(),
            TriggerCursor {
                revision: 3,
                value: vec![3]
            },
        );
        let request = store
            .lookup_catalog_sensor_request(trigger, key)
            .unwrap()
            .unwrap();
        assert!(store.lookup_trigger_run(trigger, key).unwrap().is_none());
        assert!(store.create_or_get_trigger_run(trigger, &request).is_err());
        assert!(store.lookup_trigger_run(trigger, key).unwrap().is_none());
        assert!(store.pending_trigger_requests(4).unwrap().is_empty());
        drop(store);

        let mut crossed = first.clone();
        crossed["target_slice"]["partition"] = json!("day-2");
        let crossed_replay = self.evaluate(&crossed);
        assert!(!crossed_replay.status.success());
        assert!(String::from_utf8_lossy(&crossed_replay.stderr).contains("SENSOR_CONFLICT"));
        crossed["occurrence"] = json!("crossed-new-occurrence");
        let crossed_request = self.evaluate(&crossed);
        assert!(!crossed_request.status.success());
        assert!(String::from_utf8_lossy(&crossed_request.stderr).contains("SENSOR_CONFLICT"));
        let rediscovered = accepted(self.evaluate(&self.scoped("first", "again", "day-1")));
        assert_eq!(rediscovered["requests"], original["requests"]);

        let dispatch = self.scoped_dispatch(&first, &original["requests"][0]["key"]);
        let mut crossed_dispatch = dispatch.clone();
        crossed_dispatch["target_plan"] = json!(self.file("crossed.json"));
        let refused = self.command("dispatch", &crossed_dispatch, Some(&self.python));
        assert!(!refused.status.success());
        assert!(
            String::from_utf8_lossy(&refused.stderr).contains("SENSOR_DISPATCH_BINDING_MISMATCH")
        );
        let mut store = SqliteTaskStore::open(&self.file("native.db")).unwrap();
        assert!(store.lookup_trigger_run(trigger, key).unwrap().is_none());
        let run = store
            .prepare_catalog_sensor_dispatch(trigger, &request)
            .unwrap();
        drop(store); // lose run-creation reply before ACK

        other["occurrence"] = json!("queued");
        other["source"] = self.config["source"].clone();
        self.scope_refusal(&other, self.evaluate(&other), "SENSOR_TARGET_IN_FLIGHT");

        // Same exact scalar cut and request key as the first trigger, different slice.
        let independent = self.scoped("independent", "original", "day-2");
        let independent = accepted(self.evaluate(&independent));
        assert_eq!(independent["requests"], original["requests"]);
        let independent_dispatch = self.scoped_dispatch(
            &self.scoped("independent", "original", "day-2"),
            &independent["requests"][0]["key"],
        );
        let independent =
            accepted(self.command("dispatch", &independent_dispatch, Some(&self.python)));
        assert_eq!(independent["value"], false);
        let delivered = accepted(self.command("dispatch", &dispatch, Some(&self.python)));
        assert_eq!(delivered["value"], false);
        assert_eq!(
            delivered["receipt"]["completion"]["fence"]["invocation"]["run"],
            run.id
        );
        assert_ne!(delivered["receipt"], independent["receipt"]);

        // A fresh evaluation can reserve the first scope after native success.
        other["occurrence"] = json!("after-native-success");
        let other_reply = accepted(self.evaluate(&other));
        let other_request = &other_reply["requests"][0]["key"];
        let held_dispatch = self.scoped_dispatch(&other, other_request);
        let mut store = SqliteTaskStore::open(&self.file("native.db")).unwrap();
        let other_trigger = other["trigger"].as_str().unwrap();
        let other_request = store
            .lookup_catalog_sensor_request(other_trigger, other_request.as_str().unwrap())
            .unwrap()
            .unwrap();
        let held_run = store
            .prepare_catalog_sensor_dispatch(other_trigger, &other_request)
            .unwrap();
        let held_invocation = store.plan_catalog_trigger_task(&held_run).unwrap().unwrap();
        let worker = store
            .register_worker("scoped-sensor-expired-dispatch")
            .unwrap();
        let claim = store
            .claim(&held_invocation.id, &worker, 1)
            .unwrap()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !store.expired(64).unwrap().contains(&held_invocation.id) {
            assert!(Instant::now() < deadline, "scoped claim did not expire");
            thread::sleep(Duration::from_millis(1));
        }
        drop(store);
        for _ in 0..2 {
            let held = self.command("dispatch", &held_dispatch, Some(&self.python));
            assert!(held.status.success(), "{held:?}");
            let held: Value = serde_json::from_slice(&held.stdout).unwrap();
            assert_eq!(
                held,
                json!({"status":"held","invocation":claim.fence.invocation})
            );
        }
        let reader = SqliteTaskStore::open_read_only(&self.file("native.db")).unwrap();
        let evidence = reader
            .read_catalog_invocation(&held_invocation.id)
            .unwrap()
            .unwrap();
        let Some(CatalogRecoveryHold::Scoped(hold)) = evidence.recovery_hold else {
            panic!("expected original scoped native hold");
        };
        assert!(evidence.accepted.is_none());
        assert_eq!(hold.summary.attempt, claim.fence.attempt);
        assert_eq!(hold.summary.epoch, 1);
        let [
            WriteScope::Asset {
                asset,
                partition: Some(partition),
            },
        ] = hold.writes.scopes()
        else {
            panic!("expected one explicit native asset slice");
        };
        assert_eq!(
            (asset.as_str(), partition.as_str()),
            ("load-output", "day-1")
        );
        drop(reader);
        let blocked = self.scoped("held-contender", "original", "day-1");
        self.scope_refusal(&blocked, self.evaluate(&blocked), "SENSOR_TARGET_IN_FLIGHT");
        let independent_later = self.scoped("after-independent-success", "original", "day-2");
        let independent_later_reply = accepted(self.evaluate(&independent_later));
        assert_eq!(independent_later_reply["requests"], original["requests"]);
        let independent_later_dispatch = self.scoped_dispatch(
            &independent_later,
            &independent_later_reply["requests"][0]["key"],
        );
        assert_eq!(
            accepted(self.command("dispatch", &independent_later_dispatch, Some(&self.python)))["value"],
            false
        );
        let same = accepted(self.evaluate(&self.scoped("first", "after-peer-hold", "day-1")));
        assert_eq!(same["requests"], original["requests"]);
        let unavailable = self.file("missing-python");
        let cas = self.file("cas");
        let offline = self.file("unavailable-cas");
        fs::rename(&cas, &offline).unwrap();
        let replay = accepted(self.command("evaluate", &first, Some(&unavailable)));
        assert_eq!(replay, original);
        assert_eq!(
            accepted(self.command("dispatch", &dispatch, Some(&unavailable))),
            delivered
        );
        assert!(!cas.exists());
        fs::rename(offline, cas).unwrap();
        let store = SqliteTaskStore::open_read_only(&self.file("native.db")).unwrap();
        assert_eq!(
            store.trigger_cursor(trigger).unwrap(),
            TriggerCursor {
                revision: 3,
                value: vec![3]
            }
        );
    }

    pub(super) fn run(
        flow: OsString,
        workspace: &Path,
        eligible: MappedConditionQuery<'_>,
        suppressed: [(MappedConditionQuery<'_>, &str); 3],
        report: &Value,
    ) -> Self {
        let scratch = Scratch::new("mapped-sensor-installed");
        let root = scratch.path();
        let db = root.join("native.db");
        let python = PathBuf::from(std::env::var_os("RF_MAPPED_SENSOR_INSTALLED_PYTHON").unwrap());
        let initialized = Command::new(&flow)
            .args(["sensor", "initialize"])
            .arg(&db)
            .arg(eligible.at.cut.namespace)
            .output()
            .unwrap();
        assert!(initialized.status.success(), "{initialized:?}");
        let deployment: Value = serde_json::from_slice(&initialized.stdout).unwrap();
        let cas = root.join("cas");
        fs::create_dir(&cas).unwrap();
        fs::set_permissions(&cas, fs::Permissions::from_mode(0o700)).unwrap();
        let evaluator = root.join("evaluator.json");
        write_json(
            &evaluator,
            &json!({
                "version":1, "source":EVALUATOR, "tasks":[{"name":"source_input","inputs":{}},
                    {"name":"evaluate","inputs":{"poll":"source_input"}}],
            }),
        );
        let target_plan = |value| {
            json!({
                "version":1,
                "source":format!("from flow_sdk.local import task\n@task\ndef load(): return {value}\n"),
                "tasks":[{"name":"load","inputs":{}}],
            })
        };
        write_json(&root.join("target.json"), &target_plan("False"));
        write_json(&root.join("crossed.json"), &target_plan("True"));
        write(&root.join("inputs.json"), b"{}");
        write(&root.join("source"), b"auto");
        write(&root.join("bad-source"), b"wrong");
        let config = json!({
            "version":3, "database":db, "artifact_root":cas,
            "namespace":deployment["namespace"], "incarnation":deployment["incarnation"],
            "trigger":TRIGGER, "occurrence":"original",
            "evaluator_plan":evaluator, "evaluator_task":"evaluate", "source":root.join("source"),
            "target_plan":root.join("target.json"), "target_task":"load",
            "target_inputs":root.join("inputs.json"), "mapped_condition":root.join("condition.json"),
        });
        let mut journey = Self {
            scratch,
            flow,
            python,
            config,
            original_selector: json!({"workspace":workspace}),
            original: Value::Null,
        };
        journey.original_selector = journey.selection(eligible);
        let mut wrong = journey.original_selector.clone();
        wrong["workspace_id"] = json!("workspace:r128:f408e4db11eeed42cbbef7db64882fba");
        journey.select(&wrong);
        journey.refuse(&journey.config, &journey.python, "SENSOR_BINDING_MISMATCH");
        let mut wrong = journey.original_selector.clone();
        wrong["incarnation"] = deployment["incarnation"].clone();
        assert_ne!(
            wrong["incarnation"],
            journey.original_selector["incarnation"]
        );
        journey.select(&wrong);
        journey.refuse(
            &journey.config,
            &journey.python,
            "MAPPED_CONDITION_CUT_UNAVAILABLE",
        );
        let mut wrong = journey.original_selector.clone();
        let mut other_workflow = eligible.workflow.to_owned();
        let last = other_workflow.pop().unwrap();
        other_workflow.push(if last == '0' { '1' } else { '0' });
        wrong["workflow_id"] = json!(other_workflow);
        journey.select(&wrong);
        journey.refuse(&journey.config, &journey.python, "WORKFLOW_NOT_FOUND");
        let mut wrong = journey.original_selector.clone();
        wrong["since"] = json!((eligible.since - 1).to_string()); // Inside the producer commit.
        journey.select(&wrong);
        journey.refuse(
            &journey.config,
            &journey.python,
            "MAPPED_CONDITION_CUT_UNAVAILABLE",
        );
        wrong["report"] = report.clone();
        journey.select(&wrong);
        journey.refuse(&journey.config, &journey.python, "INVALID_SENSOR_CONFIG");
        journey.select(&journey.original_selector);
        let mut ordinary = journey.config.clone();
        ordinary["version"] = json!(1);
        ordinary.as_object_mut().unwrap().remove("mapped_condition");
        journey.refuse(&ordinary, &journey.python, "SENSOR_BINDING_MISMATCH");
        assert!(!journey.file("bodies").exists());

        for (query, decision) in suppressed {
            journey.select(&journey.selection(query));
            let mut profile = journey.config.clone();
            profile["occurrence"] = json!(decision);
            let reply = accepted(journey.evaluate(&profile));
            assert_eq!(reply["condition"]["candidates"][0]["decision"], decision);
            assert_eq!(reply["requests"], json!([]));
        }
        assert_eq!(journey.cursor().revision, 3);
        assert_eq!(journey.requests()["requests"], json!([]));

        journey.select(&journey.original_selector);
        let mut bad = journey.config.clone();
        bad["occurrence"] = json!("wrong-payload");
        bad["source"] = json!(journey.file("bad-source"));
        journey.refuse(&bad, &journey.python, "SENSOR_CONFLICT");
        journey.original = journey.accept_same_cut_race();
        assert_eq!(journey.original["condition"], *report);
        let requests = journey.original["requests"].as_array().unwrap();
        assert_eq!(requests.len(), 1);
        let request = &requests[0];
        let pending = journey.requests();
        assert_eq!(pending["requests"].as_array().unwrap().len(), 1);
        assert_eq!(pending["requests"][0]["pending"], true);
        assert!(pending["requests"][0]["run"].is_null());
        assert_eq!(pending["requests"][0]["key"], request["key"]);
        assert_eq!(
            pending["requests"][0]["catalog_cut"],
            request["catalog_cut"]
        );

        let mut duplicate = journey.config.clone();
        duplicate["occurrence"] = json!("rediscovered-pending");
        let pending_replay = accepted(journey.evaluate(&duplicate));
        assert_eq!(pending_replay["requests"], journey.original["requests"]);
        assert_ne!(pending_replay["receipt"], journey.original["receipt"]);
        assert_eq!(journey.requests(), pending);

        let mut dispatch = journey.base();
        for field in ["target_plan", "target_task", "target_inputs"] {
            dispatch[field] = journey.config[field].clone();
        }
        dispatch["request"] = request["key"].clone();
        let mut wrong_dispatch = dispatch.clone();
        wrong_dispatch["target_plan"] = json!(journey.file("crossed.json"));
        let output = journey.command("dispatch", &wrong_dispatch, Some(&journey.python));
        assert!(!output.status.success(), "{output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("SENSOR_DISPATCH_BINDING_MISMATCH")
        );
        assert_eq!(journey.requests(), pending);
        let delivered = accepted(journey.command("dispatch", &dispatch, Some(&journey.python)));
        assert_eq!(delivered["value"], false);
        let delivered_page = journey.requests();
        assert_eq!(delivered_page["requests"].as_array().unwrap().len(), 1);
        assert_eq!(delivered_page["requests"][0]["pending"], false);
        assert!(delivered_page["requests"][0]["run"].is_string());

        let replay = accepted(journey.command(
            "evaluate",
            &duplicate,
            Some(&journey.file("missing-python")),
        ));
        assert_eq!(replay, pending_replay);
        assert_eq!(journey.requests(), delivered_page);
        duplicate["occurrence"] = json!("rediscovered");
        let same = accepted(journey.evaluate(&duplicate));
        assert_eq!(same["requests"], journey.original["requests"]);
        assert_ne!(same["receipt"], journey.original["receipt"]);
        assert_eq!(journey.requests(), delivered_page);
        duplicate["occurrence"] = json!("same-key-changed-target");
        duplicate["target_plan"] = json!(journey.file("crossed.json"));
        journey.refuse(&duplicate, &journey.python, "SENSOR_CONFLICT");
        assert_eq!(
            journey.cursor(),
            TriggerCursor {
                revision: 6,
                value: vec![6]
            }
        );
        journey.scoped_journey(suppressed);
        journey
    }

    pub(super) fn replay(&self, later: MappedConditionQuery<'_>) {
        let unavailable_python = self.file("missing-python");
        let before = (
            self.cursor(),
            self.requests(),
            fs::read(self.file("bodies")).unwrap(),
        );
        self.select(&self.selection(later));
        self.refuse(&self.config, &unavailable_python, "SENSOR_CONFLICT");
        self.select(&self.original_selector);
        let mut changed = self.config.clone();
        changed["source"] = json!(self.file("bad-source"));
        self.refuse(&changed, &unavailable_python, "SENSOR_CONFLICT");
        fs::rename(self.file("cas"), self.file("offline-cas")).unwrap();
        let replay = accepted(self.command("evaluate", &self.config, Some(&unavailable_python)));
        assert_eq!(replay, self.original);
        assert!(!self.file("cas").exists());
        let workspace = Path::new(self.original_selector["workspace"].as_str().unwrap());
        let offline = workspace.with_extension("unavailable");
        assert!(!offline.exists());
        fs::rename(workspace, &offline).unwrap();
        let output = self.command("evaluate", &self.config, Some(&unavailable_python));
        fs::rename(offline, workspace).unwrap();
        assert!(!output.status.success(), "{output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("MAPPED_OPERATOR_REFERENCE_REFUSED")
        );
        assert_eq!(
            (
                self.cursor(),
                self.requests(),
                fs::read(self.file("bodies")).unwrap()
            ),
            before
        );

        let db = self.file("native.db");
        let copy = self.file("copied.db");
        let mut store = SqliteTaskStore::open(&db).unwrap();
        store.deactivate().unwrap();
        assert!(matches!(
            SqliteTaskStore::restore_inactive(&db, &copy),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert!(!copy.exists());
        assert!(matches!(
            store.activate_restored(),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
    }
}
