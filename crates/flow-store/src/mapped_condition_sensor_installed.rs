//! Installed sensor experiment backed by the genuine sparse workspace fixture.

use crate::{
    MappedConditionQuery,
    native_task::{SqliteTaskStore, TriggerCursor},
    test_scratch::Scratch,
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
    }
}
