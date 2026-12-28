//! Process races on the ordinary scheduled and ordered merge entry points.
use super::*;
use rustix::process::{Pid, Signal, kill_process};
use std::os::unix::process::ExitStatusExt;

struct Contenders([Child; 2]);

impl Contenders {
    fn start(command: &mut Command) -> Self {
        let mut first = command.spawn().unwrap();
        let second = command.spawn().unwrap_or_else(|error| {
            let _ = first.kill();
            let _ = first.wait();
            panic!("second contender failed to start: {error}");
        });
        Self([first, second])
    }

    fn first_exit(&mut self, deadline: Instant) -> (usize, Output) {
        loop {
            for (index, child) in self.0.iter_mut().enumerate() {
                if let Some(status) = child.try_wait().unwrap() {
                    let mut stdout = Vec::new();
                    let mut stderr = Vec::new();
                    if let Some(mut pipe) = child.stdout.take() {
                        pipe.read_to_end(&mut stdout).unwrap();
                    }
                    child
                        .stderr
                        .take()
                        .unwrap()
                        .read_to_end(&mut stderr)
                        .unwrap();
                    let other = 1 - index;
                    assert!(self.0[other].try_wait().unwrap().is_none());
                    return (
                        other,
                        Output {
                            status,
                            stdout,
                            stderr,
                        },
                    );
                }
            }
            assert!(
                Instant::now() < deadline,
                "neither contender exited at the blocked boundary"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

impl Drop for Contenders {
    fn drop(&mut self) {
        for child in &mut self.0 {
            if child.try_wait().ok().flatten().is_none() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }
}

pub(super) fn lose_after_apply(
    mut wake: Command,
    receipt_service: ReceiptService,
    destination: &Path,
    socket: &Path,
    operation: &str,
) -> Value {
    // The real, credential-pinned reader has bound the socket. Stop it before
    // the wake so that no native confirmation can precede the observed commit.
    let reader = Pid::from_raw(i32::try_from(receipt_service.0.id()).unwrap()).unwrap();
    kill_process(reader, Signal::STOP).unwrap();
    let mut contenders = Contenders::start(wake.stdout(Stdio::piped()).stderr(Stdio::piped()));
    // The sidecar's receipt exchange is bounded to two seconds.
    let deadline = Instant::now() + Duration::from_millis(1500);
    let (winner, loser) = contenders.first_exit(deadline);
    let loser = json_reply(loser);
    assert_eq!(loser["status"], "admitted");
    assert_eq!(loser["delivery"]["status"], "not_admitted");

    let db = Connection::open_with_flags(destination, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    loop {
        let committed: (u32, u32) = db
            .query_row(
                "SELECT n, (SELECT count(*) FROM receipts WHERE operation=?1) FROM apply_probe",
                [operation],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        if committed == (1, 1) {
            break;
        }
        assert_eq!(committed, (0, 0));
        assert!(
            Instant::now() < deadline,
            "destination did not commit before receipt timeout"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    let winning_process = &mut contenders.0[winner];
    winning_process.kill().unwrap();
    assert_eq!(
        winning_process.wait().unwrap().signal(),
        Some(Signal::KILL.as_raw())
    );
    let mut stdout = Vec::new();
    winning_process
        .stdout
        .take()
        .unwrap()
        .read_to_end(&mut stdout)
        .unwrap();
    assert!(stdout.is_empty());
    drop(receipt_service);
    fs::remove_file(socket).unwrap();
    eprintln!("sensor wake race: one committed apply, winner SIGKILL before confirmation");
    loser["admission"].clone()
}

pub(super) fn assert_single_request(
    store: &SqliteTaskStore,
    trigger: &str,
    evaluation_id: &str,
    key: &str,
    invocation: &InvocationId,
) {
    let cursor = store.trigger_cursor(trigger).unwrap();
    assert_eq!(cursor.revision, 1);
    let evaluation = store
        .lookup_trigger_evaluation(trigger, evaluation_id)
        .unwrap()
        .unwrap();
    assert_eq!(evaluation.expected_revision, 0);
    assert_eq!(evaluation.next_cursor, cursor.value);
    let run = store.lookup_trigger_run(trigger, key).unwrap().unwrap();
    assert_eq!(run.id, invocation.run);
    assert_eq!(
        evaluation.requests.as_slice(),
        std::slice::from_ref(&run.request)
    );
    let requests: Vec<_> = store
        .discover_trigger_requests(0, 32)
        .unwrap()
        .into_iter()
        .filter(|entry| entry.trigger == trigger)
        .map(|entry| entry.request)
        .collect();
    assert_eq!(requests, [run.request]);
}

/// One owner-approved daily ordinary root, provisioned and admitted by its
/// schedule's wake in the merge workspace.
struct DailyRoot {
    profile: PathBuf,
    trigger: &'static str,
    evaluation: String,
    request: String,
    id: InvocationId,
    workspace: PathBuf,
}

fn daily_command(action: &str, profile: &Path) -> Command {
    let python = PathBuf::from(std::env::var_os("RUSTFLOW_TEST_DAILY_PYTHON").unwrap());
    let mut cmd = command_as(&python, profile.parent().unwrap(), Some(OPERATOR));
    cmd.args(["-I", "-m", "rflow._local_cli", "schedule", action])
        .arg(profile);
    cmd
}

impl DailyRoot {
    fn admit(native: &Path) -> Self {
        let workspace = native.parent().unwrap();
        let deployment = SqliteTaskStore::open_read_only(native)
            .unwrap()
            .deployment()
            .clone();
        let plan = workspace.join("daily-plan.json");
        let inputs = workspace.join("daily-inputs.json");
        let source = r#"from rflow.local import task

@task
def validate():
    from pathlib import Path
    from time import sleep
    mode = Path("daily-mode").read_text()
    with Path("daily-entries").open("a") as entered:
        entered.write(mode + "\n")
    if mode == "hold":
        while not Path("daily-release").exists():
            sleep(0.01)
    return False
"#;
        write_config(
            &plan,
            &json!({"version":1,"source":source,"tasks":[{"name":"validate","inputs":{}}]}),
        );
        write_config(&inputs, &json!({}));
        for path in [&plan, &inputs] {
            assign_role(path, OPERATOR);
        }
        let trigger = "orders-daily-validation";
        let profile = workspace.join(format!("{trigger}.json"));
        let handoff = workspace.join(trigger);
        fs::DirBuilder::new().mode(0o700).create(&handoff).unwrap();
        assign_role(&handoff, OPERATOR);
        write_config(
            &profile,
            &json!({
                "version":1, "native_db":native, "commands_dir":handoff,
                "namespace":deployment.namespace, "incarnation":deployment.incarnation, "trigger":trigger,
                "first_day":1, "last_day":1, "second_of_day":0, "max_lateness_seconds":60,
                "tzif":utc_calendar(), "horizon_start_utc":0, "horizon_end_utc":5 * 86_400,
                "task":"validate", "ordinary_root":{"plan":plan,"retained_inputs":inputs},
                "wake":{"observed_utc":86_400,"page_days":1,"after_revision":0,
                    "evaluation_limit":2,"expected_cursor_revision":0}
            }),
        );
        assign_role(&profile, OPERATOR);
        let provisioned = json_reply(daily_command("provision-task", &profile).output().unwrap());
        assert_eq!(provisioned["status"], "provisioned");
        let wake = json_reply(daily_command("wake-once", &profile).output().unwrap());
        assert_eq!(wake["status"], "admitted");
        Self {
            profile,
            trigger,
            evaluation: wake["evaluation"]["id"].as_str().unwrap().to_owned(),
            request: wake["selected"]["request_key"].as_str().unwrap().into(),
            id: serde_json::from_value(wake["selected"]["invocation"].clone()).unwrap(),
            workspace: workspace.into(),
        }
    }

    fn command(&self, action: &str) -> Command {
        let mut cmd = daily_command(action, &self.profile);
        cmd.args([&self.evaluation, &self.request]);
        cmd
    }

    fn resolve(&self) -> Value {
        json_reply(self.command("resolve-task").output().unwrap())
    }

    fn mode(&self, mode: &str) {
        let path = self.workspace.join("daily-mode");
        fs::write(&path, mode).unwrap();
        assign_role(&path, OPERATOR);
    }
}

pub(super) fn independent_daily(native: &Path) {
    let root = DailyRoot::admit(native);
    let daily = &root;
    assert_eq!(root.resolve()["status"], "inconclusive");
    daily.mode("hold"); // The authored body waits on the fixture's release marker.
    let mut command = root.command("launch-task");
    let mut contenders = Contenders::start(command.stdout(Stdio::null()).stderr(Stdio::piped()));
    let (winner, loser) = contenders.first_exit(Instant::now() + Duration::from_secs(8));
    refused(loser, "DAILY_TASK_NOT_CLAIMABLE");
    let entered = daily.workspace.join("daily-entries");
    let deadline = Instant::now() + Duration::from_secs(5);
    while !entered.exists() {
        assert!(contenders.0[winner].try_wait().unwrap().is_none() && Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(contenders.0[winner].try_wait().unwrap().is_none());
    fs::write(daily.workspace.join("daily-release"), []).unwrap();
    // The caller discarded stdout, but observed normal process exit.
    assert!(contenders.0[winner].wait().unwrap().success());
    let resolved = root.resolve();
    assert_eq!(resolved["status"], "accepted");
    assert_eq!(resolved["returned"], false);
    let receipt: Receipt = serde_json::from_value(resolved["receipt"].clone()).unwrap();
    assert_eq!(receipt.completion.fence.invocation, root.id);
    assert_eq!(receipt.completion.fence.epoch, 1);
    let read = SqliteTaskStore::open_read_only(native).unwrap();
    let accepted = read.read_accepted_catalog_run(&root.id.run, &[]).unwrap();
    assert_eq!(accepted.tasks.len(), 1);
    assert_eq!(accepted.tasks[0].attempts.len(), 1);
    assert_eq!(accepted.tasks[0].receipt, receipt);
    assert_single_request(
        &read,
        root.trigger,
        &root.evaluation,
        &root.request,
        &root.id,
    );
    let handoff = json_reply(daily_command("resolve", &root.profile).output().unwrap());
    assert_eq!(handoff["admission"]["status"], "retained");
    assert_eq!(handoff["admission"]["result"]["invocation"], json!(root.id));
    assert_eq!(
        handoff["admission"]["result"]["evaluation_id"],
        root.evaluation
    );
    assert_eq!(handoff["admission"]["result"]["request_key"], root.request);
    refused(
        root.command("launch-task").output().unwrap(),
        "DAILY_TASK_NOT_CLAIMABLE",
    );
    assert_eq!(root.resolve(), resolved);
    assert_eq!(fs::read_to_string(entered).unwrap(), "hold\n");
    eprintln!(
        "daily launch race: one body and receipt, original acceptance recovered after reply discard"
    );
}
