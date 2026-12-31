//! Installed once scopes on schedule-admitted ordinary roots (R32-J gap A).
//!
//! One loader declares `once` with the `occurrence.period` token. Its
//! SIGKILLed worker's lease expires and the occurrence stays held; later lost
//! acknowledgements hold theirs. The hold refuses a relaunch and a
//! second schedule's backfill of that day, while that backfill's other day
//! proceeds and the held schedule's later day waits. The occurrences are then
//! settled by one deliberate repeat, a reconciliation and a release without
//! repeat through the public `rflow recovery` commands.

use super::*;
use std::time::{Duration, Instant};

const TRIGGER: &str = "orders-loader";
const OTHER: &str = "orders-loader-rerun";
const DAY_TWO: &str = "schedule-tick-v1:172800";
const DAY_THREE: &str = "schedule-tick-v1:259200";
const DAY_FOUR: &str = "schedule-tick-v1:345600";
const DAY_FIVE: &str = "schedule-tick-v1:432000";
const OBSERVED: i64 = 6 * DAY;

const SOURCE: &str = r#"from rflow.local import task

@task(once={"asset": "warehouse:orders", "partition": "day-occurrence.period"})
def load():
    from pathlib import Path
    from time import sleep
    with Path("loads").open("a") as log:
        log.write("load\n")
    if Path("block").exists():
        Path("blocked").touch()
        for _ in range(2000):
            if Path("release").exists():
                break
            sleep(0.01)
        else:
            raise RuntimeError("fixture did not release the body")
    return 5
"#;

struct Owner {
    flow: PathBuf,
    scratch: Scratch,
    db: PathBuf,
    deployment: Deployment,
    base: Value,
}

impl Owner {
    fn new() -> Self {
        let scratch = scratch();
        let db = scratch.0.join("native.sqlite");
        let deployment =
            SqliteTaskStore::initialize(&db, "workspace:r128:5c4ed01ce0a1c2d55ba1c3e0f0d1a2b3")
                .unwrap()
                .deployment()
                .clone();
        let plan = scratch.0.join("plan.json");
        let inputs = scratch.0.join("inputs.json");
        write_private(
            &plan,
            &serde_json::to_vec(&json!({
                "version":1, "source":SOURCE, "tasks":[{"name":"load","inputs":{},
                    "once":[{"asset":"warehouse:orders","partition":"day-occurrence.period"}]}]
            }))
            .unwrap(),
        );
        write_private(&inputs, b"{}");
        let base = json!({
            "version":1, "native_db":db, "namespace":deployment.namespace,
            "incarnation":deployment.incarnation, "trigger":TRIGGER,
            "tzif":utc_tzif(), "horizon_start_utc":-DAY,"horizon_end_utc":9*DAY,
            "first_day":2, "last_day":5, "second_of_day":0, "max_lateness_seconds":7*DAY,
            "task":"load", "ordinary_root":{"plan":plan,"retained_inputs":inputs},
        });
        Self {
            flow: installed_flow(),
            scratch,
            db,
            deployment,
            base,
        }
    }

    fn profile(&self, name: &str, mut profile: Value) -> PathBuf {
        let handoff = self.scratch.0.join(name);
        fs::DirBuilder::new().mode(0o700).create(&handoff).unwrap();
        profile["commands_dir"] = json!(handoff);
        let path = self.scratch.0.join(format!("{name}.json"));
        write_private(&path, &serde_json::to_vec(&profile).unwrap());
        path
    }

    fn step(&self, name: &str, mut profile: Value) -> PathBuf {
        profile["wake"] = json!({
            "observed_utc":OBSERVED, "page_days":5, "after_revision":0, "evaluation_limit":5,
        });
        self.profile(name, profile)
    }

    fn call(&self, mode: &str, profile: &Path, args: &[&str]) -> Value {
        run(&self.flow, "schedule", mode, profile, args, true)
    }

    fn refused(&self, mode: &str, profile: &Path, args: &[&str]) -> String {
        run(&self.flow, "schedule", mode, profile, args, false)
            .as_str()
            .unwrap()
            .to_owned()
    }

    fn recovery(&self, verb: &str, args: &[&str]) -> Value {
        let mut all = vec![
            self.deployment.namespace.as_str(),
            self.deployment.incarnation.as_str(),
        ];
        all.extend_from_slice(args);
        all.push("--json");
        run(&self.flow, "recovery", verb, &self.db, &all, true)
    }

    fn loads(&self) -> usize {
        fs::read_to_string(self.scratch.0.join("loads"))
            .unwrap_or_default()
            .lines()
            .count()
    }

    /// Launch while the body is blocked, then lose the attempt's
    /// acknowledgement: the native hold is the durable outcome.
    fn lose(&self, profile: &Path, evaluation: &str, key: &str, id: &InvocationId) {
        let block = self.scratch.0.join("block");
        let blocked = self.scratch.0.join("blocked");
        let release = self.scratch.0.join("release");
        fs::write(&block, []).unwrap();
        let mut child = Command::new(&self.flow)
            .args(["schedule", "launch-task"])
            .arg(profile)
            .args([evaluation, key])
            .current_dir(&self.scratch.0)
            .env_remove("PYTHONPATH")
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        eprintln!(
            "waiting with no time limit; a hang here means: the body never signalled blocked"
        );
        while !blocked.exists() {
            assert!(
                child.try_wait().unwrap().is_none(),
                "the launch exited before its body blocked"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(
            self.refused("launch-task", profile, &[evaluation, key]),
            "rflow: DAILY_TASK_NOT_CLAIMABLE"
        );
        let mut writer = SqliteTaskStore::open(&self.db).unwrap();
        assert_eq!(writer.cancel(id).unwrap(), Cancellation::HeldForRecovery);
        drop(writer);
        fs::write(&release, []).unwrap();
        assert!(!child.wait_with_output().unwrap().status.success());
        for path in [block, blocked, release] {
            fs::remove_file(path).unwrap();
        }
    }

    /// Launch while the body is blocked after its effect, SIGKILL the whole
    /// launch process group and let the claim's lease expire. Until it
    /// expires the occurrence is still its own running attempt; afterwards
    /// the next launch turns the expired attempt into its durable once hold
    /// and refuses it. Nothing runs the body again.
    fn kill_and_expire(&self, profile: &Path, evaluation: &str, key: &str) {
        use std::os::unix::process::CommandExt;
        let block = self.scratch.0.join("block");
        let blocked = self.scratch.0.join("blocked");
        fs::write(&block, []).unwrap();
        let mut child = Command::new(&self.flow)
            .args(["schedule", "launch-task"])
            .arg(profile)
            .args([evaluation, key])
            .current_dir(&self.scratch.0)
            .env_remove("PYTHONPATH")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .unwrap();
        eprintln!(
            "waiting with no time limit; a hang here means: the body never signalled blocked"
        );
        while !blocked.exists() {
            assert!(
                child.try_wait().unwrap().is_none(),
                "the launch exited before its body blocked"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        let group = format!("-{}", child.id());
        let killed = Command::new("kill")
            .args(["-KILL", "--", &group])
            .status()
            .unwrap();
        assert!(killed.success());
        let killed_at = Instant::now();
        assert!(!child.wait().unwrap().success());
        // The lease outlives the killed worker: the attempt is not yet held.
        assert_eq!(
            self.refused("launch-task", profile, &[evaluation, key]),
            "rflow: DAILY_TASK_NOT_CLAIMABLE"
        );
        eprintln!(
            "waiting with no time limit; a hang here means: the killed attempt's lease never expired"
        );
        loop {
            let refusal = self.refused("launch-task", profile, &[evaluation, key]);
            if refusal == "rflow: DAILY_TASK_ONCE_SCOPE_HELD" {
                break;
            }
            assert_eq!(refusal, "rflow: DAILY_TASK_NOT_CLAIMABLE");
            std::thread::sleep(Duration::from_millis(500));
        }
        // Expiry took at least the remaining lease, not an early release.
        assert!(killed_at.elapsed() >= Duration::from_secs(20));
        for path in [block, blocked] {
            fs::remove_file(path).unwrap();
        }
    }

    fn wake(&self, name: &str, profile: Value) -> (PathBuf, Value) {
        let step = self.step(name, profile);
        let wake = self.call("wake-once", &step, &[]);
        (step, wake)
    }
}

fn selector(id: &Value) -> [String; 3] {
    ["run", "revision", "task"].map(|key| id[key].as_str().unwrap().to_owned())
}

fn admitted(wake: &Value, key: &str) -> (String, InvocationId) {
    assert_eq!(wake["status"], "admitted", "{wake}");
    assert_eq!(wake["selected"]["request_key"], key);
    (
        wake["selected"]["evaluation_id"]
            .as_str()
            .unwrap()
            .to_owned(),
        serde_json::from_value(wake["selected"]["invocation"].clone()).unwrap(),
    )
}

fn held_summary(held: &Value, day: i64) -> (String, String) {
    assert_eq!(held["status"], "held", "{held}");
    assert_eq!(held["hold"]["epoch"], 1);
    assert_eq!(
        held["once"]["scopes"],
        json!([{"asset":"warehouse:orders","partition":format!("day-{day}")}]),
        "{held}"
    );
    (
        held["hold"]["attempt"].as_str().unwrap().to_owned(),
        held["hold"]["generation"].to_string(),
    )
}

#[test]
#[ignore = "requires RF_M405_INSTALLED_FLOW with scheduled once scopes"]
fn wheel_installed_scheduled_once_hold_survives_backfill_and_resolves() {
    let owner = Owner::new();
    let first = owner.step("provision", owner.base.clone());
    owner.call("provision-task", &first, &[]);

    // Day two acts once, then its worker is killed and its lease expires.
    let (day_two_step, wake) = owner.wake("day-two", owner.base.clone());
    let (eval_two, id_two) = admitted(&wake, DAY_TWO);
    owner.kill_and_expire(&day_two_step, &eval_two, DAY_TWO);
    let held = owner.call("resolve-task", &day_two_step, &[&eval_two, DAY_TWO]);
    let (attempt, generation) = held_summary(&held, 2);
    let replacement = held["once"]["repeat_replacement"].clone();
    assert!(
        replacement["run"]
            .as_str()
            .unwrap()
            .starts_with("trigger-repeat-v1:")
    );
    for _ in 0..2 {
        assert_eq!(
            owner.refused("launch-task", &day_two_step, &[&eval_two, DAY_TWO]),
            "rflow: DAILY_TASK_ONCE_SCOPE_HELD"
        );
    }
    // The schedule's next occurrence waits behind the unsettled hold.
    let (_, waiting) = owner.wake("while-held", owner.base.clone());
    assert_eq!(waiting["status"], "waiting");
    assert_eq!(waiting["selected"]["request_key"], DAY_THREE);
    assert_eq!(owner.loads(), 1);

    // A second schedule over the same plan backfills days one and two. The
    // held day is refused before admission and skipped; day one proceeds.
    let mut other = owner.base.clone();
    other["trigger"] = json!(OTHER);
    other["first_day"] = json!(1);
    other["last_day"] = json!(2);
    let other_provision = owner.step("other-provision", other.clone());
    let provision = owner.call("provision-task", &other_provision, &[]);
    for key in ["definition", "inputs", "output_contract"] {
        other[key] = provision["target"][key].clone();
    }
    let evaluate = owner.step("other-evaluate", other.clone());
    owner.call("wake-once", &evaluate, &["--evaluate-only"]);
    let evaluation = owner.call("resolve", &evaluate, &[])["acceptance"]["result"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let sealed = owner.call(
        "backfill-select",
        &evaluate,
        &[&format!("{evaluation}:1"), &format!("{evaluation}:2")],
    );
    let selection = owner.scratch.0.join("other.selection.json");
    write_private(&selection, &serde_json::to_vec(&sealed).unwrap());
    let file = selection.to_str().unwrap();
    let pin = sealed["pin"].as_str().unwrap();
    assert_eq!(
        owner.refused("backfill-launch", &evaluate, &[file, pin, "2"]),
        "rflow: DAILY_TASK_ONCE_SCOPE_HELD"
    );
    assert!(
        SqliteTaskStore::open_read_only(&owner.db)
            .unwrap()
            .lookup_trigger_run(OTHER, DAY_TWO)
            .unwrap()
            .is_none(),
        "a refused backfill admitted the held occurrence"
    );
    // Day one is a different scope and runs; the held day waits behind it.
    let one = owner.call("backfill-launch", &evaluate, &[file, pin, "1"]);
    assert_eq!(one["status"], "accepted", "{one}");
    assert_eq!(one["returned"], 5);
    assert_eq!(owner.loads(), 2);
    assert_eq!(
        owner.refused("backfill-launch", &evaluate, &[file, pin, "2"]),
        "rflow: DAILY_TASK_ONCE_SCOPE_HELD"
    );
    let reason = "Day two is held on the original schedule";
    let skipped = owner.call(
        "backfill-skip",
        &evaluate,
        &[file, pin, "2", "--reason", reason],
    );
    assert_eq!(skipped["status"], "skipped");

    // W16 deliberate repeat: one recorded, fenced replacement; the original
    // adopts its accepted value.
    let original = selector(&serde_json::to_value(&id_two).unwrap());
    let replacement_selector = selector(&replacement);
    let mut repeat: Vec<&str> = original.iter().map(String::as_str).collect();
    repeat.extend([attempt.as_str(), generation.as_str()]);
    repeat.extend(replacement_selector.iter().map(String::as_str));
    repeat.extend([
        "operator:j",
        "destination-did-not-load",
        "possible_overlap_and_duplicate_effects",
    ]);
    let recorded = owner.recovery("repeat-once", &repeat);
    assert!(recorded["data"].is_object(), "{recorded}");
    let repeated = owner.call("launch-task", &day_two_step, &[&eval_two, DAY_TWO]);
    assert_eq!(repeated["status"], "accepted", "{repeated}");
    assert_eq!(repeated["returned"], 5);
    assert_eq!(
        repeated["once_resolution"]["replacement"]["completion"]["fence"]["invocation"],
        replacement,
        "{repeated}"
    );
    assert_eq!(owner.loads(), 3);
    let mut replayed = repeated.clone();
    replayed["once"] = held["once"].clone();
    assert_eq!(
        owner.call("resolve-task", &day_two_step, &[&eval_two, DAY_TWO]),
        replayed
    );
    assert_eq!(
        owner.refused("launch-task", &day_two_step, &[&eval_two, DAY_TWO]),
        "rflow: DAILY_TASK_NOT_CLAIMABLE"
    );
    assert_eq!(owner.loads(), 3);

    // Day three: a lost acknowledgement reconciled without running again.
    let (day_three_step, wake) = owner.wake("day-three", owner.base.clone());
    let (eval_three, id_three) = admitted(&wake, DAY_THREE);
    owner.lose(&day_three_step, &eval_three, DAY_THREE, &id_three);
    let held = owner.call("resolve-task", &day_three_step, &[&eval_three, DAY_THREE]);
    let (attempt, generation) = held_summary(&held, 3);
    let three = selector(&serde_json::to_value(&id_three).unwrap());
    let mut reconcile: Vec<&str> = three.iter().map(String::as_str).collect();
    reconcile.extend([
        attempt.as_str(),
        generation.as_str(),
        "7",
        "operator:j",
        "destination-confirmed",
    ]);
    let record = owner.recovery("reconcile-once", &reconcile);
    assert!(record["data"].is_object(), "{record}");
    let reconciled = owner.call("resolve-task", &day_three_step, &[&eval_three, DAY_THREE]);
    assert_eq!(reconciled["status"], "accepted", "{reconciled}");
    assert_eq!(reconciled["returned"], 7);
    assert_eq!(reconciled["once_resolution"]["actor"], "operator:j");
    assert!(reconciled["once_resolution"]["replacement"].is_null());
    assert_eq!(
        owner.refused("launch-task", &day_three_step, &[&eval_three, DAY_THREE]),
        "rflow: DAILY_TASK_NOT_CLAIMABLE"
    );
    assert_eq!(owner.loads(), 4);

    // Day four: release exclusion without repeat; the schedule moves on.
    let (day_four_step, wake) = owner.wake("day-four", owner.base.clone());
    let (eval_four, id_four) = admitted(&wake, DAY_FOUR);
    owner.lose(&day_four_step, &eval_four, DAY_FOUR, &id_four);
    let held = owner.call("resolve-task", &day_four_step, &[&eval_four, DAY_FOUR]);
    let (attempt, generation) = held_summary(&held, 4);
    let four = selector(&serde_json::to_value(&id_four).unwrap());
    let mut release: Vec<&str> = four.iter().map(String::as_str).collect();
    release.extend([
        attempt.as_str(),
        generation.as_str(),
        "operator:j",
        "abandon-day-four",
    ]);
    let released = owner.recovery("release-without-repeat", &release);
    assert!(released["data"].is_object(), "{released}");
    let after = owner.call("resolve-task", &day_four_step, &[&eval_four, DAY_FOUR]);
    assert_eq!(after["status"], "released_without_repeat", "{after}");
    assert_eq!(
        owner.refused("launch-task", &day_four_step, &[&eval_four, DAY_FOUR]),
        "rflow: DAILY_TASK_ONCE_SCOPE_RETAINED"
    );
    assert_eq!(owner.loads(), 5);

    let (day_five_step, wake) = owner.wake("day-five", owner.base.clone());
    let (eval_five, _) = admitted(&wake, DAY_FIVE);
    let five = owner.call("launch-task", &day_five_step, &[&eval_five, DAY_FIVE]);
    assert_eq!(five["status"], "accepted", "{five}");
    assert_eq!(owner.loads(), 6);

    // The retained guards still refuse every resolved day on a new
    // schedule's backfill: repeated, reconciled, released and accepted alike.
    let mut late = owner.base.clone();
    late["trigger"] = json!("orders-loader-late");
    late["first_day"] = json!(2);
    late["last_day"] = json!(5);
    let late_provision = owner.step("late-provision", late.clone());
    let provision = owner.call("provision-task", &late_provision, &[]);
    for key in ["definition", "inputs", "output_contract"] {
        late[key] = provision["target"][key].clone();
    }
    let evaluate = owner.step("late-evaluate", late);
    owner.call("wake-once", &evaluate, &["--evaluate-only"]);
    let evaluation = owner.call("resolve", &evaluate, &[])["acceptance"]["result"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let members: Vec<String> = (2..=5).map(|day| format!("{evaluation}:{day}")).collect();
    let members: Vec<&str> = members.iter().map(String::as_str).collect();
    let sealed = owner.call("backfill-select", &evaluate, &members);
    let selection = owner.scratch.0.join("late.selection.json");
    write_private(&selection, &serde_json::to_vec(&sealed).unwrap());
    let file = selection.to_str().unwrap();
    let pin = sealed["pin"].as_str().unwrap();
    for day in ["2", "3", "4", "5"] {
        assert_eq!(
            owner.refused("backfill-launch", &evaluate, &[file, pin, day]),
            "rflow: DAILY_TASK_ONCE_SCOPE_RETAINED",
            "day {day}"
        );
        owner.call(
            "backfill-skip",
            &evaluate,
            &[file, pin, day, "--reason", "Loaded once already"],
        );
    }
    assert_eq!(owner.loads(), 6);
}

/// The evaluation a wake accepted, recovered from its own handoff.
fn accepted_evaluation(owner: &Owner, step: &Path) -> String {
    owner.call("resolve", step, &[])["acceptance"]["result"]["id"]
        .as_str()
        .unwrap()
        .to_owned()
}

#[test]
#[ignore = "requires RF_M405_INSTALLED_FLOW with scheduled once scopes"]
fn wheel_installed_wake_refuses_once_blocked_occurrence_and_cancels_lost_race() {
    let owner = Owner::new();
    let first = owner.step("provision", owner.base.clone());
    owner.call("provision-task", &first, &[]);
    let mut wake_b = owner.base.clone();
    wake_b["trigger"] = json!("orders-loader-wake");
    let second = owner.step("provision-b", wake_b.clone());
    owner.call("provision-task", &second, &[]);
    let unbound = |trigger: &str, key: &str| {
        SqliteTaskStore::open_read_only(&owner.db)
            .unwrap()
            .lookup_trigger_run(trigger, key)
            .unwrap()
            .is_none()
    };

    // Schedule A loads day two once.
    let (step, wake) = owner.wake("a-day-two", owner.base.clone());
    let (eval_a, _) = admitted(&wake, DAY_TWO);
    let two = owner.call("launch-task", &step, &[&eval_a, DAY_TWO]);
    assert_eq!(two["status"], "accepted", "{two}");
    assert_eq!(owner.loads(), 1);

    // Schedule B's wake accepts its evaluation, selects day two and refuses
    // it before admission; a repeated wake refuses it again.
    let mut steps = vec![];
    for name in ["b-day-two", "b-day-two-again"] {
        let step = owner.step(name, wake_b.clone());
        assert_eq!(
            owner.refused("wake-once", &step, &[]),
            "rflow: DAILY_TASK_ONCE_SCOPE_RETAINED"
        );
        assert!(unbound("orders-loader-wake", DAY_TWO), "{name} admitted");
        steps.push(step);
    }
    // The owner settles the refused occurrence with an explicit skip; the
    // schedule then admits and loads its next day.
    let eval_b = accepted_evaluation(&owner, &steps[0]);
    let step = &steps[1];
    let reason = "Day two was loaded once by orders-loader";
    let skipped = owner.call("skip-task", step, &[&eval_b, DAY_TWO, "--reason", reason]);
    assert_eq!(skipped["status"], "skipped", "{skipped}");
    let (step, wake) = owner.wake("b-day-three", wake_b.clone());
    let (eval, _) = admitted(&wake, DAY_THREE);
    let three = owner.call("launch-task", &step, &[&eval, DAY_THREE]);
    assert_eq!(three["status"], "accepted", "{three}");
    assert_eq!(owner.loads(), 2);

    // Schedule A now refuses day three, which B retains.
    let step = owner.step("a-day-three", owner.base.clone());
    assert_eq!(
        owner.refused("wake-once", &step, &[]),
        "rflow: DAILY_TASK_ONCE_SCOPE_RETAINED"
    );
    assert!(unbound(TRIGGER, DAY_THREE));
    owner.call(
        "skip-task",
        &step,
        &[
            &eval_a,
            DAY_THREE,
            "--reason",
            "Loaded once by orders-loader-wake",
        ],
    );

    // Lost race: A admits day four while its scope is open, then B admits
    // and loads day four first. A's admitted root can never claim.
    let (a_four, wake) = owner.wake("a-day-four", owner.base.clone());
    let (eval_a4, id_a4) = admitted(&wake, DAY_FOUR);
    let (step, wake) = owner.wake("b-day-four", wake_b.clone());
    let (eval, id_b4) = admitted(&wake, DAY_FOUR);
    let four = owner.call("launch-task", &step, &[&eval, DAY_FOUR]);
    assert_eq!(four["status"], "accepted", "{four}");
    assert_eq!(owner.loads(), 3);
    assert_eq!(
        owner.refused("launch-task", &a_four, &[&eval_a4, DAY_FOUR]),
        "rflow: DAILY_TASK_ONCE_SCOPE_RETAINED"
    );
    let (_, waiting) = owner.wake("a-waiting", owner.base.clone());
    assert_eq!(waiting["status"], "waiting", "{waiting}");
    assert_eq!(waiting["selected"]["request_key"], DAY_FIVE);
    assert_eq!(
        owner.call("resolve-task", &a_four, &[&eval_a4, DAY_FOUR])["status"],
        "inconclusive"
    );

    // The explicit cancellation settles it before dispatch and names the
    // retaining invocation; replay and resolution report the same result.
    let cancelled = owner.call("cancel-task", &a_four, &[&eval_a4, DAY_FOUR]);
    assert_eq!(
        cancelled["status"], "cancelled_before_dispatch",
        "{cancelled}"
    );
    assert_eq!(cancelled["invocation"], json!(id_a4));
    assert_eq!(cancelled["retained_by"]["invocation"], json!(id_b4));
    assert_eq!(cancelled["retained_by"]["state"], "accepted");
    assert_eq!(
        cancelled["once"]["scopes"],
        json!([{"asset":"warehouse:orders","partition":"day-4"}])
    );
    assert_eq!(
        owner.call("cancel-task", &a_four, &[&eval_a4, DAY_FOUR]),
        cancelled
    );
    assert_eq!(
        owner.call("resolve-task", &a_four, &[&eval_a4, DAY_FOUR]),
        cancelled
    );
    assert_eq!(
        owner.refused("launch-task", &a_four, &[&eval_a4, DAY_FOUR]),
        "rflow: DAILY_TASK_NOT_CLAIMABLE"
    );
    assert_eq!(owner.loads(), 3);

    // The schedule moves on. A root with an open scope, or one already
    // accepted, is not cancellable.
    let (step, wake) = owner.wake("a-day-five", owner.base.clone());
    let (eval, _) = admitted(&wake, DAY_FIVE);
    assert_eq!(
        owner.refused("cancel-task", &step, &[&eval, DAY_FIVE]),
        "rflow: DAILY_TASK_NOT_CANCELLABLE"
    );
    let five = owner.call("launch-task", &step, &[&eval, DAY_FIVE]);
    assert_eq!(five["status"], "accepted", "{five}");
    assert_eq!(
        owner.refused("cancel-task", &step, &[&eval, DAY_FIVE]),
        "rflow: DAILY_TASK_NOT_CANCELLABLE"
    );
    assert_eq!(owner.loads(), 4);
}
