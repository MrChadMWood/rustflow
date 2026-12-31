//! Stock multi-day Python catch-up, with a separate immutable handoff per step.
#[path = "ordinary_hourly.rs"]
mod hourly;

use super::*;
use flow_core::schedule::{PendingScheduleOccurrence, ScheduleAdmission};
use flow_store::schedule_wake::{OccurrenceCommand, WakeInput, WakeProgress, prepare_wake};
use std::time::Duration;

const OBSERVED: i64 = 4 * DAY;
const TRIGGER: &str = "daily-catchup";
const DAY_TWO: &str = "schedule-tick-v1:172800";
const DAY_THREE: &str = "schedule-tick-v1:259200";
const DAY_FOUR: &str = "schedule-tick-v1:345600";
const DAY_FIVE: &str = "schedule-tick-v1:432000";
const FINAL_CUT: i64 = 5 * DAY;

struct Operator {
    flow: PathBuf,
    scratch: Scratch,
    db: PathBuf,
    base: Value,
}

impl Operator {
    fn new() -> Self {
        let scratch = scratch();
        let db = scratch.0.join("native.sqlite");
        let store =
            SqliteTaskStore::initialize(&db, "workspace:r128:f408e4db11eeed42cbbef7db64882fba")
                .unwrap();
        let deployment = store.deployment();
        let source = r#"from rflow.local import task

@task
def work():
    from pathlib import Path
    from time import sleep
    with Path("entered").open("a") as log:
        log.write("entry\n")
    if Path("block").exists():
        Path("blocked").touch()
        for _ in range(1000):
            if Path("release").exists():
                break
            sleep(0.01)
        else:
            raise RuntimeError("fixture did not release the body")
    return False
"#;
        let plan = scratch.0.join("plan.json");
        let inputs = scratch.0.join("inputs.json");
        write_private(
            &plan,
            &serde_json::to_vec(&json!({
                "version":1, "source":source, "tasks":[{"name":"work","inputs":{}}]
            }))
            .unwrap(),
        );
        write_private(&inputs, b"{}");
        let base = json!({
            "version":1, "native_db":db, "namespace":deployment.namespace,
            "incarnation":deployment.incarnation, "trigger":TRIGGER,
            "tzif":utc_tzif(), "horizon_start_utc":-DAY,"horizon_end_utc":9*DAY,
            "first_day":1, "last_day":5, "second_of_day":0, "max_lateness_seconds":2*DAY,
            "task":"work", "ordinary_root":{"plan":plan,"retained_inputs":inputs},
        });
        Self {
            flow: installed_flow(),
            scratch,
            db,
            base,
        }
    }

    fn step(&self, name: &str, observed: i64, revision: Option<i64>) -> PathBuf {
        let mut profile = self.base.clone();
        profile["wake"] = json!({
            "observed_utc":observed, "page_days":2, "after_revision":0,
            "evaluation_limit":5, "expected_cursor_revision":revision,
        });
        self.profile(name, profile)
    }

    fn profile(&self, name: &str, mut profile: Value) -> PathBuf {
        let handoff = self.scratch.0.join(name);
        fs::DirBuilder::new().mode(0o700).create(&handoff).unwrap();
        profile["commands_dir"] = json!(handoff);
        let path = self.scratch.0.join(format!("{name}.json"));
        write_private(&path, &serde_json::to_vec(&profile).unwrap());
        path
    }

    fn call(&self, mode: &str, profile: &Path, args: &[&str]) -> Value {
        run(&self.flow, "schedule", mode, profile, args, true)
    }

    fn command(&self, mode: &str, profile: &Path, args: &[&str]) -> Command {
        let mut command = Command::new(&self.flow);
        command
            .args(["schedule", mode])
            .arg(profile)
            .args(args)
            .env_clear();
        command
    }

    fn discard_reply(&self, mode: &str, profile: &Path, args: &[&str]) {
        let output = self
            .command(mode, profile, args)
            .stdout(Stdio::null())
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
    }

    fn admission(&self, profile: &Path) -> Value {
        self.call("resolve", profile, &[])["admission"].clone()
    }

    fn inspect(&self, profile: &Path, evaluation: &str, day: &str) -> Value {
        self.call("inspect-day", profile, &[evaluation, day])["result"]["decision"].clone()
    }

    fn read(&self) -> SqliteTaskStore {
        SqliteTaskStore::open_read_only(&self.db).unwrap()
    }

    fn provision(&self, profile: &Path) -> CatalogTaskCut {
        let provision = self.call("provision-task", profile, &[]);
        let target = &provision["target"];
        let text = |key: &str| target[key].as_str().unwrap().to_owned();
        CatalogTaskCut {
            task: text("task"),
            definition: text("definition"),
            inputs: text("inputs"),
            output_contract: text("output_contract"),
        }
    }

    fn pinned_profile(&self, name: &str, mut profile: Value, cut: &CatalogTaskCut) -> PathBuf {
        profile["definition"] = json!(cut.definition);
        profile["inputs"] = json!(cut.inputs);
        profile["output_contract"] = json!(cut.output_contract);
        self.profile(name, profile)
    }

    fn select(&self, profile: &Path, members: &[&str]) -> (PathBuf, Value) {
        let sealed = self.call("backfill-select", profile, members);
        let path = profile.with_extension("selection.json");
        write_private(&path, &serde_json::to_vec(&sealed).unwrap());
        (path, sealed)
    }

    fn launch_with_competitor(&self, profile: &Path, args: &[&str]) {
        fs::write(self.scratch.0.join("block"), []).unwrap();
        let mut launcher = self
            .command("backfill-launch", profile, args)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        eprintln!(
            "waiting with no time limit; a hang here means: the body never signalled blocked"
        );
        while !self.scratch.0.join("blocked").exists() {
            assert!(
                launcher.try_wait().unwrap().is_none(),
                "the launch exited before its body blocked"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(
            run(
                &self.flow,
                "schedule",
                "backfill-launch",
                profile,
                args,
                false
            ),
            "rflow: DAILY_TASK_NOT_CLAIMABLE"
        );
        fs::write(self.scratch.0.join("release"), []).unwrap();
        let output = launcher.wait_with_output().unwrap();
        assert!(output.status.success(), "{output:?}");
    }
}

#[test]
#[ignore = "requires RF_M405_INSTALLED_FLOW with stock weekly ordinary schedules"]
fn wheel_installed_ordinary_weekly_retains_only_its_weekday_and_drains_in_order() {
    let mut owner = Operator::new();
    owner.base["trigger"] = json!("weekly-ordinary");
    owner.base["first_day"] = json!(2);
    owner.base["last_day"] = json!(17);
    owner.base["horizon_end_utc"] = json!(25 * DAY);
    owner.base["tzif"] = json!(utc_tzif_until(25 * DAY));
    owner.base["max_lateness_seconds"] = json!(0);
    owner.base["cadence"] = json!({"kind":"weekly","weekday":"sunday"});
    let profile = owner.profile("weekly-provision", owner.base.clone());
    let cut = owner.provision(&profile);
    let base = owner.pinned_profile("weekly-read", owner.base.clone(), &cut);
    let mut daily = owner.base.clone();
    daily.as_object_mut().unwrap().remove("cadence");
    let daily = owner.pinned_profile("weekly-crossed-daily", daily, &cut);
    run(
        &owner.flow,
        "schedule",
        "provision-task",
        &daily,
        &[],
        false,
    );

    let offline = ["plan.json", "inputs.json"].map(|name| {
        let path = owner.scratch.0.join(name);
        let away = path.with_extension("offline");
        fs::rename(&path, &away).unwrap();
        (path, away)
    });
    let evaluations = [3, 10, 17].map(|day| {
        let mut profile = owner.base.clone();
        profile["wake"] = json!({
            "observed_utc":day * DAY, "page_days":16, "after_revision":0, "evaluation_limit":16
        });
        let path = owner.pinned_profile(&format!("weekly-wake-{day}"), profile, &cut);
        owner.discard_reply("wake-once", &path, &["--evaluate-only"]);
        let resolved = owner.call("resolve", &path, &[]);
        assert_eq!(resolved["acceptance"]["status"], "retained");
        assert_eq!(resolved["acceptance"]["result"]["observed_utc"], day * DAY);
        assert_eq!(resolved["admission"]["status"], "inconclusive");
        resolved["acceptance"]["result"]["id"]
            .as_str()
            .unwrap()
            .to_owned()
    });
    let pending = owner.call("pending", &base, &[]);
    let keys = [3, 10, 17].map(|day| format!("schedule-tick-v1:{}", day * DAY));
    assert_eq!(
        pending["occurrences"],
        json!([
            {"evaluation_id":evaluations[0],"day":3,"request_key":keys[0]},
            {"evaluation_id":evaluations[1],"day":10,"request_key":keys[1]},
            {"evaluation_id":evaluations[2],"day":17,"request_key":keys[2]},
        ])
    );
    let absent = format!("{}:2", evaluations[0]);
    run(
        &owner.flow,
        "schedule",
        "backfill-select",
        &base,
        &[&absent],
        false,
    );
    let members = [
        format!("{}:17", evaluations[2]),
        format!("{}:3", evaluations[0]),
        format!("{}:10", evaluations[1]),
    ];
    let (file, selection) = owner.select(&base, &members.each_ref().map(String::as_str));
    let file = file.to_str().unwrap();
    let pin = selection["pin"].as_str().unwrap();
    run(&owner.flow, "schedule", "pending", &daily, &[], false);
    run(
        &owner.flow,
        "schedule",
        "backfill-launch",
        &daily,
        &[file, pin, "3"],
        false,
    );
    run(
        &owner.flow,
        "schedule",
        "backfill-launch",
        &base,
        &[file, pin, "3"],
        false,
    );
    assert!(
        owner
            .read()
            .lookup_trigger_run("weekly-ordinary", &keys[0])
            .unwrap()
            .is_none()
    );
    for (path, away) in &offline {
        fs::rename(away, path).unwrap();
    }
    assert_eq!(
        owner.inspect(&base, &evaluations[0], "2"),
        json!({"kind":"not_scheduled","settled_utc":2 * DAY})
    );
    let skip = [file, pin, "10", "--reason", "Weekly maintenance"];
    run(
        &owner.flow,
        "schedule",
        "backfill-skip",
        &daily,
        &skip,
        false,
    );
    assert_eq!(
        owner.call("backfill-launch", &base, &[file, pin, "17"])["status"],
        "waiting"
    );
    owner.discard_reply("backfill-launch", &base, &[file, pin, "3"]);
    assert_eq!(
        owner.call("backfill-launch", &base, &[file, pin, "17"])["status"],
        "waiting"
    );
    owner.discard_reply("backfill-skip", &base, &skip);
    let skipped = owner.call("backfill-skip", &base, &skip);
    assert_eq!(skipped["reason"], "Weekly maintenance");
    assert_eq!(skipped["request_key"], keys[1]);
    owner.launch_with_competitor(&base, &[file, pin, "17"]);
    for (path, away) in &offline {
        fs::rename(path, away).unwrap();
    }
    let progress = owner.call("backfill-inspect", &base, &[file, pin]);
    assert_eq!(progress["selection"], selection["selection"]);
    assert_eq!(progress["progress"][0]["execution"]["returned"], false);
    assert_eq!(progress["progress"][1]["execution"]["status"], "skipped");
    assert_eq!(
        progress["progress"][1]["execution"]["reason"],
        "Weekly maintenance"
    );
    assert_eq!(progress["progress"][2]["execution"]["returned"], false);
    assert_eq!(
        owner.call("backfill-launch", &base, &[file, pin, "17"]),
        progress["progress"][2]["execution"]
    );
    assert_eq!(owner.call("pending", &base, &[])["occurrences"], json!([]));
    assert!(
        owner
            .read()
            .lookup_trigger_run("weekly-ordinary", &keys[1])
            .unwrap()
            .is_none()
    );
    assert_eq!(
        fs::read_to_string(owner.scratch.0.join("entered")).unwrap(),
        "entry\n".repeat(2)
    );
}

#[test]
#[ignore = "requires RF_M405_INSTALLED_FLOW with stock weekly civil evidence"]
fn wheel_installed_ordinary_weekly_proves_gap_fold_and_cutoff() {
    assert_cadence_gap_fold_and_cutoff("weekly", |_| json!({"kind":"weekly","weekday":"sunday"}));
}

#[test]
#[ignore = "requires RF_M405_INSTALLED_FLOW with stock monthly civil evidence"]
fn wheel_installed_ordinary_monthly_proves_gap_fold_and_cutoff() {
    assert_cadence_gap_fold_and_cutoff("monthly", |day| json!({"kind":"monthly","day":day}));
}

fn assert_cadence_gap_fold_and_cutoff(cadence_name: &str, cadence: impl Fn(u8) -> Value) {
    const HAVANA: &[u8] =
        include_bytes!("../../../../tests/fixtures/calendar/monthly/America_Havana.tzif");
    const GAP_SETTLED: i64 = 1_710_048_600;
    const EARLY_FOLD: i64 = 1_730_608_200;
    const LATE_FOLD: i64 = 1_730_611_800;
    let mut owner = Operator::new();
    owner.base["tzif"] = json!(HAVANA);
    owner.base["horizon_start_utc"] = json!(1_704_067_200);
    owner.base["horizon_end_utc"] = json!(1_735_689_600);
    owner.base["second_of_day"] = json!(1800);
    owner.base["max_lateness_seconds"] = json!(3600);
    for (name, day_of_month, epoch_day, observed, kind) in [
        ("spring", 10, 19_792, GAP_SETTLED, "civil_gap"),
        ("fall", 3, 20_030, LATE_FOLD, "occurrence"),
        ("missed", 3, 20_030, LATE_FOLD + 1, "missed_deadline"),
    ] {
        let trigger = format!("{cadence_name}-{name}");
        owner.base["trigger"] = json!(trigger);
        owner.base["first_day"] = json!(epoch_day);
        owner.base["last_day"] = json!(epoch_day);
        owner.base["cadence"] = cadence(day_of_month);
        let provision = owner.profile(&trigger, owner.base.clone());
        let cut = owner.provision(&provision);
        let mut profile = owner.base.clone();
        profile["wake"] = json!({
            "observed_utc":observed, "page_days":1, "after_revision":0, "evaluation_limit":1
        });
        let profile = owner.pinned_profile(&format!("{trigger}-eval"), profile, &cut);
        let wake = owner.call("wake-once", &profile, &["--evaluate-only"]);
        let evaluation = wake["evaluation"]["id"].as_str().unwrap();
        let decision = owner.inspect(&profile, evaluation, &epoch_day.to_string());
        assert_eq!(decision["kind"], kind);
        let selector = format!("{evaluation}:{epoch_day}");
        if kind == "occurrence" {
            assert_eq!(decision["due_utc"], EARLY_FOLD);
            assert_eq!(decision["request_key"], "schedule-tick-v1:1730593800");
            let (file, sealed) = owner.select(&profile, &[&selector]);
            assert_eq!(sealed["selection"]["members"][0]["due_utc"], EARLY_FOLD);
            let args = [
                file.to_str().unwrap(),
                sealed["pin"].as_str().unwrap(),
                &epoch_day.to_string(),
            ];
            assert_eq!(
                owner.call("backfill-launch", &profile, &args)["returned"],
                false
            );
            let retained = owner
                .read()
                .lookup_trigger_evaluation(&trigger, evaluation)
                .unwrap()
                .unwrap();
            assert_eq!(retained.requests.len(), 1);
        } else {
            assert_eq!(
                decision,
                if kind == "civil_gap" {
                    json!({"kind": kind, "settled_utc": GAP_SETTLED})
                } else {
                    json!({"kind": kind, "due_utc": EARLY_FOLD})
                }
            );
            run(
                &owner.flow,
                "schedule",
                "backfill-select",
                &profile,
                &[&selector],
                false,
            );
            assert_eq!(
                owner.call("pending", &profile, &[])["occurrences"],
                json!([])
            );
        }
    }
}

#[test]
#[ignore = "requires RF_M405_INSTALLED_FLOW with stock monthly ordinary schedules"]
fn wheel_installed_ordinary_monthly_uses_real_dates_and_replays_original_dispositions() {
    let mut owner = Operator::new();
    owner.base["horizon_end_utc"] = json!(20_000 * DAY);
    owner.base["tzif"] = json!(utc_tzif_until(20_000 * DAY));
    owner.base["max_lateness_seconds"] = json!(DAY);
    // Isolate each calendar edge in its own trigger and exact target.
    for (trigger, day, first, last, scheduled) in [
        ("nonleap-february", 29, 19_416, 19_417, None), // 2023-02-28 to 03-01
        ("leap-february", 29, 19_781, 19_783, Some(19_782)), // 2024-02-29
        ("short-month", 31, 19_843, 19_844, None),      // 2024-04-30 to 05-01
        ("long-month", 31, 19_873, 19_875, Some(19_874)), // 2024-05-31
    ] {
        let mut profile = owner.base.clone();
        profile["trigger"] = json!(trigger);
        profile["first_day"] = json!(first);
        profile["last_day"] = json!(last);
        profile["cadence"] = json!({"kind":"monthly","day":day});
        profile["wake"] = json!({
            "observed_utc":last * DAY, "page_days":3, "after_revision":0, "evaluation_limit":3
        });
        let provision = owner.profile(trigger, profile.clone());
        let cut = owner.provision(&provision);
        let bound = owner.pinned_profile(&format!("{trigger}-wake"), profile.clone(), &cut);
        let offline = ["plan.json", "inputs.json"].map(|name| {
            let path = owner.scratch.0.join(name);
            let away = path.with_extension("offline");
            fs::rename(&path, &away).unwrap();
            (path, away)
        });
        owner.discard_reply("wake-once", &bound, &["--evaluate-only"]);
        let resolved = owner.call("resolve", &bound, &[]);
        assert_eq!(resolved["acceptance"]["status"], "retained");
        assert_eq!(resolved["admission"]["status"], "inconclusive");
        let evaluation = resolved["acceptance"]["result"]["id"].as_str().unwrap();
        let recovered = owner
            .read()
            .lookup_trigger_evaluation(trigger, evaluation)
            .unwrap()
            .unwrap();
        assert_eq!(recovered.requests.len(), usize::from(scheduled.is_some()));
        for date in (first..=last).filter(|date| Some(*date) != scheduled) {
            assert_eq!(
                run(
                    &owner.flow,
                    "schedule",
                    "backfill-select",
                    &bound,
                    &[&format!("{evaluation}:{date}")],
                    false
                ),
                "rflow: INVALID_DAILY_BACKFILL_SELECTION"
            );
        }
        let pending = owner.call("pending", &bound, &[]);
        if let Some(date) = scheduled {
            let key = format!("schedule-tick-v1:{}", date * DAY);
            assert_eq!(
                pending["occurrences"],
                json!([
                    {"evaluation_id":evaluation,"day":date,"request_key":key}
                ])
            );
            let (file, selection) = owner.select(&bound, &[&format!("{evaluation}:{date}")]);
            let file = file.to_str().unwrap();
            let pin = selection["pin"].as_str().unwrap();
            let date_text = date.to_string();
            let launch = [file, pin, &date_text];
            profile["cadence"]["day"] = json!(day - 1);
            let crossed = owner.pinned_profile(&format!("{trigger}-changed"), profile, &cut);
            run(&owner.flow, "schedule", "pending", &crossed, &[], false);
            run(
                &owner.flow,
                "schedule",
                "backfill-launch",
                &crossed,
                &launch,
                false,
            );
            assert!(
                owner
                    .read()
                    .lookup_trigger_run(trigger, &key)
                    .unwrap()
                    .is_none()
            );
            let reason = "Owner skipped the May 31 occurrence";
            let skip = [file, pin, &date_text, "--reason", reason];
            let execution = if day == 29 {
                for (path, away) in &offline {
                    fs::rename(away, path).unwrap();
                }
                owner.launch_with_competitor(&bound, &launch);
                for (path, away) in &offline {
                    fs::rename(path, away).unwrap();
                }
                run(
                    &owner.flow,
                    "schedule",
                    "backfill-skip",
                    &bound,
                    &skip,
                    false,
                );
                let replay = owner.call("backfill-launch", &bound, &launch);
                assert_eq!(replay["status"], "accepted");
                assert_eq!(replay["returned"], false);
                assert_eq!(
                    replay["receipt"]["completion"]["fence"]["invocation"]["run"],
                    owner
                        .read()
                        .lookup_trigger_run(trigger, &key)
                        .unwrap()
                        .unwrap()
                        .id
                );
                replay
            } else {
                owner.discard_reply("backfill-skip", &bound, &skip);
                let replay = owner.call("backfill-skip", &bound, &skip);
                assert_eq!(replay["request_key"], key);
                assert_eq!(replay["reason"], reason);
                assert!(
                    owner
                        .read()
                        .lookup_trigger_run(trigger, &key)
                        .unwrap()
                        .is_none()
                );
                json!({"status":"skipped","invocation":null,"reason":reason})
            };
            let progress = owner.call("backfill-inspect", &bound, &[file, pin]);
            assert_eq!(progress["selection"], selection["selection"]);
            assert_eq!(progress["progress"][0]["execution"], execution);
            assert_eq!(owner.call("backfill-launch", &bound, &launch), execution);
        } else {
            assert_eq!(pending["occurrences"], json!([]));
        }
        for (path, away) in &offline {
            fs::rename(away, path).unwrap();
        }
        for date in first..=last {
            let decision = owner.inspect(&bound, evaluation, &date.to_string());
            if Some(date) == scheduled {
                let kind = if day == 29 { "occurrence" } else { "skipped" };
                assert_eq!(decision["kind"], kind);
                assert_eq!(decision["due_utc"], date * DAY);
            } else {
                assert_eq!(
                    decision,
                    json!({"kind":"not_scheduled","settled_utc":date * DAY})
                );
            }
        }
        assert_eq!(owner.call("pending", &bound, &[])["occurrences"], json!([]));
        assert_eq!(owner.read().trigger_cursor(trigger).unwrap().revision, 1);
    }
    assert_eq!(
        fs::read_to_string(owner.scratch.0.join("entered")).unwrap(),
        "entry\n"
    );
}

#[test]
#[ignore = "requires RF_M405_INSTALLED_FLOW with stock monthly ordinary schedules"]
fn wheel_installed_ordinary_monthly_drains_a_multi_month_registration() {
    const TRIGGER: &str = "monthly-day-31";
    const FIRST: i64 = 19_750; // 2024-01-28
    const JAN_31: i64 = 19_753;
    const FEB_29: i64 = 19_782;
    const MAR_31: i64 = 19_813;
    const PERIODS: i64 = MAR_31 - FIRST + 1; // 64 days inclusive

    let mut owner = Operator::new();
    owner.base["trigger"] = json!(TRIGGER);
    owner.base["first_day"] = json!(FIRST);
    owner.base["last_day"] = json!(MAR_31);
    owner.base["horizon_end_utc"] = json!(20_000 * DAY);
    owner.base["tzif"] = json!(utc_tzif_until(20_000 * DAY));
    owner.base["max_lateness_seconds"] = json!(0);
    owner.base["cadence"] = json!({"kind":"monthly","day":31});

    let mut too_long = owner.base.clone();
    too_long["first_day"] = json!(FIRST - 1);
    let too_long = owner.profile("monthly-too-long", too_long);
    assert_eq!(
        run(
            &owner.flow,
            "schedule",
            "provision-task",
            &too_long,
            &[],
            false
        ),
        "rflow: INVALID_DAILY_OPERATOR_CONFIG"
    );
    let provision = owner.profile("monthly-provision", owner.base.clone());
    let cut = owner.provision(&provision);
    let base = owner.pinned_profile("monthly-read", owner.base.clone(), &cut);
    let mut changed = owner.base.clone();
    changed["last_day"] = json!(MAR_31 - 1);
    let changed = owner.pinned_profile("monthly-changed-range", changed, &cut);
    run(
        &owner.flow,
        "schedule",
        "provision-task",
        &changed,
        &[],
        false,
    );

    let wake = |observed: i64| {
        let mut profile = owner.base.clone();
        profile["wake"] = json!({
            "observed_utc":observed,"page_days":1,"after_revision":0,"evaluation_limit":PERIODS
        });
        profile
    };
    for (field, value) in [("page_days", 65), ("evaluation_limit", PERIODS - 1)] {
        let mut profile = wake(FIRST * DAY);
        profile["wake"][field] = json!(value);
        let path = owner.pinned_profile(&format!("invalid-{field}"), profile, &cut);
        assert_eq!(
            run(
                &owner.flow,
                "schedule",
                "wake-once",
                &path,
                &["--evaluate-only"],
                false
            ),
            "rflow: INVALID_DAILY_OPERATOR_CONFIG"
        );
    }
    assert_eq!(owner.read().trigger_cursor(TRIGGER).unwrap().revision, 0);

    let offline = ["plan.json", "inputs.json"].map(|name| {
        let path = owner.scratch.0.join(name);
        let away = path.with_extension("offline");
        fs::rename(&path, &away).unwrap();
        (path, away)
    });
    let jan_key = format!("schedule-tick-v1:{}", JAN_31 * DAY);
    let mar_key = format!("schedule-tick-v1:{}", MAR_31 * DAY);
    let mut evaluations = Vec::new();
    // Use the worst-case revision count: one retained evaluation for every
    // civil date. The March request will be beyond the old discovery cap.
    for day in FIRST..=MAR_31 {
        let path = owner.pinned_profile(&format!("wake-{day}"), wake(day * DAY), &cut);
        owner.discard_reply("wake-once", &path, &["--evaluate-only"]);
        let resolved = owner.call("resolve", &path, &[]);
        assert_eq!(resolved["acceptance"]["status"], "retained");
        assert_eq!(resolved["acceptance"]["result"]["observed_utc"], day * DAY);
        assert_eq!(resolved["admission"]["status"], "inconclusive");
        let id = resolved["acceptance"]["result"]["id"].as_str().unwrap();
        let retained = owner
            .read()
            .lookup_trigger_evaluation(TRIGGER, id)
            .unwrap()
            .unwrap();
        assert_eq!(retained.expected_revision, day - FIRST);
        let expected = match day {
            JAN_31 => vec![jan_key.as_str()],
            MAR_31 => vec![mar_key.as_str()],
            _ => vec![],
        };
        let keys: Vec<_> = retained
            .requests
            .iter()
            .map(|request| request.key.as_str())
            .collect();
        assert_eq!(keys, expected);
        evaluations.push(retained);
    }
    let retained_day = |day| &evaluations[usize::try_from(day - FIRST).unwrap()].id;
    let jan = retained_day(JAN_31);
    let mar = retained_day(MAR_31);
    let pending = || {
        let mut cursor = String::new();
        let mut occurrences = Vec::new();
        // Four full 16-revision seeks plus the empty final seek.
        for _ in 0..5 {
            let page = owner.call("pending", &base, &["--after", &cursor]);
            occurrences.extend(page["occurrences"].as_array().unwrap().iter().cloned());
            let Some(next) = page["next"].as_str() else {
                return occurrences;
            };
            cursor = next.to_owned();
        }
        panic!("pending scan did not terminate within the registered range");
    };
    let queued = pending();
    assert_eq!(
        json!(queued),
        json!([
            {"evaluation_id":jan,"day":JAN_31,"request_key":jan_key},
            {"evaluation_id":mar,"day":MAR_31,"request_key":mar_key}
        ])
    );
    run(&owner.flow, "schedule", "pending", &changed, &[], false);
    assert_eq!(
        run(
            &owner.flow,
            "schedule",
            "backfill-select",
            &base,
            &[&format!("{}:{FEB_29}", retained_day(FEB_29))],
            false,
        ),
        "rflow: INVALID_DAILY_BACKFILL_SELECTION"
    );
    let (file, selection) = owner.select(
        &base,
        &[&format!("{mar}:{MAR_31}"), &format!("{jan}:{JAN_31}")],
    );
    let file = file.to_str().unwrap();
    let pin = selection["pin"].as_str().unwrap();
    let march = MAR_31.to_string();
    let launch = [file, pin, &march];
    for (path, away) in &offline {
        fs::rename(away, path).unwrap();
    }
    for day in [FEB_29, FEB_29 + 1] {
        assert_eq!(
            owner.inspect(&base, retained_day(day), &day.to_string()),
            json!({"kind":"not_scheduled","settled_utc":day * DAY})
        );
    }
    assert_eq!(
        owner.call("backfill-launch", &base, &launch)["status"],
        "waiting"
    );
    assert_eq!(pending(), queued);

    let january = JAN_31.to_string();
    let reason = "January maintenance";
    let skip = [file, pin, &january, "--reason", reason];
    owner.discard_reply("backfill-skip", &base, &skip);
    assert_eq!(owner.call("backfill-skip", &base, &skip)["reason"], reason);
    assert!(
        owner
            .read()
            .lookup_trigger_run(TRIGGER, &jan_key)
            .unwrap()
            .is_none()
    );
    let drain = owner.pinned_profile("monthly-drain", wake(MAR_31 * DAY), &cut);
    owner.discard_reply("wake-once", &drain, &[]);
    let admitted = owner.admission(&drain);
    assert_eq!(admitted["status"], "retained");
    assert_eq!(admitted["result"]["evaluation_id"], *mar);
    assert_eq!(admitted["result"]["request_key"], mar_key);
    assert!(!admitted["result"]["invocation"].is_null());
    owner.discard_reply("backfill-launch", &base, &launch);
    for (path, away) in &offline {
        fs::rename(path, away).unwrap();
    }
    let retained = owner.call("backfill-inspect", &base, &[file, pin]);
    assert_eq!(retained["selection"], selection["selection"]);
    assert_eq!(retained["progress"][0]["execution"]["status"], "skipped");
    assert_eq!(retained["progress"][0]["execution"]["reason"], reason);
    let execution = &retained["progress"][1]["execution"];
    assert_eq!(execution["status"], "accepted");
    assert_eq!(execution["returned"], false);
    assert_eq!(
        execution["receipt"]["completion"]["fence"]["invocation"],
        admitted["result"]["invocation"]
    );
    assert_eq!(&owner.call("backfill-launch", &base, &launch), execution);
    assert_eq!(owner.admission(&drain), admitted);
    assert!(pending().is_empty());
    let store = owner.read();
    assert_eq!(store.trigger_cursor(TRIGGER).unwrap().revision, PERIODS);
    for evaluation in evaluations {
        assert_eq!(
            store
                .lookup_trigger_evaluation(TRIGGER, &evaluation.id)
                .unwrap(),
            Some(evaluation)
        );
    }
    assert_eq!(
        fs::read_to_string(owner.scratch.0.join("entered")).unwrap(),
        "entry\n"
    );
}

#[test]
#[ignore = "requires RF_M405_INSTALLED_FLOW with stock daily civil backfill"]
fn wheel_installed_ordinary_daily_sparse_backfill_keeps_civil_gap_and_fold() {
    // Repository-pinned IANA bytes. All epochs below are independent Havana
    // wall-clock expectations for 2024; no host zoneinfo is read by the fixture.
    const HAVANA: &[u8] =
        include_bytes!("../../../../tests/fixtures/calendar/monthly/America_Havana.tzif");
    const SPRING: &str = "daily-havana-spring";
    const GAP_DAY: i64 = 19_792; // March 10
    const GAP_SETTLED: i64 = 1_710_048_600; // 05:30Z, conservative gap bound
    const AFTER_GAP_DUE: i64 = 1_710_131_400; // March 11 04:30Z
    const AFTER_GAP_KEY: &str = "schedule-tick-v1:1710117000";
    const FALL: &str = "daily-havana-fall";
    const FOLD_DAY: i64 = 20_030; // November 3
    const EARLY_FOLD: i64 = 1_730_608_200; // 04:30Z
    const LATE_FOLD: i64 = 1_730_611_800; // 05:30Z
    const FOLD_KEY: &str = "schedule-tick-v1:1730593800";
    const AFTER_FOLD_DUE: i64 = 1_730_698_200; // November 4 05:30Z
    const AFTER_FOLD_KEY: &str = "schedule-tick-v1:1730680200";

    let mut owner = Operator::new();
    owner.base["tzif"] = json!(HAVANA);
    owner.base["horizon_start_utc"] = json!(1_704_067_200); // 2024-01-01T00:00Z
    owner.base["horizon_end_utc"] = json!(1_735_689_600); // 2025-01-01T00:00Z
    owner.base["second_of_day"] = json!(1800); // 00:30 in the pinned calendar
    owner.base["max_lateness_seconds"] = json!(3600);
    owner.base["trigger"] = json!(SPRING);
    owner.base["first_day"] = json!(GAP_DAY);
    owner.base["last_day"] = json!(GAP_DAY + 1);
    let gap = owner.step("civil-gap", GAP_SETTLED, Some(0));
    let cut = owner.provision(&gap);
    let early = owner.step("civil-gap-early", GAP_SETTLED - 1, Some(0));
    assert_eq!(
        owner.call("wake-once", &early, &[])["evaluation"],
        Value::Null
    );
    assert_eq!(owner.read().trigger_cursor(SPRING).unwrap().revision, 0);
    let wake = owner.call("wake-once", &gap, &[]);
    assert_eq!(wake["status"], "no_candidate");
    let eval = wake["evaluation"]["id"].as_str().unwrap();
    let gap_day = GAP_DAY.to_string();
    assert_eq!(
        owner.inspect(&gap, eval, &gap_day),
        json!({"kind":"civil_gap","settled_utc":GAP_SETTLED})
    );
    assert!(
        owner
            .read()
            .lookup_trigger_evaluation(SPRING, eval)
            .unwrap()
            .unwrap()
            .requests
            .is_empty()
    );
    let spring = owner.pinned_profile("civil-spring-pinned", owner.base.clone(), &cut);
    assert_eq!(
        run(
            &owner.flow,
            "schedule",
            "backfill-select",
            &spring,
            &[&format!("{eval}:{GAP_DAY}")],
            false
        ),
        "rflow: INVALID_DAILY_BACKFILL_SELECTION"
    );
    let after_gap = owner.step("civil-after-gap", AFTER_GAP_DUE, Some(1));
    let wake = owner.call("wake-once", &after_gap, &[]);
    let eval = wake["evaluation"]["id"].as_str().unwrap();
    let (file, selection) = owner.select(&spring, &[&format!("{eval}:{}", GAP_DAY + 1)]);
    assert_eq!(
        selection["selection"]["members"][0]["due_utc"],
        AFTER_GAP_DUE
    );
    assert_eq!(
        selection["selection"]["members"][0]["request_key"],
        AFTER_GAP_KEY
    );
    let spring_result = owner.call(
        "backfill-launch",
        &spring,
        &[
            file.to_str().unwrap(),
            selection["pin"].as_str().unwrap(),
            &(GAP_DAY + 1).to_string(),
        ],
    );
    assert_eq!(spring_result["returned"], false);

    owner.base["trigger"] = json!(FALL);
    owner.base["first_day"] = json!(FOLD_DAY);
    owner.base["last_day"] = json!(FOLD_DAY + 1);
    // A delayed wake at the later wall-clock occurrence is exactly at the
    // earlier occurrence's catch-up deadline. It cannot open a second request.
    let fold = owner.step("civil-fold", LATE_FOLD, Some(0));
    let cut = owner.provision(&fold);
    let wake = owner.call("wake-once", &fold, &[]);
    let fold_eval = wake["evaluation"]["id"].as_str().unwrap();
    assert_eq!(wake["status"], "admitted");
    assert_eq!(wake["selected"]["request_key"], FOLD_KEY);
    let fold_day = FOLD_DAY.to_string();
    let decision = owner.inspect(&fold, fold_eval, &fold_day);
    assert_eq!(decision["due_utc"], EARLY_FOLD);
    let retained = owner
        .read()
        .lookup_trigger_evaluation(FALL, fold_eval)
        .unwrap()
        .unwrap();
    assert_eq!(
        retained
            .requests
            .iter()
            .map(|r| r.key.as_str())
            .collect::<Vec<_>>(),
        [FOLD_KEY]
    );
    let repeated = owner.step("civil-fold-repeat", LATE_FOLD, Some(1));
    assert_eq!(
        owner.call("wake-once", &repeated, &[])["evaluation"],
        Value::Null
    );
    assert_eq!(owner.read().trigger_cursor(FALL).unwrap().revision, 1);
    let after_fold = owner.step("civil-after-fold", AFTER_FOLD_DUE, Some(1));
    let later = owner.call("wake-once", &after_fold, &[]);
    let later_eval = later["evaluation"]["id"].as_str().unwrap();
    assert_eq!(later["status"], "waiting");
    let head = owner.read().trigger_cursor(FALL).unwrap();
    let pinned = owner.pinned_profile("civil-fall-pinned", owner.base.clone(), &cut);
    let later_day = (FOLD_DAY + 1).to_string();
    let (file, sealed) = owner.select(
        &pinned,
        &[
            &format!("{fold_eval}:{fold_day}"),
            &format!("{later_eval}:{later_day}"),
        ],
    );
    let file = file.to_str().unwrap();
    let pin = sealed["pin"].as_str().unwrap();
    let row = &sealed["selection"]["members"][0];
    assert_eq!(
        row,
        &json!({"day":FOLD_DAY,"due_utc":EARLY_FOLD,
                           "evaluation_id":fold_eval,"request_key":FOLD_KEY})
    );
    assert_eq!(sealed["selection"]["members"][1]["due_utc"], AFTER_FOLD_DUE);
    assert_eq!(
        sealed["selection"]["members"][1]["request_key"],
        AFTER_FOLD_KEY
    );

    let mut changed_bytes = owner.base.clone();
    // Change an abbreviation byte, leaving the tested offsets intact.
    let abbr = HAVANA
        .windows(4)
        .position(|bytes| bytes == b"LMT\0")
        .unwrap();
    changed_bytes["tzif"][abbr] = json!(b'X');
    let mut changed_horizon = owner.base.clone();
    changed_horizon["horizon_start_utc"] = json!(1_704_067_200 - DAY);
    for (name, profile) in [
        ("civil-changed-bytes", changed_bytes),
        ("civil-changed-horizon", changed_horizon),
    ] {
        let changed = owner.pinned_profile(name, profile, &cut);
        assert_eq!(
            run(
                &owner.flow,
                "schedule",
                "inspect-day",
                &changed,
                &[fold_eval, &fold_day],
                false
            ),
            "rflow: DAILY_OPERATOR_INSPECTION_FAILED"
        );
        assert_eq!(
            run(
                &owner.flow,
                "schedule",
                "backfill-inspect",
                &changed,
                &[file, pin],
                false
            ),
            "rflow: INVALID_DAILY_BACKFILL_SELECTION"
        );
        assert_eq!(
            run(
                &owner.flow,
                "schedule",
                "backfill-skip",
                &changed,
                &[
                    file,
                    pin,
                    &later_day,
                    "--reason",
                    "Must not cross the calendar pin"
                ],
                false
            ),
            "rflow: INVALID_DAILY_BACKFILL_SELECTION"
        );
    }

    let civil_call = |mode, zone, args: &[&str]| -> Value {
        let output = owner
            .command(mode, &pinned, args)
            .env("TZ", zone)
            .env("TZDIR", owner.scratch.0.join("no-host-zoneinfo"))
            .output()
            .unwrap();
        assert!(
            output.status.success() && output.stderr.is_empty(),
            "{output:?}"
        );
        serde_json::from_slice(&output.stdout).unwrap()
    };
    let receipt = civil_call("backfill-launch", "GMT+11", &[file, pin, &fold_day]);
    assert_eq!(receipt["returned"], false);
    assert_eq!(
        receipt["receipt"]["completion"]["fence"]["invocation"],
        wake["selected"]["invocation"]
    );
    let reason = "Do not run the post-fold occurrence";
    civil_call(
        "backfill-skip",
        "GMT-9",
        &[file, pin, &later_day, "--reason", reason],
    );
    fs::rename(
        owner.scratch.0.join("plan.json"),
        owner.scratch.0.join("plan.offline"),
    )
    .unwrap();
    fs::rename(
        owner.scratch.0.join("inputs.json"),
        owner.scratch.0.join("inputs.offline"),
    )
    .unwrap();
    let stopped = civil_call("backfill-inspect", "GMT-9", &[file, pin]);
    assert_eq!(stopped["selection"], sealed["selection"]);
    assert_eq!(stopped["progress"][0]["execution"], receipt);
    assert_eq!(
        stopped["progress"][1]["execution"],
        json!({"status":"skipped","invocation":null,"reason":reason})
    );
    assert_eq!(
        civil_call("backfill-launch", "UTC0", &[file, pin, &fold_day]),
        receipt
    );
    let read = owner.read();
    assert_eq!(read.trigger_cursor(FALL).unwrap(), head);
    assert_eq!(
        read.lookup_trigger_evaluation(FALL, fold_eval).unwrap(),
        Some(retained)
    );
    assert!(
        read.lookup_trigger_run(FALL, AFTER_FOLD_KEY)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        fs::read_to_string(owner.scratch.0.join("entered")).unwrap(),
        "entry\n".repeat(2)
    );
}

#[test]
#[ignore = "requires RF_M405_INSTALLED_FLOW with stock sparse daily backfill disposition"]
fn wheel_installed_ordinary_daily_sparse_backfill_skip_replays_and_drains() {
    let owner = Operator::new();
    let first = owner.step("skip-first", OBSERVED, Some(0));
    let cut = owner.provision(&first);
    let first_wake = owner.call("wake-once", &first, &[]);
    let first_eval = first_wake["evaluation"]["id"].as_str().unwrap();
    let second = owner.step("skip-queued", OBSERVED, Some(1));
    let second_wake = owner.call("wake-once", &second, &[]);
    let second_eval = second_wake["evaluation"]["id"].as_str().unwrap();
    let third = owner.step("skip-later", FINAL_CUT, Some(2));
    let third_wake = owner.call("wake-once", &third, &[]);
    let third_eval = third_wake["evaluation"]["id"].as_str().unwrap();
    assert_eq!(third_wake["status"], "waiting");
    let head = owner.read().trigger_cursor(TRIGGER).unwrap();
    owner.call("launch-task", &first, &[first_eval, DAY_TWO]);

    let profile = owner.pinned_profile("selected-skip", owner.base.clone(), &cut);
    let (file, sealed) = owner.select(
        &profile,
        &[&format!("{second_eval}:3"), &format!("{third_eval}:5")],
    );
    let file = file.to_str().unwrap();
    let pin = sealed["pin"].as_str().unwrap();
    let reason = "  Owner approved: café maintenance  ";
    for (supplied_pin, day, error) in [
        ("wrong-pin", "3", "INVALID_DAILY_BACKFILL_SELECTION"),
        (pin, "4", "DAILY_BACKFILL_DAY_NOT_SELECTED"),
    ] {
        assert_eq!(
            run(
                &owner.flow,
                "schedule",
                "backfill-skip",
                &profile,
                &[file, supplied_pin, day, "--reason", reason],
                false,
            ),
            format!("rflow: {error}")
        );
    }
    assert_eq!(
        owner.inspect(&second, second_eval, "3")["kind"],
        "occurrence"
    );
    // The disposition needs neither source files nor a running engine.
    let plan = owner.scratch.0.join("plan.json");
    let offline = owner.scratch.0.join("plan.offline");
    fs::rename(&plan, &offline).unwrap();
    fs::remove_dir(profile.with_extension("")).unwrap();
    let skip = &[file, pin, "3", "--reason", reason];
    owner.discard_reply("backfill-skip", &profile, skip);
    let skipped = json!({"status":"skipped","invocation":null,"reason":reason});
    let stopped = owner.call("backfill-inspect", &profile, &[file, pin]);
    assert_eq!(stopped["selection"], sealed["selection"]);
    assert_eq!(stopped["progress"][0]["execution"], skipped);
    assert_eq!(
        owner.call("backfill-skip", &profile, skip),
        json!({"status":"skipped","invocation":null,"reason":reason,"pin":pin,"day":3,
               "evaluation_id":second_eval,"request_key":DAY_THREE})
    );
    assert_eq!(
        run(
            &owner.flow,
            "schedule",
            "backfill-skip",
            &profile,
            &[file, pin, "3", "--reason", "Changed reason"],
            false,
        ),
        "rflow: DAILY_OPERATOR_SKIP_REFUSED"
    );
    assert_eq!(
        owner.call("backfill-launch", &profile, &[file, pin, "3"]),
        skipped
    );
    fs::rename(&offline, &plan).unwrap();

    // The unselected earlier day remains pending and still blocks day five.
    assert_eq!(
        owner.inspect(&second, second_eval, "4")["kind"],
        "occurrence"
    );
    assert_eq!(
        owner.call("backfill-launch", &profile, &[file, pin, "5"])["status"],
        "waiting"
    );
    let drain = owner.step("skip-drain-unselected", FINAL_CUT, None);
    let wake = owner.call("wake-once", &drain, &[]);
    assert_eq!(wake["selected"]["request_key"], DAY_FOUR);
    owner.call("launch-task", &drain, &[second_eval, DAY_FOUR]);
    let receipt = owner.call("backfill-launch", &profile, &[file, pin, "5"]);
    assert_eq!(receipt["status"], "accepted");
    assert_eq!(receipt["returned"], false);
    assert_eq!(
        run(
            &owner.flow,
            "schedule",
            "backfill-skip",
            &profile,
            &[file, pin, "5", "--reason", reason],
            false,
        ),
        "rflow: DAILY_OPERATOR_SKIP_REFUSED"
    );
    fs::rename(&plan, &offline).unwrap();
    let stopped = owner.call("backfill-inspect", &profile, &[file, pin]);
    assert_eq!(stopped["selection"], sealed["selection"]);
    assert_eq!(stopped["progress"][0]["execution"], skipped);
    assert_eq!(stopped["progress"][1]["execution"], receipt);
    let read = owner.read();
    assert!(
        read.lookup_trigger_run(TRIGGER, DAY_THREE)
            .unwrap()
            .is_none()
    );
    assert_eq!(read.trigger_cursor(TRIGGER).unwrap(), head);
    assert_eq!(
        fs::read_to_string(owner.scratch.0.join("entered")).unwrap(),
        "entry\n".repeat(3)
    );
}

#[test]
#[ignore = "requires RF_M405_INSTALLED_FLOW with stock sparse daily backfill disposition"]
fn wheel_installed_ordinary_daily_sparse_backfill_skip_competes_with_launch() {
    let owner = Operator::new();
    let first = owner.step("race-first", OBSERVED, Some(0));
    let cut = owner.provision(&first);
    let first_wake = owner.call("wake-once", &first, &[]);
    let first_eval = first_wake["evaluation"]["id"].as_str().unwrap();
    let second = owner.step("race-second", OBSERVED, Some(1));
    let second_wake = owner.call("wake-once", &second, &[]);
    let second_eval = second_wake["evaluation"]["id"].as_str().unwrap();
    assert_eq!(second_wake["status"], "waiting");
    owner.call("launch-task", &first, &[first_eval, DAY_TWO]);
    let profile = owner.pinned_profile("selected-race", owner.base.clone(), &cut);
    let (file, sealed) = owner.select(&profile, &[&format!("{second_eval}:3")]);
    let file = file.to_str().unwrap();
    let pin = sealed["pin"].as_str().unwrap();
    let reason = "Operator skip competes with the selected launch";

    let skip = owner
        .command(
            "backfill-skip",
            &profile,
            &[file, pin, "3", "--reason", reason],
        )
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let launch = owner.call("backfill-launch", &profile, &[file, pin, "3"]);
    let skip = skip.wait_with_output().unwrap();
    let progress =
        owner.call("backfill-inspect", &profile, &[file, pin])["progress"][0]["execution"].clone();
    let run = owner.read().lookup_trigger_run(TRIGGER, DAY_THREE).unwrap();
    assert_eq!(progress, launch);
    let count = if skip.status.success() {
        assert!(run.is_none());
        assert_eq!(
            progress,
            json!({"status":"skipped","invocation":null,"reason":reason})
        );
        1
    } else {
        assert_eq!(
            String::from_utf8(skip.stderr).unwrap().trim(),
            "rflow: DAILY_OPERATOR_SKIP_REFUSED"
        );
        assert_eq!(progress["status"], "accepted");
        assert_eq!(
            progress["receipt"]["completion"]["fence"]["invocation"]["run"],
            run.unwrap().id
        );
        2
    };
    assert_eq!(
        fs::read_to_string(owner.scratch.0.join("entered")).unwrap(),
        "entry\n".repeat(count)
    );
}

fn queue_five_days_for_cancellation(owner: &Operator) -> (PathBuf, String) {
    let mut base = owner.base.clone();
    base["max_lateness_seconds"] = json!(4 * DAY);
    let cut = owner.provision(&owner.profile("cancel-provision", base.clone()));
    let mut wake = base.clone();
    wake["wake"] = json!({
        "observed_utc":FINAL_CUT,"page_days":5,"after_revision":0,
        "evaluation_limit":5,"expected_cursor_revision":0
    });
    let wake = owner.pinned_profile("cancel-evaluate", wake, &cut);
    let retained = owner.call("wake-once", &wake, &["--evaluate-only"]);
    let evaluation = retained["evaluation"]["id"].as_str().unwrap().to_owned();
    (
        owner.pinned_profile("cancel-pinned", base, &cut),
        evaluation,
    )
}

#[test]
#[ignore = "requires RF_M405_INSTALLED_FLOW with ordinary selection cancellation"]
fn wheel_installed_ordinary_daily_backfill_cancel_rolls_back_conflicts_and_replays() {
    let owner = Operator::new();
    let (profile, evaluation) = queue_five_days_for_cancellation(&owner);
    let (file, sealed) = owner.select(
        &profile,
        &[5, 3, 2, 1]
            .map(|day| format!("{evaluation}:{day}"))
            .each_ref()
            .map(String::as_str),
    );
    let file = file.to_str().unwrap();
    let pin = sealed["pin"].as_str().unwrap();
    let reason = "Owner approved: upstream maintenance";
    let cancel = [file, pin, "--reason", reason];
    let head = owner.read().trigger_cursor(TRIGGER).unwrap();
    let skipped = json!({"status":"skipped","invocation":null,"reason":reason});
    let before = owner.call("pending", &profile, &[]);

    // A matching prior single skip is replayable. A different reason at the
    // last member refuses the batch after the earlier members were staged.
    owner.call(
        "backfill-skip",
        &profile,
        &[file, pin, "5", "--reason", reason],
    );
    let pending = owner.call("pending", &profile, &[]);
    assert_eq!(
        pending["occurrences"],
        json!(before["occurrences"].as_array().unwrap()[..4])
    );
    let offline = ["plan.json", "inputs.json"].map(|name| {
        let path = owner.scratch.0.join(name);
        let away = path.with_extension("offline");
        fs::rename(&path, &away).unwrap();
        (path, away)
    });
    assert_eq!(
        run(
            &owner.flow,
            "schedule",
            "backfill-cancel",
            &profile,
            &[file, pin, "--reason", "Changed reason"],
            false,
        ),
        "rflow: DAILY_BACKFILL_CANCEL_REFUSED"
    );
    run(
        &owner.flow,
        "schedule",
        "backfill-cancel",
        &profile,
        &[file, "wrong-pin", "--reason", reason],
        false,
    );
    assert_eq!(owner.call("pending", &profile, &[]), pending);

    owner.discard_reply("backfill-cancel", &profile, &cancel);
    assert_eq!(
        owner.call("backfill-cancel", &profile, &cancel),
        json!({"status":"cancelled","pin":pin,"members":sealed["selection"]["members"],"reason":reason})
    );
    let stopped = owner.call("backfill-inspect", &profile, &[file, pin]);
    assert_eq!(stopped["selection"], sealed["selection"]);
    for point in stopped["progress"].as_array().unwrap() {
        assert_eq!(point["execution"], skipped);
    }
    assert_eq!(
        owner.call("pending", &profile, &[])["occurrences"],
        json!([{"evaluation_id":evaluation,"request_key":DAY_FOUR,"day":4}]),
    );
    assert_eq!(owner.read().trigger_cursor(TRIGGER).unwrap(), head);
    assert!(!owner.scratch.0.join("entered").exists());
    for (path, away) in &offline {
        fs::rename(away, path).unwrap();
    }
    let unselected = owner.profile(
        "cancel-unselected",
        serde_json::from_slice(&fs::read(&profile).unwrap()).unwrap(),
    );
    let (other, remaining) = owner.select(&unselected, &[&format!("{evaluation}:4")]);
    let other = other.to_str().unwrap();
    let other_pin = remaining["pin"].as_str().unwrap();
    let result = owner.call("backfill-launch", &unselected, &[other, other_pin, "4"]);
    assert_eq!(result["status"], "accepted");
    assert_eq!(
        run(
            &owner.flow,
            "schedule",
            "backfill-cancel",
            &unselected,
            &[other, other_pin, "--reason", reason],
            false,
        ),
        "rflow: DAILY_BACKFILL_CANCEL_REFUSED"
    );
    assert_eq!(
        owner.call("backfill-launch", &unselected, &[other, other_pin, "4"]),
        result
    );
}

#[test]
#[ignore = "requires RF_M405_INSTALLED_FLOW with ordinary selection cancellation"]
fn wheel_installed_ordinary_daily_backfill_cancel_competes_with_launch() {
    let owner = Operator::new();
    let (profile, evaluation) = queue_five_days_for_cancellation(&owner);
    let (file, sealed) = owner.select(
        &profile,
        &[&format!("{evaluation}:1"), &format!("{evaluation}:2")],
    );
    let file = file.to_str().unwrap();
    let pin = sealed["pin"].as_str().unwrap();
    let reason = "Cancel the selected interval";
    let cancel = [file, pin, "--reason", reason];
    let mut cancellation = owner.command("backfill-cancel", &profile, &cancel);
    let cancelled = cancellation
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let launch = owner.call("backfill-launch", &profile, &[file, pin, "1"]);
    let cancelled = cancelled.wait_with_output().unwrap();
    let progress = owner.call("backfill-inspect", &profile, &[file, pin]);
    assert_eq!(progress["progress"][0]["execution"], launch);
    let first_key = format!("schedule-tick-v1:{DAY}");
    let store = owner.read();
    let run = store.lookup_trigger_run(TRIGGER, &first_key).unwrap();
    assert!(
        store
            .lookup_trigger_run(TRIGGER, DAY_TWO)
            .unwrap()
            .is_none()
    );
    let pending = owner.call("pending", &profile, &[])["occurrences"].clone();
    if cancelled.status.success() {
        assert!(cancelled.stderr.is_empty());
        assert!(run.is_none());
        let skip = json!({"status":"skipped","invocation":null,"reason":reason});
        assert_eq!(launch, skip);
        assert_eq!(progress["progress"][1]["execution"], skip);
        assert_eq!(pending.as_array().unwrap().len(), 3);
        assert!(!owner.scratch.0.join("entered").exists());
    } else {
        assert_eq!(
            String::from_utf8(cancelled.stderr).unwrap().trim(),
            "rflow: DAILY_BACKFILL_CANCEL_REFUSED"
        );
        assert_eq!(launch["status"], "accepted");
        assert_eq!(
            launch["receipt"]["completion"]["fence"]["invocation"]["run"],
            run.unwrap().id
        );
        assert_eq!(
            progress["progress"][1]["execution"]["status"],
            "not_observed_admitted"
        );
        assert_eq!(pending.as_array().unwrap().len(), 4);
        assert_eq!(pending[0]["request_key"], DAY_TWO);
        assert_eq!(
            fs::read_to_string(owner.scratch.0.join("entered")).unwrap(),
            "entry\n"
        );
    }
}

#[test]
#[ignore = "requires RF_M405_INSTALLED_FLOW with stock evaluation-only daily backfill"]
fn wheel_installed_ordinary_daily_evaluation_only_replays_and_launches() {
    let owner = Operator::new();
    let first = owner.step("evaluation-provision", OBSERVED, Some(0));
    let cut = owner.provision(&first);
    let profile: Value = serde_json::from_slice(&fs::read(first).unwrap()).unwrap();
    let pinned = owner.pinned_profile("evaluation-only", profile.clone(), &cut);
    let crossed_cut = CatalogTaskCut {
        definition: blob_digest(b"other definition"),
        ..cut
    };
    let crossed = owner.pinned_profile("evaluation-crossed", profile, &crossed_cut);
    let plan = owner.scratch.0.join("plan.json");
    let inputs = owner.scratch.0.join("inputs.json");
    let offline_plan = plan.with_extension("offline");
    let offline_inputs = inputs.with_extension("offline");
    fs::rename(&plan, &offline_plan).unwrap();
    fs::rename(&inputs, &offline_inputs).unwrap();

    run(
        &owner.flow,
        "schedule",
        "wake-once",
        &crossed,
        &["--evaluate-only"],
        false,
    );
    assert_eq!(owner.read().trigger_cursor(TRIGGER).unwrap().revision, 0);
    owner.discard_reply("wake-once", &pinned, &["--evaluate-only"]);
    let report = owner.call("resolve", &pinned, &[]);
    assert_eq!(report["acceptance"]["status"], "retained");
    assert_eq!(report["admission"]["status"], "inconclusive");
    assert_eq!(report["acceptance"]["result"]["observed_utc"], OBSERVED);
    let evaluation = report["acceptance"]["result"]["id"].as_str().unwrap();
    assert_eq!(owner.read().trigger_cursor(TRIGGER).unwrap().revision, 1);
    assert!(
        owner
            .read()
            .lookup_trigger_run(TRIGGER, DAY_TWO)
            .unwrap()
            .is_none()
    );
    let (file, sealed) = owner.select(&pinned, &[&format!("{evaluation}:2")]);
    let launch = [file.to_str().unwrap(), sealed["pin"].as_str().unwrap(), "2"];
    run(
        &owner.flow,
        "schedule",
        "backfill-launch",
        &pinned,
        &launch,
        false,
    );
    assert!(!owner.scratch.0.join("entered").exists());
    assert!(
        owner
            .read()
            .lookup_trigger_run(TRIGGER, DAY_TWO)
            .unwrap()
            .is_none()
    );

    fs::rename(offline_plan, plan).unwrap();
    fs::rename(offline_inputs, inputs).unwrap();
    let receipt = owner.call("backfill-launch", &pinned, &launch);
    assert_eq!(receipt["status"], "accepted");
    assert_eq!(receipt["returned"], false);
    assert_eq!(owner.call("backfill-launch", &pinned, &launch), receipt);
    assert_eq!(
        fs::read_to_string(owner.scratch.0.join("entered")).unwrap(),
        "entry\n"
    );
}

#[test]
#[ignore = "requires RF_M405_INSTALLED_FLOW with the stock sparse daily backfill"]
fn wheel_installed_ordinary_daily_sparse_backfill_reopens_exact_members() {
    let owner = Operator::new();
    let first = owner.step("backfill-first", OBSERVED, Some(0));
    let cut = owner.provision(&first);
    let first_wake = owner.call("wake-once", &first, &[]);
    let first_eval = first_wake["evaluation"]["id"].as_str().unwrap();
    let second = owner.step("backfill-second", OBSERVED, Some(1));
    let second_wake = owner.call("wake-once", &second, &[]);
    let second_eval = second_wake["evaluation"]["id"].as_str().unwrap();
    assert_eq!(second_wake["status"], "waiting");

    let profile = owner.pinned_profile("backfill", owner.base.clone(), &cut);
    let two = format!("{first_eval}:2");
    let four = format!("{second_eval}:4");
    let sealed = owner.call("backfill-select", &profile, &[&four, &two]);
    let pin = sealed["pin"].as_str().unwrap();
    let members = &sealed["selection"]["members"];
    assert_eq!(members[0]["request_key"], DAY_TWO);
    assert_eq!(members[1]["request_key"], DAY_FOUR);
    assert_eq!(members.as_array().unwrap().len(), 2);
    let missed = format!("{first_eval}:1");
    for selectors in [&[two.as_str(), two.as_str()][..], &[missed.as_str()]] {
        assert_eq!(
            run(
                &owner.flow,
                "schedule",
                "backfill-select",
                &profile,
                selectors,
                false
            ),
            "rflow: INVALID_DAILY_BACKFILL_SELECTION"
        );
    }
    let file = owner.scratch.0.join("selection.json");
    write_private(&file, &serde_json::to_vec(&sealed).unwrap());
    let file = file.to_str().unwrap();
    assert_eq!(
        run(
            &owner.flow,
            "schedule",
            "backfill-launch",
            &profile,
            &[file, pin, "3"],
            false
        ),
        "rflow: DAILY_BACKFILL_DAY_NOT_SELECTED"
    );
    assert_eq!(
        owner.call("backfill-launch", &profile, &[file, pin, "4"])["status"],
        "waiting"
    );
    let third = owner.step("backfill-later", FINAL_CUT, Some(2));
    assert_eq!(owner.call("wake-once", &third, &[])["status"], "waiting");
    let head = owner.read().trigger_cursor(TRIGGER).unwrap();
    assert_eq!(head.revision, 3);
    owner.discard_reply("backfill-launch", &profile, &[file, pin, "2"]);
    let inspected = owner.call("backfill-inspect", &profile, &[file, pin]);
    let first_receipt = &inspected["progress"][0]["execution"];
    assert_eq!(first_receipt["returned"], false);
    assert_eq!(
        first_receipt["receipt"]["completion"]["fence"]["invocation"],
        first_wake["selected"]["invocation"]
    );
    assert_eq!(
        owner.call("backfill-launch", &profile, &[file, pin, "2"]),
        *first_receipt
    );
    // The unsettled slot is open, but day four cannot leap the earlier
    // unselected day. Settle it independently through the owner's skip port.
    assert_eq!(
        owner.call("backfill-launch", &profile, &[file, pin, "4"])["status"],
        "waiting"
    );
    owner.call(
        "skip-task",
        &second,
        &[
            second_eval,
            DAY_THREE,
            "--reason",
            "Do not process this occurrence",
        ],
    );
    assert!(
        owner
            .read()
            .lookup_trigger_run(TRIGGER, DAY_FOUR)
            .unwrap()
            .is_none()
    );
    // No wake admitted day four. The first launcher admits it and the
    // second cannot claim the same invocation while its body is running.
    owner.launch_with_competitor(&profile, &[file, pin, "4"]);

    fs::rename(
        owner.scratch.0.join("plan.json"),
        owner.scratch.0.join("plan.offline"),
    )
    .unwrap();
    let stopped = owner.call("backfill-inspect", &profile, &[file, pin]);
    assert_eq!(stopped["selection"], sealed["selection"]);
    assert_eq!(stopped["progress"][0]["execution"], *first_receipt);
    assert_eq!(stopped["progress"][1]["execution"]["returned"], false);
    assert_eq!(
        owner.call("backfill-launch", &profile, &[file, pin, "4"]),
        stopped["progress"][1]["execution"]
    );
    let mut changed = sealed.clone();
    changed["selection"]["members"]
        .as_array_mut()
        .unwrap()
        .pop();
    let edited = owner.scratch.0.join("edited.json");
    write_private(&edited, &serde_json::to_vec(&changed).unwrap());
    assert_eq!(
        run(
            &owner.flow,
            "schedule",
            "backfill-inspect",
            &profile,
            &[edited.to_str().unwrap(), pin],
            false
        ),
        "rflow: INVALID_DAILY_BACKFILL_SELECTION"
    );
    let read = owner.read();
    assert_eq!(read.trigger_cursor(TRIGGER).unwrap(), head);
    assert!(
        read.lookup_trigger_run(TRIGGER, DAY_THREE)
            .unwrap()
            .is_none()
    );
    assert!(
        read.lookup_trigger_run(TRIGGER, DAY_FIVE)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        fs::read_to_string(owner.scratch.0.join("entered")).unwrap(),
        "entry\n".repeat(2)
    );
}

#[test]
#[ignore = "requires RF_M405_INSTALLED_FLOW with the stock ordinary schedule profile"]
fn wheel_installed_missed_tick_policy_across_fall_fold() {
    const HAVANA: &[u8] =
        include_bytes!("../../../../tests/fixtures/calendar/monthly/America_Havana.tzif");
    const FOLD_DAY: i64 = 20_030;
    const FIRST_FOLD: i64 = 1_730_608_200;
    const NEXT_DUE: i64 = 1_730_698_200;
    const NEXT_KEY: &str = "schedule-tick-v1:1730680200";

    for (policy, disposition, observed) in [
        ("skip", "skipped_late", NEXT_DUE),
        ("coalesce", "coalesced", NEXT_DUE + 1),
    ] {
        let mut owner = Operator::new();
        owner.base["tzif"] = json!(HAVANA);
        owner.base["horizon_start_utc"] = json!(1_704_067_200);
        owner.base["horizon_end_utc"] = json!(1_735_689_600);
        owner.base["first_day"] = json!(FOLD_DAY - 1);
        owner.base["last_day"] = json!(FOLD_DAY + 1);
        owner.base["second_of_day"] = json!(1800);
        owner.base["missed_tick_policy"] = json!(policy);
        let first = owner.step("first-page", observed, Some(0));
        owner.provision(&first);
        let wake = owner.call("wake-once", &first, &[]);
        assert_eq!(wake["status"], "no_candidate");
        let evaluation = wake["evaluation"]["id"].as_str().unwrap();
        assert_eq!(
            owner.inspect(&first, evaluation, &(FOLD_DAY - 1).to_string())["kind"],
            "missed_deadline"
        );
        assert_eq!(
            owner.inspect(&first, evaluation, &FOLD_DAY.to_string()),
            json!({"kind":disposition,"due_utc":FIRST_FOLD})
        );
        let read = owner.read();
        let original = read.trigger_cursor(TRIGGER).unwrap();
        assert_eq!(original.revision, 1);
        assert!(
            read.lookup_trigger_evaluation(TRIGGER, evaluation)
                .unwrap()
                .unwrap()
                .requests
                .is_empty()
        );
        drop(read);

        let changed_policy = if policy == "skip" { "coalesce" } else { "skip" };
        owner.base["missed_tick_policy"] = json!(changed_policy);
        let crossed = owner.step("crossed-policy", observed, Some(1));
        run(&owner.flow, "schedule", "wake-once", &crossed, &[], false);
        assert_eq!(owner.read().trigger_cursor(TRIGGER).unwrap(), original);

        owner.base["missed_tick_policy"] = json!(policy);
        let second = owner.step("second-page", observed, Some(1));
        owner.discard_reply("wake-once", &second, &[]);
        let recovered = owner.call("resolve", &second, &[]);
        let next_evaluation = recovered["acceptance"]["result"]["id"].as_str().unwrap();
        assert_eq!(recovered["admission"]["result"]["request_key"], NEXT_KEY);
        owner.discard_reply("launch-task", &second, &[next_evaluation, NEXT_KEY]);
        assert_eq!(
            owner.call("resolve-task", &second, &[next_evaluation, NEXT_KEY])["status"],
            "accepted"
        );
        let exhausted = owner.step("exhausted", observed, Some(2));
        assert_eq!(
            owner.call("wake-once", &exhausted, &[])["status"],
            "no_candidate"
        );
        assert_eq!(
            fs::read_to_string(owner.scratch.0.join("entered")).unwrap(),
            "entry\n"
        );
    }
}

#[test]
#[ignore = "requires RF_M405_INSTALLED_FLOW with the stock ordinary catch-up profile"]
fn wheel_installed_ordinary_daily_catchup_preserves_request_order_and_holds() {
    let owner = Operator::new();
    let first = owner.step("page-one", OBSERVED, Some(0));
    let cut = owner.provision(&first);
    let untouched = owner.step("not-due", 0, Some(0));
    assert_eq!(
        owner.call("wake-once", &untouched, &[])["status"],
        "no_candidate"
    );
    assert_eq!(owner.read().trigger_cursor(TRIGGER).unwrap().revision, 0);
    assert_eq!(
        owner.call("inspect-day", &first, &["unknown-evaluation", "1"]),
        json!({"status":"inconclusive","result":null})
    );
    let mut partial = owner.base.clone();
    partial["wake"] = json!({
        "observed_utc":OBSERVED, "page_days":2, "after_revision":1, "evaluation_limit":5
    });
    let skipped_scan = owner.profile("skipped-scan", partial);
    assert_eq!(
        run(
            &owner.flow,
            "schedule",
            "wake-once",
            &skipped_scan,
            &[],
            false
        ),
        "rflow: INVALID_DAILY_OPERATOR_CONFIG"
    );

    // No stdout from the process which commits the first evaluation/admission.
    owner.discard_reply("wake-once", &first, &[]);
    let recovered = owner.call("resolve", &first, &[]);
    let eval_one = recovered["acceptance"]["result"]["id"].as_str().unwrap();
    let admitted_two = &recovered["admission"]["result"];
    assert_eq!(admitted_two["evaluation_id"], eval_one);
    assert_eq!(admitted_two["request_key"], DAY_TWO);
    assert_eq!(
        owner.inspect(&first, eval_one, "1"),
        json!({"kind":"missed_deadline","due_utc":DAY})
    );
    assert_eq!(
        owner.inspect(&first, eval_one, "2")["invocation"],
        admitted_two["invocation"]
    );

    // A second accepted page expands membership while day two is still ready.
    let second = owner.step("page-two", OBSERVED, Some(1));
    let waiting = owner.call("wake-once", &second, &[]);
    assert_eq!(waiting["status"], "waiting");
    let eval_two = waiting["evaluation"]["id"].as_str().unwrap();
    assert_eq!(waiting["selected"]["evaluation_id"], eval_two);
    assert_eq!(waiting["selected"]["request_key"], DAY_THREE);
    for (day, key) in [("3", DAY_THREE), ("4", DAY_FOUR)] {
        let queued = owner.inspect(&second, eval_two, day);
        assert_eq!(queued["kind"], "occurrence");
        assert_eq!(queued["request_key"], key);
        assert!(queued["invocation"].is_null());
    }
    let third = owner.step("page-three", FINAL_CUT, Some(2));
    let waiting_later = owner.call("wake-once", &third, &[]);
    let eval_three = waiting_later["evaluation"]["id"].as_str().unwrap();
    assert_eq!(waiting_later["status"], "waiting");
    assert_eq!(waiting_later["selected"]["evaluation_id"], eval_two);
    assert_eq!(waiting_later["selected"]["request_key"], DAY_THREE);
    assert_eq!(
        owner.inspect(&third, eval_three, "5")["request_key"],
        DAY_FIVE
    );
    let originals = [&first, &second, &third].map(|path| {
        let handoff = path.with_extension("");
        ["wake.command", "occurrence.command"].map(|slot| fs::read(handoff.join(slot)).unwrap())
    });
    let read = owner.read();
    let head = read.trigger_cursor(TRIGGER).unwrap();
    assert_eq!(head.revision, 3);
    let initial_history = [eval_one, eval_two, eval_three].map(|id| {
        read.lookup_trigger_evaluation(TRIGGER, id)
            .unwrap()
            .unwrap()
    });
    assert_eq!(
        initial_history[0]
            .requests
            .iter()
            .map(|r| r.key.as_str())
            .collect::<Vec<_>>(),
        [DAY_TWO]
    );
    assert_eq!(
        initial_history[1]
            .requests
            .iter()
            .map(|r| r.key.as_str())
            .collect::<Vec<_>>(),
        [DAY_THREE, DAY_FOUR]
    );
    drop(read);

    owner.discard_reply("launch-task", &first, &[eval_one, DAY_TWO]);
    let receipt_two = owner.call("resolve-task", &first, &[eval_one, DAY_TWO]);
    assert_eq!(receipt_two["status"], "accepted");
    assert_eq!(receipt_two["returned"], false);
    assert_eq!(
        receipt_two["receipt"]["completion"]["fence"]["invocation"],
        admitted_two["invocation"]
    );
    assert_eq!(owner.admission(&second)["status"], "inconclusive");
    let pinned_exhausted = owner.step("exhausted-pinned", FINAL_CUT, Some(3));
    assert_eq!(
        owner.call("wake-once", &pinned_exhausted, &[])["status"],
        "no_candidate"
    );
    assert_eq!(owner.admission(&second)["status"], "inconclusive");
    assert_eq!(owner.read().trigger_cursor(TRIGGER).unwrap(), head);

    // Even a trusted direct admission cannot pass an earlier pending request
    // in either the same or an earlier evaluation. The slot is already open.
    let mut meter = |_| Ok(());
    let calendar =
        PinnedCalendar::from_tzif(&utc_tzif(), -DAY, 9 * DAY, LIMITS, &mut meter).unwrap();
    let schedule = DailyCivilSchedule::new(
        TRIGGER,
        DailyCivilSpec {
            first_day: 1,
            last_day: 5,
            second_of_day: 0,
            max_lateness_seconds: (2 * DAY) as u32,
        },
        &calendar,
        &cut,
        LIMITS,
        &mut meter,
    )
    .unwrap();
    let mut writer = SqliteTaskStore::open(&owner.db).unwrap();
    for (evaluation, key) in [(eval_two, DAY_FOUR), (eval_three, DAY_FIVE)] {
        assert_eq!(
            writer
                .admit_daily_schedule_occurrence(&schedule, evaluation, key, &mut meter)
                .unwrap(),
            flow_core::schedule::ScheduleAdmission::Waiting
        );
        assert!(writer.lookup_trigger_run(TRIGGER, key).unwrap().is_none());
    }
    drop(writer);

    for (name, evaluation, key) in [
        ("drain-three", eval_two, DAY_THREE),
        ("drain-four", eval_two, DAY_FOUR),
        ("drain-five", eval_three, DAY_FIVE),
    ] {
        let step = owner.step(name, FINAL_CUT, None);
        owner.discard_reply("wake-once", &step, &[]);
        let report = owner.call("resolve", &step, &[]);
        assert_eq!(report["acceptance"]["status"], "inconclusive"); // No new page.
        assert_eq!(report["admission"]["result"]["evaluation_id"], evaluation);
        assert_eq!(report["admission"]["result"]["request_key"], key);
        if key == DAY_THREE {
            assert_eq!(owner.admission(&second), report["admission"]);
        }
        let completed = owner.call("launch-task", &step, &[evaluation, key]);
        assert_eq!(completed["status"], "accepted");
        assert_eq!(completed["returned"], false);
        assert_eq!(
            owner.call("resolve-task", &step, &[evaluation, key]),
            completed
        );
        assert_eq!(owner.read().trigger_cursor(TRIGGER).unwrap(), head);
    }
    let exhausted = owner.step("drained", FINAL_CUT, None);
    assert_eq!(
        owner.call("wake-once", &exhausted, &[])["status"],
        "no_candidate"
    );
    assert_eq!(owner.read().trigger_cursor(TRIGGER).unwrap(), head);
    for (index, path) in [&first, &second, &third].into_iter().enumerate() {
        let handoff = path.with_extension("");
        assert_eq!(
            originals[index],
            ["wake.command", "occurrence.command"]
                .map(|slot| fs::read(handoff.join(slot)).unwrap())
        );
        assert_eq!(
            owner
                .read()
                .lookup_trigger_evaluation(TRIGGER, &initial_history[index].id)
                .unwrap()
                .unwrap(),
            initial_history[index]
        );
    }
    assert_eq!(
        owner.call("resolve-task", &first, &[eval_one, DAY_TWO]),
        receipt_two
    );
    assert_eq!(
        run(
            &owner.flow,
            "schedule",
            "launch-task",
            &first,
            &[eval_one, DAY_TWO],
            false
        ),
        "rflow: DAILY_TASK_NOT_CLAIMABLE"
    );
    assert_eq!(
        fs::read_to_string(owner.scratch.0.join("entered")).unwrap(),
        "entry\n".repeat(4)
    );
    held_does_not_block_another_trigger(&owner);
}

fn held_does_not_block_another_trigger(owner: &Operator) {
    let mut spec = owner.base.clone();
    spec["trigger"] = json!("daily-held");
    spec["first_day"] = json!(3);
    spec["last_day"] = json!(4);
    spec["wake"] =
        json!({"observed_utc":OBSERVED,"page_days":2,"after_revision":0,"evaluation_limit":2});
    let first = owner.profile("held-head", spec.clone());
    let cut = owner.provision(&first);
    let wake = owner.call("wake-once", &first, &[]);
    assert_eq!(wake["status"], "admitted");
    let evaluation = wake["selected"]["evaluation_id"].as_str().unwrap();
    let id: InvocationId = serde_json::from_value(wake["selected"]["invocation"].clone()).unwrap();
    let blocked = owner.scratch.0.join("blocked");
    let block = owner.scratch.0.join("block");
    fs::write(&block, []).unwrap();
    let mut child = owner
        .command("launch-task", &first, &[evaluation, DAY_THREE])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    eprintln!("waiting with no time limit; a hang here means: the body never signalled blocked");
    while !blocked.exists() {
        assert!(
            child.try_wait().unwrap().is_none(),
            "the launch exited before its body blocked"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let waiting = owner.profile("while-running", spec.clone());
    let result = owner.call("wake-once", &waiting, &[]);
    assert_eq!(result["status"], "waiting");
    assert_eq!(result["selected"]["request_key"], DAY_FOUR);
    let mut writer = SqliteTaskStore::open(&owner.db).unwrap();
    assert_eq!(writer.cancel(&id).unwrap(), Cancellation::HeldForRecovery);
    fs::write(owner.scratch.0.join("release"), []).unwrap();
    assert!(!child.wait_with_output().unwrap().status.success());
    fs::remove_file(block).unwrap();
    let held = owner.call("resolve-task", &first, &[evaluation, DAY_THREE]);
    assert_eq!(held["status"], "held");
    assert_eq!(held["hold"]["epoch"], 1);
    let pinned = owner.pinned_profile("selected-held", spec.clone(), &cut);
    let (file, selection) = owner.select(&pinned, &[&format!("{evaluation}:3")]);
    let file = file.to_str().unwrap();
    let pin = selection["pin"].as_str().unwrap();
    assert_eq!(
        run(
            &owner.flow,
            "schedule",
            "backfill-skip",
            &pinned,
            &[file, pin, "3", "--reason", "Held is already admitted"],
            false,
        ),
        "rflow: DAILY_OPERATOR_SKIP_REFUSED"
    );
    assert_eq!(
        owner.call("backfill-inspect", &pinned, &[file, pin])["progress"][0]["execution"],
        held
    );
    assert_eq!(
        run(
            &owner.flow,
            "schedule",
            "skip-task",
            &first,
            &[
                evaluation,
                DAY_THREE,
                "--reason",
                "Held is already admitted"
            ],
            false,
        ),
        "rflow: DAILY_OPERATOR_SKIP_REFUSED"
    );
    assert_eq!(owner.admission(&waiting)["status"], "inconclusive");

    let while_held = owner.profile("while-held", spec.clone());
    assert_eq!(
        owner.call("wake-once", &while_held, &[])["status"],
        "waiting"
    );
    spec["trigger"] = json!("daily-independent");
    spec["first_day"] = json!(4);
    let independent = owner.profile("independent", spec);
    owner.call("provision-task", &independent, &[]);
    let wake = owner.call("wake-once", &independent, &[]);
    assert_eq!(wake["status"], "admitted");
    let other_eval = wake["selected"]["evaluation_id"].as_str().unwrap();
    assert_eq!(
        owner.call("launch-task", &independent, &[other_eval, DAY_FOUR])["returned"],
        false
    );
    assert_eq!(
        owner.call("resolve-task", &first, &[evaluation, DAY_THREE]),
        held
    );
    assert_eq!(owner.admission(&while_held)["status"], "inconclusive");
    let read = owner.read();
    assert!(
        read.lookup_trigger_run("daily-held", DAY_FOUR)
            .unwrap()
            .is_none()
    );
    assert_eq!(read.trigger_cursor("daily-held").unwrap().revision, 1);
    assert_eq!(
        fs::read_to_string(owner.scratch.0.join("entered")).unwrap(),
        "entry\n".repeat(6)
    );
}

#[test]
#[ignore = "requires RF_M405_INSTALLED_FLOW with stock ordinary daily skip"]
fn wheel_installed_ordinary_daily_skip_preserves_original_and_drains() {
    let mut owner = Operator::new();
    let first = owner.step("before-skip", OBSERVED, Some(0));
    let cut = owner.provision(&first);
    let early = owner.call("wake-once", &first, &[]);
    assert_eq!(early["status"], "admitted");
    let eval_one = early["evaluation"]["id"].as_str().unwrap();
    let original_cursor = owner.read().trigger_cursor(TRIGGER).unwrap();
    let second = owner.step("queued-skip", OBSERVED, Some(1));
    let queued = owner.call("wake-once", &second, &[]);
    assert_eq!(queued["status"], "waiting");
    assert_eq!(queued["selected"]["request_key"], DAY_THREE);
    let eval_two = queued["evaluation"]["id"].as_str().unwrap();
    let original = owner
        .read()
        .lookup_trigger_evaluation(TRIGGER, eval_two)
        .unwrap()
        .unwrap();
    let head = owner.read().trigger_cursor(TRIGGER).unwrap();
    let reason = "  Owner request: skip café maintenance  ";

    let refuse = |profile, evaluation, key, reason| {
        run(
            &owner.flow,
            "schedule",
            "skip-task",
            profile,
            &[evaluation, key, "--reason", reason],
            false,
        )
    };
    let mut other = owner.base.clone();
    other["trigger"] = json!("daily-other");
    let other = owner.profile("other-trigger-skip", other);
    owner.call("provision-task", &other, &[]);
    let mut crossed = owner.base.clone();
    crossed["last_day"] = json!(6);
    let crossed = owner.profile("other-schedule-pin", crossed);
    for (profile, evaluation, key, reason) in [
        (&first, eval_one, DAY_TWO, reason), // Already admitted, even before launch.
        (&second, eval_one, DAY_THREE, reason), // Crossed evaluation.
        (&other, eval_two, DAY_THREE, reason), // Another registered trigger.
        (&crossed, eval_two, DAY_THREE, reason), // Same trigger, different schedule pin.
        (&second, eval_two, DAY_THREE, "  "), // No explicit reason.
    ] {
        assert_eq!(
            refuse(profile, evaluation, key, reason),
            "rflow: DAILY_OPERATOR_SKIP_REFUSED"
        );
    }
    assert_eq!(owner.inspect(&second, eval_two, "3")["kind"], "occurrence");

    // Use the already-used handoff: skip is a native intent mutation, not a
    // new evaluation or permission to overwrite the retained wake/admission.
    let handoff = second.with_extension("");
    let slots = ["wake.command", "occurrence.command"];
    let files = slots.map(|name| fs::read(handoff.join(name)).unwrap());
    let selector = [eval_two, DAY_THREE, "--reason", reason];
    owner.discard_reply("skip-task", &second, &selector);
    let decision = json!({"kind":"skipped","due_utc":3*DAY,"request_key":DAY_THREE,
        "reason":reason,"invocation":null});
    assert_eq!(owner.inspect(&second, eval_two, "3"), decision);
    assert_eq!(
        owner.call("skip-task", &second, &selector),
        json!({"status":"skipped","evaluation_id":eval_two,"request_key":DAY_THREE,"reason":reason})
    );
    assert_eq!(
        refuse(&second, eval_two, DAY_THREE, "new reason"),
        "rflow: DAILY_OPERATOR_SKIP_REFUSED"
    );
    assert_eq!(
        slots.map(|name| fs::read(handoff.join(name)).unwrap()),
        files
    );
    let resolved = owner.call("resolve", &second, &[]);
    assert_eq!(resolved["acceptance"]["result"]["id"], eval_two);
    assert_eq!(resolved["admission"]["status"], "inconclusive");

    let mut meter = |_| Ok(());
    let calendar =
        PinnedCalendar::from_tzif(&utc_tzif(), -DAY, 9 * DAY, LIMITS, &mut meter).unwrap();
    let schedule = DailyCivilSchedule::new(
        TRIGGER,
        DailyCivilSpec {
            first_day: 1,
            last_day: 5,
            second_of_day: 0,
            max_lateness_seconds: (2 * DAY) as u32,
        },
        &calendar,
        &cut,
        LIMITS,
        &mut meter,
    )
    .unwrap();
    let mut native = SqliteTaskStore::open(&owner.db).unwrap();
    let wake = prepare_wake(
        native.deployment(),
        &schedule,
        WakeInput {
            original_cursor: &original_cursor,
            observed_utc: OBSERVED,
            page_days: 2,
            evaluation_id: Some(eval_two),
        },
        &mut meter,
    )
    .unwrap();
    assert!(matches!(
        wake.wake(&mut native, &schedule, 0, 5, &mut meter).unwrap(),
        WakeProgress::EvaluationReplay
    ));
    let occurrence = OccurrenceCommand::from_retained(
        native.deployment(),
        *schedule.pin(),
        PendingScheduleOccurrence {
            evaluation_id: eval_two.to_owned(),
            request: original.requests[0].clone(),
        },
    );
    assert_eq!(
        occurrence
            .admit(&mut native, &schedule, &mut meter)
            .unwrap(),
        ScheduleAdmission::Skipped
    );
    assert!(
        native
            .lookup_trigger_run(TRIGGER, DAY_THREE)
            .unwrap()
            .is_none()
    );
    assert_eq!(native.trigger_cursor(TRIGGER).unwrap(), head);
    assert_eq!(
        native.lookup_trigger_evaluation(TRIGGER, eval_two).unwrap(),
        Some(original.clone())
    );
    // The skip doesn't affect the earlier admitted invocation or open the slot.
    let blocked = owner.step("skip-while-prior-open", OBSERVED, None);
    let waiting = owner.call("wake-once", &blocked, &[]);
    assert_eq!(waiting["status"], "waiting");
    assert_eq!(waiting["selected"]["request_key"], DAY_FOUR);
    assert_eq!(
        owner.call("launch-task", &first, &[eval_one, DAY_TWO])["returned"],
        false
    );

    // Restore retains the disposition and pending history under a fresh incarnation.
    native.deactivate().unwrap();
    let restored_db = owner.scratch.0.join("restored.sqlite");
    let mut restored = SqliteTaskStore::restore_inactive(&owner.db, &restored_db).unwrap();
    let replacement = restored.activate_restored().unwrap();
    owner.base["incarnation"] = json!(replacement.incarnation);
    owner.base["native_db"] = json!(restored_db);
    owner.db = restored_db;
    let fourth = owner.step("after-skip-four", FINAL_CUT, None);
    assert_eq!(owner.inspect(&fourth, eval_two, "3"), decision);
    let next = owner.call("wake-once", &fourth, &[]);
    assert_eq!(next["status"], "admitted");
    assert_eq!(next["selected"]["request_key"], DAY_FOUR);
    assert_eq!(next["selected"]["evaluation_id"], eval_two);
    let eval_three = next["evaluation"]["id"].as_str().unwrap();
    assert_eq!(
        owner.call("launch-task", &fourth, &[eval_two, DAY_FOUR])["returned"],
        false
    );
    let fifth = owner.step("after-skip-five", FINAL_CUT, None);
    let next = owner.call("wake-once", &fifth, &[]);
    assert_eq!(next["status"], "admitted");
    assert_eq!(next["selected"]["request_key"], DAY_FIVE);
    assert_eq!(next["selected"]["evaluation_id"], eval_three);
    assert_eq!(
        owner.call("launch-task", &fifth, &[eval_three, DAY_FIVE])["returned"],
        false
    );
    assert_eq!(owner.inspect(&fifth, eval_two, "3"), decision);
    assert!(
        owner
            .read()
            .lookup_trigger_run(TRIGGER, DAY_THREE)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        owner
            .read()
            .lookup_trigger_evaluation(TRIGGER, eval_two)
            .unwrap(),
        Some(original)
    );
    assert_eq!(
        fs::read_to_string(owner.scratch.0.join("entered")).unwrap(),
        "entry\n".repeat(3)
    );
}

#[test]
#[ignore = "requires RF_M405_INSTALLED_FLOW with stock ordinary daily skip"]
fn wheel_installed_ordinary_daily_skip_competes_with_admission() {
    let owner = Operator::new();
    let first = owner.step("race-first", OBSERVED, Some(0));
    owner.provision(&first);
    let wake = owner.call("wake-once", &first, &[]);
    let eval_one = wake["evaluation"]["id"].as_str().unwrap();
    let queued = owner.step("race-queued", OBSERVED, Some(1));
    let waiting = owner.call("wake-once", &queued, &[]);
    assert_eq!(waiting["status"], "waiting");
    let evaluation = waiting["selected"]["evaluation_id"].as_str().unwrap();
    owner.call("launch-task", &first, &[eval_one, DAY_TWO]);

    let reason = "Operator skip competes for the pending intent";
    let skip = owner
        .command(
            "skip-task",
            &queued,
            &[evaluation, DAY_THREE, "--reason", reason],
        )
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let admission = owner.step("race-drain", OBSERVED, None);
    let wake = owner.call("wake-once", &admission, &[]);
    let skip = skip.wait_with_output().unwrap();
    let decision = owner.inspect(&queued, evaluation, "3");
    let run = owner.read().lookup_trigger_run(TRIGGER, DAY_THREE).unwrap();
    if skip.status.success() {
        assert!(skip.stderr.is_empty());
        assert_eq!(decision["kind"], "skipped");
        assert_eq!(decision["reason"], reason);
        assert!(run.is_none());
        match wake["status"].as_str().unwrap() {
            "admitted" => assert_eq!(wake["selected"]["request_key"], DAY_FOUR),
            "skipped" => assert_eq!(wake["selected"]["request_key"], DAY_THREE),
            _ => panic!("unexpected wake after skip: {wake}"),
        }
    } else {
        assert_eq!(
            String::from_utf8(skip.stderr).unwrap().trim(),
            "rflow: DAILY_OPERATOR_SKIP_REFUSED"
        );
        assert_eq!(wake["status"], "admitted");
        assert_eq!(wake["selected"]["request_key"], DAY_THREE);
        assert_eq!(decision["invocation"]["run"], run.unwrap().id);
    }
}

#[test]
#[ignore = "requires RF_M405_INSTALLED_FLOW with stock ordinary daily queue inspection"]
fn wheel_installed_ordinary_daily_pending_recovers_selectors_after_reply_loss() {
    let owner = Operator::new();
    let first = owner.step("pending-first", OBSERVED, Some(0));
    let cut = owner.provision(&first);
    owner.discard_reply("wake-once", &first, &[]);
    let second = owner.step("pending-second", OBSERVED, Some(1));
    owner.discard_reply("wake-once", &second, &[]);

    let mut pins = owner.base.clone();
    pins["definition"] = json!(cut.definition);
    pins["inputs"] = json!(cut.inputs);
    pins["output_contract"] = json!(cut.output_contract);
    pins["ordinary_root"] = json!({
        "plan":owner.scratch.0.join("unavailable-plan"),
        "retained_inputs":owner.scratch.0.join("unavailable-inputs"),
    });
    let pinned = owner.profile("stopped-pins", pins.clone());
    fs::remove_dir(pinned.with_extension("")).unwrap();
    let mut no_source = pins.clone();
    no_source.as_object_mut().unwrap().remove("ordinary_root");
    let no_source = owner.profile("pins-only-pending", no_source);
    let mut crossed = pins.clone();
    crossed["first_day"] = json!(2);
    let crossed = owner.profile("crossed-pending", crossed);
    let mut other = owner.base.clone();
    other["trigger"] = json!("daily-other-queue");
    let other = owner.profile("other-queue", other);
    owner.provision(&other);

    let snapshot = || {
        // Read-only opens may create an empty WAL for coordination.
        let [database, wal, journal] = scheduled_capture::durable_bytes(&owner.scratch.0);
        [database, wal.filter(|bytes| !bytes.is_empty()), journal]
    };
    let before = snapshot();
    let page = owner.call("pending", &pinned, &["--limit", "1"]);
    assert_eq!(page["occurrences"], json!([]));
    let next = page["next"].as_str().unwrap();
    assert_eq!(owner.call("pending", &second, &["--limit", "1"]), page);
    assert_eq!(owner.call("pending", &no_source, &["--limit", "1"]), page);
    let page = owner.call("pending", &pinned, &["--after", next, "--limit", "1"]);
    let rows = page["occurrences"].as_array().unwrap();
    let [skipped, successor] = rows.as_slice() else {
        panic!("expected the two retained waiting requests: {rows:?}");
    };
    let evaluation = skipped["evaluation_id"].as_str().unwrap();
    assert_eq!(successor["evaluation_id"], evaluation);
    assert_eq!(
        (skipped["request_key"].as_str(), skipped["day"].as_i64()),
        (Some(DAY_THREE), Some(3))
    );
    assert_eq!(
        (successor["request_key"].as_str(), successor["day"].as_i64()),
        (Some(DAY_FOUR), Some(4))
    );
    let end = page["next"].as_str().unwrap();
    assert_eq!(
        owner.call("pending", &pinned, &["--after", end]),
        json!({"occurrences":[],"next":null})
    );
    for (profile, args, error) in [
        (&crossed, &[][..], "DAILY_OPERATOR_INSPECTION_FAILED"),
        (
            &other,
            &["--after", next][..],
            "INVALID_DAILY_PENDING_CURSOR",
        ),
        (
            &pinned,
            &["--limit", "17"][..],
            "DAILY_OPERATOR_INSPECTION_FAILED",
        ),
    ] {
        assert_eq!(
            run(&owner.flow, "schedule", "pending", profile, args, false),
            format!("rflow: {error}")
        );
    }
    assert_eq!(snapshot(), before);
    assert!(!owner.scratch.0.join("entered").exists());
    assert!(!pinned.with_extension("").exists());
    assert_eq!(
        owner.call("resolve", &second, &[])["acceptance"]["result"]["id"],
        evaluation
    );

    let reason = "Skip the occurrence recovered from the pending page";
    let request_key = skipped["request_key"].as_str().unwrap();
    owner.discard_reply(
        "skip-task",
        &second,
        &[evaluation, request_key, "--reason", reason],
    );
    assert_eq!(
        owner.call("pending", &pinned, &["--after", next]),
        json!({"occurrences":[successor],"next":null})
    );
    let resolved = owner.call("resolve", &first, &[]);
    let first_eval = resolved["admission"]["result"]["evaluation_id"]
        .as_str()
        .unwrap();
    owner.call("launch-task", &first, &[first_eval, DAY_TWO]);
    let later = owner.step("pending-resume", FINAL_CUT, None);
    let wake = owner.call("wake-once", &later, &[]);
    assert_eq!(wake["status"], "admitted");
    assert_eq!(wake["selected"]["request_key"], DAY_FOUR);
    assert_eq!(wake["selected"]["evaluation_id"], evaluation);
    let following = owner.call("pending", &pinned, &["--after", end]);
    let last_eval = following["occurrences"][0]["evaluation_id"]
        .as_str()
        .unwrap();
    assert_eq!(last_eval, wake["evaluation"]["id"]);
    assert_eq!(
        following,
        json!({"occurrences":[{"evaluation_id":last_eval,"request_key":DAY_FIVE,"day":5}],"next":null})
    );
    assert_eq!(owner.call("pending", &pinned, &[]), following);
    assert_eq!(
        owner.inspect(&second, evaluation, "3"),
        json!({"kind":"skipped","due_utc":3*DAY,"request_key":DAY_THREE,"reason":reason,"invocation":null})
    );
    owner.call("launch-task", &later, &[evaluation, DAY_FOUR]);
    let final_step = owner.step("pending-final", FINAL_CUT, None);
    let last = owner.call("wake-once", &final_step, &[]);
    assert_eq!(last["selected"]["request_key"], DAY_FIVE);
    assert_eq!(last["selected"]["evaluation_id"], last_eval);
    owner.call("launch-task", &final_step, &[last_eval, DAY_FIVE]);
    assert_eq!(
        owner.call("pending", &pinned, &[]),
        json!({"occurrences":[],"next":null})
    );
    assert_eq!(owner.inspect(&second, evaluation, "3")["reason"], reason);
    assert_eq!(
        fs::read_to_string(owner.scratch.0.join("entered")).unwrap(),
        "entry\n".repeat(3)
    );
}
