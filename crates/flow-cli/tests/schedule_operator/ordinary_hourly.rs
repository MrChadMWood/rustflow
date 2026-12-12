use super::*;

const HOUR: i64 = 3600;
const TRIGGER: &str = "hourly-utc";
const HAVANA: &[u8] =
    include_bytes!("../../../../tests/fixtures/calendar/monthly/America_Havana.tzif");
const SPRING: i64 = 19_792 * 24; // 2024-03-10 00:00 local, absent.
const AUTUMN: i64 = 20_030 * 24; // 2024-11-03 00:00 local, repeated.

fn profile(owner: &Operator) -> Value {
    let mut profile = owner.base.clone();
    for field in ["first_day", "last_day", "second_of_day"] {
        profile.as_object_mut().unwrap().remove(field);
    }
    profile["trigger"] = json!(TRIGGER);
    profile["cadence"] = json!({"kind":"hourly"});
    profile["first_hour"] = json!(23);
    profile["last_hour"] = json!(27);
    profile["second_of_hour"] = json!(90);
    profile["max_lateness_seconds"] = json!(HOUR);
    profile
}

fn with_wake(mut profile: Value, observed_hour: i64, revision: Option<i64>) -> Value {
    profile["wake"] = json!({
        "observed_utc":observed_hour * HOUR + 90, "page_hours":2, "after_revision":0,
        "evaluation_limit":5, "expected_cursor_revision":revision,
    });
    profile
}

fn civil_profile(owner: &Operator, midnight: i64, last: i64) -> Value {
    let mut profile = profile(owner);
    profile["trigger"] = json!("hourly-havana");
    profile["cadence"] = json!({"kind":"hourly_civil","fold":"first"});
    profile["tzif"] = json!(HAVANA);
    profile["horizon_start_utc"] = json!(1_704_067_200);
    profile["horizon_end_utc"] = json!(1_735_689_600);
    profile["first_hour"] = json!(midnight - 1);
    profile["last_hour"] = json!(last);
    profile
}

fn key(hour: i64) -> String {
    format!("schedule-tick-v1:{}", hour * HOUR + 90)
}

#[test]
#[ignore = "requires RF_M405_INSTALLED_FLOW with stock hourly ordinary schedules"]
fn wheel_installed_ordinary_hourly_drains_original_pinned_occurrences() {
    let owner = Operator::new();
    let profile = profile(&owner);
    let cut = owner.provision(&owner.profile("hourly-provision", profile.clone()));
    let first = owner.pinned_profile(
        "hourly-first",
        with_wake(profile.clone(), 25, Some(0)),
        &cut,
    );
    let second = owner.pinned_profile(
        "hourly-second",
        with_wake(profile.clone(), 26, Some(1)),
        &cut,
    );
    let offline = ["plan.json", "inputs.json"].map(|name| {
        let path = owner.scratch.0.join(name);
        let away = path.with_extension("offline");
        fs::rename(&path, &away).unwrap();
        (path, away)
    });

    owner.discard_reply("wake-once", &first, &["--evaluate-only"]);
    let resolved = owner.call("resolve", &first, &[]);
    assert_eq!(resolved["acceptance"]["status"], "retained");
    assert_eq!(resolved["admission"]["status"], "inconclusive");
    let first_id = resolved["acceptance"]["result"]["id"].as_str().unwrap();
    let evaluated = owner.call("wake-once", &second, &["--evaluate-only"]);
    assert_eq!(evaluated["status"], "evaluated");
    assert!(evaluated["selected"].is_null());
    let second_id = evaluated["evaluation"]["id"].as_str().unwrap();

    // A fresh CLI process with no wake handoff or plan can discover both pages.
    let pending = owner.pinned_profile("hourly-pending", profile.clone(), &cut);
    let page = owner.call("pending", &pending, &["--limit", "1"]);
    assert_eq!(
        page["occurrences"],
        json!([
            {"evaluation_id":first_id,"request_key":key(24),"hour":24}
        ])
    );
    let next = owner.call(
        "pending",
        &pending,
        &["--limit", "1", "--after", page["next"].as_str().unwrap()],
    );
    assert_eq!(
        next["occurrences"],
        json!([
            {"evaluation_id":second_id,"request_key":key(25),"hour":25},
            {"evaluation_id":second_id,"request_key":key(26),"hour":26}
        ])
    );
    assert_eq!(
        owner.call(
            "pending",
            &pending,
            &["--limit", "1", "--after", next["next"].as_str().unwrap()],
        ),
        json!({"occurrences":[],"next":null}),
    );
    let store = owner.read();
    for hour in 23..=27 {
        assert!(
            store
                .lookup_trigger_run(TRIGGER, &key(hour))
                .unwrap()
                .is_none()
        );
    }
    assert_eq!(store.trigger_cursor(TRIGGER).unwrap().revision, 2);
    drop(store);
    assert!(!owner.scratch.0.join("entered").exists());
    let decision = owner.call("inspect-hour", &first, &[first_id, "23"]);
    assert_eq!(
        decision["result"],
        json!({
            "evaluation_id":first_id, "hour":23,
            "decision":{"kind":"missed_deadline","due_utc":23 * HOUR + 90}
        })
    );
    run(
        &owner.flow,
        "schedule",
        "backfill-select",
        &pending,
        &[&format!("{first_id}:23")],
        false,
    );
    run(
        &owner.flow,
        "schedule",
        "backfill-select",
        &pending,
        &[&format!("{second_id}:27")],
        false,
    );

    let (selection, sealed) = owner.select(
        &pending,
        &[
            &format!("{second_id}:26"),
            &format!("{second_id}:25"),
            &format!("{first_id}:24"),
        ],
    );
    let path = selection.to_str().unwrap();
    let pin = sealed["pin"].as_str().unwrap();
    assert_eq!(
        sealed["selection"]["format"],
        "rustflow/ordinary-hourly-backfill/v1"
    );
    assert_eq!(
        sealed["selection"]["catalog_cut_digest"],
        cut.digest().unwrap()
    );
    assert_eq!(
        sealed["selection"]["members"],
        json!([
            {"evaluation_id":first_id,"request_key":key(24),"hour":24,"due_utc":24*HOUR+90},
            {"evaluation_id":second_id,"request_key":key(25),"hour":25,"due_utc":25*HOUR+90},
            {"evaluation_id":second_id,"request_key":key(26),"hour":26,"due_utc":26*HOUR+90}
        ])
    );
    let mut changed = profile.clone();
    changed["second_of_hour"] = json!(91);
    let changed = owner.pinned_profile("hourly-crossed", changed, &cut);
    run(
        &owner.flow,
        "schedule",
        "backfill-inspect",
        &changed,
        &[path, pin],
        false,
    );

    for (path, away) in &offline {
        fs::rename(away, path).unwrap();
    }
    let later = [path, pin, "26"];
    let waiting = json!({"status":"waiting","invocation":null});
    assert_eq!(owner.call("backfill-launch", &pending, &later), waiting);
    let oldest = key(24);
    let skip = [
        first_id,
        &oldest,
        "--reason",
        "Owner skipped the oldest retained hour",
    ];
    owner.discard_reply("skip-task", &pending, &skip);
    assert_eq!(owner.call("skip-task", &pending, &skip)["reason"], skip[3]);
    assert_eq!(owner.call("backfill-launch", &pending, &later), waiting);
    assert!(
        owner
            .read()
            .lookup_trigger_run(TRIGGER, &key(26))
            .unwrap()
            .is_none()
    );

    let launch = [path, pin, "25"];
    owner.discard_reply("backfill-launch", &pending, &launch);
    for (path, away) in &offline {
        fs::rename(path, away).unwrap();
    }
    let replay = owner.call("backfill-launch", &pending, &launch);
    assert_eq!(replay["status"], "accepted");
    assert_eq!(replay["returned"], false);
    let run_id = replay["receipt"]["completion"]["fence"]["invocation"]["run"]
        .as_str()
        .unwrap();
    let expected = owner
        .read()
        .lookup_trigger_run(TRIGGER, &key(25))
        .unwrap()
        .unwrap();
    assert_eq!(run_id, expected.id);
    assert_eq!(expected.request.key, key(25));
    let progress = owner.call("backfill-inspect", &pending, &[path, pin]);
    assert_eq!(progress["selection"], sealed["selection"]);
    assert_eq!(progress["progress"][0]["execution"]["status"], "skipped");
    assert_eq!(progress["progress"][1]["execution"], replay);
    assert_eq!(
        progress["progress"][2]["execution"]["status"],
        "not_observed_admitted"
    );
    assert_eq!(
        owner.call("pending", &pending, &[])["occurrences"],
        json!([
            {"evaluation_id":second_id,"request_key":key(26),"hour":26}
        ])
    );
    let skip = [
        path,
        pin,
        "26",
        "--reason",
        "Owner skipped the selected retained hour",
    ];
    owner.discard_reply("backfill-skip", &pending, &skip);
    let skipped = owner.call("backfill-skip", &pending, &skip);
    assert_eq!(skipped["hour"], 26);
    assert_eq!(skipped["request_key"], key(26));
    assert_eq!(
        owner.call("backfill-launch", &pending, &later)["status"],
        "skipped"
    );
    assert_eq!(
        owner.call("pending", &pending, &[])["occurrences"],
        json!([])
    );
    assert!(
        owner
            .read()
            .lookup_trigger_run(TRIGGER, &oldest)
            .unwrap()
            .is_none()
    );
    assert!(
        owner
            .read()
            .lookup_trigger_run(TRIGGER, &key(26))
            .unwrap()
            .is_none()
    );
    assert_eq!(
        fs::read_to_string(owner.scratch.0.join("entered")).unwrap(),
        "entry\n"
    );

    // The regular handoff and explicit launch use the final accepted hour.
    for (path, away) in &offline {
        fs::rename(away, path).unwrap();
    }
    let final_wake = owner.pinned_profile("hourly-final", with_wake(profile, 27, Some(2)), &cut);
    owner.discard_reply("wake-once", &final_wake, &[]);
    let admission = owner.admission(&final_wake);
    assert_eq!(admission["status"], "retained");
    assert_eq!(admission["result"]["request_key"], key(27));
    let eval = admission["result"]["evaluation_id"].as_str().unwrap();
    let launch = [eval, &key(27)];
    owner.discard_reply("launch-task", &final_wake, &launch);
    let result = owner.call("resolve-task", &final_wake, &launch);
    assert_eq!(result["status"], "accepted");
    assert_eq!(result["returned"], false);
    assert_eq!(owner.call("resolve-task", &final_wake, &launch), result);
    assert_eq!(
        result["receipt"]["completion"]["fence"]["invocation"],
        admission["result"]["invocation"]
    );
    assert_eq!(
        fs::read_to_string(owner.scratch.0.join("entered")).unwrap(),
        "entry\nentry\n"
    );
}

#[test]
#[ignore = "requires RF_M405_INSTALLED_FLOW with the fixed UTC hourly boundary"]
fn wheel_installed_ordinary_hourly_refuses_dst_calendar_before_acceptance() {
    let owner = Operator::new();
    let profile = profile(&owner);
    let cut = owner.provision(&owner.profile("hourly-provision-utc", profile.clone()));
    let mut dst = profile;
    dst["tzif"] = json!(HAVANA);
    dst["horizon_start_utc"] = json!(1_704_067_200);
    dst["horizon_end_utc"] = json!(1_735_689_600);
    dst["first_hour"] = json!(19_792 * 24);
    dst["last_hour"] = json!(19_792 * 24 + 4);
    for (name, verb, args) in [
        ("hourly-dst-provision", "provision-task", &[][..]),
        ("hourly-dst-evaluate", "wake-once", &["--evaluate-only"][..]),
    ] {
        let path =
            owner.pinned_profile(name, with_wake(dst.clone(), 19_792 * 24 + 4, Some(0)), &cut);
        assert_eq!(
            run(&owner.flow, "schedule", verb, &path, args, false),
            "flow-local: HOURLY_SCHEDULE_REQUIRES_UTC",
        );
        assert_eq!(fs::read_dir(owner.scratch.0.join(name)).unwrap().count(), 0);
    }
    assert_eq!(owner.read().trigger_cursor(TRIGGER).unwrap().revision, 0);
    assert!(!owner.scratch.0.join("entered").exists());
}

#[test]
#[ignore = "requires RF_M405_INSTALLED_FLOW with stock civil hourly ordinary schedules"]
fn wheel_installed_ordinary_hourly_civil_gap_tie_restarts_and_drains_original_queue() {
    let owner = Operator::new();
    let profile = civil_profile(&owner, SPRING, SPRING + 2);
    let cut = owner.provision(&owner.profile("spring-provision", profile.clone()));
    let stopped = owner.pinned_profile("spring-stopped", profile.clone(), &cut);
    let mut first = with_wake(profile.clone(), SPRING + 5, Some(0));
    first["wake"]["page_hours"] = json!(3);
    let first = owner.pinned_profile("spring-first", first, &cut);
    let second = owner.pinned_profile(
        "spring-second",
        with_wake(profile.clone(), SPRING + 6, Some(1)),
        &cut,
    );
    let offline = ["plan.json", "inputs.json"].map(|name| {
        let path = owner.scratch.0.join(name);
        let away = path.with_extension("offline");
        fs::rename(&path, &away).unwrap();
        (path, away)
    });
    owner.discard_reply("wake-once", &first, &["--evaluate-only"]);
    let accepted = owner.call("resolve", &first, &[]);
    assert_eq!(accepted["acceptance"]["status"], "retained");
    let first_id = accepted["acceptance"]["result"]["id"].as_str().unwrap();

    // A fresh process resumes the page containing equal UTC timestamps.
    let evaluated = owner.call("wake-once", &second, &["--evaluate-only"]);
    let second_id = evaluated["evaluation"]["id"].as_str().unwrap();
    let inspect = |hour: i64| {
        owner.call("inspect-hour", &stopped, &[first_id, &hour.to_string()])["result"]["decision"]
            .clone()
    };
    let settled = (SPRING + 5) * HOUR + 90;
    assert_eq!(
        inspect(SPRING),
        json!({"kind":"civil_gap","settled_utc":settled})
    );
    assert_eq!(
        inspect(SPRING + 1),
        json!({"kind":"occurrence","due_utc":settled,"request_key":key(SPRING+1),"invocation":null})
    );
    assert_eq!(
        owner.call("pending", &stopped, &[])["occurrences"],
        json!([
            {"evaluation_id":first_id,"request_key":key(SPRING-1),"hour":SPRING-1},
            {"evaluation_id":first_id,"request_key":key(SPRING+1),"hour":SPRING+1},
            {"evaluation_id":second_id,"request_key":key(SPRING+2),"hour":SPRING+2},
        ])
    );
    run(
        &owner.flow,
        "schedule",
        "backfill-select",
        &stopped,
        &[&format!("{first_id}:{SPRING}")],
        false,
    );
    let (selection, sealed) = owner.select(&stopped, &[&format!("{first_id}:{}", SPRING + 1)]);
    let path = selection.to_str().unwrap();
    let pin = sealed["pin"].as_str().unwrap();
    assert_eq!(
        sealed["selection"]["members"],
        json!([{"evaluation_id":first_id,"request_key":key(SPRING+1),"hour":SPRING+1,"due_utc":settled}])
    );
    let mut changed = profile;
    changed["horizon_start_utc"] = json!(1_704_070_800);
    let changed = owner.pinned_profile("spring-changed-horizon", changed, &cut);
    run(
        &owner.flow,
        "schedule",
        "backfill-inspect",
        &changed,
        &[path, pin],
        false,
    );

    for (path, away) in &offline {
        fs::rename(away, path).unwrap();
    }
    let later_hour = (SPRING + 1).to_string();
    let launch = [path, pin, &later_hour];
    assert_eq!(
        owner.call("backfill-launch", &stopped, &launch),
        json!({"status":"waiting","invocation":null})
    );
    let oldest = key(SPRING - 1);
    let skip = [
        first_id,
        &oldest,
        "--reason",
        "Owner skipped prior civil hour",
    ];
    owner.discard_reply("skip-task", &stopped, &skip);
    assert_eq!(owner.call("skip-task", &stopped, &skip)["reason"], skip[3]);
    owner.discard_reply("backfill-launch", &stopped, &launch);
    for (path, away) in &offline {
        fs::rename(path, away).unwrap();
    }
    let replay = owner.call("backfill-launch", &stopped, &launch);
    assert_eq!(replay["status"], "accepted");
    assert_eq!(replay["returned"], false);
    let progress = owner.call("backfill-inspect", &stopped, &[path, pin]);
    assert_eq!(progress["selection"], sealed["selection"]);
    assert_eq!(progress["progress"][0]["execution"], replay);
    let store = owner.read();
    for hour in [SPRING - 1, SPRING] {
        assert!(
            store
                .lookup_trigger_run("hourly-havana", &key(hour))
                .unwrap()
                .is_none()
        );
    }
    let admitted = store
        .lookup_trigger_run("hourly-havana", &key(SPRING + 1))
        .unwrap()
        .unwrap();
    assert_eq!(
        replay["receipt"]["completion"]["fence"]["invocation"]["run"],
        admitted.id
    );
    assert_eq!(
        fs::read_to_string(owner.scratch.0.join("entered")).unwrap(),
        "entry\n"
    );
}

#[test]
#[ignore = "requires RF_M405_INSTALLED_FLOW with ordinary selection cancellation"]
fn wheel_installed_ordinary_hourly_civil_backfill_cancel_preserves_unselected_hour() {
    let owner = Operator::new();
    let mut base = civil_profile(&owner, SPRING, SPRING + 2);
    base["max_lateness_seconds"] = json!(2 * HOUR);
    let cut = owner.provision(&owner.profile("civil-cancel-provision", base.clone()));
    let profile = owner.pinned_profile("civil-cancel", base.clone(), &cut);
    let mut wake = with_wake(base, SPRING + 6, Some(0));
    wake["wake"]["page_hours"] = json!(4);
    let wake = owner.pinned_profile("civil-cancel-evaluate", wake, &cut);
    let evaluation = owner.call("wake-once", &wake, &["--evaluate-only"]);
    let id = evaluation["evaluation"]["id"].as_str().unwrap();
    let (file, sealed) = owner.select(
        &profile,
        &[
            &format!("{id}:{}", SPRING + 1),
            &format!("{id}:{}", SPRING - 1),
        ],
    );
    let file = file.to_str().unwrap();
    let pin = sealed["pin"].as_str().unwrap();
    let reason = "Skip these civil-hour labels";
    let cancel = [file, pin, "--reason", reason];
    owner.discard_reply("backfill-cancel", &profile, &cancel);
    let result = owner.call("backfill-cancel", &profile, &cancel);
    assert_eq!(result["status"], "cancelled");
    assert_eq!(result["members"], sealed["selection"]["members"]);
    assert_eq!(result["members"][0]["hour"], SPRING - 1);
    assert_eq!(result["members"][1]["hour"], SPRING + 1);
    assert_eq!(
        owner.call("pending", &profile, &[])["occurrences"],
        json!([{"evaluation_id":id,"request_key":key(SPRING+2),"hour":SPRING+2}])
    );
    assert_eq!(
        owner.call("inspect-hour", &profile, &[id, &SPRING.to_string()])["result"]["decision"]["kind"],
        "civil_gap"
    );
    assert!(!owner.scratch.0.join("entered").exists());
}

#[test]
#[ignore = "requires RF_M405_INSTALLED_FLOW with stock civil hourly ordinary schedules"]
fn wheel_installed_ordinary_hourly_civil_fold_retains_only_the_first_instant() {
    let owner = Operator::new();
    let mut profile = civil_profile(&owner, AUTUMN, AUTUMN + 1);
    profile["first_hour"] = json!(AUTUMN);
    let cut = owner.provision(&owner.profile("autumn-provision", profile.clone()));
    let read = owner.pinned_profile("autumn-read", profile.clone(), &cut);
    let first = owner.pinned_profile(
        "autumn-first",
        with_wake(profile.clone(), AUTUMN + 4, Some(0)),
        &cut,
    );
    let folded = owner.call("wake-once", &first, &["--evaluate-only"]);
    let fold_id = folded["evaluation"]["id"].as_str().unwrap();
    let due_utc = (AUTUMN + 4) * HOUR + 90;
    let hour = AUTUMN.to_string();
    assert_eq!(
        owner.call("inspect-hour", &read, &[fold_id, &hour])["result"]["decision"],
        json!({"kind":"occurrence","due_utc":due_utc,"request_key":key(AUTUMN),"invocation":null})
    );
    let repeated = owner.pinned_profile(
        "autumn-repeated",
        with_wake(profile.clone(), AUTUMN + 5, Some(1)),
        &cut,
    );
    assert_eq!(
        owner.call("wake-once", &repeated, &["--evaluate-only"])["status"],
        "no_candidate"
    );
    assert_eq!(
        owner
            .read()
            .trigger_cursor("hourly-havana")
            .unwrap()
            .revision,
        1
    );
    let mut missing_policy = profile.clone();
    missing_policy["cadence"] = json!({"kind":"hourly_civil"});
    let invalid = owner.pinned_profile("autumn-no-policy", missing_policy, &cut);
    run(&owner.flow, "schedule", "pending", &invalid, &[], false);

    let next = owner.pinned_profile("autumn-next", with_wake(profile, AUTUMN + 6, Some(1)), &cut);
    owner.discard_reply("wake-once", &next, &[]);
    let admission = owner.admission(&next);
    assert_eq!(admission["status"], "retained");
    assert_eq!(admission["result"]["evaluation_id"], fold_id);
    let occurrence = key(AUTUMN);
    assert_eq!(admission["result"]["request_key"], occurrence);
    owner.discard_reply("launch-task", &next, &[fold_id, &occurrence]);
    let receipt = owner.call("resolve-task", &next, &[fold_id, &occurrence]);
    assert_eq!(receipt["status"], "accepted");
    assert_eq!(
        receipt["receipt"]["completion"]["fence"]["invocation"],
        admission["result"]["invocation"]
    );
    assert_eq!(
        fs::read_to_string(owner.scratch.0.join("entered")).unwrap(),
        "entry\n"
    );
}
