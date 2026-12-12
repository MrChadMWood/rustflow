use super::*;

const HOUR: i64 = 3600;
const TRIGGER: &str = "hourly-utc";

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
    const HAVANA: &[u8] =
        include_bytes!("../../../../tests/fixtures/calendar/monthly/America_Havana.tzif");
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
