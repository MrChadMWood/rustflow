use super::*;

#[test]
#[ignore = "requires one exact wheel-installed flow-local and its Python"]
fn atomic_sensor_stock_installed_dispatch() {
    let f = Installed::new();
    let root = f.scratch.path();
    let target = json_file(
        root,
        "target.json",
        json!({
            "version": 1,
            "source": r#"from flow_sdk.local import task

@task
def load():
    from pathlib import Path
    from time import sleep
    with Path("loaded").open("a") as marker:
        marker.write("one\n")
    for _ in range(500):
        if Path("dispatch-release").exists():
            return False
        sleep(0.01)
    raise RuntimeError("competing dispatcher did not complete")
"#,
            "tasks": [{"name":"load","inputs":{}}],
        }),
    );
    let other = f.target("other.json", 99);
    let source = json_file(
        root,
        "input",
        json!({"prior":[],"next":[7],"keys":["once"]}),
    );
    accepted(
        &f.start(&f.profile("once", &target, &source))
            .wait_with_output()
            .unwrap(),
    );
    assert!(!root.join("loaded").exists());

    let profile = |name: &str, key: &str, target: &Path| {
        json_file(
            root,
            name,
            json!({
                "version":1, "database":f.db,
                "namespace":f.profile["namespace"], "incarnation":f.profile["incarnation"],
                "trigger":TRIGGER, "request":key, "target_plan":target, "target_task":"load",
                "target_inputs":f.profile["target_inputs"],
            }),
        )
    };
    let command = |profile: &Path| {
        let mut command = Command::new(&f.flow);
        command
            .args(["sensor", "dispatch"])
            .arg(profile)
            .arg("--python")
            .arg(&f.python);
        command
    };
    let launch = |profile: &Path| command(profile).output().unwrap();
    let original = profile("dispatch", "once", &target);
    let crossed = profile("crossed", "once", &other);
    let missing = profile("missing", "missing", &target);
    let before = progress(&f.view());
    for (path, error) in [
        (&crossed, "SENSOR_DISPATCH_BINDING_MISMATCH"),
        (&missing, "SENSOR_REQUEST_NOT_FOUND"),
    ] {
        let refused = launch(path);
        assert!(!refused.status.success());
        assert!(
            String::from_utf8_lossy(&refused.stderr).contains(error),
            "{refused:?}"
        );
        assert_eq!(progress(&f.view()), before);
    }
    // Reopen a request whose logical run was committed before dispatch failed.
    lose_restart_reply(&f.db, "create-stock", None);
    let run = f
        .view()
        .lookup_trigger_run(TRIGGER, "once")
        .unwrap()
        .unwrap();
    let mut first = command(&original)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !root.join("loaded").exists() {
        assert!(
            Instant::now() < deadline && first.try_wait().unwrap().is_none(),
            "original dispatcher did not claim and enter"
        );
        thread::sleep(Duration::from_millis(5));
    }
    let competitor = launch(&original);
    file(root, "dispatch-release", b"");
    let first = first.wait_with_output().unwrap();
    assert!(competitor.status.success(), "{competitor:?}");
    let competitor: Value = serde_json::from_slice(&competitor.stdout).unwrap();
    assert_eq!(competitor["status"], "waiting");
    assert!(first.status.success(), "{first:?}");
    let first: Value = serde_json::from_slice(&first.stdout).unwrap();
    assert_eq!(first["status"], "accepted");
    assert_eq!(first["value"], false);
    assert_eq!(
        first["receipt"]["completion"]["fence"]["invocation"]["run"],
        run.id
    );
    assert!(f.view().pending_trigger_requests(3).unwrap().is_empty());
    let after = progress(&f.view());
    let repeat = launch(&original);
    assert!(repeat.status.success(), "{repeat:?}");
    assert_eq!(
        serde_json::from_slice::<Value>(&repeat.stdout).unwrap(),
        first
    );
    assert_eq!(progress(&f.view()), after);
    assert_eq!(fs::read(root.join("loaded")).unwrap(), b"one\n");

    let source = json_file(
        root,
        "loss.input",
        json!({"prior":[7],"next":[8],"keys":["lost"]}),
    );
    accepted(
        &f.start(&f.profile("loss", &target, &source))
            .wait_with_output()
            .unwrap(),
    );
    let mut store = SqliteTaskStore::open(&f.db).unwrap();
    let pending = store.pending_trigger_requests(2).unwrap();
    let [intent] = pending.as_slice() else {
        panic!("expected one accepted intent for the uncertain dispatch");
    };
    let run = store
        .create_or_get_trigger_run(TRIGGER, &intent.request)
        .unwrap();
    let invocation = store.plan_catalog_trigger_task(&run).unwrap().unwrap();
    store.acknowledge_trigger_request(&run).unwrap();
    let worker = store.register_worker("lost-dispatch").unwrap();
    let claim = store.claim(&invocation.id, &worker, 1).unwrap().unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while store.expired(4).unwrap().is_empty() {
        assert!(Instant::now() < deadline, "fixture claim did not expire");
        thread::sleep(Duration::from_millis(1));
    }
    drop(store);
    let lost = profile("lost-dispatch", "lost", &target);
    for _ in 0..2 {
        let held = launch(&lost);
        assert!(held.status.success(), "{held:?}");
        let held: Value = serde_json::from_slice(&held.stdout).unwrap();
        assert_eq!(held, json!({"status":"held","invocation":invocation.id}));
    }
    let evidence = f
        .view()
        .read_catalog_invocation(&invocation.id)
        .unwrap()
        .unwrap();
    assert!(evidence.accepted.is_none());
    assert!(matches!(
        evidence.recovery_hold,
        Some(crate::native_task::CatalogRecoveryHold::Unscoped { attempt, epoch: 1, .. })
            if attempt == claim.fence.attempt
    ));
    assert_eq!(fs::read(root.join("loaded")).unwrap(), b"one\n");
}
