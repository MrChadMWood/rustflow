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
            "source": "from flow_sdk.local import task\n\n@task\ndef load():\n    from pathlib import Path\n    with Path('loaded').open('a') as marker:\n        marker.write('one\\n')\n    return False\n",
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
    let launch = |profile: &Path| {
        Command::new(&f.flow)
            .args(["sensor", "dispatch"])
            .arg(profile)
            .arg("--python")
            .arg(&f.python)
            .output()
            .unwrap()
    };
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
    let first = launch(&original);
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
}
