use super::*;

// Retain the actual installed journey at the point where one destination
// confirmed and the other still has the older batch pending. No source, CAS,
// or destination database accompanies the stopped native snapshot.
pub(super) fn stage(path: &Path, console: &Path, db: &Path, pins: &Value) {
    assert!(path.is_absolute());
    fs::DirBuilder::new().mode(0o700).create(path).unwrap();
    let workspace = path.join("workspace");
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&workspace)
        .unwrap();
    let stopped_db = workspace.join("native.sqlite");
    let before = durable_database_bytes(db);
    for (suffix, bytes) in ["", "-wal", "-journal"].into_iter().zip(&before) {
        if let Some(bytes) = bytes {
            private(&workspace.join(format!("native.sqlite{suffix}")), bytes);
        }
    }
    let mut pins = pins.clone();
    for (role, receipt) in [
        ("batch", &pins["batch"]["receipt"]),
        ("empty", &pins["empty"]["receipt"]),
        ("confirmation", &pins["confirmation"]),
    ] {
        let id: InvocationId =
            serde_json::from_value(receipt["completion"]["fence"]["invocation"].clone()).unwrap();
        let output = path.join(format!("installed-{role}"));
        fs::DirBuilder::new().mode(0o700).create(&output).unwrap();
        let mut cmd = Command::new(console);
        cmd.current_dir(path)
            .args(["catalog", "export-sqlite"])
            .arg(&stopped_db)
            .arg(&output)
            .arg(&id.run)
            .args(["--invocations", &format!("{}/{}", id.revision, id.task)]);
        assert!(run(cmd, None, 0)["generation"].is_string());
    }
    let select =
        |key: &str| ExactCaptureRequest::parse_retained(pins[key].as_str().unwrap()).unwrap();
    let pending = |selection: &ExactCaptureRequest| {
        let r = selection.as_request();
        let mut cmd = Command::new(console);
        cmd.current_dir(path)
            .args(["capture", "pending"])
            .arg(&workspace)
            .arg(r.source)
            .args([
                "--cut",
                &r.cut.to_string(),
                "--after",
                &r.after.to_string(),
                "--limit",
                &r.limit.to_string(),
                "--consumer",
                r.consumer,
                "--target",
                r.target,
                "--target-incarnation",
                r.target_incarnation,
                "--policy",
                r.policy,
            ]);
        for (schema, reader) in r.readers {
            cmd.args(["--reader", &format!("{schema}={reader}")]);
        }
        run(cmd, None, 0)
    };
    let ordered = pending(&select("pending_selection"));
    let independent = pending(&select("confirmed_selection"));
    assert_eq!(
        ordered["batches"][0]["materializations"],
        pins["batch"]["materializations"]
    );
    assert_eq!(independent["batches"], json!([]));
    assert_ne!(ordered["scope"], independent["scope"]);
    pins["ordered_pending"] = ordered;
    pins["independent_pending"] = independent;
    private(
        &path.join("pins.json"),
        &serde_json::to_vec_pretty(&pins).unwrap(),
    );

    let mut after = durable_database_bytes(&stopped_db);
    if before[1].is_none() && after[1].as_deref() == Some(&[]) {
        after[1] = None;
    }
    assert_eq!(before, after);
    println!("Stopped installed case: {}", path.display());
}
