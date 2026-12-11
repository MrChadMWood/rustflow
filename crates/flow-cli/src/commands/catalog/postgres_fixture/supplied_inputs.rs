//! Installed publication over a scoped peer reader on a disposable server.
use super::*;

const ASSET: &str = "sales:totals";
const READER: &str = "catalog_static_input_reader";
const LIMITED: &str = "catalog_static_input_limited";
const SOURCE: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../tests/fixtures/store/dependent_scalar_materialization.py"
));

#[test]
#[ignore = "requires disposable catalog_static_inputs and catalog_static_inputs_next on a peer-authenticated PostgreSQL 16.4 Unix socket"]
fn postgres_static_supplied_input_generations() {
    let cli = PathBuf::from(std::env::var_os("CATALOG_PG_FLOW").unwrap());
    let socket = PathBuf::from(std::env::var_os("CATALOG_PG_SOCKET").unwrap());
    let work = socket.parent().unwrap();
    let destination = PathBuf::from(std::env::var_os("CATALOG_PG_OUTPUT").unwrap());
    assert_eq!(fs::read_dir(&destination).unwrap().count(), 0);
    let profile_path = work.join("supplied-profile.json");
    let source = work.join("dependent.py");
    fs::write(&source, SOURCE).unwrap();
    connect("postgres", "postgres")
        .batch_execute(&format!(
            "CREATE ROLE {READER} LOGIN NOINHERIT;
             CREATE ROLE {LIMITED} LOGIN NOINHERIT;"
        ))
        .unwrap();

    let seed = |database: &str| {
        let cas = work.join(format!("{database}-cas"));
        fs::create_dir(&cas).unwrap();
        let output = Command::new(&cli)
            .env_clear()
            .env(
                "RUSTFLOW_POSTGRES_DSN",
                format!(
                    "host='{}' dbname={database} user=postgres",
                    socket.display()
                ),
            )
            .current_dir(work)
            .args(["materialize", "--postgres", "--artifact-root"])
            .arg(&cas)
            .arg(&source)
            .output()
            .unwrap();
        assert!(output.status.success() && output.stderr.is_empty());
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        let producer = report["producer"].clone();
        assert_eq!(producer["asset"], ASSET);
        assert_eq!(producer["status"], "succeeded");
        assert_eq!(report["downstream"]["raw"]["value"], false);
        assert_eq!(report["downstream"]["prepare"]["value"], 31);
        fs::rename(&cas, cas.with_extension("offline")).unwrap();
        assert!(!cas.exists());

        let mut admin = connect(database, "postgres");
        admin
            .batch_execute(&format!(
                "REVOKE ALL ON DATABASE {database} FROM PUBLIC;
                 GRANT CONNECT ON DATABASE {database} TO {READER}, {LIMITED};
                 REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA flow_native_v1 FROM PUBLIC;
                 GRANT USAGE ON SCHEMA flow_native_v1 TO {READER}, {LIMITED};
                 GRANT SELECT ON flow_native_v1.deployment, flow_native_v1.attempt,
                     flow_native_v1.worker, flow_native_v1.acceptance TO {READER}, {LIMITED};
                 GRANT SELECT ON flow_native_v1.preview_materialization_v1,
                     flow_native_v1.placement_head, flow_native_v1.invocation,
                     flow_native_v1.declared_write, flow_native_v1.write_reservation,
                     flow_native_v1.outcome_outbox, flow_native_v1.deployment_incarnation TO {READER};"
            ))
            .unwrap();
        let row = admin
            .query_one(
                "SELECT d.namespace, d.incarnation, a.revision
                 FROM flow_native_v1.deployment d CROSS JOIN flow_native_v1.acceptance a
                 WHERE d.active AND a.commit_id = $1",
                &[&producer["materialization"]["commit"].as_str().unwrap()],
            )
            .unwrap();
        let profile = json!({
            "version":1, "socket_dir":socket, "socket_owner_uid":fs::metadata(&socket).unwrap().uid(),
            "port":5432, "database":database, "reader_role":READER,
            "namespace":row.get::<_, &str>(0), "deployment_incarnation":row.get::<_, &str>(1),
            "run":RUN, "assets":[ASSET],
            "supplied_inputs":{
                "materialization":producer["materialization"]["id"],
                "commit":producer["materialization"]["commit"]
            }
        });
        let expected = json!({
            "run":RUN, "revision":row.get::<_, &str>(2),
            "materialization":producer["materialization"]["id"],
            "commit":producer["materialization"]["commit"], "edges":producer["supplied_inputs"],
        });
        (
            profile,
            expected,
            producer["materialization"]["artifact"].clone(),
        )
    };

    let (profile, expected, artifact) = seed("catalog_static_inputs");
    let (next_profile, next_expected, next_artifact) = seed("catalog_static_inputs_next");
    fs::remove_file(source).unwrap();
    assert_eq!(artifact, next_artifact);
    for field in ["materialization", "commit", "edges"] {
        assert_ne!(expected[field], next_expected[field]);
    }

    let invoke = |profile: &Value| {
        OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&profile_path)
            .unwrap()
            .write_all(profile.to_string().as_bytes())
            .unwrap();
        let output = Command::new(&cli)
            .env_clear()
            .env("RUSTFLOW_POSTGRES_DSN", "postgres://ambient.invalid/unused")
            .current_dir(work)
            .args(["catalog", "export-postgres"])
            .arg(&profile_path)
            .arg(&destination)
            .output()
            .unwrap();
        fs::remove_file(&profile_path).unwrap();
        output
    };
    let pointer = destination.join("catalog-v1.json");
    let export = |profile: &Value| {
        let output = invoke(profile);
        assert!(
            output.status.success() && output.stderr.is_empty(),
            "{output:?}"
        );
        let reply: Value = serde_json::from_slice(&output.stdout).unwrap();
        let raw = fs::read(&pointer).unwrap();
        let root: Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(root["generation"], reply["generation"]);
        assert_eq!(root["native"], reply["native"]);
        (raw, root)
    };
    let mut plain = profile.clone();
    plain.as_object_mut().unwrap().remove("supplied_inputs");
    let (_, plain_root) = export(&plain);
    let member = |reference: &Value| {
        serde_json::from_slice::<Value>(
            &fs::read(destination.join(reference["path"].as_str().unwrap())).unwrap(),
        )
        .unwrap()["data"]
            .clone()
    };
    let index = member(&plain_root["indexes"]["asset"][0]["ref"]);
    let detail = member(&index[0]["detail"]);
    assert_eq!(
        detail["partitions"][0]["version"],
        expected["materialization"]
    );
    assert!(detail.get("supplied_inputs").is_none());
    plain["assets"] = json!([]);
    plain["reader_role"] = json!(LIMITED);
    let (_, limited_root) = export(&plain);
    assert_eq!(limited_root["indexes"]["asset"], json!([]));
    let (original, first_root) = export(&profile);
    assert_ne!(
        plain_root["native"]["read_cut"],
        first_root["native"]["read_cut"]
    );
    let generations = destination.join("generations");
    let original_generation = generations
        .join(first_root["generation"].as_str().unwrap())
        .join("root.json");
    let count = fs::read_dir(&generations).unwrap().count();

    let refuse = |changed: &Value| {
        let output = invoke(changed);
        assert!(!output.status.success() && output.stdout.is_empty());
        assert_eq!(
            String::from_utf8_lossy(&output.stderr).trim(),
            "flow-local: CATALOG_SELECTION_UNAVAILABLE"
        );
        assert_eq!(fs::read(&pointer).unwrap(), original);
        assert_eq!(fs::read_dir(&generations).unwrap().count(), count);
    };
    for (field, value) in [
        ("assets", json!(["sales:wrong"])),
        ("assets", json!([])),
        ("assets", json!([ASSET, "sales:wrong"])),
        ("reader_role", json!(LIMITED)),
        (
            "deployment_incarnation",
            next_profile["deployment_incarnation"].clone(),
        ),
        (
            "invocations",
            json!([{"run":RUN,"revision":expected["revision"],"task":"totals"}]),
        ),
    ] {
        let mut changed = profile.clone();
        changed[field] = value;
        refuse(&changed);
    }
    for field in ["materialization", "commit"] {
        let mut crossed = profile.clone();
        crossed["supplied_inputs"][field] = next_profile["supplied_inputs"][field].clone();
        refuse(&crossed);
    }
    let mut crossed = next_profile.clone();
    crossed["supplied_inputs"] = profile["supplied_inputs"].clone();
    refuse(&crossed);

    // Keep the original root pinned while repairing the missing CAS slot.
    // The catalog continues to use its separate SELECT-only peer login.
    let database = profile["database"].as_str().unwrap();
    let cas = work.join(format!("{database}-cas"));
    let offline = cas.with_extension("offline");
    fs::rename(&offline, &cas).unwrap();
    let blob = cas
        .join(artifact["workspace_id"].as_str().unwrap())
        .join(format!(
            "blob-{}",
            artifact["blob_digest"]
                .as_str()
                .unwrap()
                .strip_prefix("sha256:")
                .unwrap()
        ));
    let backup = work.join("dependent-backup");
    fs::rename(&blob, &backup).unwrap();
    let restored = Command::new(&cli)
        .env_clear()
        .env(
            "RUSTFLOW_POSTGRES_DSN",
            format!(
                "host='{}' dbname={database} user=postgres",
                socket.display()
            ),
        )
        .current_dir(work)
        .args(["artifact-restore-materialization", ASSET])
        .arg(&backup)
        .args(["--postgres", "--artifact-root"])
        .arg(&cas)
        .output()
        .unwrap();
    assert!(restored.status.success() && restored.stderr.is_empty());
    assert_eq!(
        serde_json::from_slice::<Value>(&restored.stdout).unwrap(),
        json!({"version":1, "task":"totals", "asset":ASSET, "commit":expected["commit"], "artifact":artifact})
    );
    assert_eq!(fs::read(&blob).unwrap(), fs::read(backup).unwrap());
    assert_eq!(fs::read(&pointer).unwrap(), original);
    fs::rename(&cas, &offline).unwrap();

    let (_, replay) = export(&profile);
    assert_eq!(replay["native"], first_root["native"]);
    assert_ne!(replay["generation"], first_root["generation"]);
    let (_, next_root) = export(&next_profile);
    assert_ne!(next_root["native"], first_root["native"]);
    assert_eq!(fs::read(original_generation).unwrap(), original);
    println!(
        "CATALOG_PG_SUPPLIED_INPUTS {}",
        json!([
            {"root":first_root, "proof":expected},
            {"root":next_root, "proof":next_expected}
        ]),
    );
}
