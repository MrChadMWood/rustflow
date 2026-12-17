use super::*;
use serde_json::{Value, json};
use std::{
    fs::{self, OpenOptions},
    io::Write,
    os::unix::fs::{OpenOptionsExt, PermissionsExt, symlink},
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
};

fn native_rows(observer: &mut Client) -> Vec<(String, String)> {
    observer
        .query(
            "SELECT tablename FROM pg_tables WHERE schemaname = 'flow_native_v1' ORDER BY tablename",
            &[],
        )
        .unwrap()
        .into_iter()
        .map(|row| {
            let table: String = row.get(0);
            assert!(table.bytes().all(|b| b.is_ascii_lowercase() || b == b'_'));
            let rows = observer
                .query_one(
                    &format!(
                        "SELECT coalesce(jsonb_agg(jsonb_build_array(t.xmin::text, to_jsonb(t))
                                ORDER BY to_jsonb(t))::text, '[]') FROM flow_native_v1.{table} t"
                    ),
                    &[],
                )
                .unwrap()
                .get(0);
            (table, rows)
        })
        .collect()
}

fn command(operator: &Path) -> Command {
    let mut command = Command::new(operator);
    command
        .env_clear()
        .env("PGHOST", "ambient.invalid")
        .env("PGPORT", "1")
        .env("PGUSER", "ambient")
        .env("PGDATABASE", "ambient")
        .stdin(Stdio::null());
    command
}

fn assert_refused(output: Output, diagnostic: &str) {
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    assert_eq!(String::from_utf8(output.stderr).unwrap().trim(), diagnostic);
}

#[test]
#[ignore = "requires a fresh private PostgreSQL socket and source-built example; see worker-policy.md"]
fn independently_provisioned_retained_placement_is_a_read_only_point_query() {
    let operator = PathBuf::from(
        std::env::var_os("RUSTFLOW_TEST_RETAINED_PLACEMENT_OPERATOR")
            .expect("source-built example"),
    );
    assert!(operator.is_absolute());
    let socket_dir = PathBuf::from(
        std::env::var_os("RUSTFLOW_TEST_RETAINED_PLACEMENT_SOCKET")
            .expect("fresh private peer socket"),
    );
    let connect = |role: &str| {
        Config::new()
            .host_path(&socket_dir)
            .user(role)
            .dbname("placement_entry")
            .connect_timeout(Duration::from_secs(3))
            .options("-c statement_timeout=7000")
            .connect(NoTls)
            .unwrap()
    };
    let mut observer = connect("postgres");
    let deployment = Deployment {
        namespace: "placement-entry".into(),
        incarnation: "one".into(),
    };
    PostgresTasks::initialize(&mut observer, &deployment).unwrap();
    observer
        .batch_execute(
            "CREATE ROLE placement_reader LOGIN;
             CREATE ROLE placement_ungranted LOGIN;
             REVOKE ALL ON DATABASE placement_entry FROM PUBLIC;
             GRANT CONNECT ON DATABASE placement_entry TO placement_reader, placement_ungranted;
             REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA flow_native_v1 FROM PUBLIC;
             GRANT USAGE ON SCHEMA flow_native_v1 TO placement_reader;
             GRANT SELECT ON flow_native_v1.deployment, flow_native_v1.invocation,
                flow_native_v1.worker, flow_native_v1.placement_head, flow_native_v1.placement_policy
                TO placement_reader;",
        )
        .unwrap();
    let mut reader = connect("placement_reader");
    // Prove the login lacks write authority even without the example's
    // read-only startup and transaction settings.
    let denied = reader
        .execute(
            "UPDATE flow_native_v1.invocation SET epoch = epoch + 1",
            &[],
        )
        .unwrap_err();
    assert_eq!(
        denied.code(),
        Some(&postgres::error::SqlState::INSUFFICIENT_PRIVILEGE)
    );
    drop(reader);
    let mut owner = PostgresTasks::attach(connect("postgres"), deployment.clone()).unwrap();
    let worker = owner.register_worker("loader").unwrap();
    let unapproved = owner.register_worker("loader").unwrap();
    let task = invocation("mapped-0", 'b');
    let binding = TaskPlacement {
        runtime: None,
        task: TASK.into(),
        capabilities: labels(["executor:python"]),
    };
    owner.submit_placed(&task, &binding).unwrap();

    let profile_path = socket_dir.join("entry-profile.json");
    let invoke_bytes = |profile: &[u8]| {
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&profile_path)
            .unwrap();
        file.write_all(profile).unwrap();
        drop(file);
        let output = command(&operator).arg(&profile_path).output().unwrap();
        fs::remove_file(&profile_path).unwrap();
        output
    };
    let invoke = |profile: &Value| invoke_bytes(profile.to_string().as_bytes());
    let profile = json!({
        "version": 1,
        "socket_dir": socket_dir,
        "port": 5432,
        "database": "placement_entry",
        "reader_role": "placement_reader",
        "namespace": deployment.namespace,
        "deployment_incarnation": deployment.incarnation,
        "run": task.id.run,
        "revision": task.id.revision,
        "task": task.id.task,
        "worker_incarnation": worker,
        "worker_slot": "loader"
    });
    let report = |profile: &Value| {
        let output = invoke(profile);
        assert!(output.status.success(), "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
        serde_json::from_slice::<Value>(&output.stdout).unwrap()
    };
    let expected = |revision: Option<i64>, policy: &str, reasons: Value| {
        json!({
            "version": 1,
            "deployment": deployment,
            "invocation": task.id,
            "definition": task.definition,
            "worker_incarnation": worker,
            "worker_slot": "loader",
            "placement_revision": revision,
            "policy": policy,
            "reasons": reasons,
            "runtime": "not_required",
            "liveness": "not_assessed",
            "admission_authority": false
        })
    };
    let before = native_rows(&mut observer);
    assert_eq!(report(&profile), expected(None, "unconfigured", json!([])));
    assert_eq!(native_rows(&mut observer), before);
    let compatible = policy(&worker, task.definition.clone());
    let first = owner.activate_placement(None, &compatible).unwrap();
    let before = native_rows(&mut observer);
    assert_eq!(
        report(&profile),
        expected(Some(first), "compatible", json!([]))
    );
    let mut other_incarnation = profile.clone();
    other_incarnation["worker_incarnation"] = json!(unapproved);
    let mut not_accepted = expected(
        Some(first),
        "denied",
        json!([{"code": "worker_not_accepted"}]),
    );
    not_accepted["worker_incarnation"] = json!(unapproved);
    assert_eq!(report(&other_incarnation), not_accepted);
    assert_eq!(native_rows(&mut observer), before);

    // Change only the group, not the task binding, registration, or profile.
    let mut narrowed = compatible.clone();
    narrowed.groups.get_mut("loading").unwrap().tasks.clear();
    let second = owner.activate_placement(Some(first), &narrowed).unwrap();
    assert!(second > first);
    let before = native_rows(&mut observer);
    assert!(matches!(
        owner.activate_placement(Some(first), &compatible),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let updated = expected(
        Some(second),
        "denied",
        json!([{"code": "outside_allow_list"}]),
    );
    assert_eq!(report(&profile), updated);
    assert_eq!(report(&profile), updated);

    for (field, value, diagnostic) in [
        ("revision", "absent", "invocation_not_found"),
        ("worker_slot", "wrong", "worker_slot_mismatch"),
        (
            "worker_incarnation",
            "loader",
            "worker_incarnation_not_registered",
        ),
        (
            "deployment_incarnation",
            "other",
            "deployment_mismatch_or_inactive",
        ),
        ("namespace", "other", "deployment_mismatch_or_inactive"),
        (
            "reader_role",
            "placement_ungranted",
            "retained_placement_read_failed",
        ),
        (
            "reader_role",
            "not_provisioned",
            "retained_placement_connect_failed",
        ),
    ] {
        let mut wrong = profile.clone();
        wrong[field] = json!(value);
        assert_refused(invoke(&wrong), diagnostic);
    }
    assert_refused(
        command(&operator).output().unwrap(),
        "usage: retained_placement OWNER_PROFILE",
    );
    assert_refused(
        command(&operator).arg(&profile_path).output().unwrap(),
        "invalid_owner_profile",
    );
    // Reject extra authority fields and otherwise-valid JSON above the byte limit.
    let mut unknown = profile.clone();
    unknown["dsn"] = json!("host=ambient.invalid");
    assert_refused(invoke(&unknown), "invalid_owner_profile");
    let mut oversized = profile.to_string().into_bytes();
    oversized.resize(4097, b' ');
    assert_refused(invoke_bytes(&oversized), "invalid_owner_profile");

    // A correct JSON payload is not sufficient without private custody.
    fs::write(&profile_path, profile.to_string()).unwrap();
    fs::set_permissions(&profile_path, fs::Permissions::from_mode(0o644)).unwrap();
    assert_refused(
        command(&operator).arg(&profile_path).output().unwrap(),
        "invalid_owner_profile",
    );
    fs::set_permissions(&profile_path, fs::Permissions::from_mode(0o600)).unwrap();
    let profile_link = socket_dir.join("entry-profile-link.json");
    symlink(&profile_path, &profile_link).unwrap();
    assert_refused(
        command(&operator).arg(&profile_link).output().unwrap(),
        "invalid_owner_profile",
    );
    fs::remove_file(profile_link).unwrap();
    fs::remove_file(&profile_path).unwrap();

    // Even a symlink resolving to the real owner-provisioned socket directory
    // cannot be used as a second route to that endpoint.
    let socket_link = socket_dir.join("entry-socket-link");
    symlink(&socket_dir, &socket_link).unwrap();
    let mut via_link = profile.clone();
    via_link["socket_dir"] = json!(&socket_link);
    assert_refused(invoke(&via_link), "invalid_owner_profile");
    fs::remove_file(socket_link).unwrap();
    assert_eq!(native_rows(&mut observer), before);
    assert_ready_without_attempt(&mut observer, &task);
}
