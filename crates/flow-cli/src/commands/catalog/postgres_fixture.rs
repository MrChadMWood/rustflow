//! Disposable PostgreSQL PreviewStore materialization stores and internal invocation journeys.
use super::*;
use ::postgres::{Client, Config, NoTls};
use flow_model::{
    native_hold::StoppedAndAssessed,
    native_task::{Completion, Invocation, InvocationId, LossPolicy, OutcomeStatus, TaskCommands},
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_store::native_task::preview_materialization::RUN;
use flow_store_postgres::PostgresTasks;
use std::time::Duration;
use std::{
    os::unix::fs::{MetadataExt, OpenOptionsExt, symlink},
    process::{Command, Stdio},
};

mod acknowledged_archive;
mod supplied_inputs;

/// The frozen PreviewStore writer of the local materialization store these
/// catalog readers export. `rflow materialize` runs on the execution engine,
/// so the fixtures seed the old store through the installed package's frozen
/// native `materialize` command (`tests/installed/old_materialization.py`).
const OLD_MATERIALIZATION_STORE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../tests/installed/fixtures/old_materialization_store.py"
);

/// Write a PreviewStore materialization store for `source` into `database` on the
/// fixture socket with the venv of the wheel-installed `cli`, and return the
/// native report.
fn old_materialization_store(cli: &Path, database: &str, source: &Path, cas: &Path) -> Value {
    let socket = PathBuf::from(std::env::var_os("CATALOG_PG_SOCKET").unwrap());
    let output = Command::new(cli.with_file_name("python"))
        .env_clear()
        .env(
            "RUSTFLOW_POSTGRES_DSN",
            format!(
                "host='{}' dbname={database} user=postgres",
                socket.display()
            ),
        )
        .current_dir(source.parent().unwrap())
        .stdin(Stdio::null())
        .args(["-I", "-B", OLD_MATERIALIZATION_STORE])
        .arg(source)
        .arg("--postgres")
        .arg(cas)
        .output()
        .unwrap();
    assert!(
        output.status.success() && output.stderr.is_empty(),
        "PreviewStore materialization store failed: {}",
        output.status
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

fn connect(database: &str, role: &str) -> Client {
    let socket = std::env::var_os("CATALOG_PG_SOCKET").expect("dedicated local fixture socket");
    Config::new()
        .host_path(&socket)
        .user(role)
        .dbname(database)
        .connect_timeout(Duration::from_secs(4))
        .options("-c statement_timeout=10000 -c lock_timeout=2000")
        .connect(NoTls)
        .unwrap()
}

#[test]
#[ignore = "requires an empty catalog_static database on an isolated PostgreSQL 16.4 Unix socket"]
fn postgres_static_generation() {
    let cli = PathBuf::from(std::env::var_os("CATALOG_PG_FLOW").expect("wheel-installed flow"));
    let profile_path = PathBuf::from(
        std::env::var_os("CATALOG_PG_PROFILE").expect("private, unserved fixture profile path"),
    );
    assert!(cli.is_absolute());
    let cas = PathBuf::from(std::env::var_os("CATALOG_PG_CAS").expect("private CAS root"));
    let work = cas.parent().unwrap();
    let destination =
        PathBuf::from(std::env::var_os("CATALOG_PG_OUTPUT").expect("dedicated static docroot"));
    assert_eq!(fs::read_dir(&destination).unwrap().count(), 0);
    let connect = |role| connect("catalog_static", role);
    let mut admin = connect("postgres");
    assert_eq!(
        admin
            .query_one("SHOW server_version_num", &[])
            .unwrap()
            .get::<_, String>(0),
        "160004"
    );
    let asset = "sales:Daily";
    let socket_dir = PathBuf::from(std::env::var_os("CATALOG_PG_SOCKET").unwrap());
    let source = work.join("producer.py");
    fs::write(
        &source,
        "from rflow.local import task\n\
         @task(assets=['sales:Daily'])\n\
         def producer():\n    return b'postgres-catalog-private-payload'\n",
    )
    .unwrap();
    let report = old_materialization_store(&cli, "catalog_static", &source, &cas);
    assert_eq!(report["task"], "producer");
    assert_eq!(report["asset"], asset);
    assert_eq!(report["status"], "succeeded");
    let row = admin
        .query_one(
            "SELECT namespace, incarnation FROM flow_native_v1.deployment WHERE active",
            &[],
        )
        .unwrap();
    let deployment = flow_model::native_task::Deployment {
        namespace: row.get(0),
        incarnation: row.get(1),
    };
    fs::remove_file(source).unwrap();
    fs::rename(&cas, cas.with_extension("offline")).unwrap();
    admin
        .batch_execute(
            "CREATE ROLE catalog_static_reader LOGIN NOINHERIT;
             CREATE ROLE catalog_static_ungranted LOGIN NOINHERIT;
             CREATE ROLE catalog_static_writer LOGIN NOINHERIT;
             REVOKE ALL ON DATABASE catalog_static FROM PUBLIC;
             GRANT CONNECT ON DATABASE catalog_static TO catalog_static_reader, catalog_static_ungranted, catalog_static_writer;
             REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA flow_native_v1 FROM PUBLIC;
             GRANT USAGE ON SCHEMA flow_native_v1 TO catalog_static_reader;
             GRANT SELECT ON flow_native_v1.deployment, flow_native_v1.attempt,
                flow_native_v1.worker, flow_native_v1.acceptance,
                flow_native_v1.preview_materialization_v1,
                flow_native_v1.invocation, flow_native_v1.declared_write,
                flow_native_v1.write_reservation, flow_native_v1.outcome_outbox,
                flow_native_v1.deployment_incarnation TO catalog_static_reader;
             GRANT USAGE ON SCHEMA flow_native_v1 TO catalog_static_writer;
             GRANT UPDATE (active) ON flow_native_v1.deployment TO catalog_static_writer;",
        )
        .unwrap();
    drop(admin);
    let mut reader = connect("catalog_static_reader");
    let acl_ok: bool = reader
        .query_one(
            "SELECT current_user = 'catalog_static_reader'
               AND NOT has_database_privilege(current_database(), 'CREATE,TEMP')
               AND NOT has_schema_privilege('flow_native_v1', 'CREATE')
               AND NOT has_table_privilege('flow_native_v1.history_batch', 'SELECT')
               AND NOT EXISTS (
                    SELECT FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n
                    ON n.oid = c.relnamespace WHERE n.nspname = 'flow_native_v1'
                    AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
                    AND (has_table_privilege(c.oid, 'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
                         OR has_any_column_privilege(c.oid, 'INSERT,UPDATE,REFERENCES')))",
            &[],
        )
        .unwrap()
        .get(0);
    assert!(acl_ok, "fixture role has excess grants");
    assert_eq!(
        reader
            .execute(
                "UPDATE flow_native_v1.deployment SET active = false WHERE false",
                &[]
            )
            .unwrap_err()
            .code(),
        Some(&::postgres::error::SqlState::INSUFFICIENT_PRIVILEGE)
    );
    let expected = PostgresTasks::inspect_preview_materialization(&mut reader, asset)
        .unwrap()
        .materialization
        .unwrap();
    let read =
        PostgresTasks::read_accepted_catalog_run(&mut reader, &deployment, RUN, &[asset.into()])
            .unwrap();
    assert_eq!(read.tasks.len(), 1);
    let completion = &read.tasks[0].receipt.completion;
    assert_eq!(completion.status, OutcomeStatus::Succeeded);
    assert_eq!(report["materialization"]["commit"], completion.commit);
    assert_eq!(report["materialization"]["id"], expected.id);
    assert_eq!(read.assets, [(asset.into(), expected.id.clone())]);
    drop(reader);
    let baseline = project_with_invocations(
        NativeBackend::Postgres,
        "fixture-baseline",
        RUN,
        &read,
        Vec::new(),
        None,
        Details::default(),
    )
    .unwrap();
    let profile = json!({
        "version": 1,
        "socket_dir": socket_dir,
        "socket_owner_uid": fs::symlink_metadata(&socket_dir).unwrap().uid(),
        "port": 5432,
        "database": "catalog_static",
        "reader_role": "catalog_static_reader",
        "namespace": deployment.namespace,
        "deployment_incarnation": deployment.incarnation,
        "run": RUN,
        "assets": [asset],
    });
    let command = || {
        let mut command = Command::new(&cli);
        command
            .env_clear()
            .env("PGHOST", "ambient.invalid")
            .env("PGPORT", "1")
            .env("PGUSER", "ambient")
            .env("PGDATABASE", "ambient")
            .env("PGSERVICE", "ambient")
            .env(
                "RUSTFLOW_POSTGRES_DSN",
                "postgres://ambient.invalid/never-use",
            )
            .current_dir(work)
            .stdin(Stdio::null())
            .args(["catalog", "export-postgres"]);
        command
    };
    let write_profile = |bytes: &[u8]| {
        OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&profile_path)
            .unwrap()
            .write_all(bytes)
            .unwrap();
    };
    let invoke = |bytes: &[u8], argument: Option<&str>| {
        write_profile(bytes);
        let output = command()
            .arg(&profile_path)
            .arg(&destination)
            .args(argument)
            .output()
            .unwrap();
        fs::remove_file(&profile_path).unwrap();
        output
    };
    let assert_refused = |output: std::process::Output, diagnostic| {
        assert!(
            !output.status.success(),
            "invalid export unexpectedly succeeded"
        );
        assert!(output.stdout.is_empty(), "invalid export emitted stdout");
        let stderr = String::from_utf8_lossy(&output.stderr);
        if diagnostic == "INVALID_ARGUMENTS" {
            assert!(
                !stderr.contains("--archive")
                    && stderr.ends_with("rflow: error: invalid command arguments; see --help\n"),
                "invalid arguments were not redacted"
            );
        } else {
            assert!(
                stderr.trim() == format!("rflow: {diagnostic}"),
                "expected redacted diagnostic {diagnostic}"
            );
        }
    };
    let refuse = |bytes: &[u8], argument, diagnostic| {
        assert_refused(invoke(bytes, argument), diagnostic);
    };
    let profile_bytes = profile.to_string();
    let negatives = || {
        for (key, value, diagnostic) in [
            (
                "namespace",
                json!("wrong-namespace"),
                "CATALOG_SELECTION_UNAVAILABLE",
            ),
            (
                "deployment_incarnation",
                json!("wrong-incarnation"),
                "CATALOG_SELECTION_UNAVAILABLE",
            ),
            ("run", json!("invalid/run"), "CATALOG_SELECTION_UNAVAILABLE"),
            ("run", json!("missing-run"), "CATALOG_SELECTION_UNAVAILABLE"),
            (
                "assets",
                json!(["sales:Absent"]),
                "CATALOG_SELECTION_UNAVAILABLE",
            ),
            (
                "assets",
                json!([asset, asset]),
                "CATALOG_SELECTION_UNAVAILABLE",
            ),
            (
                "assets",
                json!(["--archive"]),
                "CATALOG_SELECTION_UNAVAILABLE",
            ),
            ("reader_role", json!("postgres"), "CATALOG_SOURCE_FAILED"),
            (
                "reader_role",
                json!("catalog_static_writer"),
                "CATALOG_SOURCE_FAILED",
            ),
            (
                "reader_role",
                json!("catalog_static_ungranted"),
                "CATALOG_SELECTION_UNAVAILABLE",
            ),
            ("database", json!("wrong_database"), "CATALOG_SOURCE_FAILED"),
            ("socket_owner_uid", json!(u32::MAX), "CATALOG_SOURCE_FAILED"),
            (
                "host",
                json!("127.0.0.1"),
                "INVALID_CATALOG_POSTGRES_PROFILE",
            ),
            (
                "password",
                json!("not-a-secret"),
                "INVALID_CATALOG_POSTGRES_PROFILE",
            ),
        ] {
            let mut changed = profile.clone();
            changed[key] = value;
            if key == "run" && changed[key] == "missing-run" {
                changed["assets"] = json!([]);
            }
            refuse(changed.to_string().as_bytes(), None, diagnostic);
        }
        let mut oversized = profile_bytes.as_bytes().to_vec();
        oversized.resize(32 * 1024 + 1, b' ');
        refuse(&oversized, None, "INVALID_CATALOG_POSTGRES_PROFILE");
        refuse(
            profile_bytes.as_bytes(),
            Some("--archive"),
            "INVALID_ARGUMENTS",
        );
    };
    negatives();
    let profile_alias = profile_path.with_extension("alias");
    write_profile(profile_bytes.as_bytes());
    symlink(&profile_path, &profile_alias).unwrap();
    assert_refused(
        command()
            .arg(&profile_alias)
            .arg(&destination)
            .output()
            .unwrap(),
        "INVALID_CATALOG_POSTGRES_PROFILE",
    );
    fs::remove_file(profile_alias).unwrap();
    fs::remove_file(&profile_path).unwrap();
    let socket_alias = profile_path.with_extension("socket-alias");
    symlink(&socket_dir, &socket_alias).unwrap();
    let mut alias = profile.clone();
    alias["socket_dir"] = json!(socket_alias);
    refuse(alias.to_string().as_bytes(), None, "CATALOG_SOURCE_FAILED");
    fs::remove_file(socket_alias).unwrap();
    assert_eq!(fs::read_dir(&destination).unwrap().count(), 0);

    let output = invoke(profile_bytes.as_bytes(), None);
    assert!(
        output.status.success(),
        "installed export failed: {}",
        output.status
    );
    assert!(output.stderr.is_empty(), "installed export emitted stderr");
    for marker in [
        "postgres-catalog-private-payload",
        "ambient.invalid",
        "catalog_static_reader",
    ] {
        assert!(!String::from_utf8_lossy(&output.stdout).contains(marker));
    }
    let result: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["native"], baseline.root["native"]);
    let pointer = destination.join("catalog-v1.json");
    let root_bytes = fs::read(&pointer).unwrap();
    let root: Value = serde_json::from_slice(&root_bytes).unwrap();
    assert_eq!(root["native"], result["native"]);
    assert_eq!(root["generation"], result["generation"]);

    negatives();
    assert_eq!(fs::read(&pointer).unwrap(), root_bytes);
    assert_eq!(
        fs::read_dir(destination.join("generations"))
            .unwrap()
            .count(),
        1
    );
    println!(
        "CATALOG_PG_EXPECT {}",
        json!({"native": result["native"], "generation":result["generation"],
               "run": RUN, "asset": asset, "task": report["task"], "commit": completion.commit,
               "materialization": expected.id, "attempt": completion.fence.attempt})
    );
    println!(
        "Old-route PostgreSQL materialization store + installed export; invalid profiles and selections preserved the head and sole generation"
    );
}

#[test]
#[ignore = "requires an empty catalog_static_holds database on an isolated PostgreSQL 16.4 Unix socket"]
fn postgres_static_invocation_generations() {
    let cli = PathBuf::from(std::env::var_os("CATALOG_PG_FLOW").expect("wheel-installed flow"));
    let profile_path = PathBuf::from(
        std::env::var_os("CATALOG_PG_PROFILE").expect("private, unserved fixture profile path"),
    );
    let socket_dir = PathBuf::from(std::env::var_os("CATALOG_PG_SOCKET").unwrap());
    let destination = std::env::var_os("CATALOG_PG_OUTPUT").expect("dedicated static docroot");
    let destination = Path::new(&destination);
    assert_eq!(fs::read_dir(destination).unwrap().count(), 0);
    let connect = |role| connect("catalog_static_holds", role);
    let mut admin = connect("postgres");
    assert_eq!(
        admin
            .query_one("SHOW server_version_num", &[])
            .unwrap()
            .get::<_, String>(0),
        "160004"
    );
    let deployment = flow_model::native_task::Deployment {
        namespace: "catalog-static-holds".into(),
        incarnation: "fixture-incarnation".into(),
    };
    PostgresTasks::initialize(&mut admin, &deployment).unwrap();
    admin
        .batch_execute(
            "CREATE ROLE catalog_static_hold_reader LOGIN NOINHERIT;
             CREATE ROLE catalog_static_hold_limited LOGIN NOINHERIT;
             REVOKE ALL ON DATABASE catalog_static_holds FROM PUBLIC;
             GRANT CONNECT ON DATABASE catalog_static_holds
                TO catalog_static_hold_reader, catalog_static_hold_limited;
             REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA flow_native_v1 FROM PUBLIC;
             GRANT USAGE ON SCHEMA flow_native_v1
                TO catalog_static_hold_reader, catalog_static_hold_limited;
             GRANT SELECT ON flow_native_v1.deployment, flow_native_v1.attempt,
                flow_native_v1.worker, flow_native_v1.acceptance
                TO catalog_static_hold_reader, catalog_static_hold_limited;
             GRANT SELECT ON flow_native_v1.invocation, flow_native_v1.write_reservation,
                flow_native_v1.write_exclusion_release, flow_native_v1.dispatch_gate_seal,
                flow_native_v1.non_start_use, flow_native_v1.deliberate_repeat,
                flow_native_v1.deliberate_repeat_use, flow_native_v1.once_recovery_use,
                flow_native_v1.declared_write TO catalog_static_hold_reader;",
        )
        .unwrap();
    drop(admin);
    let mut writer = PostgresTasks::attach(connect("postgres"), deployment.clone()).unwrap();
    let worker = writer.register_worker("fixture-worker").unwrap();
    let key = |s| StableKey::new(s).unwrap();
    let writes = WriteSet::new(
        key(&deployment.namespace),
        &[WriteScope::Resource(key("sink"))],
    )
    .unwrap();
    let invocation = Invocation {
        id: InvocationId {
            run: "held-run".into(),
            revision: "rev".into(),
            task: "publish".into(),
        },
        definition: identity::blob_digest(b"definition"),
        inputs: identity::blob_digest(b"inputs"),
        output_contract: identity::blob_digest(b"outputs"),
        loss_policy: LossPolicy::Hold,
    };
    let id = &invocation.id;
    writer.submit_scoped(&invocation, &writes).unwrap();
    let completion = Completion {
        fence: writer.claim(id, &worker, 60_000).unwrap().unwrap().fence,
        commit: "failed-commit".into(),
        status: OutcomeStatus::Failed,
        outcome: identity::blob_digest(b"failure"),
    };
    assert_eq!(writer.complete(&completion).unwrap().completion, completion);
    let hold = writer.inspect_hold(id).unwrap().unwrap();
    let profile = json!({
        "version": 1,
        "socket_dir": socket_dir,
        "socket_owner_uid": fs::symlink_metadata(&socket_dir).unwrap().uid(),
        "port": 5432,
        "database": "catalog_static_holds",
        "reader_role": "catalog_static_hold_reader",
        "namespace": deployment.namespace,
        "deployment_incarnation": deployment.incarnation,
        "run": id.run,
        "assets": [],
        // Reverse order exercises canonicalization. The second key is an exact miss.
        "invocations": [{"run":id.run,"revision":"rev-missing","task":id.task}, id],
    });
    let invoke = |profile: &Value, destination: &Path| {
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
            .env(
                "RUSTFLOW_POSTGRES_DSN",
                "postgres://ambient.invalid/never-use",
            )
            .stdin(Stdio::null())
            .args(["catalog", "export-postgres"])
            .arg(&profile_path)
            .arg(destination)
            .output()
            .unwrap();
        fs::remove_file(&profile_path).unwrap();
        output
    };
    let capture = |profile: &Value, destination: &Path| {
        let result = invoke(profile, destination);
        assert!(
            result.status.success(),
            "installed export failed: {}",
            result.status
        );
        assert!(
            result.stderr.is_empty(),
            "unexpected installed export stderr"
        );
        let response: Value = serde_json::from_slice(&result.stdout).unwrap();
        let raw = fs::read(destination.join("catalog-v1.json")).unwrap();
        let root: Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(root["generation"], response["generation"]);
        assert_eq!(root["native"], response["native"]);
        (raw, root)
    };
    let mut limited = profile.clone();
    limited["reader_role"] = json!("catalog_static_hold_limited");
    let mut run_only = limited.clone();
    run_only.as_object_mut().unwrap().remove("invocations");
    let control = profile_path.with_extension("run-only");
    fs::create_dir(&control).unwrap();
    capture(&run_only, &control);
    // This role can export the accepted run, but cannot read the hold relations.
    let negatives = || {
        let mut wrong_incarnation = profile.clone();
        wrong_incarnation["deployment_incarnation"] = json!("wrong-incarnation");
        let mut wrong_run = profile.clone();
        wrong_run["run"] = json!("missing-run");
        for point in wrong_run["invocations"].as_array_mut().unwrap() {
            point["run"] = json!("missing-run");
        }
        let mut crossed = profile.clone();
        crossed["invocations"][1]["run"] = json!("other-run");
        let mut duplicate = profile.clone();
        duplicate["invocations"] = json!([id, id]);
        let mut overflow = profile.clone();
        overflow["invocations"] =
            json!((0..=flow_store::native_task::MAX_CATALOG_INVOCATIONS)
            .map(|index| json!({"run":id.run,"revision":format!("rev-{index}"),"task":id.task}))
            .collect::<Vec<_>>());
        let mut unknown = profile.clone();
        unknown["invocations"][1]["hold"] = json!("not-an-operand");
        for (profile, error) in [
            (&wrong_incarnation, "CATALOG_SELECTION_UNAVAILABLE"),
            (&wrong_run, "CATALOG_SELECTION_UNAVAILABLE"),
            (&crossed, "CATALOG_SELECTION_UNAVAILABLE"),
            (&duplicate, "CATALOG_SELECTION_UNAVAILABLE"),
            (&overflow, "CATALOG_SELECTION_UNAVAILABLE"),
            (&limited, "CATALOG_SELECTION_UNAVAILABLE"),
            (&unknown, "INVALID_CATALOG_POSTGRES_PROFILE"),
        ] {
            let output = invoke(profile, destination);
            assert_eq!(output.status.code(), Some(2));
            assert!(output.stdout.is_empty());
            assert!(
                output.stderr == format!("rflow: {error}\n").as_bytes(),
                "expected redacted diagnostic {error}"
            );
        }
    };
    negatives();
    assert_eq!(fs::read_dir(destination).unwrap().count(), 0);
    let pointer = destination.join("catalog-v1.json");
    let (held_head, held) = capture(&profile, destination);
    writer
        .release_stopped_and_assessed(
            &StoppedAndAssessed {
                deployment: deployment.clone(),
                hold: hold.clone(),
                actor: key("fixture-operator"),
                reason: key("fixture-assessed"),
                evidence: identity::blob_digest(b"fixture-evidence"),
            },
            |_| true,
        )
        .unwrap();
    drop(writer);
    assert_eq!(fs::read(&pointer).unwrap(), held_head);
    let (released_head, released) = capture(&profile, destination);
    negatives();
    assert_eq!(fs::read(&pointer).unwrap(), released_head);
    assert_eq!(
        fs::read_dir(destination.join("generations"))
            .unwrap()
            .count(),
        2
    );
    assert_ne!(held["generation"], released["generation"]);
    assert_ne!(held["native"]["read_cut"], released["native"]["read_cut"]);
    println!(
        "CATALOG_PG_INVOCATIONS {}",
        json!({"held":held,"released":released,"attempt":completion.fence.attempt,
               "epoch":completion.fence.epoch.to_string(),"outcome":completion.outcome,
               "reservation_generation":hold.summary.generation.to_string()})
    );
    println!(
        "Installed invocation export retained the old generation; crossed selections and insufficient read grants preserved the serving head"
    );
}
