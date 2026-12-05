//! Disposable PostgreSQL materialization and internal invocation journeys.
use super::*;
use ::postgres::{Client, Config, NoTls};
use flow_model::{
    native_hold::StoppedAndAssessed,
    native_task::{Completion, Invocation, InvocationId, LossPolicy, OutcomeStatus, TaskCommands},
    protected_admission::{StableKey, WriteScope, WriteSet},
};
#[cfg(feature = "operator-postgres-static-catalog")]
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{
        local_preview::NAMESPACE,
        preview_materialization::{PreviewMaterialization, RUN},
    },
};
use flow_store_postgres::PostgresTasks;
use std::time::Duration;
#[cfg(feature = "operator-postgres-static-catalog")]
use std::{
    os::unix::fs::{MetadataExt, OpenOptionsExt, symlink},
    process::{Command, Stdio},
    time::Instant,
};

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
#[cfg(feature = "operator-postgres-static-catalog")]
#[ignore = "requires an empty catalog_static database on an isolated PostgreSQL 16.4 Unix socket"]
fn postgres_static_generation() {
    let cli = PathBuf::from(std::env::var_os("CATALOG_PG_FLOW").expect("source-built flow"));
    let profile_path = PathBuf::from(
        std::env::var_os("CATALOG_PG_PROFILE").expect("private, unserved fixture profile path"),
    );
    assert!(cli.is_absolute());
    let cas = std::env::var_os("CATALOG_PG_CAS").expect("dedicated empty private CAS root");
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
    let plan = PreviewMaterialization::new(
        "producer",
        &identity::blob_digest(b"static revision"),
        asset,
    )
    .unwrap();
    let mut writer =
        PostgresTasks::initialize_preview_materialization(connect("postgres"), &plan).unwrap();
    let deployment = writer.deployment().clone();
    let worker = writer.register_worker("fixture-worker").unwrap();
    let claim = writer
        .claim_preview_materialization(&plan.invocation.id, &worker, 60000)
        .unwrap()
        .unwrap();
    let cas_path = Path::new(&cas);
    let artifacts = LocalArtifacts::initialize(cas_path, NAMESPACE).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let artifact = artifacts
        .install(&b"postgres-catalog-private-payload"[..], 1024, deadline)
        .unwrap();
    let bundle = plan.bundle(artifact).unwrap();
    let completion = Completion {
        fence: claim.fence,
        commit: "static-materialized".into(),
        status: bundle.status(),
        outcome: bundle.outcome_digest(),
    };
    writer
        .complete_local_materializations(&completion, &bundle, &artifacts, 1024, deadline)
        .unwrap();
    drop(writer);
    drop(artifacts);
    fs::rename(cas_path, cas_path.with_extension("offline")).unwrap();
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
                flow_native_v1.preview_materialization_v1, flow_native_v1.placement_head,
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
    let expected = PostgresTasks::inspect_preview_materialization(&mut reader, asset)
        .unwrap()
        .materialization
        .unwrap();
    let read =
        PostgresTasks::read_accepted_catalog_run(&mut reader, &deployment, RUN, &[asset.into()])
            .unwrap();
    assert_eq!(read.tasks.len(), 1);
    assert_eq!(read.tasks[0].receipt.completion, completion);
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
    let socket_dir = PathBuf::from(std::env::var_os("CATALOG_PG_SOCKET").unwrap());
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
        assert!(!output.status.success(), "{output:?}");
        assert!(output.stdout.is_empty(), "{output:?}");
        assert_eq!(String::from_utf8_lossy(&output.stderr).trim(), diagnostic);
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
        refuse(&vec![b' '; 4097], None, "INVALID_CATALOG_POSTGRES_PROFILE");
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
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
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
               "materialization": expected.id, "attempt": completion.fence.attempt})
    );
}

#[test]
#[ignore = "requires an empty catalog_static_holds database on an isolated PostgreSQL 16.4 Unix socket"]
fn postgres_static_invocation_generations() {
    let destination = std::env::var_os("CATALOG_PG_OUTPUT").expect("dedicated static docroot");
    let destination = Path::new(&destination);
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
            "CREATE ROLE catalog_static_hold_reader LOGIN;
             GRANT USAGE ON SCHEMA flow_native_v1 TO catalog_static_hold_reader;
             GRANT SELECT ON ALL TABLES IN SCHEMA flow_native_v1 TO catalog_static_hold_reader",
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
    let receipt = writer.complete(&completion).unwrap();
    let hold = writer.inspect_hold(id).unwrap().unwrap();
    let ids = [
        id.clone(),
        InvocationId {
            revision: "rev-missing".into(),
            ..id.clone()
        },
    ];
    let capture = |held: bool| {
        let mut reader = connect("catalog_static_hold_reader");
        let (read, points) =
            PostgresTasks::read_catalog_export(&mut reader, &deployment, &id.run, &[], &ids)
                .unwrap();
        drop(reader);
        let [Some(point), None] = points.as_slice() else {
            panic!("expected held invocation and exact miss");
        };
        assert_eq!(point.accepted.as_ref(), Some(&receipt));
        assert_eq!(point.captured_at, read.captured_at);
        assert_eq!(
            point.recovery_hold,
            held.then(|| flow_store::native_task::CatalogRecoveryHold::Scoped(hold.clone()))
        );
        let points: Vec<_> = ids
            .iter()
            .zip(&points)
            .map(|(id, evidence)| invocation_detail::project_point(id, evidence.as_ref()))
            .collect();
        export_selected_with_invocations(
            NativeBackend::Postgres,
            destination,
            &id.run,
            read,
            None,
            None,
            Details {
                invocations: Some(
                    json!({"format":"rustflow.catalog-invocation-evidence/1","points":points}),
                ),
                ..Details::default()
            },
        )
        .unwrap();
        serde_json::from_slice::<Value>(&fs::read(destination.join("catalog-v1.json")).unwrap())
            .unwrap()
    };
    let held = capture(true);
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
    let released = capture(false);
    assert_ne!(held["generation"], released["generation"]);
    assert_ne!(held["native"]["read_cut"], released["native"]["read_cut"]);
    println!(
        "CATALOG_PG_INVOCATIONS {}",
        json!({"held":held,"released":released,"attempt":completion.fence.attempt,
               "epoch":completion.fence.epoch.to_string(),"outcome":completion.outcome,
               "reservation_generation":hold.summary.generation.to_string()})
    );
}
