//! Internal journey only: explicit disposable socket, no public connection path.
use super::*;
use flow_model::{
    native_hold::StoppedAndAssessed,
    native_task::{Completion, Invocation, InvocationId, LossPolicy, OutcomeStatus, TaskCommands},
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{
        local_preview::NAMESPACE,
        preview_materialization::{PreviewMaterialization, RUN},
    },
};
use flow_store_postgres::PostgresTasks;
use postgres::{Client, Config, NoTls};
use std::time::{Duration, Instant};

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
    let cas = std::env::var_os("CATALOG_PG_CAS").expect("dedicated empty private CAS root");
    let destination = std::env::var_os("CATALOG_PG_OUTPUT").expect("dedicated static docroot");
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
    admin.batch_execute("CREATE ROLE catalog_static_reader LOGIN; GRANT USAGE ON SCHEMA flow_native_v1 TO catalog_static_reader;
        GRANT SELECT ON ALL TABLES IN SCHEMA flow_native_v1 TO catalog_static_reader").unwrap();
    drop(admin);
    let mut reader = connect("catalog_static_reader");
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
    let result = export_selected(
        NativeBackend::Postgres,
        Path::new(&destination),
        RUN,
        read,
        None,
        None,
    )
    .unwrap();
    println!(
        "CATALOG_PG_EXPECT {}",
        json!({"native": result.data["native"], "materialization": expected.id, "attempt": completion.fence.attempt})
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
            Some(json!({"format":"rustflow.catalog-invocation-evidence/1","points":points})),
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
