//! R32-P21: a logically restored control database comes up inactive, even when
//! the backup was taken while the source was active and its workers survive.
use std::time::Duration;

use flow_model::native_task::{
    Admission, Completion, Deployment, Invocation, InvocationId, LossPolicy, OutcomeStatus,
    Rejection, TaskCommands,
};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, Config, NoTls};

fn connect(database: &str) -> Client {
    std::env::var("RUSTFLOW_TEST_POSTGRES")
        .expect("disposable fixture only; use tools/test-native-postgres.sh")
        .parse::<Config>()
        .unwrap()
        .dbname(database)
        .connect_timeout(Duration::from_secs(5))
        .options("-c statement_timeout=10000")
        .connect(NoTls)
        .unwrap()
}

fn admin() -> Client {
    std::env::var("RUSTFLOW_TEST_POSTGRES")
        .unwrap()
        .parse::<Config>()
        .unwrap()
        .connect_timeout(Duration::from_secs(5))
        .connect(NoTls)
        .unwrap()
}

fn deployment() -> Deployment {
    Deployment {
        namespace: "workspace:r128:0123456789abcdef0123456789abcdef".into(),
        incarnation: "live-backup-source".into(),
    }
}

fn task(name: &str) -> Invocation {
    Invocation {
        id: InvocationId {
            run: "binding-run".into(),
            revision: "revision".into(),
            task: name.into(),
        },
        definition: format!("sha256:{}", "a".repeat(64)),
        inputs: format!("sha256:{}", "b".repeat(64)),
        output_contract: format!("sha256:{}", "c".repeat(64)),
        loss_policy: LossPolicy::Hold,
    }
}

fn completion(admission: &Admission, commit: &str) -> Completion {
    Completion {
        fence: admission.fence.clone(),
        commit: commit.into(),
        status: OutcomeStatus::Succeeded,
        outcome: format!("sha256:{}", "d".repeat(64)),
    }
}

fn inactive<T: std::fmt::Debug>(result: Result<T, Error>, what: &str) {
    assert!(
        matches!(result, Err(Error::Rejected(Rejection::Inactive))),
        "{what}: {result:?}"
    );
}

fn deployment_row(client: &mut Client) -> String {
    client
        .query_one(
            "SELECT to_jsonb(d)::text FROM flow_native_v1.deployment d",
            &[],
        )
        .unwrap()
        .get(0)
}

fn history(client: &mut Client) -> String {
    client
        .query_one(
            "SELECT jsonb_build_object(
                 'attempts', (SELECT jsonb_agg(a ORDER BY a.task) FROM flow_native_v1.attempt a),
                 'invocations', (SELECT jsonb_agg(i ORDER BY i.task) FROM flow_native_v1.invocation i),
                 'acceptances', (SELECT jsonb_agg(c ORDER BY c.task) FROM flow_native_v1.acceptance c),
                 'workers', (SELECT jsonb_agg(w ORDER BY w.incarnation) FROM flow_native_v1.worker w))::text",
            &[],
        )
        .unwrap()
        .get(0)
}

/// An active database copied with CREATE DATABASE ... TEMPLATE (as a stand-in
/// for loading a backup taken while active) keeps the original incarnation and
/// fences, but no worker, attempt or admission identity from it is accepted
/// until recovery deliberately activates a fresh incarnation. The source stays
/// usable, so the refusal comes from the physical binding, not a broken copy.
#[test]
#[ignore = "requires a disposable PostgreSQL 16 superuser fixture"]
fn active_backup_restores_inactive_and_refuses_surviving_authority() {
    let mut root = admin();
    for sql in [
        "DROP DATABASE IF EXISTS rf_binding_source",
        "DROP DATABASE IF EXISTS rf_binding_restored",
    ] {
        root.batch_execute(sql).unwrap();
    }
    root.batch_execute("CREATE DATABASE rf_binding_source")
        .unwrap();
    let original = deployment();
    PostgresTasks::initialize(&mut connect("rf_binding_source"), &original).unwrap();
    let mut source = PostgresTasks::attach(connect("rf_binding_source"), original.clone()).unwrap();
    let worker = source.register_worker("survivor").unwrap();
    let (running, settled, queued) = (task("running"), task("settled"), task("queued"));
    for invocation in [&running, &settled, &queued] {
        source.submit(invocation).unwrap();
    }
    let live = source.claim(&running.id, &worker, 60_000).unwrap().unwrap();
    let done = source.claim(&settled.id, &worker, 60_000).unwrap().unwrap();
    let receipt = source
        .complete(&completion(&done, "settled-receipt"))
        .unwrap();
    drop(source);

    // Copy the still-active source: same cluster, different database OID.
    root.batch_execute("CREATE DATABASE rf_binding_restored TEMPLATE rf_binding_source")
        .unwrap();
    let mut restored_admin = connect("rf_binding_restored");
    let copied_row = deployment_row(&mut restored_admin);
    assert!(copied_row.contains("\"active\": true"), "{copied_row}");
    let copied_history = history(&mut restored_admin);

    // The surviving node presents its original deployment, worker and fence.
    assert!(!PostgresTasks::restore_status(&mut restored_admin, &original).unwrap());
    let mut old = PostgresTasks::attach(connect("rf_binding_restored"), original.clone()).unwrap();
    inactive(old.register_worker("survivor"), "old worker registration");
    inactive(old.claim(&queued.id, &worker, 60_000), "old claim");
    inactive(old.renew(&live.fence, 60_000), "old renewal");
    inactive(
        old.complete(&completion(&live, "late-receipt")),
        "late completion",
    );
    inactive(old.recover_expired(&running.id), "old recovery sweep");
    // Passive reads of retained history still work while inactive.
    assert_eq!(
        old.lookup("settled-receipt").unwrap(),
        Some(receipt.clone())
    );
    assert_eq!(old.lookup("late-receipt").unwrap(), None);
    assert_eq!(deployment_row(&mut restored_admin), copied_row);
    assert_eq!(history(&mut restored_admin), copied_history);

    // A physically bound source is unaffected by the copy: the same fence
    // still commits there (this is the split-brain the operator must fence).
    let mut source = PostgresTasks::attach(connect("rf_binding_source"), original.clone()).unwrap();
    source.renew(&live.fence, 60_000).unwrap();

    // Generic restore must stage (clear the flag) before validate/activate.
    let fresh = Deployment {
        incarnation: "restored-fresh".into(),
        ..original.clone()
    };
    assert!(matches!(
        PostgresTasks::validate_restore(&mut restored_admin, &original),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        PostgresTasks::activate_restore(&mut restored_admin, &original, &fresh),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    PostgresTasks::stage_restore(&mut restored_admin, &original).unwrap();
    PostgresTasks::validate_restore(&mut restored_admin, &original).unwrap();
    assert!(!PostgresTasks::restore_status(&mut restored_admin, &original).unwrap());
    PostgresTasks::activate_restore(&mut restored_admin, &original, &fresh).unwrap();
    assert!(PostgresTasks::restore_status(&mut restored_admin, &fresh).unwrap());

    // The original authority never returns; the fresh one is bound here.
    inactive(
        old.claim(&queued.id, &worker, 60_000),
        "old claim after activation",
    );
    inactive(
        old.complete(&completion(&live, "late-receipt")),
        "late completion after activation",
    );
    let mut current = PostgresTasks::attach(connect("rf_binding_restored"), fresh.clone()).unwrap();
    assert_eq!(current.lookup("settled-receipt").unwrap(), Some(receipt));
    assert!(matches!(
        current.complete(&completion(&live, "late-receipt")),
        Err(Error::Rejected(Rejection::Stale | Rejection::Inactive))
    ));
    assert!(matches!(
        current.claim(&queued.id, &worker, 60_000),
        Err(Error::Rejected(
            Rejection::Stale | Rejection::Inactive | Rejection::Invalid
        ))
    ));
    let next = current.register_worker("replacement").unwrap();
    assert_ne!(next, worker);
    let admitted = current.claim(&queued.id, &next, 60_000).unwrap().unwrap();
    assert_eq!(admitted.fence.deployment, fresh);
    assert_eq!(current.lookup("late-receipt").unwrap(), None);
    drop((old, current, source));
}

/// `pg_restore --clean` into the same database recreates the deployment table.
/// Emulate that in place: identical rows, new relation, same database OID.
#[test]
#[ignore = "requires a disposable PostgreSQL 16 superuser fixture"]
fn recreated_deployment_table_in_place_is_inactive() {
    let mut root = admin();
    root.batch_execute("DROP DATABASE IF EXISTS rf_binding_clean")
        .unwrap();
    root.batch_execute("CREATE DATABASE rf_binding_clean")
        .unwrap();
    let original = deployment();
    PostgresTasks::initialize(&mut connect("rf_binding_clean"), &original).unwrap();
    let mut store = PostgresTasks::attach(connect("rf_binding_clean"), original.clone()).unwrap();
    let worker = store.register_worker("survivor").unwrap();
    store.submit(&task("queued")).unwrap();
    let mut db = connect("rf_binding_clean");
    assert!(PostgresTasks::restore_status(&mut db, &original).unwrap());
    db.batch_execute(
        "BEGIN;
         CREATE TABLE flow_native_v1.deployment_cut AS SELECT * FROM flow_native_v1.deployment;
         ALTER TABLE flow_native_v1.deployment RENAME TO deployment_replaced;
         CREATE TABLE flow_native_v1.deployment
             (LIKE flow_native_v1.deployment_replaced INCLUDING ALL);
         INSERT INTO flow_native_v1.deployment SELECT * FROM flow_native_v1.deployment_cut;
         DROP TABLE flow_native_v1.deployment_cut;
         COMMIT;",
    )
    .unwrap();
    assert!(!PostgresTasks::restore_status(&mut db, &original).unwrap());
    inactive(
        store.claim(&task("queued").id, &worker, 60_000),
        "claim after clean reload",
    );
    inactive(
        store.register_worker("other"),
        "registration after clean reload",
    );
}
