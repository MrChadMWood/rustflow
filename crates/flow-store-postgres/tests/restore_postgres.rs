//! The fixture runner creates the cut with pg_dump and loads a different DB.
use std::time::Duration;

use flow_model::native_task::{
    Admission, Checkpoint, Completion, Deployment, EmptyCapture, Invocation, InvocationId,
    LossPolicy, OutcomeStatus, Recovery, Rejection, TaskCommands,
};
use flow_store_postgres::{
    CatalogTaskCut, Error, PostgresTasks, TriggerEvaluation, TriggerRequest,
};
use postgres::{Client, Config, NoTls};

fn client() -> Client {
    std::env::var("RUSTFLOW_TEST_POSTGRES")
        .expect("disposable fixture only; use tools/test-native-postgres.sh")
        .parse::<Config>()
        .unwrap()
        .connect_timeout(Duration::from_secs(5))
        .options("-c statement_timeout=10000")
        .connect(NoTls)
        .unwrap()
}

fn copied() -> Deployment {
    Deployment {
        namespace: "restore-fixture".into(),
        incarnation: "original-cut".into(),
    }
}

fn task(name: &str, loss_policy: LossPolicy) -> Invocation {
    Invocation {
        id: InvocationId {
            run: "test-run".into(),
            revision: "revision".into(),
            task: name.into(),
        },
        definition: format!("sha256:{}", "a".repeat(64)),
        inputs: format!("sha256:{}", "b".repeat(64)),
        output_contract: format!("sha256:{}", "c".repeat(64)),
        loss_policy,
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

fn capture(revision: i64) -> EmptyCapture {
    EmptyCapture {
        source: "restore-source".into(),
        expected_revision: revision - 1,
        next_cursor: format!("sha256:{}", revision.to_string().repeat(64)),
        window: format!("sha256:{}", "a".repeat(64)),
        schema: format!("sha256:{}", "b".repeat(64)),
    }
}

#[test]
#[ignore = "run only via the disposable pg_dump/pg_restore fixture"]
fn seed_restore_source() {
    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &copied()).unwrap();
    let mut store = PostgresTasks::attach(client(), copied()).unwrap();
    let worker = store.register_worker("worker").unwrap();
    for (name, loss) in [
        ("running", LossPolicy::RetrySafe),
        ("retry", LossPolicy::RetrySafe),
        ("held", LossPolicy::Hold),
        ("done", LossPolicy::RetrySafe),
        ("queued", LossPolicy::Hold),
        ("cancelled", LossPolicy::Hold),
        ("cancel-held", LossPolicy::RetrySafe),
    ] {
        let inv = task(name, loss);
        store.submit(&inv).unwrap();
        if name == "queued" {
            continue;
        }
        if name == "cancelled" {
            store.cancel(&inv.id).unwrap();
            continue;
        }
        let admission = store.claim(&inv.id, &worker, 60_000).unwrap().unwrap();
        if name == "done" {
            store.complete(&completion(&admission, "receipt")).unwrap();
            assert!(store.acknowledge_outcome("receipt").unwrap());
        } else if name == "retry" || name == "held" {
            admin
                .execute(
                    "UPDATE flow_native_v1.attempt SET deadline_ms = 0 WHERE id = $1",
                    &[&admission.fence.attempt],
                )
                .unwrap();
            assert_eq!(
                store.recover_expired(&inv.id).unwrap(),
                if name == "retry" {
                    Recovery::Ready
                } else {
                    Recovery::Held
                }
            );
        } else if name == "cancel-held" {
            store.cancel(&inv.id).unwrap();
        }
        if name == "retry" {
            let second = store.claim(&inv.id, &worker, 60_000).unwrap().unwrap();
            assert_eq!(second.fence.epoch, 2);
            admin
                .execute(
                    "UPDATE flow_native_v1.attempt SET deadline_ms = 0 WHERE id = $1",
                    &[&second.fence.attempt],
                )
                .unwrap();
            assert_eq!(store.recover_expired(&inv.id).unwrap(), Recovery::Ready);
        }
    }
    for revision in 1..=2 {
        let capture = capture(revision);
        let name = format!("capture-{revision}");
        let mut inv = task(&name, LossPolicy::Hold);
        inv.output_contract = capture.contract_digest().unwrap();
        store.submit(&inv).unwrap();
        let admission = store.claim(&inv.id, &worker, 60_000).unwrap().unwrap();
        let mut accepted = completion(&admission, &name);
        accepted.outcome = capture.outcome_digest().unwrap();
        store.complete_empty_capture(&accepted, &capture).unwrap();
        assert!(store.acknowledge_outcome(&name).unwrap());
    }
    let child = task("child", LossPolicy::Hold);
    store.submit_after(&child, None, &["done".into()]).unwrap();
    let cut = CatalogTaskCut {
        task: "catalog-task".into(),
        definition: child.definition,
        inputs: child.inputs,
        output_contract: child.output_contract,
    };
    let request = TriggerRequest::for_catalog_task("request", &cut).unwrap();
    store.publish_catalog_task_cut(&cut).unwrap();
    store
        .accept_trigger_evaluation(&TriggerEvaluation {
            trigger: "trigger".into(),
            id: "evaluation".into(),
            expected_revision: 0,
            next_cursor: b"cursor".to_vec(),
            requests: vec![request.clone()],
        })
        .unwrap();
    let run = store
        .create_or_get_trigger_run("trigger", &request)
        .unwrap();
    store.plan_catalog_trigger_task(&run).unwrap().unwrap();
    store.acknowledge_trigger_request(&run).unwrap();
}

#[test]
#[ignore = "run only against the restored disposable copy"]
fn stage_verify_and_activate_dump() {
    let mut admin = client();
    let copied = copied();
    let fresh = Deployment {
        namespace: copied.namespace.clone(),
        incarnation: admin
            .query_one("SELECT pg_catalog.gen_random_uuid()::text", &[])
            .unwrap()
            .get(0),
    };
    assert!(matches!(
        PostgresTasks::activate_restore(&mut admin, &copied, &fresh),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    PostgresTasks::stage_restore(&mut admin, &copied).unwrap();
    PostgresTasks::stage_restore(&mut admin, &copied).unwrap();

    let mut old = PostgresTasks::attach(client(), copied.clone()).unwrap();
    let mut read_only = client();
    read_only
        .batch_execute("SET default_transaction_read_only = on")
        .unwrap();
    let passive = PostgresTasks::attach(read_only, copied.clone()).unwrap();
    let receipt = passive.lookup("receipt").unwrap().unwrap();
    let capture_receipt = passive.lookup("capture-1").unwrap().unwrap();
    let checkpoint = Checkpoint {
        revision: 2,
        cursor: Some(capture(2).next_cursor),
    };
    assert_eq!(passive.checkpoint("restore-source").unwrap(), checkpoint);
    let worker = &receipt.completion.fence.worker_incarnation;
    let queued = task("queued", LossPolicy::Hold);
    assert!(passive.ready(None, 32).unwrap().ready.contains(&queued.id));
    assert!(matches!(
        old.claim(&queued.id, worker, 60_000),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    assert!(matches!(
        old.complete(&receipt.completion),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    assert!(matches!(
        old.complete_empty_capture(&capture_receipt.completion, &capture(1)),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    assert!(matches!(
        PostgresTasks::attach(client(), fresh.clone()),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    PostgresTasks::validate_restore(&mut admin, &copied).unwrap();

    // Cross-row corruption passes the ordinary schema constraints, but cannot
    // activate. Then repair only the test corruption, not restore metadata.
    admin
        .batch_execute("UPDATE flow_native_v1.invocation SET epoch = 3 WHERE task = 'retry'")
        .unwrap();
    assert!(matches!(
        PostgresTasks::validate_restore(&mut admin, &copied),
        Err(Error::Invariant)
    ));
    assert!(matches!(
        PostgresTasks::activate_restore(&mut admin, &copied, &fresh),
        Err(Error::Invariant)
    ));
    admin
        .batch_execute("UPDATE flow_native_v1.invocation SET epoch = 2 WHERE task = 'retry'")
        .unwrap();
    admin
        .batch_execute("DELETE FROM flow_native_v1.outcome_outbox WHERE commit_id = 'receipt'")
        .unwrap();
    assert!(matches!(
        PostgresTasks::validate_restore(&mut admin, &copied),
        Err(Error::Invariant)
    ));
    admin
        .batch_execute("INSERT INTO flow_native_v1.outcome_outbox VALUES ('receipt', false)")
        .unwrap();

    for (damage, repair) in [
        ("UPDATE flow_native_v1.acceptance SET completed_empty = false WHERE commit_id = 'capture-1'".into(),
         "UPDATE flow_native_v1.acceptance SET completed_empty = true WHERE commit_id = 'capture-1'".into()),
        ("UPDATE flow_native_v1.empty_capture SET revision = 3 WHERE commit_id = 'capture-1'".into(),
         "UPDATE flow_native_v1.empty_capture SET revision = 1 WHERE commit_id = 'capture-1'".into()),
        (format!("UPDATE flow_native_v1.empty_capture SET schema_digest = 'sha256:{}' WHERE commit_id = 'capture-1'", "f".repeat(64)),
         format!("UPDATE flow_native_v1.empty_capture SET schema_digest = '{}' WHERE commit_id = 'capture-1'", capture(1).schema)),
    ] {
        admin.batch_execute(&damage).unwrap();
        assert!(matches!(PostgresTasks::validate_restore(&mut admin, &copied), Err(Error::Invariant)));
        admin.batch_execute(&repair).unwrap();
    }
    PostgresTasks::validate_restore(&mut admin, &copied).unwrap();

    // Fail the final write, after the attempt/invocation updates. No partial
    // holds or new identity can persist, and the original copy stays inactive.
    admin
        .batch_execute(
            "CREATE FUNCTION flow_native_v1.reject_activation() RETURNS trigger
        LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fixture fault'; END; $$;
        CREATE TRIGGER fail_activation BEFORE UPDATE ON flow_native_v1.deployment
        FOR EACH ROW EXECUTE FUNCTION flow_native_v1.reject_activation()",
        )
        .unwrap();
    assert!(matches!(
        PostgresTasks::activate_restore(&mut admin, &copied, &fresh),
        Err(Error::Database(_))
    ));
    assert!(
        passive
            .ready(None, 32)
            .unwrap()
            .ready
            .contains(&task("retry", LossPolicy::Hold).id)
    );
    let active_id: String = admin
        .query_one(
            "SELECT id FROM flow_native_v1.attempt WHERE task = 'running' AND state = 'active'",
            &[],
        )
        .unwrap()
        .get(0);
    admin
        .batch_execute(
            "DROP TRIGGER fail_activation ON flow_native_v1.deployment;
        DROP FUNCTION flow_native_v1.reject_activation()",
        )
        .unwrap();

    // Concurrent operators cannot both activate the same staged incarnation.
    let results = std::thread::scope(|scope| {
        let attempt = || PostgresTasks::activate_restore(&mut client(), &copied, &fresh);
        let other = scope.spawn(attempt);
        [attempt(), other.join().unwrap()]
    });
    assert!(matches!(
        results,
        [Ok(()), Err(Error::Rejected(Rejection::Inactive))]
            | [Err(Error::Rejected(Rejection::Inactive)), Ok(())]
    ));
    assert!(matches!(
        PostgresTasks::attach(client(), copied.clone()),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    assert!(matches!(
        passive.lookup("receipt"),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    assert!(matches!(
        old.register_worker("worker"),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    let mut store = PostgresTasks::attach(client(), fresh.clone()).unwrap();
    assert_eq!(store.lookup("receipt").unwrap(), Some(receipt.clone()));
    assert_eq!(store.complete(&receipt.completion).unwrap(), receipt); // exact read/replay, no old writes
    assert_eq!(store.checkpoint("restore-source").unwrap(), checkpoint);
    assert_eq!(
        store
            .complete_empty_capture(&capture_receipt.completion, &capture(1))
            .unwrap(),
        capture_receipt,
    );
    assert!(store.pending_outcomes(32).unwrap().is_empty());
    assert!(store.pending_trigger_requests(32).unwrap().is_empty());
    let run = store
        .lookup_trigger_run("trigger", "request")
        .unwrap()
        .unwrap();
    assert!(store.plan_catalog_trigger_task(&run).unwrap().is_some());
    assert!(matches!(
        store.claim(&queued.id, worker, 60_000),
        Err(Error::Rejected(Rejection::Stale))
    ));
    let new_worker = store.register_worker("worker").unwrap();
    assert_ne!(worker, &new_worker);
    for name in ["held", "running", "retry", "cancel-held"] {
        let id = task(name, LossPolicy::Hold).id;
        assert_eq!(store.recover_expired(&id).unwrap(), Recovery::Held);
        assert!(!store.ready(None, 32).unwrap().ready.contains(&id));
        assert!(store.claim(&id, &new_worker, 60_000).unwrap().is_none());
    }
    let running = task("running", LossPolicy::RetrySafe);
    let mut relabel = receipt.completion.fence.clone();
    relabel.deployment = fresh.clone();
    relabel.invocation = running.id;
    relabel.attempt = active_id;
    assert!(matches!(
        store.renew(&relabel, 60_000),
        Err(Error::Rejected(Rejection::Stale))
    ));
    let mut late = receipt.completion.clone();
    late.commit = "late".into();
    late.fence = relabel;
    assert!(matches!(
        store.complete(&late),
        Err(Error::Rejected(Rejection::Stale))
    ));
    let attempts: Vec<(String, i64, String)> = admin
        .query(
            "SELECT task, epoch, state FROM flow_native_v1.attempt ORDER BY task, epoch",
            &[],
        )
        .unwrap()
        .into_iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect();
    assert_eq!(
        attempts,
        [
            ("cancel-held", 1, "held"),
            ("capture-1", 1, "complete"),
            ("capture-2", 1, "complete"),
            ("done", 1, "complete"),
            ("held", 1, "held"),
            ("retry", 1, "expired"),
            ("retry", 2, "expired"),
            ("running", 1, "held")
        ]
        .map(|(task, epoch, state)| (task.into(), epoch, state.into()))
    );
    let admission = store
        .claim(&queued.id, &new_worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(admission.fence.epoch, 1); // queued was epoch zero, untouched
    assert_eq!(admission.fence.deployment, fresh);
    let child = store
        .claim(&task("child", LossPolicy::Hold).id, &new_worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(child.predecessors[0].commit, "receipt");

    // The next restore cannot bring an earlier retained incarnation back.
    PostgresTasks::stage_restore(&mut admin, &fresh).unwrap();
    assert!(matches!(
        PostgresTasks::activate_restore(&mut admin, &fresh, &copied),
        Err(Error::Rejected(Rejection::Conflict))
    ));
}
