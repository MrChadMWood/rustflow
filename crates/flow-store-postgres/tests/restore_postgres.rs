//! The fixture runner creates the cut with pg_dump and loads a different DB.
use std::process::{Command, Output};
use std::time::Duration;

use flow_model::native_task::{
    Admission, Checkpoint, Completion, Deployment, EmptyCapture, Invocation, InvocationId,
    LossPolicy, OutcomeStatus, Recovery, Rejection, TaskCommands,
};
use flow_model::protected_admission::{StableKey, WriteScope, WriteSet};
use flow_model::result_bundle::{
    Coverage, EmptyOutputContract, EmptyOutputSlot, OutputEvidence, ProposedOutcome, ResultBundle,
    ReturnValue,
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
        namespace: "workspace:r128:0123456789abcdef0123456789abcdef".into(),
        incarnation: "original-cut".into(),
    }
}

fn inline(value: ReturnValue) -> ResultBundle {
    ResultBundle::new(
        &copied().namespace,
        ProposedOutcome::Succeeded {
            returned: Some(value),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap()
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

fn writes() -> WriteSet {
    WriteSet::new(
        StableKey::new(&copied().namespace).unwrap(),
        &[WriteScope::Resource(
            StableKey::new("restore-target").unwrap(),
        )],
    )
    .unwrap()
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

// The focused same-host runner supplies the source-built or installed command.
// The broader native suite still exercises the original direct store path.
struct Operator {
    command: std::ffi::OsString,
    profile: std::ffi::OsString,
}

impl Operator {
    fn from_fixture() -> Option<Self> {
        Some(Self {
            command: std::env::var_os("RUSTFLOW_TEST_RESTORE_COMMAND")?,
            profile: std::env::var_os("RUSTFLOW_TEST_RESTORE_PROFILE").unwrap(),
        })
    }

    fn call(&self, verb: &str, expected: &Deployment, fresh: Option<&Deployment>) -> Output {
        Command::new(&self.command)
            .args(["restore-postgres", verb])
            .arg(&self.profile)
            .args([&expected.namespace, &expected.incarnation])
            .args(fresh.map(|d| &d.incarnation))
            .output()
            .unwrap()
    }
}

fn assert_success(out: Output, action: &str, identity: &Deployment, active: bool) {
    assert!(out.status.success(), "{out:?}");
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&out.stdout).unwrap(),
        serde_json::json!({
            "action": action,
            "namespace": identity.namespace,
            "incarnation": identity.incarnation,
            "active": active,
        })
    );
}

fn assert_refused(out: Output, code: &str) {
    assert!(!out.status.success() && out.stdout.is_empty(), "{out:?}");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains(code),
        "{out:?}"
    );
}

fn restore_state(c: &mut Client) -> String {
    c.query_one(
        "SELECT jsonb_build_array(
            (SELECT to_jsonb(d) FROM flow_native_v1.deployment d),
            (SELECT jsonb_agg(id ORDER BY id) FROM flow_native_v1.deployment_incarnation),
            (SELECT jsonb_agg(i ORDER BY run, revision, task) FROM flow_native_v1.invocation i),
            (SELECT jsonb_agg(a ORDER BY id) FROM flow_native_v1.attempt a),
            (SELECT jsonb_agg(w ORDER BY generation) FROM flow_native_v1.write_reservation w)
        )::text",
        &[],
    )
    .unwrap()
    .get(0)
}

fn coverage_slots() -> Vec<EmptyOutputSlot> {
    [('a', "orders"), ('b', "customers")]
        .into_iter()
        .map(|(key, asset)| {
            let hash = key.to_string().repeat(64);
            EmptyOutputSlot {
                asset: asset.into(),
                coordinate: format!("asset_coordinate:sha256:{hash}"),
                binding: format!("asset_binding:sha256:{hash}"),
            }
        })
        .collect()
}

fn empty_bundle(slots: &[EmptyOutputSlot]) -> ResultBundle {
    ResultBundle::new(
        &copied().namespace,
        ProposedOutcome::Succeeded {
            returned: None,
            checks: vec![],
            outputs: slots
                .iter()
                .map(|s| OutputEvidence {
                    coordinate: s.coordinate.clone(),
                    binding: s.binding.clone(),
                    coverage: Coverage::CompletedEmpty,
                })
                .collect(),
        },
    )
    .unwrap()
}

fn verify_and_seed_coverage(admin: &mut Client, store: &mut PostgresTasks, worker: &str) {
    let slots = coverage_slots();
    let contract = EmptyOutputContract::new(slots.clone()).unwrap();
    let mut inv = task("required-coverage", LossPolicy::Hold);
    inv.output_contract = contract.digest();
    store.submit_empty_outputs(&inv, &contract).unwrap();
    store.submit_empty_outputs(&inv, &contract).unwrap();
    assert!(matches!(
        store.submit_scoped(&inv, &contract.writes(&copied().namespace).unwrap()),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let permit = store.claim(&inv.id, worker, 60_000).unwrap().unwrap();
    let mut attempt = completion(&permit, "coverage");
    let mut wrong = slots.clone();
    wrong[1].binding = slots[0].binding.clone();
    for invalid in [empty_bundle(&slots[..1]), empty_bundle(&wrong)] {
        attempt.outcome = invalid.outcome_digest();
        assert!(matches!(
            store.complete_empty_outputs(&attempt, &invalid),
            Err(Error::Rejected(Rejection::Conflict))
        ));
    }
    let exact = empty_bundle(&slots);
    attempt.outcome = exact.outcome_digest();
    assert!(matches!(
        store.complete(&attempt),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    admin.batch_execute("CREATE FUNCTION flow_native_v1.fixture_coverage_fault() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
        IF NOT EXISTS (SELECT 1 FROM flow_native_v1.write_reservation WHERE task = NEW.task AND released)
          OR NOT EXISTS (SELECT 1 FROM flow_native_v1.outcome_outbox WHERE commit_id = NEW.commit_id AND pending)
          THEN RAISE EXCEPTION 'acceptance writes not staged'; END IF;
        RAISE EXCEPTION 'fixture rollback' USING ERRCODE = '23514'; END $$;
        CREATE CONSTRAINT TRIGGER fixture_coverage_fault AFTER INSERT ON flow_native_v1.acceptance
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION flow_native_v1.fixture_coverage_fault();").unwrap();
    let Err(Error::Database(error)) = store.complete_empty_outputs(&attempt, &exact) else {
        panic!("expected deferred failure");
    };
    assert_eq!(
        error.code(),
        Some(&postgres::error::SqlState::CHECK_VIOLATION)
    );
    let fresh = PostgresTasks::attach(client(), copied()).unwrap();
    assert!(fresh.lookup("coverage").unwrap().is_none());
    assert!(fresh.lookup_bundle("coverage").unwrap().is_none());
    assert!(fresh.pending_outcomes(32).unwrap().is_empty());
    assert!(!admin.query_one("SELECT released FROM flow_native_v1.write_reservation WHERE task = 'required-coverage'", &[]).unwrap().get::<_,bool>(0));
    admin
        .batch_execute(
            "DROP TRIGGER fixture_coverage_fault ON flow_native_v1.acceptance;
        DROP FUNCTION flow_native_v1.fixture_coverage_fault();",
        )
        .unwrap();
    let receipt = store.complete_empty_outputs(&attempt, &exact).unwrap();
    assert_eq!(
        fresh.lookup_bundle("coverage").unwrap(),
        Some(exact.clone())
    );
    assert_eq!(fresh.pending_outcomes(32).unwrap(), ["coverage"]);
    assert!(store.acknowledge_outcome("coverage").unwrap());
    assert_eq!(
        store.complete_empty_outputs(&attempt, &exact).unwrap(),
        receipt
    );
    assert!(fresh.pending_outcomes(32).unwrap().is_empty());
}

#[test]
#[ignore = "run only via the disposable pg_dump/pg_restore fixture"]
fn seed_restore_source() {
    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &copied()).unwrap();
    let mut store = PostgresTasks::attach(client(), copied()).unwrap();
    let worker = store.register_worker("worker").unwrap();
    verify_and_seed_coverage(&mut admin, &mut store, &worker);
    for (name, loss) in [
        ("running", LossPolicy::Hold),
        ("retry", LossPolicy::RetrySafe),
        ("held", LossPolicy::Hold),
        ("done", LossPolicy::RetrySafe),
        ("queued", LossPolicy::Hold),
        ("cancelled", LossPolicy::Hold),
        ("cancel-held", LossPolicy::RetrySafe),
    ] {
        let inv = task(name, loss);
        if name == "running" {
            store.submit_scoped(&inv, &writes()).unwrap();
        } else {
            store.submit(&inv).unwrap();
        }
        if name == "queued" {
            continue;
        }
        if name == "cancelled" {
            store.cancel(&inv.id).unwrap();
            continue;
        }
        let admission = store.claim(&inv.id, &worker, 60_000).unwrap().unwrap();
        if name == "done" {
            let bundle = inline(ReturnValue::Integer(i64::MIN));
            let mut request = completion(&admission, "receipt");
            request.outcome = bundle.outcome_digest();
            let mut stale = request.clone();
            stale.fence.epoch += 1;
            assert!(matches!(
                store.complete_bundle(&stale, &bundle),
                Err(Error::Rejected(Rejection::Stale))
            ));
            // Defer the FK failure until COMMIT, after checking all acceptance writes.
            admin.batch_execute("CREATE TABLE flow_native_v1.fixture_parent (id int PRIMARY KEY);
                CREATE TABLE flow_native_v1.fixture_child (id int REFERENCES flow_native_v1.fixture_parent DEFERRABLE INITIALLY DEFERRED);
                CREATE FUNCTION flow_native_v1.fixture_fail_bundle() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    IF NOT EXISTS (SELECT 1 FROM flow_native_v1.acceptance a
                        JOIN flow_native_v1.attempt t ON t.id = a.attempt
                        JOIN flow_native_v1.outcome_outbox o USING (commit_id)
                        WHERE a.commit_id = 'receipt' AND a.bundled AND o.pending AND t.state = 'complete') THEN
                        RAISE EXCEPTION 'missing publication writes';
                    END IF;
                    INSERT INTO flow_native_v1.fixture_child VALUES (1);
                    RETURN NULL;
                END; $$;
                CREATE TRIGGER fixture_fail_bundle AFTER UPDATE OF state ON flow_native_v1.invocation
                    FOR EACH ROW WHEN (NEW.state = 'complete') EXECUTE FUNCTION flow_native_v1.fixture_fail_bundle();").unwrap();
            let Err(Error::Database(error)) = store.complete_bundle(&request, &bundle) else {
                panic!("expected deferred database failure");
            };
            assert_eq!(
                error.code(),
                Some(&postgres::error::SqlState::FOREIGN_KEY_VIOLATION)
            );
            let mut fresh = PostgresTasks::attach(client(), copied()).unwrap();
            assert_eq!(fresh.lookup("receipt").unwrap(), None);
            assert_eq!(fresh.lookup_bundle("receipt").unwrap(), None);
            assert!(fresh.pending_outcomes(32).unwrap().is_empty());
            admin
                .batch_execute(
                    "DROP TRIGGER fixture_fail_bundle ON flow_native_v1.invocation;
                DROP FUNCTION flow_native_v1.fixture_fail_bundle();
                DROP TABLE flow_native_v1.fixture_child, flow_native_v1.fixture_parent;",
                )
                .unwrap();
            let receipt = fresh.complete_bundle(&request, &bundle).unwrap();
            assert!(store.acknowledge_outcome("receipt").unwrap());
            assert_eq!(store.complete_bundle(&request, &bundle).unwrap(), receipt);
            assert!(store.pending_outcomes(32).unwrap().is_empty());
            let null = inline(ReturnValue::Null);
            let mut changed = request.clone();
            changed.outcome = null.outcome_digest();
            assert!(matches!(
                store.complete_bundle(&changed, &null),
                Err(Error::Rejected(Rejection::Conflict))
            ));
            assert!(matches!(
                store.complete(&request),
                Err(Error::Rejected(Rejection::Conflict))
            ));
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
    let operator = Operator::from_fixture();
    if let Some(op) = &operator {
        let wrong = Deployment {
            incarnation: "wrong-cut".into(),
            ..copied.clone()
        };
        let before = restore_state(&mut admin);
        assert_refused(op.call("stage", &wrong, None), "RESTORE_IDENTITY_MISMATCH");
        assert_refused(
            op.call("activate", &copied, Some(&fresh)),
            "RESTORE_STATE_CONFLICT",
        );
        assert_eq!(restore_state(&mut admin), before);
        admin
            .batch_execute("UPDATE flow_native_v1.invocation SET epoch = 3 WHERE task = 'retry'")
            .unwrap();
        let corrupt = restore_state(&mut admin);
        assert_refused(op.call("stage", &copied, None), "RESTORE_INVALID_HISTORY");
        assert_eq!(restore_state(&mut admin), corrupt);
        admin
            .batch_execute("UPDATE flow_native_v1.invocation SET epoch = 2 WHERE task = 'retry'")
            .unwrap();
        for _ in 0..2 {
            assert_success(op.call("stage", &copied, None), "stage", &copied, false);
        }
        assert_success(op.call("status", &copied, None), "status", &copied, false);
        assert_success(op.call("verify", &copied, None), "verify", &copied, false);
        let staged = restore_state(&mut admin);
        assert_refused(
            op.call("activate", &wrong, Some(&fresh)),
            "RESTORE_IDENTITY_MISMATCH",
        );
        assert_refused(
            op.call("activate", &copied, Some(&copied)),
            "INVALID_ARGUMENTS",
        );
        assert_eq!(restore_state(&mut admin), staged);
    } else {
        PostgresTasks::stage_restore(&mut admin, &copied).unwrap();
        PostgresTasks::stage_restore(&mut admin, &copied).unwrap();
    }

    let reservations = |client: &mut Client| -> String {
        client.query_one(
            "SELECT jsonb_agg(w ORDER BY generation)::text FROM flow_native_v1.write_reservation w",
            &[],
        ).unwrap().get(0)
    };
    let original_admission_history = reservations(&mut admin);

    let mut old = PostgresTasks::attach(client(), copied.clone()).unwrap();
    let mut read_only = client();
    read_only
        .batch_execute("SET default_transaction_read_only = on")
        .unwrap();
    let passive = PostgresTasks::attach(read_only, copied.clone()).unwrap();
    let receipt = passive.lookup("receipt").unwrap().unwrap();
    let coverage_receipt = passive.lookup("coverage").unwrap().unwrap();
    let coverage = empty_bundle(&coverage_slots());
    assert_eq!(
        passive.lookup_bundle("coverage").unwrap(),
        Some(coverage.clone())
    );
    let bundle = inline(ReturnValue::Integer(i64::MIN));
    assert_eq!(
        passive.lookup_bundle("receipt").unwrap(),
        Some(bundle.clone())
    );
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
    let raw = EmptyOutputContract::new(coverage_slots())
        .unwrap()
        .canonical_json();
    admin.execute("UPDATE flow_native_v1.invocation SET required_outputs = NULL WHERE task = 'required-coverage'", &[]).unwrap();
    assert!(matches!(
        PostgresTasks::validate_restore(&mut admin, &copied),
        Err(Error::Invariant)
    ));
    admin.execute("UPDATE flow_native_v1.invocation SET required_outputs = $1 WHERE task = 'required-coverage'", &[&raw]).unwrap();
    // A restored outstanding writer cannot silently lose its exclusion.
    admin
        .execute(
            "UPDATE flow_native_v1.write_reservation SET released = true WHERE task = 'running'",
            &[],
        )
        .unwrap();
    assert!(matches!(
        PostgresTasks::validate_restore(&mut admin, &copied),
        Err(Error::Invariant)
    ));
    admin
        .execute(
            "UPDATE flow_native_v1.write_reservation SET released = false WHERE task = 'running'",
            &[],
        )
        .unwrap();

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
    if let Some(op) = &operator {
        let corrupt = restore_state(&mut admin);
        assert_refused(op.call("verify", &copied, None), "RESTORE_INVALID_HISTORY");
        assert_refused(
            op.call("activate", &copied, Some(&fresh)),
            "RESTORE_INVALID_HISTORY",
        );
        assert_eq!(restore_state(&mut admin), corrupt);
    }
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
    admin
        .execute(
            "UPDATE flow_native_v1.acceptance SET bundle = $1 WHERE commit_id = 'receipt'",
            &[&inline(ReturnValue::Null).canonical_bytes()],
        )
        .unwrap();
    assert!(matches!(
        PostgresTasks::validate_restore(&mut admin, &copied),
        Err(Error::Invariant)
    ));
    admin
        .execute(
            "UPDATE flow_native_v1.acceptance SET bundle = $1 WHERE commit_id = 'receipt'",
            &[&bundle.canonical_bytes()],
        )
        .unwrap();

    for (damage, repair) in [
        (
            "UPDATE flow_native_v1.acceptance SET captured = false WHERE commit_id = 'capture-1'"
                .into(),
            "UPDATE flow_native_v1.acceptance SET captured = true WHERE commit_id = 'capture-1'"
                .into(),
        ),
        (
            "UPDATE flow_native_v1.source_capture SET revision = 3 WHERE commit_id = 'capture-1'"
                .into(),
            "UPDATE flow_native_v1.source_capture SET revision = 1 WHERE commit_id = 'capture-1'"
                .into(),
        ),
        (
            format!(
                "UPDATE flow_native_v1.source_capture SET schema_digest = 'sha256:{}' WHERE commit_id = 'capture-1'",
                "f".repeat(64)
            ),
            format!(
                "UPDATE flow_native_v1.source_capture SET schema_digest = '{}' WHERE commit_id = 'capture-1'",
                capture(1).schema
            ),
        ),
    ] {
        admin.batch_execute(&damage).unwrap();
        assert!(matches!(
            PostgresTasks::validate_restore(&mut admin, &copied),
            Err(Error::Invariant)
        ));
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
    if let Some(op) = &operator {
        let results = std::thread::scope(|scope| {
            let attempt = || op.call("activate", &copied, Some(&fresh));
            let other = scope.spawn(attempt);
            [attempt(), other.join().unwrap()]
        });
        assert_eq!(results.iter().filter(|o| o.status.success()).count(), 1);
        for out in results {
            if out.status.success() {
                assert_success(out, "activate", &fresh, true);
            } else {
                assert_refused(out, "RESTORE_IDENTITY_MISMATCH");
            }
        }
        assert_success(op.call("status", &fresh, None), "status", &fresh, true);
        assert_refused(
            op.call("status", &copied, None),
            "RESTORE_IDENTITY_MISMATCH",
        );
    } else {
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
    }
    assert_eq!(reservations(&mut admin), original_admission_history);
    assert!(matches!(
        old.claim(&queued.id, worker, 60_000),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    let changed = inline(ReturnValue::Null);
    let mut overwrite = receipt.completion.clone();
    overwrite.outcome = changed.outcome_digest();
    assert!(matches!(
        old.complete_bundle(&overwrite, &changed),
        Err(Error::Rejected(Rejection::Inactive))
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
    assert_eq!(
        store.complete_bundle(&receipt.completion, &bundle).unwrap(),
        receipt
    ); // historical replay
    assert_eq!(store.checkpoint("restore-source").unwrap(), checkpoint);
    assert_eq!(
        store
            .complete_empty_capture(&capture_receipt.completion, &capture(1))
            .unwrap(),
        capture_receipt,
    );
    assert_eq!(
        store
            .complete_empty_outputs(&coverage_receipt.completion, &coverage)
            .unwrap(),
        coverage_receipt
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
            ("required-coverage", 1, "complete"),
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
    let null = inline(ReturnValue::Null);
    let mut request = completion(&admission, "restored-null");
    request.outcome = null.outcome_digest();
    store.complete_bundle(&request, &null).unwrap();
    assert_eq!(store.lookup_bundle("restored-null").unwrap(), Some(null));
    let child = store
        .claim(&task("child", LossPolicy::Hold).id, &new_worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(child.predecessors[0].commit, "receipt");
    let blocked = task("scoped-replacement", LossPolicy::Hold);
    store.submit_scoped(&blocked, &writes()).unwrap();
    assert!(
        store
            .claim(&blocked.id, &new_worker, 60_000)
            .unwrap()
            .is_none()
    );

    // The next restore cannot bring an earlier retained incarnation back.
    PostgresTasks::stage_restore(&mut admin, &fresh).unwrap();
    assert!(matches!(
        PostgresTasks::activate_restore(&mut admin, &fresh, &copied),
        Err(Error::Rejected(Rejection::Conflict))
    ));
}
