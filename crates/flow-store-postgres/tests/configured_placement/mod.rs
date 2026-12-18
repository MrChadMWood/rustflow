use super::*;
use flow_core::worker_policy::{DefinitionRevision, Ineligible, WorkerFacts};
use flow_model::preview_submission::PreviewSubmission;
use flow_store_postgres::{PlacementDenial, PolicySnapshot, TaskPlacement};
use std::collections::{BTreeMap, BTreeSet};

#[cfg(all(target_os = "linux", feature = "unix-control"))]
mod object_checkpoint;
#[cfg(all(target_os = "linux", feature = "unix-control"))]
mod owned_domain;

fn counts(admin: &mut Client) -> (i64, i64, i64, i64) {
    let row = admin
        .query_one(
            "SELECT (SELECT count(*) FROM flow_native_v1.invocation),
                (SELECT count(*) FROM flow_native_v1.worker),
                (SELECT count(*) FROM flow_native_v1.placement_policy),
                (SELECT count(*) FROM flow_native_v1.attempt)",
            &[],
        )
        .unwrap();
    (row.get(0), row.get(1), row.get(2), row.get(3))
}

fn pid(client: &mut Client) -> i32 {
    client
        .query_one("SELECT pg_backend_pid()", &[])
        .unwrap()
        .get(0)
}

fn wait_blocked(admin: &mut Client, waiter: i32, blocker: i32) {
    let until = std::time::Instant::now() + Duration::from_secs(2);
    while !admin
        .query_one(
            "SELECT $2 = ANY(pg_blocking_pids($1))",
            &[&waiter, &blocker],
        )
        .unwrap()
        .get::<_, bool>(0)
    {
        assert!(
            std::time::Instant::now() < until,
            "expected {waiter} blocked on {blocker}"
        );
        thread::sleep(Duration::from_millis(5));
    }
}

#[cfg(all(target_os = "linux", feature = "unix-control"))]
#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database and Unix socket"]
fn placed_scalar_checks_selected_task_before_admission() {
    use flow_store_postgres::owned_control::Control;
    use std::{path::Path, time::Instant};

    let url = std::env::var("RUSTFLOW_TEST_POSTGRES").unwrap();
    let socket = std::env::var("RUSTFLOW_TEST_POSTGRES_SOCKET").unwrap();
    let mut config = url.parse::<tokio_postgres::Config>().unwrap();
    config.ssl_mode(tokio_postgres::config::SslMode::Disable);
    let mut admin = connect(&url);
    let mut store = call(PostgresTasks::initialize_local_preview(connect(&url)));
    let deployment = store.deployment().clone();
    let deadline = || Instant::now() + Duration::from_secs(5);
    let attach = || {
        call(Control::attach(
            Path::new(&socket),
            &config,
            deployment.clone(),
            deadline(),
        ))
    };
    let parent = task("parent");
    let child = task("child");
    let predecessors = [parent.id.task.clone()];
    let plan = [
        PreviewSubmission {
            invocation: &parent,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &child,
            predecessors: &predecessors,
            retry: None,
        },
    ];
    let bindings = plan
        .iter()
        .map(|task| {
            let name = &task.invocation.id.task;
            (
                name.clone(),
                TaskPlacement {
                    runtime: None,
                    task: name.clone(),
                    capabilities: ["executor:python".into()].into(),
                },
            )
        })
        .collect::<BTreeMap<_, _>>();
    let policy = PolicySnapshot {
        tasks: bindings.keys().cloned().collect(),
        workers: BTreeMap::from([(
            "loader".into(),
            WorkerFacts {
                slot: "loader".into(),
                supported: plan
                    .iter()
                    .map(|task| DefinitionRevision {
                        task: task.invocation.id.task.clone(),
                        revision: task.invocation.definition.clone(),
                    })
                    .collect(),
                capabilities: ["executor:python".into()].into(),
                ..WorkerFacts::default()
            },
        )]),
        ..PolicySnapshot::default()
    };
    let (v1, _) = call(store.configure_local_preview(&plan, &bindings, None, &policy));
    let (v2, workers) = call(store.configure_local_preview(&plan, &bindings, Some(v1), &policy));
    let worker = &workers["loader"];
    let mut control = attach();
    assert_eq!(
        control.preview_ready(None, deadline()).unwrap().ready,
        std::slice::from_ref(&parent.id)
    );
    assert!(
        call(control.claim_placed_scalar(&parent.id, plan[0], worker, 60_000, v1, deadline()))
            .is_none()
    );
    let wrong_inputs = Invocation {
        inputs: blob_digest(b"different inputs"),
        ..parent.clone()
    };
    for expected in [
        plan[1],
        PreviewSubmission {
            invocation: &wrong_inputs,
            ..plan[0]
        },
        PreviewSubmission {
            predecessors: &["unselected".into()],
            ..plan[0]
        },
        PreviewSubmission {
            retry: Some(RetryPolicy::fixed(1)),
            ..plan[0]
        },
    ] {
        assert!(matches!(
            attach().claim_placed_scalar(&parent.id, expected, worker, 60_000, v2, deadline()),
            Err(Error::Rejected(Rejection::Conflict))
        ));
    }
    assert_eq!(counts(&mut admin).3, 0);
    let attempt =
        call(control.claim_placed_scalar(&parent.id, plan[0], worker, 60_000, v2, deadline()))
            .unwrap();
    assert_eq!(attempt.fence.epoch, 1);
    let commit = format!("local:{}", attempt.fence.attempt);
    let bundle = succeed(&mut store, attempt, ReturnValue::Bool(false));
    assert_eq!(
        control.preview_ready(None, deadline()).unwrap().ready,
        std::slice::from_ref(&child.id)
    );
    let child_attempt =
        call(control.claim_placed_scalar(&child.id, plan[1], worker, 60_000, v2, deadline()))
            .unwrap();
    assert_eq!(child_attempt.fence.epoch, 1);
    assert_eq!(child_attempt.predecessors[0].commit, commit);
    assert_eq!(
        child_attempt.predecessors[0].outcome,
        bundle.outcome_digest()
    );
    succeed(&mut store, child_attempt, ReturnValue::Null);
    assert_eq!(counts(&mut admin).3, 2);
}

#[cfg(all(target_os = "linux", feature = "unix-control"))]
#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database and Unix socket"]
fn placed_checkpoint_keeps_the_writer_and_fences_continuation() {
    use flow_store_postgres::owned_control::{Acceptance, Control};
    use std::{path::Path, time::Instant};

    let url = std::env::var("RUSTFLOW_TEST_POSTGRES_PREVIEW_CHECKPOINT_PLACEMENT").unwrap();
    let socket = std::env::var("RUSTFLOW_TEST_POSTGRES_SOCKET").unwrap();
    let mut config = url.parse::<tokio_postgres::Config>().unwrap();
    config.ssl_mode(tokio_postgres::config::SslMode::Disable);
    let mut admin = connect(&url);
    let mut store = call(PostgresTasks::initialize_local_preview(connect(&url)));
    let deadline = || Instant::now() + Duration::from_secs(5);
    let deployment = store.deployment().clone();
    let attach = || {
        call(Control::attach(
            Path::new(&socket),
            &config,
            deployment.clone(),
            deadline(),
        ))
    };
    let mut control = attach();
    let mut readback = call(Acceptance::attach(
        Path::new(&socket),
        &config,
        store.deployment().clone(),
        deadline(),
    ));
    let root = task("poll");
    let plan = [PreviewSubmission {
        invocation: &root,
        predecessors: &[],
        retry: None,
    }];
    let binding = BTreeMap::from([(
        "poll".into(),
        TaskPlacement {
            runtime: None,
            task: "poll".into(),
            capabilities: BTreeSet::new(),
        },
    )]);
    let policy = |slot: &str| PolicySnapshot {
        tasks: ["poll".into()].into(),
        workers: BTreeMap::from([(
            slot.into(),
            WorkerFacts {
                slot: slot.into(),
                supported: [DefinitionRevision {
                    task: root.id.task.clone(),
                    revision: root.definition.clone(),
                }]
                .into(),
                ..WorkerFacts::default()
            },
        )]),
        ..PolicySnapshot::default()
    };
    let (v1, first) = call(store.configure_local_preview_deferral(
        &plan,
        &binding,
        None,
        &policy("original"),
        &root.id,
    ));
    let original = &first["original"];
    let writer = call(control.claim_placed_checkpoint(&root.id, original, 60_000, v1, deadline()))
        .unwrap()
        .fence;
    let (v2, replacement) = call(store.configure_local_preview_deferral(
        &plan,
        &binding,
        Some(v1),
        &policy("replacement"),
        &root.id,
    ));
    let worker = &replacement["replacement"];

    // Even while a later policy is active, only the original fence can close
    // the first attempt, and the closed row keeps its original policy.
    const BYTES: &[u8] = br#"{"cursor":7}"#;
    let ack = call(store.defer_ordinary_preview(&writer, 750, BYTES));
    let changed = admin
        .execute(
            "UPDATE flow_native_v1.attempt SET placement_revision=$1 WHERE id=$2",
            &[&v2, &writer.attempt],
        )
        .unwrap_err();
    assert_eq!(changed.code().map(|code| code.code()), Some("RF001"));
    assert_eq!(
        call(readback.lookup_preview_deferral(&writer, 750, BYTES, deadline())),
        Some(ack.clone())
    );
    assert!(matches!(
        store.renew(&writer, 60_000),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert!(call(readback.lookup_preview_deferral(&writer, 750, b"{}", deadline())).is_none());
    assert!(
        call(control.claim_preview_continuation(&root.id, worker, 60_000, Some(v2), deadline()))
            .is_none()
    );
    let wait: i64 = admin
        .query_one(
            "SELECT greatest(0,$1 - floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint)",
            &[&ack.eligible_at_ms],
        )
        .unwrap()
        .get(0);
    thread::sleep(Duration::from_millis(wait as u64 + 5));
    assert!(
        call(control.claim_placed_checkpoint(&root.id, worker, 60_000, v2, deadline())).is_none()
    );
    assert!(
        call(control.claim_preview_continuation(&root.id, worker, 60_000, Some(v1), deadline()))
            .is_none()
    );
    assert!(matches!(
        control.claim_preview_continuation(&root.id, original, 60_000, Some(v2), deadline()),
        Err(Error::PlacementDenied(PlacementDenial::WorkerNotAccepted))
    ));
    let mut control = attach();
    let (continued, bytes) =
        call(control.claim_preview_continuation(&root.id, worker, 100, Some(v2), deadline()))
            .unwrap();
    assert_eq!(bytes, BYTES);
    assert_eq!(continued.fence.worker_incarnation, *worker);
    assert_eq!(continued.fence.epoch, 2);
    thread::sleep(Duration::from_millis(110));
    assert_eq!(call(store.recover_expired(&root.id)), Recovery::Held);
    let (v3, successor) = call(store.configure_local_preview_deferral(
        &plan,
        &binding,
        Some(v2),
        &policy("after-hold"),
        &root.id,
    ));
    assert!(
        call(control.claim_preview_continuation(
            &root.id,
            &successor["after-hold"],
            60_000,
            Some(v3),
            deadline(),
        ))
        .is_none()
    );
    assert!(matches!(
        state(&call(store.local_preview_snapshot()), "poll"),
        TaskState::Held
    ));
    assert_eq!(
        call(readback.lookup_preview_deferral(&writer, 750, BYTES, deadline())),
        Some(ack)
    );
}

#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database"]
fn configured_json_rechecks_cut_after_concurrent_completion() {
    use flow_model::ordinary_object::{CodecId, ObjectCodec, ObjectPlan};

    let url = &std::env::var("RUSTFLOW_TEST_POSTGRES_PREVIEW_JSON_PLACEMENT")
        .expect("fresh fixture config");
    let mut admin = connect(url);
    let mut editor_client = connect(url);
    let editor_pid = pid(&mut editor_client);
    let mut editor = call(PostgresTasks::initialize_local_preview(editor_client));
    let mut worker_client = connect(url);
    let worker_pid = pid(&mut worker_client);
    let mut worker = call(PostgresTasks::open_local_preview(worker_client));

    let objects = ObjectPlan {
        outputs: BTreeMap::from([(
            "producer".into(),
            ObjectCodec {
                id: CodecId::Json,
                version: 1,
                max_bytes: 1024,
                module: None,
            },
        )]),
    };
    let [gate, producer] = ["gate", "producer"].map(|name| {
        let mut invocation = task(name);
        invocation.output_contract = PostgresTasks::local_json_output_contract(&objects);
        invocation
    });
    let plan = [&gate, &producer].map(|invocation| PreviewSubmission {
        invocation,
        predecessors: if invocation == &producer {
            std::slice::from_ref(&gate.id.task)
        } else {
            &[]
        },
        retry: (invocation == &producer).then_some(RetryPolicy::fixed(1000)),
    });
    let bindings = BTreeMap::from_iter(plan.iter().map(|entry| {
        let name = entry.invocation.id.task.clone();
        (
            name.clone(),
            TaskPlacement {
                runtime: None,
                task: name,
                capabilities: BTreeSet::new(),
            },
        )
    }));
    let policy = PolicySnapshot {
        tasks: bindings.keys().cloned().collect(),
        workers: BTreeMap::from([(
            "local".into(),
            WorkerFacts {
                slot: "local".into(),
                supported: plan
                    .iter()
                    .map(|entry| DefinitionRevision {
                        task: entry.invocation.id.task.clone(),
                        revision: entry.invocation.definition.clone(),
                    })
                    .collect(),
                ..WorkerFacts::default()
            },
        )]),
        ..PolicySnapshot::default()
    };
    let (v1, workers) = call(
        editor.configure_local_json_placement(&plan, &bindings, None, &policy, &objects, None),
    );
    let queued = call(editor.verify_local_json_placement(&plan, &bindings, v1, &objects));
    let admitted = call(worker.claim(&gate.id, &workers["local"], 60_000)).unwrap();
    assert!(matches!(
        editor.configure_local_json_placement(
            &plan,
            &bindings,
            Some((v1, &queued)),
            &policy,
            &objects,
            None,
        ),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert_eq!(counts(&mut admin), (2, 1, 1, 1));
    let in_flight = call(editor.verify_local_json_placement(&plan, &bindings, v1, &objects));
    assert!(matches!(state(&in_flight, "gate"), TaskState::InFlight));

    // Hold the actual completion after its invocation write. Replacement
    // must see the committed change after waiting for the table lock.
    admin.batch_execute(
        "CREATE FUNCTION flow_native_v1.fixture_cut_barrier() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
           PERFORM pg_advisory_xact_lock(58424);
           RETURN NEW;
         END $$;
         CREATE TRIGGER fixture_cut_barrier AFTER UPDATE ON flow_native_v1.invocation
         FOR EACH ROW WHEN (NEW.state = 'complete') EXECUTE FUNCTION flow_native_v1.fixture_cut_barrier()",
    ).unwrap();
    let mut locker = connect(url);
    let locker_pid = pid(&mut locker);
    let mut hold = locker.transaction().unwrap();
    hold.query_one("SELECT pg_advisory_xact_lock(58424)", &[])
        .unwrap();
    thread::scope(|scope| {
        let complete = scope.spawn(|| succeed(&mut worker, admitted, ReturnValue::Bool(false)));
        wait_blocked(&mut admin, worker_pid, locker_pid);
        let replace = scope.spawn(|| {
            editor.configure_local_json_placement(
                &plan,
                &bindings,
                Some((v1, &in_flight)),
                &policy,
                &objects,
                None,
            )
        });
        wait_blocked(&mut admin, editor_pid, worker_pid);
        hold.commit().unwrap();
        complete.join().unwrap();
        assert!(matches!(
            replace.join().unwrap(),
            Err(Error::Rejected(Rejection::Conflict))
        ));
    });
    assert_eq!(counts(&mut admin), (2, 1, 1, 1));
    assert_eq!(call(editor.local_preview_placement_revision()), Some(v1));
    let current = call(editor.verify_local_json_placement(&plan, &bindings, v1, &objects));
    assert!(matches!(
        state(&current, "gate"),
        TaskState::Succeeded { .. }
    ));
    let (v2, v2_workers) = call(editor.configure_local_json_placement(
        &plan,
        &bindings,
        Some((v1, &current)),
        &policy,
        &objects,
        None,
    ));
    assert_eq!(v2, v1 + 1);
    let first = call(worker.claim(&producer.id, &v2_workers["local"], 60_000)).unwrap();
    let live = call(editor.verify_local_json_placement(&plan, &bindings, v2, &objects));
    let (v3, v3_workers) = call(editor.configure_local_json_placement(
        &plan,
        &bindings,
        Some((v2, &live)),
        &policy,
        &objects,
        None,
    ));
    assert!(call(worker.claim(&producer.id, &v3_workers["local"], 60_000)).is_none());
    assert!(call(worker.record_preview_retry(&first.fence)));
    let waiting = call(editor.verify_local_json_placement(&plan, &bindings, v3, &objects));
    let TaskState::RetryWaiting { eligible_at_ms } = *state(&waiting, "producer") else {
        panic!("missing retained retry");
    };
    assert!(call(worker.record_preview_retry(&first.fence)));
    assert!(call(editor.verify_local_json_placement(&plan, &bindings, v3, &objects)) == waiting);
    assert!(call(worker.claim(&producer.id, &v3_workers["local"], 60_000)).is_none());
    let bound = std::time::Instant::now() + Duration::from_secs(3);
    let second = loop {
        if let Some(claim) = call(worker.claim(&producer.id, &v3_workers["local"], 60_000)) {
            break claim;
        }
        assert!(
            std::time::Instant::now() < bound,
            "retry did not become eligible at {eligible_at_ms}"
        );
        thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(second.fence.epoch, 2);
    assert!(!call(worker.record_preview_retry(&second.fence)));
    let failed = Completion {
        commit: format!("local:{}", second.fence.attempt),
        fence: second.fence,
        status: OutcomeStatus::Failed,
        outcome: failed_outcome(),
    };
    let receipt = call(worker.complete(&failed));
    assert_eq!(call(worker.complete(&failed)), receipt);
}

#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database"]
fn configured_placement_rollback_cas_and_claim_race() {
    let url =
        &std::env::var("RUSTFLOW_TEST_POSTGRES_PREVIEW_PLACEMENT").expect("fresh fixture config");
    let mut admin = connect(url);
    let mut editor_client = connect(url);
    let editor_pid = pid(&mut editor_client);
    let mut editor = call(PostgresTasks::initialize_local_preview(editor_client));
    let mut claimer_client = connect(url);
    let claimer_pid = pid(&mut claimer_client);
    let mut claimer = call(PostgresTasks::open_local_preview(claimer_client));
    let mut locker = connect(url);
    let locker_pid = pid(&mut locker);
    let root = task("root");
    let retry = task("retry");
    let child = task("child");
    let plan = [
        PreviewSubmission {
            invocation: &root,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &retry,
            predecessors: &[],
            retry: Some(RetryPolicy::fixed(5)),
        },
        PreviewSubmission {
            invocation: &child,
            predecessors: std::slice::from_ref(&root.id.task),
            retry: None,
        },
    ];
    let capabilities: BTreeSet<String> = ["executor:python".into()].into();
    let bindings = BTreeMap::from_iter(plan.iter().map(|entry| {
        let name = entry.invocation.id.task.clone();
        (
            name.clone(),
            TaskPlacement {
                runtime: None,
                task: name,
                capabilities: capabilities.clone(),
            },
        )
    }));
    let policy = PolicySnapshot {
        tasks: bindings.keys().cloned().collect(),
        workers: BTreeMap::from([(
            "local".into(),
            WorkerFacts {
                slot: "local".into(),
                capabilities,
                supported: plan
                    .iter()
                    .map(|entry| DefinitionRevision {
                        task: entry.invocation.id.task.clone(),
                        revision: entry.invocation.definition.clone(),
                    })
                    .collect(),
                ..WorkerFacts::default()
            },
        )]),
        ..PolicySnapshot::default()
    };
    let mut narrowed = policy.clone();
    narrowed
        .workers
        .get_mut("local")
        .unwrap()
        .capabilities
        .clear();

    assert!(matches!(
        editor.configure_local_preview(&plan, &bindings, Some(1), &policy),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    admin.batch_execute(
        "CREATE FUNCTION flow_native_v1.fixture_placement_rollback() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
           IF NOT EXISTS (SELECT 1 FROM flow_native_v1.invocation WHERE task = 'root' AND placement IS NOT NULL)
              OR NOT EXISTS (SELECT 1 FROM flow_native_v1.worker WHERE logical_id = 'local')
              OR NOT EXISTS (SELECT 1 FROM flow_native_v1.placement_head WHERE revision = 1 AND installed_preview) THEN
             RAISE EXCEPTION 'fixture placement transaction was not staged';
           END IF;
           RAISE EXCEPTION 'fixture late placement failure' USING ERRCODE = '23514';
         END $$;
         CREATE TRIGGER fixture_placement_rollback BEFORE INSERT ON flow_native_v1.invocation
         FOR EACH ROW WHEN (NEW.task = 'child') EXECUTE FUNCTION flow_native_v1.fixture_placement_rollback()"
    ).unwrap();
    let Err(Error::Database(error)) =
        editor.configure_local_preview(&plan, &bindings, None, &policy)
    else {
        panic!("expected a late placement transaction failure");
    };
    assert_eq!(
        error.as_db_error().unwrap().message(),
        "fixture late placement failure"
    );
    assert_eq!(counts(&mut admin), (0, 0, 0, 0));
    assert_eq!(call(claimer.local_preview_placement_revision()), None);
    assert!(!call(claimer.local_preview_has_work()));
    admin
        .batch_execute("DROP TRIGGER fixture_placement_rollback ON flow_native_v1.invocation")
        .unwrap();

    let (v1, accepted) = call(editor.configure_local_preview(&plan, &bindings, None, &policy));
    assert_eq!(v1, 1);
    assert_eq!(call(claimer.local_preview_placement_revision()), Some(v1));
    assert!(call(claimer.local_preview_has_work()));
    let old = &accepted["local"];
    let retry_grant = call(claimer.claim(&retry.id, old, 60_000)).unwrap();

    // A real claimant holds the shared head lock while waiting on the root.
    // The replacement must wait; the admitted fence retains the old revision.
    let mut hold = locker.transaction().unwrap();
    hold.query_one(
        "SELECT 1 FROM flow_native_v1.invocation WHERE task = 'root' FOR UPDATE",
        &[],
    )
    .unwrap();
    let (root_grant, (v2, replacement)) = thread::scope(|scope| {
        let claim = scope.spawn(|| call(claimer.claim(&root.id, old, 60_000)).unwrap());
        wait_blocked(&mut admin, claimer_pid, locker_pid);
        let edit = scope
            .spawn(|| call(editor.configure_local_preview(&plan, &bindings, Some(v1), &narrowed)));
        wait_blocked(&mut admin, editor_pid, claimer_pid);
        hold.commit().unwrap();
        (claim.join().unwrap(), edit.join().unwrap())
    });
    assert_eq!(v2, v1 + 1);
    assert_ne!(replacement["local"], *old);
    assert_eq!(
        admin
            .query_one(
                "SELECT placement_revision FROM flow_native_v1.attempt WHERE id = $1",
                &[&root_grant.fence.attempt]
            )
            .unwrap()
            .get::<_, i64>(0),
        v1
    );
    assert_eq!(call(claimer.local_preview_placement_revision()), Some(v2));

    // A valid generic CAS cannot reapprove the old process, even through a
    // native attachment to the same deployment rather than a preview handle.
    let mut native_client = connect(url);
    let native_pid = pid(&mut native_client);
    let mut native = call(PostgresTasks::attach(
        native_client,
        editor.deployment().clone(),
    ));
    let mut retain_old = policy.clone();
    retain_old.workers = BTreeMap::from([(old.clone(), policy.workers["local"].clone())]);
    let mut hold = locker.transaction().unwrap();
    hold.query_one(
        "SELECT 1 FROM flow_native_v1.placement_head WHERE singleton FOR UPDATE",
        &[],
    )
    .unwrap();
    thread::scope(|scope| {
        let generic = scope.spawn(|| native.activate_placement(Some(v2), &retain_old));
        wait_blocked(&mut admin, native_pid, locker_pid);
        hold.commit().unwrap();
        assert!(matches!(
            generic.join().unwrap(),
            Err(Error::Rejected(Rejection::Conflict))
        ));
    });

    // Counts alone cannot tell whether verification ran before the writes or
    // merely rolled them back. Make either write fail before exact-pin refusal.
    admin.batch_execute(
        "CREATE FUNCTION flow_native_v1.fixture_no_placement_writes() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
            RAISE EXCEPTION 'placement write before exact pin verification';
         END $$;
         CREATE TRIGGER fixture_no_worker_insert BEFORE INSERT ON flow_native_v1.worker
             FOR EACH STATEMENT EXECUTE FUNCTION flow_native_v1.fixture_no_placement_writes();
         CREATE TRIGGER fixture_no_head_update BEFORE UPDATE ON flow_native_v1.placement_head
             FOR EACH STATEMENT EXECUTE FUNCTION flow_native_v1.fixture_no_placement_writes()",
    ).unwrap();
    let mut changed_binding = bindings.clone();
    changed_binding
        .get_mut("root")
        .unwrap()
        .capabilities
        .clear();
    for (revision, pins) in [
        (Some(v1), &bindings),
        (Some(v2), &changed_binding),
        (None, &bindings),
    ] {
        assert!(matches!(
            editor.configure_local_preview(&plan, pins, revision, &policy),
            Err(Error::Rejected(Rejection::Conflict))
        ));
        assert_eq!(counts(&mut admin), (3, 2, 2, 2));
        assert_eq!(call(claimer.local_preview_placement_revision()), Some(v2));
    }
    admin
        .batch_execute(
            "DROP TRIGGER fixture_no_worker_insert ON flow_native_v1.worker;
         DROP TRIGGER fixture_no_head_update ON flow_native_v1.placement_head",
        )
        .unwrap();
    assert!(matches!(
        editor.verify_local_preview_plan(&plan),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        editor.verify_preview_retry(&retry, &[], plan[1].retry),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        editor.prepare_local_preview_rerun(&plan, &["root".into()]),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        PostgresTasks::stage_restore(&mut admin, editor.deployment()),
        Err(Error::UnsupportedFormat)
    ));
    #[cfg(target_os = "linux")]
    {
        let expected = &editor.deployment().incarnation;
        // Live claims and a waiting retry are not a settled configured cut:
        // status and fencing refuse, and the live deployment stays available.
        let before = counts(&mut admin);
        assert!(PostgresTasks::local_preview_recovery_status(&mut admin).is_err());
        assert!(PostgresTasks::deactivate_local_preview(&mut admin, expected).is_err());
        // Validation and activation require an inactive copy first.
        assert!(matches!(
            PostgresTasks::validate_local_preview_restore(&mut admin, expected, None),
            Err(Error::Rejected(Rejection::Conflict))
        ));
        assert!(PostgresTasks::activate_local_preview_restore(&mut admin, expected, None).is_err());
        assert_eq!(counts(&mut admin), before);
    }

    call(claimer.renew(&root_grant.fence, 60_000));
    succeed(&mut claimer, root_grant, ReturnValue::Null);
    assert!(call(claimer.record_preview_retry(&retry_grant.fence)));
    assert!(matches!(
        state(&call(claimer.local_preview_snapshot()), "retry"),
        TaskState::RetryWaiting { .. }
    ));
    assert!(matches!(
        claimer.claim(&child.id, old, 60_000),
        Err(Error::PlacementDenied(PlacementDenial::WorkerNotAccepted))
    ));
    assert!(
        matches!(claimer.claim(&child.id, &replacement["local"], 60_000),
        Err(Error::PlacementDenied(PlacementDenial::Incompatible(reasons)))
        if reasons == [Ineligible::MissingCapability("executor:python".into())])
    );
    assert_eq!(counts(&mut admin), (3, 2, 2, 2));
    call(claimer.cancel_local_preview_task("child"));
    assert!(matches!(
        state(&call(claimer.local_preview_snapshot()), "child"),
        TaskState::Cancelled
    ));

    let (v3, workers) = call(editor.configure_local_preview(&plan, &bindings, Some(v2), &policy));
    let until = std::time::Instant::now() + Duration::from_secs(2);
    let second = loop {
        if let Some(grant) = call(claimer.claim(&retry.id, &workers["local"], 60_000)) {
            break grant;
        }
        assert!(
            std::time::Instant::now() < until,
            "retry never became eligible"
        );
        thread::sleep(Duration::from_millis(5));
    };
    assert_eq!(second.fence.epoch, 2);
    assert_eq!(
        admin
            .query_one(
                "SELECT placement_revision FROM flow_native_v1.attempt WHERE id = $1",
                &[&second.fence.attempt]
            )
            .unwrap()
            .get::<_, i64>(0),
        v3
    );
    succeed(&mut claimer, second, ReturnValue::Bool(false));
    assert!(!call(claimer.local_preview_has_work()));

    #[cfg(target_os = "linux")]
    {
        // Model a quarantined, inactive copy in this disposable database
        // after finishing all source-side claim and fencing assertions.
        let settled = call(claimer.local_preview_snapshot());
        let count = counts(&mut admin);
        let expected = &editor.deployment().incarnation;
        assert_eq!(
            admin
                .execute(
                    "UPDATE flow_native_v1.deployment SET active = false
                 WHERE singleton AND active AND incarnation = $1",
                    &[expected],
                )
                .unwrap(),
            1,
        );
        // A settled inactive configured scalar cut, with its completed retry
        // and pre-dispatch cancellation, validates every policy revision
        // against its admissions and needs no artifact root.
        let validated = call(PostgresTasks::validate_local_preview_restore(
            &mut admin, expected, None,
        ));
        assert_eq!(&validated.incarnation, expected);
        let detached = call(PostgresTasks::inspect_local_preview(&mut admin));
        assert!(detached.tasks == settled);
        assert_eq!(detached.placement_revision, Some(v3));
        assert_eq!(counts(&mut admin), count);
        assert!(
            admin.query_one(
                "SELECT NOT active AND incarnation = $1 FROM flow_native_v1.deployment WHERE singleton",
                &[expected],
            ).unwrap().get::<_, bool>(0)
        );
        // A wrong expectation changes nothing; deliberate activation installs
        // a fresh incarnation once and keeps the retained history.
        assert!(PostgresTasks::activate_local_preview_restore(&mut admin, "stale", None).is_err());
        let fresh = call(PostgresTasks::activate_local_preview_restore(
            &mut admin, expected, None,
        ));
        assert_eq!(fresh.namespace, validated.namespace);
        assert_ne!(&fresh.incarnation, expected);
        assert!(PostgresTasks::activate_local_preview_restore(&mut admin, expected, None).is_err());
        assert_eq!(
            call(PostgresTasks::local_preview_recovery_status(&mut admin)),
            (fresh.clone(), true)
        );
        let activated = call(PostgresTasks::inspect_local_preview(&mut admin));
        assert!(activated.tasks == settled);
        assert_eq!(activated.placement_revision, Some(v3));
        assert_eq!(counts(&mut admin), count);
        // The original workers' registrations stay attributed to the old
        // incarnation; they are history, not authority.
        assert_eq!(
            admin
                .query_one(
                    "SELECT count(*) FROM flow_native_v1.worker WHERE deployment = $1",
                    &[&fresh.incarnation],
                )
                .unwrap()
                .get::<_, i64>(0),
            0
        );
    }
}

/// PostgreSQL retains each launcher measurement with its fresh incarnation in
/// the cohort registration transaction; the claim transaction refuses a pinned
/// task for a mismatched or unmeasured runtime before admission, and both query
/// directions explain it from one snapshot.
#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database"]
fn configured_runtime_pins_refuse_mismatch_and_explain_both_directions() {
    use flow_core::worker_policy::{
        RuntimeMismatch, RuntimeObservation, RuntimeRequirement, prebound::CompatibilityReason,
    };
    use flow_store::native_task::{RetainedPlacementStatus, RuntimeCompatibility};

    let url = &std::env::var("RUSTFLOW_TEST_POSTGRES_RUNTIME_PINS").expect("fresh fixture config");
    let mut admin = connect(url);
    let mut control = call(PostgresTasks::initialize_local_preview(connect(url)));
    let mut worker = call(PostgresTasks::open_local_preview(connect(url)));
    let (a, b) = (task("a"), task("b"));
    let plan = [
        PreviewSubmission {
            invocation: &a,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &b,
            predecessors: &[],
            retry: None,
        },
    ];
    let required = RuntimeRequirement {
        python: Some("3.14".into()),
        ..RuntimeRequirement::default()
    };
    let bindings = BTreeMap::from_iter(plan.iter().map(|entry| {
        let name = entry.invocation.id.task.clone();
        (
            name.clone(),
            TaskPlacement {
                runtime: (name == "b").then(|| required.clone()),
                task: name,
                capabilities: BTreeSet::new(),
            },
        )
    }));
    let facts = |slot: &str| WorkerFacts {
        slot: slot.into(),
        supported: plan
            .iter()
            .map(|entry| DefinitionRevision {
                task: entry.invocation.id.task.clone(),
                revision: entry.invocation.definition.clone(),
            })
            .collect(),
        ..WorkerFacts::default()
    };
    let measured = |python: &str| RuntimeObservation {
        implementation: "CPython".into(),
        python: python.into(),
        system: "Linux".into(),
        machine: "x86_64".into(),
        sdk: "0.1.0.dev0+gtest".into(),
    };
    let mut policy = PolicySnapshot {
        tasks: bindings.keys().cloned().collect(),
        workers: BTreeMap::from([
            ("py313".into(), facts("py313")),
            ("py314".into(), facts("py314")),
        ]),
        ..PolicySnapshot::default()
    };
    // A malformed measurement registers nothing.
    let mut invalid = policy.clone();
    invalid
        .registration_runtimes
        .insert("py313".into(), measured("/opt/python"));
    assert!(matches!(
        control.configure_local_preview(&plan, &bindings, None, &invalid),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    assert_eq!(counts(&mut admin), (0, 0, 0, 0));
    policy.registration_runtimes = BTreeMap::from([
        ("py313".into(), measured("3.13.15")),
        ("py314".into(), measured("3.14.7")),
    ]);
    let (_, workers) = call(control.configure_local_preview(&plan, &bindings, None, &policy));
    let (old, new) = (&workers["py313"], &workers["py314"]);
    let retained: Option<String> = admin
        .query_one(
            "SELECT runtime FROM flow_native_v1.worker WHERE incarnation = $1",
            &[old],
        )
        .unwrap()
        .get(0);
    assert_eq!(retained, Some(measured("3.13.15").encode().unwrap()));
    let snapshot: Vec<u8> = admin
        .query_one("SELECT snapshot FROM flow_native_v1.placement_policy", &[])
        .unwrap()
        .get(0);
    assert!(!String::from_utf8(snapshot).unwrap().contains("3.13.15"));

    let mismatch = [Ineligible::Runtime(RuntimeMismatch::Interpreter {
        required: "3.14".into(),
        observed: "3.13.15".into(),
    })];
    assert!(matches!(
        worker.claim(&b.id, old, 60_000),
        Err(Error::PlacementDenied(PlacementDenial::Incompatible(reasons))) if reasons == mismatch
    ));
    assert_eq!(counts(&mut admin).3, 0, "a refused claim admits nothing");
    let epoch: i64 = admin
        .query_one(
            "SELECT epoch FROM flow_native_v1.invocation WHERE task = 'b'",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(epoch, 0);

    let denied = call(worker.explain_retained_placement(&b.id, old)).unwrap();
    assert_eq!(denied.policy, RetainedPlacementStatus::Compatible);
    assert_eq!(
        denied.runtime,
        RuntimeCompatibility::Mismatch(
            required.clone(),
            vec![RuntimeMismatch::Interpreter {
                required: "3.14".into(),
                observed: "3.13.15".into(),
            }]
        )
    );
    assert_eq!(denied.observed_runtime, Some(measured("3.13.15")));
    assert_eq!(
        call(worker.explain_retained_placement(&b.id, new))
            .unwrap()
            .runtime,
        RuntimeCompatibility::Match(required)
    );
    assert_eq!(
        call(worker.explain_retained_placement(&a.id, old))
            .unwrap()
            .runtime,
        RuntimeCompatibility::NotRequired
    );
    let reports = call(worker.discover_local_preview_placements(None));
    let b_rows = &reports
        .iter()
        .find(|report| report.invocation.task == "b")
        .unwrap()
        .compatibility;
    assert_eq!(
        b_rows.compatible_registered_workers,
        std::slice::from_ref(new)
    );
    let old_row = b_rows
        .registered_workers
        .iter()
        .find(|row| &row.worker_incarnation == old)
        .unwrap();
    assert_eq!(
        old_row.reasons,
        [CompatibilityReason::InterpreterMismatch {
            required: "3.14".into(),
            observed: "3.13.15".into(),
        }]
    );
    assert_eq!(old_row.runtime, Some(measured("3.13.15")));

    let admitted = call(worker.claim(&b.id, new, 60_000)).unwrap();
    assert_eq!(admitted.fence.epoch, 1);
    assert!(call(worker.claim(&a.id, old, 60_000)).is_some());
}
