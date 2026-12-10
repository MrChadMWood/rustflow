use super::*;
use crate::owned_control::{
    RegistrationPins, RetainedRegistration, register_retained_db_host_once,
};

#[test]
#[ignore = "requires a fresh disposable PostgreSQL Unix-socket fixture"]
fn only_exact_retained_predecessor_registers_a_new_worker_and_lost_ack_does_not_replay() {
    let directory =
        PathBuf::from(std::env::var_os("RUSTFLOW_TEST_POSTGRES_OWNED_SOCKET_DIR").unwrap());
    let socket = directory.join(".s.PGSQL.5432");
    let connect = || {
        postgres::Config::from(config())
            .host_path(&directory)
            .options("-c statement_timeout=5000 -c lock_timeout=3000")
            .connect(NoTls)
            .unwrap()
    };
    let mut observer = connect();
    let identity = |observer: &mut postgres::Client| {
        observer
            .query_one(
                "SELECT c.system_identifier::text, d.oid,
                (extract(epoch FROM pg_catalog.pg_postmaster_start_time()) * 1000000)::bigint,
                r.oid, (extract(epoch FROM clock_timestamp()) * 1000)::bigint
         FROM pg_catalog.pg_control_system() c
         CROSS JOIN pg_catalog.pg_database d CROSS JOIN pg_catalog.pg_roles r
         WHERE d.datname = current_database() AND r.rolname = SESSION_USER",
                &[],
            )
            .unwrap()
    };
    let current = identity(&mut observer);
    let system_identifier: u64 = current.get::<_, &str>(0).parse().unwrap();
    let database_oid = current.get::<_, u32>(1);
    let previous_postmaster_us = current.get::<_, i64>(2);
    let role_oid = current.get::<_, u32>(3);
    let now = current.get::<_, i64>(4);
    let cutoff = now + 60_000;
    let mut work = PostgresTasks::initialize_local_preview(connect()).unwrap();
    let deployment = work.deployment().clone();
    observer
        .batch_execute(
            "CREATE ROLE rf_replacement LOGIN;
         GRANT USAGE ON SCHEMA flow_native_v1 TO rf_replacement;
         GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO rf_replacement;
         GRANT SELECT ON ALL TABLES IN SCHEMA flow_native_v1 TO rf_replacement;
         GRANT UPDATE (singleton) ON flow_native_v1.deployment,
             flow_native_v1.placement_head TO rf_replacement;
         GRANT UPDATE (task) ON flow_native_v1.invocation TO rf_replacement;
         GRANT INSERT ON flow_native_v1.worker TO rf_replacement;",
        )
        .unwrap();
    let replacement_role_oid = observer
        .query_one(
            "SELECT oid FROM pg_roles WHERE rolname = 'rf_replacement'",
            &[],
        )
        .unwrap()
        .get::<_, u32>(0);
    let names = ["produce", "consume", "lost", "expired"];
    let plan = ObjectPlan {
        outputs: names
            .into_iter()
            .map(|name| {
                (
                    name.into(),
                    ObjectCodec {
                        id: CodecId::Json,
                        version: 1,
                        max_bytes: CODEC_LIMIT,
                        module: None,
                    },
                )
            })
            .collect(),
    };
    let revision = blob_digest(b"retained worker graph");
    let tasks = names.map(|name| Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.clone(),
            task: name.into(),
        },
        definition: revision.clone(),
        inputs: blob_digest(name.as_bytes()),
        output_contract: plan.digest(),
        loss_policy: LossPolicy::Hold,
    });
    let edge = ["produce".to_owned()];
    let submissions = tasks.each_ref().map(|invocation| PreviewSubmission {
        invocation,
        predecessors: if invocation.id.task == "produce" {
            &[]
        } else {
            &edge
        },
        retry: None,
    });
    let deadlines = BTreeMap::from([("lost".into(), cutoff), ("expired".into(), now - 1)]);
    work.submit_shared_object_plan_with_deadlines(&submissions, &plan, &deadlines)
        .unwrap();
    let producer = work.register_worker("producer-on-original-owner").unwrap();
    let claim = work
        .claim(&tasks[0].id, &producer, 30_000)
        .unwrap()
        .unwrap();
    let bundle = result("original");
    let original = Completion {
        fence: claim.fence,
        commit: "retained-original".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    let now_deadline = || Instant::now() + ACK_BUDGET;
    let counts = |observer: &mut postgres::Client| {
        let row = observer
            .query_one(
                "SELECT (SELECT count(*) FROM flow_native_v1.worker),
                    (SELECT count(*) FROM flow_native_v1.invocation),
                    (SELECT count(*) FROM flow_native_v1.attempt),
                    (SELECT count(*) FROM flow_native_v1.acceptance),
                    (SELECT count(*) FROM flow_native_v1.outcome_outbox)",
                &[],
            )
            .unwrap();
        (
            row.get::<_, i64>(0),
            row.get::<_, i64>(1),
            row.get::<_, i64>(2),
            row.get::<_, i64>(3),
            row.get::<_, i64>(4),
        )
    };
    assert_eq!(counts(&mut observer), (1, 4, 1, 0, 0));
    let reader = Reader {
        calls: Cell::new(0),
        returned_version: "original",
    };
    let receipt = work
        .complete_s3_bundle(&original, &bundle, &reader, CODEC_LIMIT, now_deadline())
        .unwrap();
    assert_eq!(reader.calls.get(), 1);
    drop(work);
    drop(observer);
    let container = std::env::var("RUSTFLOW_TEST_POSTGRES_RESTART_CONTAINER").unwrap();
    let restart = std::process::Command::new("docker")
        .args([
            "exec",
            &container,
            "gosu",
            "rf_fixture",
            "pg_ctl",
            "-D",
            "/fixture/db",
            "-t",
            "10",
            "-w",
            "-m",
            "fast",
            "restart",
        ])
        .output()
        .unwrap();
    assert!(restart.status.success(), "{restart:?}");
    let mut observer = connect();
    let fresh = identity(&mut observer);
    assert_eq!(fresh.get::<_, &str>(0), current.get::<_, &str>(0));
    assert_eq!(fresh.get::<_, u32>(1), database_oid);
    assert_eq!(fresh.get::<_, u32>(3), role_oid);
    let postmaster_us = fresh.get::<_, i64>(2);
    assert!(postmaster_us > previous_postmaster_us);
    let mut work = PostgresTasks::open_local_preview(connect()).unwrap();
    assert_eq!(work.deployment(), &deployment);
    let pins = |index: usize, path, worker| RetainedRegistration {
        target: RegistrationPins {
            socket: path,
            system_identifier,
            database_oid,
            database: "postgres",
            role: "rf_replacement",
            deployment: &deployment,
            invocation: &tasks[index].id,
            predecessors: 1,
            task_cutoff_ms: deadlines
                .get(&tasks[index].id.task)
                .copied()
                .unwrap_or(cutoff),
        },
        previous_postmaster_us,
        postmaster_us,
        role_oid: replacement_role_oid,
        worker,
        original: &original,
        bundle: &bundle,
    };
    let register = |pins, tasks: &[PreviewSubmission<'_>], until| {
        register_retained_db_host_once(
            StartupAllowance::provisioned_once(),
            pins,
            tasks,
            &plan,
            &deadlines,
            until,
        )
    };
    let mut different = tasks[1].clone();
    different.inputs = blob_digest(b"substituted exact plan");
    let crossed_plan = [
        submissions[0],
        PreviewSubmission {
            invocation: &different,
            ..submissions[1]
        },
        submissions[2],
        submissions[3],
    ];
    assert!(matches!(
        register(
            pins(1, &socket, "next-worker"),
            &crossed_plan,
            now_deadline()
        ),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let mut wrong = pins(1, &socket, "next-worker");
    wrong.postmaster_us += 1;
    assert!(matches!(
        register(wrong, &submissions, now_deadline()),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    let mut wrong = pins(1, &socket, "next-worker");
    wrong.target.system_identifier += 1;
    assert!(matches!(
        register(wrong, &submissions, now_deadline()),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    let mut wrong = pins(1, &socket, "next-worker");
    wrong.target.database_oid += 1;
    assert!(matches!(
        register(wrong, &submissions, now_deadline()),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    let mut wrong = pins(1, &socket, "next-worker");
    wrong.role_oid = role_oid;
    assert!(matches!(
        register(wrong, &submissions, now_deadline()),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    let mut wrong = pins(1, &socket, "next-worker");
    let changed = result("same-bytes-new-version");
    let crossed = Completion {
        outcome: changed.outcome_digest(),
        ..original.clone()
    };
    wrong.original = &crossed;
    wrong.bundle = &changed;
    assert!(matches!(
        register(wrong, &submissions, now_deadline()),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let mut wrong = pins(1, &socket, "next-worker");
    let mut crossed = original.clone();
    crossed.fence.attempt = "not-the-original-attempt".into();
    wrong.original = &crossed;
    assert!(matches!(
        register(wrong, &submissions, now_deadline()),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        register(
            pins(3, &socket, "next-worker"),
            &submissions,
            now_deadline()
        ),
        Err(Error::Rejected(Rejection::Stale))
    ));
    let mut extended = pins(2, &socket, "next-worker");
    extended.target.task_cutoff_ms += 1;
    assert!(matches!(
        register(extended, &submissions, now_deadline()),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    assert!(matches!(
        register(
            pins(1, &socket, "next-worker"),
            &submissions,
            Instant::now()
        ),
        Err(Error::ControlUnacknowledged)
    ));
    assert_eq!(counts(&mut observer), (1, 4, 1, 1, 1));

    let selected = register(
        pins(1, &socket, "next-worker"),
        &submissions,
        now_deadline(),
    )
    .unwrap();
    assert_ne!(selected.worker, producer);
    assert_eq!(selected.invocation, tasks[1].id);
    assert_eq!(counts(&mut observer), (2, 4, 1, 1, 1));
    let next = work
        .claim(&selected.invocation, &selected.worker, 30_000)
        .unwrap()
        .unwrap();
    assert_eq!(
        next.predecessors,
        [PredecessorEvidence {
            task: "produce".into(),
            commit: original.commit.clone(),
            outcome: original.outcome.clone(),
        }]
    );
    assert!(matches!(
        register(
            pins(1, &socket, "wrong-fresh-worker"),
            &submissions,
            now_deadline()
        ),
        Err(Error::Rejected(Rejection::Stale))
    ));

    let relay_dir = SocketDir::new("retained-register");
    let (forwarded, listener) = relay_dir.named_listener(".s.PGSQL.5432");
    thread::scope(|scope| {
        let (held, wait_held) = mpsc::sync_channel(1);
        let (closed, wait_closed) = mpsc::sync_channel(1);
        let (release, wait_release) = mpsc::sync_channel(1);
        let relay =
            scope.spawn(|| hold_commit_ready(listener, &socket, 1, held, closed, wait_release));
        let start = Instant::now();
        assert!(matches!(
            register(
                pins(2, &forwarded, "lost-worker"),
                &submissions,
                start + ACK_BUDGET
            ),
            Err(Error::ControlUnacknowledged)
        ));
        assert!((ACK_BUDGET..Duration::from_secs(3)).contains(&start.elapsed()));
        wait_held.recv_timeout(IO_LIMIT).unwrap();
        assert!(wait_closed.recv_timeout(IO_LIMIT).unwrap());
        assert_eq!(counts(&mut observer), (3, 4, 2, 1, 1));
        // Independently inspect only. Even an erroneously reprovisioned start
        // cannot obtain a usable replacement ACK for the same logical worker.
        assert!(matches!(
            register(
                pins(2, &socket, "lost-worker"),
                &submissions,
                now_deadline()
            ),
            Err(Error::Rejected(Rejection::Conflict))
        ));
        release.send(()).unwrap();
        relay.join().unwrap();
    });
    assert_eq!(work.lookup(&original.commit).unwrap(), Some(receipt));
    assert_eq!(
        work.lookup_bundle(&original.commit).unwrap().unwrap(),
        bundle
    );
    assert_eq!(reader.calls.get(), 1);
    assert_eq!(counts(&mut observer), (3, 4, 2, 1, 1));
}
