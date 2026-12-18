use std::{sync::Barrier, thread, time::Duration};

#[cfg(target_os = "linux")]
use flow_model::preview_submission::PreviewSubmission;
use flow_model::{
    identity::blob_digest,
    native_task::{
        Admission, Cancellation, Completion, Deployment, Invocation, InvocationId, LossPolicy,
        OutcomeStatus, ReadyPage, Recovery, Rejection, TaskCommands,
    },
    ordinary_retry::RetryPolicy,
    protected_admission::{StableKey, WriteScope, WriteSet},
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::native_task::local_preview::{
    MAX_PLAN_TASKS, NAMESPACE, PreviewRerunError, READY_PAGE, RUN, TaskSnapshot, TaskState,
    failed_outcome, output_contract,
};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, Config, NoTls};

fn connect(url: &str) -> Client {
    let mut config: Config = url.parse().expect("local fixture config");
    config
        .connect_timeout(Duration::from_secs(5))
        .options("-c lock_timeout=3000 -c statement_timeout=10000");
    config.connect(NoTls).expect("local fixture connection")
}

fn call<T>(result: Result<T, Error>) -> T {
    match result {
        // These are public SQL/schema fixture data, not connection config.
        Err(Error::Database(err)) => panic!("fixture query failed: {:?}", err.as_db_error()),
        result => result.unwrap(),
    }
}

fn task(name: &str) -> Invocation {
    let revision = blob_digest(b"test local preview definition");
    Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.clone(),
            task: name.into(),
        },
        definition: revision,
        inputs: blob_digest(name.as_bytes()),
        output_contract: output_contract(),
        loss_policy: LossPolicy::Hold,
    }
}

fn succeed(store: &mut PostgresTasks, admitted: Admission, value: ReturnValue) -> ResultBundle {
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(value),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    call(store.complete_bundle(
        &Completion {
            commit: format!("local:{}", admitted.fence.attempt),
            fence: admitted.fence,
            status: OutcomeStatus::Succeeded,
            outcome: bundle.outcome_digest(),
        },
        &bundle,
    ));
    bundle
}

fn state<'a>(tasks: &'a [TaskSnapshot], name: &str) -> &'a TaskState {
    &tasks.iter().find(|task| task.name == name).unwrap().state
}

fn refuse_loss_policy_edit(admin: &mut Client, name: &str, retry_safe: bool) {
    let error = admin
        .execute(
            "UPDATE flow_native_v1.invocation SET retry_safe=$2 WHERE task=$1",
            &[&name, &retry_safe],
        )
        .unwrap_err();
    assert_eq!(error.code().map(|code| code.code()), Some("RF001"));
    let retained: bool = admin
        .query_one(
            "SELECT retry_safe FROM flow_native_v1.invocation WHERE task=$1",
            &[&name],
        )
        .unwrap()
        .get(0);
    assert_ne!(retained, retry_safe);
}

mod configured_placement;

#[cfg(all(target_os = "linux", feature = "unix-control"))]
#[test]
#[ignore = "probe for the installed live-source fixture, after activating the restored target"]
fn activated_copy_refuses_live_source_authority() {
    use flow_model::native_task::Fence;
    use flow_store_postgres::owned_control::{Acceptance, Control};
    use std::{path::Path, time::Instant};

    let target = std::env::var("RUSTFLOW_TEST_P21_TARGET").unwrap();
    let socket = std::env::var("RUSTFLOW_TEST_POSTGRES_SOCKET").unwrap();
    let socket = Path::new(&socket);
    let original: Fence =
        serde_json::from_str(&std::env::var("RUSTFLOW_TEST_P21_LIVE_FENCE").unwrap()).unwrap();
    let mut config: tokio_postgres::Config = target.parse().unwrap();
    config.ssl_mode(tokio_postgres::config::SslMode::Disable);
    let until = || Instant::now() + Duration::from_secs(5);

    let (fresh, active) = call(PostgresTasks::local_preview_recovery_status(&mut connect(
        &target,
    )));
    assert!(active);
    assert_eq!(fresh.namespace, original.deployment.namespace);
    assert_ne!(fresh.incarnation, original.deployment.incarnation);
    assert!(matches!(
        Control::attach(socket, &config, original.deployment.clone(), until()),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    let mut control = call(Control::attach(socket, &config, fresh.clone(), until()));
    let claim = control.claim_ordinary(
        &original.invocation,
        &original.worker_incarnation,
        1_000,
        until(),
    );
    assert!(
        matches!(claim, Err(Error::Rejected(Rejection::Stale))),
        "original worker claim: {claim:?}"
    );

    // The barred body returns None. Use the stock scalar envelope with its
    // original (unmodified) fence and commit identity.
    let bundle = ResultBundle::new(
        &fresh.namespace,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Null),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let late = Completion {
        commit: format!("local:{}", original.attempt),
        fence: original,
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    let reader = call(PostgresTasks::attach(connect(&target), fresh.clone()));
    assert_eq!(call(reader.lookup(&late.commit)), None);
    let mut writer = call(Acceptance::attach(socket, &config, fresh.clone(), until()));
    let retain = writer.complete_installed_inline(&late, Some(&bundle), until);
    assert!(
        matches!(retain, Err(Error::Rejected(Rejection::Invalid))),
        "original installed envelope: {retain:?}"
    );
    // The installed route rejects the envelope at retention. Separately
    // exercise the supported native final acceptance decision.
    let mut writer = call(Acceptance::attach(socket, &config, fresh.clone(), until()));
    let complete = writer.complete_preview_inline(&late, Some(&bundle), until());
    assert!(
        matches!(complete, Err(Error::Rejected(Rejection::Stale))),
        "original native completion: {complete:?}"
    );
    assert_eq!(call(reader.lookup(&late.commit)), None);
    println!(
        "Live source authority refused on active target: attach=Inactive claim=Stale \
         retain=Invalid complete=Stale; target={} fence={} commit={}",
        fresh.incarnation,
        serde_json::to_string(&late.fence).unwrap(),
        late.commit,
    );
}

#[cfg(all(target_os = "linux", feature = "unix-control"))]
#[test]
#[ignore = "probe for the installed restore-activation fixture, after activating a JSON cut"]
fn activated_object_copy_refuses_original_workers() {
    use flow_model::native_task::{Deployment, InvocationId};
    use flow_store_postgres::owned_control::Control;
    use std::{path::Path, time::Instant};

    let target = std::env::var("RUSTFLOW_TEST_P21_TARGET").unwrap();
    let socket = std::env::var("RUSTFLOW_TEST_POSTGRES_SOCKET").unwrap();
    let socket = Path::new(&socket);
    // The original deployment, its registered workers, and one queued task
    // that the activated copy has not yet dispatched.
    let original: Deployment =
        serde_json::from_str(&std::env::var("RUSTFLOW_TEST_P21_ORIGINAL").unwrap()).unwrap();
    let workers: Vec<String> =
        serde_json::from_str(&std::env::var("RUSTFLOW_TEST_P21_WORKERS").unwrap()).unwrap();
    let queued: InvocationId =
        serde_json::from_str(&std::env::var("RUSTFLOW_TEST_P21_QUEUED").unwrap()).unwrap();
    assert!(!workers.is_empty());
    let mut config: tokio_postgres::Config = target.parse().unwrap();
    config.ssl_mode(tokio_postgres::config::SslMode::Disable);
    let until = || Instant::now() + Duration::from_secs(5);

    let status = || {
        call(PostgresTasks::local_preview_recovery_status(&mut connect(
            &target,
        )))
    };
    let (fresh, active) = status();
    assert!(active);
    assert_eq!(fresh.namespace, original.namespace);
    assert_ne!(fresh.incarnation, original.incarnation);
    let before = {
        let reader = call(PostgresTasks::attach(connect(&target), fresh.clone()));
        call(reader.local_preview_snapshot())
    };
    assert!(matches!(
        Control::attach(socket, &config, original.clone(), until()),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    let mut control = call(Control::attach(socket, &config, fresh.clone(), until()));
    for worker in &workers {
        let claim = control.claim_ordinary(&queued, worker, 1_000, until());
        assert!(
            matches!(claim, Err(Error::Rejected(Rejection::Stale))),
            "original worker {worker} claim: {claim:?}"
        );
    }
    let reader = call(PostgresTasks::attach(connect(&target), fresh.clone()));
    assert!(call(reader.local_preview_snapshot()) == before);
    assert_eq!(status(), (fresh.clone(), true));
    println!(
        "Original workers refused on activated JSON copy: attach=Inactive claim=Stale; \
         original={} target={} workers={} queued={}",
        original.incarnation,
        fresh.incarnation,
        workers.len(),
        queued.task,
    );
}

#[cfg(all(target_os = "linux", feature = "unix-control"))]
#[test]
#[ignore = "probe for the installed live-backup fixture, before deliberate activation"]
fn restored_live_backup_refuses_original_authority() {
    use flow_model::native_task::Fence;
    use flow_store_postgres::owned_control::{Acceptance, Control};
    use std::{path::Path, time::Instant};

    let target = std::env::var("RUSTFLOW_TEST_P21_TARGET").unwrap();
    let socket = std::env::var("RUSTFLOW_TEST_POSTGRES_SOCKET").unwrap();
    let socket = Path::new(&socket);
    let original: Fence =
        serde_json::from_str(&std::env::var("RUSTFLOW_TEST_P21_LIVE_FENCE").unwrap()).unwrap();
    let mut config: tokio_postgres::Config = target.parse().unwrap();
    config.ssl_mode(tokio_postgres::config::SslMode::Disable);
    let until = || Instant::now() + Duration::from_secs(5);

    // The loaded backup carries the original identity and its stored active
    // flag, but it is not the database that installed that authority.
    let (copied, active) = call(PostgresTasks::local_preview_recovery_status(&mut connect(
        &target,
    )));
    assert!(
        !active,
        "a logically restored live backup reported active authority"
    );
    assert_eq!(copied, original.deployment);
    // Attach is a passive identity check; every command must refuse.
    let mut control = call(Control::attach(
        socket,
        &config,
        original.deployment.clone(),
        until(),
    ));
    let owned_claim = control.claim_ordinary(
        &original.invocation,
        &original.worker_incarnation,
        1_000,
        until(),
    );
    assert!(
        matches!(owned_claim, Err(Error::Rejected(Rejection::Inactive))),
        "original owned claim: {owned_claim:?}"
    );
    // A refused exchange retires its session; reattach for the next command.
    let mut control = call(Control::attach(
        socket,
        &config,
        original.deployment.clone(),
        until(),
    ));
    let owned_renew = control.renew(&original, 1_000, until());
    assert!(
        matches!(owned_renew, Err(Error::Rejected(Rejection::Inactive))),
        "original owned renewal: {owned_renew:?}"
    );
    let mut old = call(PostgresTasks::attach(
        connect(&target),
        original.deployment.clone(),
    ));
    let claim = old.claim(&original.invocation, &original.worker_incarnation, 1_000);
    assert!(
        matches!(claim, Err(Error::Rejected(Rejection::Inactive))),
        "original worker claim: {claim:?}"
    );
    let renew = old.renew(&original, 1_000);
    assert!(
        matches!(renew, Err(Error::Rejected(Rejection::Inactive))),
        "original renewal: {renew:?}"
    );
    let bundle = ResultBundle::new(
        &original.deployment.namespace,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Null),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let late = Completion {
        commit: format!("local:{}", original.attempt),
        fence: original,
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    let complete = old.complete_bundle(&late, &bundle);
    assert!(
        matches!(complete, Err(Error::Rejected(Rejection::Inactive))),
        "original completion: {complete:?}"
    );
    let mut writer = call(Acceptance::attach(
        socket,
        &config,
        late.fence.deployment.clone(),
        until(),
    ));
    let accepted = writer.complete_preview_inline(&late, Some(&bundle), until());
    assert!(
        matches!(accepted, Err(Error::Rejected(Rejection::Inactive))),
        "original owned acceptance: {accepted:?}"
    );
    let register = old.register_worker("survivor");
    assert!(
        matches!(register, Err(Error::Rejected(Rejection::Inactive))),
        "original registration: {register:?}"
    );
    assert_eq!(call(old.lookup(&late.commit)), None);
    println!(
        "Live backup authority refused on inactive restore: owned claim/renew/accept=Inactive \
         claim=Inactive renew=Inactive complete=Inactive register=Inactive; copy={} fence={} commit={}",
        copied.incarnation,
        serde_json::to_string(&late.fence).unwrap(),
        late.commit,
    );
}

#[cfg(all(target_os = "linux", feature = "unix-control"))]
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database and its Unix socket"]
fn retained_loss_policy_fences_expiry_and_exact_resume() {
    use flow_store_postgres::owned_control::{Control, PreviewSchedule};
    use std::{collections::BTreeMap, path::Path, time::Instant};

    let url = std::env::var("RUSTFLOW_TEST_POSTGRES_LOSS_POLICY").unwrap();
    let socket = std::env::var("RUSTFLOW_TEST_POSTGRES_SOCKET").unwrap();
    let mut config = url.parse::<tokio_postgres::Config>().unwrap();
    config.ssl_mode(tokio_postgres::config::SslMode::Disable);
    let mut admin = connect(&url);
    let hold = task("hold");
    let mut retry_safe = task("retry_safe");
    retry_safe.loss_policy = LossPolicy::RetrySafe;
    let deadlines = BTreeMap::new();
    let open = |hold: &Invocation, retry_safe: &Invocation, fresh| {
        let tasks = [hold, retry_safe].map(|invocation| PreviewSubmission {
            invocation,
            predecessors: &[],
            retry: None,
        });
        Control::open_scalar_preview(
            Path::new(&socket),
            &config,
            &tasks,
            None,
            PreviewSchedule {
                deadlines: &deadlines,
                checkpoint_root: None,
                terminal_rules: &Default::default(),
                once: &Default::default(),
            },
            fresh,
            Instant::now() + Duration::from_secs(5),
        )
    };
    let launcher = call(open(&hold, &retry_safe, true));
    let deployment = launcher.deployment().clone();
    let mut original = call(PostgresTasks::open_local_preview(connect(&url)));
    let first = call(original.register_worker("original"));
    let hold_fence = call(original.claim(&hold.id, &first, 60_000))
        .unwrap()
        .fence;
    let retry_fence = call(original.claim(&retry_safe.id, &first, 60_000))
        .unwrap()
        .fence;

    refuse_loss_policy_edit(&mut admin, "hold", true);
    refuse_loss_policy_edit(&mut admin, "retry_safe", false);
    admin
        .execute("UPDATE flow_native_v1.attempt SET deadline_ms=1", &[])
        .unwrap();
    drop(original);

    // Use the same revision and change only one claimed plan pin. Offline
    // inspection can use the protected row; resume still verifies the plan.
    let forged_hold = Invocation {
        loss_policy: LossPolicy::RetrySafe,
        ..hold.clone()
    };
    let forged_retry = Invocation {
        loss_policy: LossPolicy::Hold,
        ..retry_safe.clone()
    };
    for (asked_hold, asked_retry) in [(&forged_hold, &retry_safe), (&hold, &forged_retry)] {
        assert!(matches!(
            open(asked_hold, asked_retry, false),
            Err(Error::Rejected(Rejection::Conflict))
        ));
    }
    call(open(&hold, &retry_safe, false));
    let mut replacement = call(PostgresTasks::open_local_preview(connect(&url)));
    let expired = call(replacement.local_preview_snapshot());
    assert!(matches!(state(&expired, "hold"), TaskState::Held));
    assert!(matches!(state(&expired, "retry_safe"), TaskState::Queued));
    assert!(call(replacement.local_preview_has_work()));
    assert_eq!(call(replacement.recover_expired(&hold.id)), Recovery::Held);
    assert_eq!(
        call(replacement.recover_expired(&retry_safe.id)),
        Recovery::Ready
    );
    assert_eq!(
        call(replacement.ready(None, READY_PAGE)).ready,
        [retry_safe.id.clone()]
    );

    let next = call(replacement.register_worker("replacement"));
    assert!(call(replacement.claim(&hold.id, &next, 60_000)).is_none());
    let successor = call(replacement.claim(&retry_safe.id, &next, 60_000)).unwrap();
    assert_eq!(successor.fence.epoch, 2);
    assert_ne!(
        successor.fence.worker_incarnation,
        retry_fence.worker_incarnation
    );
    for fence in [hold_fence, retry_fence] {
        assert!(matches!(
            replacement.complete(&Completion {
                commit: format!("stale:{}", fence.attempt),
                fence,
                status: OutcomeStatus::Failed,
                outcome: failed_outcome(),
            }),
            Err(Error::Rejected(Rejection::Stale))
        ));
    }
    succeed(&mut replacement, successor, ReturnValue::Bool(false));
    let settled = call(replacement.local_preview_snapshot());
    assert!(matches!(state(&settled, "hold"), TaskState::Held));
    assert!(
        matches!(state(&settled, "retry_safe"), TaskState::Succeeded { worker, .. } if worker == &next)
    );
    assert!(!call(replacement.local_preview_has_work()));

    // The same trigger name and body in origin-only mode is insufficient.
    admin
        .batch_execute(
            "ALTER TABLE flow_native_v1.invocation ENABLE TRIGGER protect_invocation_loss_policy",
        )
        .unwrap();
    assert!(matches!(
        PostgresTasks::attach(connect(&url), deployment),
        Err(Error::UnsupportedFormat)
    ));
    assert!(matches!(
        PostgresTasks::inspect_local_preview(&mut admin),
        Err(Error::UnsupportedFormat)
    ));
    assert!(matches!(
        open(&hold, &retry_safe, false),
        Err(Error::UnsupportedFormat)
    ));
}

/// Round trips per owned exchange, measured on the wire client: each is one
/// network round trip, so at 50 ms RTT a 6-round-trip poll costs 300 ms.
/// The format is verified in full once per connection, again whenever the
/// catalog fingerprint changes, and a changed format is refused at once even
/// on a connection that verified it before.
#[cfg(all(target_os = "linux", feature = "unix-control"))]
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database and its Unix socket"]
fn owned_exchange_round_trips_and_format_reverification() {
    use flow_store_postgres::owned_control::{Acceptance, Control, PreviewSchedule};
    use std::{collections::BTreeMap, path::Path, time::Instant};

    // Regression ceilings for one steady-state exchange (cached statements and
    // a format already verified on this connection).
    const POLL: u64 = 14;
    // The final ordinary page also reads the declared once-only candidates.
    const READY: u64 = 5;
    const CLAIM: u64 = 16;
    const RENEW: u64 = 6;
    const COMPLETE: u64 = 33;
    // Connection startup is excluded: plan creation, plan verification and
    // owner attachment, each one transaction with first-use statements.
    const FRESH_PLAN: u64 = 31;
    const RESUME_PLAN: u64 = 34;
    const ATTACH: u64 = 14;

    let url = std::env::var("RUSTFLOW_TEST_POSTGRES_EXCHANGE").unwrap();
    let socket = std::env::var("RUSTFLOW_TEST_POSTGRES_SOCKET").unwrap();
    let socket = Path::new(&socket);
    let mut config = url.parse::<tokio_postgres::Config>().unwrap();
    config.ssl_mode(tokio_postgres::config::SslMode::Disable);
    let until = || Instant::now() + Duration::from_secs(5);
    let mut admin = connect(&url);
    let names = ["first", "second", "third"];
    let mut tasks = names.map(task);
    for invocation in &mut tasks {
        invocation.loss_policy = LossPolicy::RetrySafe;
    }
    let deadlines = BTreeMap::new();
    let submissions = tasks.each_ref().map(|invocation| PreviewSubmission {
        invocation,
        predecessors: &[],
        retry: None,
    });
    let open = |fresh| {
        call(Control::open_scalar_preview(
            socket,
            &config,
            &submissions,
            None,
            PreviewSchedule {
                deadlines: &deadlines,
                checkpoint_root: None,
                terminal_rules: &Default::default(),
                once: &Default::default(),
            },
            fresh,
            until(),
        ))
    };
    let launcher = open(true);
    let deployment = launcher.deployment().clone();
    let attach = || {
        call(Control::attach(
            socket,
            &config,
            deployment.clone(),
            until(),
        ))
    };
    let (mut commands, mut renewal, mut observer) = (attach(), attach(), attach());
    let resumed = open(false);
    eprintln!(
        "startup round trips after connection: fresh plan {}, resume verification {}, owner attach {}",
        launcher.round_trips().unwrap(),
        resumed.round_trips().unwrap(),
        commands.round_trips().unwrap(),
    );
    assert!(launcher.round_trips().unwrap() <= FRESH_PLAN);
    assert!(resumed.round_trips().unwrap() <= RESUME_PLAN);
    assert!(commands.round_trips().unwrap() <= ATTACH);
    let mut acceptance = call(Acceptance::attach(
        socket,
        &config,
        deployment.clone(),
        until(),
    ));
    fn measure<T>(control: &mut Control, exchange: impl FnOnce(&mut Control) -> T) -> (u64, T) {
        let before = control.round_trips().unwrap();
        let value = exchange(control);
        (control.round_trips().unwrap() - before, value)
    }

    let worker = call(commands.register_preview_worker("exchange-worker", until()));
    let (cold_poll, work) = measure(&mut commands, |c| c.preview_has_work(until()));
    assert!(call(work));
    let (poll, work) = measure(&mut commands, |c| c.preview_has_work(until()));
    assert!(call(work));
    // A poll that finds ordinary work skips the once-only candidates; prepare
    // that statement first so the page below is measured in steady state.
    call(commands.preview_ready(None, until()));
    let (ready, page) = measure(&mut commands, |c| c.preview_ready(None, until()));
    assert_eq!(call(page).ready.len(), names.len());
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Bool(false)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let completion_for = |admitted: &Admission| Completion {
        commit: format!("local:{}", admitted.fence.attempt),
        fence: admitted.fence.clone(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    // The first attempt prepares each owner's statements; measure the second.
    let mut steady = (0, 0, 0);
    for invocation in &tasks[..2] {
        let (claim, admitted) = measure(&mut commands, |c| {
            c.claim_ordinary(&invocation.id, &worker, 30_000, until())
        });
        let admitted = call(admitted).unwrap();
        let (renew, renewed) = measure(&mut renewal, |c| c.renew(&admitted.fence, 30_000, until()));
        assert!(call(renewed) >= admitted.lease_until_ms);
        let accepted = completion_for(&admitted);
        let before = acceptance.round_trips().unwrap();
        call(acceptance.complete_installed_inline(&accepted, Some(&bundle), until));
        steady = (claim, renew, acceptance.round_trips().unwrap() - before);
    }
    let (claim, renew, complete) = steady;
    eprintln!(
        "round trips: poll {poll} (first {cold_poll}), ready {ready}, claim {claim}, \
         renew {renew}, inline completion (two transactions) {complete}"
    );
    assert!(
        cold_poll > poll,
        "statements are not reused: {poll} {cold_poll}"
    );
    assert!(poll <= POLL, "poll {poll}");
    assert!(ready <= READY, "ready {ready}");
    assert!(claim <= CLAIM, "claim {claim}");
    assert!(renew <= RENEW, "renew {renew}");
    assert!(complete <= COMPLETE, "inline completion {complete}");

    // A changed format is refused on owners that verified the old one, before
    // any decision: a completion, a poll and a snapshot read.
    let third = call(commands.claim_ordinary(&tasks[2].id, &worker, 30_000, until())).unwrap();
    let mut prober = attach();
    call(prober.preview_has_work(until()));
    call(observer.preview_has_work(until()));
    let (steady, _) = measure(&mut observer, |c| call(c.preview_has_work(until())));
    let accepted = |admin: &mut Client| {
        admin
            .query_one("SELECT count(*) FROM flow_native_v1.acceptance", &[])
            .unwrap()
            .get::<_, i64>(0)
    };
    let retained = accepted(&mut admin);
    admin
        .batch_execute("ALTER TABLE flow_native_v1.attempt DISABLE TRIGGER keep_preview_completion")
        .unwrap();
    assert!(matches!(
        acceptance.complete_installed_inline(&completion_for(&third), Some(&bundle), until),
        Err(Error::UnsupportedFormat)
    ));
    assert!(matches!(
        commands.preview_has_work(until()),
        Err(Error::UnsupportedFormat)
    ));
    assert!(
        commands.round_trips().is_none(),
        "refusal retires the owner"
    );
    assert!(matches!(
        prober.preview_snapshot(until()),
        Err(Error::UnsupportedFormat)
    ));
    assert_eq!(accepted(&mut admin), retained);

    // The restored, equivalent format is verified in full again once on a
    // still-open owner, then reused.
    admin
        .batch_execute(
            "ALTER TABLE flow_native_v1.attempt ENABLE ALWAYS TRIGGER keep_preview_completion",
        )
        .unwrap();
    let (reverified, _) = measure(&mut observer, |c| call(c.preview_has_work(until())));
    let (again, _) = measure(&mut observer, |c| call(c.preview_has_work(until())));
    eprintln!(
        "format reverification: steady {steady}, changed catalog {reverified}, after {again}"
    );
    assert!(
        reverified > steady && again == steady,
        "{steady} {reverified} {again}"
    );
    assert_eq!(accepted(&mut admin), retained);
}

/// A cut taken while a checkpoint continuation waits deactivates, stages a
/// passive identity, validates and activates under a fresh incarnation. The
/// ended writer keeps its original fence as history; only a worker of the
/// new incarnation claims the continuation, once. An absolute cutoff keeps
/// the same waiting cut passive.
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn waiting_checkpoint_cut_activates_and_refences_its_continuation() {
    use std::collections::BTreeMap;

    const CHECKPOINT: &[u8] = br#"{"cursor":7}"#;
    let url = std::env::var("RUSTFLOW_TEST_POSTGRES_WAITING_CHECKPOINT").unwrap();
    let mut admin = connect(&url);
    let mut store = call(PostgresTasks::initialize_local_preview(connect(&url)));
    let old = store.deployment().clone();
    let [root, independent, child] = ["root", "independent", "child"].map(task);
    let keys = [root.id.task.clone()];
    let plan = [
        PreviewSubmission {
            invocation: &root,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &independent,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &child,
            predecessors: &keys,
            retry: None,
        },
    ];
    call(store.submit_local_preview_deferral_plan(&plan, &BTreeMap::new(), &root.id));
    let original = call(store.register_worker("original"));
    let writer = call(store.claim(&root.id, &original, 60_000))
        .unwrap()
        .fence;
    let side = call(store.claim(&independent.id, &original, 60_000)).unwrap();
    succeed(&mut store, side, ReturnValue::Bool(false));
    let ack = call(store.defer_ordinary_preview(&writer, 1_500, CHECKPOINT));
    assert_eq!(ack.writer, writer);

    // The waiting cut has status, fences and stages a passive identity.
    assert_eq!(
        call(PostgresTasks::local_preview_recovery_status(&mut admin)),
        (old.clone(), true)
    );
    assert_eq!(
        call(PostgresTasks::deactivate_local_preview(
            &mut admin,
            &old.incarnation
        )),
        old
    );
    let staged = call(PostgresTasks::stage_local_preview_copy(
        &mut admin,
        &old.incarnation,
        None,
    ));
    assert_ne!(staged.incarnation, old.incarnation);
    assert_eq!(
        call(PostgresTasks::validate_local_preview_restore(
            &mut admin,
            &staged.incarnation,
            None
        )),
        staged
    );
    assert!(
        PostgresTasks::activate_local_preview_restore(&mut admin, &old.incarnation, None).is_err()
    );
    let active = call(PostgresTasks::activate_local_preview_restore(
        &mut admin,
        &staged.incarnation,
        None,
    ));
    assert!(active != old && active != staged);
    assert!(matches!(
        store.claim_deferred_ordinary_preview(&root.id, &original, 60_000),
        Err(Error::Rejected(Rejection::Inactive))
    ));

    let mut copy = call(PostgresTasks::open_local_preview(connect(&url)));
    assert_eq!(copy.deployment(), &active);
    // The writer's own fence and the original worker are history only.
    assert!(matches!(
        copy.defer_ordinary_preview(&writer, 1_500, CHECKPOINT),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        copy.claim_deferred_ordinary_preview(&root.id, &original, 60_000),
        Err(Error::Rejected(Rejection::Stale))
    ));
    let fresh = call(copy.register_worker("fresh"));
    let stop = std::time::Instant::now() + Duration::from_secs(10);
    let (continued, bytes) = loop {
        if let Some(claimed) = call(copy.claim_deferred_ordinary_preview(&root.id, &fresh, 60_000))
        {
            break claimed;
        }
        assert!(std::time::Instant::now() < stop, "continuation never due");
        thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(bytes, CHECKPOINT);
    assert_eq!(continued.fence.epoch, 2);
    assert_eq!(continued.fence.deployment, active);
    assert_ne!(continued.fence.attempt, writer.attempt);
    succeed(&mut copy, continued, ReturnValue::Integer(42));
    assert!(call(copy.claim_deferred_ordinary_preview(&root.id, &fresh, 60_000)).is_none());
    let dependent = call(copy.claim(&child.id, &fresh, 60_000)).unwrap();
    succeed(&mut copy, dependent, ReturnValue::Bool(false));
    let attributed: Vec<(i64, String)> = admin
        .query(
            "SELECT a.epoch, w.deployment FROM flow_native_v1.attempt a
             JOIN flow_native_v1.worker w ON w.incarnation = a.worker
             WHERE a.task = 'root' ORDER BY a.epoch",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert_eq!(
        attributed,
        [
            (1, old.incarnation.clone()),
            (2, active.incarnation.clone())
        ]
    );

    // The settled multi-incarnation cut is fenced and activated again.
    assert_eq!(
        call(PostgresTasks::deactivate_local_preview(
            &mut admin,
            &active.incarnation
        )),
        active
    );
    assert_eq!(
        call(PostgresTasks::validate_local_preview_restore(
            &mut admin,
            &active.incarnation,
            None
        )),
        active
    );
    let again = call(PostgresTasks::activate_local_preview_restore(
        &mut admin,
        &active.incarnation,
        None,
    ));
    assert!(again != active && again != staged && again != old);
    let reopened = call(PostgresTasks::open_local_preview(connect(&url)));
    assert!(matches!(
        state(&call(reopened.local_preview_snapshot()), "root"),
        TaskState::Succeeded { .. }
    ));
    let attempts: i64 = admin
        .query_one("SELECT count(*) FROM flow_native_v1.attempt", &[])
        .unwrap()
        .get(0);
    assert_eq!(attempts, 4);

    // An absolute cutoff keeps a waiting cut passive.
    let url = std::env::var("RUSTFLOW_TEST_POSTGRES_WAITING_CHECKPOINT_CUTOFF").unwrap();
    let mut admin = connect(&url);
    let mut store = call(PostgresTasks::initialize_local_preview(connect(&url)));
    let old = store.deployment().clone();
    let cutoff: i64 = admin
        .query_one(
            "SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint + 60000",
            &[],
        )
        .unwrap()
        .get(0);
    call(store.submit_local_preview_deferral_plan(
        &plan,
        &BTreeMap::from([("root".into(), cutoff)]),
        &root.id,
    ));
    let worker = call(store.register_worker("original"));
    let writer = call(store.claim(&root.id, &worker, 60_000)).unwrap().fence;
    call(store.defer_ordinary_preview(&writer, 1_500, CHECKPOINT));
    call(PostgresTasks::deactivate_local_preview(
        &mut admin,
        &old.incarnation,
    ));
    call(PostgresTasks::validate_local_preview_restore(
        &mut admin,
        &old.incarnation,
        None,
    ));
    assert!(matches!(
        PostgresTasks::activate_local_preview_restore(&mut admin, &old.incarnation, None),
        Err(Error::UnsupportedFormat)
    ));
    assert_eq!(
        call(PostgresTasks::local_preview_recovery_status(&mut admin)),
        (old, false)
    );
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn cooperative_deferral_closed_cut_and_competing_continuations() {
    use std::collections::BTreeMap;

    const CHECKPOINT: &[u8] = br#"{"cursor":7}"#;
    let url = std::env::var("RUSTFLOW_TEST_POSTGRES_COOPERATIVE_DEFERRAL").unwrap();
    let mut admin = connect(&url);
    let mut first = call(PostgresTasks::initialize_local_preview(connect(&url)));
    let deployment = first.deployment().clone();
    let worker = call(first.register_worker("original"));
    let mut second = call(PostgresTasks::open_local_preview(connect(&url)));
    let other = call(second.register_worker("replacement"));
    let [root, independent, loss] = ["root", "independent", "loss"].map(task);
    let submissions = [&root, &independent, &loss].map(|invocation| PreviewSubmission {
        invocation,
        predecessors: &[],
        retry: None,
    });
    let cutoff: i64 = admin
        .query_one(
            "SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint + 15000",
            &[],
        )
        .unwrap()
        .get(0);
    call(first.submit_local_preview_deferral_plan(
        &submissions,
        &BTreeMap::from([("root".into(), cutoff)]),
        &root.id,
    ));
    assert!(first.verify_local_preview_plan(&submissions).is_err());
    let original = call(first.claim(&root.id, &worker, 60_000)).unwrap();
    assert_eq!(original.lease_until_ms, cutoff);
    let fence = original.fence;
    assert!(
        first
            .defer_ordinary_preview(&fence, 60_000, CHECKPOINT)
            .is_err()
    );
    assert!(
        first
            .defer_ordinary_preview(&fence, 1, br#"{"cursor": 7}"#)
            .is_err()
    );
    assert!(first.record_preview_retry(&fence).is_err());

    admin.batch_execute("ALTER TABLE flow_native_v1.invocation ADD CONSTRAINT fixture_no_end CHECK (state <> 'deferral_waiting')").unwrap();
    assert!(
        first
            .defer_ordinary_preview(&fence, 1500, CHECKPOINT)
            .is_err()
    );
    let count: i64 = admin
        .query_one("SELECT count(*) FROM flow_native_v1.ordinary_deferral", &[])
        .unwrap()
        .get(0);
    assert_eq!(count, 0);
    assert_eq!(call(first.renew(&fence, 60_000)), cutoff);
    admin
        .batch_execute("ALTER TABLE flow_native_v1.invocation DROP CONSTRAINT fixture_no_end")
        .unwrap();

    let ack = call(first.defer_ordinary_preview(&fence, 1500, CHECKPOINT));
    assert_eq!(ack.writer, fence);
    assert_eq!(
        ack,
        call(second.defer_ordinary_preview(&fence, 1500, CHECKPOINT))
    );
    assert!(
        second
            .defer_ordinary_preview(&fence, 1501, CHECKPOINT)
            .is_err()
    );
    assert!(matches!(
        first.renew(&fence, 60_000),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert!(
        first
            .complete(&Completion {
                fence: fence.clone(),
                commit: "late-first".into(),
                status: OutcomeStatus::Failed,
                outcome: failed_outcome(),
            })
            .is_err()
    );
    assert!(
        matches!(state(&call(second.local_preview_snapshot()), "root"),
        TaskState::Deferred { eligible_at_ms } if *eligible_at_ms == ack.eligible_at_ms)
    );
    assert!(call(second.claim_deferred_ordinary_preview(&root.id, &other, 60_000)).is_none());
    succeed(
        &mut second,
        call(first.claim(&independent.id, &worker, 60_000)).unwrap(),
        ReturnValue::Bool(false),
    );
    let lost = call(first.claim(&loss.id, &worker, 1)).unwrap().fence;
    thread::sleep(Duration::from_millis(10));
    assert_eq!(call(second.recover_expired(&loss.id)), Recovery::Held);
    assert!(call(second.claim(&loss.id, &other, 60_000)).is_none());
    assert!(second.defer_ordinary_preview(&lost, 1, CHECKPOINT).is_err());
    assert!(matches!(
        PostgresTasks::stage_restore(&mut admin, &deployment),
        Err(Error::UnsupportedFormat)
    ));

    // Simulate an unsupported torn cut in either direction. Deliberately
    // remove the schedule and opt-in from the invocation so only the one
    // surviving half can keep it off the otherwise ordinary ready path.
    let patch = |admin: &mut Client, statement: &str| {
        admin
            .batch_execute(&format!(
                "BEGIN;
             ALTER TABLE flow_native_v1.invocation DISABLE TRIGGER protect_checkpoint_root;
             ALTER TABLE flow_native_v1.attempt DISABLE TRIGGER protect_ended_deferral;
             ALTER TABLE flow_native_v1.ordinary_deferral DISABLE TRIGGER protect_checkpoint_bytes;
             {statement}
             ALTER TABLE flow_native_v1.ordinary_deferral ENABLE TRIGGER protect_checkpoint_bytes;
             ALTER TABLE flow_native_v1.attempt ENABLE TRIGGER protect_ended_deferral;
             ALTER TABLE flow_native_v1.invocation ENABLE TRIGGER protect_checkpoint_root;
             COMMIT;"
            ))
            .unwrap();
    };
    patch(
        &mut admin,
        "CREATE TEMP TABLE saved_checkpoint AS SELECT * FROM flow_native_v1.ordinary_deferral;
        DELETE FROM flow_native_v1.ordinary_deferral;
        UPDATE flow_native_v1.invocation SET checkpoint_v1=false, state='ready' WHERE task='root';",
    );
    let assert_cold_refused = |store: &mut PostgresTasks| {
        assert!(!call(store.ready(None, 64)).ready.contains(&root.id));
        assert!(call(store.claim(&root.id, &other, 60_000)).is_none());
        assert!(store.local_preview_snapshot().is_err());
    };
    assert_cold_refused(&mut second);
    patch(
        &mut admin,
        "INSERT INTO flow_native_v1.ordinary_deferral SELECT * FROM saved_checkpoint;
        UPDATE flow_native_v1.attempt SET state='held' WHERE task='root';",
    );
    assert_cold_refused(&mut second);
    patch(&mut admin, "UPDATE flow_native_v1.attempt SET state='deferred' WHERE task='root';
        UPDATE flow_native_v1.invocation SET checkpoint_v1=true, state='deferral_waiting' WHERE task='root';");
    let remaining: i64 = admin
        .query_one(
            "SELECT greatest(0, $1 - floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint)",
            &[&ack.eligible_at_ms],
        )
        .unwrap()
        .get(0);
    thread::sleep(Duration::from_millis(remaining as u64 + 5));
    assert_cold_refused_for_healthy_cut(&mut second, &root.id, &other);
    drop(first);
    let races = Barrier::new(2);
    let outcomes = thread::scope(|scope| {
        let compete = || {
            let mut store = call(PostgresTasks::open_local_preview(connect(&url)));
            let worker = call(store.register_worker("replacement"));
            races.wait();
            call(store.claim_deferred_ordinary_preview(&root.id, &worker, 60_000))
        };
        let one = scope.spawn(compete);
        let two = scope.spawn(compete);
        [one.join().unwrap(), two.join().unwrap()]
    });
    let mut winners = outcomes.into_iter().flatten();
    let (continued, bytes) = winners.next().expect("a committed continuation");
    assert!(winners.next().is_none());
    assert_eq!(bytes, CHECKPOINT);
    assert_eq!(continued.fence.epoch, 2);
    assert_ne!(continued.fence.worker_incarnation, fence.worker_incarnation);
    assert_eq!(continued.lease_until_ms, cutoff);
    assert_eq!(
        call(second.defer_ordinary_preview(&fence, 1500, CHECKPOINT)),
        ack
    );
    succeed(&mut second, continued, ReturnValue::Integer(42));
    assert!(call(second.claim_deferred_ordinary_preview(&root.id, &other, 60_000)).is_none());
    assert!(matches!(
        state(&call(second.local_preview_snapshot()), "root"),
        TaskState::Succeeded { .. }
    ));
    let unchanged: bool = admin
        .query_one(
            "SELECT (SELECT count(*) FROM flow_native_v1.attempt WHERE task='root')=2
           AND NOT EXISTS (SELECT 1 FROM flow_native_v1.attempt WHERE retry_recorded_ms IS NOT NULL)
           AND EXISTS (SELECT 1 FROM flow_native_v1.ordinary_deferral d
                       JOIN saved_checkpoint s ON to_jsonb(d)=to_jsonb(s))",
            &[],
        )
        .unwrap()
        .get(0);
    assert!(unchanged);
    admin
        .batch_execute(
            "ALTER TABLE flow_native_v1.ordinary_deferral DISABLE TRIGGER protect_checkpoint_bytes",
        )
        .unwrap();
    assert!(matches!(
        PostgresTasks::open_local_preview(connect(&url)),
        Err(Error::UnsupportedFormat)
    ));
}

fn assert_cold_refused_for_healthy_cut(
    store: &mut PostgresTasks,
    root: &InvocationId,
    worker: &str,
) {
    assert!(!call(store.ready(None, 64)).ready.contains(root));
    assert!(call(store.claim(root, worker, 60_000)).is_none());
}

#[cfg(all(target_os = "linux", feature = "unix-control"))]
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database and its Unix socket"]
fn scalar_cutoff_fences_native_completion_and_renewal() {
    use flow_store_postgres::owned_control::Control;
    use std::{collections::BTreeMap, path::Path, time::Instant};

    let url = std::env::var("RUSTFLOW_TEST_POSTGRES_SCALAR_CUTOFF").unwrap();
    let socket = std::env::var("RUSTFLOW_TEST_POSTGRES_SOCKET").unwrap();
    let mut config = url.parse::<tokio_postgres::Config>().unwrap();
    config.ssl_mode(tokio_postgres::config::SslMode::Disable);
    let mut admin = connect(&url);
    let database_now = "floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint";
    let cutoff: i64 = admin
        .query_one(&format!("SELECT {database_now} + 4000"), &[])
        .unwrap()
        .get(0);
    let [late, past, timely] = ["late", "past", "timely"].map(task);
    let tasks = [&late, &past, &timely].map(|invocation| PreviewSubmission {
        invocation,
        predecessors: &[],
        retry: None,
    });
    let cutoffs = BTreeMap::from([
        ("late".into(), cutoff),
        ("past".into(), 1),
        ("timely".into(), cutoff),
    ]);
    let launch = |deadlines, fresh| {
        Control::open_scalar_preview(
            Path::new(&socket),
            &config,
            &tasks,
            None,
            flow_store_postgres::owned_control::PreviewSchedule {
                deadlines,
                checkpoint_root: None,
                terminal_rules: &Default::default(),
                once: &Default::default(),
            },
            fresh,
            Instant::now() + Duration::from_secs(5),
        )
    };
    let launcher = call(launch(&cutoffs, true));
    let deployment = launcher.deployment().clone();
    let wrong = BTreeMap::from([
        ("late".into(), cutoff + 1),
        ("past".into(), 1),
        ("timely".into(), cutoff),
    ]);
    assert!(matches!(
        launch(&wrong, false),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    call(launch(&cutoffs, false));
    let mut store = call(PostgresTasks::attach(connect(&url), deployment));
    let worker = call(store.register_worker("worker"));
    let ready = call(store.ready(None, 64)).ready;
    assert_eq!(ready, [late.id.clone(), timely.id.clone()]);
    assert!(call(store.claim(&past.id, &worker, 10_000)).is_none());
    let late_claim = call(store.claim(&late.id, &worker, 2_000)).unwrap();
    assert!(late_claim.lease_until_ms < cutoff);
    assert_eq!(call(store.renew(&late_claim.fence, 10_000)), cutoff);
    let timely_claim = call(store.claim(&timely.id, &worker, 10_000)).unwrap();
    assert_eq!(timely_claim.lease_until_ms, cutoff);
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Bool(false)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let completion = |claim: Admission, commit: &str| Completion {
        fence: claim.fence,
        commit: commit.into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    let accepted = completion(timely_claim, "timely-commit");
    let receipt = call(store.complete_bundle(&accepted, &bundle));
    let rejected = completion(late_claim, "late-commit");
    admin
        .query_one(
            &format!("SELECT pg_sleep(greatest(0, $1::bigint + 20 - {database_now}) / 1000.0)"),
            &[&cutoff],
        )
        .unwrap();
    assert!(matches!(
        store.renew(&rejected.fence, 10_000),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        store.complete_bundle(&rejected, &bundle),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert_eq!(call(store.recover_expired(&late.id)), Recovery::Held);
    assert!(matches!(
        store.complete_bundle(&rejected, &bundle),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert!(call(store.lookup(&rejected.commit)).is_none());
    assert_eq!(call(store.complete_bundle(&accepted, &bundle)), receipt);
    let snapshot = call(store.local_preview_snapshot());
    assert!(matches!(
        state(&snapshot, "past"),
        TaskState::DeadlineExpired { deadline_at_ms: 1 }
    ));
    assert!(matches!(state(&snapshot, "late"), TaskState::Held));
    assert!(call(store.ready(None, 64)).ready.is_empty());
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database"]
fn local_preview_activation_preserves_retry_receipt_and_hold() {
    let url =
        &std::env::var("RUSTFLOW_TEST_POSTGRES_PREVIEW_RESTORE").expect("fresh fixture config");
    let mut admin = connect(url);
    let mut original = call(PostgresTasks::initialize_local_preview(connect(url)));
    let prior = original.deployment().clone();
    let expected = &prior.incarnation;
    let [done, unresolved, pending, retry] = ["done", "unresolved", "pending", "retry"].map(task);
    // An extended budget is pinned on a fresh plan; one beyond the bound is not.
    let extended = RetryPolicy {
        max_retries: 4,
        ..RetryPolicy::fixed(1)
    };
    assert!(matches!(
        original.submit_local_preview_plan(&[
            PreviewSubmission {
                invocation: &done,
                predecessors: &[],
                retry: None,
            },
            PreviewSubmission {
                invocation: &retry,
                predecessors: &[],
                retry: Some(extended),
            },
        ]),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    assert!(call(original.ready(None, 10)).ready.is_empty());
    call(
        original.submit_local_preview_plan(&[&done, &unresolved, &pending, &retry].map(
            |invocation| PreviewSubmission {
                invocation,
                predecessors: &[],
                retry: (invocation == &retry).then_some(RetryPolicy::fixed(1)),
            },
        )),
    );
    let worker = call(original.register_worker("original"));
    let completed = call(original.claim(&done.id, &worker, 60_000)).unwrap();
    let commit = format!("local:{}", completed.fence.attempt);
    succeed(&mut original, completed, ReturnValue::Bool(false));
    let receipt = call(original.lookup(&commit)).unwrap();
    let old = call(original.claim(&unresolved.id, &worker, 60_000))
        .unwrap()
        .fence;
    let audit = call(original.claim(&retry.id, &worker, 60_000))
        .unwrap()
        .fence;
    assert!(call(original.record_preview_retry(&audit)));
    let eligible = match state(&call(original.local_preview_snapshot()), "retry") {
        TaskState::RetryWaiting { eligible_at_ms } => *eligible_at_ms,
        _ => panic!("missing retry schedule"),
    };
    for command in [
        PostgresTasks::validate_local_preview_restore,
        PostgresTasks::activate_local_preview_restore,
    ] {
        assert!(matches!(
            command(&mut admin, expected, None),
            Err(Error::Rejected(Rejection::Conflict))
        ));
    }
    assert!(matches!(
        PostgresTasks::deactivate_local_preview(&mut admin, "wrong"),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    assert_eq!(
        call(PostgresTasks::deactivate_local_preview(
            &mut admin, expected
        )),
        prior
    );
    assert_eq!(
        call(PostgresTasks::local_preview_recovery_status(&mut admin)),
        (prior.clone(), false)
    );
    assert!(matches!(
        original.renew(&old, 60_000),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    admin
        .execute(
            "DELETE FROM flow_native_v1.outcome_outbox WHERE commit_id = $1",
            &[&commit],
        )
        .unwrap();
    assert!(matches!(
        PostgresTasks::activate_local_preview_restore(&mut admin, expected, None),
        Err(Error::Invariant)
    ));
    assert_eq!(
        call(PostgresTasks::local_preview_recovery_status(&mut admin)),
        (prior.clone(), false)
    );
    admin
        .execute(
            "INSERT INTO flow_native_v1.outcome_outbox (commit_id) VALUES ($1)",
            &[&commit],
        )
        .unwrap();
    // Retained rows alone are insufficient: a resumed copy also needs the
    // readiness, expiry and outcome paths for work that hasn't completed yet.
    let outbox_trigger: String = admin
        .query_one(
            "SELECT pg_get_triggerdef(oid) FROM pg_trigger
             WHERE tgrelid = 'flow_native_v1.acceptance'::regclass AND tgname = 'accepted_outbox'",
            &[],
        )
        .unwrap()
        .get(0);
    for (damage, repair) in [
        (
            "ALTER INDEX flow_native_v1.invocation_ready RENAME TO saved_ready;
             CREATE INDEX invocation_ready ON flow_native_v1.invocation (task)",
            "DROP INDEX flow_native_v1.invocation_ready;
             ALTER INDEX flow_native_v1.saved_ready RENAME TO invocation_ready",
        ),
        (
            "ALTER INDEX flow_native_v1.attempt_expiry RENAME TO saved_expiry",
            "ALTER INDEX flow_native_v1.saved_expiry RENAME TO attempt_expiry",
        ),
        (
            "ALTER INDEX flow_native_v1.outcome_pending RENAME TO saved_pending",
            "ALTER INDEX flow_native_v1.saved_pending RENAME TO outcome_pending",
        ),
        (
            "ALTER TABLE flow_native_v1.acceptance DISABLE TRIGGER accepted_outbox",
            "ALTER TABLE flow_native_v1.acceptance ENABLE TRIGGER accepted_outbox",
        ),
        (
            "DROP TRIGGER accepted_outbox ON flow_native_v1.acceptance",
            &outbox_trigger,
        ),
    ] {
        admin.batch_execute(damage).unwrap();
        assert!(matches!(
            PostgresTasks::inspect_local_preview(&mut admin),
            Err(Error::UnsupportedFormat)
        ));
        for command in [
            PostgresTasks::validate_local_preview_restore,
            PostgresTasks::activate_local_preview_restore,
        ] {
            assert!(matches!(
                command(&mut admin, expected, None),
                Err(Error::UnsupportedFormat)
            ));
        }
        admin.batch_execute(repair).unwrap();
        assert_eq!(
            call(PostgresTasks::local_preview_recovery_status(&mut admin)),
            (prior.clone(), false)
        );
    }
    assert_eq!(
        call(PostgresTasks::validate_local_preview_restore(
            &mut admin, expected, None
        )),
        prior
    );

    let barrier = Barrier::new(2);
    let [first, second] = thread::scope(|scope| {
        let activate = || {
            let mut admin = connect(url);
            barrier.wait();
            PostgresTasks::activate_local_preview_restore(&mut admin, expected, None)
        };
        let first = scope.spawn(activate);
        let second = scope.spawn(activate);
        [first.join().unwrap(), second.join().unwrap()]
    });
    let fresh = match (first, second) {
        (Ok(fresh), Err(Error::Rejected(Rejection::Inactive)))
        | (Err(Error::Rejected(Rejection::Inactive)), Ok(fresh)) => fresh,
        result => panic!("expected one activation, got {result:?}"),
    };
    assert_ne!(fresh, prior);
    assert_eq!(
        call(PostgresTasks::local_preview_recovery_status(&mut admin)),
        (fresh.clone(), true)
    );
    let mut resumed = call(PostgresTasks::open_local_preview(connect(url)));
    assert_eq!(call(resumed.lookup(&commit)), Some(receipt));
    assert!(matches!(
        original.lookup(&commit),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    let tasks = call(resumed.local_preview_snapshot());
    assert!(matches!(state(&tasks, "unresolved"), TaskState::Held));
    assert!(matches!(state(&tasks, "pending"), TaskState::Queued));
    assert!(
        matches!(state(&tasks, "retry"), TaskState::RetryWaiting { eligible_at_ms } if *eligible_at_ms == eligible)
    );
    assert!(matches!(
        resumed.renew(&old, 60_000),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        resumed.claim(&retry.id, &worker, 60_000),
        Err(Error::Rejected(Rejection::Stale))
    ));
    let worker = call(resumed.register_worker("resumed"));
    assert!(call(resumed.claim(&unresolved.id, &worker, 60_000)).is_none());
    let next = call(resumed.claim(&retry.id, &worker, 60_000)).unwrap();
    assert_eq!(next.fence.deployment, fresh);
    assert_eq!(next.fence.epoch, 2);
    let resumed_commit = format!("local:{}", next.fence.attempt);
    succeed(&mut resumed, next, ReturnValue::Null);
    assert!(
        admin
            .query_one(
                "SELECT pending FROM flow_native_v1.outcome_outbox WHERE commit_id = $1",
                &[&resumed_commit],
            )
            .unwrap()
            .get::<_, bool>(0)
    );
    assert!(matches!(
        state(&call(resumed.local_preview_snapshot()), "retry"),
        TaskState::Succeeded { .. }
    ));
}

#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database"]
fn local_preview_exact_reopen_and_retained_evidence() {
    let url = &std::env::var("RUSTFLOW_TEST_POSTGRES_PREVIEW").expect("fresh fixture config");
    let mut admin = connect(url);
    assert!(matches!(
        PostgresTasks::open_local_preview(connect(url)),
        Err(Error::UnsupportedFormat)
    ));

    // Competing fresh starts must not adopt the winner or change its identity.
    let barrier = Barrier::new(2);
    let [first, second] = thread::scope(|s| {
        let start = || {
            let client = connect(url);
            barrier.wait();
            PostgresTasks::initialize_local_preview(client)
        };
        let first = s.spawn(start);
        let second = s.spawn(start);
        [first.join().unwrap(), second.join().unwrap()]
    });
    let mut first = match (first, second) {
        (Ok(store), Err(_)) | (Err(_), Ok(store)) => store,
        _ => panic!("exactly one fresh initializer may succeed"),
    };
    assert_eq!(first.deployment().namespace, NAMESPACE);
    let is_v4: bool = admin.query_one(
        "SELECT $1::text ~ '^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$'",
        &[&first.deployment().incarnation],
    ).unwrap().get(0);
    assert!(is_v4);
    assert!(matches!(
        PostgresTasks::initialize_local_preview(connect(url)),
        Err(Error::UnsupportedFormat)
    ));

    let mut second = call(PostgresTasks::open_local_preview(connect(url)));
    assert_eq!(first.deployment(), second.deployment());
    assert!(!call(second.local_preview_has_work()));
    assert!(matches!(
        second.local_preview_snapshot(),
        Err(Error::Invariant)
    ));
    let one = call(first.register_worker("fixture-one"));
    let two = call(second.register_worker("fixture-two"));
    assert_ne!(one, two);
    let root = task("root");
    let dependent = task("dependent");
    let fail = task("fail");
    let blocked = task("blocked");
    let lost = task("lost");
    for invocation in [&root, &fail, &lost] {
        call(first.submit(invocation));
    }
    call(first.submit_after(&dependent, None, std::slice::from_ref(&root.id.task)));
    call(first.submit_after(&blocked, None, std::slice::from_ref(&fail.id.task)));
    let mut read = connect(url);
    read.batch_execute("SET default_transaction_read_only = on")
        .unwrap();
    let read = call(PostgresTasks::open_local_preview(read));
    assert!(call(read.local_preview_has_work()));
    assert!(call(second.claim(&dependent.id, &two, 60000)).is_none());
    let admitted = call(first.claim(&root.id, &one, 60000)).unwrap();
    assert!(call(second.claim(&root.id, &two, 60000)).is_none());
    let root_bundle = succeed(&mut first, admitted, ReturnValue::Bool(false));
    let admitted = call(second.claim(&dependent.id, &two, 60000)).unwrap();
    assert_eq!(admitted.predecessors.len(), 1);
    assert_eq!(admitted.predecessors[0].task, "root");
    assert_eq!(
        admitted.predecessors[0].outcome,
        root_bundle.outcome_digest()
    );
    let dependent_bundle = succeed(&mut second, admitted, ReturnValue::Null);
    let admitted = call(first.claim(&fail.id, &one, 60000)).unwrap();
    call(first.complete(&Completion {
        commit: format!("local:{}", admitted.fence.attempt),
        fence: admitted.fence,
        status: OutcomeStatus::Failed,
        outcome: failed_outcome(),
    }));
    call(second.claim(&lost.id, &two, 60000)).unwrap();
    assert!(call(read.local_preview_has_work()));
    assert!(matches!(
        state(&call(read.local_preview_snapshot()), "lost"),
        TaskState::InFlight
    ));
    refuse_loss_policy_edit(&mut admin, "lost", true);

    // Model expiry between the runner's recovery scan and exit check without
    // depending on the wall clock or scheduler to hit the window.
    assert!(call(first.expired(READY_PAGE)).is_empty());
    admin
        .execute(
            "UPDATE flow_native_v1.attempt SET deadline_ms = 1 WHERE task = 'lost'",
            &[],
        )
        .unwrap();
    drop(second);
    assert!(call(read.local_preview_has_work()));
    assert!(matches!(
        state(&call(read.local_preview_snapshot()), "lost"),
        TaskState::Held
    ));
    let retained_state: String = admin
        .query_one(
            "SELECT state FROM flow_native_v1.attempt WHERE task = 'lost'",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(retained_state, "active");
    assert_eq!(call(first.expired(READY_PAGE)), vec![lost.id.clone()]);
    assert_eq!(call(first.recover_expired(&lost.id)), Recovery::Held);
    assert!(call(first.claim(&lost.id, &one, 60_000)).is_none());
    assert!(!call(read.local_preview_has_work()));
    drop(first);

    // A source-free read uses MVCC: even a row-level writer lock neither
    // blocks inspection nor permits it to change or grant work.
    let mut lock = admin.transaction().unwrap();
    lock.query_one("SELECT 1 FROM flow_native_v1.deployment FOR UPDATE", &[])
        .unwrap();
    lock.query_one(
        "SELECT 1 FROM flow_native_v1.invocation WHERE task = 'root' FOR UPDATE",
        &[],
    )
    .unwrap();
    let rows = call(read.local_preview_snapshot());
    lock.rollback().unwrap();
    assert_eq!(rows.len(), 5);
    for (name, owner, expected) in [
        ("root", &one, root_bundle),
        ("dependent", &two, dependent_bundle),
    ] {
        let TaskState::Succeeded { worker, bundle } = state(&rows, name) else {
            panic!("missing accepted {name}")
        };
        assert_eq!(worker, owner);
        assert_eq!(bundle.canonical_bytes(), expected.canonical_bytes());
    }
    assert!(
        matches!(state(&rows, "fail"), TaskState::Failed {worker, resource: None} if worker == &one)
    );
    assert!(matches!(state(&rows, "blocked"), TaskState::Queued));
    assert!(matches!(state(&rows, "lost"), TaskState::Held));

    // A completed epoch-one invocation is compatible with either authored
    // policy. Refuse rewriting that authority instead of guessing its
    // original value from the accepted attempt or from absent task source.
    refuse_loss_policy_edit(&mut admin, "root", true);
    assert!(matches!(
        state(&call(read.local_preview_snapshot()), "root"),
        TaskState::Succeeded { worker, .. } if worker == &one
    ));
    assert!(!call(read.local_preview_has_work()));

    let failure = failed_outcome();
    for (damage, repair, value) in [
        (
            "UPDATE flow_native_v1.invocation SET inputs = 'not-a-pin' WHERE task = 'root'",
            "UPDATE flow_native_v1.invocation SET inputs = $1 WHERE task = 'root'",
            Some(root.inputs.as_str()),
        ),
        (
            "UPDATE flow_native_v1.invocation SET definition = inputs WHERE task = 'root'",
            "UPDATE flow_native_v1.invocation SET definition = revision WHERE task = 'root'",
            None,
        ),
        (
            "UPDATE flow_native_v1.attempt SET dispatch_gate = 'authorized' WHERE task = 'root'",
            "UPDATE flow_native_v1.attempt SET dispatch_gate = NULL WHERE task = 'root'",
            None,
        ),
        (
            "UPDATE flow_native_v1.acceptance SET bundle = bundle || decode('20','hex') WHERE task = 'root'",
            "UPDATE flow_native_v1.acceptance SET bundle = substring(bundle FOR octet_length(bundle)-1) WHERE task = 'root'",
            None,
        ),
        (
            "UPDATE flow_native_v1.acceptance SET outcome = repeat('a', 64) WHERE task = 'fail'",
            "UPDATE flow_native_v1.acceptance SET outcome = $1 WHERE task = 'fail'",
            Some(failure.as_str()),
        ),
    ] {
        admin.execute(damage, &[]).unwrap();
        assert!(
            matches!(read.local_preview_snapshot(), Err(Error::Invariant)),
            "{damage}"
        );
        assert!(
            matches!(read.local_preview_has_work(), Err(Error::Invariant)),
            "{damage}"
        );
        if let Some(value) = value {
            admin.execute(repair, &[&value]).unwrap();
        } else {
            admin.execute(repair, &[]).unwrap();
        }
        assert!(!call(read.local_preview_has_work()));
    }

    // Past the whole-plan ceiling, a source-free read refuses rather than
    // truncating. One submitted row is copied in bulk past the ceiling.
    let mut writer = call(PostgresTasks::open_local_preview(connect(url)));
    call(writer.submit(&task("extra_0")));
    // The bulk copy runs every row trigger; lift the fixture's timeout.
    admin.batch_execute("SET statement_timeout = 0").unwrap();
    admin
        .execute(
            "INSERT INTO flow_native_v1.invocation
             SELECT (jsonb_populate_record(NULL::flow_native_v1.invocation,
                     to_jsonb(i) || jsonb_build_object('task', 'bulk_' || g))).*
             FROM flow_native_v1.invocation i, pg_catalog.generate_series(1, $1) g
             WHERE i.task = 'extra_0'",
            &[&i32::try_from(MAX_PLAN_TASKS).unwrap()],
        )
        .unwrap();
    assert!(matches!(
        read.local_preview_snapshot(),
        Err(Error::Invariant)
    ));

    admin.batch_execute(
        "INSERT INTO flow_native_v1.deployment_incarnation (id) VALUES ('unexpected-incarnation');
         UPDATE flow_native_v1.deployment SET incarnation = 'unexpected-incarnation';",
    ).unwrap();
    assert!(matches!(
        read.local_preview_snapshot(),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    assert!(matches!(
        PostgresTasks::open_local_preview(connect(url)),
        Err(Error::UnsupportedFormat)
    ));
}

#[cfg(unix)]
mod atomic_plan {
    use super::*;
    use flow_model::preview_submission::PreviewSubmission;
    use postgres::error::SqlState;
    use std::time::Instant;

    fn fixture(var: &str) -> (String, Client, PostgresTasks) {
        let url = std::env::var(var).expect("fresh Unix PostgreSQL fixture config");
        let mut admin = connect(&url);
        assert!(admin
            .query_one("SELECT inet_server_addr() IS NULL AND current_setting('server_version_num')::int >= 160000", &[])
            .unwrap().get::<_, bool>(0));
        let store = call(PostgresTasks::initialize_local_preview(connect(&url)));
        (url, admin, store)
    }

    fn entry<'a>(invocation: &'a Invocation, predecessors: &'a [String]) -> PreviewSubmission<'a> {
        PreviewSubmission {
            invocation,
            predecessors,
            retry: None,
        }
    }

    #[test]
    #[ignore = "requires a dedicated fresh disposable Unix PostgreSQL 16+ database"]
    fn rerun_selection_expands_without_resetting_source() {
        let (url, _, mut store) = fixture("RUSTFLOW_TEST_POSTGRES_PREVIEW_RERUN_SELECTION");
        let [root, broken, child, leaf, lost] =
            ["root", "broken", "child", "leaf", "lost"].map(task);
        let plan = [
            entry(&root, &[]),
            entry(&broken, std::slice::from_ref(&root.id.task)),
            entry(&child, std::slice::from_ref(&broken.id.task)),
            entry(&leaf, std::slice::from_ref(&child.id.task)),
            entry(&lost, &[]),
        ];
        call(store.submit_local_preview_plan(&plan));
        let worker = call(store.register_worker("fixture-source"));
        let root_claim = call(store.claim(&root.id, &worker, 60_000)).unwrap();
        let root_commit = format!("local:{}", root_claim.fence.attempt);
        let root_bundle = succeed(&mut store, root_claim, ReturnValue::Bool(false));
        let failed = call(store.claim(&broken.id, &worker, 60_000)).unwrap();
        let failed_commit = format!("local:{}", failed.fence.attempt);
        call(store.complete(&Completion {
            commit: failed_commit.clone(),
            fence: failed.fence,
            status: OutcomeStatus::Failed,
            outcome: failed_outcome(),
        }));
        call(store.claim(&lost.id, &worker, 60_000)).unwrap();
        assert_eq!(
            call(store.cancel_local_preview_task("lost")),
            Cancellation::HeldForRecovery
        );

        let mut client = connect(&url);
        client
            .batch_execute("SET default_transaction_read_only = on")
            .unwrap();
        let reader = call(PostgresTasks::open_local_preview(client));
        assert!(matches!(
            reader.verify_local_preview_linked_resume(&root.id.revision),
            Err(Error::Rejected(Rejection::Conflict))
        ));
        let broken_only = std::slice::from_ref(&broken.id.task);
        let exact = call(reader.prepare_local_preview_rerun(&plan, broken_only));
        assert_eq!(
            exact,
            call(reader.prepare_local_preview_rerun_with_selection(
                &plan,
                broken_only,
                false,
                false
            ))
        );
        assert_eq!(exact.tasks.len(), 1);
        let pin = &exact.tasks[0].retained["root"];
        assert_eq!(pin.commit, root_commit);
        assert_eq!(pin.outcome, root_bundle.outcome_digest());
        assert_eq!(pin.value, serde_json::Value::Bool(false));

        let downstream = call(reader.prepare_local_preview_rerun_with_selection(
            &plan,
            broken_only,
            true,
            false,
        ));
        let leaf_only = std::slice::from_ref(&leaf.id.task);
        let upstream =
            call(reader.prepare_local_preview_rerun_with_selection(&plan, leaf_only, false, true));
        assert_eq!(downstream, upstream);
        assert_eq!(
            upstream
                .tasks
                .iter()
                .map(|task| task.name.as_str())
                .collect::<Vec<_>>(),
            ["broken", "child", "leaf"]
        );
        assert_eq!(upstream.tasks[0].retained["root"], *pin);
        assert_eq!(upstream.tasks[2].predecessors, ["child"]);
        assert!(matches!(
            reader.prepare_local_preview_rerun(&plan, leaf_only),
            Err(Error::PreviewSelection(PreviewRerunError::MissingSuccess(task))) if task == "child"
        ));
        assert!(matches!(
            reader.prepare_local_preview_rerun_with_selection(
                &plan,
                std::slice::from_ref(&lost.id.task),
                true,
                true,
            ),
            Err(Error::PreviewSelection(PreviewRerunError::Uncertain(task))) if task == "lost"
        ));
        assert!(matches!(
            reader.prepare_local_preview_rerun_with_selection(&plan[..4], broken_only, true, true),
            Err(Error::PreviewSelection(PreviewRerunError::Mismatch))
        ));
        let source = call(reader.local_preview_snapshot());
        assert!(matches!(
            state(&source, "root"),
            TaskState::Succeeded { .. }
        ));
        assert!(matches!(state(&source, "broken"), TaskState::Failed { .. }));
        assert!(matches!(state(&source, "child"), TaskState::Queued));
        assert!(matches!(state(&source, "leaf"), TaskState::Queued));
        assert!(matches!(state(&source, "lost"), TaskState::Held));
        assert!(call(reader.lookup(&failed_commit)).is_some());
        assert_eq!(
            call(reader.lookup_bundle(&root_commit))
                .unwrap()
                .canonical_bytes(),
            root_bundle.canonical_bytes()
        );
    }

    #[test]
    #[ignore = "requires a dedicated fresh disposable Unix PostgreSQL 16+ database"]
    fn rollback_late_insert() {
        let (url, mut admin, mut store) = fixture("RUSTFLOW_TEST_POSTGRES_PREVIEW_PLAN_ROLLBACK");
        let root = task("root");
        let child = task("child");
        let retry = Some(RetryPolicy::fixed(25));
        let parents = std::slice::from_ref(&root.id.task);
        let plan = [
            entry(&root, &[]),
            PreviewSubmission {
                retry,
                ..entry(&child, parents)
            },
        ];

        let mut wrong = root.clone();
        wrong.output_contract = blob_digest(b"not the preview contract");
        assert!(matches!(
            store.submit_local_preview_plan(&[entry(&wrong, &[])]),
            Err(Error::Rejected(Rejection::Invalid))
        ));
        admin
            .batch_execute("UPDATE flow_native_v1.deployment SET active = false")
            .unwrap();
        assert!(matches!(
            store.submit_local_preview_plan(&plan),
            Err(Error::Rejected(Rejection::Inactive))
        ));
        let policy = flow_store_postgres::PolicySnapshot {
            tasks: plan
                .iter()
                .map(|task| task.invocation.id.task.clone())
                .collect(),
            ..Default::default()
        }
        .encode_for_activation()
        .unwrap();
        admin
            .batch_execute("UPDATE flow_native_v1.deployment SET active = true")
            .unwrap();
        admin
            .execute(
                "INSERT INTO flow_native_v1.placement_policy VALUES (1, $1)",
                &[&policy],
            )
            .unwrap();
        // A revision without the installed marker is an invalid preview head.
        admin
            .batch_execute("UPDATE flow_native_v1.placement_head SET revision = 1")
            .unwrap();
        assert!(matches!(
            store.submit_local_preview_plan(&plan),
            Err(Error::Invariant)
        ));
        // A valid installed placement head also excludes ordinary submission.
        admin
            .batch_execute("UPDATE flow_native_v1.placement_head SET installed_preview = true")
            .unwrap();
        assert!(matches!(
            store.submit_local_preview_plan(&plan),
            Err(Error::Rejected(Rejection::Conflict))
        ));
        let reader = call(PostgresTasks::open_local_preview(connect(&url)));
        assert!(
            admin
                .query_one(
                    "SELECT NOT EXISTS (SELECT 1 FROM flow_native_v1.invocation)
                    AND NOT EXISTS (SELECT 1 FROM flow_native_v1.worker)
                    AND NOT EXISTS (SELECT 1 FROM flow_native_v1.attempt)
                    AND EXISTS (SELECT 1 FROM flow_native_v1.placement_head
                                WHERE singleton AND installed_preview AND revision=1)
                    AND (SELECT count(*) FROM flow_native_v1.placement_policy)=1
                    AND EXISTS (SELECT 1 FROM flow_native_v1.placement_policy
                                WHERE revision=1 AND snapshot=$1)",
                    &[&policy],
                )
                .unwrap()
                .get::<_, bool>(0)
        );
        admin
            .batch_execute(
                "UPDATE flow_native_v1.placement_head SET revision = NULL, installed_preview = false;
             DELETE FROM flow_native_v1.placement_policy",
            )
            .unwrap();
        assert_empty(&reader, &mut admin);

        // A fixture-only trigger proves that a preceding row was inserted and
        // visible to this transaction before rejecting the final insert.
        admin.batch_execute(
            "CREATE FUNCTION flow_native_v1.fixture_fail_last() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
               IF NOT EXISTS (SELECT 1 FROM flow_native_v1.invocation
                 WHERE (run, revision, task) = (NEW.run, NEW.revision, 'root') AND state = 'ready') THEN
                 RAISE EXCEPTION 'fixture root was not inserted';
               END IF;
               RAISE EXCEPTION 'fixture late insert failure' USING ERRCODE = '23514';
             END $$;
             CREATE TRIGGER fixture_fail_last BEFORE INSERT ON flow_native_v1.invocation
             FOR EACH ROW WHEN (NEW.task = 'child') EXECUTE FUNCTION flow_native_v1.fixture_fail_last()",
        ).unwrap();
        let Err(Error::Database(error)) = store.submit_local_preview_plan(&plan) else {
            panic!("expected fixture error on the final insert");
        };
        assert_eq!(error.code(), Some(&SqlState::CHECK_VIOLATION));
        assert_eq!(
            error.as_db_error().unwrap().message(),
            "fixture late insert failure"
        );
        assert_empty(&reader, &mut admin);

        admin
            .batch_execute("DROP TRIGGER fixture_fail_last ON flow_native_v1.invocation")
            .unwrap();
        call(store.submit_local_preview_plan(&plan));
        assert_eq!(call(reader.ready(None, 64)).ready, vec![root.id.clone()]);
        let graph = call(reader.local_preview_snapshot());
        assert_eq!(graph.len(), 2);
        assert_eq!(
            graph
                .iter()
                .find(|row| row.name == "child")
                .unwrap()
                .predecessors,
            parents
        );
        call(reader.verify_preview_retry(&root, &[], None));
        call(reader.verify_preview_retry(&child, parents, retry));
        assert!(matches!(
            store.submit_local_preview_plan(&plan),
            Err(Error::Rejected(Rejection::Conflict))
        ));
    }

    fn backend_pid(client: &mut Client) -> i32 {
        client
            .query_one("SELECT pg_backend_pid()", &[])
            .unwrap()
            .get(0)
    }

    fn assert_empty(reader: &PostgresTasks, admin: &mut Client) {
        assert_eq!(
            admin
                .query_one("SELECT count(*) FROM flow_native_v1.invocation", &[])
                .unwrap()
                .get::<_, i64>(0),
            0
        );
        // The preview observer rejects an empty graph; ready discovery still
        // succeeds and returns no tasks.
        assert!(matches!(
            reader.local_preview_snapshot(),
            Err(Error::Invariant)
        ));
        assert!(!call(reader.local_preview_has_work()));
        assert!(call(reader.ready(None, 64)).ready.is_empty());
    }

    fn wait_for_blocker(admin: &mut Client, waiter: i32, blocker: i32) {
        let until = Instant::now() + Duration::from_secs(2);
        loop {
            let waiting: bool = admin
                .query_one(
                    "SELECT $2 = ANY(pg_blocking_pids($1))",
                    &[&waiter, &blocker],
                )
                .unwrap()
                .get(0);
            if waiting {
                return;
            }
            assert!(Instant::now() < until, "expected a blocked fixture session");
            thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    #[ignore = "requires a dedicated fresh disposable Unix PostgreSQL 16+ database"]
    fn competing_initial_plans_and_read_visibility() {
        let (url, mut admin, _) = fixture("RUSTFLOW_TEST_POSTGRES_PREVIEW_PLAN_RACE");
        let admin_pid = backend_pid(&mut admin);
        let mut first = connect(&url);
        let first_pid = backend_pid(&mut first);
        let mut first = call(PostgresTasks::open_local_preview(first));
        let mut second = connect(&url);
        let second_pid = backend_pid(&mut second);
        let mut second = call(PostgresTasks::open_local_preview(second));
        let mut third = connect(&url);
        let third_pid = backend_pid(&mut third);
        let mut third = call(PostgresTasks::open_local_preview(third));

        let root = task("root");
        let child = task("child");
        let disjoint = task("disjoint");
        let mut different_revision = task("root");
        different_revision.id.revision = blob_digest(b"competing definition");
        different_revision
            .definition
            .clone_from(&different_revision.id.revision);

        admin.batch_execute(
            "SELECT pg_advisory_lock(321587);
             CREATE FUNCTION flow_native_v1.fixture_pause_last() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
               PERFORM pg_advisory_xact_lock(321587);
               RETURN NEW;
             END $$;
             CREATE TRIGGER fixture_pause_last BEFORE INSERT ON flow_native_v1.invocation
             FOR EACH ROW WHEN (NEW.task = 'child') EXECUTE FUNCTION flow_native_v1.fixture_pause_last()",
        ).unwrap();
        let mut reader = connect(&url);
        reader
            .batch_execute("SET default_transaction_read_only = on")
            .unwrap();
        let reader = call(PostgresTasks::open_local_preview(reader));
        thread::scope(|scope| {
            let plan = [
                entry(&root, &[]),
                entry(&child, std::slice::from_ref(&root.id.task)),
            ];
            let winner = scope.spawn(move || first.submit_local_preview_plan(&plan));
            wait_for_blocker(&mut admin, first_pid, admin_pid);
            let loser_disjoint =
                scope.spawn(move || second.submit_local_preview_plan(&[entry(&disjoint, &[])]));
            let loser_revision = scope
                .spawn(move || third.submit_local_preview_plan(&[entry(&different_revision, &[])]));
            wait_for_blocker(&mut admin, second_pid, first_pid);
            wait_for_blocker(&mut admin, third_pid, first_pid);

            assert_empty(&reader, &mut admin);
            admin
                .batch_execute("SELECT pg_advisory_unlock(321587)")
                .unwrap();
            call(winner.join().unwrap());
            for loser in [loser_disjoint, loser_revision] {
                assert!(matches!(
                    loser.join().unwrap(),
                    Err(Error::Rejected(Rejection::Conflict))
                ));
            }
        });
        let graph = call(reader.local_preview_snapshot());
        assert_eq!(
            graph
                .iter()
                .map(|row| row.name.as_str())
                .collect::<Vec<_>>(),
            ["child", "root"]
        );
        assert!(matches!(state(&graph, "child"), TaskState::Queued));
        assert_eq!(call(reader.ready(None, 64)).ready, [root.id]);
    }
}

#[test]
#[ignore = "requires a second dedicated fresh disposable PostgreSQL 16+ database"]
fn local_preview_refuses_existing_native_namespace_without_repurposing() {
    let url = &std::env::var("RUSTFLOW_TEST_POSTGRES_PREVIEW_OTHER")
        .expect("second fresh fixture config");
    let mut admin = connect(url);
    // Even matching namespace and native schema are not proof of preview initialization.
    let other = Deployment {
        namespace: NAMESPACE.into(),
        incarnation: "general-native".into(),
    };
    call(PostgresTasks::initialize(&mut admin, &other));
    assert!(matches!(
        PostgresTasks::initialize_local_preview(connect(url)),
        Err(Error::UnsupportedFormat)
    ));
    assert!(matches!(
        PostgresTasks::open_local_preview(connect(url)),
        Err(Error::UnsupportedFormat)
    ));
    let mut native = call(PostgresTasks::attach(connect(url), other.clone()));
    assert_eq!(native.deployment(), &other);
    let target = task("target");
    call(native.submit(&target));
    assert!(matches!(
        native.cancel_local_preview_task("target"),
        Err(Error::UnsupportedFormat)
    ));
    assert_eq!(call(native.ready(None, 64)).ready, vec![target.id]);
    assert!(matches!(
        native.submit_preview_retry(&task("new"), &[], Some(RetryPolicy::fixed(1))),
        Err(Error::UnsupportedFormat)
    ));
    assert!(matches!(
        native.submit_local_preview_plan(&[flow_model::preview_submission::PreviewSubmission {
            invocation: &task("new"),
            predecessors: &[],
            retry: None,
        }]),
        Err(Error::UnsupportedFormat)
    ));
    let no_marker: bool = admin
        .query_one(
            "SELECT to_regclass('flow_native_v1.local_preview_v1') IS NULL",
            &[],
        )
        .unwrap()
        .get(0);
    assert!(no_marker);
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL 16+ database on a Unix socket"]
fn local_preview_named_cancellation_arbitrates_and_reopens() {
    let url =
        &std::env::var("RUSTFLOW_TEST_POSTGRES_PREVIEW_CANCEL").expect("fresh cancel fixture");
    let mut admin = connect(url);
    assert!(
        admin
            .query_one("SELECT inet_server_addr() IS NULL", &[])
            .unwrap()
            .get::<_, bool>(0)
    );
    let mut worker_store = call(PostgresTasks::initialize_local_preview(connect(url)));
    let mut operator = call(PostgresTasks::open_local_preview(connect(url)));
    let worker = call(worker_store.register_worker("cancellation-worker"));
    let queued = task("queued");
    let also_queued = task("queued_other");
    let blocked = task("blocked");
    let child = task("child");
    let active = task("active");
    let racing = task("racing");
    let accepted = task("accepted");
    for item in [&queued, &also_queued, &active, &racing, &accepted] {
        call(worker_store.submit(item));
    }
    for item in [&blocked, &child] {
        call(worker_store.submit_after(item, None, std::slice::from_ref(&queued.id.task)));
    }

    for name in ["absent", "queue", "Queued"] {
        assert_eq!(
            call(operator.cancel_local_preview_task(name)),
            Cancellation::NotFound
        );
    }
    for name in ["queued", "queued", "blocked"] {
        assert_eq!(
            call(operator.cancel_local_preview_task(name)),
            Cancellation::CancelledBeforeDispatch
        );
    }
    for item in [&queued, &blocked, &child] {
        assert!(call(worker_store.claim(&item.id, &worker, 60_000)).is_none());
    }
    let independent = call(worker_store.claim(&also_queued.id, &worker, 60_000)).unwrap();
    succeed(&mut worker_store, independent, ReturnValue::Null);

    let completion = |admitted: Admission| Completion {
        commit: format!("local:{}", admitted.fence.attempt),
        fence: admitted.fence,
        status: OutcomeStatus::Failed,
        outcome: failed_outcome(),
    };
    let late = completion(call(worker_store.claim(&active.id, &worker, 60_000)).unwrap());
    assert_eq!(
        call(operator.cancel_local_preview_task("active")),
        Cancellation::HeldForRecovery
    );
    assert!(matches!(
        worker_store.complete(&late),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        worker_store.renew(&late.fence, 60_000),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert!(call(worker_store.lookup(&late.commit)).is_none());
    assert!(call(worker_store.claim(&active.id, &worker, 60_000)).is_none());
    assert_eq!(
        call(worker_store.recover_expired(&active.id)),
        Recovery::Held
    );

    let already = completion(call(worker_store.claim(&accepted.id, &worker, 60_000)).unwrap());
    let kept = call(worker_store.complete(&already));
    assert_eq!(
        call(operator.cancel_local_preview_task("accepted")),
        Cancellation::AlreadyAccepted
    );
    assert_eq!(call(operator.lookup(&already.commit)), Some(kept));

    let race_result = completion(call(worker_store.claim(&racing.id, &worker, 60_000)).unwrap());
    let barrier = Barrier::new(2);
    let (cancel, receipt) = thread::scope(|scope| {
        let complete = scope.spawn(|| {
            barrier.wait();
            worker_store.complete(&race_result)
        });
        barrier.wait();
        let cancel = call(operator.cancel_local_preview_task("racing"));
        (cancel, complete.join().unwrap())
    });
    match (cancel, receipt) {
        (Cancellation::AlreadyAccepted, Ok(receipt)) => {
            assert_eq!(call(operator.lookup(&race_result.commit)), Some(receipt));
        }
        (Cancellation::HeldForRecovery, Err(Error::Rejected(Rejection::Stale))) => {
            assert!(call(operator.lookup(&race_result.commit)).is_none());
        }
        _ => panic!("cancellation and completion must have one native winner"),
    }

    drop(operator);
    drop(worker_store);
    let mut read = connect(url);
    read.batch_execute("SET default_transaction_read_only = on")
        .unwrap();
    let reader = call(PostgresTasks::open_local_preview(read));
    let tasks = call(reader.local_preview_snapshot());
    assert!(matches!(state(&tasks, "queued"), TaskState::Cancelled));
    assert!(matches!(state(&tasks, "blocked"), TaskState::Cancelled));
    assert!(matches!(state(&tasks, "child"), TaskState::Queued));
    assert!(matches!(
        state(&tasks, "queued_other"),
        TaskState::Succeeded { .. }
    ));
    assert!(matches!(state(&tasks, "active"), TaskState::Held));
    assert!(matches!(
        state(&tasks, "accepted"),
        TaskState::Failed { .. }
    ));
    assert!(!call(reader.local_preview_has_work()));

    let mut waiting = connect(url);
    let pid: i32 = waiting
        .query_one("SELECT pg_backend_pid()", &[])
        .unwrap()
        .get(0);
    let mut waiting = call(PostgresTasks::open_local_preview(waiting));
    let mut lock = admin.transaction().unwrap();
    lock.query_one(
        "SELECT 1 FROM flow_native_v1.invocation WHERE task = 'child' FOR UPDATE",
        &[],
    )
    .unwrap();
    thread::scope(|scope| {
        let cancel = scope.spawn(|| waiting.cancel_local_preview_task("child"));
        let start = std::time::Instant::now();
        while !lock
            .query_one("SELECT cardinality(pg_blocking_pids($1)) > 0", &[&pid])
            .unwrap()
            .get::<_, bool>(0)
        {
            assert!(start.elapsed() < Duration::from_secs(2));
            thread::sleep(Duration::from_millis(10));
        }
        lock.execute(
            "UPDATE flow_native_v1.invocation SET definition = inputs WHERE task = 'child'",
            &[],
        )
        .unwrap();
        lock.commit().unwrap();
        assert!(matches!(cancel.join().unwrap(), Err(Error::Invariant)));
    });
    admin
        .execute(
            "UPDATE flow_native_v1.invocation SET definition = revision WHERE task = 'child'",
            &[],
        )
        .unwrap();
    assert!(matches!(
        state(&call(reader.local_preview_snapshot()), "child"),
        TaskState::Queued
    ));

    // A protected invocation cannot be cancelled through the ordinary preview,
    // even with the exact name, deployment marker and otherwise valid pins.
    let protected = task("protected");
    let mut operator = call(PostgresTasks::open_local_preview(connect(url)));
    let writes = WriteSet::new(
        StableKey::new(NAMESPACE).unwrap(),
        &[WriteScope::Asset {
            asset: StableKey::new("protected-asset").unwrap(),
            partition: None,
        }],
    )
    .unwrap();
    call(operator.submit_gated_once(&protected, &writes));
    assert!(matches!(
        operator.cancel_local_preview_task("protected"),
        Err(Error::Invariant)
    ));
    let state: String = admin
        .query_one(
            "SELECT state FROM flow_native_v1.invocation WHERE task = 'protected'",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(state, "ready");
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL 16+ database"]
fn ordinary_retry_exact_restart_fences_and_restore() {
    let url = &std::env::var("RUSTFLOW_TEST_POSTGRES_PREVIEW_RETRY").expect("fresh retry fixture");
    let mut admin = connect(url);
    let mut first = call(PostgresTasks::initialize_local_preview(connect(url)));
    let one = call(first.register_worker("fixture-one"));
    let root = task("root");
    let target = task("target");
    let child = task("child");
    let dependencies = std::slice::from_ref(&root.id.task);
    let policy = Some(RetryPolicy::fixed(2_000));
    for delay_ms in [0, 60_001, u32::MAX] {
        assert!(matches!(
            first.submit_preview_retry(&target, &[], Some(RetryPolicy::fixed(delay_ms))),
            Err(Error::Rejected(Rejection::Invalid))
        ));
    }
    let mut unsafe_task = task("unsafe");
    unsafe_task.loss_policy = LossPolicy::RetrySafe;
    assert!(matches!(
        first.submit_preview_retry(&unsafe_task, &[], policy),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    assert!(matches!(
        first.submit_preview_retry(&target, dependencies, policy),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    call(first.submit_preview_retry(&root, &[], None));
    call(first.submit_preview_retry(&target, dependencies, policy));
    call(first.submit_preview_retry(&child, std::slice::from_ref(&target.id.task), None));
    call(first.submit_preview_retry(&target, dependencies, policy));
    assert!(matches!(
        first.submit_after(&target, None, dependencies),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        first.submit_preview_retry(&root, &[], policy),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(call(first.claim(&target.id, &one, 60_000)).is_none());
    let admitted = call(first.claim(&root.id, &one, 60_000)).unwrap();
    assert!(!call(first.record_preview_retry(&admitted.fence)));
    let root_bundle = succeed(&mut first, admitted, ReturnValue::Bool(false));
    let admitted = call(first.claim(&target.id, &one, 60_000)).unwrap();
    let failed = Completion {
        commit: format!("local:{}", admitted.fence.attempt),
        fence: admitted.fence.clone(),
        status: OutcomeStatus::Failed,
        outcome: failed_outcome(),
    };
    assert!(matches!(
        first.complete(&Completion {
            outcome: blob_digest(b"wrong failure"),
            ..failed.clone()
        }),
        Err(Error::Rejected(Rejection::Conflict))
    ));

    let record_together = Barrier::new(2);
    thread::scope(|scope| {
        let record = || {
            let mut store = call(PostgresTasks::open_local_preview(connect(url)));
            record_together.wait();
            assert!(call(store.record_preview_retry(&admitted.fence)));
        };
        let peer = scope.spawn(record);
        record();
        peer.join().unwrap();
    });
    assert!(call(first.lookup(&failed.commit)).is_none());
    assert!(
        !admin
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM flow_native_v1.outcome_outbox WHERE commit_id = $1)",
                &[&failed.commit],
            )
            .unwrap()
            .get::<_, bool>(0)
    );
    assert!(matches!(
        first.complete(&failed),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        first.renew(&admitted.fence, 60_000),
        Err(Error::Rejected(Rejection::Stale))
    ));
    let mut fake = admitted.fence.clone();
    fake.worker_incarnation = "wrong-worker".into();
    assert!(matches!(
        first.record_preview_retry(&fake),
        Err(Error::Rejected(Rejection::Stale))
    ));
    drop(first);

    let mut reader = connect(url);
    reader
        .batch_execute("SET default_transaction_read_only = on")
        .unwrap();
    let reader = call(PostgresTasks::open_local_preview(reader));
    let mut second = call(PostgresTasks::open_local_preview(connect(url)));
    let two = call(second.register_worker("fixture-two"));
    let mut writer_lock = admin.transaction().unwrap();
    writer_lock
        .query_one(
            "SELECT 1 FROM flow_native_v1.invocation WHERE task = 'target' FOR UPDATE",
            &[],
        )
        .unwrap();
    call(reader.verify_preview_retry(&target, dependencies, policy));
    assert!(matches!(
        reader.verify_preview_retry(&target, &[], policy),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        reader.verify_preview_retry(&target, dependencies, Some(RetryPolicy::fixed(2_001))),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        reader.verify_preview_retry(&target, dependencies, None),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let mut changed = target.clone();
    changed.inputs = blob_digest(b"different inputs");
    assert!(matches!(
        reader.verify_preview_retry(&changed, dependencies, policy),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        reader.verify_preview_retry(&task("missing"), &[], policy),
        Err(Error::Rejected(Rejection::Stale))
    ));
    writer_lock.rollback().unwrap();
    let tasks = call(reader.local_preview_snapshot());
    let TaskState::RetryWaiting { eligible_at_ms } = state(&tasks, "target") else {
        panic!("scheduled retry must be reported while waiting");
    };
    assert!(!call(reader.local_preview_has_work()));
    assert!(call(reader.ready(None, 64)).ready.is_empty());
    assert!(call(second.claim(&target.id, &two, 60_000)).is_none());
    assert!(call(second.claim(&child.id, &two, 60_000)).is_none());
    assert_eq!(
        call(second.recover_expired(&target.id)),
        Recovery::NotExpired
    );
    let blocked = call(reader.ready(None, 1));
    assert_eq!(
        blocked,
        ReadyPage {
            ready: vec![],
            scanned: 1,
            next: Some(child.id.clone()),
        }
    );
    let waiting = call(reader.ready(blocked.next.as_ref(), 1));
    assert_eq!(
        waiting,
        ReadyPage {
            ready: vec![],
            scanned: 1,
            next: Some(target.id.clone()),
        }
    );
    let scheduled = admin.query_one(
        "SELECT retry_recorded_ms, retry_eligible_ms FROM flow_native_v1.attempt WHERE task = 'target'",
        &[],
    ).unwrap();
    assert_eq!(scheduled.get::<_, i64>(1), *eligible_at_ms);
    assert_eq!(
        scheduled.get::<_, i64>(1) - scheduled.get::<_, i64>(0),
        2_000
    );
    let now: i64 = admin
        .query_one(
            "SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint",
            &[],
        )
        .unwrap()
        .get(0);
    drop(reader);
    // No actor emits a hint when the recorded database time comes due.
    thread::sleep(Duration::from_millis(
        (eligible_at_ms - now).max(0) as u64 + 10,
    ));
    let reader = call(PostgresTasks::open_local_preview(connect(url)));
    assert!(
        matches!(state(&call(reader.local_preview_snapshot()), "target"), TaskState::RetryWaiting { eligible_at_ms: at } if at == eligible_at_ms)
    );
    assert_eq!(
        call(reader.ready(waiting.next.as_ref(), 1)),
        ReadyPage {
            ready: vec![],
            scanned: 0,
            next: None
        }
    );
    let fresh = call(reader.ready(None, 2));
    assert_eq!(
        fresh,
        ReadyPage {
            ready: vec![target.id.clone()],
            scanned: 2,
            next: Some(target.id.clone()),
        }
    );
    let discovered = &fresh.ready[0];

    let race = Barrier::new(2);
    let [a, b] = thread::scope(|scope| {
        let mut peer = call(PostgresTasks::open_local_preview(connect(url)));
        let worker = call(peer.register_worker("fixture-competitor"));
        let a = scope.spawn(|| {
            race.wait();
            call(second.claim(discovered, &two, 60_000))
        });
        race.wait();
        let b = call(peer.claim(discovered, &worker, 60_000));
        [a.join().unwrap(), b]
    });
    let retry = match (a, b) {
        (Some(admission), None) | (None, Some(admission)) => admission,
        _ => panic!("exactly one second attempt must claim"),
    };
    assert_eq!(retry.fence.epoch, 2);
    assert_ne!(retry.fence.attempt, admitted.fence.attempt);
    assert_eq!(retry.invocation, admitted.invocation);
    assert_eq!(retry.predecessors, admitted.predecessors);
    assert_eq!(retry.predecessors[0].outcome, root_bundle.outcome_digest());
    assert_eq!(
        call(reader.lookup_bundle(&retry.predecessors[0].commit))
            .unwrap()
            .canonical_bytes(),
        root_bundle.canonical_bytes()
    );
    let target_bundle = succeed(&mut second, retry, ReturnValue::Null);
    assert!(call(second.record_preview_retry(&admitted.fence)));
    assert!(call(second.lookup(&failed.commit)).is_none());
    assert_eq!(call(second.ready(None, 64)).ready, vec![child.id]);
    let tasks = call(reader.local_preview_snapshot());
    assert!(
        matches!(state(&tasks, "target"), TaskState::Succeeded {bundle, ..} if bundle.canonical_bytes() == target_bundle.canonical_bytes())
    );

    let exhausted = task("exhausted");
    call(second.submit_preview_retry(&exhausted, &[], Some(RetryPolicy::fixed(1))));
    let f1 = call(second.claim(&exhausted.id, &two, 60_000))
        .unwrap()
        .fence;
    assert!(call(second.record_preview_retry(&f1)));
    thread::sleep(Duration::from_millis(10));
    let f2 = call(second.claim(&exhausted.id, &two, 60_000))
        .unwrap()
        .fence;
    assert!(!call(second.record_preview_retry(&f2)));
    let terminal = Completion {
        commit: format!("local:{}", f2.attempt),
        fence: f2,
        status: OutcomeStatus::Failed,
        outcome: failed_outcome(),
    };
    call(second.complete(&terminal));
    assert_eq!(
        call(second.lookup(&terminal.commit)).unwrap().completion,
        terminal
    );
    assert!(call(second.record_preview_retry(&f1)));
    assert!(matches!(
        second.record_preview_retry(&terminal.fence),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert!(call(second.claim(&exhausted.id, &two, 60_000)).is_none());

    let nonretryable = task("nonretryable");
    call(second.submit_preview_retry(&nonretryable, &[], policy));
    let first_failure = call(second.claim(&nonretryable.id, &two, 60_000))
        .unwrap()
        .fence;
    call(second.complete(&Completion {
        commit: format!("local:{}", first_failure.attempt),
        fence: first_failure,
        status: OutcomeStatus::Failed,
        outcome: failed_outcome(),
    }));
    assert!(matches!(
        state(&call(reader.local_preview_snapshot()), "nonretryable"),
        TaskState::Failed { .. }
    ));
    assert!(call(second.claim(&nonretryable.id, &two, 60_000)).is_none());

    let cancelled = task("cancelled");
    let restore = task("restore");
    for item in [&cancelled, &restore] {
        call(second.submit_preview_retry(item, &[], Some(RetryPolicy::fixed(60_000))));
    }
    let cancel_fence = call(second.claim(&cancelled.id, &two, 60_000))
        .unwrap()
        .fence;
    assert!(call(second.record_preview_retry(&cancel_fence)));
    let retry_evidence = |admin: &mut Client| {
        let row = admin.query_one(
            "SELECT id, state, retry_recorded_ms, retry_eligible_ms FROM flow_native_v1.attempt WHERE task = 'cancelled'",
            &[],
        ).unwrap();
        (
            row.get::<_, String>(0),
            row.get::<_, String>(1),
            row.get::<_, i64>(2),
            row.get::<_, i64>(3),
        )
    };
    let evidence = retry_evidence(&mut admin);
    assert_eq!(
        call(second.cancel_local_preview_task("cancelled")),
        Cancellation::HeldForRecovery
    );
    assert!(call(second.record_preview_retry(&cancel_fence)));
    assert_eq!(retry_evidence(&mut admin), evidence);
    assert!(call(second.claim(&cancelled.id, &two, 60_000)).is_none());
    assert!(matches!(
        state(&call(reader.local_preview_snapshot()), "cancelled"),
        TaskState::Held
    ));
    let restore_fence = call(second.claim(&restore.id, &two, 60_000)).unwrap().fence;
    assert!(call(second.record_preview_retry(&restore_fence)));

    retry_refuses_lease_lost_during_lock(url, &mut second, &mut admin, &two);

    // The fixture database itself is disposable and quarantined. Restore
    // must reject audit drift and must not activate a retained queued retry.
    let copied = second.deployment().clone();
    call(PostgresTasks::stage_restore(&mut admin, &copied));
    admin.execute("UPDATE flow_native_v1.attempt SET retry_eligible_ms = retry_eligible_ms + 1 WHERE task = 'restore'", &[]).unwrap();
    assert!(matches!(
        PostgresTasks::validate_restore(&mut admin, &copied),
        Err(Error::Invariant)
    ));
    admin.execute("UPDATE flow_native_v1.attempt SET retry_eligible_ms = retry_eligible_ms - 1 WHERE task = 'restore'", &[]).unwrap();
    call(PostgresTasks::validate_restore(&mut admin, &copied));
    let fresh = Deployment {
        namespace: copied.namespace.clone(),
        incarnation: "fresh-copy".into(),
    };
    call(PostgresTasks::activate_restore(&mut admin, &copied, &fresh));
    let mut attached = call(PostgresTasks::attach(connect(url), fresh.clone()));
    let new = call(attached.register_worker("restored-worker"));
    assert!(call(attached.claim(&restore.id, &new, 60_000)).is_none());
    assert!(matches!(
        attached.record_preview_retry(&restore_fence),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert_eq!(call(attached.recover_expired(&restore.id)), Recovery::Held);
    assert!(matches!(
        PostgresTasks::open_local_preview(connect(url)),
        Err(Error::UnsupportedFormat)
    ));
    admin.batch_execute("ALTER TABLE flow_native_v1.invocation RENAME CONSTRAINT invocation_state_v4 TO invocation_state_v3").unwrap();
    assert!(matches!(
        PostgresTasks::attach(connect(url), fresh),
        Err(Error::UnsupportedFormat)
    ));
}

/// An extended classified-retry budget with exponential backoff, as on SQLite:
/// attempt `n` spends retry ordinal `n`, each delay doubles, the budget ends
/// in a terminal failure, and success on a later epoch feeds its dependent.
#[test]
#[ignore = "requires a fresh disposable PostgreSQL 16+ database"]
fn extended_retry_spends_pinned_budget_with_backoff() {
    use flow_model::ordinary_retry::RetryBackoff;
    let url = &std::env::var("RUSTFLOW_TEST_POSTGRES_PREVIEW_EXTENDED_RETRY")
        .expect("fresh extended retry fixture");
    let mut admin = connect(url);
    let mut store = call(PostgresTasks::initialize_local_preview(connect(url)));
    let exhaust = task("exhaust");
    let flaky = task("flaky");
    let tail = task("tail");
    let backoff = RetryPolicy {
        delay_ms: 40,
        max_retries: 2,
        backoff: RetryBackoff::Exponential,
    };
    let budget = RetryPolicy {
        max_retries: 3,
        ..RetryPolicy::fixed(30)
    };
    let tail_parents = [flaky.id.task.clone()];
    let plan = [
        PreviewSubmission {
            invocation: &exhaust,
            predecessors: &[],
            retry: Some(backoff),
        },
        PreviewSubmission {
            invocation: &flaky,
            predecessors: &[],
            retry: Some(budget),
        },
        PreviewSubmission {
            invocation: &tail,
            predecessors: &tail_parents,
            retry: None,
        },
    ];
    // The per-task route keeps only the fixed one-retry policy.
    assert!(matches!(
        store.submit_preview_retry(&task("single"), &[], Some(backoff)),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    call(store.submit_local_preview_plan(&plan));
    call(store.verify_local_preview_plan(&plan));
    let mut edited = plan;
    edited[0].retry = Some(RetryPolicy {
        backoff: RetryBackoff::Fixed,
        ..backoff
    });
    assert!(matches!(
        store.verify_local_preview_plan(&edited),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let worker = call(store.register_worker("extended"));
    let audit = |admin: &mut Client, task: &str| -> Vec<(i64, String, i64)> {
        admin
            .query(
                "SELECT epoch, state, coalesce(retry_eligible_ms - retry_recorded_ms, 0)
                 FROM flow_native_v1.attempt WHERE task = $1 ORDER BY epoch",
                &[&task],
            )
            .unwrap()
            .iter()
            .map(|row| (row.get(0), row.get(1), row.get(2)))
            .collect()
    };
    let mut fences = Vec::new();
    for (ordinal, delay) in [(1, 40), (2, 80)] {
        let fence = call(store.claim(&exhaust.id, &worker, 60_000))
            .unwrap()
            .fence;
        assert_eq!(fence.epoch, ordinal);
        assert!(call(store.record_preview_retry(&fence)));
        let eligible = match state(&call(store.local_preview_snapshot()), "exhaust") {
            TaskState::RetryWaiting { eligible_at_ms } => *eligible_at_ms,
            _ => panic!("expected a waiting retry"),
        };
        // Early discovery and claim cannot spend the delay.
        assert!(call(store.claim(&exhaust.id, &worker, 60_000)).is_none());
        assert_eq!(audit(&mut admin, "exhaust").last().unwrap().2, delay);
        let now: i64 = admin
            .query_one(
                "SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint",
                &[],
            )
            .unwrap()
            .get(0);
        thread::sleep(Duration::from_millis((eligible - now + 5).max(0) as u64));
        fences.push(fence);
    }
    let last = call(store.claim(&exhaust.id, &worker, 60_000))
        .unwrap()
        .fence;
    assert_eq!(last.epoch, 3);
    // The budget is spent: the classified failure is terminal.
    assert!(!call(store.record_preview_retry(&last)));
    let terminal = Completion {
        commit: format!("local:{}", last.attempt),
        fence: last.clone(),
        status: OutcomeStatus::Failed,
        outcome: failed_outcome(),
    };
    call(store.complete(&terminal));
    assert!(matches!(
        state(&call(store.local_preview_snapshot()), "exhaust"),
        TaskState::Failed { .. }
    ));
    assert_eq!(
        audit(&mut admin, "exhaust"),
        vec![
            (1, "retry_scheduled".into(), 40),
            (2, "retry_scheduled".into(), 80),
            (3, "complete".into(), 0),
        ]
    );
    // Exact historical replay acknowledges each audit; it is not dispatch.
    for fence in &fences {
        assert!(call(store.record_preview_retry(fence)));
    }
    assert!(matches!(
        store.record_preview_retry(&last),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert!(call(store.claim(&exhaust.id, &worker, 60_000)).is_none());

    // Success on a later epoch feeds the strict dependent exactly once.
    let first = call(store.claim(&flaky.id, &worker, 60_000)).unwrap().fence;
    assert!(call(store.record_preview_retry(&first)));
    thread::sleep(Duration::from_millis(40));
    let second = call(store.claim(&flaky.id, &worker, 60_000)).unwrap().fence;
    assert!(call(store.record_preview_retry(&second)));
    thread::sleep(Duration::from_millis(40));
    let third = call(store.claim(&flaky.id, &worker, 60_000)).unwrap();
    assert_eq!(third.fence.epoch, 3);
    assert!(call(store.claim(&tail.id, &worker, 60_000)).is_none());
    let bundle = succeed(&mut store, third, ReturnValue::Bool(true));
    let child = call(store.claim(&tail.id, &worker, 60_000)).unwrap();
    assert_eq!(child.predecessors.len(), 1);
    assert_eq!(child.predecessors[0].outcome, bundle.outcome_digest());
    succeed(&mut store, child, ReturnValue::Null);
    assert!(!call(store.local_preview_has_work()));

    // The schema bounds the pinned budget and the epoch sequence.
    for edit in [
        "UPDATE flow_native_v1.invocation SET ordinary_retry_max = 4 WHERE task = 'flaky'",
        "UPDATE flow_native_v1.invocation SET epoch = 4 WHERE task = 'exhaust'",
        "UPDATE flow_native_v1.invocation SET ordinary_retry_delay_ms = NULL WHERE task = 'flaky'",
    ] {
        assert!(admin.execute(edit, &[]).is_err(), "{edit}");
    }

    // Inactive restore verifies every ordinal's audit against the policy.
    let copied = store.deployment().clone();
    drop(store);
    call(PostgresTasks::stage_restore(&mut admin, &copied));
    call(PostgresTasks::validate_restore(&mut admin, &copied));
    for (damage, repair) in [
        (
            "UPDATE flow_native_v1.attempt SET retry_eligible_ms = retry_eligible_ms - 40 WHERE task = 'exhaust' AND epoch = 2",
            "UPDATE flow_native_v1.attempt SET retry_eligible_ms = retry_eligible_ms + 40 WHERE task = 'exhaust' AND epoch = 2",
        ),
        (
            "UPDATE flow_native_v1.invocation SET ordinary_retry_exponential = false WHERE task = 'exhaust'",
            "UPDATE flow_native_v1.invocation SET ordinary_retry_exponential = true WHERE task = 'exhaust'",
        ),
    ] {
        admin.execute(damage, &[]).unwrap();
        assert!(matches!(
            PostgresTasks::validate_restore(&mut admin, &copied),
            Err(Error::Invariant)
        ));
        admin.execute(repair, &[]).unwrap();
    }
    call(PostgresTasks::validate_restore(&mut admin, &copied));
}

fn retry_refuses_lease_lost_during_lock(
    url: &str,
    store: &mut PostgresTasks,
    admin: &mut Client,
    worker: &str,
) {
    let lost = task("lost");
    call(store.submit_preview_retry(&lost, &[], Some(RetryPolicy::fixed(1))));
    let fence = call(store.claim(&lost.id, worker, 60_000)).unwrap().fence;
    let mut recording = connect(url);
    let pid: i32 = recording
        .query_one("SELECT pg_backend_pid()", &[])
        .unwrap()
        .get(0);
    let mut peer = call(PostgresTasks::open_local_preview(recording));
    let mut lock = admin.transaction().unwrap();
    lock.query_one(
        "SELECT 1 FROM flow_native_v1.invocation WHERE task = 'lost' FOR UPDATE",
        &[],
    )
    .unwrap();
    thread::scope(|scope| {
        let record = scope.spawn(|| peer.record_preview_retry(&fence));
        let start = std::time::Instant::now();
        while !lock
            .query_one("SELECT cardinality(pg_blocking_pids($1)) > 0", &[&pid])
            .unwrap()
            .get::<_, bool>(0)
        {
            assert!(start.elapsed() < Duration::from_secs(2));
            thread::sleep(Duration::from_millis(10));
        }
        // The work was live when the command arrived. While the command is
        // blocked, expire just this fixture lease before releasing the lock.
        lock.execute(
            "UPDATE flow_native_v1.attempt SET deadline_ms = 1 WHERE task = 'lost'",
            &[],
        )
        .unwrap();
        lock.commit().unwrap();
        assert!(matches!(
            record.join().unwrap(),
            Err(Error::Rejected(Rejection::Stale))
        ));
    });
    assert_eq!(call(store.recover_expired(&lost.id)), Recovery::Held);
    assert!(call(store.claim(&lost.id, worker, 60_000)).is_none());
}

/// Run-wide cancellation on fresh databases created through the maintenance
/// connection in `RUSTFLOW_TEST_POSTGRES_PREVIEW_RUN_CANCEL` (a disposable
/// Unix-socket server whose user may create databases).
#[test]
#[ignore = "requires a disposable PostgreSQL 16+ server on a Unix socket"]
fn local_preview_run_cancellation_keeps_each_task_winner() {
    use flow_model::native_task::{RunCancellation, RunCancellationOutcome};
    let base = std::env::var("RUSTFLOW_TEST_POSTGRES_PREVIEW_RUN_CANCEL")
        .expect("disposable server maintenance connection");
    let mut admin = connect(&base);
    assert!(
        admin
            .query_one("SELECT inet_server_addr() IS NULL", &[])
            .unwrap()
            .get::<_, bool>(0)
    );
    // mode: 0 = cancel first, 1 = completion first, 2.. = concurrent race,
    // usize::MAX = nothing dispatched.
    let mut fresh = |label: &str| {
        let db = format!("run_cancel_{label}_{}", std::process::id());
        admin
            .batch_execute(&format!("CREATE DATABASE {db}"))
            .unwrap();
        format!("{base} dbname={db}")
    };
    let check_reader = |url: &str, cancellation: &RunCancellation| {
        let mut read = connect(url);
        read.batch_execute("SET default_transaction_read_only = on")
            .unwrap();
        let view = call(PostgresTasks::inspect_local_preview(&mut read));
        assert_eq!(view.run_cancellation.as_ref(), Some(cancellation));
    };

    // Nothing dispatched: the only completed cancellation.
    let url = fresh("unstarted");
    let mut worker_store = call(PostgresTasks::initialize_local_preview(connect(&url)));
    let mut operator = call(PostgresTasks::open_local_preview(connect(&url)));
    let worker = call(worker_store.register_worker("run-cancel-worker"));
    let root = task("root");
    let child = task("child");
    call(worker_store.submit(&root));
    call(worker_store.submit_after(&child, None, std::slice::from_ref(&root.id.task)));
    {
        let mut read = connect(&url);
        assert!(
            call(PostgresTasks::inspect_local_preview(&mut read))
                .run_cancellation
                .is_none()
        );
    }
    let cancellation = call(operator.cancel_local_preview_run());
    assert_eq!(cancellation.outcome(), RunCancellationOutcome::Cancelled);
    assert!(
        cancellation
            .tasks
            .values()
            .all(|task| *task == Cancellation::CancelledBeforeDispatch)
    );
    assert!(call(worker_store.claim(&root.id, &worker, 60_000)).is_none());
    assert_eq!(call(operator.cancel_local_preview_run()), cancellation);
    check_reader(&url, &cancellation);

    let mut winners = Vec::new();
    for mode in 0..10usize {
        let url = fresh(&mode.to_string());
        let mut worker_store = call(PostgresTasks::initialize_local_preview(connect(&url)));
        let mut operator = call(PostgresTasks::open_local_preview(connect(&url)));
        let worker = call(worker_store.register_worker("run-cancel-worker"));
        let done = task("done");
        let target = task("target");
        let child = task("child");
        let other = task("other");
        call(worker_store.submit(&done));
        call(worker_store.submit_after(&target, None, std::slice::from_ref(&done.id.task)));
        call(worker_store.submit_after(&child, None, std::slice::from_ref(&target.id.task)));
        call(worker_store.submit_after(&other, None, std::slice::from_ref(&done.id.task)));
        let admitted = call(worker_store.claim(&done.id, &worker, 60_000)).unwrap();
        succeed(&mut worker_store, admitted, ReturnValue::Null);
        let admitted = call(worker_store.claim(&target.id, &worker, 60_000)).unwrap();
        let late = Completion {
            commit: format!("local:{}", admitted.fence.attempt),
            fence: admitted.fence,
            status: OutcomeStatus::Failed,
            outcome: failed_outcome(),
        };
        let (cancellation, receipt) = match mode {
            0 => {
                let cancellation = call(operator.cancel_local_preview_run());
                (cancellation, worker_store.complete(&late))
            }
            1 => {
                let receipt = worker_store.complete(&late);
                (call(operator.cancel_local_preview_run()), receipt)
            }
            _ => {
                let barrier = Barrier::new(2);
                thread::scope(|scope| {
                    let complete = scope.spawn(|| {
                        barrier.wait();
                        worker_store.complete(&late)
                    });
                    barrier.wait();
                    let cancellation = call(operator.cancel_local_preview_run());
                    (cancellation, complete.join().unwrap())
                })
            }
        };
        let winner = cancellation.tasks["target"];
        assert_eq!(cancellation.tasks["done"], Cancellation::AlreadyAccepted);
        assert_eq!(
            cancellation.tasks["child"],
            Cancellation::CancelledBeforeDispatch
        );
        assert_eq!(
            cancellation.tasks["other"],
            Cancellation::CancelledBeforeDispatch
        );
        assert_eq!(cancellation.tasks.len(), 4);
        match (winner, receipt) {
            (Cancellation::AlreadyAccepted, Ok(receipt)) => {
                assert_eq!(
                    cancellation.outcome(),
                    RunCancellationOutcome::PartiallyCompleted
                );
                assert_eq!(call(operator.lookup(&late.commit)), Some(receipt));
            }
            (Cancellation::HeldForRecovery, Err(Error::Rejected(Rejection::Stale))) => {
                assert_eq!(cancellation.outcome(), RunCancellationOutcome::Unresolved);
                assert!(call(operator.lookup(&late.commit)).is_none());
                assert!(matches!(
                    worker_store.complete(&late),
                    Err(Error::Rejected(Rejection::Stale))
                ));
            }
            actual => panic!("run cancellation must keep one native winner: {actual:?}"),
        }
        assert_ne!(cancellation.outcome(), RunCancellationOutcome::Cancelled);
        if mode == 0 {
            assert_eq!(winner, Cancellation::HeldForRecovery);
        } else if mode == 1 {
            assert_eq!(winner, Cancellation::AlreadyAccepted);
        }
        for item in [&done, &target, &child, &other] {
            assert!(call(worker_store.claim(&item.id, &worker, 60_000)).is_none());
        }
        assert!(!call(operator.local_preview_has_work()));
        let mut sql = connect(&url);
        assert!(
            sql.batch_execute(
                "UPDATE flow_native_v1.local_preview_v1 SET run_cancel_requested_ms = NULL"
            )
            .is_err()
        );
        let before = call(operator.local_preview_snapshot());
        assert_eq!(call(operator.cancel_local_preview_run()), cancellation);
        assert_eq!(call(operator.cancel_local_preview_task("target")), winner);
        assert!(call(operator.local_preview_snapshot()) == before);
        check_reader(&url, &cancellation);
        // The intent is part of the retained preview format.
        assert!(PostgresTasks::attach(connect(&url), worker_store.deployment().clone()).is_ok());
        winners.push(winner);
    }
    println!("run cancellation target winners: {winners:?}");
}

/// Declared once-only scopes on the unconfigured scalar PostgreSQL preview:
/// exact plan pins, first-admission readiness, a guarded claim, acceptance,
/// hold on loss without an automatic repeat, and restore validation.
#[cfg(all(target_os = "linux", feature = "unix-control"))]
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database and its Unix socket"]
fn preview_once_scopes_hold_on_loss_without_repeat() {
    use flow_store::native_task::PreviewOnceScopes;
    use flow_store_postgres::owned_control::{Acceptance, Control, PreviewSchedule};
    use std::{collections::BTreeMap, path::Path, time::Instant};

    let url = std::env::var("RUSTFLOW_TEST_POSTGRES_PREVIEW_ONCE").unwrap();
    let socket = std::env::var("RUSTFLOW_TEST_POSTGRES_SOCKET").unwrap();
    let socket = Path::new(&socket);
    let mut config = url.parse::<tokio_postgres::Config>().unwrap();
    config.ssl_mode(tokio_postgres::config::SslMode::Disable);
    let until = || Instant::now() + Duration::from_secs(5);
    let mut admin = connect(&url);
    let [load, publish, plain] = ["load", "publish", "plain"].map(task);
    let after_load = [load.id.task.clone()];
    let submissions = [
        PreviewSubmission {
            invocation: &load,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &publish,
            predecessors: &after_load,
            retry: None,
        },
        PreviewSubmission {
            invocation: &plain,
            predecessors: &[],
            retry: None,
        },
    ];
    let scope = |asset: &str, partition: Option<&str>| {
        WriteSet::new(
            StableKey::new(NAMESPACE).unwrap(),
            &[WriteScope::Asset {
                asset: StableKey::new(asset).unwrap(),
                partition: partition.map(|p| StableKey::new(p).unwrap()),
            }],
        )
        .unwrap()
    };
    let once: PreviewOnceScopes = BTreeMap::from([
        ("load".into(), scope("wh:orders", Some("2026-11-29"))),
        ("publish".into(), scope("wh:audit", None)),
    ]);
    let deadlines = BTreeMap::new();
    let open = |once: &PreviewOnceScopes, fresh| {
        Control::open_scalar_preview(
            socket,
            &config,
            &submissions,
            None,
            PreviewSchedule {
                deadlines: &deadlines,
                checkpoint_root: None,
                terminal_rules: &Default::default(),
                once,
            },
            fresh,
            until(),
        )
    };
    // Overlapping, retried or retry-safe declarations are refused before state.
    let overlap: PreviewOnceScopes = BTreeMap::from([
        ("load".into(), scope("wh:orders", Some("2026-11-29"))),
        ("publish".into(), scope("wh:orders", None)),
    ]);
    assert!(matches!(
        open(&overlap, true),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    let mut launcher = call(open(&once, true));
    let deployment = launcher.deployment().clone();
    // Resume compares every exact declaration; an edited or dropped one is a mismatch.
    let edited: PreviewOnceScopes = BTreeMap::from([
        ("load".into(), scope("wh:orders", Some("2026-11-30"))),
        ("publish".into(), scope("wh:audit", None)),
    ]);
    let dropped: PreviewOnceScopes = BTreeMap::from([("load".into(), once["load"].clone())]);
    for changed in [&edited, &dropped, &BTreeMap::new()] {
        assert!(matches!(
            open(changed, false),
            Err(Error::Rejected(Rejection::Conflict))
        ));
    }
    call(open(&once, false));

    let attach = || {
        call(Control::attach(
            socket,
            &config,
            deployment.clone(),
            until(),
        ))
    };
    let mut commands = attach();
    let mut acceptance = call(
        Acceptance::attach(socket, &config, deployment.clone(), until())
            .map(Acceptance::retain_after_stale_refusal),
    );
    let worker = call(commands.register_preview_worker("once-worker", until()));
    let mut ready = call(commands.preview_ready(None, until())).ready;
    ready.sort();
    assert_eq!(ready, [load.id.clone(), plain.id.clone()]);
    // Each route admits only its own invocations.
    assert!(call(commands.claim_ordinary(&load.id, &worker, 30_000, until())).is_none());
    assert!(call(commands.claim_preview_once(&plain.id, &worker, 30_000, until())).is_none());
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Integer(1)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let completion = |admitted: &Admission| Completion {
        commit: format!("local:{}", admitted.fence.attempt),
        fence: admitted.fence.clone(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    let first = call(commands.claim_preview_once(&load.id, &worker, 30_000, until())).unwrap();
    assert_eq!(first.fence.epoch, 1);
    let guards: i64 = admin
        .query_one(
            "SELECT count(*) FROM flow_native_v1.once_guard
             WHERE asset = 'wh:orders' AND slice = '2026-11-29' AND attempt = $1",
            &[&first.fence.attempt],
        )
        .unwrap()
        .get(0);
    assert_eq!(guards, 1);
    call(acceptance.complete_preview_inline(&completion(&first), Some(&bundle), until()));
    // A succeeded once task is never admitted again.
    assert!(call(commands.claim_preview_once(&load.id, &worker, 30_000, until())).is_none());

    let lost = call(commands.claim_preview_once(&publish.id, &worker, 30_000, until())).unwrap();
    admin
        .execute(
            "UPDATE flow_native_v1.attempt SET deadline_ms = 1 WHERE id = $1",
            &[&lost.fence.attempt],
        )
        .unwrap();
    assert_eq!(
        call(commands.preview_expired(until())),
        std::slice::from_ref(&publish.id)
    );
    assert_eq!(
        call(commands.recover_preview_expired(&publish.id, until())),
        Recovery::Held
    );
    // The late completion of the lost attempt is refused; the owner survives.
    assert!(matches!(
        acceptance.complete_preview_inline(&completion(&lost), Some(&bundle), until()),
        Err(Error::Rejected(Rejection::Stale))
    ));
    let other = call(commands.claim_ordinary(&plain.id, &worker, 30_000, until())).unwrap();
    call(acceptance.complete_preview_inline(&completion(&other), Some(&bundle), until()));
    // Hold on loss: never ready again and never re-admitted.
    assert!(call(commands.preview_ready(None, until())).ready.is_empty());
    assert!(call(commands.claim_preview_once(&publish.id, &worker, 30_000, until())).is_none());
    assert!(!call(commands.preview_has_work(until())));
    let snapshot = call(launcher.preview_snapshot(until()));
    assert!(matches!(
        state(&snapshot, "load"),
        TaskState::Succeeded { .. }
    ));
    assert!(matches!(state(&snapshot, "publish"), TaskState::Held));
    assert!(matches!(
        state(&snapshot, "plain"),
        TaskState::Succeeded { .. }
    ));
    let attempts: i64 = admin
        .query_one(
            "SELECT count(*) FROM flow_native_v1.attempt WHERE task IN ('load', 'publish')",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(attempts, 2);
    call(open(&once, false));
    drop((launcher, commands, acceptance));

    // The hold carries its scopes; release-without-repeat removes exclusion
    // but keeps the once guards, so the task is never admitted again.
    {
        use flow_model::native_hold::{ExclusionReleaseSelection, HoldReason};
        let mut owner = call(PostgresTasks::open_local_preview(connect(&url)));
        let hold = call(owner.inspect_hold(&publish.id)).unwrap();
        assert_eq!(hold.summary.reason, HoldReason::PriorDispatchUnresolved);
        assert_eq!(hold.summary.attempt, lost.fence.attempt);
        let key = |value: &str| StableKey::new(value).unwrap();
        let selection = ExclusionReleaseSelection {
            authority: owner.deployment().clone(),
            invocation: publish.id.clone(),
            attempt: key(&hold.summary.attempt),
            hold_generation: hold.summary.generation,
            actor: key("operator"),
            reason: key("retire-without-repeat"),
        };
        let record = call(owner.release_without_repeat(&selection));
        assert_eq!(call(owner.release_without_repeat(&selection)), record);
        let worker = call(owner.register_worker("after-release"));
        assert!(call(owner.claim_once(&publish.id, &worker, 30_000)).is_none());
        let snapshot = call(owner.local_preview_snapshot());
        assert!(matches!(state(&snapshot, "publish"), TaskState::Held));
        assert!(!call(owner.local_preview_has_work()));
    }

    // Inactive restore validates the guards against their single admission.
    call(PostgresTasks::stage_restore(&mut admin, &deployment));
    call(PostgresTasks::validate_restore(&mut admin, &deployment));
    admin
        .execute(
            "DELETE FROM flow_native_v1.once_guard WHERE asset = 'wh:audit'",
            &[],
        )
        .unwrap();
    assert!(matches!(
        PostgresTasks::validate_restore(&mut admin, &deployment),
        Err(Error::Invariant)
    ));
}

#[cfg(target_os = "linux")]
fn checkpoint_reentry_plan(url: &str) -> (PostgresTasks, Client, String, Invocation, Invocation) {
    use std::collections::BTreeMap;

    let admin = connect(url);
    let mut store = call(PostgresTasks::initialize_local_preview(connect(url)));
    let worker = call(store.register_worker("slot"));
    let mut root = task("root");
    root.loss_policy = LossPolicy::RetrySafe;
    let child = task("child");
    let parents = [root.id.task.clone()];
    let submissions = [
        PreviewSubmission {
            invocation: &root,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &child,
            predecessors: &parents,
            retry: None,
        },
    ];
    // Only the checkpoint root may declare RetrySafe, and not with a cutoff.
    let mut unsafe_child = child.clone();
    unsafe_child.loss_policy = LossPolicy::RetrySafe;
    assert!(
        store
            .submit_local_preview_deferral_plan(
                &[
                    submissions[0],
                    PreviewSubmission {
                        invocation: &unsafe_child,
                        predecessors: &parents,
                        retry: None,
                    },
                ],
                &BTreeMap::new(),
                &root.id,
            )
            .is_err()
    );
    assert!(
        store
            .submit_local_preview_deferral_plan(
                &submissions,
                &BTreeMap::from([("root".into(), i64::MAX / 2)]),
                &root.id,
            )
            .is_err()
    );
    call(store.submit_local_preview_deferral_plan(&submissions, &BTreeMap::new(), &root.id));
    (store, admin, worker, root, child)
}

#[cfg(target_os = "linux")]
fn root_attempts(admin: &mut Client) -> Vec<(i64, String)> {
    admin
        .query(
            "SELECT epoch, state FROM flow_native_v1.attempt WHERE task = 'root' ORDER BY epoch",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn checkpoint_root_reenters_after_lost_continuation() {
    const CHECKPOINT: &[u8] = br#"{"cursor":7}"#;
    let url = std::env::var("RUSTFLOW_TEST_POSTGRES_CHECKPOINT_REENTRY").unwrap();
    let (mut store, mut admin, worker, root, child) = checkpoint_reentry_plan(&url);
    let first = call(store.claim(&root.id, &worker, 60_000)).unwrap();
    let ack = call(store.defer_ordinary_preview(&first.fence, 1, CHECKPOINT));
    thread::sleep(Duration::from_millis(10));
    let mut lost = Vec::new();
    for epoch in 2..=3 {
        let (admitted, bytes) =
            call(store.claim_deferred_ordinary_preview(&root.id, &worker, 1)).unwrap();
        assert_eq!(
            (admitted.fence.epoch, bytes.as_slice()),
            (epoch, CHECKPOINT)
        );
        thread::sleep(Duration::from_millis(10));
        // Never a cold start through the ordinary route.
        assert!(call(store.claim(&root.id, &worker, 60_000)).is_none());
        assert_eq!(call(store.recover_expired(&root.id)), Recovery::Ready);
        assert!(matches!(
            state(&call(store.local_preview_snapshot()), "root"),
            TaskState::Deferred { eligible_at_ms } if *eligible_at_ms == admitted.lease_until_ms
        ));
        assert!(!call(store.ready(None, 64)).ready.contains(&root.id));
        assert!(call(store.claim(&root.id, &worker, 60_000)).is_none());
        // The fenced attempt can never publish or renew.
        assert!(matches!(
            store.renew(&admitted.fence, 60_000),
            Err(Error::Rejected(Rejection::Stale))
        ));
        assert!(
            store
                .complete(&Completion {
                    fence: admitted.fence.clone(),
                    commit: format!("late-{epoch}"),
                    status: OutcomeStatus::Failed,
                    outcome: failed_outcome(),
                })
                .is_err()
        );
        lost.push(admitted.fence);
    }
    let (reentered, bytes) =
        call(store.claim_deferred_ordinary_preview(&root.id, &worker, 60_000)).unwrap();
    assert_eq!((reentered.fence.epoch, bytes.as_slice()), (4, CHECKPOINT));
    assert!(call(store.claim_deferred_ordinary_preview(&root.id, &worker, 60_000)).is_none());
    succeed(&mut store, reentered, ReturnValue::Integer(14));
    for fence in &lost {
        assert!(
            store
                .complete(&Completion {
                    fence: fence.clone(),
                    commit: "late-after".into(),
                    status: OutcomeStatus::Failed,
                    outcome: failed_outcome(),
                })
                .is_err()
        );
    }
    assert_eq!(
        root_attempts(&mut admin),
        [
            (1, "deferred".into()),
            (2, "expired".into()),
            (3, "expired".into()),
            (4, "complete".into())
        ]
    );
    let accepted: i64 = admin
        .query_one(
            "SELECT count(*) FROM flow_native_v1.acceptance WHERE task = 'root'",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(accepted, 1);
    let deferral: i64 = admin
        .query_one(
            "SELECT count(*) FROM flow_native_v1.ordinary_deferral WHERE checkpoint = $1",
            &[&CHECKPOINT],
        )
        .unwrap()
        .get(0);
    assert_eq!(deferral, 1);
    assert_eq!(
        call(store.defer_ordinary_preview(&first.fence, 1, CHECKPOINT)),
        ack
    );
    let dependent = call(store.claim(&child.id, &worker, 60_000)).unwrap();
    assert_eq!(dependent.predecessors[0].task, "root");
    let reopened = call(PostgresTasks::open_local_preview(connect(&url)));
    assert!(matches!(
        state(&call(reopened.local_preview_snapshot()), "root"),
        TaskState::Succeeded { .. }
    ));
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires fresh disposable PostgreSQL databases"]
fn checkpoint_reentry_holds_first_segment_and_last_epoch() {
    const CHECKPOINT: &[u8] = br#"{"cursor":7}"#;
    // A first segment has no committed checkpoint: it is held.
    let url = std::env::var("RUSTFLOW_TEST_POSTGRES_CHECKPOINT_FIRST").unwrap();
    let (mut store, mut admin, worker, root, _) = checkpoint_reentry_plan(&url);
    call(store.claim(&root.id, &worker, 1)).unwrap();
    thread::sleep(Duration::from_millis(10));
    assert_eq!(call(store.recover_expired(&root.id)), Recovery::Held);
    assert_eq!(root_attempts(&mut admin), [(1, "held".into())]);
    assert!(matches!(
        state(&call(store.local_preview_snapshot()), "root"),
        TaskState::Held
    ));
    assert!(call(store.claim(&root.id, &worker, 60_000)).is_none());
    assert!(call(store.claim_deferred_ordinary_preview(&root.id, &worker, 60_000)).is_none());

    // The last permitted re-entry is held for an operator.
    let url = std::env::var("RUSTFLOW_TEST_POSTGRES_CHECKPOINT_CEILING").unwrap();
    let (mut store, mut admin, worker, root, _) = checkpoint_reentry_plan(&url);
    let first = call(store.claim(&root.id, &worker, 60_000)).unwrap();
    call(store.defer_ordinary_preview(&first.fence, 1, CHECKPOINT));
    thread::sleep(Duration::from_millis(10));
    for epoch in 2..=4 {
        let (admitted, _) =
            call(store.claim_deferred_ordinary_preview(&root.id, &worker, 1)).unwrap();
        assert_eq!(admitted.fence.epoch, epoch);
        thread::sleep(Duration::from_millis(10));
        let expected = if epoch < 4 {
            Recovery::Ready
        } else {
            Recovery::Held
        };
        assert_eq!(call(store.recover_expired(&root.id)), expected);
    }
    assert!(matches!(
        state(&call(store.local_preview_snapshot()), "root"),
        TaskState::Held
    ));
    assert!(call(store.claim_deferred_ordinary_preview(&root.id, &worker, 60_000)).is_none());
    assert_eq!(
        root_attempts(&mut admin),
        [
            (1, "deferred".into()),
            (2, "expired".into()),
            (3, "expired".into()),
            (4, "held".into())
        ]
    );
    assert!(matches!(
        call(store.cancel(&root.id)),
        Cancellation::HeldForRecovery
    ));
}

/// A plan at the documented default limit on PostgreSQL: one whole-plan
/// submission, paged readiness with at most one page per poll, a linear
/// number of polls for a reverse-named chain, exact verification and
/// source-free inspection, and recorded plan budgets.
#[test]
#[ignore = "requires a fresh disposable PostgreSQL 16+ database"]
fn local_preview_ten_thousand_task_plan_pages_and_records_budgets() {
    use flow_model::preview_submission::{DEFAULT_PLAN_TASKS, PreviewBudgets};
    use std::time::Instant;
    let url = &std::env::var("RUSTFLOW_TEST_POSTGRES_PREVIEW_SCALE").expect("fresh fixture");
    let total = DEFAULT_PLAN_TASKS;
    // Root, fan, reverse-named chain behind the fan, joins at 64 upstreams.
    let chain = total / 5;
    let joins = 8;
    let fan = total - 1 - chain - joins;
    let mut plan: Vec<(String, Vec<String>)> = vec![("r".into(), vec![])];
    for i in 0..fan {
        plan.push((format!("f{i:06}"), vec!["r".into()]));
    }
    let mut previous = "r".to_string();
    for i in (0..chain).rev() {
        let name = format!("c{i:06}");
        plan.push((name.clone(), vec![previous]));
        previous = name;
    }
    for j in 0..joins {
        let mut predecessors: Vec<String> =
            (j * 64..j * 64 + 63).map(|i| format!("f{i:06}")).collect();
        predecessors.push(previous.clone());
        predecessors.sort();
        plan.push((format!("j{j:02}"), predecessors));
    }
    let invocations: Vec<_> = plan.iter().map(|(name, _)| task(name)).collect();
    let submissions: Vec<_> = invocations
        .iter()
        .zip(&plan)
        .map(|(invocation, (_, predecessors))| PreviewSubmission {
            invocation,
            predecessors,
            retry: None,
        })
        .collect();
    let mut store = call(PostgresTasks::initialize_local_preview(connect(url)));
    let started = Instant::now();
    call(store.submit_local_preview_plan(&submissions));
    let submit = started.elapsed();
    let worker = call(store.register_worker("scale"));

    let started = Instant::now();
    let (mut after, mut done, mut polls, mut ran) = (None::<InvocationId>, 0, 0, false);
    while done < total {
        let page = call(store.ready(after.as_ref(), READY_PAGE));
        polls += 1;
        assert!(page.scanned <= READY_PAGE && page.ready.len() <= READY_PAGE as usize);
        if let Some(id) = page.ready.first() {
            let admitted = call(store.claim(id, &worker, 600_000)).unwrap();
            succeed(&mut store, admitted, ReturnValue::Integer(1));
            done += 1;
            ran = true;
            continue;
        }
        after = page.next;
        if after.is_none() {
            assert!(std::mem::take(&mut ran), "a sweep found no ready work");
        }
    }
    let run = started.elapsed();
    assert!(polls < 4 * total, "polls {polls} show a quadratic sweep");
    assert!(!call(store.local_preview_has_work()));
    call(store.verify_local_preview_plan(&submissions));
    let started = Instant::now();
    let snapshot = call(store.local_preview_snapshot());
    let inspect = started.elapsed();
    assert_eq!(snapshot.len(), total);
    assert!(
        snapshot
            .iter()
            .all(|row| matches!(row.state, TaskState::Succeeded { .. }))
    );

    // Budgets: recorded once beside the plan, replayed exactly, immutable.
    let revision = &invocations[0].id.revision;
    let budgets = PreviewBudgets {
        task_ms: 120_000,
        exchange_ms: 2_000,
        staging_ms: 5_000,
    };
    assert_eq!(call(store.local_preview_budgets()), None);
    let deployment = store.deployment().clone();
    let workspace = || {
        call(PostgresTasks::read_workspace_catalog_source(
            &mut connect(url),
            &deployment,
        ))
    };
    assert!(workspace().plan_budgets.is_empty());
    call(store.record_local_preview_budgets(revision, budgets));
    // The workspace catalog exports the recorded budgets with the plan's
    // one revision, as SQLite does from `preview_budgets`.
    let source = workspace();
    let [exported] = source.plan_budgets.as_slice() else {
        panic!("one exported plan budget");
    };
    assert_eq!(
        (exported.run.as_str(), exported.revision.as_str()),
        (RUN, revision.as_str())
    );
    assert_eq!(
        (exported.task_ms, exported.exchange_ms, exported.staging_ms),
        (budgets.task_ms, budgets.exchange_ms, budgets.staging_ms)
    );
    assert_eq!(source.invocations.len(), total);
    // No input bindings were sealed: retained predecessors stay declared.
    assert_eq!(source.data_bindings, "retained_predecessors");
    assert_eq!(
        source.edges.len(),
        plan.iter().map(|(_, p)| p.len()).sum::<usize>()
    );
    call(store.record_local_preview_budgets(revision, budgets));
    assert!(matches!(
        store.record_local_preview_budgets(
            revision,
            PreviewBudgets {
                task_ms: 1_000,
                ..budgets
            }
        ),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let view = call(PostgresTasks::inspect_local_preview(&mut connect(url)));
    assert_eq!(view.budgets, Some(budgets));
    assert!(
        connect(url)
            .execute(
                "UPDATE flow_native_v1.local_preview_v1 SET task_budget_ms = 2000",
                &[]
            )
            .is_err()
    );
    eprintln!(
        "scale postgres: tasks={total} submit={submit:?} run={run:?} polls={polls} inspect={inspect:?}"
    );
}

#[cfg(target_os = "linux")]
fn fence_stage_validate_activate(admin: &mut Client, old: &Deployment) -> Deployment {
    assert_eq!(
        call(PostgresTasks::deactivate_local_preview(
            admin,
            &old.incarnation
        )),
        *old
    );
    let staged = call(PostgresTasks::stage_local_preview_copy(
        admin,
        &old.incarnation,
        None,
    ));
    assert_ne!(staged.incarnation, old.incarnation);
    assert_eq!(
        call(PostgresTasks::validate_local_preview_restore(
            admin,
            &staged.incarnation,
            None
        )),
        staged
    );
    let active = call(PostgresTasks::activate_local_preview_restore(
        admin,
        &staged.incarnation,
        None,
    ));
    assert!(active != *old && active != staged);
    active
}

#[cfg(target_os = "linux")]
fn root_attempt_owners(admin: &mut Client) -> Vec<(i64, String, String)> {
    admin
        .query(
            "SELECT a.epoch, a.state, w.deployment FROM flow_native_v1.attempt a
             JOIN flow_native_v1.worker w ON w.incarnation = a.worker
             WHERE a.task = 'root' ORDER BY a.epoch",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect()
}

/// Re-entered checkpoint histories restore: a settled one whose middle
/// continuation expired, and one waiting to re-enter after a lost
/// continuation. Activation re-fences the re-entry under the new
/// incarnation; neither the writer nor the lost fence regains authority.
#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires fresh disposable PostgreSQL databases"]
fn reentered_checkpoint_cuts_restore_and_activate() {
    const CHECKPOINT: &[u8] = br#"{"cursor":7}"#;
    // Settled: deferred, expired, complete.
    let url = std::env::var("RUSTFLOW_TEST_POSTGRES_REENTRY_SETTLED_RESTORE").unwrap();
    let (mut store, mut admin, worker, root, child) = checkpoint_reentry_plan(&url);
    let old = store.deployment().clone();
    let first = call(store.claim(&root.id, &worker, 60_000)).unwrap();
    call(store.defer_ordinary_preview(&first.fence, 1, CHECKPOINT));
    thread::sleep(Duration::from_millis(10));
    call(store.claim_deferred_ordinary_preview(&root.id, &worker, 1)).unwrap();
    thread::sleep(Duration::from_millis(10));
    assert_eq!(call(store.recover_expired(&root.id)), Recovery::Ready);
    let (reentered, _) =
        call(store.claim_deferred_ordinary_preview(&root.id, &worker, 60_000)).unwrap();
    assert_eq!(reentered.fence.epoch, 3);
    succeed(&mut store, reentered, ReturnValue::Integer(14));
    let dependent = call(store.claim(&child.id, &worker, 60_000)).unwrap();
    succeed(&mut store, dependent, ReturnValue::Integer(15));
    let active = fence_stage_validate_activate(&mut admin, &old);
    let copy = call(PostgresTasks::open_local_preview(connect(&url)));
    assert_eq!(copy.deployment(), &active);
    assert!(matches!(
        state(&call(copy.local_preview_snapshot()), "root"),
        TaskState::Succeeded { .. }
    ));
    assert_eq!(
        root_attempt_owners(&mut admin),
        [
            (1, "deferred".into(), old.incarnation.clone()),
            (2, "expired".into(), old.incarnation.clone()),
            (3, "complete".into(), old.incarnation.clone()),
        ]
    );
    drop((store, copy));

    // Waiting to re-enter after the first continuation was lost.
    let url = std::env::var("RUSTFLOW_TEST_POSTGRES_REENTRY_WAITING_RESTORE").unwrap();
    let (mut store, mut admin, worker, root, child) = checkpoint_reentry_plan(&url);
    let old = store.deployment().clone();
    let first = call(store.claim(&root.id, &worker, 60_000)).unwrap();
    call(store.defer_ordinary_preview(&first.fence, 1, CHECKPOINT));
    thread::sleep(Duration::from_millis(10));
    let (lost, _) = call(store.claim_deferred_ordinary_preview(&root.id, &worker, 1)).unwrap();
    thread::sleep(Duration::from_millis(10));
    assert_eq!(call(store.recover_expired(&root.id)), Recovery::Ready);
    let active = fence_stage_validate_activate(&mut admin, &old);
    let mut copy = call(PostgresTasks::open_local_preview(connect(&url)));
    assert!(matches!(
        state(&call(copy.local_preview_snapshot()), "root"),
        TaskState::Deferred { eligible_at_ms } if *eligible_at_ms == lost.lease_until_ms
    ));
    // No earlier fence or worker regains authority on the activated cut.
    assert!(
        copy.complete(&Completion {
            fence: lost.fence.clone(),
            commit: "late".into(),
            status: OutcomeStatus::Failed,
            outcome: failed_outcome(),
        })
        .is_err()
    );
    assert!(matches!(
        copy.defer_ordinary_preview(&first.fence, 1, CHECKPOINT),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        copy.claim_deferred_ordinary_preview(&root.id, &worker, 60_000),
        Err(Error::Rejected(Rejection::Stale))
    ));
    let fresh = call(copy.register_worker("fresh"));
    let (next, bytes) =
        call(copy.claim_deferred_ordinary_preview(&root.id, &fresh, 60_000)).unwrap();
    assert_eq!((next.fence.epoch, bytes.as_slice()), (3, CHECKPOINT));
    assert_eq!(next.fence.deployment, active);
    succeed(&mut copy, next, ReturnValue::Integer(14));
    assert!(call(copy.claim_deferred_ordinary_preview(&root.id, &fresh, 60_000)).is_none());
    let dependent = call(copy.claim(&child.id, &fresh, 60_000)).unwrap();
    succeed(&mut copy, dependent, ReturnValue::Integer(15));
    assert_eq!(
        root_attempt_owners(&mut admin),
        [
            (1, "deferred".into(), old.incarnation.clone()),
            (2, "expired".into(), old.incarnation.clone()),
            (3, "complete".into(), active.incarnation.clone()),
        ]
    );
    assert!(matches!(
        store.claim_deferred_ordinary_preview(&root.id, &worker, 60_000),
        Err(Error::Rejected(Rejection::Inactive))
    ));
}

/// The format check compares the preview marker's constraint deparses
/// exactly, and a restored dump re-parses each deparse. Each such CHECK must
/// therefore deparse to a fixed point, or a restored copy no longer verifies.
#[test]
#[ignore = "requires a fresh disposable PostgreSQL 16+ database"]
fn local_preview_check_constraints_deparse_to_a_fixed_point() {
    let url = &std::env::var("RUSTFLOW_TEST_POSTGRES_PREVIEW_DEPARSE").expect("fresh fixture");
    drop(call(PostgresTasks::initialize_local_preview(connect(url))));
    let mut client = connect(url);
    let checks = client
        .query(
            "SELECT c.conrelid::regclass::text, c.conname, pg_get_expr(c.conbin, c.conrelid)
               FROM pg_constraint c JOIN pg_namespace n ON n.oid = c.connamespace
              WHERE n.nspname = 'flow_native_v1' AND c.contype = 'c'
                AND c.conrelid = 'flow_native_v1.local_preview_v1'::regclass ORDER BY 1, 2",
            &[],
        )
        .unwrap();
    assert!(
        checks
            .iter()
            .any(|row| row.get::<_, String>(1) == "plan_budgets")
    );
    for row in checks {
        let (table, name, expr): (String, String, String) = (row.get(0), row.get(1), row.get(2));
        let mut tx = client.transaction().unwrap();
        tx.batch_execute(&format!(
            "CREATE TEMP TABLE probe (LIKE {table}) ON COMMIT DROP;
             ALTER TABLE probe ADD CONSTRAINT probe_check CHECK ({expr})"
        ))
        .unwrap();
        let again: String = tx
            .query_one(
                "SELECT pg_get_expr(conbin, conrelid) FROM pg_constraint
                  WHERE conrelid = 'probe'::regclass AND conname = 'probe_check'",
                &[],
            )
            .unwrap()
            .get(0);
        assert_eq!(again, expr, "{table}.{name} deparse is not a fixed point");
        tx.rollback().unwrap();
    }
}
