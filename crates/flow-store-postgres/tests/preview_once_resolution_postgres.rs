//! Manual resolution of held declared once-only tasks on the unconfigured
//! scalar PostgreSQL preview, matching the SQLite route: reconcile a
//! completed result, run one recorded deliberate replacement whose success
//! the original adopts, reconcile a lost replacement, refuse an accepted
//! failure, exclude run-wide cancellation, and validate restored history.
#![cfg(all(target_os = "linux", feature = "unix-control"))]

use std::{collections::BTreeMap, path::Path, time::Duration, time::Instant};

use flow_model::{
    identity::blob_digest,
    native_hold::HoldReason,
    native_repeat::RepeatRisk,
    native_task::{
        Admission, Completion, Invocation, InvocationId, LossPolicy, OutcomeStatus, Recovery,
        Rejection, TaskCommands,
    },
    once_recovery::{OnceRecoveryAction, OnceRecoveryRequest},
    preview_submission::PreviewSubmission,
    protected_admission::{StableKey, WriteScope, WriteSet},
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::native_task::{
    ONCE_REPEAT_RUN, PreviewOnceScopes,
    local_preview::{NAMESPACE, RUN, TaskSnapshot, TaskState, failed_outcome, output_contract},
    once_replacement_id,
};
use flow_store_postgres::{
    Error, OnceReconcileRequest, PostgresTasks,
    owned_control::{Acceptance, Control, PreviewSchedule},
};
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
        Err(Error::Database(err)) => panic!("fixture query failed: {:?}", err.as_db_error()),
        result => result.unwrap(),
    }
}

fn key(value: &str) -> StableKey {
    StableKey::new(value).unwrap()
}

fn task(name: &str) -> Invocation {
    let revision = blob_digest(b"postgres once resolution definition");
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

fn scope(asset: &str) -> WriteSet {
    WriteSet::new(
        key(NAMESPACE),
        &[WriteScope::Asset {
            asset: key(asset),
            partition: Some(key("day-1")),
        }],
    )
    .unwrap()
}

fn bundle(value: ReturnValue) -> ResultBundle {
    ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(value),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap()
}

fn state<'a>(tasks: &'a [TaskSnapshot], name: &str) -> &'a TaskState {
    &tasks.iter().find(|task| task.name == name).unwrap().state
}

fn until() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

/// seed -> {reconciled, repeated, lost, flaky} -> one child each, where the
/// four middle tasks declare disjoint once scopes.
struct Graph {
    url: String,
    socket: String,
    config: tokio_postgres::Config,
    tasks: Vec<Invocation>,
    predecessors: Vec<Vec<String>>,
    once: PreviewOnceScopes,
}

const ONCE: [&str; 4] = ["reconciled", "repeated", "lost", "flaky"];

impl Graph {
    fn new(var: &str) -> Self {
        let url = std::env::var(var).unwrap();
        let socket = std::env::var("RUSTFLOW_TEST_POSTGRES_SOCKET").unwrap();
        let mut config = url.parse::<tokio_postgres::Config>().unwrap();
        config.ssl_mode(tokio_postgres::config::SslMode::Disable);
        let mut tasks = vec![task("seed")];
        let mut predecessors = vec![vec![]];
        let mut once = BTreeMap::new();
        for name in ONCE {
            tasks.push(task(name));
            predecessors.push(vec!["seed".to_owned()]);
            once.insert(name.to_owned(), scope(&format!("wh:{name}")));
            tasks.push(task(&format!("{name}_child")));
            predecessors.push(vec![name.to_owned()]);
        }
        Self {
            url,
            socket,
            config,
            tasks,
            predecessors,
            once,
        }
    }

    fn id(&self, name: &str) -> InvocationId {
        task(name).id
    }

    fn open(&self, fresh: bool) -> Result<Control, Error> {
        let submissions: Vec<_> = self
            .tasks
            .iter()
            .zip(&self.predecessors)
            .map(|(invocation, predecessors)| PreviewSubmission {
                invocation,
                predecessors,
                retry: None,
            })
            .collect();
        Control::open_scalar_preview(
            Path::new(&self.socket),
            &self.config,
            &submissions,
            None,
            PreviewSchedule {
                deadlines: &BTreeMap::new(),
                checkpoint_root: None,
                terminal_rules: &Default::default(),
                once: &self.once,
            },
            fresh,
            until(),
        )
    }

    fn owner(&self) -> PostgresTasks {
        call(PostgresTasks::open_local_preview(connect(&self.url)))
    }
}

struct Workers {
    commands: Control,
    acceptance: Acceptance,
    worker: String,
}

impl Workers {
    fn attach(graph: &Graph, deployment: &flow_model::native_task::Deployment) -> Self {
        let socket = Path::new(&graph.socket);
        let mut commands = call(Control::attach(
            socket,
            &graph.config,
            deployment.clone(),
            until(),
        ));
        let acceptance = call(
            Acceptance::attach(socket, &graph.config, deployment.clone(), until())
                .map(Acceptance::retain_after_stale_refusal),
        );
        let worker = call(commands.register_preview_worker("once-resolution", until()));
        Self {
            commands,
            acceptance,
            worker,
        }
    }

    fn succeed(&mut self, admitted: &Admission, value: ReturnValue) {
        let bundle = bundle(value);
        call(self.acceptance.complete_preview_inline(
            &Completion {
                commit: format!("local:{}", admitted.fence.attempt),
                fence: admitted.fence.clone(),
                status: OutcomeStatus::Succeeded,
                outcome: bundle.outcome_digest(),
            },
            Some(&bundle),
            until(),
        ));
    }

    fn run_ordinary(&mut self, id: &InvocationId, value: ReturnValue) -> Admission {
        let admitted = call(
            self.commands
                .claim_ordinary(id, &self.worker, 30_000, until()),
        )
        .unwrap();
        self.succeed(&admitted, value);
        admitted
    }

    /// Claim a once task and lose its worker: the task is held.
    fn lose(&mut self, admin: &mut Client, id: &InvocationId) -> Admission {
        let lost = call(
            self.commands
                .claim_preview_once(id, &self.worker, 30_000, until()),
        )
        .unwrap();
        expire(admin, &lost.fence.attempt);
        assert_eq!(
            call(self.commands.recover_preview_expired(id, until())),
            Recovery::Held
        );
        lost
    }
}

fn expire(admin: &mut Client, attempt: &str) {
    admin
        .execute(
            "UPDATE flow_native_v1.attempt SET deadline_ms = 1 WHERE id = $1",
            &[&attempt],
        )
        .unwrap();
}

fn reconcile(owner: &PostgresTasks, id: &InvocationId, value: ReturnValue) -> OnceReconcileRequest {
    let hold = call(owner.inspect_hold(id)).unwrap();
    OnceReconcileRequest {
        authority: owner.deployment().clone(),
        invocation: id.clone(),
        attempt: hold.summary.attempt,
        hold_generation: hold.summary.generation,
        value,
        actor: key("operator"),
        reason: key("destination-confirmed"),
    }
}

fn repeat(owner: &PostgresTasks, id: &InvocationId) -> OnceRecoveryRequest {
    OnceRecoveryRequest {
        authority: owner.deployment().clone(),
        original: call(owner.inspect_hold(id)).unwrap(),
        replacement: once_replacement_id(id),
        actor: key("operator"),
        reason: key("retry-accepted"),
        action: OnceRecoveryAction::DeliberateRepeat {
            risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
        },
    }
}

fn returned(owner: &PostgresTasks, commit: &str) -> ReturnValue {
    match call(owner.lookup_bundle(commit)).unwrap().proposal() {
        ProposedOutcome::Succeeded {
            returned: Some(value),
            ..
        } => value.clone(),
        other => panic!("{other:?}"),
    }
}

fn count(admin: &mut Client, sql: &str) -> i64 {
    admin.query_one(sql, &[]).unwrap().get(0)
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL database and its Unix socket"]
fn preview_once_holds_reconcile_and_adopt_one_deliberate_replacement() {
    let graph = Graph::new("RUSTFLOW_TEST_POSTGRES_PREVIEW_ONCE_RESOLUTION");
    let mut admin = connect(&graph.url);
    let launcher = call(graph.open(true));
    let deployment = launcher.deployment().clone();
    let mut workers = Workers::attach(&graph, &deployment);
    workers.run_ordinary(&graph.id("seed"), ReturnValue::Integer(1));
    let mut lost = BTreeMap::new();
    for name in ["reconciled", "repeated", "lost"] {
        lost.insert(name, workers.lose(&mut admin, &graph.id(name)));
    }
    let flaky = call(workers.commands.claim_preview_once(
        &graph.id("flaky"),
        &workers.worker,
        30_000,
        until(),
    ))
    .unwrap();
    call(workers.acceptance.complete_preview_inline(
        &Completion {
            commit: format!("local:{}", flaky.fence.attempt),
            fence: flaky.fence.clone(),
            status: OutcomeStatus::Failed,
            outcome: failed_outcome(),
        },
        None,
        until(),
    ));
    let mut owner = graph.owner();

    // Reconcile: wrong selections and a failed write leave the hold unchanged.
    let held = graph.id("reconciled");
    let request = reconcile(&owner, &held, ReturnValue::Integer(42));
    let hold = call(owner.inspect_hold(&held));
    for wrong in [
        OnceReconcileRequest {
            attempt: "other".into(),
            ..request.clone()
        },
        OnceReconcileRequest {
            hold_generation: request.hold_generation + 7,
            ..request.clone()
        },
        OnceReconcileRequest {
            invocation: graph.id("reconciled_child"),
            ..request.clone()
        },
        OnceReconcileRequest {
            invocation: graph.id("seed"),
            ..request.clone()
        },
    ] {
        assert!(matches!(
            owner.reconcile_preview_once(&wrong),
            Err(Error::Rejected(_))
        ));
    }
    let stale = OnceReconcileRequest {
        authority: flow_model::native_task::Deployment {
            incarnation: "stale".into(),
            ..request.authority.clone()
        },
        ..request.clone()
    };
    assert!(matches!(
        owner.reconcile_preview_once(&stale),
        Err(Error::Rejected(Rejection::Stale))
    ));
    admin
        .batch_execute(
            "CREATE FUNCTION public.fail_reconcile() RETURNS trigger LANGUAGE plpgsql AS
               $$ BEGIN RAISE EXCEPTION 'fixture'; END $$;
             CREATE TRIGGER fail_reconcile AFTER INSERT ON flow_native_v1.once_reconciliation
               FOR EACH ROW EXECUTE FUNCTION public.fail_reconcile();",
        )
        .unwrap();
    assert!(owner.reconcile_preview_once(&request).is_err());
    admin
        .batch_execute(
            "DROP TRIGGER fail_reconcile ON flow_native_v1.once_reconciliation;
             DROP FUNCTION public.fail_reconcile();",
        )
        .unwrap();
    assert_eq!(call(owner.inspect_hold(&held)), hold);

    let record = call(owner.reconcile_preview_once(&request));
    assert_eq!(record.value, ReturnValue::Integer(42));
    assert_eq!(&record.original, hold.as_ref().unwrap());
    assert!(record.replacement.is_none());
    assert!(record.resolution_generation > request.hold_generation);
    // An exact replay returns the retained record; a changed one is denied.
    assert_eq!(call(owner.reconcile_preview_once(&request)), record);
    for changed in [
        OnceReconcileRequest {
            value: ReturnValue::Integer(41),
            ..request.clone()
        },
        OnceReconcileRequest {
            reason: key("other"),
            ..request.clone()
        },
    ] {
        assert!(matches!(
            owner.reconcile_preview_once(&changed),
            Err(Error::Rejected(Rejection::Conflict))
        ));
    }
    assert_eq!(call(owner.inspect_hold(&held)), None);
    assert_eq!(
        returned(&owner, &record.receipt.completion.commit),
        ReturnValue::Integer(42)
    );
    assert_eq!(
        call(owner.lookup_once_reconciliation(&held)),
        Some(record.clone())
    );
    // The reconciled hold cannot receive a repeat decision, and its once
    // admission is kept.
    assert!(call(owner.lookup_once_recovery(&held)).is_none());
    assert!(
        call(
            workers
                .commands
                .claim_preview_once(&held, &workers.worker, 30_000, until())
        )
        .is_none()
    );

    // Deliberate repeat: only the derived replacement is accepted.
    let original = graph.id("repeated");
    let mut decision = repeat(&owner, &original);
    for other in [
        InvocationId {
            task: "repeated_child".into(),
            ..once_replacement_id(&original)
        },
        graph.id("repeated_child"),
    ] {
        decision.replacement = other;
        assert!(owner.record_once_recovery(&decision).is_err());
    }
    decision.replacement = once_replacement_id(&original);
    assert!(call(owner.record_once_recovery(&decision)));
    assert!(!call(owner.record_once_recovery(&decision)));
    // A reconciliation cannot race the recorded decision; recording grants
    // nothing and the plan still verifies.
    assert!(matches!(
        owner.reconcile_preview_once(&reconcile(&owner, &original, ReturnValue::Null)),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    call(graph.open(false));
    let snapshot = call(owner.local_preview_snapshot());
    assert!(matches!(state(&snapshot, "repeated"), TaskState::Held));
    assert_eq!(
        call(owner.pending_preview_once_repeats()),
        vec![decision.clone()]
    );
    let inputs = call(owner.preview_once_replacement_inputs(&original));
    assert_eq!(inputs.len(), 1);
    assert_eq!(inputs[0].task, "seed");
    // Run-wide cancellation now refuses rather than leave the submitted
    // replacement runnable outside its intent.
    assert!(owner.cancel_local_preview_run().is_err());

    let replacement_worker = call(owner.register_worker("once-replacement"));
    let fence = call(owner.reserve_once_recovery(&decision, &replacement_worker, 30_000)).unwrap();
    assert_eq!(fence.invocation.run, ONCE_REPEAT_RUN);
    assert!(call(owner.pending_preview_once_repeats()).is_empty());
    // The decision is spent.
    assert!(call(owner.reserve_once_recovery(&decision, &replacement_worker, 30_000)).is_none());
    assert!(call(owner.authorize_gated_dispatch(&fence)));
    let value = bundle(ReturnValue::Integer(7));
    let completion = Completion {
        fence: fence.clone(),
        commit: format!("local:{}", fence.attempt),
        status: OutcomeStatus::Succeeded,
        outcome: value.outcome_digest(),
    };
    call(owner.complete_bundle(&completion, &value));
    call(owner.complete_bundle(&completion, &value));
    let adopted = call(owner.lookup_once_reconciliation(&original)).unwrap();
    assert_eq!(adopted.value, ReturnValue::Integer(7));
    assert_eq!(adopted.replacement.as_ref().unwrap().completion, completion);
    assert_eq!(adopted.actor, key("operator"));
    // Once-recovery history stays readable after adoption.
    assert_eq!(call(owner.lookup_once_recovery(&original)), Some(decision));

    // A lost replacement stays held and its reconciliation resolves both.
    let lost_original = graph.id("lost");
    let lost_decision = repeat(&owner, &lost_original);
    assert!(call(owner.record_once_recovery(&lost_decision)));
    let lost_fence =
        call(owner.reserve_once_recovery(&lost_decision, &replacement_worker, 30_000)).unwrap();
    assert!(call(owner.authorize_gated_dispatch(&lost_fence)));
    expire(&mut admin, &lost_fence.attempt);
    let replacement = once_replacement_id(&lost_original);
    assert_eq!(
        call(workers.commands.preview_expired(until())),
        vec![replacement.clone()]
    );
    assert_eq!(
        call(
            workers
                .commands
                .recover_preview_expired(&replacement, until())
        ),
        Recovery::Held
    );
    // No further repeat of the replacement's hold.
    let again = OnceRecoveryRequest {
        original: call(owner.inspect_hold(&replacement)).unwrap(),
        replacement: InvocationId {
            run: "elsewhere".into(),
            ..replacement.clone()
        },
        ..lost_decision.clone()
    };
    assert!(owner.record_once_recovery(&again).is_err());
    let replacement_record = call(owner.reconcile_preview_once(&reconcile(
        &owner,
        &replacement,
        ReturnValue::Bool(true),
    )));
    assert_eq!(replacement_record.original.summary.invocation, replacement);
    let lost_adopted = call(owner.lookup_once_reconciliation(&lost_original)).unwrap();
    assert_eq!(lost_adopted.value, ReturnValue::Bool(true));
    assert_eq!(
        lost_adopted.replacement.unwrap(),
        replacement_record.receipt
    );

    // An accepted failure is immutable: no reconciliation and no repeat.
    let failed = graph.id("flaky");
    let failed_hold = call(owner.inspect_hold(&failed)).unwrap();
    assert!(matches!(
        failed_hold.summary.reason,
        HoldReason::AcceptedFailure { .. }
    ));
    assert!(matches!(
        owner.reconcile_preview_once(&reconcile(&owner, &failed, ReturnValue::Null)),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(
        owner
            .record_once_recovery(&repeat(&owner, &failed))
            .is_err()
    );
    assert_eq!(call(owner.inspect_hold(&failed)), Some(failed_hold));

    // Downstream tasks consume the reconciled, adopted and lost-then-
    // reconciled values through ordinary readiness.
    let mut ready = call(workers.commands.preview_ready(None, until())).ready;
    ready.sort();
    let mut expected: Vec<_> = ["reconciled_child", "repeated_child", "lost_child"]
        .map(|name| graph.id(name))
        .into();
    expected.sort();
    assert_eq!(ready, expected);
    for (name, commit, value) in [
        ("reconciled_child", &record.receipt.completion.commit, 42),
        ("repeated_child", &adopted.receipt.completion.commit, 7),
        ("lost_child", &lost_adopted.receipt.completion.commit, 1),
    ] {
        let child = call(workers.commands.claim_ordinary(
            &graph.id(name),
            &workers.worker,
            30_000,
            until(),
        ))
        .unwrap();
        assert_eq!(&child.predecessors[0].commit, commit);
        workers.succeed(&child, ReturnValue::Integer(value));
    }
    let snapshot = call(owner.local_preview_snapshot());
    for name in ["reconciled", "repeated", "lost"] {
        assert!(
            matches!(state(&snapshot, name), TaskState::Succeeded { .. }),
            "{name} is not succeeded"
        );
        assert!(
            call(workers.commands.claim_preview_once(
                &graph.id(name),
                &workers.worker,
                30_000,
                until()
            ))
            .is_none()
        );
    }
    assert!(snapshot.iter().all(|task| task.name != ONCE_REPEAT_RUN));
    assert_eq!(snapshot.len(), graph.tasks.len());
    // Only the failed once task remains held; its child is blocked.
    let holds = call(owner.list_holds(None, 16)).holds;
    assert_eq!(holds.len(), 1);
    assert_eq!(holds[0].invocation, failed);
    // Each once body was admitted once; the replacements once each.
    assert_eq!(
        count(
            &mut admin,
            "SELECT count(*) FROM flow_native_v1.attempt WHERE run = 'local-preview-v1'
               AND task IN ('reconciled', 'repeated', 'lost', 'flaky')"
        ),
        4
    );
    assert_eq!(
        count(
            &mut admin,
            "SELECT count(*) FROM flow_native_v1.attempt WHERE run = 'local-preview-repeat-v1'"
        ),
        2
    );
    call(graph.open(false));
    drop((launcher, workers));

    // Restore validates the records; tampering refuses it.
    call(PostgresTasks::stage_restore(&mut admin, &deployment));
    call(PostgresTasks::validate_restore(&mut admin, &deployment));
    for (tamper, revert) in [
        (
            "UPDATE flow_native_v1.once_reconciliation SET actor = 'mallory' WHERE actor = 'operator'",
            "UPDATE flow_native_v1.once_reconciliation SET actor = 'operator' WHERE actor = 'mallory'",
        ),
        (
            "ALTER TABLE flow_native_v1.once_reconciliation DISABLE TRIGGER ALL;
             UPDATE flow_native_v1.once_reconciliation SET replacement_commit = NULL
              WHERE replacement_commit IS NOT NULL",
            "",
        ),
    ] {
        admin.batch_execute(tamper).unwrap();
        assert!(matches!(
            PostgresTasks::validate_restore(&mut admin, &deployment),
            Err(Error::Invariant)
        ));
        if !revert.is_empty() {
            admin.batch_execute(revert).unwrap();
            call(PostgresTasks::validate_restore(&mut admin, &deployment));
        }
    }
}

/// Run-wide cancellation and a deliberate repeat of an ordinary once hold
/// exclude each other in either order.
#[test]
#[ignore = "requires two fresh disposable PostgreSQL databases and their Unix socket"]
fn preview_once_run_cancellation_and_repeat_exclude_each_other() {
    for (var, cancel_first) in [
        ("RUSTFLOW_TEST_POSTGRES_PREVIEW_ONCE_CANCEL_FIRST", true),
        ("RUSTFLOW_TEST_POSTGRES_PREVIEW_ONCE_REPEAT_FIRST", false),
    ] {
        let graph = Graph::new(var);
        let mut admin = connect(&graph.url);
        let launcher = call(graph.open(true));
        let deployment = launcher.deployment().clone();
        let mut workers = Workers::attach(&graph, &deployment);
        workers.run_ordinary(&graph.id("seed"), ReturnValue::Integer(1));
        let original = graph.id("repeated");
        workers.lose(&mut admin, &original);
        let mut owner = graph.owner();
        let decision = repeat(&owner, &original);
        if cancel_first {
            call(owner.cancel_local_preview_run());
            assert!(matches!(
                owner.record_once_recovery(&decision),
                Err(Error::Rejected(Rejection::Conflict))
            ));
            assert!(call(owner.pending_preview_once_repeats()).is_empty());
            assert_eq!(
                count(
                    &mut admin,
                    "SELECT count(*) FROM flow_native_v1.invocation
                     WHERE run = 'local-preview-repeat-v1'"
                ),
                0
            );
            // A cancelled hold can still be reconciled without a repeat.
            let record = call(owner.reconcile_preview_once(&reconcile(
                &owner,
                &original,
                ReturnValue::Integer(3),
            )));
            assert_eq!(
                record.original.summary.reason,
                HoldReason::CancelledAfterAdmission
            );
        } else {
            assert!(call(owner.record_once_recovery(&decision)));
            assert!(owner.cancel_local_preview_run().is_err());
            assert_eq!(
                count(
                    &mut admin,
                    "SELECT count(*) FROM flow_native_v1.local_preview_v1
                     WHERE run_cancel_requested_ms IS NOT NULL"
                ),
                0
            );
            assert_eq!(call(owner.pending_preview_once_repeats()), vec![decision]);
        }
        drop((launcher, workers));
        call(PostgresTasks::stage_restore(&mut admin, &deployment));
        call(PostgresTasks::validate_restore(&mut admin, &deployment));
    }
}
