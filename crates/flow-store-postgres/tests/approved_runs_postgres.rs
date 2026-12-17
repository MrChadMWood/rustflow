//! Operator-approved multi-run admission on a real PostgreSQL server.

use std::{
    thread,
    time::{Duration, Instant},
};

use flow_model::identity::blob_digest;
use flow_model::native_task::{
    Admission, Completion, Deployment, Invocation, InvocationId, LossPolicy, OutcomeStatus,
    Recovery, Rejection, TaskCommands,
};
use flow_model::preview_submission::{PreviewSubmission, approved_plan_pins};
use flow_model::result_bundle::{ProposedOutcome, ResultBundle, ReturnValue};
use flow_store::native_task::local_preview::output_contract;
use flow_store_postgres::{ApprovalState, Error, PostgresTasks};
use postgres::{Client, NoTls};

struct Plan {
    run: String,
    tasks: Vec<(Invocation, Vec<String>)>,
}

impl Plan {
    /// `root -> child`, plus an independent `solo`; `root` has `policy`.
    fn new(name: &str, revision_seed: &str, policy: LossPolicy) -> Self {
        let run = format!("approved:{name}");
        let revision = blob_digest(revision_seed.as_bytes());
        let invocation = |task: &str, loss_policy| Invocation {
            id: InvocationId {
                run: run.clone(),
                revision: revision.clone(),
                task: task.into(),
            },
            definition: revision.clone(),
            inputs: blob_digest(task.as_bytes()),
            output_contract: output_contract(),
            loss_policy,
        };
        Self {
            tasks: vec![
                (invocation("root", policy), vec![]),
                (invocation("child", LossPolicy::Hold), vec!["root".into()]),
                (invocation("solo", LossPolicy::Hold), vec![]),
            ],
            run,
        }
    }

    fn submissions(&self) -> Vec<PreviewSubmission<'_>> {
        self.tasks
            .iter()
            .map(|(invocation, predecessors)| PreviewSubmission {
                invocation,
                predecessors,
                retry: None,
            })
            .collect()
    }

    fn task(&self, name: &str) -> PreviewSubmission<'_> {
        self.submissions()
            .into_iter()
            .find(|task| task.invocation.id.task == name)
            .unwrap()
    }

    fn pins(&self) -> String {
        approved_plan_pins(&self.submissions()).unwrap()
    }

    fn revision(&self) -> &str {
        &self.tasks[0].0.id.revision
    }
}

fn attempts(admin: &mut Client, run: &str) -> i64 {
    admin
        .query_one(
            "SELECT count(*) FROM flow_native_v1.attempt WHERE run = $1",
            &[&run],
        )
        .unwrap()
        .get(0)
}

fn accept(store: &mut PostgresTasks, namespace: &str, claim: &Admission, value: i64) {
    let bundle = ResultBundle::new(
        namespace,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Integer(value)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let completion = Completion {
        commit: format!("local:{}", claim.fence.attempt),
        fence: claim.fence.clone(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    store.complete_bundle(&completion, &bundle).unwrap();
}

fn not_approved<T: std::fmt::Debug>(result: Result<T, Error>) {
    assert!(matches!(result, Err(Error::NotApproved)), "{result:?}");
}

#[test]
#[ignore = "disposable PostgreSQL database required; run tools/test-native-postgres.sh"]
fn approved_runs_admit_only_under_a_current_exact_approval() {
    let url = std::env::var("RUSTFLOW_TEST_POSTGRES").unwrap();
    let client = || Client::connect(&url, NoTls).unwrap();
    let deployment = Deployment {
        namespace: "workspace:r128:0123456789abcdef0123456789abcdef".into(),
        incarnation: "first".into(),
    };
    let namespace = deployment.namespace.clone();
    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &deployment).unwrap();
    let mut operator = PostgresTasks::attach(client(), deployment.clone()).unwrap();
    let mut worker = PostgresTasks::attach(client(), deployment.clone()).unwrap();
    let mut other = PostgresTasks::attach(client(), deployment.clone()).unwrap();
    let w1 = worker.register_worker("worker-1").unwrap();
    let w2 = other.register_worker("worker-2").unwrap();

    let alpha = Plan::new("alpha", "alpha plan", LossPolicy::RetrySafe);
    let beta = Plan::new("beta", "beta plan", LossPolicy::Hold);
    let gamma = Plan::new("gamma", "gamma plan", LossPolicy::Hold);

    // Generic submission cannot add a task to an approved-route run.
    assert!(matches!(
        operator.submit(&alpha.tasks[0].0),
        Err(Error::Rejected(Rejection::Invalid))
    ));

    // A submitted but never-approved run is refused at claim, generically
    // or through the approved route, before any attempt exists.
    assert!(operator.submit_approved_run(&gamma.submissions()).unwrap());
    assert!(!operator.submit_approved_run(&gamma.submissions()).unwrap());
    not_approved(worker.claim_approved(gamma.task("root"), &gamma.pins(), &w1, 30_000));
    not_approved(worker.claim(&gamma.tasks[0].0.id, &w1, 30_000));
    assert_eq!(attempts(&mut admin, &gamma.run), 0);

    let approved_alpha = operator.approve_run(&alpha.submissions()).unwrap();
    assert_eq!(approved_alpha.plan_pins, alpha.pins());
    assert_eq!(approved_alpha.state, ApprovalState::Approved);
    assert_eq!(
        operator.approve_run(&alpha.submissions()).unwrap(),
        approved_alpha
    );
    operator.approve_run(&beta.submissions()).unwrap();

    // A changed plan cannot be approved or claimed under the retained pins.
    let changed = Plan::new("alpha", "alpha plan", LossPolicy::Hold);
    assert!(matches!(
        operator.approve_run(&changed.submissions()),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        worker.claim_approved(alpha.task("solo"), &beta.pins(), &w1, 30_000),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    // The generic route never bypasses the approval.
    not_approved(worker.claim(&alpha.tasks[2].0.id, &w1, 30_000));
    assert_eq!(attempts(&mut admin, &alpha.run), 0);

    // Lost ready hints: discovery is the durable sweep, across both runs.
    let ready = worker.ready(None, 64).unwrap().ready;
    let roots: Vec<_> = ready
        .iter()
        .filter(|id| id.run != gamma.run)
        .map(|id| (id.run.as_str(), id.task.as_str()))
        .collect();
    assert_eq!(
        roots,
        [
            ("approved:alpha", "root"),
            ("approved:alpha", "solo"),
            ("approved:beta", "root"),
            ("approved:beta", "solo"),
        ]
    );
    // Lose both roots: short leases, never completed.
    let lost_alpha = worker
        .claim_approved(alpha.task("root"), &alpha.pins(), &w1, 200)
        .unwrap()
        .unwrap();
    let lost_beta = other
        .claim_approved(beta.task("root"), &beta.pins(), &w2, 200)
        .unwrap()
        .unwrap();
    assert_eq!((lost_alpha.fence.epoch, lost_beta.fence.epoch), (1, 1));
    // Independent work of both runs progresses through the same cohort.
    for (store, plan, who) in [(&mut worker, &alpha, &w1), (&mut other, &beta, &w2)] {
        let solo = store
            .claim_approved(plan.task("solo"), &plan.pins(), who, 30_000)
            .unwrap()
            .unwrap();
        accept(store, &namespace, &solo, 7);
    }

    // Recover on the database clock without a wake hint.
    let until = Instant::now() + Duration::from_secs(10);
    let mut recovered = Vec::new();
    while recovered.len() < 2 {
        for id in worker.expired(8).unwrap() {
            recovered.push((id.run.clone(), worker.recover_expired(&id).unwrap()));
        }
        assert!(Instant::now() < until, "leases did not expire");
        thread::sleep(Duration::from_millis(20));
    }
    recovered.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        recovered,
        [
            ("approved:alpha".to_string(), Recovery::Ready),
            ("approved:beta".to_string(), Recovery::Held),
        ]
    );

    // Revoke beta while a claim holds alpha's approval share lock in another
    // transaction; then revoke races a claim of beta under the claim locks.
    let mut holder = client();
    let mut tx = holder.transaction().unwrap();
    tx.query_one(
        "SELECT 1 FROM flow_native_v1.plan_approval WHERE run = $1 FOR UPDATE",
        &[&beta.run],
    )
    .unwrap();
    tx.execute(
        "INSERT INTO flow_native_v1.plan_revocation (namespace, run, revision, revoked_in, revoked_at_ms)
         VALUES ($1, $2, $3, 'first', 1)",
        &[&namespace, &beta.run, &beta.revision()],
    )
    .unwrap();
    let racing = thread::spawn({
        let url = url.clone();
        let deployment = deployment.clone();
        let beta = Plan::new("beta", "beta plan", LossPolicy::Hold);
        let w2 = w2.clone();
        move || {
            let mut racer =
                PostgresTasks::attach(Client::connect(&url, NoTls).unwrap(), deployment).unwrap();
            let started = Instant::now();
            let result = racer.claim_approved(beta.task("child"), &beta.pins(), &w2, 30_000);
            (started.elapsed(), result.map(|claim| claim.is_some()))
        }
    });
    thread::sleep(Duration::from_millis(300));
    tx.commit().unwrap();
    let (waited, result) = racing.join().unwrap();
    assert!(
        waited >= Duration::from_millis(250),
        "claim did not wait for the revocation"
    );
    not_approved(result);
    let revoked = operator.revoke_run(&beta.run, beta.revision()).unwrap();
    assert_eq!(revoked.state, ApprovalState::Revoked);
    not_approved(other.claim_approved(beta.task("child"), &beta.pins(), &w2, 30_000));
    // Re-approval after revocation is refused; revocation is final.
    not_approved(operator.approve_run(&beta.submissions()));

    // Approval records are immutable in SQL.
    for statement in [
        "UPDATE flow_native_v1.plan_approval SET task_count = task_count",
        "DELETE FROM flow_native_v1.plan_revocation",
        "TRUNCATE flow_native_v1.plan_approval CASCADE",
    ] {
        assert!(admin.batch_execute(statement).is_err(), "{statement}");
    }

    // Alpha's retry-safe root is admitted again at epoch 2; the original
    // fence cannot complete late. The newly unblocked child is found behind
    // the cursor by a fresh sweep.
    let retry = worker
        .claim_approved(alpha.task("root"), &alpha.pins(), &w1, 30_000)
        .unwrap()
        .unwrap();
    assert_eq!(retry.fence.epoch, 2);
    let late = ResultBundle::new(
        &namespace,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Integer(1)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    assert!(
        worker
            .complete_bundle(
                &Completion {
                    commit: format!("local:{}", lost_alpha.fence.attempt),
                    fence: lost_alpha.fence.clone(),
                    status: OutcomeStatus::Succeeded,
                    outcome: late.outcome_digest(),
                },
                &late,
            )
            .is_err()
    );
    accept(&mut worker, &namespace, &retry, 99);
    // A sweep continuing after alpha's last key cannot see the child.
    let page = worker.ready(Some(&alpha.tasks[2].0.id), 64).unwrap();
    assert!(page.ready.iter().all(|id| id.run != alpha.run));
    let fresh = worker.ready(None, 64).unwrap().ready;
    assert!(fresh.contains(&alpha.tasks[1].0.id));
    assert!(!fresh.iter().any(|id| id.run == beta.run));
    let child = worker
        .claim_approved(alpha.task("child"), &alpha.pins(), &w1, 30_000)
        .unwrap()
        .unwrap();
    assert_eq!(child.predecessors.len(), 1);
    assert_eq!(
        child.predecessors[0].commit,
        format!("local:{}", retry.fence.attempt)
    );
    accept(&mut worker, &namespace, &child, 99);
    // Beta's held root and blocked child keep their epoch-1 history.
    let beta_state: Vec<(String, String, i64)> = admin
        .query(
            "SELECT task, state, epoch FROM flow_native_v1.invocation WHERE run = $1 ORDER BY task",
            &[&beta.run],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect();
    assert_eq!(
        beta_state,
        [
            ("child".into(), "ready".into(), 0),
            ("root".into(), "held".into(), 1),
            ("solo".into(), "complete".into(), 1),
        ]
    );
    assert_eq!(attempts(&mut admin, &gamma.run), 0);

    // Inactive restore preserves and validates the records.
    drop((operator, worker, other));
    PostgresTasks::stage_restore_verified(&mut admin, &deployment).unwrap();
    PostgresTasks::validate_restore(&mut admin, &deployment).unwrap();
    let reader = PostgresTasks::attach(client(), deployment.clone()).unwrap();
    let records = reader.approved_runs().unwrap();
    assert_eq!(
        records
            .iter()
            .map(|record| (record.run.as_str(), record.state))
            .collect::<Vec<_>>(),
        [
            ("approved:alpha", ApprovalState::Approved),
            ("approved:beta", ApprovalState::Revoked),
        ]
    );
    // An approval whose pins do not match the retained invocations fails
    // inactive validation (rows can be appended, never changed).
    admin
        .execute(
            "INSERT INTO flow_native_v1.plan_approval
               (namespace, run, revision, plan_pins, task_count, approved_in, approved_at_ms)
             VALUES ($1, $2, $3, $4, 3, 'first', 1)",
            &[&namespace, &gamma.run, &gamma.revision(), &alpha.pins()],
        )
        .unwrap();
    assert!(matches!(
        PostgresTasks::validate_restore(&mut admin, &deployment),
        Err(Error::Invariant)
    ));
}
