//! R32-M5-02: one PostgreSQL workspace-catalog source reads every retained
//! invocation, attempt and worker of the deployment, with their lifecycle
//! records, in one read-only snapshot.
use std::time::Duration;

use flow_model::identity::blob_digest;
use flow_model::native_task::{
    Completion, Deployment, Invocation, InvocationId, LossPolicy, OutcomeStatus, TaskCommands,
};
use flow_model::result_bundle::{ProposedOutcome, ResultBundle, ReturnValue};
use flow_store_postgres::PostgresTasks;
use postgres::{Client, Config, NoTls};

fn invocation(run: &str, task: &str) -> Invocation {
    Invocation {
        id: InvocationId {
            run: run.into(),
            revision: blob_digest(b"workspace revision"),
            task: task.into(),
        },
        definition: blob_digest(task.as_bytes()),
        inputs: blob_digest(b"pinned static inputs"),
        output_contract: blob_digest(b"ordinary"),
        loss_policy: LossPolicy::Hold,
    }
}

#[test]
#[ignore = "disposable PostgreSQL database required; run tools/test-native-postgres.sh"]
fn workspace_source_reads_every_run_and_retained_predecessors_once() {
    let profile: Config = std::env::var("RUSTFLOW_TEST_POSTGRES")
        .expect("fresh disposable PostgreSQL database required")
        .parse()
        .unwrap();
    let client = || {
        let mut config = profile.clone();
        config
            .connect_timeout(Duration::from_secs(5))
            .options("-c statement_timeout=15000")
            .connect(NoTls)
            .unwrap()
    };
    let deployment = Deployment {
        namespace: "workspace:r128:0123456789abcdef0123456789abcdef".into(),
        incarnation: "workspace-catalog-test".into(),
    };
    PostgresTasks::initialize(&mut client(), &deployment).unwrap();
    let mut reader: Client = client();
    // An empty deployment is a valid, empty source.
    let empty = PostgresTasks::read_workspace_catalog_source(&mut reader, &deployment).unwrap();
    assert!(empty.invocations.is_empty() && empty.lifecycle);

    let mut store = PostgresTasks::attach(client(), deployment.clone()).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let run_task = |store: &mut PostgresTasks, id: &InvocationId, ok: bool| {
        let admission = store.claim(id, &worker, 60_000).unwrap().unwrap();
        let commit = format!("commit-{}-{}", id.run, id.task);
        if ok {
            let bundle = ResultBundle::new(
                &deployment.namespace,
                ProposedOutcome::Succeeded {
                    returned: Some(ReturnValue::Integer(1)),
                    outputs: vec![],
                    checks: vec![],
                },
            )
            .unwrap();
            let request = Completion {
                fence: admission.fence,
                commit,
                status: OutcomeStatus::Succeeded,
                outcome: bundle.outcome_digest(),
            };
            store.complete_bundle(&request, &bundle).unwrap();
        } else {
            store
                .complete(&Completion {
                    fence: admission.fence,
                    commit,
                    status: OutcomeStatus::Failed,
                    outcome: blob_digest(b"failure"),
                })
                .unwrap();
        }
    };
    // nightly: raw -> prepare -> totals (two hops); adhoc: one failure.
    let raw = invocation("nightly", "raw");
    let prepare = invocation("nightly", "prepare");
    let totals = invocation("nightly", "totals");
    store.submit(&raw).unwrap();
    store.submit_after(&prepare, None, &["raw".into()]).unwrap();
    store
        .submit_after(&totals, None, &["prepare".into()])
        .unwrap();
    for id in [&raw.id, &prepare.id, &totals.id] {
        run_task(&mut store, id, true);
    }
    let adhoc = invocation("adhoc", "check");
    store.submit(&adhoc).unwrap();
    run_task(&mut store, &adhoc.id, false);

    let source = PostgresTasks::read_workspace_catalog_source(&mut reader, &deployment).unwrap();
    assert_eq!(source.deployment, deployment);
    assert_eq!(source.data_bindings, "retained_predecessors");
    assert!(source.validate());
    let runs: Vec<_> = source
        .invocations
        .iter()
        .map(|i| (i.id.run.as_str(), i.id.task.as_str()))
        .collect();
    assert_eq!(
        runs,
        [
            ("adhoc", "check"),
            ("nightly", "prepare"),
            ("nightly", "raw"),
            ("nightly", "totals")
        ]
    );
    assert!(!source.receipts[0].succeeded);
    assert_eq!(source.receipts.len(), 4);
    assert_eq!(source.invocations[1].predecessors, ["raw"]);
    // Lifecycle records come from the same snapshot.
    assert!(
        source
            .invocations
            .iter()
            .all(|i| i.submitted_at_ms.is_some())
    );
    for attempt in &source.attempts {
        let l = &attempt.lifecycle;
        assert!(l.ready_at_ms.is_some() && l.ready_at_ms <= l.claimed_at_ms);
        assert_eq!(l.ended_as.as_deref(), Some("complete"));
        assert!(l.ended_at_ms >= l.claimed_at_ms);
    }
    assert_eq!(source.workers.len(), 1);
    assert!(source.workers[0].registered_at_ms.is_some());
    let edges: Vec<_> = source
        .edges
        .iter()
        .map(|e| {
            assert!(e.input.is_none());
            assert_eq!(
                e.consumer_commit,
                format!("commit-nightly-{}", e.consumer.task)
            );
            assert_eq!(
                e.upstream_commit,
                format!("commit-nightly-{}", e.upstream.task)
            );
            (e.consumer.task.as_str(), e.upstream.task.as_str())
        })
        .collect();
    assert_eq!(edges, [("prepare", "raw"), ("totals", "prepare")]);
    // Scalar returns are not asset materializations.
    assert!(source.partitions.is_empty());

    // Unaccepted work is retained: a claimed invocation is active.
    let running = invocation("later", "running");
    store.submit(&running).unwrap();
    store.claim(&running.id, &worker, 60_000).unwrap().unwrap();
    let source = PostgresTasks::read_workspace_catalog_source(&mut reader, &deployment).unwrap();
    let active = source
        .attempts
        .iter()
        .find(|a| source.invocations[a.invocation].id == running.id)
        .unwrap();
    assert!(active.lifecycle.claimed_at_ms.is_some() && active.lifecycle.ended_as.is_none());
    // A stale deployment identity is refused, not read.
    let other = Deployment {
        incarnation: "other".into(),
        ..deployment.clone()
    };
    assert!(PostgresTasks::read_workspace_catalog_source(&mut reader, &other).is_err());
}
