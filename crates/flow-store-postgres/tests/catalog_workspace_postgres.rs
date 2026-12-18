//! R32-M5-02: one PostgreSQL workspace-catalog source reads every accepted
//! run of the deployment in one read-only snapshot.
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
    // Nothing accepted yet: refuse rather than publish an empty catalog.
    assert!(PostgresTasks::read_workspace_catalog_source(&mut reader, &deployment).is_err());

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
    assert_eq!(source.data_bindings, "retained-predecessors");
    let runs: Vec<_> = source.runs.iter().map(|r| r.run.as_str()).collect();
    assert_eq!(runs, ["adhoc", "nightly"]);
    assert!(!source.runs[0].receipts[0].succeeded);
    assert_eq!(source.runs[1].receipts.len(), 3);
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

    // More than sixteen accepted runs refuses instead of truncating.
    for n in 0..15 {
        let extra = invocation(&format!("extra-{n:02}"), "only");
        store.submit(&extra).unwrap();
        run_task(&mut store, &extra.id, true);
    }
    assert!(PostgresTasks::read_workspace_catalog_source(&mut reader, &deployment).is_err());
    // A stale deployment identity is refused, not read.
    let other = Deployment {
        incarnation: "other".into(),
        ..deployment.clone()
    };
    assert!(PostgresTasks::read_workspace_catalog_source(&mut reader, &other).is_err());
}
