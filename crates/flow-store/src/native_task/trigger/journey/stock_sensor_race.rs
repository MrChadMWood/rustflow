//! R32-P09 on the stock SQLite format: two fenced ordinary evaluators that
//! read one cursor revision race their complete acceptance (cursor, catalog
//! cut, request intent and receipt) on separate connections.

use super::*;
use std::sync::Barrier;

const ROUNDS: usize = 3;

struct Offer {
    occurrence: String,
    source: String,
    cursor: TriggerCursor,
    next: u8,
    cut: CatalogTaskCut,
    invocation: Invocation,
    completion: Completion,
    bundle: ResultBundle,
}

impl Offer {
    fn origin<'a>(&'a self, deployment: &'a Deployment) -> SensorEvaluationOrigin<'a> {
        SensorEvaluationOrigin {
            deployment,
            trigger: TRIGGER,
            occurrence: &self.occurrence,
            cursor: &self.cursor,
            source_input: &self.source,
        }
    }

    fn complete(
        &self,
        store: &mut SqliteTaskStore,
        deployment: &Deployment,
        cas: Option<&LocalArtifacts>,
    ) -> Result<Receipt> {
        store.complete_catalog_sensor(
            &self.origin(deployment),
            &[&self.cut],
            &self.invocation,
            &self.completion,
            &self.bundle,
            cas.map(|cas| (cas, deadline())),
        )
    }
}

/// Each contender has its own occurrence, claim, owner-selected target and
/// next cursor, but the same request key: a late loser must not be able to
/// overwrite or duplicate the winner's logical request.
#[allow(clippy::too_many_arguments)]
fn offer(
    store: &mut SqliteTaskStore,
    cas: &LocalArtifacts,
    deployment: &Deployment,
    cursor: &TriggerCursor,
    round: usize,
    side: &str,
    next: u8,
    key: &str,
) -> Offer {
    let cut = CatalogTaskCut {
        task: "load".into(),
        definition: blob_digest(b"load"),
        inputs: blob_digest(format!("load-input-{round}-{side}").as_bytes()),
        output_contract: crate::native_task::local_preview::output_contract(),
    };
    let occurrence = format!("poll-{round}-{side}");
    let source = blob_digest(b"source-input");
    let invocation = SensorEvaluationOrigin {
        deployment,
        trigger: TRIGGER,
        occurrence: &occurrence,
        cursor,
        source_input: &source,
    }
    .catalog_invocation("poll", &blob_digest(b"poll"), &[&cut])
    .unwrap();
    store.submit(&invocation).unwrap();
    let worker = store
        .register_worker(&format!("sensor-{round}-{side}"))
        .unwrap();
    let claim = store
        .claim(&invocation.id, &worker, 30_000)
        .unwrap()
        .unwrap();
    let bytes = serde_json::to_vec(&json!({
        "format": "sensor-evaluation-v1", "next_cursor": [next],
        "requests": [{"key": key, "catalog_cut": cut.digest().unwrap()}],
    }))
    .unwrap();
    let bundle = ResultBundle::new(
        WORKSPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(
                cas.install(bytes.as_slice(), 2048, deadline()).unwrap(),
            )),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    Offer {
        completion: Completion {
            fence: claim.fence,
            commit: format!("sensor-{round}-{side}"),
            status: OutcomeStatus::Succeeded,
            outcome: bundle.outcome_digest(),
        },
        occurrence,
        source,
        cursor: cursor.clone(),
        next,
        cut,
        invocation,
        bundle,
    }
}

fn cut_published(store: &SqliteTaskStore, cut: &CatalogTaskCut) -> bool {
    store
        .conn
        .query_row(
            "SELECT EXISTS (SELECT 1 FROM catalog_task_cut WHERE digest = ?1)",
            [cut.digest().unwrap()],
            |row| row.get(0),
        )
        .unwrap()
}

/// Both contenders open their own writer and verify their CAS result before
/// the barrier. A third connection holds the SQLite write lock across the
/// release, so both acceptances are issued against the same revision before
/// either can commit. Exactly one may advance it; the other is stale and
/// leaves no evaluation, catalog cut, intent, receipt or run.
#[test]
fn stock_sensor_evaluations_of_one_cursor_revision_have_one_winner() {
    let scratch = Scratch::new("stock-sensor-race");
    let root = scratch.path();
    let path = root.join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, WORKSPACE).unwrap();
    let checkpoint = capture(&mut store);
    let cas = LocalArtifacts::initialize(root, WORKSPACE).unwrap();
    let deployment = store.deployment().clone();
    let mut winners = Vec::new();
    for round in 0..ROUNDS {
        let before = progress(&store);
        assert_eq!(before.cursor.revision, round as i64);
        let key = format!("load-round-{round}");
        let offers = [("left", 10), ("right", 20)].map(|(side, next)| {
            offer(
                &mut store,
                &cas,
                &deployment,
                &before.cursor,
                round,
                side,
                next + round as u8,
                &key,
            )
        });
        // The evaluator claims are not trigger progress.
        assert_eq!(progress(&store), before);

        let barrier = Barrier::new(3);
        let mut gate = rusqlite::Connection::open(&path).unwrap();
        let race = thread::scope(|scope| {
            let racers = offers.each_ref().map(|offer| {
                let (path, barrier, deployment) = (&path, &barrier, &deployment);
                scope.spawn(move || {
                    let mut writer = SqliteTaskStore::open(path).unwrap();
                    let cas = LocalArtifacts::open(path.parent().unwrap(), WORKSPACE).unwrap();
                    barrier.wait();
                    offer.complete(&mut writer, deployment, Some(&cas))
                })
            });
            let lock = gate
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .unwrap();
            barrier.wait();
            thread::sleep(Duration::from_millis(200));
            lock.rollback().unwrap();
            racers.map(|racer| racer.join().unwrap())
        });
        let (winner, loser, receipt) = match race {
            [Ok(receipt), Err(CommandError::Rejected(Rejection::Stale))] => (0, 1, receipt),
            [Err(CommandError::Rejected(Rejection::Stale)), Ok(receipt)] => (1, 0, receipt),
            unexpected => panic!("expected one cursor winner and one stale loser: {unexpected:?}"),
        };
        let (winner, loser) = (&offers[winner], &offers[loser]);
        assert_eq!(receipt.completion, winner.completion);

        let accepted = TriggerCursor {
            revision: before.cursor.revision + 1,
            value: vec![winner.next],
        };
        let expected_request = TriggerRequest::for_catalog_task(&key, &winner.cut).unwrap();
        let after = progress(&store);
        assert_eq!(after.cursor, accepted);
        assert_eq!(after.checkpoint, checkpoint);
        let mut counts = before.counts;
        // One evaluation, link, intent, cut, binding, receipt and event.
        for count in &mut counts[..7] {
            *count += 1;
        }
        assert_eq!(after.counts, counts);
        assert_eq!(
            store.lookup(&winner.completion.commit).unwrap(),
            Some(receipt.clone())
        );
        assert_eq!(store.lookup(&loser.completion.commit).unwrap(), None);
        assert_eq!(
            store
                .lookup_trigger_evaluation(TRIGGER, &winner.occurrence)
                .unwrap()
                .unwrap()
                .requests,
            vec![expected_request.clone()]
        );
        assert_eq!(
            store
                .lookup_trigger_evaluation(TRIGGER, &loser.occurrence)
                .unwrap(),
            None
        );
        assert!(cut_published(&store, &winner.cut));
        assert!(!cut_published(&store, &loser.cut));
        let pending = store.pending_trigger_requests(8).unwrap();
        let [intent] = pending.as_slice() else {
            panic!("expected one pending intent, got {pending:?}");
        };
        assert_eq!(intent.request, expected_request);

        // The loser's retry still names the superseded revision; replaying the
        // winner from metadata returns its original receipt. Neither moves.
        let mut retry = SqliteTaskStore::open(&path).unwrap();
        assert!(matches!(
            loser.complete(&mut retry, &deployment, Some(&cas)),
            Err(CommandError::Rejected(Rejection::Stale))
        ));
        assert_eq!(
            winner.complete(&mut retry, &deployment, None).unwrap(),
            receipt
        );
        assert_eq!(
            retry
                .catalog_sensor_cursor(TRIGGER, &winner.occurrence)
                .unwrap(),
            (before.cursor.clone(), Some(receipt))
        );
        assert_eq!(progress(&store), after);

        // Exactly one logical run plans the winner's exact target.
        let run = retry
            .create_or_get_trigger_run(TRIGGER, &intent.request)
            .unwrap();
        let root_task = retry.plan_catalog_trigger_task(&run).unwrap().unwrap();
        assert_eq!(
            Some(root_task.id.revision.as_str()),
            winner.cut.digest().as_deref()
        );
        assert_eq!(root_task.inputs, winner.cut.inputs);
        retry.acknowledge_trigger_request(&run).unwrap();
        assert!(retry.pending_trigger_requests(8).unwrap().is_empty());
        winners.push(run);
    }
    drop(store);
    let reopened = SqliteTaskStore::open(&path).unwrap();
    let final_progress = progress(&reopened);
    assert_eq!(final_progress.cursor.revision, ROUNDS as i64);
    let n = ROUNDS as i64;
    assert_eq!(final_progress.counts, [n, n, n, n, n, n + 1, n + 1, n, 0]);
    for run in winners {
        assert_eq!(
            reopened
                .lookup_trigger_run(TRIGGER, &run.request.key)
                .unwrap(),
            Some(run)
        );
    }
}
