use super::*;
use crate::test_scratch::Scratch;
use flow_model::{
    identity::blob_digest,
    result_bundle::{Coverage, EmptyOutputSlot, OutputEvidence, ProposedOutcome},
};

const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";

fn slot(key: char, asset: &str) -> EmptyOutputSlot {
    let hash = key.to_string().repeat(64);
    EmptyOutputSlot {
        coordinate: format!("asset_coordinate:sha256:{hash}"),
        binding: format!("asset_binding:sha256:{hash}"),
        asset: asset.into(),
    }
}

fn bundle(slots: &[EmptyOutputSlot]) -> ResultBundle {
    ResultBundle::new(
        WS,
        ProposedOutcome::Succeeded {
            returned: None,
            checks: vec![],
            outputs: slots
                .iter()
                .map(|s| OutputEvidence {
                    binding: s.binding.clone(),
                    coordinate: s.coordinate.clone(),
                    coverage: Coverage::CompletedEmpty,
                })
                .collect(),
        },
    )
    .unwrap()
}

#[test]
fn required_empty_outputs_commit_as_one_result_and_release_only_on_success() {
    let scratch = Scratch::new("required-empty-outputs");
    let path = scratch.path().join("source");
    let mut store = SqliteTaskStore::initialize(&path, WS).unwrap();
    let slots = [slot('a', "orders"), slot('b', "customers")];
    let contract = EmptyOutputContract::new(slots.to_vec()).unwrap();
    let invocation = Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: "rev".into(),
            task: "producer".into(),
        },
        definition: blob_digest(b"def"),
        inputs: blob_digest(b"inputs"),
        output_contract: contract.digest(),
        loss_policy: LossPolicy::Hold,
    };
    store.submit_empty_outputs(&invocation, &contract).unwrap();
    store.submit_empty_outputs(&invocation, &contract).unwrap();
    assert!(matches!(
        store.submit_scoped(&invocation, &contract.writes(WS).unwrap()),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let mut peer = SqliteTaskStore::open(&path).unwrap();
    let mut contender = invocation.clone();
    contender.id.task = "contender".into();
    let other = EmptyOutputContract::new(vec![slots[1].clone()]).unwrap();
    contender.output_contract = other.digest();
    peer.submit_empty_outputs(&contender, &other).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let permit = store
        .claim(&invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    let command = |bundle: &ResultBundle| Completion {
        fence: permit.fence.clone(),
        commit: "result".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    let partial = bundle(&slots[..1]);
    let mut wrong = slots.clone();
    wrong[1].binding = slots[0].binding.clone();
    for rejected in [partial, bundle(&wrong)] {
        assert!(matches!(
            store.complete_empty_outputs(&command(&rejected), &rejected),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
    }
    let complete = bundle(&slots);
    let request = command(&complete);
    assert!(matches!(
        store.complete(&request),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    store.conn.execute_batch("CREATE TEMP TRIGGER reject_result AFTER INSERT ON accepted BEGIN SELECT RAISE(ABORT, 'fixture'); END;").unwrap();
    assert!(matches!(
        store.complete_empty_outputs(&request, &complete),
        Err(CommandError::Sqlite(_))
    ));
    assert!(peer.lookup_bundle("result").unwrap().is_none());
    assert!(peer.lookup("result").unwrap().is_none());
    assert!(peer.pending_outcomes(8).unwrap().is_empty());
    assert!(
        peer.claim(&contender.id, &worker, 60_000)
            .unwrap()
            .is_none()
    );
    store
        .conn
        .execute_batch("DROP TRIGGER reject_result")
        .unwrap();
    let receipt = store.complete_empty_outputs(&request, &complete).unwrap();
    assert_eq!(
        peer.lookup_bundle("result").unwrap(),
        Some(complete.clone())
    );
    assert_eq!(peer.pending_outcomes(8).unwrap(), ["result"]);
    assert!(
        peer.claim(&contender.id, &worker, 60_000)
            .unwrap()
            .is_some()
    );
    assert_eq!(
        peer.complete_empty_outputs(&request, &complete).unwrap(),
        receipt
    );
    store.deactivate().unwrap();
    let restored =
        SqliteTaskStore::restore_inactive(&path, &scratch.path().join("restored")).unwrap();
    assert_eq!(restored.lookup_bundle("result").unwrap(), Some(complete));
    store
        .conn
        .execute(
            "UPDATE invocation SET empty_output_contract = NULL WHERE task = 'producer'",
            [],
        )
        .unwrap();
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &scratch.path().join("invalid")),
        Err(CommandError::Format)
    ));
}
