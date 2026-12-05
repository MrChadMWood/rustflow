//! Positive prerequisite for a protected sliced acceptance, not an alternative
//! way to complete a protected attempt. No such attempt is launched here.
use super::*;

pub(crate) fn check(
    fixed: FixedSelection<'_, '_>,
    eligible: &PartitionSelection,
    blocked: &PartitionSelection,
    predecessor: &Value,
) {
    let source = BACKFILL_SOURCE.as_bytes();
    assert_eq!(fixed.bind(blocked, source).err(), Some(NOT_ELIGIBLE));
    let selected = fixed.bind(eligible, source).unwrap();
    let limits = fixed.profile.limits;
    let evidence = json::parse(&selected.inputs, limits).unwrap();
    let destination = &evidence["destination"];
    let port = &evidence["port"];
    let executable = &evidence["executable"];
    assert_eq!(destination["utc_start"], "1551600");
    assert_eq!(destination["slice"]["partition"], object!(eligible));
    assert_eq!(evidence["cut"], *fixed.cut);
    assert_eq!(evidence["predecessor"]["materialization"], *predecessor);
    assert_eq!(
        selected.invocation.inputs,
        identity::blob_digest(&selected.inputs)
    );
    assert_eq!(
        port["owner"]["definition_id"],
        evidence["executable"]["definition"]
    );
    assert_eq!(port["owner"]["task_path"], "up");
    assert_eq!(port["name"], "other");

    let mut other_port = port.clone();
    other_port["name"] = "result".into();
    assert_eq!(
        resolve_output(&fixed, destination, &other_port, executable).err(),
        Some(REFUSED)
    );
    let report = json::parse(fixed.retained, limits).unwrap();
    let neighbor = &report["requested"][2];
    assert_eq!(neighbor["slice"]["partition"], object!(blocked));
    assert_eq!(neighbor["decision"], "blocked_predecessor");
    let neighboring_output = resolve_output(
        &fixed,
        &object!({"asset":destination["asset"],"binding":neighbor["asset_binding"],"slice":neighbor["slice"]}),
        port,
        executable,
    )
    .unwrap();
    let slot = selected.required.as_ref().unwrap();
    assert_ne!(neighboring_output.binding, slot.binding);
    assert_ne!(neighboring_output.coordinate, slot.coordinate);

    // The namespace comes from the revalidated checked workspace cut. The
    // candidate has the real required output digest from its creation.
    let workspace = text(&fixed.cut["namespace"]).unwrap();
    let contract = MaterializedOutputContract::new_scoped(vec![slot.clone()]).unwrap();
    assert!(contract.is_sliced());
    assert_eq!(contract.digest(), selected.invocation.output_contract);
    assert_eq!(
        &contract.writes(workspace).unwrap(),
        selected.protected.writes()
    );
    let scratch = Scratch::new("backfill-sliced-acceptance");
    let database = scratch.path().join("native.sqlite");
    let mut native = SqliteTaskStore::initialize(&database, workspace).unwrap();
    assert_eq!(native.deployment().namespace, workspace);
    let worker = native.register_worker("sliced-prerequisite").unwrap();
    let id = &selected.invocation.id;
    let raw = rusqlite::Connection::open(&database).unwrap();
    let counts = || {
        raw.query_row(
            "SELECT (SELECT count(*) FROM invocation), (SELECT count(*) FROM attempt),
                    (SELECT count(*) FROM write_reservation), (SELECT count(*) FROM accepted)",
            [],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                ))
            },
        )
        .unwrap()
    };
    assert!(matches!(
        native.submit_protected_materialized_outputs(
            &selected.invocation,
            &contract,
            &selected.protected
        ),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert!(
        native
            .claim_protected(id, &worker, LEASE_MS, &selected.protected)
            .unwrap()
            .is_none()
    );
    assert_eq!(counts(), (0, 0, 0, 0));

    // Only the standalone submission is installed; no launch or conversion of
    // protected work has happened. A native write reservation is not itself
    // the protected operation binding.
    native
        .submit_materialized_outputs(&selected.invocation, &contract)
        .unwrap();
    drop(native);
    let mut native = SqliteTaskStore::open(&database).unwrap();
    let rebound = fixed.bind(eligible, source).unwrap();
    assert_eq!(rebound.invocation, selected.invocation);
    assert_eq!(rebound.inputs, selected.inputs);
    assert_eq!(rebound.protected, selected.protected);
    assert_eq!(rebound.required, selected.required);
    assert_eq!(rebound.worker, selected.worker);
    let retained: (String, Option<String>) = raw
        .query_row(
            "SELECT required_outputs, protected_binding FROM invocation",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(retained, (contract.canonical_json(), None));
    assert!(matches!(
        native.submit_protected(&rebound.invocation, &rebound.protected),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(
        native
            .claim_protected(id, &worker, LEASE_MS, &rebound.protected)
            .unwrap()
            .is_none()
    );
    assert_eq!(counts(), (1, 0, 0, 0));

    let admission = native.claim(id, &worker, LEASE_MS).unwrap().unwrap();
    assert_eq!(admission.fence.deployment.namespace, workspace);
    let (bundle, cas) =
        execute_and_stage(&fixed, &rebound, &admission, &mut native, scratch.path());
    let [output] = bundle.materialized_outputs().unwrap() else {
        panic!("expected one selected output")
    };
    let Coverage::Materialized(reference) = &output.coverage else {
        panic!("expected materialized coverage")
    };
    assert!(contract.matches(&bundle));
    let command = |proposal: &ResultBundle| Completion {
        fence: admission.fence.clone(),
        commit: format!("backfill-sliced:{}", admission.fence.attempt),
        status: OutcomeStatus::Succeeded,
        outcome: proposal.outcome_digest(),
    };
    let completion = command(&bundle);
    let deadline = || Instant::now() + Duration::from_secs(5);
    // All substitutions are otherwise admissible envelopes; the two crossed
    // pairs refer to genuine workspace records and reuse the verified bytes.
    for (binding, coordinate) in [
        (neighboring_output.binding, slot.coordinate.clone()),
        (slot.binding.clone(), neighboring_output.coordinate),
    ] {
        let crossed = materialized_bundle(workspace, binding, coordinate, reference.clone());
        assert!(matches!(
            native.complete_local_materializations(
                &command(&crossed),
                &crossed,
                &cas,
                32,
                deadline()
            ),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
    }
    let missing = materialized_bundle(
        workspace,
        slot.binding.clone(),
        slot.coordinate.clone(),
        ArtifactRef::local(workspace, &identity::blob_digest(b"21"), 2).unwrap(),
    );
    assert!(matches!(
        native.complete_local_materializations(&command(&missing), &missing, &cas, 32, deadline()),
        Err(CommandError::Artifact(Error("ARTIFACT_UNAVAILABLE")))
    ));
    let mut crossed_fence = completion.clone();
    crossed_fence.fence.epoch += 1;
    assert!(matches!(
        native.complete_local_materializations(&crossed_fence, &bundle, &cas, 32, deadline()),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        native.complete(&completion),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let released = || {
        raw.query_row(
            "SELECT released FROM write_reservation WHERE epoch = ?1",
            [admission.fence.epoch],
            |r| r.get::<_, bool>(0),
        )
        .unwrap()
    };
    assert_eq!(counts(), (1, 1, 1, 0));
    assert!(!released());
    assert!(
        native
            .materializations(&completion.commit)
            .unwrap()
            .is_empty()
    );
    assert!(native.pending_outcomes(2).unwrap().is_empty());

    // Discard the reply; reopen without a worker or artifact verification
    // budget. Only exact replay of the original fence and outcome can resolve.
    native
        .complete_local_materializations(&completion, &bundle, &cas, 32, deadline())
        .unwrap();
    drop(native);
    let mut reopened = SqliteTaskStore::open(&database).unwrap();
    let receipt = reopened.lookup(&completion.commit).unwrap().unwrap();
    assert_eq!(receipt.completion, completion);
    assert_eq!(
        reopened
            .complete_local_materializations(&completion, &bundle, &cas, 0, Instant::now())
            .unwrap(),
        receipt
    );
    assert!(matches!(
        reopened.complete_local_materializations(&crossed_fence, &bundle, &cas, 0, Instant::now()),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(
        reopened.lookup_bundle(&completion.commit).unwrap(),
        Some(bundle.clone())
    );
    let materializations = reopened.materializations(&completion.commit).unwrap();
    let [accepted] = materializations.as_slice() else {
        panic!("expected exactly one accepted materialization")
    };
    assert_eq!(accepted.commit, completion.commit);
    assert_eq!(accepted.binding, slot.binding);
    assert_eq!(accepted.coordinate, slot.coordinate);
    assert_eq!(&accepted.artifact, reference);
    assert_eq!(cas.read_verified(reference, 32, deadline()).unwrap(), b"20");
    assert!(reopened.checks(&completion.commit).unwrap().is_empty());
    assert!(reopened.inspect_hold(id).unwrap().is_none());
    assert_eq!(
        reopened.pending_outcomes(2).unwrap(),
        [completion.commit.as_str()]
    );
    assert!(reopened.claim(id, &worker, LEASE_MS).unwrap().is_none());
    assert!(released());
    assert_eq!(counts(), (1, 1, 1, 1));
    eprintln!(
        "standalone sliced prerequisite: workspace={workspace} utc=1551600 attempt={} epoch={} commit={} accepted={} protected=Invalid-before-dispatch",
        completion.fence.attempt, completion.fence.epoch, completion.commit, accepted.id,
    );
}

#[test]
#[ignore = "offline private executor fixture: set RF_BACKFILL_PYTHON to absolute CPython 3.13+"]
fn bounded_backfill_sliced_acceptance_requires_a_retained_protected_output_association() {
    fixture(PartitionPlannerFixture::Backfill(Some(
        Handoff::SlicedAcceptance,
    )));
}
