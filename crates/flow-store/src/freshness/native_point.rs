//! Private composition fixture. No native writer or reader accepts this operand.
use super::{Claim, assess_prefix, instant, unknown};
use crate::{
    native_artifacts::LocalArtifacts,
    native_task::{CommandError, SqliteTaskStore},
    test_scratch::Scratch,
};
use flow_model::{
    check::{CheckSubject, Verdict},
    identity::blob_digest,
    native_task::{
        Completion, Deployment, Invocation, InvocationId, LossPolicy, OutcomeStatus, Receipt,
        TaskCommands,
    },
    result_bundle::{
        CheckSlot, CheckedOutputContract, Coverage, EmptyOutputSlot, MaterializedOutputContract,
        NativeMaterialization, OutputEvidence, ProposedCheck, ProposedOutcome, ResultBundle,
    },
};
use serde_json::{Value, json as object};
use std::{
    fs,
    os::unix::fs::DirBuilderExt,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

#[path = "observed_sample.rs"]
mod observed_sample;
#[path = "source_binding.rs"]
pub(super) mod source_binding;

const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
// Independent fixture pins. The producer reads an explicit source declaration;
// neither its result bytes nor any native clock is used to infer the prefix.
const SOURCE: &[u8] = br#"{"rows":[],"observed_at":110,"complete_before":100}"#;
const SOURCE_PIN: &str = "sha256:c8c45ced8a643249e1dcd86c651849fa32565bf88f8714f12db549a713b1deed";

struct PrefixPolicy<'a> {
    deployment: &'a Deployment,
    producer: &'a InvocationId,
    output: &'a EmptyOutputSlot,
    source_pin: &'a str,
    required_complete_before: u64,
    expires_at: u64,
}

// Trusted fixture handoff, not an authenticated native record or a format
// proposal. The producer constructs it before releasing the accepted receipt.
struct Testimony<'a> {
    claim: Claim<'a>,
    completion: &'a Completion,
    subject: CheckSubject,
}

#[derive(Debug, PartialEq, Eq)]
struct ExactPoint {
    materialization: NativeMaterialization,
    accepted: Receipt,
    evaluation: Option<(Receipt, Vec<ProposedCheck>)>,
}

// Same exact immutable read primitives and receipt-before-check order as
// catalog check-sqlite. Only a read-only store is supplied by the fixture.
fn exact_point(
    read: &SqliteTaskStore,
    commit: &str,
    version: &str,
    evaluation_commit: &str,
) -> Result<Option<ExactPoint>, CommandError> {
    let Some(materialization) = read
        .materializations(commit)?
        .into_iter()
        .find(|m| m.id == version)
    else {
        return Ok(None);
    };
    let accepted = read.lookup(commit)?.ok_or(CommandError::Format)?;
    let subject = materialization.check_subject();
    let evaluation = if let Some(receipt) = read.lookup(evaluation_commit)? {
        let checks = read
            .checks(evaluation_commit)?
            .into_iter()
            .filter(|check| check.subject == subject)
            .collect();
        Some((receipt, checks))
    } else {
        None
    };
    Ok(Some(ExactPoint {
        materialization,
        accepted,
        evaluation,
    }))
}

fn freshness(
    point: &ExactPoint,
    policy: &PrefixPolicy<'_>,
    testimony: Option<&Testimony<'_>>,
    evaluated_at: u64,
) -> Value {
    let Some(testimony) = testimony else {
        return unknown("NO_SOURCE_TESTIMONY");
    };
    let accepted = &point.accepted.completion;
    let output = &point.materialization;
    if policy.deployment != &accepted.fence.deployment
        || policy.producer != &accepted.fence.invocation
        || policy.output.binding != output.binding
        || policy.output.coordinate != output.coordinate
        || testimony.completion != accepted
        || testimony.subject != output.check_subject()
        || testimony.claim.coordinate != output.coordinate
        || testimony.claim.snapshot != policy.source_pin
    {
        return unknown("TESTIMONY_NOT_BOUND");
    }
    match assess_prefix(
        &testimony.claim,
        policy.required_complete_before,
        policy.expires_at,
        evaluated_at,
    ) {
        Ok((status, reaches_horizon)) => {
            object!({"status":status,"reaches_horizon":reaches_horizon})
        }
        Err(reason) => unknown(reason),
    }
}

#[test]
fn native_point_freshness_needs_bound_source_testimony_even_with_pass() {
    let scratch = Scratch::new("native-point-freshness");
    let db = scratch.path().join("native.sqlite");
    let cas_root = scratch.path().join("cas");
    fs::DirBuilder::new().mode(0o700).create(&cas_root).unwrap();
    let cas = LocalArtifacts::initialize(&cas_root, WS).unwrap();
    let mut writer = SqliteTaskStore::initialize(&db, WS).unwrap();
    let worker = writer.register_worker("producer").unwrap();
    let deadline = || Instant::now() + Duration::from_secs(10);
    let slot = |asset: &str| EmptyOutputSlot {
        coordinate: format!("asset_coordinate:{}", blob_digest(asset.as_bytes())),
        binding: format!("asset_binding:{}", blob_digest(asset.as_bytes())),
        asset: asset.into(),
    };
    let orders = slot("orders");
    let diagnostics = slot("quality-report");
    let outputs =
        |slot: &EmptyOutputSlot| MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
    let orders_contract = outputs(&orders);
    let invocation = |task: &str, output_contract: String| Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: "rev".into(),
            task: task.into(),
        },
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"inputs"),
        output_contract,
        loss_policy: LossPolicy::Hold,
    };
    let original = invocation("produce-v1", orders_contract.digest());
    let deployment = writer.deployment().clone();
    let policy = PrefixPolicy {
        deployment: &deployment,
        producer: &original.id,
        output: &orders,
        source_pin: SOURCE_PIN,
        required_complete_before: 100,
        expires_at: 120,
    };
    let evaluated_at = 110; // Explicit Unix-second fixture clock, not the receipt clock.

    let source: Value = serde_json::from_slice(SOURCE).unwrap();
    let rows = serde_json::to_vec(&source["rows"]).unwrap();
    let artifact = cas.install(rows.as_slice(), 32, deadline()).unwrap();
    let bundle = |slot: &EmptyOutputSlot, checks| {
        ResultBundle::new(
            WS,
            ProposedOutcome::Succeeded {
                returned: None,
                outputs: vec![OutputEvidence {
                    coordinate: slot.coordinate.clone(),
                    binding: slot.binding.clone(),
                    coverage: Coverage::Materialized(artifact.clone()),
                }],
                checks,
            },
        )
        .unwrap()
    };
    let claim_completion = |store: &mut SqliteTaskStore,
                            inv: &Invocation,
                            commit: &str,
                            bundle: &ResultBundle| Completion {
        fence: store
            .claim(&inv.id, &worker, 60_000)
            .unwrap()
            .unwrap()
            .fence,
        commit: commit.into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    let accept = |store: &mut SqliteTaskStore, completion, bundle| {
        store
            .complete_local_materializations(completion, bundle, &cas, 32, deadline())
            .unwrap()
    };

    writer
        .submit_materialized_outputs(&original, &orders_contract)
        .unwrap();
    let data = bundle(&orders, vec![]);
    let old = claim_completion(&mut writer, &original, "orders-v1", &data);
    let subject =
        NativeMaterialization::from_accepted_bundle(&old.commit, &data)[0].check_subject();
    let snapshot = blob_digest(SOURCE);
    let observed_at = instant(&source["observed_at"]).unwrap();
    let complete_before = instant(&source["complete_before"]).unwrap();
    assert!(complete_before <= observed_at);
    let testimony = Testimony {
        claim: Claim {
            snapshot: &snapshot,
            coordinate: &orders.coordinate,
            observed_at,
            complete_before,
        },
        completion: &old,
        subject: subject.clone(),
    };
    let receipt = accept(&mut writer, &old, &data);
    // A real local wall-clock sample on receipt, not a claimed acceptance
    // timestamp (the ordinary native receipt does not retain one).
    let receipt_observed_at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();

    let quality = ProposedCheck {
        contract: format!("contract:{}", blob_digest(b"quality")),
        subject: subject.clone(),
        verdict: Verdict::Pass,
    };
    let pin = CheckedOutputContract::new(
        outputs(&diagnostics),
        vec![CheckSlot {
            contract: quality.contract.clone(),
            subject_commit: old.commit.clone(),
            subject: subject.clone(),
        }],
    )
    .unwrap();
    let evaluator = invocation("evaluate-v1", pin.digest());
    writer.submit_checked_outputs(&evaluator, &pin).unwrap();
    let evaluation = bundle(&diagnostics, vec![quality.clone()]);
    let eval = claim_completion(&mut writer, &evaluator, "quality-v1", &evaluation);

    let read = SqliteTaskStore::open_read_only(&db).unwrap();
    let point = |read: &SqliteTaskStore, commit, version, evaluation| {
        exact_point(read, commit, version, evaluation)
            .unwrap()
            .unwrap()
    };
    let pending = point(
        &read,
        &old.commit,
        &subject.materialization_id,
        &eval.commit,
    );
    assert_eq!(pending.accepted, receipt);
    assert!(pending.evaluation.is_none());
    assert_eq!(
        freshness(&pending, &policy, None, receipt_observed_at),
        unknown("NO_SOURCE_TESTIMONY")
    );
    assert_eq!(
        freshness(&pending, &policy, Some(&testimony), evaluated_at),
        object!({"status":"FRESH","reaches_horizon":true})
    );

    let eval_receipt = accept(&mut writer, &eval, &evaluation);
    let prior = point(
        &read,
        &old.commit,
        &subject.materialization_id,
        &eval.commit,
    );
    assert_eq!(
        prior.evaluation,
        Some((eval_receipt.clone(), vec![quality]))
    );
    assert_eq!(
        freshness(&prior, &policy, None, evaluated_at),
        unknown("NO_SOURCE_TESTIMONY")
    );
    assert_eq!(
        freshness(&prior, &policy, Some(&testimony), evaluated_at - 1),
        unknown("OBSERVATION_OUTSIDE_EVALUATION_WINDOW")
    );
    assert_eq!(
        freshness(
            &prior,
            &PrefixPolicy {
                source_pin: &blob_digest(b"other source"),
                ..policy
            },
            Some(&testimony),
            evaluated_at
        ),
        unknown("TESTIMONY_NOT_BOUND")
    );
    assert_eq!(
        freshness(
            &prior,
            &PrefixPolicy {
                required_complete_before: 101,
                ..policy
            },
            Some(&testimony),
            evaluated_at
        ),
        object!({"status":"SHORT","reaches_horizon":false})
    );
    assert_eq!(
        freshness(&prior, &policy, Some(&testimony), policy.expires_at),
        object!({"status":"EXPIRED","reaches_horizon":true})
    );

    let newer = invocation("produce-v2", orders_contract.digest());
    writer
        .submit_materialized_outputs(&newer, &orders_contract)
        .unwrap();
    let new = claim_completion(&mut writer, &newer, "orders-v2", &data);
    let new_receipt = accept(&mut writer, &new, &data);
    let new_subject =
        NativeMaterialization::from_accepted_bundle(&new.commit, &data)[0].check_subject();
    assert_ne!(subject, new_subject);
    drop(writer);
    drop(read);
    drop(cas);
    fs::remove_dir_all(cas_root).unwrap();

    let reopened = SqliteTaskStore::open_read_only(&db).unwrap();
    let historical = point(
        &reopened,
        &old.commit,
        &subject.materialization_id,
        &eval.commit,
    );
    assert_eq!(historical, prior);
    assert_eq!(
        freshness(&historical, &policy, Some(&testimony), evaluated_at),
        object!({"status":"FRESH","reaches_horizon":true})
    );
    let successor = point(
        &reopened,
        &new.commit,
        &new_subject.materialization_id,
        &eval.commit,
    );
    assert_eq!(successor.accepted, new_receipt);
    assert_eq!(
        successor.materialization.artifact,
        historical.materialization.artifact
    );
    assert_eq!(successor.evaluation, Some((eval_receipt, vec![])));
    assert_eq!(
        freshness(
            &successor,
            &PrefixPolicy {
                producer: &newer.id,
                ..policy
            },
            Some(&testimony),
            evaluated_at
        ),
        unknown("TESTIMONY_NOT_BOUND")
    );
    assert!(
        exact_point(
            &reopened,
            &new.commit,
            &subject.materialization_id,
            &eval.commit
        )
        .unwrap()
        .is_none()
    );
}
