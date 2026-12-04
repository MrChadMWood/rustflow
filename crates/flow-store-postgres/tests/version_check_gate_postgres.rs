use std::{
    io::Cursor,
    time::{Duration, Instant},
};

use flow_model::{
    artifact_ref::ArtifactRef,
    check::Verdict,
    identity::blob_digest,
    native_task::{
        Admission, Completion, Deployment, Invocation, InvocationId, LossPolicy,
        PredecessorEvidence, Rejection, TaskCommands,
    },
    result_bundle::{
        CheckSlot, CheckedOutputContract, Coverage, EmptyOutputSlot, MaterializedOutputContract,
        OutputEvidence, ProposedCheck, ProposedOutcome, ResultBundle, ReturnValue,
    },
};
use flow_store::artifact_verification::{S3VersionRead, S3VersionReadError, S3VersionReader};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Config, NoTls};

const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
const BUCKET: &str = "native-fixture";
const BYTES: &[u8] = b"same artifact bytes";

// Only the storage transport is a fixture. Both initial materializations and
// evaluation verdicts go through the native fenced PostgreSQL acceptance path.
struct ExactObject(ArtifactRef);

impl S3VersionReader for ExactObject {
    type Body = Cursor<&'static [u8]>;

    fn workspace(&self) -> &str {
        WS
    }

    fn bucket(&self) -> &str {
        BUCKET
    }

    fn get_version(
        &self,
        key: &str,
        version: &str,
        _: u64,
        _: Instant,
    ) -> Result<S3VersionRead<Self::Body>, S3VersionReadError> {
        let object = self.0.s3_object().unwrap();
        if key != object.key || version != object.version_id {
            return Err(S3VersionReadError::MissingVersion);
        }
        Ok(S3VersionRead {
            returned_version_id: Some(object.version_id.to_owned()),
            body: Cursor::new(BYTES),
        })
    }
}

fn output(key: char, asset: &str) -> EmptyOutputSlot {
    EmptyOutputSlot {
        coordinate: format!("asset_coordinate:sha256:{}", key.to_string().repeat(64)),
        binding: format!("asset_binding:sha256:{}", key.to_string().repeat(64)),
        asset: asset.into(),
    }
}

fn invocation(task: &str, output_contract: String) -> Invocation {
    Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: "rev".into(),
            task: task.into(),
        },
        definition: blob_digest(task.as_bytes()),
        inputs: blob_digest(b"ungated inputs"),
        output_contract,
        loss_policy: LossPolicy::Hold,
    }
}

fn finish(
    store: &mut PostgresTasks,
    admission: Admission,
    artifact: Option<(&EmptyOutputSlot, &ExactObject)>,
    checks: Vec<ProposedCheck>,
) -> Completion {
    let bundle = ResultBundle::new(
        WS,
        ProposedOutcome::Succeeded {
            returned: artifact.is_none().then_some(ReturnValue::Bool(false)),
            outputs: artifact
                .map(|(output, reader)| OutputEvidence {
                    coordinate: output.coordinate.clone(),
                    binding: output.binding.clone(),
                    coverage: Coverage::Materialized(reader.0.clone()),
                })
                .into_iter()
                .collect(),
            checks,
        },
    )
    .unwrap();
    let completion = Completion {
        commit: format!("{}-commit", admission.fence.invocation.task),
        fence: admission.fence,
        status: bundle.status(),
        outcome: bundle.outcome_digest(),
    };
    let receipt = if let Some((_, reader)) = artifact {
        store.complete_s3_materializations(
            &completion,
            &bundle,
            reader,
            128,
            Instant::now() + Duration::from_secs(10),
        )
    } else {
        store.complete_bundle(&completion, &bundle)
    };
    assert_eq!(receipt.unwrap().completion, completion);
    completion
}

#[test]
#[ignore = "set RUSTFLOW_TEST_POSTGRES to a fresh disposable PostgreSQL database"]
fn r32_s08_requires_an_exact_accepted_version_pass() {
    let profile: Config = std::env::var("RUSTFLOW_TEST_POSTGRES")
        .unwrap()
        .parse()
        .unwrap();
    let client = || {
        profile
            .clone()
            .connect_timeout(Duration::from_secs(5))
            .options("-c statement_timeout=15000")
            .connect(NoTls)
            .unwrap()
    };
    let deployment = Deployment {
        namespace: WS.into(),
        incarnation: "version-gate-fixture".into(),
    };
    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &deployment).unwrap();
    let mut store = PostgresTasks::attach(client(), deployment.clone()).unwrap();
    let mut peer = PostgresTasks::attach(client(), deployment.clone()).unwrap();
    let producer = store.register_worker("producer").unwrap();
    let consumer = peer.register_worker("consumer").unwrap();
    let reader = ExactObject(
        ArtifactRef::s3(
            WS,
            &blob_digest(BYTES),
            BYTES.len() as u64,
            BUCKET,
            "version-1",
        )
        .unwrap(),
    );
    let subject = output('a', "orders");
    let report = output('b', "quality-report");
    let outputs =
        |slot: &EmptyOutputSlot| MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
    let materialize = |store: &mut PostgresTasks, task| {
        let pin = outputs(&subject);
        let inv = invocation(task, pin.digest());
        store.submit_materialized_outputs(&inv, &pin).unwrap();
        let admission = store.claim(&inv.id, &producer, 60_000).unwrap().unwrap();
        let completion = finish(store, admission, Some((&subject, &reader)), vec![]);
        let records = store.materializations(&completion.commit).unwrap();
        assert_eq!(records[0].artifact, reader.0);
        CheckSlot {
            contract: format!("contract:{}", blob_digest(b"required check")),
            subject_commit: completion.commit,
            subject: records[0].check_subject(),
        }
    };
    let start_eval = |store: &mut PostgresTasks, task, slot: &CheckSlot| {
        let pin = CheckedOutputContract::new(outputs(&report), vec![slot.clone()]).unwrap();
        let inv = invocation(task, pin.digest());
        store.submit_checked_outputs(&inv, &pin).unwrap();
        store.claim(&inv.id, &producer, 60_000).unwrap().unwrap()
    };
    let accept_eval = |store: &mut PostgresTasks, admission, slot: &CheckSlot, verdict| {
        finish(
            store,
            admission,
            Some((&report, &reader)),
            vec![ProposedCheck {
                contract: slot.contract.clone(),
                subject: slot.subject.clone(),
                verdict,
            }],
        )
    };
    let ordinary = |task| invocation(task, blob_digest(b"ordinary output"));
    let run_checked = |peer: &mut PostgresTasks, inv: &Invocation, eval: &Completion| {
        assert_eq!(
            peer.ready(None, 32).unwrap().ready,
            std::slice::from_ref(&inv.id)
        );
        let admission = peer.claim(&inv.id, &consumer, 60_000).unwrap().unwrap();
        assert_ne!(admission.invocation.inputs, inv.inputs);
        assert_eq!(
            admission.predecessors,
            [PredecessorEvidence {
                task: eval.fence.invocation.task.clone(),
                commit: eval.commit.clone(),
                outcome: eval.outcome.clone(),
            }]
        );
        finish(peer, admission, None, vec![]);
    };

    let v1 = materialize(&mut store, "orders-v1");
    let evaluator = start_eval(&mut store, "evaluate-v1", &v1);
    let old_pass = accept_eval(&mut store, evaluator, &v1, Verdict::Pass);
    let first = ordinary("downstream-v1");
    assert!(
        store
            .submit_after_exact_check(&first, &v1, &old_pass.commit)
            .unwrap()
    );
    run_checked(&mut peer, &first, &old_pass);

    // The same exact object, coordinate and binding produce a new accepted
    // materialization. Refusal must rely on the accepted subject identity.
    let v2 = materialize(&mut store, "orders-v2");
    assert_ne!(v1.subject, v2.subject);
    let second = ordinary("downstream-v2");
    let blocked = |peer: &mut PostgresTasks| {
        assert_eq!(peer.ready(None, 32).unwrap().scanned, 0);
        assert!(peer.claim(&second.id, &consumer, 60_000).unwrap().is_none());
    };
    let mixed = CheckSlot {
        subject_commit: v2.subject_commit.clone(),
        ..v1.clone()
    };
    assert!(
        !store
            .submit_after_exact_check(&second, &mixed, &old_pass.commit)
            .unwrap()
    );
    assert!(
        !store
            .submit_after_exact_check(&second, &v2, &old_pass.commit)
            .unwrap()
    );
    let evaluator = start_eval(&mut store, "evaluate-v2-fail", &v2);
    assert!(
        !peer
            .submit_after_exact_check(&second, &v2, "evaluate-v2-fail-commit")
            .unwrap()
    );
    blocked(&mut peer);
    let failed = accept_eval(&mut store, evaluator, &v2, Verdict::Fail);
    assert_eq!(
        peer.lookup(&failed.commit).unwrap().unwrap().completion,
        failed
    );
    assert!(
        !store
            .submit_after_exact_check(&second, &v2, &failed.commit)
            .unwrap()
    );
    blocked(&mut peer);

    let evaluator = start_eval(&mut store, "evaluate-v2-pass", &v2);
    let pass = accept_eval(&mut store, evaluator, &v2, Verdict::Pass);
    let mut off_scope = second.clone();
    off_scope.id.run = "another-run".into();
    assert!(
        !store
            .submit_after_exact_check(&off_scope, &v2, &pass.commit)
            .unwrap()
    );
    off_scope.id = second.id.clone();
    off_scope.id.revision = "another-rev".into();
    assert!(
        !store
            .submit_after_exact_check(&off_scope, &v2, &pass.commit)
            .unwrap()
    );
    blocked(&mut peer);
    assert!(
        store
            .submit_after_exact_check(&second, &v2, &pass.commit)
            .unwrap()
    );
    drop(store);
    let mut store = PostgresTasks::attach(client(), deployment.clone()).unwrap();
    assert!(
        store
            .submit_after_exact_check(&second, &v2, &pass.commit)
            .unwrap()
    );
    assert!(matches!(
        store.submit_after_exact_check(&second, &v1, &old_pass.commit),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    run_checked(&mut peer, &second, &pass);
    assert!(
        store
            .submit_after_exact_check(&second, &v2, &pass.commit)
            .unwrap()
    );
    blocked(&mut peer);

    PostgresTasks::stage_restore(&mut admin, &deployment).unwrap();
    assert!(matches!(
        store.submit_after_exact_check(&ordinary("inactive"), &v2, &pass.commit),
        Err(Error::Rejected(Rejection::Inactive))
    ));
}
