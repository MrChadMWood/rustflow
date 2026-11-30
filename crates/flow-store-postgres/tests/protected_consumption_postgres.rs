use std::{
    collections::BTreeMap,
    num::NonZeroU64,
    time::{Duration, Instant},
};

use flow_model::{
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_consumption::{ConsumptionConfirmation, DestinationEvidence, contract_digest},
    native_selection::{CaptureSelection, CaptureSelectionRequest},
    native_task::{
        Completion, Deployment, EmptyCapture, Invocation, InvocationId, LossPolicy, OutcomeStatus,
        Rejection, TaskCommands,
    },
    protected_admission::{StableKey, WriteScope, WriteSet},
    result_bundle::{
        Coverage, EmptyOutputSlot, MaterializedOutputContract, OutputEvidence, ProposedOutcome,
        ResultBundle,
    },
};
use flow_store::artifact_verification::{S3VersionRead, S3VersionReadError, S3VersionReader};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, Config, NoTls};

const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
const OPERATION: &str = "load-first";
const COMMIT: &str = "first-confirmed";
const BUCKET: &str = "fixture-inputs";
const VERSION: &str = "fixture-v1";
const CONTENT: &[u8] = b"accepted input";

// Substitute only the upstream object reader. The native capture, admission,
// destination receipt lookup and restore all exercise a real PostgreSQL server.
struct FixtureReader(String);

impl S3VersionReader for FixtureReader {
    type Body = &'static [u8];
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
        assert_eq!((key, version), (self.0.as_str(), VERSION));
        Ok(S3VersionRead {
            returned_version_id: Some(VERSION.into()),
            body: CONTENT,
        })
    }
}

fn client() -> Client {
    std::env::var("RUSTFLOW_TEST_POSTGRES")
        .unwrap()
        .parse::<Config>()
        .unwrap()
        .connect_timeout(Duration::from_secs(5))
        .options("-c statement_timeout=10000")
        .connect(NoTls)
        .unwrap()
}

fn deployment(incarnation: &str) -> Deployment {
    Deployment {
        namespace: WS.into(),
        incarnation: incarnation.into(),
    }
}

fn invocation(run: &str, inputs: &str, output_contract: String) -> Invocation {
    Invocation {
        id: InvocationId {
            run: run.into(),
            revision: "rev".into(),
            task: "root".into(),
        },
        definition: blob_digest(b"def"),
        inputs: inputs.into(),
        output_contract,
        loss_policy: LossPolicy::Hold,
    }
}

fn writes(resource: &str) -> WriteSet {
    WriteSet::new(
        StableKey::new(WS).unwrap(),
        &[WriteScope::Resource(StableKey::new(resource).unwrap())],
    )
    .unwrap()
}

fn seed_inputs(store: &mut PostgresTasks, worker: &str, schema: &str) {
    let slots: Vec<_> = ['a', 'b']
        .into_iter()
        .map(|key| {
            let hash = key.to_string().repeat(64);
            EmptyOutputSlot {
                coordinate: format!("asset_coordinate:sha256:{hash}"),
                binding: format!("asset_binding:sha256:{hash}"),
                asset: key.to_string(),
            }
        })
        .collect();
    let contract = MaterializedOutputContract::new(slots.clone()).unwrap();
    let capture = EmptyCapture {
        source: "source".into(),
        expected_revision: 0,
        next_cursor: blob_digest(b"cursor"),
        window: blob_digest(b"window"),
        schema: schema.into(),
    };
    let inv = invocation(
        "capture",
        &blob_digest(b"capture inputs"),
        contract.digest(),
    );
    store
        .submit_capture_batch(&inv, &contract, &capture.source, 0)
        .unwrap();
    let artifact = ArtifactRef::s3(
        WS,
        &blob_digest(CONTENT),
        CONTENT.len() as u64,
        BUCKET,
        VERSION,
    )
    .unwrap();
    let reader = FixtureReader(artifact.s3_object().unwrap().key);
    let bundle = ResultBundle::new(
        WS,
        ProposedOutcome::Succeeded {
            returned: None,
            outputs: slots
                .into_iter()
                .map(|slot| OutputEvidence {
                    binding: slot.binding,
                    coordinate: slot.coordinate,
                    coverage: Coverage::Materialized(artifact.clone()),
                })
                .collect(),
            checks: vec![],
        },
    )
    .unwrap();
    let cmd = Completion {
        fence: store.claim(&inv.id, worker, 60_000).unwrap().unwrap().fence,
        commit: "capture-accepted".into(),
        status: OutcomeStatus::Succeeded,
        outcome: capture
            .batch_outcome_digest(&bundle.outcome_digest())
            .unwrap(),
    };
    store
        .complete_s3_capture_batch(
            &cmd,
            &bundle,
            &capture,
            &reader,
            2 * CONTENT.len() as u64,
            Instant::now() + Duration::from_secs(5),
        )
        .unwrap();
}

fn request<'a>(
    policy: &'a str,
    readers: &'a BTreeMap<String, String>,
    exact_inputs: Option<&'a [String]>,
) -> CaptureSelectionRequest<'a> {
    CaptureSelectionRequest {
        consumer: "logical-loader",
        target: "warehouse",
        target_incarnation: "target-v1",
        generation: NonZeroU64::MIN,
        policy,
        source: "source",
        cut: 1,
        after: 0,
        limit: 2,
        readers,
        exact_inputs,
    }
}

fn evidence<'a>(
    plan: &'a CaptureSelection,
    ids: &'a [String],
    receipt: &'a str,
) -> DestinationEvidence<'a> {
    DestinationEvidence {
        scope: plan.scope(),
        operation: OPERATION,
        selection_digest: plan.digest(),
        receipt_digest: receipt,
        applied: ids,
        changed_rows: 0,
    }
}

fn change_operation(admin: &mut Client, from: &str, to: &str) {
    let mut tx = admin.transaction().unwrap();
    assert_eq!(tx.execute("UPDATE flow_native_v1.invocation SET protected_binding = replace(protected_binding, $1, $2) WHERE run = 'first'", &[&from, &to]).unwrap(), 1);
    assert_eq!(tx.execute("UPDATE flow_native_v1.protected_key SET key = $2 WHERE run = 'first' AND kind = 'operation' AND key = $1", &[&from, &to]).unwrap(), 1);
    tx.commit().unwrap();
}

#[test]
#[ignore = "requires a dedicated real PostgreSQL database"]
fn exact_protected_consumption_accepts_only_verified_success() {
    let mut admin = client();
    let source = deployment("source-incarnation");
    PostgresTasks::initialize(&mut admin, &source).unwrap();
    let mut store = PostgresTasks::attach(client(), source).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let schema = blob_digest(b"schema");
    seed_inputs(&mut store, &worker, &schema);
    let readers = BTreeMap::from([(schema, blob_digest(b"reader"))]);
    let policy = blob_digest(b"policy");
    let whole = request(&policy, &readers, None);
    let all: Vec<_> = store
        .materializations("capture-accepted")
        .unwrap()
        .into_iter()
        .map(|m| m.id)
        .collect();
    assert_eq!(all.len(), 2);
    let first = request(&policy, &readers, Some(&all[..1]));
    let plan = store.plan_capture_inputs(&first).unwrap();
    let receipt_digest = blob_digest(b"destination receipt");
    let observed = evidence(&plan, &all[..1], &receipt_digest);
    let confirmation = ConsumptionConfirmation::for_selection(&plan, &observed).unwrap();
    let inv = invocation("first", plan.digest(), confirmation.contract_digest());
    let warehouse = writes("warehouse");

    let whole_plan = store.plan_capture_inputs(&whole).unwrap();
    let implicit = invocation(
        "implicit",
        whole_plan.digest(),
        contract_digest(&whole_plan, OPERATION).unwrap(),
    );
    assert!(matches!(
        store.submit_protected_consumption(&implicit, &whole, OPERATION, &warehouse),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    let mut wrong = inv.clone();
    wrong.inputs = blob_digest(b"wrong input");
    assert!(matches!(
        store.submit_protected_consumption(&wrong, &first, OPERATION, &warehouse),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    assert!(matches!(
        store.submit_protected_consumption(&inv, &first, "wrong-contract", &warehouse),
        Err(Error::Rejected(Rejection::Invalid))
    ));

    let declaration = store
        .submit_protected_consumption(&inv, &first, OPERATION, &warehouse)
        .unwrap();
    assert_eq!(
        store
            .submit_protected_consumption(&inv, &first, OPERATION, &warehouse)
            .unwrap()
            .binding_pin(),
        declaration.binding_pin()
    );
    assert!(matches!(
        store.submit(&inv),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.submit_consumption(&inv, &first, OPERATION, &warehouse),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.submit_protected(&inv, &declaration),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(store.ready(None, 16).unwrap().ready.is_empty());
    assert!(store.claim(&inv.id, &worker, 60_000).unwrap().is_none());
    let cmd = Completion {
        fence: store
            .claim_protected(&inv.id, &worker, 60_000, &declaration)
            .unwrap()
            .unwrap()
            .fence,
        commit: COMMIT.into(),
        status: OutcomeStatus::Succeeded,
        outcome: confirmation.outcome_digest(),
    };
    assert!(matches!(
        store.complete(&cmd),
        Err(Error::Rejected(Rejection::Conflict))
    ));

    // Fixture stand-in for a destination adapter: only the test records a
    // durable receipt, and the verifier uses a separate session and reads it.
    admin.batch_execute("CREATE TABLE fixture_destination (operation text PRIMARY KEY, confirmation text NOT NULL)").unwrap();
    let verify = |c: &ConsumptionConfirmation| {
        let saved = client()
            .query_opt(
                "SELECT confirmation FROM fixture_destination WHERE operation = $1",
                &[&c.operation()],
            )
            .map_err(|_| flow_model::Error("FIXTURE_QUERY_FAILED"))?;
        if saved.is_some_and(|row| row.get::<_, String>(0) == c.canonical_json()) {
            Ok(())
        } else {
            Err(flow_model::Error("FIXTURE_NO_MATCHING_RECEIPT"))
        }
    };
    assert!(matches!(
        store.complete_consumption(&cmd, &first, &observed, verify),
        Err(Error::Selection(flow_model::Error(
            "DESTINATION_CONFIRMATION_FAILED"
        )))
    ));
    admin
        .execute(
            "INSERT INTO fixture_destination VALUES ($1, $2)",
            &[&OPERATION, &confirmation.canonical_json()],
        )
        .unwrap();
    // Fault-inject a different canonical operation and matching retained key;
    // the destination confirmation must still match the protected binding.
    change_operation(&mut admin, OPERATION, "wrong-application-operation");
    assert!(matches!(
        store.complete_consumption(&cmd, &first, &observed, verify),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(store.lookup(COMMIT).unwrap().is_none());
    assert!(
        store
            .consumed_input(plan.scope(), &all[0])
            .unwrap()
            .is_none()
    );
    change_operation(&mut admin, "wrong-application-operation", OPERATION);
    assert_eq!(
        store
            .complete_consumption(&cmd, &first, &observed, verify)
            .unwrap()
            .completion,
        cmd
    );
    assert_eq!(
        store
            .consumed_input(plan.scope(), &all[0])
            .unwrap()
            .as_deref(),
        Some(COMMIT)
    );
    assert!(
        store
            .consumed_input(plan.scope(), &all[1])
            .unwrap()
            .is_none()
    );
    assert!(store.materializations(COMMIT).unwrap().is_empty());
    assert!(
        admin
            .query_one(
                "SELECT released FROM flow_native_v1.write_reservation WHERE run = 'first'",
                &[],
            )
            .unwrap()
            .get::<_, bool>(0)
    );

    let repeated = invocation("repeat", plan.digest(), inv.output_contract);
    let repeat = store
        .submit_protected_consumption(&repeated, &first, OPERATION, &warehouse)
        .unwrap();
    assert!(
        store
            .claim_protected(&repeated.id, &worker, 60_000, &repeat)
            .unwrap()
            .is_none()
    );
    let regroup = CaptureSelectionRequest {
        target_incarnation: "target-v2",
        exact_inputs: Some(&all),
        ..whole
    };
    let group = store.plan_capture_inputs(&regroup).unwrap();
    let operation = "regrouped-load";
    let grouped = invocation(
        "regroup",
        group.digest(),
        contract_digest(&group, operation).unwrap(),
    );
    let declaration = store
        .submit_protected_consumption(&grouped, &regroup, operation, &warehouse)
        .unwrap();
    assert!(
        store
            .claim_protected(&grouped.id, &worker, 60_000, &declaration)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        admin
            .query_one("SELECT count(*) FROM flow_native_v1.protected_key", &[])
            .unwrap()
            .get::<_, i64>(0),
        2
    );
}

#[test]
#[ignore = "requires a dedicated PostgreSQL clone of the protected consumption fixture"]
fn restore_binds_protected_consumption_to_confirmation() {
    let mut admin = client();
    let copied = deployment("source-incarnation");
    PostgresTasks::stage_restore(&mut admin, &copied).unwrap();
    PostgresTasks::validate_restore(&mut admin, &copied).unwrap();
    change_operation(&mut admin, OPERATION, "wrong-application-operation");
    assert!(matches!(
        PostgresTasks::validate_restore(&mut admin, &copied),
        Err(Error::Invariant)
    ));
    change_operation(&mut admin, "wrong-application-operation", OPERATION);
    let fresh = deployment("restored-incarnation");
    PostgresTasks::activate_restore(&mut admin, &copied, &fresh).unwrap();
    let mut store = PostgresTasks::attach(client(), fresh).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let readers = BTreeMap::from([(blob_digest(b"schema"), blob_digest(b"reader"))]);
    let policy = blob_digest(b"policy");
    let ids = [store.materializations("capture-accepted").unwrap()[0]
        .id
        .clone()];
    let first = request(&policy, &readers, Some(&ids));
    let plan = store.plan_capture_inputs(&first).unwrap();
    let digest = blob_digest(b"destination receipt");
    let observed = evidence(&plan, &ids, &digest);
    let receipt = store.lookup(COMMIT).unwrap().unwrap();
    assert_eq!(receipt.completion.fence.deployment, copied);
    assert_eq!(
        store
            .complete_consumption(&receipt.completion, &first, &observed, |_| panic!(
                "no fresh verification on exact replay"
            ))
            .unwrap(),
        receipt
    );
    assert_eq!(
        store
            .consumed_input(plan.scope(), &ids[0])
            .unwrap()
            .as_deref(),
        Some(COMMIT)
    );
    let operation = "new-operation-for-old-input";
    let inv = invocation(
        "after-restore-repeat",
        plan.digest(),
        contract_digest(&plan, operation).unwrap(),
    );
    let declaration = store
        .submit_protected_consumption(&inv, &first, operation, &writes("warehouse"))
        .unwrap();
    assert!(
        store
            .claim_protected(&inv.id, &worker, 60_000, &declaration)
            .unwrap()
            .is_none()
    );
}
