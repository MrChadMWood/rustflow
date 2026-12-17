use std::{
    collections::BTreeMap,
    num::NonZeroU64,
    thread,
    time::{Duration, Instant},
};

use flow_model::{
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_consumption::{
        ConsumptionConfirmation, ConsumptionReconciliationHistory, ConsumptionReconciliationRecord,
        DestinationEvidence, ProtectedConsumptionCommands, ProtectedConsumptionHistory,
        ProtectedConsumptionIntent, ProtectedConsumptionReconciliation, ReconcileConsumption,
        contract_digest, protected_admission,
    },
    native_hold::{HoldReason, StoppedAndAssessed},
    native_selection::{CaptureSelection, CaptureSelectionRequest},
    native_task::{
        Cancellation, Completion, Deployment, EmptyCapture, Fence, Invocation, InvocationId,
        LossPolicy, OutcomeStatus, Recovery, Rejection, TaskCommands,
    },
    protected_admission::{StableKey, WriteScope, WriteSet},
    result_bundle::{
        Coverage, EmptyOutputSlot, MaterializedOutputContract, OutputEvidence, ProposedOutcome,
        ResultBundle,
    },
};
use flow_store::artifact_verification::{S3VersionRead, S3VersionReadError, S3VersionReader};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, Config, GenericClient, NoTls};

const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
const OPERATION: &str = "load-first";
const COMMIT: &str = "first-confirmed";
const BUCKET: &str = "fixture-inputs";
const VERSION: &str = "fixture-v1";
const CONTENT: &[u8] = b"accepted input";

#[path = "support/deliberate_repeat.rs"]
mod deliberate_repeat;

#[cfg(target_os = "linux")]
#[path = "../../flow-runtime/tests/support/gated_fault.rs"]
mod gated_fault;

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires a dedicated real PostgreSQL database"]
fn gated_runtime_requires_fresh_postgres_acknowledgement() {
    use flow_runtime::{
        destination_inbox::InboxWriter,
        protected_consumption::{Dispatch, DispatchError, DispatchResult, dispatch_gated},
    };
    use flow_store::destination_inbox::Inbox;
    use std::os::unix::fs::DirBuilderExt;

    let mut admin = client();
    let source = deployment("source-incarnation");
    PostgresTasks::initialize(&mut admin, &source).unwrap();
    let mut store = PostgresTasks::attach(client(), source).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let schema = blob_digest(b"schema");
    seed_inputs(&mut store, &worker, &schema);
    let readers = BTreeMap::from([(schema, blob_digest(b"reader"))]);
    let policy = blob_digest(b"policy");
    let exact = store.materializations("capture-accepted").unwrap();
    let parent = std::path::Path::new("/tmp/opencode");
    let root = if parent.is_dir() {
        parent.to_owned()
    } else {
        std::env::temp_dir()
    }
    .join(format!("rf-gated-pg-{}", std::process::id()));
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&root)
        .unwrap();
    struct Scratch(std::path::PathBuf);
    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let scratch = Scratch(root);
    for (entry, lose_ack) in exact.iter().zip([false, true]) {
        let ids = [entry.id.clone()];
        let request = request(&policy, &readers, Some(&ids));
        let plan = store.plan_protected_inputs(&request).unwrap();
        let operation = if lose_ack { "lost-grant" } else { "live-grant" };
        let intent = ProtectedConsumptionIntent::for_selection(&plan, operation).unwrap();
        let inv = invocation(operation, plan.digest(), intent.contract_digest());
        let writes = writes(operation);
        store
            .submit_gated_consumption(&inv, &request, operation, &writes)
            .unwrap();
        let path = scratch.0.join(operation);
        let scope = intent.scope_digest();
        let inbox = Inbox::initialize(&path, &scope, &writes).unwrap();
        let mut writer = InboxWriter::open(&path, &scope, writes.clone()).unwrap();
        let args = || Dispatch {
            id: &inv.id,
            worker: &worker,
            lease_ms: 60_000,
            request: &request,
            operation,
            writes: &writes,
        };
        if !lose_ack {
            assert!(matches!(
                dispatch_gated(&mut store, &mut writer, args(), |_| true).unwrap(),
                DispatchResult::Accepted(_)
            ));
            assert_eq!(inbox.effect_count().unwrap(), 1);
            continue;
        }
        let mut fault = gated_fault::GateFault {
            lose_replacement_ack: false,
            store,
            authorize: |store, fence| {
                assert!(store.authorize_gated_dispatch(fence)?);
                Err(Rejection::Stale.into())
            },
        };
        assert!(matches!(
            dispatch_gated(&mut fault, &mut writer, args(), |_| true),
            Err(DispatchError::Authorization(_))
        ));
        assert_eq!(inbox.effect_count().unwrap(), 0);
        store = fault.store;
        assert_eq!(
            dispatch_gated(&mut store, &mut writer, args(), |_| true).unwrap(),
            DispatchResult::NotAdmitted
        );
        store.cancel(&inv.id).unwrap();
        assert!(store.inspect_held_consumption(&inv.id).unwrap().is_some());
        let gate: String = admin
            .query_one(
                "SELECT dispatch_gate FROM flow_native_v1.attempt WHERE run = $1",
                &[&inv.id.run],
            )
            .unwrap()
            .get(0);
        assert_eq!(gate, "authorized");
    }

    use flow_model::{
        native_dispatch_gate::SealDispatchGate, native_non_start::NonStartEligibilityRequest,
    };
    use flow_runtime::protected_consumption::dispatch_non_start_replacement;
    for (consumer, operation, replacement_run, fault) in [
        (
            "replacement-success",
            "original-success",
            "success-replacement",
            None,
        ),
        (
            "replacement-claim-loss",
            "original-claim-loss",
            "claim-loss-replacement",
            Some(true),
        ),
        (
            "replacement-grant-loss",
            "original-grant-loss",
            "grant-loss-replacement",
            Some(false),
        ),
    ] {
        let ids = [exact[0].id.clone()];
        let selection = CaptureSelectionRequest {
            consumer,
            ..request(&policy, &readers, Some(&ids))
        };
        let plan = store.plan_protected_inputs(&selection).unwrap();
        let intent = ProtectedConsumptionIntent::for_selection(&plan, operation).unwrap();
        let original = invocation(operation, plan.digest(), intent.contract_digest());
        let replacement = invocation(replacement_run, plan.digest(), intent.contract_digest());
        let writes = writes(operation);
        let pins = store
            .submit_gated_consumption(&original, &selection, operation, &writes)
            .unwrap();
        store
            .submit_gated_consumption(&replacement, &selection, operation, &writes)
            .unwrap();
        store
            .reserve_gated_consumption(&original.id, &worker, 60_000, &pins, &intent)
            .unwrap()
            .unwrap();
        store.cancel(&original.id).unwrap();
        let hold = store.inspect_hold(&original.id).unwrap().unwrap();
        let authority = store.deployment().clone();
        let actor = StableKey::new("operator").unwrap();
        let reason = StableKey::new("verified-non-start").unwrap();
        assert!(
            store
                .seal_dispatch_without_authorization(&SealDispatchGate {
                    authority: authority.clone(),
                    hold: hold.clone(),
                    actor: actor.clone(),
                    reason: reason.clone()
                })
                .unwrap()
        );
        let decision = NonStartEligibilityRequest {
            authority,
            original: original.id.clone(),
            attempt: StableKey::new(&hold.summary.attempt).unwrap(),
            hold_generation: hold.summary.generation,
            replacement: replacement.id.clone(),
            actor,
            reason,
        };
        assert!(store.record_non_start_eligibility(&decision).unwrap());
        let args = || Dispatch {
            id: &replacement.id,
            worker: &worker,
            lease_ms: 60_000,
            request: &selection,
            operation,
            writes: &writes,
        };
        if let Some(lose_claim) = fault {
            store = gated_fault::check_replacement_ack_loss(store, &decision, args, lose_claim);
            assert!(store.inspect_hold(&original.id).unwrap().is_none());
            store.cancel(&replacement.id).unwrap();
            assert!(store.inspect_hold(&replacement.id).unwrap().is_some());
            let gate: String = admin
                .query_one(
                    "SELECT dispatch_gate FROM flow_native_v1.attempt WHERE run = $1",
                    &[&replacement_run],
                )
                .unwrap()
                .get(0);
            assert_eq!(gate, if lose_claim { "reserved" } else { "authorized" });
        } else {
            let path = scratch.0.join(replacement_run);
            let scope = intent.scope_digest();
            let inbox = Inbox::initialize(&path, &scope, &writes).unwrap();
            let mut writer = InboxWriter::open(&path, &scope, writes.clone()).unwrap();
            assert!(matches!(
                dispatch_non_start_replacement(&mut store, &mut writer, &decision, args(), |_| {
                    true
                })
                .unwrap(),
                DispatchResult::Accepted(_)
            ));
            assert_eq!(inbox.effect_count().unwrap(), 1);
        }
    }

    deliberate_repeat::check_runtime_dispatch(
        store,
        &mut admin,
        &worker,
        &request(&policy, &readers, Some(&[exact[0].id.clone()])),
        &scratch.0,
    );
}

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

fn change_intent_target(admin: &mut Client, from: &str, to: &str) {
    assert_eq!(admin.execute("UPDATE flow_native_v1.invocation SET protected_consumption = replace(protected_consumption, $1, $2) WHERE run = 'first'", &[&from, &to]).unwrap(), 1);
}

#[test]
#[ignore = "requires a dedicated real PostgreSQL database"]
fn gated_route_reservation_is_atomic_and_does_not_grant_dispatch() {
    let mut admin = client();
    let source = deployment("source-incarnation");
    PostgresTasks::initialize(&mut admin, &source).unwrap();
    let mut store = PostgresTasks::attach(client(), source.clone()).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let schema = blob_digest(b"schema");
    seed_inputs(&mut store, &worker, &schema);
    let readers = BTreeMap::from([(schema, blob_digest(b"reader"))]);
    let policy = blob_digest(b"policy");
    let ids = [store.materializations("capture-accepted").unwrap()[0]
        .id
        .clone()];
    let request = request(&policy, &readers, Some(&ids));
    let plan = store.plan_protected_inputs(&request).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&plan, OPERATION).unwrap();
    let inv = invocation("gated", plan.digest(), intent.contract_digest());
    let partial_writes = writes("warehouse");
    let mut scopes = partial_writes.scopes().to_vec();
    scopes.push(WriteScope::Resource(StableKey::new("audit").unwrap()));
    let writes = WriteSet::new(partial_writes.namespace().clone(), &scopes).unwrap();
    let declaration = store
        .submit_gated_consumption(&inv, &request, OPERATION, &writes)
        .unwrap();
    assert!(
        store
            .submit_protected_consumption(&inv, &request, OPERATION, &writes)
            .is_err()
    );
    assert!(store.claim(&inv.id, &worker, 60_000).unwrap().is_none());
    assert!(
        store
            .claim_protected(&inv.id, &worker, 60_000, &declaration)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .claim_consumption(&inv.id, &worker, 60_000, &declaration, &intent)
            .unwrap()
            .is_none()
    );
    let mut peer = PostgresTasks::attach(client(), source.clone()).unwrap();
    let start = std::sync::Barrier::new(2);
    let winners = std::thread::scope(|scope| {
        let (start, id, worker, declaration, intent) =
            (&start, &inv.id, &worker, &declaration, &intent);
        let other = scope.spawn(move || {
            start.wait();
            peer.reserve_gated_consumption(id, worker, 60_000, declaration, intent)
                .unwrap()
        });
        start.wait();
        let winner = store
            .reserve_gated_consumption(id, worker, 60_000, declaration, intent)
            .unwrap();
        [winner, other.join().unwrap()]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>()
    });
    let [fence]: [_; 1] = winners.try_into().unwrap();
    let gate: String = admin
        .query_one(
            "SELECT dispatch_gate FROM flow_native_v1.attempt WHERE id = $1",
            &[&fence.attempt],
        )
        .unwrap()
        .get(0);
    assert_eq!(gate, "reserved");
    assert!(
        store
            .complete(&Completion {
                fence: fence.clone(),
                commit: "no-permit".into(),
                status: OutcomeStatus::Failed,
                outcome: blob_digest(b"not dispatched")
            })
            .is_err()
    );
    admin
        .execute(
            "UPDATE flow_native_v1.attempt SET deadline_ms = 0 WHERE id = $1",
            &[&fence.attempt],
        )
        .unwrap();
    store.recover_expired(&inv.id).unwrap();
    let hold = store.inspect_hold(&inv.id).unwrap().unwrap();
    assert_eq!(hold.summary.attempt, fence.attempt);
    assert_eq!(hold.writes, writes);
    assert!(store.inspect_held_consumption(&inv.id).unwrap().is_none());
    let seal = flow_model::native_dispatch_gate::SealDispatchGate {
        authority: source.clone(),
        hold: hold.clone(),
        actor: StableKey::new("operator").unwrap(),
        reason: StableKey::new("sealed").unwrap(),
    };
    #[cfg(target_os = "linux")]
    let seal = {
        use flow_runtime::operator_recovery::unix_seal::{
            PeerSealGrant, SealGateError, SealGateResult, SealGateSelection, seal_selected,
        };
        let (server, _client) = std::os::unix::net::UnixStream::pair().unwrap();
        let uid = rustix::process::geteuid().as_raw();
        let selection = SealGateSelection {
            deployment: seal.authority.clone(),
            invocation: inv.id.clone(),
            attempt: StableKey::new(&hold.summary.attempt).unwrap(),
            hold_generation: hold.summary.generation,
        };
        let mut grant = PeerSealGrant {
            uid: uid ^ 1,
            decision: seal,
        };
        assert_eq!(
            seal_selected(&server, &grant, &mut store, &selection),
            Err(SealGateError::Denied)
        );
        assert!(store.lookup_dispatch_gate_seal(&inv.id).unwrap().is_none());
        grant.uid = uid;
        assert_eq!(
            seal_selected(&server, &grant, &mut store, &selection),
            Ok(SealGateResult::Sealed)
        );
        grant.decision
    };
    #[cfg(not(target_os = "linux"))]
    assert!(store.seal_dispatch_without_authorization(&seal).unwrap());
    assert!(!store.seal_dispatch_without_authorization(&seal).unwrap());
    assert!(store.authorize_gated_dispatch(&fence).is_err());
    let audit: i64 = admin
        .query_one(
            "SELECT hold_generation FROM flow_native_v1.dispatch_gate_seal WHERE attempt = $1",
            &[&fence.attempt],
        )
        .unwrap()
        .get(0);
    assert_eq!(audit, hold.summary.generation);
    assert_eq!(hold.summary.reason, HoldReason::PriorDispatchUnresolved);
    store.cancel(&inv.id).unwrap();
    assert_eq!(
        store.inspect_hold(&inv.id).unwrap().unwrap().summary.reason,
        HoldReason::CancelledAfterAdmission
    );
    let retained = store.lookup_dispatch_gate_seal(&inv.id).unwrap().unwrap();
    assert_eq!(retained.original, hold);
    assert_eq!(retained.authority, seal.authority);
    assert_eq!(retained.actor, seal.actor);

    let replacement = invocation("replacement", plan.digest(), intent.contract_digest());
    let declaration = store
        .submit_gated_consumption(&replacement, &request, OPERATION, &writes)
        .unwrap();
    let decision = flow_model::native_non_start::NonStartEligibilityRequest {
        authority: source.clone(),
        original: inv.id.clone(),
        replacement: replacement.id.clone(),
        attempt: StableKey::new(&hold.summary.attempt).unwrap(),
        hold_generation: hold.summary.generation,
        actor: StableKey::new("operator").unwrap(),
        reason: StableKey::new("replace-unstarted").unwrap(),
    };
    let mut peer = PostgresTasks::attach(client(), source.clone()).unwrap();
    let barrier = std::sync::Barrier::new(2);
    #[cfg(target_os = "linux")]
    {
        use flow_runtime::operator_recovery::unix_eligibility::{
            EligibilityError, EligibilityResult, EligibilitySelection, PeerEligibilityGrant,
            record_selected,
        };
        use std::os::unix::net::UnixStream;

        let (server, _client) = UnixStream::pair().unwrap();
        let uid = rustix::process::geteuid().as_raw();
        let selection = EligibilitySelection {
            deployment: source.clone(),
            original: inv.id.clone(),
            attempt: decision.attempt.clone(),
            hold_generation: decision.hold_generation,
            replacement: replacement.id.clone(),
        };
        let mut grant = PeerEligibilityGrant {
            uid: uid ^ 1,
            decision: decision.clone(),
            seal: retained.clone(),
        };
        let current_hold = store.inspect_hold(&inv.id).unwrap().unwrap();
        assert_eq!(
            record_selected(&server, &grant, &mut store, &selection),
            Err(EligibilityError::Denied)
        );
        assert!(
            store
                .lookup_non_start_eligibility(&inv.id)
                .unwrap()
                .is_none()
        );

        grant.uid = uid;
        let wrong_replacement = EligibilitySelection {
            replacement: invocation("not-selected", plan.digest(), intent.contract_digest()).id,
            deployment: selection.deployment.clone(),
            original: selection.original.clone(),
            attempt: selection.attempt.clone(),
            hold_generation: selection.hold_generation,
        };
        assert_eq!(
            record_selected(&server, &grant, &mut store, &wrong_replacement),
            Err(EligibilityError::Denied)
        );
        assert!(
            store
                .lookup_non_start_eligibility(&inv.id)
                .unwrap()
                .is_none()
        );

        // Keep the seal identity and generation intact, but change its audit evidence.
        grant.seal.reason = StableKey::new("different-seal-reason").unwrap();
        assert_eq!(
            record_selected(&server, &grant, &mut store, &selection),
            Err(EligibilityError::StaleSelection)
        );
        // Bypass the adapter precheck to exercise the transaction's own comparison.
        assert!(
            flow_model::native_non_start::EligibilityRecording::record_bound_non_start_eligibility(
                &mut store,
                &decision,
                &grant.seal,
            )
            .is_err()
        );
        assert!(
            store
                .lookup_non_start_eligibility(&inv.id)
                .unwrap()
                .is_none()
        );
        grant.seal = retained.clone();

        // Concurrent authorized requests on separate peer and PostgreSQL connections
        // must produce one new record and one retained reply.
        let (peer_server, _peer_client) = UnixStream::pair().unwrap();
        let (ours, theirs) = std::thread::scope(|scope| {
            let (barrier, grant, selection) = (&barrier, &grant, &selection);
            let rival = scope.spawn(move || {
                barrier.wait();
                record_selected(&peer_server, grant, &mut peer, selection).unwrap()
            });
            barrier.wait();
            let ours = record_selected(&server, grant, &mut store, selection).unwrap();
            (ours, rival.join().unwrap())
        });
        assert!(matches!(
            (ours, theirs),
            (EligibilityResult::Recorded, EligibilityResult::Retained)
                | (EligibilityResult::Retained, EligibilityResult::Recorded)
        ));
        let mut wrong_seal = retained.clone();
        wrong_seal.reason = StableKey::new("different-seal-reason").unwrap();
        assert!(
            flow_model::native_non_start::EligibilityRecording::record_bound_non_start_eligibility(
                &mut store,
                &decision,
                &wrong_seal,
            )
            .is_err()
        );
        assert_eq!(
            record_selected(&server, &grant, &mut store, &selection),
            Ok(EligibilityResult::Retained)
        );
        assert_eq!(store.inspect_hold(&inv.id).unwrap(), Some(current_hold));
        assert!(store.inspect_hold(&replacement.id).unwrap().is_none());
        assert_eq!(
            store.lookup_dispatch_gate_seal(&inv.id).unwrap().as_ref(),
            Some(&retained)
        );
    }
    #[cfg(not(target_os = "linux"))]
    std::thread::scope(|scope| {
        let (barrier, decision) = (&barrier, &decision);
        let rival = scope.spawn(move || {
            barrier.wait();
            peer.record_non_start_eligibility(decision).unwrap()
        });
        barrier.wait();
        assert_ne!(
            store.record_non_start_eligibility(decision).unwrap(),
            rival.join().unwrap()
        );
    });
    let conflicting = flow_model::native_non_start::NonStartEligibilityRequest {
        reason: StableKey::new("different").unwrap(),
        ..decision.clone()
    };
    assert!(store.record_non_start_eligibility(&conflicting).is_err());
    assert!(
        store
            .reserve_gated_consumption(&replacement.id, &worker, 60_000, &declaration, &intent)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store.lookup_non_start_eligibility(&inv.id).unwrap(),
        Some(decision.clone())
    );

    let other_inputs = [store.materializations("capture-accepted").unwrap()[1]
        .id
        .clone()];
    let other_request = CaptureSelectionRequest {
        exact_inputs: Some(&other_inputs),
        ..request
    };
    let plan = store.plan_protected_inputs(&other_request).unwrap();
    let other_intent =
        ProtectedConsumptionIntent::for_selection(&plan, "another-operation").unwrap();
    let other = invocation("other-gated", plan.digest(), other_intent.contract_digest());
    let independent_writes = crate::writes("independent");
    let declaration = store
        .submit_gated_consumption(
            &other,
            &other_request,
            "another-operation",
            &independent_writes,
        )
        .unwrap();
    let other_fence = store
        .reserve_gated_consumption(&other.id, &worker, 60_000, &declaration, &other_intent)
        .unwrap()
        .unwrap();
    let mut rival = PostgresTasks::attach(client(), source.clone()).unwrap();
    let start = std::sync::Barrier::new(2);
    let authorization = std::thread::scope(|scope| {
        let start = &start;
        let fence = &other_fence;
        let contest = scope.spawn(move || {
            start.wait();
            rival.authorize_gated_dispatch(fence)
        });
        start.wait();
        store.cancel(&other.id).unwrap();
        contest.join().unwrap()
    });
    assert!(store.authorize_gated_dispatch(&other_fence).is_err());
    let other_seal = flow_model::native_dispatch_gate::SealDispatchGate {
        authority: source,
        hold: store.inspect_hold(&other.id).unwrap().unwrap(),
        actor: seal.actor.clone(),
        reason: seal.reason.clone(),
    };
    match authorization {
        Ok(true) => assert!(
            store
                .seal_dispatch_without_authorization(&other_seal)
                .is_err()
        ),
        Err(Error::Rejected(Rejection::Stale)) => assert!(
            store
                .seal_dispatch_without_authorization(&other_seal)
                .unwrap()
        ),
        another => panic!("unexpected authorization result: {another:?}"),
    }
    let release = StoppedAndAssessed {
        deployment: store.deployment().clone(),
        hold: store.inspect_hold(&inv.id).unwrap().unwrap(),
        actor: StableKey::new("operator").unwrap(),
        reason: StableKey::new("unverified").unwrap(),
        evidence: blob_digest(b"not a gate seal"),
    };
    assert!(
        store
            .release_stopped_and_assessed(&release, |_| panic!(
                "gated hold reached generic verifier"
            ))
            .is_err()
    );

    assert!(
        store
            .reserve_non_start_replacement(&conflicting, &worker, 60_000)
            .is_err()
    );
    let stale = flow_model::native_non_start::NonStartEligibilityRequest {
        authority: deployment("wrong-incarnation"),
        ..decision.clone()
    };
    assert!(
        store
            .reserve_non_start_replacement(&stale, &worker, 60_000)
            .is_err()
    );

    // The output contract digest alone does not cover the intent's input list.
    let mut wrong_intent = serde_json::to_value(&intent).unwrap();
    wrong_intent["inputs"] = serde_json::json!(other_inputs);
    let wrong_intent: ProtectedConsumptionIntent = serde_json::from_value(wrong_intent).unwrap();
    assert_eq!(wrong_intent.contract_digest(), intent.contract_digest());
    let wrong_namespace =
        WriteSet::new(StableKey::new("other-workspace").unwrap(), &scopes).unwrap();
    for (expected_intent, expected_writes) in [
        (&wrong_intent, &writes),
        (&intent, &partial_writes),
        (&intent, &wrong_namespace),
    ] {
        assert!(matches!(
            store.reserve_non_start_replacement_exact(
                &decision,
                &worker,
                60_000,
                expected_intent,
                expected_writes,
            ),
            Err(Error::Rejected(Rejection::Conflict))
        ));
        assert_eq!(
            store.inspect_hold(&inv.id).unwrap().as_ref(),
            Some(&release.hold)
        );
        assert!(store.inspect_hold(&replacement.id).unwrap().is_none());
    }

    // Force failure after ending the original exclusion and inserting the
    // replacement reservation. Nothing except allocator gaps may survive.
    admin
        .batch_execute(
            "CREATE FUNCTION flow_native_v1.fail_use() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'injected use failure'; END $$;
        CREATE TRIGGER fail_use BEFORE INSERT ON flow_native_v1.non_start_use
        FOR EACH ROW EXECUTE FUNCTION flow_native_v1.fail_use();",
        )
        .unwrap();
    assert!(matches!(
        store.reserve_non_start_replacement_exact(&decision, &worker, 60_000, &intent, &writes),
        Err(Error::Database(_))
    ));
    admin
        .batch_execute(
            "DROP TRIGGER fail_use ON flow_native_v1.non_start_use;
        DROP FUNCTION flow_native_v1.fail_use();",
        )
        .unwrap();
    assert_eq!(store.inspect_hold(&inv.id).unwrap(), Some(release.hold));
    assert!(store.inspect_hold(&replacement.id).unwrap().is_none());
    assert_eq!(
        store.lookup_non_start_eligibility(&inv.id).unwrap(),
        Some(decision.clone())
    );

    let overlap = invocation(
        "overlapping-scoped",
        &inv.inputs,
        inv.output_contract.clone(),
    );
    store.submit_scoped(&overlap, &writes).unwrap();
    let mut ordinary = PostgresTasks::attach(client(), store.deployment().clone()).unwrap();
    let mut peer = PostgresTasks::attach(client(), store.deployment().clone()).unwrap();
    let barrier = std::sync::Barrier::new(3);
    let replacement_fence = std::thread::scope(|scope| {
        let (barrier, decision, worker, intent, writes) =
            (&barrier, &decision, &worker, &intent, &writes);
        let overlap = &overlap.id;
        let scoped = scope.spawn(move || {
            barrier.wait();
            ordinary.claim(overlap, worker, 60_000).unwrap()
        });
        let rival = scope.spawn(move || {
            barrier.wait();
            peer.reserve_non_start_replacement_exact(decision, worker, 60_000, intent, writes)
                .unwrap()
        });
        barrier.wait();
        let ours = store
            .reserve_non_start_replacement_exact(decision, worker, 60_000, intent, writes)
            .unwrap();
        let theirs = rival.join().unwrap();
        assert_ne!(ours.is_some(), theirs.is_some());
        assert!(scoped.join().unwrap().is_none());
        ours.or(theirs).unwrap()
    });
    assert_eq!(replacement_fence.invocation, replacement.id);
    assert!(store.inspect_hold(&inv.id).unwrap().is_none());
    assert_eq!(
        store.recover_expired(&inv.id).unwrap(),
        Recovery::ExclusionReleased
    );
    assert_eq!(
        store.cancel(&inv.id).unwrap(),
        Cancellation::ExclusionReleased
    );
    assert!(store.lookup_hold_release(&inv.id).unwrap().is_none());
    assert_eq!(
        store.lookup_dispatch_gate_seal(&inv.id).unwrap(),
        Some(retained.clone())
    );
    assert_eq!(
        store.lookup_non_start_eligibility(&inv.id).unwrap(),
        Some(decision.clone())
    );
    assert!(
        !flow_model::native_non_start::EligibilityRecording::record_bound_non_start_eligibility(
            &mut store, &decision, &retained,
        )
        .unwrap()
    );
    assert!(
        store
            .reserve_non_start_replacement_exact(&decision, &worker, 60_000, &intent, &writes)
            .unwrap()
            .is_none()
    );
    let rejected_completion = Completion {
        fence: replacement_fence.clone(),
        commit: "replacement-without-permit".into(),
        status: OutcomeStatus::Failed,
        outcome: blob_digest(b"must not be accepted without authorization"),
    };
    assert!(store.complete(&rejected_completion).is_err());
    assert!(store.lookup(&rejected_completion.commit).unwrap().is_none());
    assert!(store.authorize_gated_dispatch(&replacement_fence).unwrap());
    assert!(!store.authorize_gated_dispatch(&replacement_fence).unwrap());
    store.cancel(&replacement.id).unwrap();
    let replacement_hold = store
        .inspect_held_consumption(&replacement.id)
        .unwrap()
        .unwrap();
    assert_eq!(
        replacement_hold.hold.summary.attempt,
        replacement_fence.attempt
    );
    assert!(replacement_hold.hold.summary.generation > hold.summary.generation);
    assert_eq!(replacement_hold.hold.writes, hold.writes);
}

/// An authorized gate cannot prove non-start. The trusted seal port reports
/// that as a definite refusal decided before any write; a different retained
/// seal is also a definite refusal. Neither changes the hold or its scopes.
#[test]
#[ignore = "requires a dedicated real PostgreSQL database"]
fn seal_port_refuses_authorized_gate_and_conflicting_seal_before_any_write() {
    use flow_model::native_dispatch_gate::{
        DispatchGateSealing, SealDecision, SealDispatchGate, SealRefusal,
    };
    let mut admin = client();
    let source = deployment("seal-refusal");
    PostgresTasks::initialize(&mut admin, &source).unwrap();
    let mut store = PostgresTasks::attach(client(), source.clone()).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let schema = blob_digest(b"schema");
    seed_inputs(&mut store, &worker, &schema);
    let readers = BTreeMap::from([(schema, blob_digest(b"reader"))]);
    let policy = blob_digest(b"policy");
    let inputs = store.materializations("capture-accepted").unwrap();
    let mut holds = Vec::new();
    for (index, (run, authorize)) in [("authorized", true), ("reserved", false)]
        .into_iter()
        .enumerate()
    {
        let ids = [inputs[index].id.clone()];
        let request = request(&policy, &readers, Some(&ids));
        let plan = store.plan_protected_inputs(&request).unwrap();
        let intent = ProtectedConsumptionIntent::for_selection(&plan, run).unwrap();
        let inv = invocation(run, plan.digest(), intent.contract_digest());
        let declaration = store
            .submit_gated_consumption(&inv, &request, run, &writes(run))
            .unwrap();
        let fence = store
            .reserve_gated_consumption(&inv.id, &worker, 60_000, &declaration, &intent)
            .unwrap()
            .unwrap();
        if authorize {
            assert!(store.authorize_gated_dispatch(&fence).unwrap());
        }
        store.cancel(&inv.id).unwrap();
        holds.push((
            inv.id.clone(),
            store.inspect_hold(&inv.id).unwrap().unwrap(),
        ));
    }
    let seal = |hold: &flow_model::native_hold::HoldDetails, reason: &str| SealDispatchGate {
        authority: source.clone(),
        hold: hold.clone(),
        actor: StableKey::new("operator").unwrap(),
        reason: StableKey::new(reason).unwrap(),
    };
    let (authorized, authorized_hold) = &holds[0];
    for _ in 0..2 {
        assert_eq!(
            DispatchGateSealing::seal_dispatch_without_authorization(
                &mut store,
                &seal(authorized_hold, "non-start")
            )
            .unwrap(),
            SealDecision::Refused(SealRefusal::GateAuthorized)
        );
        assert_eq!(store.lookup_dispatch_gate_seal(authorized).unwrap(), None);
        assert_eq!(
            store.inspect_hold(authorized).unwrap().as_ref(),
            Some(authorized_hold)
        );
    }
    let (reserved, reserved_hold) = &holds[1];
    let mut stale = seal(reserved_hold, "non-start");
    stale.hold.summary.generation += 1;
    assert_eq!(
        DispatchGateSealing::seal_dispatch_without_authorization(&mut store, &stale).unwrap(),
        SealDecision::Refused(SealRefusal::Stale)
    );
    let first = seal(reserved_hold, "non-start");
    assert_eq!(
        DispatchGateSealing::seal_dispatch_without_authorization(&mut store, &first).unwrap(),
        SealDecision::Sealed
    );
    assert_eq!(
        DispatchGateSealing::seal_dispatch_without_authorization(
            &mut store,
            &seal(reserved_hold, "different")
        )
        .unwrap(),
        SealDecision::Refused(SealRefusal::NotSealable)
    );
    assert_eq!(
        DispatchGateSealing::seal_dispatch_without_authorization(&mut store, &first).unwrap(),
        SealDecision::Retained
    );
    let retained = store.lookup_dispatch_gate_seal(reserved).unwrap().unwrap();
    assert_eq!(retained.reason.as_str(), "non-start");
    // A seal keeps the hold and its write scopes.
    assert_eq!(
        store.inspect_hold(reserved).unwrap().as_ref(),
        Some(reserved_hold)
    );
}

#[test]
#[ignore = "requires the isolated PostgreSQL gated reservation dump"]
fn seal_history_survives_postgres_restore() {
    let mut admin = client();
    let source = deployment("source-incarnation");
    let id = invocation("gated", "unused", String::new()).id;
    PostgresTasks::stage_restore(&mut admin, &source).unwrap();
    let use_row = admin
        .query_one(
            "DELETE FROM flow_native_v1.non_start_use
        RETURNING original_attempt,replacement_attempt,replacement_generation",
            &[],
        )
        .unwrap();
    assert!(matches!(
        PostgresTasks::validate_restore(&mut admin, &source),
        Err(Error::Invariant)
    ));
    admin
        .execute(
            "INSERT INTO flow_native_v1.non_start_use VALUES ($1,$2,$3)",
            &[
                &use_row.get::<_, String>(0),
                &use_row.get::<_, String>(1),
                &use_row.get::<_, i64>(2),
            ],
        )
        .unwrap();
    PostgresTasks::validate_restore(&mut admin, &source).unwrap();
    let mut staged = PostgresTasks::attach(client(), source.clone()).unwrap();
    let seal = staged.lookup_dispatch_gate_seal(&id).unwrap().unwrap();
    let decision = staged.lookup_non_start_eligibility(&id).unwrap().unwrap();
    assert_eq!(decision.authority, source);
    assert_eq!(decision.replacement.run, "replacement");
    assert!(staged.record_non_start_eligibility(&decision).is_err());
    assert!(
        flow_model::native_non_start::EligibilityRecording::record_bound_non_start_eligibility(
            &mut staged,
            &decision,
            &seal,
        )
        .is_err()
    );
    assert!(
        staged
            .reserve_non_start_replacement(&decision, "inactive-worker", 60_000)
            .is_err()
    );
    assert!(staged.lookup_hold_release(&id).unwrap().is_none());
    assert!(staged.inspect_hold(&id).unwrap().is_none());
    let held = staged
        .inspect_held_consumption(&decision.replacement)
        .unwrap()
        .unwrap();
    assert_eq!(held.hold.summary.attempt, use_row.get::<_, String>(1));
    assert_eq!(seal.authority, source);
    assert_eq!(seal.actor.as_str(), "operator");
    assert_eq!(seal.reason.as_str(), "sealed");
    assert_eq!(
        seal.original.summary.reason,
        HoldReason::PriorDispatchUnresolved
    );
    let fresh = deployment("gated-restored-incarnation");
    PostgresTasks::activate_restore(&mut admin, &source, &fresh).unwrap();
    assert!(staged.lookup_dispatch_gate_seal(&id).is_err());
    let mut active = PostgresTasks::attach(client(), fresh).unwrap();
    for store in [&mut staged, &mut active] {
        assert!(
            flow_model::native_non_start::EligibilityRecording::record_bound_non_start_eligibility(
                store, &decision, &seal,
            )
            .is_err()
        );
    }
    let worker = active.register_worker("fresh-worker").unwrap();
    assert!(
        active
            .reserve_non_start_replacement(&decision, &worker, 60_000)
            .is_err()
    );
    assert_eq!(active.lookup_dispatch_gate_seal(&id).unwrap(), Some(seal));
    assert_eq!(
        active.lookup_non_start_eligibility(&id).unwrap(),
        Some(decision)
    );
}

#[test]
#[ignore = "requires a dedicated real PostgreSQL database"]
fn exact_protected_consumption_accepts_only_verified_success() {
    let mut admin = client();
    let source = deployment("source-incarnation");
    PostgresTasks::initialize(&mut admin, &source).unwrap();
    let mut store = PostgresTasks::attach(client(), source.clone()).unwrap();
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
    let plan = store.plan_protected_inputs(&first).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&plan, OPERATION).unwrap();
    let receipt_digest = blob_digest(b"destination receipt");
    let observed = evidence(&plan, &all[..1], &receipt_digest);
    let confirmation = ConsumptionConfirmation::for_selection(&plan, &observed).unwrap();
    let inv = invocation("first", plan.digest(), confirmation.contract_digest());
    let warehouse = writes("warehouse");

    let whole_plan = store.plan_capture_inputs(&whole).unwrap();
    assert!(matches!(
        store.plan_protected_inputs(&whole),
        Err(Error::Rejected(Rejection::Invalid))
    ));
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
    change_intent_target(&mut admin, "target-v1", "target-v9");
    assert!(matches!(
        store.submit_protected_consumption(&inv, &first, OPERATION, &warehouse),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    change_intent_target(&mut admin, "target-v9", "target-v1");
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

    // A plain protected invocation can match every admission and invocation
    // digest, but it has no persisted consumption intent.
    let mut plain = inv.clone();
    plain.id.run = "plain".into();
    store.submit_protected(&plain, &declaration).unwrap();
    assert!(
        store
            .claim_consumption(&plain.id, &worker, 60_000, &declaration, &intent)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        invocation_state(&mut admin, "plain"),
        ("ready".into(), 0, 0, 0, 0)
    );

    // A replacement destination shares the operation and application keys.
    // Neither those keys nor the corresponding write set suffice for dispatch.
    let replacement = CaptureSelectionRequest {
        target_incarnation: "target-v2",
        ..first
    };
    let replacement_plan = store.plan_protected_inputs(&replacement).unwrap();
    let wrong_intent =
        ProtectedConsumptionIntent::for_selection(&replacement_plan, OPERATION).unwrap();
    assert_eq!(
        wrong_intent.binding_pin().unwrap(),
        declaration.binding_pin()
    );
    assert!(matches!(
        store.claim_consumption(&inv.id, &worker, 60_000, &declaration, &wrong_intent),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    // Even with matching selection, contract, and repeat keys, a caller may
    // not substitute the scope in its deserialized intent.
    let mut wrong_scope = serde_json::to_value(&intent).unwrap();
    wrong_scope["scope"]["target_incarnation"] = "target-v2".into();
    let wrong_scope: ProtectedConsumptionIntent = serde_json::from_value(wrong_scope).unwrap();
    assert_eq!(wrong_scope.contract_digest(), intent.contract_digest());
    assert_eq!(
        wrong_scope.binding_pin().unwrap(),
        declaration.binding_pin()
    );
    assert!(matches!(
        store.claim_consumption(&inv.id, &worker, 60_000, &declaration, &wrong_scope),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let wrong_writes = protected_admission(&plan, OPERATION, writes("other-write")).unwrap();
    assert!(matches!(
        store.claim_consumption(&inv.id, &worker, 60_000, &wrong_writes, &intent),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert_eq!(
        invocation_state(&mut admin, "first"),
        ("ready".into(), 0, 0, 0, 0)
    );
    let raw: String = admin
        .query_one(
            "SELECT protected_consumption FROM flow_native_v1.invocation WHERE run = 'first'",
            &[],
        )
        .unwrap()
        .get(0);
    let invalid = raw.replace(OPERATION, "other-operation");
    admin
        .execute(
            "UPDATE flow_native_v1.invocation SET protected_consumption = $1 WHERE run = 'first'",
            &[&invalid],
        )
        .unwrap();
    assert!(matches!(
        store.claim_consumption(&inv.id, &worker, 60_000, &declaration, &intent),
        Err(Error::Invariant)
    ));
    assert_eq!(
        invocation_state(&mut admin, "first"),
        ("ready".into(), 0, 0, 0, 0)
    );
    admin
        .execute(
            "UPDATE flow_native_v1.invocation SET protected_consumption = $1 WHERE run = 'first'",
            &[&raw],
        )
        .unwrap();
    let cmd = Completion {
        fence: store
            .claim_consumption(&inv.id, &worker, 60_000, &declaration, &intent)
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
        store.confirm_consumption(&cmd, &first, &observed, verify),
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
        store.confirm_consumption(&cmd, &first, &observed, verify),
        Err(Error::Invariant)
    ));
    change_operation(&mut admin, "wrong-application-operation", OPERATION);
    // The retained target is not part of the protected key, but changing it
    // invalidates the retained intent's integrity check.
    change_intent_target(&mut admin, "target-v1", "target-v9");
    assert!(matches!(
        store.confirm_consumption(&cmd, &first, &observed, verify),
        Err(Error::Invariant)
    ));
    assert!(store.lookup(COMMIT).unwrap().is_none());
    assert!(
        store
            .consumed_input(plan.scope(), &all[0])
            .unwrap()
            .is_none()
    );
    change_intent_target(&mut admin, "target-v9", "target-v1");
    assert_eq!(
        store
            .confirm_consumption(&cmd, &first, &observed, verify)
            .unwrap()
            .completion,
        cmd
    );
    assert_eq!(
        store.lookup_consumption_reconciliation(&inv.id).unwrap(),
        None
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
    assert!(store.inspect_held_consumption(&inv.id).unwrap().is_none());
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
            .claim_consumption(&repeated.id, &worker, 60_000, &repeat, &intent)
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
    let intent = ProtectedConsumptionIntent::for_selection(&group, operation).unwrap();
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
            .claim_consumption(&grouped.id, &worker, 60_000, &declaration, &intent)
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

    // Carry a never-admitted operation through restore.
    let second = request(&policy, &readers, Some(&all[1..]));
    let plan = store.plan_protected_inputs(&second).unwrap();
    let ready = invocation(
        "ready-for-restore",
        plan.digest(),
        contract_digest(&plan, "load-second").unwrap(),
    );
    store
        .submit_protected_consumption(&ready, &second, "load-second", &warehouse)
        .unwrap();
    assert!(store.inspect_held_consumption(&ready.id).unwrap().is_none());
    exercise_held_history(&mut admin, &mut store, &source, &worker, &whole, &all);
}

fn exercise_held_history(
    admin: &mut Client,
    store: &mut PostgresTasks,
    source: &Deployment,
    worker: &str,
    request: &CaptureSelectionRequest<'_>,
    all: &[String],
) {
    let id = |run: &str| invocation(run, "", String::new()).id;
    assert!(
        store
            .inspect_held_consumption(&id("missing"))
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        store.inspect_held_consumption(&id("")),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    for run in [
        "held-history",
        "cancel-history",
        "failed-history",
        "plain-history",
        "confirm-history",
        "ordinary-history",
    ] {
        let request = CaptureSelectionRequest {
            consumer: run,
            exact_inputs: Some(all),
            ..*request
        };
        let plan = store.plan_protected_inputs(&request).unwrap();
        let intent = ProtectedConsumptionIntent::for_selection(&plan, run).unwrap();
        let inv = invocation(run, plan.digest(), intent.contract_digest());
        let write_set = WriteSet::new(
            StableKey::new(WS).unwrap(),
            &[
                WriteScope::Resource(StableKey::new(run).unwrap()),
                WriteScope::Asset {
                    asset: StableKey::new(run).unwrap(),
                    partition: Some(StableKey::new("partition").unwrap()),
                },
            ],
        )
        .unwrap();
        let admission = match run {
            "plain-history" => {
                let declaration = protected_admission(&plan, run, write_set.clone()).unwrap();
                store.submit_protected(&inv, &declaration).unwrap();
                store.claim_protected(&inv.id, worker, 60_000, &declaration)
            }
            "confirm-history" => {
                store
                    .submit_consumption(&inv, &request, run, &write_set)
                    .unwrap();
                store.claim(&inv.id, worker, 60_000)
            }
            "ordinary-history" => {
                store.submit_scoped(&inv, &write_set).unwrap();
                store.claim(&inv.id, worker, 60_000)
            }
            _ => {
                let declaration = store
                    .submit_protected_consumption(&inv, &request, run, &write_set)
                    .unwrap();
                store.claim_consumption(&inv.id, worker, 60_000, &declaration, &intent)
            }
        }
        .unwrap()
        .unwrap();
        assert!(store.inspect_held_consumption(&inv.id).unwrap().is_none());
        if run == "failed-history" {
            let failed = Completion {
                fence: admission.fence,
                commit: "held-fixture-accepted-failure".into(),
                status: OutcomeStatus::Failed,
                outcome: blob_digest(b"failed"),
            };
            store.complete(&failed).unwrap();
            assert!(matches!(
                store.inspect_hold(&inv.id).unwrap().unwrap().summary.reason,
                HoldReason::AcceptedFailure { .. }
            ));
            assert!(store.inspect_held_consumption(&inv.id).unwrap().is_none());
            continue;
        }
        if run == "held-history" {
            admin
                .execute(
                    "UPDATE flow_native_v1.attempt SET deadline_ms = 0 WHERE id = $1",
                    &[&admission.fence.attempt],
                )
                .unwrap();
            assert!(store.inspect_held_consumption(&inv.id).unwrap().is_none());
            assert_eq!(store.recover_expired(&inv.id).unwrap(), Recovery::Held);
        } else {
            assert_eq!(
                store.cancel(&inv.id).unwrap(),
                Cancellation::HeldForRecovery
            );
        }
        let hold = store.inspect_hold(&inv.id).unwrap().unwrap();
        assert_eq!(hold.writes, write_set);
        assert_eq!(hold.summary.attempt, admission.fence.attempt);
        assert_eq!(hold.summary.epoch, admission.fence.epoch);
        assert_eq!(
            hold.summary.reason,
            if run == "held-history" {
                HoldReason::PriorDispatchUnresolved
            } else {
                HoldReason::CancelledAfterAdmission
            }
        );
        if !matches!(run, "held-history" | "cancel-history") {
            assert!(store.inspect_held_consumption(&inv.id).unwrap().is_none());
            continue;
        }
        let before = invocation_state(admin, run);
        let found = store.inspect_held_consumption(&inv.id).unwrap().unwrap();
        assert_eq!(found.intent, intent);
        assert_eq!(found.hold, hold);
        assert_eq!(invocation_state(admin, run), before);
        assert!(
            store
                .consumed_input(intent.scope(), &all[0])
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            store.renew(&admission.fence, 60_000),
            Err(Error::Rejected(Rejection::Stale))
        ));
    }

    let held = id("held-history");
    let wrong_revision = InvocationId {
        revision: "other-revision".into(),
        ..held.clone()
    };
    assert!(
        store
            .inspect_held_consumption(&wrong_revision)
            .unwrap()
            .is_none()
    );
    let original_inputs = store
        .inspect_held_consumption(&held)
        .unwrap()
        .unwrap()
        .intent
        .selection_digest()
        .to_owned();
    let wrong_inputs = blob_digest(b"wrong held input pin");
    // Intent integrity, invocation pins, the full write declaration, and
    // the attempt's retained keys must all agree before returning a result.
    for (sql, changed, original) in [
        (
            "UPDATE flow_native_v1.invocation SET protected_consumption = replace(protected_consumption, $1, $2) WHERE run = 'held-history'",
            "target-v9",
            "target-v1",
        ),
        (
            "UPDATE flow_native_v1.invocation SET inputs = $2 WHERE run = 'held-history' AND inputs = $1",
            wrong_inputs.as_str(),
            original_inputs.as_str(),
        ),
        (
            "UPDATE flow_native_v1.invocation SET scope_count = $2::text::integer WHERE run = 'held-history' AND scope_count = $1::text::integer",
            "1",
            "2",
        ),
        (
            "UPDATE flow_native_v1.protected_key SET key = $2 WHERE run = 'held-history' AND kind = 'operation' AND key = $1",
            "changed-operation",
            "held-history",
        ),
    ] {
        assert_eq!(admin.execute(sql, &[&original, &changed]).unwrap(), 1);
        assert!(matches!(
            store.inspect_held_consumption(&held),
            Err(Error::Invariant)
        ));
        assert_eq!(admin.execute(sql, &[&changed, &original]).unwrap(), 1);
    }
    let assessment = StoppedAndAssessed {
        deployment: source.clone(),
        hold: store.inspect_held_consumption(&held).unwrap().unwrap().hold,
        actor: StableKey::new("operator").unwrap(),
        reason: StableKey::new("stopped").unwrap(),
        evidence: blob_digest(b"assessment"),
    };
    store
        .release_stopped_and_assessed(&assessment, |_| true)
        .unwrap();
    assert!(store.lookup_hold_release(&held).unwrap().is_some());
    assert!(store.inspect_held_consumption(&held).unwrap().is_none());
}

#[test]
#[ignore = "requires a dedicated PostgreSQL clone of the protected consumption fixture"]
fn restore_binds_protected_consumption_to_confirmation() {
    let mut admin = client();
    let copied = deployment("source-incarnation");
    PostgresTasks::stage_restore(&mut admin, &copied).unwrap();
    PostgresTasks::validate_restore(&mut admin, &copied).unwrap();
    let staged = PostgresTasks::attach(client(), copied.clone()).unwrap();
    let cancelled = invocation("cancel-history", "", String::new()).id;
    let held = staged
        .inspect_held_consumption(&cancelled)
        .unwrap()
        .unwrap();
    assert_eq!(
        held.hold.summary.reason,
        HoldReason::CancelledAfterAdmission
    );
    change_operation(&mut admin, OPERATION, "wrong-application-operation");
    assert!(matches!(
        PostgresTasks::validate_restore(&mut admin, &copied),
        Err(Error::Invariant)
    ));
    change_operation(&mut admin, "wrong-application-operation", OPERATION);
    change_intent_target(&mut admin, "target-v1", "target-v9");
    assert!(matches!(
        PostgresTasks::validate_restore(&mut admin, &copied),
        Err(Error::Invariant)
    ));
    change_intent_target(&mut admin, "target-v9", "target-v1");
    // The regrouped invocation never acquired keys or accepted an outcome.
    let retained: String = admin
        .query_one(
            "SELECT protected_consumption FROM flow_native_v1.invocation WHERE run = 'regroup'",
            &[],
        )
        .unwrap()
        .get(0);
    for invalid in [
        "{}".to_owned(),
        format!(" {retained}"),
        retained.replace("regrouped-load", "wrong-load"),
    ] {
        admin.execute("UPDATE flow_native_v1.invocation SET protected_consumption = $1 WHERE run = 'regroup'", &[&invalid]).unwrap();
        assert!(matches!(
            PostgresTasks::validate_restore(&mut admin, &copied),
            Err(Error::Invariant)
        ));
    }
    admin
        .execute(
            "UPDATE flow_native_v1.invocation SET protected_consumption = $1 WHERE run = 'regroup'",
            &[&retained],
        )
        .unwrap();
    let fresh = deployment("restored-incarnation");
    PostgresTasks::activate_restore(&mut admin, &copied, &fresh).unwrap();
    let mut store = PostgresTasks::attach(client(), fresh.clone()).unwrap();
    assert!(matches!(
        staged.inspect_held_consumption(&cancelled),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    assert_eq!(
        store.inspect_held_consumption(&cancelled).unwrap(),
        Some(held)
    );
    let released = invocation("held-history", "", String::new()).id;
    assert!(store.inspect_held_consumption(&released).unwrap().is_none());
    let worker = store.register_worker("worker").unwrap();
    let readers = BTreeMap::from([(blob_digest(b"schema"), blob_digest(b"reader"))]);
    let policy = blob_digest(b"policy");
    let ids: Vec<_> = store
        .materializations("capture-accepted")
        .unwrap()
        .into_iter()
        .map(|m| m.id)
        .collect();
    let first = request(&policy, &readers, Some(&ids[..1]));
    let plan = store.plan_protected_inputs(&first).unwrap();
    let digest = blob_digest(b"destination receipt");
    let observed = evidence(&plan, &ids[..1], &digest);
    let receipt = store.lookup(COMMIT).unwrap().unwrap();
    assert_eq!(receipt.completion.fence.deployment, copied);
    assert_eq!(
        store
            .confirm_consumption(&receipt.completion, &first, &observed, |_| panic!(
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
    let intent = ProtectedConsumptionIntent::for_selection(&plan, operation).unwrap();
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
            .claim_consumption(&inv.id, &worker, 60_000, &declaration, &intent)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        invocation_state(&mut admin, &inv.id.run),
        ("ready".into(), 0, 0, 0, 0)
    );

    let second = request(&policy, &readers, Some(&ids[1..]));
    let plan = store.plan_protected_inputs(&second).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&plan, "load-second").unwrap();
    let declaration = protected_admission(&plan, "load-second", writes("warehouse")).unwrap();
    let ready = invocation("ready-for-restore", plan.digest(), intent.contract_digest());
    let claim = store
        .claim_consumption(&ready.id, &worker, 60_000, &declaration, &intent)
        .unwrap()
        .unwrap();
    assert_eq!(claim.invocation, ready);
    assert_eq!(claim.fence.deployment, fresh);
}

fn pid(client: &mut impl GenericClient) -> i32 {
    client
        .query_one("SELECT pg_backend_pid()", &[])
        .unwrap()
        .get(0)
}

fn wait_advisory(observer: &mut Client, blocked: i32, blocker: i32) {
    let deadline = Instant::now() + Duration::from_secs(3);
    while !observer.query_one(
        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $2 AND wait_event = 'advisory' AND $1 = ANY(pg_blocking_pids(pid)))",
        &[&blocker, &blocked],
    ).unwrap().get::<_, bool>(0) {
        assert!(Instant::now() < deadline, "expected advisory lock wait: {blocked} blocked by {blocker}");
        thread::sleep(Duration::from_millis(10));
    }
}

fn arbitrate<A: Send, B: Send>(
    observer: &mut Client,
    deployment: &Deployment,
    first: impl FnOnce(PostgresTasks) -> A + Send,
    second: impl FnOnce(PostgresTasks) -> B + Send,
) -> (A, B) {
    let mut gate = client();
    let gate_pid = pid(&mut gate);
    let mut gate = gate.transaction().unwrap();
    gate.batch_execute("SELECT pg_advisory_xact_lock(7635, 605)")
        .unwrap();
    let mut first_session = client();
    let first_pid = pid(&mut first_session);
    let first_store = PostgresTasks::attach(first_session, deployment.clone()).unwrap();
    let mut second_session = client();
    let second_pid = pid(&mut second_session);
    let second_store = PostgresTasks::attach(second_session, deployment.clone()).unwrap();
    thread::scope(|scope| {
        let winner = scope.spawn(|| first(first_store));
        // First writer stopped inside an insert while holding the progress lock.
        wait_advisory(observer, first_pid, gate_pid);
        let waiter = scope.spawn(|| second(second_store));
        // The other writer has disjoint declared write anchors, and waits on
        // the progress lock itself, not an invocation or a unique index.
        wait_advisory(observer, second_pid, first_pid);
        gate.commit().unwrap();
        (winner.join().unwrap(), waiter.join().unwrap())
    })
}

fn invocation_state(client: &mut Client, run: &str) -> (String, i64, i64, i64, i64) {
    let row = client
        .query_one(
            "SELECT state, epoch,
        (SELECT count(*) FROM flow_native_v1.attempt WHERE run = $1),
        (SELECT count(*) FROM flow_native_v1.protected_key WHERE run = $1),
        (SELECT count(*) FROM flow_native_v1.write_reservation WHERE run = $1)
        FROM flow_native_v1.invocation WHERE run = $1",
            &[&run],
        )
        .unwrap();
    (row.get(0), row.get(1), row.get(2), row.get(3), row.get(4))
}

const RECONCILE_WINNER: &str = "operator-won";
const ASSESS_WINNER: &str = "assessment-won";
const AFTER_RESTORE: &str = "after-restore-reconciliation";

fn reconciliation_request(store: &PostgresTasks, run: &str) -> ReconcileConsumption {
    let id = invocation(run, "", String::new()).id;
    let held = store.inspect_held_consumption(&id).unwrap().unwrap();
    // Simulate a lookup of the original retained intent at the destination;
    // no capture selection or original object reader is used for recovery.
    let intent = &held.intent;
    let raw = serde_json::json!({
        "scope": intent.scope(), "operation": intent.operation(),
        "selection_digest": intent.selection_digest(), "receipt_digest": blob_digest(b"original committed result"),
        "applied": intent.inputs(), "changed_rows": 0,
    });
    let confirmation = serde_json::from_value(raw).unwrap();
    ReconcileConsumption {
        authority: store.deployment().clone(),
        held,
        actor: StableKey::new("operator").unwrap(),
        reason: StableKey::new("original-result-verified").unwrap(),
        commit: StableKey::new(run).unwrap(),
        confirmation,
    }
}

fn assessment(request: &ReconcileConsumption) -> StoppedAndAssessed {
    StoppedAndAssessed {
        deployment: request.authority.clone(),
        hold: request.held.hold.clone(),
        actor: request.actor.clone(),
        reason: StableKey::new("stopped").unwrap(),
        evidence: blob_digest(b"stop assessment"),
    }
}

#[test]
#[ignore = "requires a dedicated real PostgreSQL database"]
fn reconciliation_rechecks_holds_and_rolls_back_or_accepts_once() {
    let mut admin = client();
    let source = deployment("reconciliation-source");
    PostgresTasks::initialize(&mut admin, &source).unwrap();
    let mut store = PostgresTasks::attach(client(), source.clone()).unwrap();
    let worker = store.register_worker("original-worker").unwrap();
    let schema = blob_digest(b"schema");
    seed_inputs(&mut store, &worker, &schema);
    let readers = BTreeMap::from([(schema, blob_digest(b"reader"))]);
    let policy = blob_digest(b"policy");
    let all: Vec<_> = store
        .materializations("capture-accepted")
        .unwrap()
        .into_iter()
        .map(|m| m.id)
        .collect();
    let mut fences = BTreeMap::<&str, Fence>::new();
    for run in [RECONCILE_WINNER, ASSESS_WINNER, AFTER_RESTORE] {
        let request = CaptureSelectionRequest {
            consumer: run,
            ..request(&policy, &readers, Some(&all))
        };
        let plan = store.plan_protected_inputs(&request).unwrap();
        let intent = ProtectedConsumptionIntent::for_selection(&plan, run).unwrap();
        let inv = invocation(run, plan.digest(), intent.contract_digest());
        let declaration = store
            .submit_protected_consumption(&inv, &request, run, &writes(run))
            .unwrap();
        let claim = store
            .claim_consumption(&inv.id, &worker, 60_000, &declaration, &intent)
            .unwrap()
            .unwrap();
        fences.insert(run, claim.fence);
        if run == RECONCILE_WINNER {
            admin
                .execute(
                    "UPDATE flow_native_v1.attempt SET deadline_ms = 0 WHERE id = $1",
                    &[&fences[run].attempt],
                )
                .unwrap();
            assert_eq!(store.recover_expired(&inv.id).unwrap(), Recovery::Held);
        } else {
            assert_eq!(
                store.cancel(&inv.id).unwrap(),
                Cancellation::HeldForRecovery
            );
        }
    }
    let winner = reconciliation_request(&store, RECONCILE_WINNER);
    let released = reconciliation_request(&store, ASSESS_WINNER);
    let id = &winner.held.hold.summary.invocation;
    let before = invocation_state(&mut admin, RECONCILE_WINNER);
    let mut competitor = PostgresTasks::attach(client(), source.clone()).unwrap();

    let mut wrong = winner.clone();
    wrong.held.hold.writes = writes("other-resource");
    assert!(matches!(
        store.reconcile_consumption(&wrong, |_| panic!("wrong hold")),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        store.reconcile_consumption(&winner, |_| false),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    // The release wins during verification. This cannot complete if the
    // verifier holds the invocation lock; the competing session would time out.
    assert!(matches!(
        store.reconcile_consumption(&released, |_| {
            competitor
                .release_stopped_and_assessed(&assessment(&released), |_| true)
                .unwrap();
            true
        }),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert!(store.lookup(ASSESS_WINNER).unwrap().is_none());
    assert_eq!(
        store
            .lookup_consumption_reconciliation(&released.held.hold.summary.invocation)
            .unwrap(),
        None
    );

    // Force the error at commit, after all acceptance and release writes.
    admin.batch_execute("CREATE FUNCTION public.reconciliation_gate() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'fixture commit failure'; END $$;
        CREATE CONSTRAINT TRIGGER reconciliation_gate AFTER INSERT ON flow_native_v1.consumption_reconciliation
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.reconciliation_gate();").unwrap();
    assert!(matches!(
        store.reconcile_consumption(&winner, |_| true),
        Err(Error::Database(_))
    ));
    assert_eq!(invocation_state(&mut admin, RECONCILE_WINNER), before);
    assert_eq!(
        store.inspect_held_consumption(id).unwrap(),
        Some(winner.held.clone())
    );
    assert!(store.lookup(RECONCILE_WINNER).unwrap().is_none());
    assert!(
        !store
            .pending_outcomes(10)
            .unwrap()
            .contains(&RECONCILE_WINNER.to_string())
    );
    for input in &all {
        assert_eq!(
            store
                .consumed_input(winner.confirmation.scope(), input)
                .unwrap(),
            None
        );
    }
    admin.batch_execute("CREATE OR REPLACE FUNCTION public.reconciliation_gate() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN PERFORM pg_advisory_xact_lock(7635, 605); RETURN NULL; END $$;").unwrap();

    let mut gate = client();
    let gate_pid = pid(&mut gate);
    let mut gate = gate.transaction().unwrap();
    gate.batch_execute("SELECT pg_advisory_xact_lock(7635, 605)")
        .unwrap();
    let mut first = client();
    let first_pid = pid(&mut first);
    let mut first = PostgresTasks::attach(first, source.clone()).unwrap();
    let mut second = client();
    let second_pid = pid(&mut second);
    let mut second = PostgresTasks::attach(second, source.clone()).unwrap();
    let receipt = thread::scope(|scope| {
        let accepting = scope.spawn(|| first.reconcile_consumption(&winner, |_| true).unwrap());
        wait_advisory(&mut admin, first_pid, gate_pid);
        let replaying = scope.spawn(|| {
            second
                .reconcile_consumption(&winner, |_| panic!("already accepted"))
                .unwrap()
        });
        let deadline = Instant::now() + Duration::from_secs(3);
        while !admin
            .query_one(
                "SELECT $1 = ANY(pg_blocking_pids($2))",
                &[&first_pid, &second_pid],
            )
            .unwrap()
            .get::<_, bool>(0)
        {
            assert!(
                Instant::now() < deadline,
                "expected replay to wait on the invocation lock"
            );
            thread::sleep(Duration::from_millis(10));
        }
        assert!(store.lookup(RECONCILE_WINNER).unwrap().is_none());
        assert_eq!(store.lookup_consumption_reconciliation(id).unwrap(), None);
        gate.commit().unwrap();
        let original = accepting.join().unwrap();
        assert_eq!(replaying.join().unwrap(), original);
        original
    });
    assert_eq!(receipt.receipt.completion.fence, fences[RECONCILE_WINNER]);
    assert!(receipt.resolution_generation > winner.held.hold.summary.generation);
    assert_eq!(
        store.lookup(RECONCILE_WINNER).unwrap(),
        Some(receipt.receipt.clone())
    );
    let record = ConsumptionReconciliationRecord {
        authority: winner.authority.clone(),
        original: winner.held.clone(),
        actor: winner.actor.clone(),
        reason: winner.reason.clone(),
        confirmation: winner.confirmation.clone(),
        result: receipt.clone(),
    };
    assert_eq!(
        store.lookup_consumption_reconciliation(id).unwrap(),
        Some(record.clone())
    );
    for other in [
        InvocationId {
            revision: "other".into(),
            ..id.clone()
        },
        InvocationId {
            task: "other".into(),
            ..id.clone()
        },
        InvocationId {
            run: "other".into(),
            ..id.clone()
        },
    ] {
        assert_eq!(
            store.lookup_consumption_reconciliation(&other).unwrap(),
            None
        );
    }
    assert!(matches!(
        store.lookup_consumption_reconciliation(&InvocationId {
            task: String::new(),
            ..id.clone()
        }),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    assert!(
        store
            .pending_outcomes(10)
            .unwrap()
            .contains(&RECONCILE_WINNER.to_string())
    );
    assert!(store.inspect_held_consumption(id).unwrap().is_none());
    assert!(store.lookup_hold_release(id).unwrap().is_none());
    assert_eq!(
        invocation_state(&mut admin, RECONCILE_WINNER),
        ("complete".into(), 1, 1, 3, 1)
    );
    for input in &all {
        assert_eq!(
            store
                .consumed_input(winner.confirmation.scope(), input)
                .unwrap()
                .as_deref(),
            Some(RECONCILE_WINNER)
        );
    }
    assert!(matches!(
        store.renew(&fences[RECONCILE_WINNER], 60_000),
        Err(Error::Rejected(Rejection::Stale))
    ));
    let exact = CaptureSelectionRequest {
        consumer: RECONCILE_WINNER,
        ..request(&policy, &readers, Some(&all))
    };
    let plan = store.plan_protected_inputs(&exact).unwrap();
    let digest = blob_digest(b"original committed result");
    let evidence = DestinationEvidence {
        operation: RECONCILE_WINNER,
        ..evidence(&plan, &all, &digest)
    };
    assert!(matches!(
        store.complete_consumption(&receipt.receipt.completion, &exact, &evidence, |_| panic!(
            "worker cannot replay operator acceptance"
        )),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let repeat = invocation(
        "repeat-reconciled",
        plan.digest(),
        winner.held.intent.contract_digest(),
    );
    let declaration = store
        .submit_protected_consumption(&repeat, &exact, RECONCILE_WINNER, &writes("disjoint"))
        .unwrap();
    assert!(
        store
            .claim_consumption(
                &repeat.id,
                &worker,
                60_000,
                &declaration,
                &winner.held.intent
            )
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        store.release_stopped_and_assessed(&assessment(&winner), |_| panic!("already reconciled")),
        Err(Error::Rejected(Rejection::Stale))
    ));
    let mut wrong = winner.clone();
    wrong.actor = StableKey::new("other-operator").unwrap();
    assert!(matches!(
        store.reconcile_consumption(&wrong, |_| panic!("not exact replay")),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(store.acknowledge_outcome(RECONCILE_WINNER).unwrap());
    assert_eq!(
        store
            .reconcile_consumption(&winner, |_| panic!("exact replay"))
            .unwrap(),
        receipt
    );
    assert_eq!(
        store.lookup_consumption_reconciliation(id).unwrap(),
        Some(record)
    );
    assert!(
        !store
            .pending_outcomes(10)
            .unwrap()
            .contains(&RECONCILE_WINNER.to_string())
    );
    admin.batch_execute("DROP TRIGGER reconciliation_gate ON flow_native_v1.consumption_reconciliation; DROP FUNCTION public.reconciliation_gate();").unwrap();
}

#[test]
#[ignore = "requires a dedicated PostgreSQL clone of the reconciliation fixture"]
fn reconciliation_restore_preserves_audit_and_original_attempt() {
    let mut admin = client();
    let copied = deployment("reconciliation-source");
    PostgresTasks::stage_restore(&mut admin, &copied).unwrap();
    PostgresTasks::validate_restore(&mut admin, &copied).unwrap();
    let mut staged = PostgresTasks::attach(client(), copied.clone()).unwrap();
    let winner = invocation(RECONCILE_WINNER, "", String::new()).id;
    assert!(matches!(
        staged.check_reconciliation_authority(),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    let record = staged
        .lookup_consumption_reconciliation(&winner)
        .unwrap()
        .unwrap();
    assert_eq!(record.authority, copied);
    assert_eq!(record.original.hold.summary.invocation, winner);
    assert_eq!(
        record.original.hold.summary.reason,
        HoldReason::PriorDispatchUnresolved
    );
    assert_eq!(record.result.receipt.completion.fence.deployment, copied);
    assert_eq!(
        record.result.receipt,
        staged.lookup(RECONCILE_WINNER).unwrap().unwrap()
    );
    let committed = ReconcileConsumption {
        authority: record.authority.clone(),
        held: record.original.clone(),
        actor: record.actor.clone(),
        reason: record.reason.clone(),
        commit: StableKey::new(RECONCILE_WINNER).unwrap(),
        confirmation: record.confirmation.clone(),
    };
    let request = reconciliation_request(&staged, AFTER_RESTORE);
    let unresolved = request.held.hold.summary.invocation.clone();
    assert_eq!(
        staged
            .lookup_consumption_reconciliation(&unresolved)
            .unwrap(),
        None
    );
    assert!(matches!(
        staged.reconcile_consumption(&request, |_| panic!("inactive copy")),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    let resolution: i64 = admin
        .query_one(
            "SELECT resolution_generation FROM flow_native_v1.consumption_reconciliation",
            &[],
        )
        .unwrap()
        .get(0);
    // Break just the high-water mark, without changing any audit digest.
    let sequence = "flow_native_v1.write_reservation_generation_seq";
    let set_generation = |client: &mut Client, generation: i64| {
        client
            .query_one(
                "SELECT setval($1::text::regclass, $2)",
                &[&sequence, &generation],
            )
            .unwrap();
    };
    set_generation(&mut admin, resolution - 1);
    assert!(matches!(
        PostgresTasks::validate_restore(&mut admin, &copied),
        Err(Error::Invariant)
    ));
    set_generation(&mut admin, resolution);
    // Reuse the resolution generation on a different reservation while
    // retaining the unmodified, otherwise valid reconciliation audit.
    let hold_generation = request.held.hold.summary.generation;
    let move_reservation = |client: &mut Client, generation: i64| {
        assert_eq!(
            client
                .execute(
                    "WITH moved AS (DELETE FROM flow_native_v1.write_reservation
            WHERE run = $2 RETURNING run, revision, task, epoch, released)
            INSERT INTO flow_native_v1.write_reservation OVERRIDING SYSTEM VALUE
            SELECT $1, run, revision, task, epoch, released FROM moved",
                    &[&generation, &AFTER_RESTORE]
                )
                .unwrap(),
            1
        );
    };
    move_reservation(&mut admin, resolution);
    assert!(matches!(
        PostgresTasks::validate_restore(&mut admin, &copied),
        Err(Error::Invariant)
    ));
    move_reservation(&mut admin, hold_generation);
    for corruption in [
        "DELETE FROM flow_native_v1.consumption_reconciliation WHERE commit_id = 'operator-won'",
        "UPDATE flow_native_v1.consumption_reconciliation SET reason = 'unbound-reason'",
        "UPDATE flow_native_v1.consumption_reconciliation SET resolution_generation = (SELECT release_generation FROM flow_native_v1.write_exclusion_release)",
        "UPDATE flow_native_v1.consumption_reconciliation SET hold_generation = (SELECT generation FROM flow_native_v1.write_reservation WHERE run = 'assessment-won')",
    ] {
        // Restore only sees committed rows. Retain a clean copy of the single
        // fixture audit while fault injecting each invalid state by itself.
        admin.batch_execute(&format!("CREATE TEMP TABLE saved_audit AS TABLE flow_native_v1.consumption_reconciliation; {corruption};")).unwrap();
        assert!(
            matches!(
                PostgresTasks::validate_restore(&mut admin, &copied),
                Err(Error::Invariant)
            ),
            "accepted {corruption}"
        );
        assert!(
            matches!(
                staged.lookup_consumption_reconciliation(&winner),
                Err(Error::Invariant)
            ),
            "history accepted {corruption}"
        );
        admin.batch_execute("TRUNCATE flow_native_v1.consumption_reconciliation; INSERT INTO flow_native_v1.consumption_reconciliation SELECT * FROM saved_audit; DROP TABLE saved_audit;").unwrap();
    }
    let fresh = deployment("reconciliation-restored");
    PostgresTasks::activate_restore(&mut admin, &copied, &fresh).unwrap();
    let mut restored = PostgresTasks::attach(client(), fresh.clone()).unwrap();
    assert!(matches!(
        staged.lookup_consumption_reconciliation(&winner),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    assert_eq!(
        restored.lookup_consumption_reconciliation(&winner).unwrap(),
        Some(record)
    );
    assert!(matches!(
        restored.reconcile_consumption(&committed, |_| panic!("historical authority")),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        restored.reconcile_consumption(&request, |_| panic!("stale authority")),
        Err(Error::Rejected(Rejection::Stale))
    ));
    let request = ReconcileConsumption {
        authority: fresh.clone(),
        ..request
    };
    let receipt = restored.reconcile_consumption(&request, |_| true).unwrap();
    assert_eq!(receipt.receipt.completion.fence.deployment, copied);
    assert_eq!(
        receipt.receipt.completion.fence.attempt,
        request.held.hold.summary.attempt
    );
    assert_eq!(
        restored
            .reconcile_consumption(&request, |_| panic!("exact replay"))
            .unwrap(),
        receipt
    );
    let record = ConsumptionReconciliationRecord {
        authority: fresh.clone(),
        original: request.held.clone(),
        actor: request.actor.clone(),
        reason: request.reason.clone(),
        confirmation: request.confirmation.clone(),
        result: receipt,
    };
    assert_eq!(
        record.original.hold.summary.reason,
        HoldReason::CancelledAfterAdmission
    );
    assert_eq!(
        restored
            .lookup_consumption_reconciliation(&unresolved)
            .unwrap(),
        Some(record.clone())
    );
    PostgresTasks::stage_restore(&mut admin, &fresh).unwrap();
    assert!(matches!(
        restored.reconcile_consumption(&request, |_| panic!("inactive exact replay")),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    PostgresTasks::validate_restore(&mut admin, &fresh).unwrap();
    assert_eq!(
        restored
            .lookup_consumption_reconciliation(&unresolved)
            .unwrap(),
        Some(record)
    );
}

#[test]
#[ignore = "requires a dedicated real PostgreSQL database"]
fn pending_protected_claim_arbitrates_with_confirmation_on_progress_scope() {
    let mut admin = client();
    let source = deployment("pending-source");
    PostgresTasks::initialize(&mut admin, &source).unwrap();
    let mut store = PostgresTasks::attach(client(), source.clone()).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let schema = blob_digest(b"schema");
    seed_inputs(&mut store, &worker, &schema);
    let readers = BTreeMap::from([(schema, blob_digest(b"reader"))]);
    let policy = blob_digest(b"policy");
    let all: Vec<_> = store
        .materializations("capture-accepted")
        .unwrap()
        .into_iter()
        .map(|m| m.id)
        .collect();
    assert_eq!(all.len(), 2);
    let first = request(&policy, &readers, Some(&all[..1]));
    let both = request(&policy, &readers, Some(&all));
    let plan = store.plan_capture_inputs(&first).unwrap();
    let grouped = store.plan_capture_inputs(&both).unwrap();
    let receipt = blob_digest(b"receipt");
    let confirmed = evidence(&plan, &all[..1], &receipt);
    let confirm = invocation(
        "confirm-first",
        plan.digest(),
        contract_digest(&plan, OPERATION).unwrap(),
    );
    store
        .submit_consumption(&confirm, &first, OPERATION, &writes("confirm-resource"))
        .unwrap();
    let confirm_cmd = Completion {
        fence: store
            .claim(&confirm.id, &worker, 60_000)
            .unwrap()
            .unwrap()
            .fence,
        commit: "confirm-first-win".into(),
        status: OutcomeStatus::Succeeded,
        outcome: ConsumptionConfirmation::for_selection(&plan, &confirmed)
            .unwrap()
            .outcome_digest(),
    };
    let operation = "load-group";
    let intent = ProtectedConsumptionIntent::for_selection(&grouped, operation).unwrap();
    let grouped_inv = invocation(
        "confirm-first-protected",
        grouped.digest(),
        contract_digest(&grouped, operation).unwrap(),
    );
    let declaration = store
        .submit_protected_consumption(
            &grouped_inv,
            &both,
            operation,
            &writes("protected-resource"),
        )
        .unwrap();

    admin.batch_execute("CREATE FUNCTION public.fixture_wait_consumption() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN PERFORM pg_advisory_xact_lock(7635, 605); RETURN NEW; END $$;
        CREATE TRIGGER fixture_wait_confirmation AFTER INSERT ON flow_native_v1.consumed_input
            FOR EACH ROW WHEN (NEW.commit_id = 'confirm-first-win') EXECUTE FUNCTION public.fixture_wait_consumption();
        CREATE TRIGGER fixture_wait_claim AFTER INSERT ON flow_native_v1.protected_key
            FOR EACH ROW WHEN (NEW.run = 'claim-first-winner') EXECUTE FUNCTION public.fixture_wait_consumption();").unwrap();

    let unchanged = invocation_state(&mut admin, &grouped_inv.id.run);
    assert_eq!(unchanged, ("ready".into(), 0, 0, 0, 0));
    let (confirmation, claim) = arbitrate(
        &mut admin,
        &source,
        |mut s| s.complete_consumption(&confirm_cmd, &first, &confirmed, |_| Ok(())),
        |mut s| s.claim_consumption(&grouped_inv.id, &worker, 60_000, &declaration, &intent),
    );
    assert!(confirmation.is_ok());
    assert!(claim.unwrap().is_none());
    assert_eq!(invocation_state(&mut admin, &grouped_inv.id.run), unchanged);
    assert_eq!(
        store.consumed_input(plan.scope(), &all[0]).unwrap(),
        Some(confirm_cmd.commit)
    );
    assert_eq!(store.consumed_input(plan.scope(), &all[1]).unwrap(), None);

    // Fresh submission from exact history still does not prove pending state.
    let prior = invocation(
        "prior-confirmed",
        grouped.digest(),
        contract_digest(&grouped, operation).unwrap(),
    );
    let declaration = store
        .submit_protected_consumption(&prior, &both, operation, &writes("protected-resource"))
        .unwrap();
    assert!(
        store
            .claim_consumption(&prior.id, &worker, 60_000, &declaration, &intent)
            .unwrap()
            .is_none()
    );
    assert_eq!(invocation_state(&mut admin, &prior.id.run), unchanged);

    let first_v2 = CaptureSelectionRequest {
        target_incarnation: "target-v2",
        ..first
    };
    let both_v2 = CaptureSelectionRequest {
        target_incarnation: "target-v2",
        ..both
    };
    let single = store.plan_capture_inputs(&first_v2).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&single, OPERATION).unwrap();
    let grouped_v2 = store.plan_capture_inputs(&both_v2).unwrap();
    let protected_inv = invocation(
        "claim-first-winner",
        single.digest(),
        contract_digest(&single, OPERATION).unwrap(),
    );
    let declaration = store
        .submit_protected_consumption(
            &protected_inv,
            &first_v2,
            OPERATION,
            &writes("protected-resource"),
        )
        .unwrap();
    let confirm = invocation(
        "claim-first-confirm",
        grouped_v2.digest(),
        contract_digest(&grouped_v2, OPERATION).unwrap(),
    );
    store
        .submit_consumption(&confirm, &both_v2, OPERATION, &writes("confirm-resource"))
        .unwrap();
    let confirmed = evidence(&grouped_v2, &all, &receipt);
    let confirm_cmd = Completion {
        fence: store
            .claim(&confirm.id, &worker, 60_000)
            .unwrap()
            .unwrap()
            .fence,
        commit: "claim-first-rejected".into(),
        status: OutcomeStatus::Succeeded,
        outcome: ConsumptionConfirmation::for_selection(&grouped_v2, &confirmed)
            .unwrap()
            .outcome_digest(),
    };
    let unchanged = invocation_state(&mut admin, &confirm.id.run);
    assert_eq!(unchanged, ("active".into(), 1, 1, 0, 1));
    let (claim, confirmation) = arbitrate(
        &mut admin,
        &source,
        |mut s| s.claim_consumption(&protected_inv.id, &worker, 60_000, &declaration, &intent),
        |mut s| s.complete_consumption(&confirm_cmd, &both_v2, &confirmed, |_| Ok(())),
    );
    let admitted = claim.unwrap().unwrap();
    assert!(matches!(
        confirmation,
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert_eq!(invocation_state(&mut admin, &confirm.id.run), unchanged);
    assert_eq!(
        invocation_state(&mut admin, &protected_inv.id.run),
        ("active".into(), 1, 1, 2, 1)
    );
    assert!(store.lookup(&confirm_cmd.commit).unwrap().is_none());
    for id in &all {
        assert!(
            store
                .consumed_input(grouped_v2.scope(), id)
                .unwrap()
                .is_none()
        );
    }

    // Different progress scope, same application key: confirmation may proceed.
    let third = CaptureSelectionRequest {
        target_incarnation: "target-v3",
        ..first
    };
    let plan = store.plan_capture_inputs(&third).unwrap();
    let other = invocation(
        "other-scope",
        plan.digest(),
        contract_digest(&plan, OPERATION).unwrap(),
    );
    store
        .submit_consumption(&other, &third, OPERATION, &writes("other-resource"))
        .unwrap();
    let observed = evidence(&plan, &all[..1], &receipt);
    let other_cmd = Completion {
        fence: store
            .claim(&other.id, &worker, 60_000)
            .unwrap()
            .unwrap()
            .fence,
        commit: "other-scope-confirm".into(),
        status: OutcomeStatus::Succeeded,
        outcome: ConsumptionConfirmation::for_selection(&plan, &observed)
            .unwrap()
            .outcome_digest(),
    };
    store
        .complete_consumption(&other_cmd, &third, &observed, |_| Ok(()))
        .unwrap();

    // The protected owner's own confirmation still succeeds.
    let observed = evidence(&single, &all[..1], &receipt);
    let protected_cmd = Completion {
        fence: admitted.fence,
        commit: "claim-first-confirmed".into(),
        status: OutcomeStatus::Succeeded,
        outcome: ConsumptionConfirmation::for_selection(&single, &observed)
            .unwrap()
            .outcome_digest(),
    };
    store
        .confirm_consumption(&protected_cmd, &first_v2, &observed, |_| Ok(()))
        .unwrap();
}
