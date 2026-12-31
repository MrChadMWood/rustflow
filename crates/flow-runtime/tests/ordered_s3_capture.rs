#![cfg(target_os = "linux")]

use flow_core::capture_order::InitialBoundary;
use flow_model::{
    Error,
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_consumption::{
        ConsumptionConfirmation, ConsumptionScope, DestinationEvidence, GatedConsumptionCommands,
        ProtectedConsumptionCommands, ProtectedConsumptionIntent, protected_admission,
    },
    native_selection::{CaptureSelection, CaptureSelectionRequest, ExactCaptureRequest},
    native_task::{
        AcceptedCaptureBatch, Admission, Cancellation, CaptureBatchPage, Completion, Deployment,
        EmptyCapture, Fence, Invocation, InvocationId, ReadyPage, Receipt, Recovery, Rejection,
        TaskCommands,
    },
    protected_admission::{ProtectedAdmission, StableKey, WriteScope, WriteSet},
    result_bundle::NativeMaterialization,
};
use flow_runtime::{
    capture_inbox::ordered_s3::{
        OrderedCaptureBinding, OrderedCaptureNative, OrderedS3Destination,
    },
    protected_consumption::{DestinationLookup, DispatchError, DispatchResult},
};
use flow_store::native_artifacts::unbounded_deadline;
use flow_store::{
    artifact_verification::{S3VersionRead, S3VersionReadError, S3VersionReader},
    native_task::{OrderedCaptureBoundary, capture_order::CaptureOrderSuffix},
};
use std::{cell::RefCell, num::NonZeroU64, time::Instant};

const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
const BUCKET: &str = "capture-landing";
const BODY: &[u8] = b"original captured rows";
type Trace = RefCell<Vec<&'static str>>;

// Deterministic native-command and provider ports, not database/S3 evidence.
struct Native<'a> {
    fence: Fence,
    exact: &'a ExactCaptureRequest,
    definition: &'a str,
    writes: &'a WriteSet,
    batch: AcceptedCaptureBatch,
    trace: &'a Trace,
    reserved: bool,
    grant: bool,
}

impl Native<'_> {
    #[allow(clippy::too_many_arguments)]
    fn matches(
        &self,
        deployment: &Deployment,
        id: &InvocationId,
        definition: &str,
        scope: &ConsumptionScope,
        exact: &ExactCaptureRequest,
        boundary: OrderedCaptureBoundary<'_>,
        first: InitialBoundary<'_>,
        writes: &WriteSet,
    ) -> Result<bool, Rejection> {
        self.trace.borrow_mut().push("match");
        if id != &self.fence.invocation {
            return Ok(false);
        }
        if deployment != &self.fence.deployment
            || definition != self.definition
            || exact != self.exact
            || writes != self.writes
            || scope != self.selection(&exact.as_request()).scope()
            || !matches!(boundary, OrderedCaptureBoundary::After(edge)
                if edge.prior.revision == 1 && edge.prior.commit == "capture-1" && edge.first == first)
            || first.revision != 3
            || first.commit != self.batch.commit
        {
            return Err(Rejection::Conflict);
        }
        Ok(true)
    }

    fn selection(&self, request: &CaptureSelectionRequest<'_>) -> CaptureSelection {
        CaptureSelection::from_page(
            WS,
            request,
            CaptureBatchPage::from_rows(request.cut, request.limit, vec![self.batch.clone()]),
        )
        .unwrap()
    }

    fn reserve(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease: u32,
        admission: &ProtectedAdmission,
        intent: &ProtectedConsumptionIntent,
    ) -> Result<Option<Fence>, Rejection> {
        self.trace.borrow_mut().push("reserve");
        assert_eq!(id, &self.fence.invocation);
        assert_eq!(worker, self.fence.worker_incarnation);
        assert_eq!(lease, 1_000);
        let selection = self.selection(&self.exact.as_request());
        let operation = selection
            .scope()
            .application_digest(&self.batch.materializations[0].id)
            .unwrap();
        assert_eq!(
            intent,
            &ProtectedConsumptionIntent::for_selection(&selection, &operation).unwrap()
        );
        assert_eq!(
            admission.binding_pin(),
            protected_admission(&selection, &operation, self.writes.clone())
                .unwrap()
                .binding_pin()
        );
        assert_eq!(admission.writes(), self.writes);
        if std::mem::replace(&mut self.reserved, true) {
            return Ok(None);
        }
        Ok(Some(self.fence.clone()))
    }
}

impl TaskCommands for Native<'_> {
    type Error = Rejection;
    fn deployment(&self) -> &Deployment {
        &self.fence.deployment
    }
    fn register_worker(&mut self, _: &str) -> Result<String, Rejection> {
        unreachable!()
    }
    fn submit(&mut self, _: &Invocation) -> Result<(), Rejection> {
        unreachable!()
    }
    fn ready(&self, _: Option<&InvocationId>, _: u32) -> Result<ReadyPage, Rejection> {
        unreachable!()
    }
    fn expired(&self, _: u32) -> Result<Vec<InvocationId>, Rejection> {
        unreachable!()
    }
    fn claim(&mut self, _: &InvocationId, _: &str, _: u32) -> Result<Option<Admission>, Rejection> {
        unreachable!()
    }
    fn renew(&mut self, _: &Fence, _: u32) -> Result<i64, Rejection> {
        unreachable!()
    }
    fn recover_expired(&mut self, _: &InvocationId) -> Result<Recovery, Rejection> {
        unreachable!()
    }
    fn cancel(&mut self, _: &InvocationId) -> Result<Cancellation, Rejection> {
        unreachable!()
    }
    fn complete(&mut self, _: &Completion) -> Result<Receipt, Rejection> {
        unreachable!()
    }
    fn lookup(&self, _: &str) -> Result<Option<Receipt>, Rejection> {
        unreachable!()
    }
}

impl ProtectedConsumptionCommands for Native<'_> {
    fn plan_protected_inputs(
        &self,
        request: &CaptureSelectionRequest<'_>,
    ) -> Result<CaptureSelection, Rejection> {
        self.trace.borrow_mut().push("plan");
        assert_eq!(
            &ExactCaptureRequest::from_request(request).unwrap(),
            self.exact
        );
        Ok(self.selection(request))
    }
    fn claim_consumption(
        &mut self,
        _: &InvocationId,
        _: &str,
        _: u32,
        _: &ProtectedAdmission,
        _: &ProtectedConsumptionIntent,
    ) -> Result<Option<Admission>, Rejection> {
        unreachable!("unordered claim")
    }
    fn confirm_consumption(
        &mut self,
        completion: &Completion,
        request: &CaptureSelectionRequest<'_>,
        evidence: &DestinationEvidence<'_>,
        verify: impl FnOnce(&ConsumptionConfirmation) -> Result<(), Error>,
    ) -> Result<Receipt, Rejection> {
        self.trace.borrow_mut().push("confirm");
        assert_eq!(completion.fence, self.fence);
        let confirmation =
            ConsumptionConfirmation::for_selection(&self.selection(request), evidence).unwrap();
        verify(&confirmation).unwrap();
        assert_eq!(completion.outcome, confirmation.outcome_digest());
        Ok(Receipt {
            completion: completion.clone(),
        })
    }
}

impl GatedConsumptionCommands for Native<'_> {
    fn reserve_gated_consumption(
        &mut self,
        _: &InvocationId,
        _: &str,
        _: u32,
        _: &ProtectedAdmission,
        _: &ProtectedConsumptionIntent,
    ) -> Result<Option<Fence>, Rejection> {
        unreachable!("unordered reservation")
    }
    fn authorize_gated_dispatch(&mut self, fence: &Fence) -> Result<bool, Rejection> {
        self.trace.borrow_mut().push("gate");
        assert!(self.reserved && fence == &self.fence);
        Ok(std::mem::take(&mut self.grant))
    }
}

struct Reader<'a> {
    trace: &'a Trace,
    deadline: Instant,
    returned: &'static str,
    body: &'static [u8],
}

impl S3VersionReader for Reader<'_> {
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
        limit: u64,
        deadline: Instant,
    ) -> Result<S3VersionRead<Self::Body>, S3VersionReadError> {
        self.trace.borrow_mut().push("get");
        assert_eq!(version, "original");
        assert_eq!(key, artifact().s3_object().unwrap().key);
        assert_eq!(limit, BODY.len() as u64);
        assert_eq!(deadline, self.deadline);
        Ok(S3VersionRead {
            returned_version_id: Some(self.returned.into()),
            body: self.body,
        })
    }
}

struct Destination<'a> {
    trace: &'a Trace,
    confirmation: Option<ConsumptionConfirmation>,
}

impl DestinationLookup for Destination<'_> {
    fn lookup_original(
        &mut self,
        _: &ProtectedConsumptionIntent,
        _: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        unreachable!("no ambiguous apply in this scenario")
    }
    fn verify_confirmation(&mut self, confirmation: &ConsumptionConfirmation) -> Result<(), Error> {
        self.trace.borrow_mut().push("verify");
        assert_eq!(Some(confirmation), self.confirmation.as_ref());
        Ok(())
    }
}

impl OrderedS3Destination for Destination<'_> {
    fn apply_verified_once(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        selection: &CaptureSelection,
        writes: &WriteSet,
        bytes: &[u8],
    ) -> Option<ConsumptionConfirmation> {
        self.trace.borrow_mut().push("apply");
        assert_eq!(bytes, BODY);
        assert_eq!(
            selection.batches()[0].batch.materializations[0].artifact,
            artifact()
        );
        assert_eq!(writes, &write_set());
        assert!(self.confirmation.is_none());
        self.confirmation =
            Some(ConsumptionConfirmation::for_intent(intent, &blob_digest(b"no-op"), 0).unwrap());
        self.confirmation.clone()
    }
}

fn artifact() -> ArtifactRef {
    ArtifactRef::s3(
        WS,
        &blob_digest(BODY),
        BODY.len() as u64,
        BUCKET,
        "original",
    )
    .unwrap()
}
fn write_set() -> WriteSet {
    WriteSet::new(
        StableKey::new(WS).unwrap(),
        &[WriteScope::Resource(StableKey::new("warehouse").unwrap())],
    )
    .unwrap()
}

fn run(
    binding: &OrderedCaptureBinding<'_>,
    store: &mut Native<'_>,
    reader: &Reader<'_>,
    dest: &mut Destination<'_>,
) -> Result<DispatchResult, DispatchError<Rejection>> {
    binding.run(
        store,
        &OrderedCaptureNative {
            matches: Native::matches,
            reserve: Native::reserve,
        },
        "worker",
        1_000,
        reader,
        BODY.len() as u64,
        reader.deadline,
        dest,
    )
}

#[test]
fn ordered_s3_handoff_is_exact_and_only_uses_a_fresh_gate() {
    let trace = Trace::default();
    let deployment = Deployment {
        namespace: WS.into(),
        incarnation: "current".into(),
    };
    let id = InvocationId {
        run: "load-run".into(),
        revision: "fixed".into(),
        task: "load".into(),
    };
    let definition = blob_digest(b"consumer");
    let schema = blob_digest(b"schema");
    let materializations = [format!("materialization:{}", blob_digest(b"accepted"))];
    let exact = ExactCaptureRequest::from_request(&CaptureSelectionRequest {
        consumer: "ordered",
        target: "warehouse",
        target_incarnation: "original-target",
        generation: NonZeroU64::MIN,
        policy: &blob_digest(b"policy"),
        source: "orders",
        cut: 3,
        after: 1,
        limit: 1,
        readers: &[(schema.clone(), blob_digest(b"reader"))].into(),
        exact_inputs: Some(&materializations),
    })
    .unwrap();
    let scope = ConsumptionScope::new(
        WS,
        "ordered",
        "warehouse",
        "original-target",
        NonZeroU64::MIN,
    )
    .unwrap();
    let writes = write_set();
    let first = InitialBoundary {
        revision: 3,
        commit: "capture-3",
    };
    let mut binding = OrderedCaptureBinding {
        deployment: &deployment,
        id: &id,
        definition: &definition,
        scope: &scope,
        exact: &exact,
        boundary: OrderedCaptureBoundary::After(CaptureOrderSuffix {
            prior: InitialBoundary {
                revision: 1,
                commit: "capture-1",
            },
            first,
        }),
        first,
        writes: &writes,
    };
    let mut store = Native {
        fence: Fence {
            deployment: deployment.clone(),
            invocation: id.clone(),
            attempt: "attempt-1".into(),
            epoch: 1,
            worker_incarnation: "worker".into(),
        },
        exact: &exact,
        definition: &definition,
        writes: &writes,
        trace: &trace,
        reserved: false,
        grant: true,
        batch: AcceptedCaptureBatch {
            commit: first.commit.into(),
            capture: EmptyCapture {
                source: "orders".into(),
                expected_revision: 2,
                next_cursor: blob_digest(b"cursor"),
                window: blob_digest(b"window"),
                schema,
            },
            materializations: vec![NativeMaterialization {
                id: materializations[0].clone(),
                commit: first.commit.into(),
                binding: format!("asset_binding:{}", blob_digest(b"binding")),
                coordinate: format!("asset_coordinate:{}", blob_digest(b"coordinate")),
                artifact: artifact(),
            }],
        },
    };
    let deadline = unbounded_deadline();
    let mut reader = Reader {
        trace: &trace,
        deadline,
        returned: "newer",
        body: BODY,
    };
    let mut dest = Destination {
        trace: &trace,
        confirmation: None,
    };

    assert!(binding.inspect(&store, Native::matches).unwrap());
    assert_eq!(trace.take(), ["match"]);
    assert!(!store.reserved);

    binding.first.commit = "wrong-capture";
    assert!(matches!(
        run(&binding, &mut store, &reader, &mut dest),
        Err(DispatchError::Preflight(Rejection::Conflict))
    ));
    assert_eq!(trace.take(), ["match"]);
    binding.first = first;

    let stale = Deployment {
        namespace: WS.into(),
        incarnation: "previous".into(),
    };
    binding.deployment = &stale;
    assert!(matches!(
        run(&binding, &mut store, &reader, &mut dest),
        Err(DispatchError::Preflight(Rejection::Conflict))
    ));
    assert!(trace.take().is_empty());
    binding.deployment = &deployment;

    assert!(matches!(
        run(&binding, &mut store, &reader, &mut dest),
        Err(DispatchError::InputsUnavailable)
    ));
    assert_eq!(trace.take(), ["match", "plan", "get"]);
    assert!(!store.reserved);
    reader.returned = "original";

    reader.body = b"modified captured rows";
    assert!(matches!(
        run(&binding, &mut store, &reader, &mut dest),
        Err(DispatchError::InputsUnavailable)
    ));
    assert_eq!(trace.take(), ["match", "plan", "get"]);
    assert!(!store.reserved);
    reader.body = BODY;

    let DispatchResult::Accepted(receipt) = run(&binding, &mut store, &reader, &mut dest).unwrap()
    else {
        panic!("the exact original bytes should be consumed");
    };
    assert_eq!(receipt.completion.fence, store.fence);
    assert_eq!(
        trace.take(),
        [
            "match", "plan", "get", "reserve", "gate", "apply", "confirm", "verify"
        ]
    );

    assert!(binding.inspect(&store, Native::matches).unwrap());
    assert_eq!(trace.take(), ["match"]);
    assert_eq!(
        run(&binding, &mut store, &reader, &mut dest).unwrap(),
        DispatchResult::NotAdmitted
    );
    assert_eq!(trace.take(), ["match", "plan", "get", "reserve"]);

    // Independent scenario: the initial reservation commits, but the gate
    // reply isn't a fresh grant. No apply, lookup, acceptance or second claim.
    store.reserved = false;
    assert_eq!(
        run(&binding, &mut store, &reader, &mut dest).unwrap(),
        DispatchResult::Uncertain
    );
    assert_eq!(trace.take(), ["match", "plan", "get", "reserve", "gate"]);
}
