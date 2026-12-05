//! Private one-slice consumer of the checked offline selection. No installed
//! dispatch, native publication or new run.
use super::*;
use crate::native_task::{CommandError, SqliteTaskStore};
use flow_model::{
    native_task::{
        Admission, Cancellation, Deployment, Invocation, LossPolicy, Rejection, TaskCommands,
    },
    protected_admission::{OperationBinding, ProtectedAdmission, StableKey, WriteScope, WriteSet},
    result_bundle::{AssetWriteScope, MaterializedOutputContract, ScopedOutputSlot},
};

#[path = "backfill_execution.rs"]
mod execution;
pub(crate) use execution::observe_backfill_runtime;

const NAMESPACE: &str = "private-backfill-admission";
const LEASE_MS: u32 = 30_000;
const NOT_ELIGIBLE: Error = Error("BACKFILL_SLICE_NOT_ELIGIBLE");
const ORIGIN_MISMATCH: Error = Error("BACKFILL_EXECUTABLE_MISMATCH");

pub(super) struct FixedSelection<'a, 'profile> {
    pub(super) rules: &'a Rules,
    pub(super) weekly: &'a Weekly,
    pub(super) workspace: &'a Path,
    pub(super) profile: &'profile OperationalProfile,
    pub(super) sequence: i64,
    pub(super) cut: &'a Value,
    pub(super) request: Request<'a>,
    pub(super) retained: &'a [u8],
}

struct CheckedSlice {
    invocation: Invocation,
    protected: ProtectedAdmission,
    // Exact canonical preimage; only its digest is stored in native inputs.
    // Recover it from the pinned workspace and compare before another claim.
    inputs: Vec<u8>,
    worker: Option<execution::Origin>,
    required: Option<ScopedOutputSlot>,
}

struct Executable {
    run: String,
    pins: Value,
    predecessor_admission: String,
    worker: Option<execution::Origin>,
}

fn text(value: &Value) -> Result<&str, Error> {
    value.as_str().ok_or(Error("CORRUPT_STORE"))
}

fn digest(domain: &str, value: &Value, limits: flow_model::Limits) -> Result<String, Error> {
    let mut bytes = domain.as_bytes().to_vec();
    bytes.push(0);
    bytes.extend(identity::canonical(value, limits)?);
    Ok(identity::blob_digest(&bytes))
}

impl FixedSelection<'_, '_> {
    fn bind(&self, selection: &PartitionSelection, source: &[u8]) -> Result<CheckedSlice, Error> {
        // Each explicit proof gets its own bounded reader, at the *same*
        // authenticated cut. Never retry a deadline or renew an expired reader.
        let mut reader = Snapshot::open(self.workspace, self.profile)?;
        reader.cut = self.sequence;
        let r = &reader;
        self.rules
            .verify(r, self.weekly, self.cut, self.request, self.retained)?;
        let limits = r.profile.limits;
        let report = json::parse(self.retained, limits)?;
        let exact = object!(selection);
        let row = report["requested"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
            .iter()
            .find(|row| row["slice"]["partition"] == exact)
            .filter(|row| row["decision"] == "eligible")
            .ok_or(NOT_ELIGIBLE)?;
        let predecessor = &row["predecessor"];
        let commit = text(&predecessor["materialization"]["commit"])?;
        let producer = r.asset_record(self.request.producer)?;
        let Executable {
            run,
            pins: executable,
            predecessor_admission,
            worker,
        } = executable_at(
            r,
            commit,
            &report,
            &producer["record"]["payload"],
            source,
            matches!(
                self.rules.handoff,
                Some(Handoff::Uncertain | Handoff::SlicedAcceptance { .. })
            ),
        )?;
        let definition = digest(
            "rustflow/private-backfill-executable/v1",
            &executable,
            limits,
        )?;

        // This deployment defines the sink as one asset whose write identity
        // is the UTC instant of the exact civil-day start. It does NOT strip
        // the TIME pin to use the non-TIME dynamic write helper. Both the exact
        // bound partition and the distinct, stable write key are retained.
        let asset = StableKey::new(text(&row["slice"]["asset_key_id"])?)?;
        let partition = StableKey::new(&digest(
            "rustflow/private-backfill-utc-start/v1",
            &row["utc_start"],
            limits,
        )?)?;
        let operation = StableKey::new(&digest(
            "rustflow/private-backfill-operation/v1",
            &object!([asset.as_str(), partition.as_str()]),
            limits,
        )?)?;
        let destination = object!({"asset":asset.as_str(),"partition":partition.as_str(),
            "binding":row["asset_binding"],"slice":row["slice"],"utc_start":row["utc_start"]});
        let sliced_acceptance =
            matches!(self.rules.handoff, Some(Handoff::SlicedAcceptance { .. }));
        let namespace = StableKey::new(if sliced_acceptance {
            text(&self.cut["namespace"])?
        } else {
            NAMESPACE
        })?;
        let required = if sliced_acceptance {
            let output = execution::resolve_output(
                self,
                &destination,
                &report["producer_port"],
                &executable,
            )?;
            Some(ScopedOutputSlot {
                binding: output.binding,
                coordinate: output.coordinate,
                scope: AssetWriteScope {
                    asset: asset.clone(),
                    partition: Some(partition.clone()),
                },
            })
        } else {
            None
        };
        let outputs = match &required {
            Some(slot) => MaterializedOutputContract::new_scoped(vec![slot.clone()])?.digest(),
            None => digest(
                "rustflow/private-backfill-output/v1",
                &object!({"destination":destination,"declarations":executable["outputs"]}),
                limits,
            )?,
        };
        let inputs = identity::canonical(
            &object!({"format":"rustflow/private-backfill-attempt-inputs/v1",
                "selection_digest":identity::blob_digest(self.retained), "cut":self.cut,
                "producer":self.request.producer,"port":report["producer_port"],
                "workflow":report["workflow"],"workspace_plan":report["workspace_plan"],
                "run":run,"executable":executable,"destination":destination,
                "predecessor":predecessor,"predecessor_admission":predecessor_admission}),
            limits,
        )?;
        let invocation = Invocation {
            id: InvocationId {
                run,
                revision: definition.clone(),
                task: format!("up:{}", partition.as_str()),
            },
            definition,
            inputs: identity::blob_digest(&inputs),
            output_contract: outputs,
            loss_policy: LossPolicy::Hold,
        };
        let writes = WriteSet::new(
            namespace.clone(),
            &[WriteScope::Asset {
                asset,
                partition: Some(partition),
            }],
        )?;
        // The predecessor is a readiness gate, not a consumed input or a
        // same-run task-success predecessor. Retain it in the input preimage.
        let protected = ProtectedAdmission::new(
            OperationBinding {
                namespace,
                operation,
            },
            &[],
            writes,
        )?;
        Ok(CheckedSlice {
            invocation,
            protected,
            inputs,
            worker,
            required,
        })
    }
}

/// Authenticate the exact executable witnessed by the predecessor admission.
/// The historical launch does not authorize another launch; it supplies the
/// producer's pinned source/callable/environment/output identity only.
fn executable_at(
    reader: &Snapshot<'_>,
    commit: &str,
    report: &Value,
    producer: &Value,
    configured_source: &[u8],
    execute: bool,
) -> Result<Executable, Error> {
    let c = &reader.connection;
    let p = reader.profile;
    let operation = reader.read_operation()?;
    let result = (|| {
        read_operation::bind_root(c, p, &reader._root)?;
        let (admitted, admission_digest) =
            runtime_admissions::load_with_identity(c, p, commit)?.ok_or(ORIGIN_MISMATCH)?;
        let context = &admitted["context"];
        let header = reader.summary_fields()?;
        let seq = |value: &Value| {
            text(value)?
                .parse::<i64>()
                .map_err(|_| Error("CORRUPT_STORE"))
        };
        let source_cut = seq(&context["read_cut"])?;
        if !(1..seq(&admitted["committed_sequence"])?).contains(&source_cut)
            || seq(&admitted["committed_sequence"])? > reader.cut
            || context["definition_id"] != producer["definition_id"]
            || context["environment_id"] != producer["environment_id"]
            || context["workflow_scope"]["workflow_id"] != report["workflow"]
            || runtime_admissions::admission_record(&admitted, "plan")["record_id"]
                != report["workspace_plan"]
            || context["task_path"] != "up"
            || context["callable"]["module"] != "rustflow_captured"
            || context["callable"]["qualname"] != "up.__wrapped__"
            || context["effect_contract"]["kind"] != "PURE"
        {
            return Err(ORIGIN_MISMATCH);
        }
        let outputs = &context["declared_outputs"];
        if !outputs.as_array().is_some_and(|ports| {
            ports.len() == 2 && ports[0]["name"] == "other" && ports[1]["name"] == "result"
        }) {
            return Err(ORIGIN_MISMATCH);
        }
        let owner = OwnerStamp {
            incarnation: text(&header["incarnation"])?.into(),
            generation: seq(&header["generation"])?,
        };
        let source = context_records::read(
            c,
            p,
            &owner,
            source_cut,
            text(&context["source_id"])?,
            context_records::Kind::SourceSnapshot,
        )?;
        let capture = source_capture::read_bytes(
            &reader._root,
            source.into_owned(c)?,
            p,
            source_capture_budget(p)?,
        )?;
        if capture.bytes() != configured_source
            || context["source_digest"] != identity::blob_digest(capture.bytes())
        {
            return Err(ORIGIN_MISMATCH);
        }
        let run = text(&admitted["binding"]["run_id"])?;
        let worker = execute
            .then(|| execution::Origin::read(reader, &owner, source_cut, context, &capture))
            .transpose()?;
        Ok(Executable {
            run: run.to_owned(),
            pins: object!({
                "source":context["source_id"],"source_digest":context["source_digest"],
                "callable":context["callable"],"environment":context["environment_id"],
                "definition":context["definition_id"],"outputs":outputs,
                "effect_contract":context["effect_contract"],
            }),
            predecessor_admission: admission_digest,
            worker,
        })
    })();
    operation.finish(c, result)
}

impl CheckedSlice {
    fn submit(
        &self,
        store: &mut SqliteTaskStore,
        expected: &Deployment,
    ) -> Result<(), CommandError> {
        if store.deployment() != expected || expected.namespace != NAMESPACE {
            return Err(Rejection::Conflict.into());
        }
        store.submit_protected(&self.invocation, &self.protected)
    }

    fn claim(
        &self,
        store: &mut SqliteTaskStore,
        expected: &Deployment,
        worker: &str,
    ) -> Result<Option<Admission>, CommandError> {
        self.submit(store, expected)?;
        store.claim_protected(&self.invocation.id, worker, LEASE_MS, &self.protected)
    }
}

pub(super) fn check(
    fixed: FixedSelection<'_, '_>,
    [eligible, blocked]: [&PartitionSelection; 2],
    pin: &Value,
    handoff: Handoff,
) {
    if let Handoff::SlicedAcceptance { protected } = handoff {
        execution::sliced_acceptance::check(fixed, eligible, blocked, pin, protected);
        return;
    }
    let scratch = Scratch::new("private-backfill-admission");
    let path = scratch.path().join("native.sqlite");
    let mut native = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let expected = native.deployment().clone();
    let worker = native.register_worker("backfill-fixture").unwrap();
    let source = BACKFILL_SOURCE.as_bytes();
    let raw = rusqlite::Connection::open(&path).unwrap();
    let counts = || {
        raw.query_row(
            "SELECT (SELECT count(*) FROM invocation), (SELECT count(*) FROM attempt),
                    (SELECT count(*) FROM write_reservation), (SELECT count(*) FROM accepted)",
            [],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, i64>(3)?,
                ))
            },
        )
        .unwrap()
    };
    assert_eq!(fixed.bind(blocked, source).err(), Some(NOT_ELIGIBLE));
    let mut changed = source.to_vec();
    changed.push(b'\n');
    assert_eq!(fixed.bind(eligible, &changed).err(), Some(ORIGIN_MISMATCH));
    assert_eq!(counts(), (0, 0, 0, 0));

    let selected = fixed.bind(eligible, source).unwrap();
    let evidence = json::parse(&selected.inputs, fixed.profile.limits).unwrap();
    assert_eq!(evidence["predecessor"]["materialization"], *pin);
    assert_eq!(
        evidence["destination"]["slice"]["partition"],
        object!(eligible)
    );
    assert_eq!(
        evidence["executable"]["source_digest"],
        identity::blob_digest(source)
    );
    assert_eq!(evidence["cut"], *fixed.cut);
    assert_eq!(
        selected.invocation.inputs,
        identity::blob_digest(&selected.inputs)
    );
    selected.submit(&mut native, &expected).unwrap();
    assert_eq!(counts(), (1, 0, 0, 0));
    drop(native);

    let mut native = SqliteTaskStore::open(&path).unwrap();
    let rebound = fixed.bind(eligible, source).unwrap();
    assert_eq!(rebound.inputs, selected.inputs);
    assert_eq!(rebound.invocation, selected.invocation);
    assert_eq!(rebound.protected, selected.protected);
    assert_eq!(rebound.worker, selected.worker);
    let mut substituted = rebound.invocation.clone();
    substituted.inputs = identity::blob_digest(b"substituted predecessor evidence");
    assert!(matches!(
        native.submit_protected(&substituted, &rebound.protected),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(counts(), (1, 0, 0, 0));
    assert!(
        native
            .claim(&rebound.invocation.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    let admission = rebound
        .claim(&mut native, &expected, &worker)
        .unwrap()
        .unwrap();
    assert_eq!(admission.invocation, selected.invocation);
    assert_eq!(admission.fence.invocation, selected.invocation.id);
    assert_eq!(admission.fence.deployment, expected);
    assert_eq!(admission.fence.worker_incarnation, worker);
    assert_eq!(admission.fence.epoch, 1);
    assert!(admission.predecessors.is_empty());
    assert!(
        rebound
            .claim(&mut native, &expected, &worker)
            .unwrap()
            .is_none()
    );
    assert_eq!(counts(), (1, 1, 1, 0));

    let [
        WriteScope::Asset {
            asset,
            partition: Some(partition),
        },
    ] = rebound.protected.writes().scopes()
    else {
        panic!("expected one sliced write")
    };
    let (name, slice, attempt, released): (String, String, String, bool) = raw
        .query_row(
            "SELECT d.name, d.slice, a.id, r.released FROM declared_write d
         JOIN write_reservation r USING (run,revision,task)
         JOIN attempt a USING (run,revision,task,epoch) WHERE d.kind = 'asset'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap();
    assert_eq!(name, asset.as_str());
    assert_eq!(slice, partition.as_str());
    assert_eq!(attempt, admission.fence.attempt);
    assert!(!released);

    if matches!(handoff, Handoff::Uncertain) {
        execution::check(
            fixed,
            &rebound,
            eligible,
            admission,
            native,
            &path,
            scratch.path(),
        );
        assert_eq!(counts(), (1, 1, 1, 0));
    }

    // Cancellation arbitration on the same declaration in a separate clean
    // fixture deployment. No repeat or cross-incarnation handoff is implied.
    let cancelled_path = scratch.path().join("cancelled.sqlite");
    let mut cancelled = SqliteTaskStore::initialize(&cancelled_path, NAMESPACE).unwrap();
    let authority = cancelled.deployment().clone();
    selected.submit(&mut cancelled, &authority).unwrap();
    assert_eq!(
        cancelled.cancel(&selected.invocation.id).unwrap(),
        Cancellation::CancelledBeforeDispatch
    );
    drop(cancelled);
    let mut cancelled = SqliteTaskStore::open(&cancelled_path).unwrap();
    assert_eq!(cancelled.deployment(), &authority);
    assert_eq!(
        cancelled.cancel(&selected.invocation.id).unwrap(),
        Cancellation::CancelledBeforeDispatch
    );
    let worker = cancelled.register_worker("cancel-fixture").unwrap();
    assert!(
        rebound
            .claim(&mut cancelled, &authority, &worker)
            .unwrap()
            .is_none()
    );
    assert!(cancelled.ready(None, 1).unwrap().ready.is_empty());
    assert!(cancelled.pending_outcomes(1).unwrap().is_empty());
    let count: i64 = rusqlite::Connection::open(&cancelled_path)
        .unwrap()
        .query_row(
            "SELECT (SELECT count(*) FROM attempt) + (SELECT count(*) FROM write_reservation)
                  + (SELECT count(*) FROM accepted)",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 0);
}

#[test]
fn bounded_backfill_admission_uses_exact_original_slice_and_refuses_nonlaunchable_work() {
    fixture(PartitionPlannerFixture::Backfill(Some(Handoff::Admission)));
}
