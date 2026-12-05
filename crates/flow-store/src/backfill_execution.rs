//! Test-only broker at the real ordinary Python executor seam. This is not a
//! second dispatch route or a bridge that can authorize native acceptance.
use super::*;
use flow_model::{
    asset::AssetBinding,
    native_hold::HoldReason,
    native_task::{Completion, OutcomeStatus, Recovery},
    release::AssetCoordinate,
    result_bundle::{
        AssetWriteScope, Coverage, MaterializedOutputContract, OutputEvidence, ProposedOutcome,
        ResultBundle, ScopedOutputSlot,
    },
    source::CapturedSource,
};
use std::{
    io::Write,
    os::unix::fs::DirBuilderExt,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

const REFUSED: Error = Error("BACKFILL_WORKER_ORIGIN_MISMATCH");
const DRIVER: &str = include_str!("../../../tests/fixtures/partitions/backfill_executor.py");

fn python(cwd: &Path, mode: &str, input: &[u8]) -> Value {
    let python = std::env::var_os("RF_BACKFILL_PYTHON").expect("set RF_BACKFILL_PYTHON");
    assert!(Path::new(&python).is_absolute());
    assert!(input.len() <= 16_384);
    let mut child = Command::new("/usr/bin/timeout")
        .env_clear()
        .current_dir(cwd)
        .args(["--kill-after=1s", "5s"])
        .arg(python)
        .args(["-I", "-S", "-B", "-c", DRIVER, mode])
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(input).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "{output:?}");
    assert!(output.stdout.len() <= 16_384);
    serde_json::from_slice(&output.stdout).unwrap()
}

pub(crate) fn observe_backfill_runtime() -> Value {
    let scratch = Scratch::new("backfill-runtime-observation");
    python(scratch.path(), "observe", BACKFILL_SOURCE.as_bytes())
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Origin {
    task: Value,
    environment: Value,
}

impl Origin {
    pub(super) fn read(
        reader: &Snapshot<'_>,
        owner: &OwnerStamp,
        cut: i64,
        context: &Value,
        capture: &CapturedSource,
    ) -> Result<Self, Error> {
        let c = &reader.connection;
        let empty = object!({"tag":"map","entries":{}});
        if context["input_bindings"] != empty || context["configuration"] != empty {
            return Err(REFUSED);
        }
        let environment = context_records::read(
            c,
            reader.profile,
            owner,
            cut,
            text(&context["environment_id"])?,
            context_records::Kind::Environment,
        )?
        .into_owned(c)?;
        let task = object!({
            "source_record":capture.record(),
            "source_utf8":std::str::from_utf8(capture.bytes()).map_err(|_| REFUSED)?,
            "implementation_identity":context["implementation_identity"],
            "implementation_descriptor":context["implementation_descriptor"],
            "callable":context["callable"],
            "input_bindings":context["input_bindings"],
            "configuration":context["configuration"],
            "declared_outputs":context["declared_outputs"],
        });
        Ok(Self { task, environment })
    }
}

/// Re-resolve the exact TIME-bound partition at the authenticated historical
/// cut. The workspace coordinate is distinct from the native stable write key.
fn worker_offer(
    fixed: &FixedSelection<'_, '_>,
    slice: &CheckedSlice,
    admission: &Admission,
) -> (Value, String) {
    assert_eq!(admission.invocation, slice.invocation);
    assert_eq!(admission.fence.invocation, slice.invocation.id);
    assert_eq!(admission.fence.epoch, 1);
    let origin = slice.worker.as_ref().unwrap();
    let limits = fixed.profile.limits;
    let evidence = json::parse(&slice.inputs, limits).unwrap();
    let destination = &evidence["destination"];
    let mut reader = Snapshot::open(fixed.workspace, fixed.profile).unwrap();
    reader.cut = fixed.sequence;
    assert_eq!(cut_pin(&reader.summary_fields().unwrap()), *fixed.cut);
    let owner = OwnerStamp {
        incarnation: text(&fixed.cut["incarnation"]).unwrap().into(),
        generation: text(&fixed.cut["owner_generation"])
            .unwrap()
            .parse()
            .unwrap(),
    };
    let part = partition_domains::resolve(
        &reader.connection,
        fixed.profile,
        &owner,
        fixed.sequence,
        &object!({"arguments":{"partition":destination["slice"]["partition"]}}),
    )
    .unwrap()
    .unwrap();
    let record = reader
        .asset_record(text(&destination["binding"]).unwrap())
        .unwrap();
    let asset: AssetBinding = serde_json::from_value(record["record"]["payload"].clone()).unwrap();
    assert_eq!(asset.asset_key_id, destination["asset"]);
    assert_eq!(asset.partition.as_ref(), Some(part.coordinate()));
    assert_eq!(
        record["record"]["payload"]["target"]["output"],
        object!({"task_path":"up","output_name":"other"})
    );
    let coordinate = AssetCoordinate {
        asset_key_id: asset.asset_key_id,
        scope: asset.scope,
        partition: asset.partition,
    }
    .id(limits)
    .unwrap();

    // Project the admitted native fence to the worker's ordinary context
    // shape; "up" is the authored callable path, not a new native task ID.
    let binding = object!({
        "channel_id":crate::workspace::event_id("channel").unwrap(),
        "segment_id":crate::workspace::event_id("segment").unwrap(),
        "incarnation":format!("incarnation:r128:{}", admission.fence.deployment.incarnation),
        "owner_generation":admission.fence.epoch.to_string(),
        "run_id":admission.invocation.id.run,
        "attempt_id":format!("attempt:r128:{}", admission.fence.attempt),
        "task_path":"up",
    });
    let mut task = origin.task.clone();
    task["runtime_context"] = flow_model::runtime_context::invocation(
        &binding,
        &task["configuration"],
        Some(&part),
        limits,
    )
    .unwrap();
    let offer = object!({
        "native":admission,
        "environment":origin.environment,
        "binding":binding,
        "task":task,
    });
    (offer, coordinate)
}

pub(super) fn check(
    fixed: FixedSelection<'_, '_>,
    slice: &CheckedSlice,
    eligible: &PartitionSelection,
    admission: Admission,
    mut native: SqliteTaskStore,
    database: &Path,
    scratch: &Path,
) {
    let (mut offer, coordinate) = worker_offer(&fixed, slice, &admission);
    // Single trusted fixture launcher, no cancellation racing frame delivery.
    // Reopening a claim is not itself dispatch evidence.
    let lease = native.renew(&admission.fence, LEASE_MS).unwrap();
    offer["native"]["lease_until_ms"] = lease.into();
    let reply = python(scratch, "execute", &serde_json::to_vec(&offer).unwrap());
    let binding = &offer["binding"];
    for (key, value) in binding.as_object().unwrap() {
        assert_eq!(&reply[key], value);
    }
    assert_eq!(reply["type"], "COMPLETION_PROPOSED");
    assert_eq!(reply["sequence"], "1");
    let expected = |name| {
        object!({"tag":"map","entries":{
            "output_name":{"tag":"text","value":name},
            "presence":{"tag":"text","value":"PRESENT"},
            "codec":{"tag":"text","value":"json"},
            "codec_version":{"tag":"text","value":"1"},
            "schema_id":{"tag":"null"},
            "value":{"tag":"int","decimal":"20"},
        }})
    };
    assert_eq!(
        reply["payload"],
        object!({"tag":"map","entries":{
            "outcome":{"tag":"text","value":"SUCCEEDED"},
            "output_slots":{"tag":"list","items":[expected("other"),expected("result")]},
            "effect_intent_ids":{"tag":"list","items":[]},"diagnostic_id":{"tag":"null"},
        }})
    );

    // Stage only the selected producer port's bytes. This is a disposable,
    // verified local object, not publication or authorization for coverage.
    let slot = &reply["payload"]["entries"]["output_slots"]["items"][0]["entries"];
    assert_eq!(slot["output_name"]["value"], "other");
    let scalar = text(&slot["value"]["decimal"])
        .unwrap()
        .parse::<i64>()
        .unwrap();
    let bytes = serde_json::to_vec(&scalar).unwrap();
    let workspace = text(&fixed.cut["namespace"]).unwrap();
    assert_ne!(workspace, admission.fence.deployment.namespace);
    let root = scratch.join("staging");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&root)
        .unwrap();
    let cas = crate::native_artifacts::LocalArtifacts::initialize(&root, workspace).unwrap();
    let deadline = || Instant::now() + Duration::from_secs(5);
    let artifact = cas.install(bytes.as_slice(), 32, deadline()).unwrap();
    assert_eq!(cas.read_verified(&artifact, 32, deadline()).unwrap(), bytes);
    let evidence = json::parse(&slice.inputs, fixed.profile.limits).unwrap();
    let binding = text(&evidence["destination"]["binding"])
        .unwrap()
        .to_owned();
    let [WriteScope::Asset { asset, partition }] = slice.protected.writes().scopes() else {
        panic!("expected original sliced asset scope")
    };
    let needed = MaterializedOutputContract::new_scoped(vec![ScopedOutputSlot {
        binding: binding.clone(),
        coordinate: coordinate.clone(),
        scope: AssetWriteScope {
            asset: asset.clone(),
            partition: partition.clone(),
        },
    }])
    .unwrap();
    assert!(needed.is_sliced());
    assert_eq!(&needed.writes(NAMESPACE).unwrap(), slice.protected.writes());
    assert_ne!(needed.digest(), slice.invocation.output_contract);
    let bundle = ResultBundle::new(
        workspace,
        ProposedOutcome::Succeeded {
            returned: None,
            outputs: vec![OutputEvidence {
                binding,
                coordinate,
                coverage: Coverage::Materialized(artifact),
            }],
            checks: vec![],
        },
    )
    .unwrap();
    assert!(needed.matches(&bundle));
    let commit = format!("backfill:{}", admission.fence.attempt);
    let completion = Completion {
        fence: admission.fence,
        commit,
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    // Reach the real native command with the exact live fence and verified
    // bytes. The original fixture's private namespace cannot own this bundle;
    // do not re-home the invocation or manufacture an ordinary receipt.
    assert!(matches!(
        native.complete_local_materializations(&completion, &bundle, &cas, 32, deadline()),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert!(native.lookup(&completion.commit).unwrap().is_none());
    assert!(native.inspect_hold(&slice.invocation.id).unwrap().is_none());
    drop(native);

    // Deterministic fixture clock fault, not an operator release or successful
    // task outcome. Recovery itself uses the existing native command.
    let fault = rusqlite::Connection::open(database).unwrap();
    let required_outputs: Option<String> = fault
        .query_row("SELECT required_outputs FROM invocation", [], |r| r.get(0))
        .unwrap();
    assert!(required_outputs.is_none());
    let generation: i64 = fault
        .query_row("SELECT generation FROM write_reservation", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        fault
            .execute(
                "UPDATE attempt SET deadline = 0 WHERE id = ?1 AND state = 'dispatch'",
                [&completion.fence.attempt],
            )
            .unwrap(),
        1
    );
    let mut restart = SqliteTaskStore::open(database).unwrap();
    let deployment = restart.deployment().clone();
    assert_eq!(deployment, completion.fence.deployment);
    let id = &slice.invocation.id;
    assert_eq!(
        restart.expired(1).unwrap().as_slice(),
        std::slice::from_ref(id)
    );
    assert_eq!(restart.recover_expired(id).unwrap(), Recovery::Held);
    drop(restart);

    let mut restart = SqliteTaskStore::open(database).unwrap();
    let worker = restart.register_worker("replacement-probe").unwrap();
    let rebound = fixed.bind(eligible, BACKFILL_SOURCE.as_bytes()).unwrap();
    assert_eq!(rebound.invocation, slice.invocation);
    assert_eq!(rebound.inputs, slice.inputs);
    assert_eq!(rebound.protected, slice.protected);
    assert_eq!(rebound.worker, slice.worker);
    assert_eq!(restart.recover_expired(id).unwrap(), Recovery::Held);
    let hold = restart.inspect_hold(id).unwrap().unwrap();
    assert_eq!(&hold.summary.invocation, id);
    assert_eq!(hold.summary.attempt, completion.fence.attempt);
    assert_eq!(hold.summary.epoch, completion.fence.epoch);
    assert_eq!(hold.summary.generation, generation);
    assert_eq!(hold.summary.reason, HoldReason::PriorDispatchUnresolved);
    assert_eq!(&hold.writes, slice.protected.writes());
    assert!(restart.ready(None, 1).unwrap().ready.is_empty());
    assert!(restart.pending_outcomes(1).unwrap().is_empty());
    assert!(
        restart
            .materializations(&completion.commit)
            .unwrap()
            .is_empty()
    );
    assert!(restart.checks(&completion.commit).unwrap().is_empty());
    assert!(restart.lookup(&completion.commit).unwrap().is_none());
    assert!(
        rebound
            .claim(&mut restart, &deployment, &worker)
            .unwrap()
            .is_none()
    );
    assert!(restart.claim(id, &worker, LEASE_MS).unwrap().is_none());
    assert!(matches!(
        restart.renew(&completion.fence, LEASE_MS),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        restart.complete(&completion),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        restart.complete_local_materializations(&completion, &bundle, &cas, 32, deadline()),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert!(restart.lookup(&completion.commit).unwrap().is_none());
    assert!(
        !fault
            .query_row("SELECT released FROM write_reservation", [], |r| r
                .get::<_, bool>(0))
            .unwrap()
    );
    eprintln!(
        "backfill handoff: invocation={id:?} attempt={} epoch={} reservation={} \
         proposal={} native=Invalid restart=Held accepted=0",
        completion.fence.attempt, completion.fence.epoch, generation, completion.outcome,
    );
}

#[test]
#[ignore = "offline private executor fixture: set RF_BACKFILL_PYTHON to absolute CPython 3.13+"]
fn bounded_backfill_execution_hands_off_exact_proposal_without_coverage() {
    fixture(PartitionPlannerFixture::BackfillExecution);
}
