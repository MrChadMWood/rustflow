//! Owner of the private, one-attempt fixture. All disagreement probes originate here.

use super::named_codec::DEFINITION_ID;
use flow_model::{
    Error,
    native_task::{Receipt, TaskCommands},
    ordinary_object::{CodecId, ObjectCodec},
    profile::OperationalProfile,
    result_bundle::{ProposedOutcome, ReturnValue},
};
use flow_runtime::task_worker::sdk_named::{
    SdkNamedRole, SdkNamedRun,
    reviewed_decoder::{ChildProbe, FixtureApproval, ReviewedFixtureDecoder},
};
use flow_store::{
    Snapshot,
    native_artifacts::LocalArtifacts,
    native_task::{SdkConsumerAttempt, SdkNamedOrigin, SqliteTaskStore, local_preview},
};
use serde_json::{Value, json};
use std::{
    fs::File,
    io::Write,
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::Path,
    time::{Duration, Instant},
};

const NATIVE: Error = Error("NAMED_DECODER_FIXTURE_NATIVE");
// Deployment review, not values offered by the decoder or derived from its plan.
const APPROVED_CODEC: &str =
    "sha256:67db4ac8df5a27a06a7fd3d38b905ffaa621c2efb2cb2137fbc733e37748ca0b";
const APPROVED_ENVIRONMENT: &str =
    "environment:sha256:e38cc7ad6a645e7a29066de31ba77bec78a447fd11d97cb9ed54360622eb90a5";

#[allow(
    clippy::too_many_arguments,
    reason = "explicit provisioned fixture paths"
)]
pub(super) fn journey(
    workspace: &Path,
    profile: &OperationalProfile,
    selection: &Value,
    scratch: &Path,
    interpreter: &Path,
    installed: &Path,
    reviewed_sdk: &Path,
    control: &str,
) -> Result<Value, Error> {
    if !matches!(
        control,
        "exact"
            | "wrong-role"
            | "other-attempt"
            | "inactive"
            | "expired"
            | "wrong-descriptor"
            | "wrong-receipt"
            | "corrupt-bytes"
            | "different-reference"
            | "wrong-decoder"
            | "wrong-environment"
            | "child-sibling"
            | "child-codec"
            | "child-receipt"
            | "child-environment"
            | "child-expired"
            | "child-extent"
    ) {
        return Err(Error("ARGUMENTS"));
    }
    let (selected, input) = super::named::ports(profile, selection)?;
    let snapshot = Snapshot::open(workspace, profile)?;
    let proof = snapshot.read_reviewed_mixed_named_plan(
        selection["construction_id"]
            .as_str()
            .ok_or(Error("ARGUMENTS"))?,
        selection["request_digest"]
            .as_str()
            .ok_or(Error("ARGUMENTS"))?,
        selection["cut"].as_i64().ok_or(Error("ARGUMENTS"))?,
        &selected,
        &input,
        DEFINITION_ID,
    )?;
    let origin =
        SdkNamedOrigin::reviewed_mixed(&proof, profile, DEFINITION_ID).map_err(|_| NATIVE)?;
    let decoder =
        ReviewedFixtureDecoder::prepare(&proof, profile, interpreter, installed, reviewed_sdk)?;
    // The fault probes below must never write into anyone else's existing CAS.
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(scratch)
        .map_err(|_| Error("NAMED_DECODER_FIXTURE_SCRATCH"))?;
    let cas = LocalArtifacts::initialize(scratch, local_preview::NAMESPACE)?;
    let deadline = Instant::now() + Duration::from_secs(12);
    let run = || SdkNamedRun {
        interpreter,
        cwd: scratch,
        profile,
        cas: &cas,
        deadline,
    };
    let db = scratch.join("native.db");
    let (mut native, producer, attempt) = claim(
        &db,
        &origin,
        &decoder,
        run(),
        control == "different-reference",
    )?;
    let live = attempt
        .verify_against(&native, decoder.origin())
        .map_err(|_| NATIVE)?;
    let fence = live.fence().clone();
    let mut approved_fence = fence.clone();
    if control == "other-attempt" {
        let other_db = scratch.join("other.db");
        let (other, _, other_attempt) = claim(&other_db, &origin, &decoder, run(), false)?;
        approved_fence = other_attempt
            .verify_against(&other, decoder.origin())
            .map_err(|_| NATIVE)?
            .fence()
            .clone();
        if approved_fence == fence {
            return Err(NATIVE);
        }
    }
    let mut approved_producer = producer.clone();
    if control == "wrong-receipt" {
        approved_producer.completion.commit = "different-receipt".into();
    }
    let approval = FixtureApproval::for_selected_attempt(
        if control == "wrong-role" {
            SdkNamedRole::Producer
        } else {
            SdkNamedRole::Consumer
        },
        approved_fence,
        approved_producer,
        ObjectCodec {
            id: CodecId::Pickle,
            version: 1,
            max_bytes: if control == "wrong-descriptor" {
                31
            } else {
                32
            },
            module: None,
        },
        if control == "wrong-decoder" {
            "other-decoder"
        } else {
            APPROVED_CODEC
        },
        if control == "wrong-environment" {
            "other-environment"
        } else {
            APPROVED_ENVIRONMENT
        },
        if control == "expired" {
            Instant::now()
        } else {
            deadline
        },
    );
    let (_, accepted) = native
        .lookup_named_bundle(&producer.completion.commit)
        .map_err(|_| NATIVE)?
        .ok_or(NATIVE)?;
    let contract = origin.producer().1;
    let left = flow_model::workflow::partitions::ports::TaskPort::named_output(
        contract.task(),
        "left",
        profile.limits,
    )?;
    let (_, left_ref) = contract.resolve_port(&accepted, &left)?;
    let blob = |reference: &flow_model::artifact_ref::ArtifactRef| -> Result<_, Error> {
        Ok(scratch
            .join(local_preview::NAMESPACE)
            .join(reference.local_blob_name().ok_or(NATIVE)?))
    };
    if control != "different-reference" {
        std::fs::remove_file(blob(left_ref)?).map_err(|_| NATIVE)?;
    }
    if control == "corrupt-bytes" {
        let path = blob(attempt.argument().2)?;
        let mut bytes = std::fs::read(&path).map_err(|_| NATIVE)?;
        bytes[0] ^= 1;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
            .map_err(|_| NATIVE)?;
        std::fs::write(path, bytes).map_err(|_| NATIVE)?;
    }
    if control == "inactive" {
        native.deactivate().map_err(|_| NATIVE)?;
    }
    let probe = match control {
        "child-sibling" => ChildProbe::Sibling,
        "child-codec" => ChildProbe::Codec,
        "child-receipt" => ChildProbe::Receipt,
        "child-environment" => ChildProbe::Environment,
        "child-expired" => ChildProbe::Expired,
        "child-extent" => ChildProbe::Extent,
        _ => ChildProbe::Exact,
    };
    let result = decoder.consume(&native, attempt, approval, run(), probe)?;
    let consumed = native
        .complete_sdk_named_consumer(&result, &cas, deadline)
        .map_err(|_| NATIVE)?;
    let (_, bundle) = native
        .lookup_sdk_named_consumer(native.deployment(), &origin, &consumed.completion.commit)
        .map_err(|_| NATIVE)?
        .ok_or(NATIVE)?;
    let ProposedOutcome::Succeeded {
        returned: Some(ReturnValue::Artifact(reference)),
        ..
    } = bundle.proposal()
    else {
        return Err(NATIVE);
    };
    let value: i64 =
        serde_json::from_slice(&cas.read_verified(reference, 16, deadline)?).map_err(|_| NATIVE)?;
    Ok(
        json!({"value": value, "consumer_fence": fence, "producer_receipt": producer,
              "consumer_receipt": consumed, "result_reference": reference.to_value()}),
    )
}

fn claim<'a>(
    db: &Path,
    origin: &'a SdkNamedOrigin,
    fixture: &ReviewedFixtureDecoder,
    run: SdkNamedRun<'_>,
    substitute_reference: bool,
) -> Result<(SqliteTaskStore, Receipt, SdkConsumerAttempt<'a>), Error> {
    let mut native =
        SqliteTaskStore::initialize(db, local_preview::NAMESPACE).map_err(|_| NATIVE)?;
    let deployment = native.deployment().clone();
    native
        .submit_sdk_named_origin(&deployment, origin)
        .map_err(|_| NATIVE)?;
    let worker = native
        .register_worker("reviewed-decoder-fixture")
        .map_err(|_| NATIVE)?;
    let producer = native
        .claim_sdk_named_producer(&deployment, origin, &worker, 15_000)
        .map_err(|_| NATIVE)?
        .ok_or(NATIVE)?;
    let (cas, deadline) = (run.cas, run.deadline);
    let installed = if substitute_reference {
        // Fault injection at the trusted producer, not another child route:
        // store the sibling bytes under both slots so CAS integrity is valid
        // but selected-reference approval must still refuse.
        let bound = native
            .bind_sdk_named_producer(producer, origin)
            .map_err(|_| NATIVE)?;
        let (stages, writers) = bound.lend(&native).map_err(|_| NATIVE)?;
        for writer in writers {
            File::from(writer).write_all(b"false").map_err(|_| NATIVE)?;
        }
        stages
            .install(
                &native,
                &[("left".into(), 5), ("right".into(), 5)].into(),
                cas,
                deadline,
            )
            .map_err(|_| NATIVE)?
    } else {
        fixture.produce(&native, producer, run)?
    };
    let receipt = native
        .complete_sdk_named_producer(&installed, cas, deadline)
        .map_err(|_| NATIVE)?;
    let consumer = native
        .claim_sdk_named_consumer(&deployment, origin, &receipt, &worker, 15_000)
        .map_err(|_| NATIVE)?
        .ok_or(NATIVE)?;
    Ok((native, receipt, consumer))
}
