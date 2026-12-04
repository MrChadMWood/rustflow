//! The closed mixed-codec fixture. No production worker message can use it.

use super::super::{INSTALLED_CODEC_MISMATCH, checked_task, read_installed_codec};
use super::{
    ExchangeLoader, ProducerAuthority, ProducerExchange, Release, SdkNamedRole, SdkNamedRun,
};
use crate::{python_location::Location, python_worker, sdk_bundle::seal_bytes};
use flow_model::{
    Error, identity,
    native_task::{Fence, Receipt},
    ordinary_object::{CodecId, ObjectCodec},
    profile::OperationalProfile,
};
use flow_store::{
    ConstructedNamedPlan,
    native_task::{
        SdkConsumerAttempt, SdkConsumerResult, SdkNamedOrigin, SdkNamedProducerAttempt,
        SdkProducerResult, SqliteTaskStore,
    },
};
use serde_json::{Value, json};
use std::{
    fs::File,
    io::Read,
    os::fd::AsRawFd,
    path::Path,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

#[path = "reviewed_definition_id.rs"]
mod reviewed_definition_id;
use reviewed_definition_id::DEFINITION_ID;
const SOURCE_DIGEST: &str =
    "sha256:5c01b0c7ddc987a909a718288a7401b21866c9a99160404bca25433aa046beec";
const CODEC_DIGEST: &str =
    "sha256:67db4ac8df5a27a06a7fd3d38b905ffaa621c2efb2cb2137fbc733e37748ca0b";
const RIGHT_DIGEST: &str =
    "sha256:33c4d5a9db38595364c3ff7f9974f856218c0ed6a01dec9a61c32cf70fe40c82";
const ENVIRONMENT_ID: &str =
    "environment:sha256:e38cc7ad6a645e7a29066de31ba77bec78a447fd11d97cb9ed54360622eb90a5";
// Original SDK in the approved environment, not the SDK at development HEAD.
const SDK_DIGEST: &str = "sha256:bc3cfcab79164f15a9f766c9bee83a5677af191519da3701a1125092314fb682";
const SDK_BYTES: usize = 296_902;
const FIXTURE: &str = include_str!("reviewed_decoder.py");
const REFUSED: Error = Error("NAMED_DECODER_APPROVAL_REFUSED");
const STALE: Error = Error("NAMED_DECODER_ATTEMPT_NOT_LIVE");
const RUNTIME: Error = Error("NAMED_DECODER_ENVIRONMENT_MISMATCH");
const BYTES: Error = Error("NAMED_DECODER_BYTES_MISMATCH");
const SDK: Error = Error("NAMED_DECODER_REVIEWED_SDK_MISMATCH");

/// Finite transport substitutions on top of a valid approval, only for the
/// private child refusal probes. They never permit another input or attempt.
#[doc(hidden)]
pub enum ChildProbe {
    Exact,
    Sibling,
    Codec,
    Receipt,
    Environment,
    Expired,
    Extent,
}

/// Owner-supplied authority, not a worker assertion, a Definition, a digest,
/// or a capability inferred from opening a live attempt. Not cloneable.
pub struct FixtureApproval {
    role: SdkNamedRole,
    fence: Fence,
    producer: Receipt,
    descriptor: ObjectCodec,
    decoder_digest: &'static str,
    environment_id: &'static str,
    until: Instant,
}

impl FixtureApproval {
    pub fn for_selected_attempt(
        role: SdkNamedRole,
        fence: Fence,
        producer: Receipt,
        descriptor: ObjectCodec,
        decoder_digest: &'static str,
        environment_id: &'static str,
        until: Instant,
    ) -> Self {
        Self {
            role,
            fence,
            producer,
            descriptor,
            decoder_digest,
            environment_id,
            until,
        }
    }
}

pub struct ReviewedFixtureDecoder {
    origin: SdkNamedOrigin,
    loader: ReviewedLoader,
    producer_selector: Value,
    consumer_selector: Value,
}

struct ReviewedLoader {
    task: Value,
    sdk: Vec<u8>,
    description: Value,
    executor: String,
}

impl ExchangeLoader for &ReviewedLoader {
    fn task(&self) -> &Value {
        &self.task
    }

    fn sdk_description(&self) -> &Value {
        &self.description
    }

    fn sealed_sdk(&self) -> Result<File, Error> {
        seal_bytes(&self.sdk, SDK_DIGEST)
    }

    fn executor(&self) -> Option<&str> {
        Some(&self.executor)
    }
}

impl ReviewedFixtureDecoder {
    pub fn prepare(
        proof: &ConstructedNamedPlan,
        profile: &OperationalProfile,
        interpreter: &Path,
        installed: &Path,
        reviewed_sdk: &Path,
    ) -> Result<Self, Error> {
        let origin =
            SdkNamedOrigin::reviewed_mixed(proof, profile, DEFINITION_ID).map_err(|_| REFUSED)?;
        if identity::blob_digest(proof.source().bytes()) != SOURCE_DIGEST {
            return Err(REFUSED);
        }
        let codec = read_installed_codec(crate::python_location::open_regular(
            &installed.join("flow_sdk/_local_object.py"),
            INSTALLED_CODEC_MISMATCH,
        )?)?;
        let codec_digest = identity::blob_digest(codec.as_bytes());
        if codec_digest != CODEC_DIGEST {
            return Err(REFUSED);
        }
        // Require the measured relocation lane: the fixed path lane doesn't
        // measure stdlib contents. The exchange rechecks the measured paths.
        let location = Location::select(interpreter).map_err(|_| RUNTIME)?;
        if proof.environment()["record_id"] != ENVIRONMENT_ID || !location.relocated() {
            return Err(RUNTIME);
        }
        let (_, location) = python_worker::reviewed_interpreter_image(
            location,
            &proof.environment()["payload"]["interpreter_digest"],
        )
        .map_err(|error| match error.0 {
            "INTERPRETER_IDENTITY_MISMATCH" => Error("UNREVIEWED_INTERPRETER"),
            _ => error,
        })?;
        let mut sdk = Vec::new();
        crate::python_location::open_regular(reviewed_sdk, SDK)?
            .take(SDK_BYTES as u64 + 1)
            .read_to_end(&mut sdk)
            .map_err(|_| SDK)?;
        if sdk.len() != SDK_BYTES
            || identity::blob_digest(&sdk) != SDK_DIGEST
            || proof.sdk_bundle()["digest"] != SDK_DIGEST
            || proof.sdk_bundle()["size_bytes"]
                .as_str()
                .and_then(|size| size.parse().ok())
                != Some(SDK_BYTES)
        {
            return Err(SDK);
        }
        let budget: Value =
            serde_json::from_str(crate::sdk_bundle::BUDGET_SOURCE).map_err(|_| SDK)?;
        // Only the reviewed digest has this exact layout. The existing SDK
        // loader still validates the sealed bundle manifest and modules.
        let description = json!({
            "format": 1, "bundle_id": "fingerprint:sha256:71ac888f795bccb21210f8fb6d4e76315639b9825605958e2222f5e990236c0c",
            "sha256": SDK_DIGEST, "size_bytes": SDK_BYTES,
            "loader_offset": 5089, "loader_bytes": 12296,
            "loader_digest": "sha256:94d66bbcc00d000c3bc504adf7766a4bfb3777a0dd54a180231804efab1b61c0",
            "budget": budget["limits"], "python_paths": location.hello()?["paths"],
        });
        let plan = proof.reviewed_mixed_plan(DEFINITION_ID, profile)?;
        let reviewed = json!({
            "definition": DEFINITION_ID, "source": SOURCE_DIGEST,
            "decoder": CODEC_DIGEST, "environment": ENVIRONMENT_ID, "right": RIGHT_DIGEST,
        });
        // Only this feature-gated owner installs this executor. Reuse the
        // normal bootstrap, descriptor transport and named worker adapter.
        let source = std::str::from_utf8(proof.source().bytes()).map_err(|_| REFUSED)?;
        let loader = ReviewedLoader {
            task: checked_task(proof, source)?,
            sdk,
            description,
            executor: format!(
                "{codec}\n{}\n_REVIEWED = {reviewed}\n{FIXTURE}",
                python_worker::TASK_SOURCE,
            ),
        };
        Ok(Self {
            origin,
            loader,
            producer_selector: json!({"module": plan.module, "qualname": plan.producer.qualname}),
            consumer_selector: json!({"module": plan.module, "qualname": plan.consumer.qualname}),
        })
    }

    pub fn origin(&self) -> &SdkNamedOrigin {
        &self.origin
    }

    /// Generate only the fixture's fixed values into the original staged
    /// descriptors. Native completion is still separate from child exit.
    pub fn produce<'a>(
        &self,
        native: &SqliteTaskStore,
        attempt: SdkNamedProducerAttempt<'a>,
        run: SdkNamedRun<'_>,
    ) -> Result<SdkProducerResult<'a>, Error> {
        let bound = native
            .bind_sdk_named_producer(attempt, &self.origin)
            .map_err(|_| STALE)?;
        let (stages, writers) = bound.lend(native).map_err(|_| STALE)?;
        let deadline = run.deadline;
        let (authority, sizes) = ProducerExchange {
            loader: &self.loader,
            selector: self.producer_selector.clone(),
            authority: ProducerAuthority::Invoke(stages),
            writers: writers.into_iter().map(File::from).collect(),
            input: None,
        }
        .run(
            native,
            run.interpreter,
            run.cwd,
            run.profile,
            Release::Reviewed {
                deadline,
                approval: Box::new(move |_| expiry_ms(deadline)),
            },
        )?;
        let ProducerAuthority::Invoke(stages) = authority else {
            return Err(REFUSED);
        };
        stages
            .install(native, &sizes, run.cas, deadline)
            .map_err(|_| STALE)
    }

    /// Consume one grant and the original attempt in the existing named
    /// exchange. Only the fixed fixture body can receive the decoded tuple.
    pub fn consume<'a>(
        self,
        native: &SqliteTaskStore,
        attempt: SdkConsumerAttempt<'a>,
        approval: FixtureApproval,
        run: SdkNamedRun<'_>,
        probe: ChildProbe,
    ) -> Result<SdkConsumerResult<'a>, Error> {
        let (producer, descriptor, reference) = attempt.argument();
        let (_, input) = self.origin.consumer();
        let deadline = run.deadline.min(approval.until);
        if approval.role != SdkNamedRole::Consumer
            || approval.decoder_digest != CODEC_DIGEST
            || approval.environment_id != ENVIRONMENT_ID
            || &approval.producer != producer
            || &approval.descriptor != descriptor
            || descriptor.id != CodecId::Pickle
            || input.slot() != "right"
            || input.parameter() != "payload"
            || deadline <= Instant::now()
        {
            return Err(REFUSED);
        }
        {
            let live = attempt
                .verify_against(native, &self.origin)
                .map_err(|_| STALE)?;
            if live.fence() != &approval.fence {
                return Err(REFUSED);
            }
        }
        if reference.blob_digest() != RIGHT_DIGEST || reference.byte_count() != 16 {
            return Err(BYTES);
        }
        let bytes = run
            .cas
            .read_verified(reference, descriptor.max_bytes, deadline)
            .map_err(|_| BYTES)?;
        let sealed = seal_bytes(&bytes, RIGHT_DIGEST).map_err(|_| BYTES)?;
        let reader =
            File::open(format!("/proc/self/fd/{}", sealed.as_raw_fd())).map_err(|_| BYTES)?;
        let stat = rustix::fs::fstat(&reader).map_err(|_| BYTES)?;
        let expires = expiry_ms(deadline)?;
        let mut argument = json!({
            "parameter": input.parameter(), "slot": input.slot(), "sha256": reference.blob_digest(),
            "commit": producer.completion.commit, "outcome": producer.completion.outcome,
            "handle": {"slot": 0, "codec": descriptor, "size": reference.byte_count()},
            "receipt": producer,
            "identity": [stat.st_dev.to_string(), stat.st_ino.to_string()],
            "approval": {
                "fence": approval.fence, "receipt": approval.producer, "codec": approval.descriptor,
                "decoder": approval.decoder_digest, "environment": approval.environment_id,
                "expires_at_ms": expires,
            },
        });
        let reader = match probe {
            // Same exact bytes and seals, different underlying extent.
            ChildProbe::Extent => {
                let substitute = seal_bytes(&bytes, RIGHT_DIGEST).map_err(|_| BYTES)?;
                File::open(format!("/proc/self/fd/{}", substitute.as_raw_fd()))
                    .map_err(|_| BYTES)?
            }
            probe => {
                match probe {
                    ChildProbe::Sibling => argument["slot"] = "left".into(),
                    ChildProbe::Codec => {
                        argument["handle"]["codec"] =
                            json!({"id":"json", "version":1, "max_bytes":8});
                    }
                    ChildProbe::Receipt => {
                        argument["receipt"]["completion"]["commit"] = "wrong".into()
                    }
                    ChildProbe::Environment => argument["approval"]["environment"] = "wrong".into(),
                    ChildProbe::Expired => argument["approval"]["expires_at_ms"] = 1.into(),
                    ChildProbe::Exact => {}
                    ChildProbe::Extent => unreachable!(),
                }
                reader
            }
        };
        let (stages, writer) = attempt.lend(native, &self.origin).map_err(|_| STALE)?;
        let (authority, sizes) = ProducerExchange {
            loader: &self.loader,
            selector: self.consumer_selector,
            authority: ProducerAuthority::Consume(Box::new(stages)),
            writers: vec![writer],
            input: Some((argument, reader)),
        }
        .run(
            native,
            run.interpreter,
            run.cwd,
            run.profile,
            Release::Reviewed {
                deadline,
                approval: Box::new(move |release| {
                    let (role, fence) = release.into_parts();
                    if role != approval.role
                        || fence != &approval.fence
                        || deadline <= Instant::now()
                    {
                        return Err(REFUSED);
                    }
                    Ok(expires)
                }),
            },
        )?;
        let ProducerAuthority::Consume(stages) = authority else {
            return Err(REFUSED);
        };
        if sizes.len() != 1 {
            return Err(REFUSED);
        }
        stages
            .install(
                native,
                *sizes.get("result").ok_or(REFUSED)?,
                run.cas,
                deadline,
            )
            .map_err(|_| STALE)
    }
}

fn expiry_ms(deadline: Instant) -> Result<i64, Error> {
    let wall = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| STALE)?;
    // Sample wall time first so a delay here can't extend the monotonic grant.
    let remaining = deadline
        .checked_duration_since(Instant::now())
        .ok_or(STALE)?;
    i64::try_from(wall.saturating_add(remaining).as_millis()).map_err(|_| STALE)
}
