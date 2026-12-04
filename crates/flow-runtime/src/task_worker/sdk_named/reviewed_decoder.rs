//! The closed mixed-codec fixture. No production worker message can use it.

use super::{INSTALLED_CODEC_MISMATCH, NamedSdkLoader, SdkNamedRole, read_installed_codec};
use crate::{python_location::Location, python_worker, sdk_bundle::seal_bytes};
use flow_model::{
    Error, identity,
    native_task::{Fence, Receipt},
    ordinary_object::{CodecId, ObjectCodec},
    profile::OperationalProfile,
};
use flow_store::{
    ConstructedNamedPlan,
    native_task::{SdkConsumerAttempt, SdkNamedOrigin, SqliteTaskStore},
};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    io::Read,
    path::Path,
    process::{Command, Stdio},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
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
const FIXTURE: &str = include_str!("reviewed_decoder.py");
const REFUSED: Error = Error("NAMED_DECODER_APPROVAL_REFUSED");
const STALE: Error = Error("NAMED_DECODER_ATTEMPT_NOT_LIVE");
const RUNTIME: Error = Error("NAMED_DECODER_ENVIRONMENT_MISMATCH");
const BYTES: Error = Error("NAMED_DECODER_BYTES_MISMATCH");
const CHILD: Error = Error("NAMED_DECODER_FIXTURE_UNKNOWN");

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
    codec_digest: String,
    environment: Value,
    python_paths: Value,
    program: String,
}

impl ReviewedFixtureDecoder {
    pub fn prepare(
        proof: &ConstructedNamedPlan,
        profile: &OperationalProfile,
        interpreter: &Path,
        installed: &Path,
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
        let (loader, environment) = NamedSdkLoader::prepare_observed(proof, profile, interpreter)?;
        if &environment != proof.environment() {
            return Err(RUNTIME);
        }
        Ok(Self {
            origin,
            codec_digest,
            environment,
            python_paths: loader.package().description()["python_paths"].clone(),
            program: format!("{codec}\n{FIXTURE}"),
        })
    }

    pub fn origin(&self) -> &SdkNamedOrigin {
        &self.origin
    }

    fn command(&self, interpreter: &Path, cwd: &Path) -> Result<(std::fs::File, Command), Error> {
        let payload = &self.environment["payload"];
        let location = Location::select(interpreter).map_err(|_| RUNTIME)?;
        // The fixed-path lane does not measure stdlib contents. For this
        // fixture require the already reviewed measured relocation lane.
        if !location.relocated() || location.hello()?["paths"] != self.python_paths {
            return Err(RUNTIME);
        }
        let (image, location) =
            python_worker::reviewed_interpreter_image(location, &payload["interpreter_digest"])
                .map_err(|_| RUNTIME)?;
        let mut command = location.command(&image, location.executable.to_str().ok_or(RUNTIME)?);
        command
            .args([
                "-I",
                "-S",
                "-B",
                "-c",
                &self.program,
                payload["abi"].as_str().ok_or(RUNTIME)?,
            ])
            .env_clear()
            .current_dir(cwd)
            .stderr(Stdio::null())
            .stdout(Stdio::piped());
        Ok((image, command))
    }

    /// Generate only the fixture's known values through the checked SDK encoder.
    pub fn produce(&self, run: super::SdkNamedRun<'_>) -> Result<BTreeMap<String, Vec<u8>>, Error> {
        let (_image, mut command) = self.command(run.interpreter, run.cwd)?;
        let outputs: BTreeMap<String, Vec<u8>> =
            run_child(command.arg("produce").stdin(Stdio::null()), run.deadline)?;
        if outputs.len() != 2
            || outputs.get("left").map(Vec::as_slice) != Some(b"false")
            || !outputs
                .get("right")
                .is_some_and(|bytes| identity::blob_digest(bytes) == RIGHT_DIGEST)
        {
            return Err(BYTES);
        }
        Ok(outputs)
    }

    /// Consume one grant and one typed original consumer attempt. This is a
    /// decode proof only: no task body, output staging or acceptance authority.
    pub fn decode(
        self,
        native: &SqliteTaskStore,
        attempt: SdkConsumerAttempt<'_>,
        approval: FixtureApproval,
        run: super::SdkNamedRun<'_>,
    ) -> Result<i64, Error> {
        let (producer, descriptor, reference) = attempt.argument();
        let (_, input) = self.origin.consumer();
        let deadline = run.deadline.min(approval.until);
        if approval.role != SdkNamedRole::Consumer
            || approval.decoder_digest != self.codec_digest
            || self.environment["record_id"] != approval.environment_id
            || &approval.producer != producer
            || &approval.descriptor != descriptor
            || descriptor.id != CodecId::Pickle
            || input.slot() != "right"
            || input.parameter() != "payload"
            || deadline <= Instant::now()
        {
            return Err(REFUSED);
        }
        let check_live = || {
            let live = attempt
                .verify_against(native, &self.origin)
                .map_err(|_| STALE)?;
            if live.fence() != &approval.fence {
                return Err(REFUSED);
            }
            Ok(live.lease_until_ms())
        };
        check_live()?;
        if reference.blob_digest() != RIGHT_DIGEST || reference.byte_count() != 16 {
            return Err(BYTES);
        }
        let bytes = run
            .cas
            .read_verified(reference, descriptor.max_bytes, deadline)
            .map_err(|_| BYTES)?;
        let input = seal_bytes(&bytes, RIGHT_DIGEST).map_err(|_| BYTES)?;
        let (_image, mut command) = self.command(run.interpreter, run.cwd)?;
        let lease = check_live()?;
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .ok_or(STALE)?;
        let wall = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| STALE)?;
        let expires = i64::try_from(wall.saturating_add(remaining).as_millis())
            .map_err(|_| STALE)?
            .min(lease);
        if expires as u128 <= wall.as_millis() {
            return Err(STALE);
        }
        let value = run_child(
            command
                .args(["decode", &expires.to_string(), RIGHT_DIGEST])
                .stdin(Stdio::from(input)),
            deadline,
        )?;
        check_live()?;
        Ok(value)
    }
}

fn run_child<T: serde::de::DeserializeOwned>(
    command: &mut Command,
    deadline: Instant,
) -> Result<T, Error> {
    if Instant::now() >= deadline {
        return Err(CHILD);
    }
    let mut child = command.spawn().map_err(|_| CHILD)?;
    loop {
        match child.try_wait() {
            Ok(Some(status)) if status.success() => break,
            Ok(Some(_)) => return Err(CHILD),
            Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(1)),
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(CHILD);
            }
        }
    }
    let mut result = Vec::new();
    child
        .stdout
        .take()
        .ok_or(CHILD)?
        .take(513)
        .read_to_end(&mut result)
        .map_err(|_| CHILD)?;
    if result.len() > 512 || Instant::now() >= deadline {
        return Err(CHILD);
    }
    serde_json::from_slice(&result).map_err(|_| CHILD)
}
