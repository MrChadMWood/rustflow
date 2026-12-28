//! Verified isolated bootstrap factories and startup-only negotiation. The
//! admitted literal-task capability is driven by task_worker with a store permit.
use crate::{
    ipc::{self, BoundReceiver, Budget},
    python_location::{self, Location, ObservedRelocatedTree},
    supervisor::GatedChild,
};
use flow_model::{
    Error, Limits, identity,
    profile::OperationalProfile,
    value::exact_fields,
    worker::{self, Binding, Sender},
};
use serde_json::{Value, json};
use std::{
    fs::File,
    io::{self, Read, Write},
    os::unix::{fs::MetadataExt, net::UnixStream},
    path::{Path, PathBuf},
    time::Instant,
};

#[cfg(all(test, target_os = "linux", target_arch = "x86_64", target_env = "gnu"))]
mod local_launch_example;

pub const SOURCE: &str = concat!(
    include_str!("../../../python/rflow/_worker/sdk_handle.py"),
    "\n",
    include_str!("../../../python/rflow/_worker/framing.py"),
    "\n",
    include_str!("../../../python/rflow/_worker/bootstrap.py")
);
/// The exact ordinary executor bytes retained in prepared environments.
pub const TASK_SOURCE: &str = concat!(
    include_str!("../../../python/rflow/_worker/values.py"),
    "\n",
    include_str!("../../../python/rflow/_worker/task.py")
);
pub(crate) const NAMED_TASK_SOURCE: &str = concat!(
    include_str!("../../../python/rflow/_local_object.py"),
    "\n",
    include_str!("../../../python/rflow/_worker/values.py"),
    "\n",
    include_str!("../../../python/rflow/_worker/task.py")
);
pub(crate) const NAMED_CODEC_SOURCE: &str = include_str!("../../../python/rflow/_local_object.py");
pub(crate) const PROVIDER_TASK_SOURCE: &str = concat!(
    include_str!("../../../python/rflow/_worker/values.py"),
    "\n",
    include_str!("../../../python/rflow/_worker/provider_task.py")
);
const CAPABILITY: &str = "bootstrap.shutdown.v1";
const IMAGE_CAP: u64 = 64 * 1024 * 1024;

/// Constructor-time description of one explicitly selected image. Not a launch
/// capability or physical lease: the gate still opens/hashes its actual selected
/// executable after admission. Native dispatch consumes this before any writes.
pub(crate) struct ObservedInterpreter {
    path: PathBuf,
    digest: String,
    relocated_tree: Option<ObservedRelocatedTree>,
}

/// One worker-local measurement, not a registration or a launch permit.
/// Neither component can be supplied by the consumer of this type.
pub(crate) struct ObservedRelocatedRuntime {
    image_digest: String,
    tree: ObservedRelocatedTree,
}

impl ObservedRelocatedRuntime {
    // The launcher-to-registration binding is not wired yet.
    #[allow(dead_code)]
    pub(crate) fn into_pin_parts(self) -> (&'static str, String, String) {
        let (class, tree_digest) = self.tree.into_pin_parts();
        (class, self.image_digest, tree_digest)
    }
}

impl ObservedInterpreter {
    pub(crate) fn capture(interpreter: &Path) -> Result<Self, Error> {
        let path = std::fs::canonicalize(interpreter).map_err(|_| Error("INTERPRETER_IO"))?;
        let mut image = python_location::open_regular(&path, Error("INTERPRETER_IO"))?;
        let digest = digest_image(&mut image)?;
        if python_location::interpreter_digest()? != digest {
            return Err(Error("UNREVIEWED_INTERPRETER"));
        }
        let location = Location::select(&path)?;
        let mismatch = Error("INTERPRETER_LOCATION_MISMATCH");
        if location.executable != path {
            return Err(mismatch);
        }
        let relocated_tree = location.verify_import_tree()?;
        if relocated_tree.is_some() {
            // Don't pair the tree with a superseded image if the selected
            // executable was replaced while we were measuring. This check
            // is not a filesystem snapshot; the launcher provisions a stable
            // tree and the launch gate still independently verifies it.
            let opened = image.metadata().map_err(|_| Error("INTERPRETER_IO"))?;
            let selected = std::fs::symlink_metadata(&path).map_err(|_| mismatch)?;
            if (opened.dev(), opened.ino()) != (selected.dev(), selected.ino()) {
                return Err(mismatch);
            }
        }
        Ok(Self {
            path,
            digest,
            relocated_tree,
        })
    }
    pub(crate) fn digest(&self) -> &str {
        &self.digest
    }

    /// A trusted deployment launcher can consume this capture and bind the
    /// pin parts to its fresh registration in the exact deployment and worker
    /// incarnation. No fixed-path observation can supply the pair.
    #[allow(dead_code)]
    pub(crate) fn into_relocated_observation(self) -> Option<ObservedRelocatedRuntime> {
        self.relocated_tree.map(|tree| ObservedRelocatedRuntime {
            image_digest: self.digest,
            tree,
        })
    }
}

/// Startup oracle for physical fixed-lane probes, not an execution permit.
pub fn fixed_probe_interpreter(interpreter: &Path) -> Result<(PathBuf, Value), Error> {
    if !interpreter.is_absolute() {
        return Err(Error("INTERPRETER_LOCATION_MISMATCH"));
    }
    let location = Location::select(interpreter)?;
    if location.relocated() {
        return Err(Error("INTERPRETER_LOCATION_MISMATCH"));
    }
    checked_interpreter_file(
        &location.executable,
        &python_location::interpreter_digest()?,
    )?;
    let hello = location.hello()?;
    Ok((location.executable, hello))
}

pub(crate) fn digest_image(file: &mut File) -> Result<String, Error> {
    // Verify every byte of this same opened image without an image-sized heap
    // buffer. The extra byte retains the exact existing over-limit boundary.
    let mut bounded = file.take(IMAGE_CAP + 1);
    let mut digest = identity::BlobHasher::default();
    let mut buffer = [0u8; 65536];
    loop {
        let count = match bounded.read(&mut buffer) {
            Ok(0) => break,
            Ok(count) => count,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => return Err(Error("INTERPRETER_IO")),
        };
        digest.update(&buffer[..count])?;
    }
    let (digest, count) = digest.finish();
    if count > IMAGE_CAP {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(digest)
}

pub(crate) fn binding_value(binding: &Binding) -> Value {
    json!({"channel_id":binding.channel_id,"incarnation":binding.incarnation,
        "owner_generation":binding.owner_generation.to_string(),"run_id":binding.run_id,
        "attempt_id":binding.attempt_id,"segment_id":binding.segment_id,"task_path":binding.task_path})
}

/// Pure shape decoding; the caller must supply independent channel authority.
pub fn parse_binding(value: &Value, limits: Limits) -> Result<Binding, Error> {
    exact_fields(
        value.as_object().ok_or(Error("INVALID_CHANNEL_BINDING"))?,
        &[
            "channel_id",
            "incarnation",
            "owner_generation",
            "run_id",
            "attempt_id",
            "segment_id",
            "task_path",
        ],
    )?;
    let text = |name: &str| {
        value[name]
            .as_str()
            .map(str::to_owned)
            .ok_or(Error("INVALID_CHANNEL_BINDING"))
    };
    let binding = Binding {
        channel_id: text("channel_id")?,
        incarnation: text("incarnation")?,
        owner_generation: worker::unsigned(&text("owner_generation")?)?,
        run_id: text("run_id")?,
        attempt_id: text("attempt_id")?,
        segment_id: text("segment_id")?,
        task_path: text("task_path")?,
    };
    binding.validate(limits)?;
    Ok(binding)
}

/// The embedded worker fixes its frame and traffic caps. It has no frame-wait
/// timer: the parent's task, owner and invocation deadlines bound the exchange,
/// so `handshake_timeout_ms` stays a parent-side bound and is not pinned here.
pub(crate) fn validate_profile(profile: &OperationalProfile) -> Result<(), Error> {
    if profile.limit("ipc_frame_bytes")? != 16384 || profile.limit("ipc_total_bytes")? != 65536 {
        return Err(Error("UNSUPPORTED_PROFILE"));
    }
    Ok(())
}

/// Capture the explicitly selected prepared interpreter and embedded bootstrap
/// bytes. No interpreter acquisition, site initialization or task import occurs.
pub fn request(
    interpreter: &Path,
    cwd: &Path,
    binding: &Binding,
    profile: &OperationalProfile,
) -> Result<Value, Error> {
    binding.validate(profile.limits)?;
    validate_profile(profile)?;
    request_from_observation(
        &ObservedInterpreter::capture(interpreter)?,
        cwd,
        binding,
        profile,
    )
}

fn request_from_observation(
    image: &ObservedInterpreter,
    cwd: &Path,
    binding: &Binding,
    profile: &OperationalProfile,
) -> Result<Value, Error> {
    binding.validate(profile.limits)?;
    validate_profile(profile)?;
    let digest = &image.digest;
    let interpreter = &image.path;
    let request = json!({"argv":[interpreter.to_str().ok_or(Error("INVALID_ARGV_REQUEST"))?,"-I","-S","-c","@rustflow:python-worker/1"],
        "cwd":cwd.to_str().ok_or(Error("INVALID_ARGV_REQUEST"))?,"environment":{},
        "bootstrap":{"interpreter_digest":digest,"source_digest":identity::blob_digest(SOURCE.as_bytes()),
            "binding":binding_value(binding),"profile_id":profile.profile_id}});
    crate::supervisor::validate_request(&request)?;
    Ok(request)
}

pub fn task_request(
    interpreter: &Path,
    cwd: &Path,
    binding: &Binding,
    profile: &OperationalProfile,
) -> Result<Value, Error> {
    binding.validate(profile.limits)?;
    validate_profile(profile)?;
    task_request_from_observation(
        ObservedInterpreter::capture(interpreter)?,
        cwd,
        binding,
        profile,
    )
}

pub(crate) fn task_request_from_observation(
    image: ObservedInterpreter,
    cwd: &Path,
    binding: &Binding,
    profile: &OperationalProfile,
) -> Result<Value, Error> {
    let mut value = request_from_observation(&image, cwd, binding, profile)?;
    value["bootstrap"]["task_mode"] = "LITERAL_FRESH_V1".into();
    crate::supervisor::validate_request(&value)?;
    Ok(value)
}

pub(crate) fn validate_request(request: &Value, limits: Limits) -> Result<(), Error> {
    let config = &request["bootstrap"];
    let builder = request["argv"][4] == "@rustflow:python-builder/1";
    let mut fields = vec![
        "interpreter_digest",
        "source_digest",
        "binding",
        "profile_id",
    ];
    if builder {
        fields.push("builder_inputs");
    }
    if config.get("task_mode").is_some() {
        if builder || config["task_mode"] != "LITERAL_FRESH_V1" {
            return Err(Error("INVALID_BOOTSTRAP"));
        }
        fields.push("task_mode");
    }
    if let Some(stages) = config.get("output_stages") {
        if config["task_mode"] != "LITERAL_FRESH_V1"
            || stages.as_object().is_none_or(|values| {
                values.is_empty()
                    || values.len() > 1024
                    || values.values().any(|value| {
                        value
                            .as_str()
                            .is_none_or(|s| !Path::new(s).is_absolute() || s.contains('\0'))
                    })
            })
            || flow_model::process_limits::file_size_limit(request)?.is_none_or(|n| n == 0)
        {
            return Err(Error("INVALID_BOOTSTRAP"));
        }
        fields.push("output_stages");
    } else if request.get("file_size_limit_bytes").is_some() {
        return Err(Error("INVALID_BOOTSTRAP"));
    }
    exact_fields(
        config.as_object().ok_or(Error("INVALID_BOOTSTRAP"))?,
        &fields,
    )?;
    if builder {
        crate::python_builder::validate_inputs(&config["builder_inputs"])?;
    }
    parse_binding(&config["binding"], limits)?;
    let digest = config["interpreter_digest"]
        .as_str()
        .ok_or(Error("INVALID_BOOTSTRAP"))?;
    let interpreter: Value = serde_json::from_str(include_str!(
        "../../../contracts/python-bootstrap-interpreter.json"
    ))
    .map_err(|_| Error("INVALID_BOOTSTRAP"))?;
    if digest
        != format!(
            "sha256:{}",
            interpreter["interpreter_sha256"]
                .as_str()
                .ok_or(Error("INVALID_BOOTSTRAP"))?
        )
    {
        return Err(Error("UNREVIEWED_INTERPRETER"));
    }
    Location::from_request(request)?;
    if !digest.starts_with("sha256:")
        || digest.len() != 71
        || !digest[7..]
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        || config["source_digest"]
            != identity::blob_digest(if builder {
                crate::python_builder::SOURCE.as_bytes()
            } else {
                SOURCE.as_bytes()
            })
        || request["environment"] != json!({})
    {
        return Err(Error("INVALID_BOOTSTRAP"));
    }
    let argv = request["argv"]
        .as_array()
        .ok_or(Error("INVALID_BOOTSTRAP"))?;
    if argv.len() != 5
        || argv[1] != "-I"
        || argv[2] != "-S"
        || argv[3] != "-c"
        || argv[4]
            != if builder {
                "@rustflow:python-builder/1"
            } else {
                "@rustflow:python-worker/1"
            }
    {
        return Err(Error("INVALID_BOOTSTRAP"));
    }
    Ok(())
}

/// Return the same opened image whose digest was captured before admission.
/// The native gate execs this file by descriptor, closing the pathname race.
pub(crate) fn interpreter_image(request: &Value) -> Result<(File, Location), Error> {
    let location = Location::from_request(request)?;
    let expected = &request["bootstrap"]["interpreter_digest"];
    reviewed_interpreter_image(location, expected)
}

pub(crate) fn reviewed_interpreter_image(
    location: Location,
    expected: &Value,
) -> Result<(File, Location), Error> {
    if *expected != python_location::interpreter_digest()? {
        return Err(Error("UNREVIEWED_INTERPRETER"));
    }
    let image = checked_interpreter_file(&location.executable, expected)?;
    location.verify_import_tree()?;
    Ok((image, location))
}

fn checked_interpreter_file(path: &Path, expected: &Value) -> Result<File, Error> {
    let mut image = python_location::open_regular(path, Error("INTERPRETER_IO"))?;
    if *expected != digest_image(&mut image)? {
        return Err(Error("INTERPRETER_IDENTITY_MISMATCH"));
    }
    Ok(image)
}

pub(crate) fn envelope(
    binding: &Binding,
    kind: &str,
    fields: Value,
    sequence: u64,
    limits: Limits,
) -> Result<Value, Error> {
    let value = frame(binding, kind, fields, sequence, limits)?;
    Ok(worker::validate(value, binding, Sender::Parent, sequence, limits)?.envelope)
}

pub(crate) fn frame(
    binding: &Binding,
    kind: &str,
    fields: Value,
    sequence: u64,
    limits: Limits,
) -> Result<Value, Error> {
    let mut value = binding_value(binding);
    let object = value
        .as_object_mut()
        .ok_or(Error("INVALID_CHANNEL_BINDING"))?;
    object.extend(
        json!({"major":1,"minor":0,"type":kind,"sequence":sequence.to_string(),
        "message_id":worker::message_id(&binding.channel_id,Sender::Parent,sequence,limits)?,
        "payload":{"tag":"map","entries":fields}})
        .as_object()
        .ok_or(Error("INVALID_FRAME"))?
        .clone(),
    );
    Ok(value)
}

/// Negotiated bootstrap, never a task execution permit. The only outgoing
/// operation after ACCEPT in this candidate is a typed SHUTDOWN request.
pub struct BootstrapSession {
    stream: UnixStream,
    binding: Binding,
    budget: Budget,
    build_id: String,
    deadline: Instant,
    process: Value,
    remaining: usize,
}

pub(crate) fn write_until(
    stream: &mut UnixStream,
    mut bytes: &[u8],
    deadline: Instant,
) -> Result<(), Error> {
    while !bytes.is_empty() {
        let left = deadline
            .checked_duration_since(Instant::now())
            .filter(|d| !d.is_zero())
            .ok_or(Error("IPC_DEADLINE"))?;
        stream
            .set_write_timeout(Some(left))
            .map_err(|_| Error("IPC_IO"))?;
        match stream.write(bytes) {
            Ok(0) => return Err(Error("IPC_IO")),
            Ok(count) => bytes = &bytes[count..],
            Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                return Err(Error("IPC_DEADLINE"));
            }
            Err(_) => return Err(Error("IPC_IO")),
        }
    }
    if Instant::now() >= deadline {
        return Err(Error("IPC_DEADLINE"));
    }
    Ok(())
}

impl BootstrapSession {
    pub fn negotiate(gate: &mut GatedChild, profile: &OperationalProfile) -> Result<Self, Error> {
        let result = (|| {
            let (mut stream, config, deadline) = gate.bootstrap_channel()?;
            let mut budget = Budget::from_profile(profile)?;
            let mut remaining = budget.total_bytes;
            if config["profile_id"] != profile.profile_id {
                return Err(Error("PROFILE_CONFLICT"));
            }
            let binding = parse_binding(&config["binding"], budget.limits)?;
            let mut entropy = [0; 16];
            File::open("/dev/urandom")
                .and_then(|mut f| f.read_exact(&mut entropy))
                .map_err(|_| Error("ENTROPY_FAILED"))?;
            // 32 hex characters are also canonical unpadded base64url (24 bytes).
            // Challenge entropy is 128 bits, not a persisted credential or task input.
            let challenge = identity::hex(&entropy);
            let initial = json!({"binding":binding_value(&binding),"challenge":challenge,"profile_id":profile.profile_id});
            write_until(
                &mut stream,
                &ipc::encode_budgeted(&initial, budget, &mut remaining)?,
                deadline,
            )?;
            budget.timeout = budget.timeout.min(
                deadline
                    .checked_duration_since(Instant::now())
                    .filter(|d| !d.is_zero())
                    .ok_or(Error("IPC_DEADLINE"))?,
            );
            if remaining < 4 {
                return Err(Error("RESOURCE_LIMIT"));
            }
            let mut incoming = budget;
            incoming.total_bytes = remaining;
            let mut receiver = BoundReceiver::new(
                stream.try_clone().map_err(|_| Error("IPC_IO"))?,
                binding.clone(),
                Sender::Worker,
                incoming,
            )?;
            let hello = receiver.receive(0)?.envelope;
            remaining = remaining
                .checked_sub(receiver.counters().bytes_read())
                .ok_or(Error("RESOURCE_LIMIT"))?;
            let build_id = identity::blob_digest(SOURCE.as_bytes());
            if hello["type"] != "HELLO"
                || hello["payload"]["entries"]
                    != json!({
            "worker_build_id":{"tag":"text","value":build_id},"sdk_version":{"tag":"text","value":"0.0.0"},
            "supported_minor_versions":{"tag":"list","items":[{"tag":"int","decimal":"0"}]},
            "capabilities":{"tag":"list","items":[{"tag":"text","value":CAPABILITY}]},
            "challenge_response":{"tag":"bytes","base64url":challenge}})
            {
                return Err(Error("BOOTSTRAP_HELLO_MISMATCH"));
            }
            let accept = envelope(
                &binding,
                "ACCEPT",
                json!({"selected_minor":{"tag":"int","decimal":"0"},
            "capabilities":{"tag":"list","items":[{"tag":"text","value":CAPABILITY}]},
            "profile_id":{"tag":"text","value":profile.profile_id}}),
                0,
                budget.limits,
            )?;
            write_until(
                &mut stream,
                &ipc::encode_budgeted(&accept, budget, &mut remaining)?,
                deadline,
            )?;
            Ok(Self {
                stream,
                binding,
                budget,
                build_id,
                deadline,
                process: gate.process().clone(),
                remaining,
            })
        })();
        result.map_err(|error| gate.abort_error(error))
    }

    pub fn build_id(&self) -> &str {
        &self.build_id
    }

    pub fn shutdown(mut self, gate: &mut GatedChild) -> Result<(), Error> {
        if gate.process() != &self.process {
            return Err(Error("CHANNEL_BINDING_MISMATCH"));
        }
        let result = (|| {
            let shutdown = envelope(
                &self.binding,
                "SHUTDOWN",
                json!({"reason":{"tag":"text","value":"bootstrap probe complete"}}),
                1,
                self.budget.limits,
            )?;
            write_until(
                &mut self.stream,
                &ipc::encode_budgeted(&shutdown, self.budget, &mut self.remaining)?,
                self.deadline,
            )
        })();
        result.map_err(|error| gate.abort_error(error))
    }
}

#[cfg(test)]
#[path = "image_verification_tests.rs"]
mod image_tests;

#[cfg(test)]
#[path = "dispatch_image_observation_tests.rs"]
mod observation_tests;
