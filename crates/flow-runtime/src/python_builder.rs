//! I03 trusted authoring bridge. Builder outputs remain non-authoritative proposals.
use crate::{
    ipc, python_worker,
    sdk_bundle::AUTHORING_SOURCE,
    supervisor::{GatedChild, ObservedExit},
};
use flow_model::{
    Error, Limits, environment, identity, json, profile::OperationalProfile, source,
    value::exact_fields, worker::Binding,
};
use flow_store::{CompileAuthorization, LaunchIntent, Store};
use serde_json::{Value, json as object};
use std::{
    fs::File,
    io::{self, Read, Write},
    os::unix::net::UnixStream,
    path::Path,
    thread,
    time::{Duration, Instant},
};

pub const SOURCE: &str = concat!(
    include_str!("../../../python/rustflow_worker/sdk_handle.py"),
    "\n",
    include_str!("../../../python/rustflow_worker/values.py"),
    "\n",
    include_str!("../../../python/rustflow_worker/framing.py"),
    "\n",
    include_str!("../../../python/rustflow_worker/builder.py")
);
const MODULE: &str = "rustflow_captured";
fn builtin_dependencies(profile: &OperationalProfile) -> Result<Value, Error> {
    let package = crate::sdk_bundle::SdkPackage::shipped(profile)?;
    let dependencies = object!([
        {"path":"builtin:rustflow_worker/bootstrap.py","digest":identity::blob_digest(python_worker::SOURCE.as_bytes()),"size_bytes":python_worker::SOURCE.len().to_string(),"role":"TRUSTED_BOOTSTRAP"},
        {"path":"builtin:rustflow_worker/builder.py","digest":identity::blob_digest(SOURCE.as_bytes()),"size_bytes":SOURCE.len().to_string(),"role":"TRUSTED_BOOTSTRAP"},
        {"path":"builtin:flow_sdk/authoring.py","digest":identity::blob_digest(AUTHORING_SOURCE.as_bytes()),"size_bytes":AUTHORING_SOURCE.len().to_string(),"role":"TRUSTED_BOOTSTRAP"},
        {"path":"builtin:flow_sdk/bundle-v1","digest":package.description()["sha256"],"size_bytes":package.bytes().len().to_string(),"role":"TRUSTED_BOOTSTRAP"},
        {"path":"builtin:flow_sdk/bundle-budget-v1","digest":identity::blob_digest(crate::sdk_bundle::BUDGET_SOURCE.as_bytes()),"size_bytes":crate::sdk_bundle::BUDGET_SOURCE.len().to_string(),"role":"TRUSTED_BOOTSTRAP"},
        {"path":"builtin:rustflow_worker/task.py","digest":identity::blob_digest(python_worker::TASK_SOURCE.as_bytes()),"size_bytes":python_worker::TASK_SOURCE.len().to_string(),"role":"TRUSTED_BOOTSTRAP"}
    ]);
    // Provider selection is resolved after Python authoring. Its implementation
    // fingerprint binds the selected artifact and executor in task code_ids;
    // unrelated catalogue entries are not base-environment dependencies.
    Ok(dependencies)
}
fn dependencies_for_source(profile: &OperationalProfile, source: &str) -> Result<Value, Error> {
    let mut dependencies = builtin_dependencies(profile)?;
    if let Some(project) = flow_model::prepared_project::parse(source, profile.limits)? {
        if let Some(semantic) =
            flow_model::prepared_identity::layout_environment(source, profile.limits)?
        {
            let bytes = identity::canonical(&semantic, profile.limits)?;
            dependencies.as_array_mut().ok_or(Error("INVALID_RECORD"))?.push(object!({
                "path":"prepared:semantic-module-layout-v2", "digest":identity::blob_digest(&bytes),
                "size_bytes":bytes.len().to_string(), "role":"PREPARED_PYTHON_SEMANTIC_CLOSURE_V2"
            }));
            return Ok(dependencies);
        }
        dependencies
            .as_array_mut()
            .ok_or(Error("INVALID_RECORD"))?
            .extend(
                flow_model::prepared_project::dependencies(&project)?
                    .as_array()
                    .ok_or(Error("INVALID_RECORD"))?
                    .iter()
                    .cloned(),
            );
    }
    Ok(dependencies)
}

pub fn environment_for_source(
    interpreter: &Path,
    profile: &OperationalProfile,
    source: &str,
) -> Result<Value, Error> {
    let mut record = environment_record(interpreter, profile)?;
    record["payload"]["dependency_files"] = dependencies_for_source(profile, source)?;
    if let Some(project) = flow_model::prepared_project::parse(source, profile.limits)? {
        let selected = contract()?;
        let mut expected = object!({"implementation":selected["implementation"], "version":selected["version"], "abi":selected["abi"]});
        if project["schema_version"] == 2 {
            expected["platform"] = "linux-x86_64".into();
        }
        if project["python"] != expected {
            return Err(Error("PREPARED_INTERPRETER_MISMATCH"));
        }
        let semantic = flow_model::prepared_identity::layout_environment(source, profile.limits)?;
        let digest = identity::blob_digest(&identity::canonical(
            semantic.as_ref().unwrap_or(&project),
            Limits {
                bytes: flow_model::prepared_project::MAX_BYTES,
                ..profile.limits
            },
        )?);
        let key = if semantic.is_some() {
            "prepared_module_layout_v2_digest"
        } else {
            "prepared_project_digest"
        };
        record["payload"]["preparation"] =
            object!({"tag":"map","entries":{key:{"tag":"text","value":digest}}});
    }
    record["record_id"] =
        identity::content_id("environment", &record["payload"], profile.limits)?.into();
    environment::validate(&record, profile.limits)?;
    Ok(record)
}
fn contract() -> Result<Value, Error> {
    serde_json::from_str(include_str!(
        "../../../contracts/python-builder-interpreter.json"
    ))
    .map_err(|_| Error("INVALID_BUILDER_CONTRACT"))
}
fn interpreter_identity(contract: &Value, limits: Limits) -> Result<String, Error> {
    identity::content_id(
        "fingerprint",
        &object!({"implementation":contract["implementation"],"version":contract["version"],
        "abi":contract["abi"],"interpreter_digest":contract["interpreter_digest"]}),
        limits,
    )
}
pub fn environment_record(
    interpreter: &Path,
    profile: &OperationalProfile,
) -> Result<Value, Error> {
    environment_from_observation(
        &python_worker::ObservedInterpreter::capture(interpreter)?,
        profile,
    )
}

pub(crate) fn environment_from_observation(
    image: &python_worker::ObservedInterpreter,
    profile: &OperationalProfile,
) -> Result<Value, Error> {
    let digest = image.digest();
    let contract = contract()?;
    if contract["interpreter_digest"] != digest {
        return Err(Error("UNREVIEWED_INTERPRETER"));
    }
    let payload = object!({"interpreter_identity":interpreter_identity(&contract,profile.limits)?,"interpreter_digest":contract["interpreter_digest"],
        "abi":contract["abi"],"platform_profile_id":profile.profile_id,
        "dependency_files":builtin_dependencies(profile)?,
        "editable_source_ids":[],"relevant_context_fields":[],"preparation":{"tag":"map","entries":{}},"closure_status":"OPAQUE_NONCACHEABLE"});
    let record = object!({"schema_version":1,"record_type":"environment","record_id":identity::content_id("environment",&payload,profile.limits)?,"payload":payload});
    environment::validate(&record, profile.limits)?;
    Ok(record)
}
pub(crate) fn validate_inputs(inputs: &Value) -> Result<(), Error> {
    exact_fields(
        inputs.as_object().ok_or(Error("INVALID_BUILDER_INPUT"))?,
        &["source_id", "environment_id", "approval_id", "policy_id"],
    )?;
    for (field, domain) in [
        ("source_id", "source_snapshot"),
        ("environment_id", "environment"),
        ("policy_id", "policy"),
    ] {
        if !inputs[field]
            .as_str()
            .and_then(|s| s.strip_prefix(&format!("{domain}:sha256:")))
            .is_some_and(|s| {
                s.len() == 64
                    && s.bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
        {
            return Err(Error("INVALID_BUILDER_INPUT"));
        }
    }
    if !inputs["approval_id"]
        .as_str()
        .is_some_and(|s| identity::is_event_id("approval", s))
    {
        return Err(Error("INVALID_BUILDER_INPUT"));
    }
    Ok(())
}
pub fn request(
    interpreter: &Path,
    cwd: &Path,
    binding: &Binding,
    profile: &OperationalProfile,
    inputs: &Value,
) -> Result<Value, Error> {
    validate_inputs(inputs)?;
    let mut request = python_worker::request(interpreter, cwd, binding, profile)?;
    request["argv"][4] = "@rustflow:python-builder/1".into();
    request["bootstrap"]["source_digest"] = identity::blob_digest(SOURCE.as_bytes()).into();
    request["bootstrap"]["builder_inputs"] = inputs.clone();
    crate::supervisor::validate_request(&request)?;
    Ok(request)
}

pub struct BuilderSession {
    gate: GatedChild,
    stream: UnixStream,
    config: Value,
    deadline: Instant,
    limits: Limits,
    budget: ipc::Budget,
    remaining: usize,
    provider_resources: Value,
}

pub struct BuilderFailure {
    error: Error,
    diagnostic: Option<Value>,
    rejection: Option<Box<ObservedBuilderRejection>>,
}

struct ObservedBuilderRejection {
    observed: ObservedExit,
    origin: &'static str,
    module_captures: Vec<source::CapturedSource>,
    cycle_evidence: Option<flow_core::cycle_diagnostic::NativeCycleEvidence>,
}

#[derive(Default)]
struct PendingBuilderRejection {
    origin: Option<&'static str>,
    module_captures: Vec<source::CapturedSource>,
    cycle_evidence: Option<flow_core::cycle_diagnostic::NativeCycleEvidence>,
}

impl BuilderFailure {
    pub fn error(&self) -> Error {
        self.error
    }

    pub fn diagnostic(&self) -> Option<&Value> {
        self.diagnostic.as_ref()
    }

    /// Only a qualified validation response followed by normal, fully observed
    /// termination can retire a SOURCE. Forced cleanup alone is not this proof.
    pub fn reject_source(
        self,
        store: &mut Store<'_>,
        launch: &LaunchIntent,
        command: &Value,
        profile: &OperationalProfile,
    ) -> Result<Value, Error> {
        let Some(rejection) = self.rejection else {
            return Err(self.error);
        };
        let mut report = if let Some(diagnostic) = self.diagnostic {
            flow_core::authoring_diagnostic::bind_display_path(
                diagnostic,
                command["arguments"]["source"]
                    .as_str()
                    .ok_or(Error("INVALID_ARGUMENTS"))?,
                command["command_id"]
                    .as_str()
                    .ok_or(Error("INVALID_COMMAND_INTENT"))?,
                if command["operation"] == "run_source" {
                    "run"
                } else {
                    "compile"
                },
                profile,
            )?
        } else {
            object!({"code":self.error.0,"source_spans":[],"cause_codes":[]})
        };
        let evidence = if report
            .get("details")
            .is_some_and(|details| details["diagnostic_status"] == "AVAILABLE")
        {
            match rejection
                .cycle_evidence
                .map(|proof| proof.bind_report(&report, profile))
                .transpose()
            {
                Ok(evidence) => evidence,
                // The native display path also spends the evidence's existing
                // query allowance. Losing that optional attachment never changes
                // the essential native error or installs a partial proof.
                Err(Error("RESOURCE_LIMIT")) => {
                    report = object!({"code":self.error.0,"source_spans":[],"cause_codes":["DIAGNOSTIC_RESOURCE_LIMIT"]});
                    None
                }
                Err(error) => return Err(error),
            }
        } else {
            None
        };
        let mut stopped = rejection.observed.commit(store, launch)?;
        // Provenance captures are separate immutable phases, not graph success.
        // Interruption may leave a capture, but cannot authorize a construction.
        for capture in rejection.module_captures.into_iter().filter(|_| {
            report["source_spans"]
                .as_array()
                .is_some_and(|spans| !spans.is_empty())
        }) {
            let intent = crate::python::event("command")?;
            let mut prepared = store.prepare_source_capture(&store.stamp(), &intent, capture)?;
            prepared.install()?;
            prepared.commit()?;
        }
        store.reject_source_builder_with_cycle(
            command["command_id"]
                .as_str()
                .ok_or(Error("INVALID_COMMAND_INTENT"))?,
            rejection.origin,
            report,
            stopped["receipt"].take(),
            evidence,
        )
    }
}
/// Fixed builder refusals that may replace an anonymous closed channel. The
/// builder writes one such line only for these SDK-loader codes; every other
/// failure keeps the transport code and its bytes are never surfaced.
const SURFACED_BUILDER_FAILURES: [&str; 3] = [
    "UNDECLARED_SDK_MODULE",
    "UNDECLARED_SDK_IMPORT",
    "AMBIENT_SDK_IMPORT",
];
const SURFACED_EXIT_GRACE: Duration = Duration::from_secs(1);

/// After the builder closes its channel, briefly observe its exit. A builder
/// that exited 125 with a final fixed `BUILDER_FAILED CODE` line reports that
/// code; any other outcome keeps the original transport error.
fn surfaced_exit(gate: &mut GatedChild, error: Error, deadline: Instant) -> Error {
    if error != Error("IPC_TRUNCATED") {
        return error;
    }
    let bound = deadline.min(Instant::now() + SURFACED_EXIT_GRACE);
    let Ok(observed) = gate.observe_exit_until(bound) else {
        return error;
    };
    if observed.exit_code() != Some(125) {
        return error;
    }
    surfaced_failure(observed.logs()).unwrap_or(error)
}

fn surfaced_failure(logs: &[u8]) -> Option<Error> {
    let line = logs.strip_suffix(b"\n")?;
    let line = line.rsplit(|byte| *byte == b'\n').next()?;
    let code = line.strip_prefix(b"BUILDER_FAILED ")?;
    SURFACED_BUILDER_FAILURES
        .iter()
        .find(|known| known.as_bytes() == code)
        .map(|known| Error(known))
}

impl BuilderSession {
    pub fn with_provider_resources(mut self, resources: &Value) -> Result<Self, Error> {
        crate::provider_registry::validate_resources(resources, self.limits)?;
        self.provider_resources = resources.clone();
        Ok(self)
    }
    pub fn connect(mut gate: GatedChild, profile: &OperationalProfile) -> Result<Self, Error> {
        let prepared = (|| {
            let (stream, config, deadline) = gate.bootstrap_channel()?;
            if config["source_digest"] != identity::blob_digest(SOURCE.as_bytes())
                || config["profile_id"] != profile.profile_id
            {
                return Err(Error("INVALID_BUILDER_INPUT"));
            }
            validate_inputs(&config["builder_inputs"])?;
            python_worker::parse_binding(&config["binding"], profile.limits)?;
            stream.set_nonblocking(true).map_err(|_| Error("IPC_IO"))?;
            Ok((
                stream,
                config,
                deadline,
                ipc::Budget::from_profile(profile)?,
            ))
        })();
        let (stream, config, deadline, budget) = match prepared {
            Ok(value) => value,
            Err(error) => return Err(gate.abort_error(error)),
        };
        let mut session = Self {
            gate,
            stream,
            config,
            deadline,
            limits: profile.limits,
            budget,
            remaining: budget.total_bytes,
            provider_resources: object!([]),
        };
        if let Err(error) = session.handshake() {
            let error = surfaced_exit(&mut session.gate, error, session.deadline);
            return Err(session.gate.abort_error(error));
        }
        Ok(session)
    }

    fn handshake(&mut self) -> Result<(), Error> {
        let mut entropy = [0; 16];
        File::open("/dev/urandom")
            .and_then(|mut f| f.read_exact(&mut entropy))
            .map_err(|_| Error("ENTROPY_FAILED"))?;
        let challenge = identity::hex(&entropy);
        self.send(&object!({"major":1,"challenge":challenge,"binding":self.config["binding"]}))?;
        let hello = self.receive()?;
        let expected = contract()?;
        let location = self.gate.python_location()?;
        if hello
            != object!({"major":1,"kind":"BUILDER_HELLO","binding":self.config["binding"],"challenge_response":challenge,
                "source_digest":identity::blob_digest(SOURCE.as_bytes()),"implementation":expected["implementation"],"version":expected["version"],"abi":expected["abi"],
                "prefix":location["prefix"],"exec_prefix":location["exec_prefix"],"paths":location["paths"]})
        {
            return Err(Error("BUILDER_HELLO_MISMATCH"));
        }
        Ok(())
    }
    pub fn process(&self) -> &Value {
        self.gate.process()
    }
    pub fn launcher_pid(&self) -> u32 {
        self.gate.launcher_pid()
    }
    fn tick(&mut self) -> Result<(), Error> {
        self.gate.check_invocation_deadline()?;
        if Instant::now() >= self.deadline {
            return Err(Error("BUILDER_DEADLINE"));
        }
        self.gate.pump_logs()
    }
    fn write_all(&mut self, mut bytes: &[u8]) -> Result<(), Error> {
        while !bytes.is_empty() {
            self.tick()?;
            match self.stream.write(bytes) {
                Ok(0) => return Err(Error("IPC_IO")),
                Ok(n) => bytes = &bytes[n..],
                Err(e) if e.kind() == io::ErrorKind::Interrupted => (),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(2))
                }
                Err(_) => return Err(Error("IPC_IO")),
            }
        }
        self.tick()
    }
    fn exact(&mut self, mut bytes: &mut [u8]) -> Result<(), Error> {
        while !bytes.is_empty() {
            self.tick()?;
            match self.stream.read(bytes) {
                Ok(0) => return Err(Error("IPC_TRUNCATED")),
                Ok(n) => bytes = &mut bytes[n..],
                Err(e) if e.kind() == io::ErrorKind::Interrupted => (),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(2))
                }
                Err(_) => return Err(Error("IPC_IO")),
            }
        }
        self.tick()
    }
    fn send(&mut self, value: &Value) -> Result<(), Error> {
        let frame = ipc::encode_budgeted(value, self.budget, &mut self.remaining)?;
        self.write_all(&frame)
    }
    fn receive(&mut self) -> Result<Value, Error> {
        self.remaining = self
            .remaining
            .checked_sub(4)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let mut header = [0; 4];
        self.exact(&mut header)?;
        let length = u32::from_be_bytes(header) as usize;
        ipc::admit_payload(length, self.budget, &mut self.remaining)?;
        let mut raw = Vec::new();
        raw.try_reserve_exact(length)
            .map_err(|_| Error("RESOURCE_LIMIT"))?;
        raw.resize(length, 0);
        self.exact(&mut raw)?;
        json::parse(&raw, self.limits)
    }

    pub fn compile(
        mut self,
        authorization: CompileAuthorization<'_, '_>,
        scope: &Value,
        policy_id: &str,
        profile: &OperationalProfile,
    ) -> Result<BuilderOutput, BuilderFailure> {
        let mut diagnostic = None;
        let mut pending_rejection = PendingBuilderRejection::default();
        match self.compile_inner(
            authorization,
            scope,
            policy_id,
            profile,
            &mut diagnostic,
            &mut pending_rejection,
        ) {
            Ok(output) => Ok(output),
            Err(error) => {
                if let Some(origin) = pending_rejection.origin {
                    match self.gate.observe_exit_until(self.deadline) {
                        Ok(observed) if observed.successful() => {
                            return Err(BuilderFailure {
                                error,
                                diagnostic,
                                rejection: Some(Box::new(ObservedBuilderRejection {
                                    observed,
                                    origin,
                                    module_captures: pending_rejection.module_captures,
                                    cycle_evidence: pending_rejection.cycle_evidence,
                                })),
                            });
                        }
                        Ok(_) => {
                            return Err(BuilderFailure {
                                error: Error("BUILDER_EXIT_FAILED"),
                                diagnostic: None,
                                rejection: None,
                            });
                        }
                        Err(error) => {
                            return Err(BuilderFailure {
                                error: self.gate.abort_error(error),
                                diagnostic: None,
                                rejection: None,
                            });
                        }
                    }
                }
                let error = surfaced_exit(&mut self.gate, error, self.deadline);
                let stopped = self.gate.abort_error(error);
                if stopped != error {
                    diagnostic = None;
                }
                Err(BuilderFailure {
                    error: stopped,
                    diagnostic,
                    rejection: None,
                })
            }
        }
    }

    fn compile_inner(
        &mut self,
        authorization: CompileAuthorization<'_, '_>,
        scope: &Value,
        policy_id: &str,
        profile: &OperationalProfile,
        diagnostic: &mut Option<Value>,
        pending_rejection: &mut PendingBuilderRejection,
    ) -> Result<BuilderOutput, Error> {
        self.deadline = self.deadline.min(authorization.deadline()?);
        if self.config["builder_inputs"]["approval_id"] != authorization.approval_id() {
            return Err(Error("APPROVAL_SUBJECT_MISMATCH"));
        }
        if self.config["builder_inputs"]["policy_id"] != policy_id {
            return Err(Error("BUILDER_BINDING_MISMATCH"));
        }
        let inputs = authorization.prepare_inputs(scope)?;
        if inputs.sources().len() != 1 {
            return Err(Error("UNSUPPORTED_BUILDER_INPUT"));
        }
        let capture = &inputs.sources()[0];
        let env = inputs.environment();
        let expected = contract()?;
        if capture.record()["record_id"] != self.config["builder_inputs"]["source_id"]
            || env["record_id"] != self.config["builder_inputs"]["environment_id"]
            || capture.record()["payload"]["language"] != "python"
        {
            return Err(Error("BUILDER_BINDING_MISMATCH"));
        }
        environment::match_selection(
            env,
            &environment::Selection {
                interpreter_identity: &interpreter_identity(&expected, profile.limits)?,
                interpreter_digest: expected["interpreter_digest"]
                    .as_str()
                    .ok_or(Error("INVALID_BUILDER_CONTRACT"))?,
                abi: expected["abi"]
                    .as_str()
                    .ok_or(Error("INVALID_BUILDER_CONTRACT"))?,
                profile_id: &profile.profile_id,
            },
            profile.limits,
        )?;
        if env["payload"]["closure_status"] != "OPAQUE_NONCACHEABLE" {
            return Err(Error("UNSUPPORTED_ENVIRONMENT_CLOSURE"));
        }
        let source =
            std::str::from_utf8(capture.bytes()).map_err(|_| Error("INVALID_SOURCE_ENCODING"))?;
        if env["payload"]["dependency_files"] != dependencies_for_source(profile, source)? {
            return Err(Error("BUILDER_BINDING_MISMATCH"));
        }
        let resources = object!({"workers":"1","cpu_units":"1","memory_bytes":profile.limit("memory_reservation_bytes")?.to_string(),
            "staging_bytes":"0","log_bytes":profile.limit("log_memory_bytes")?.to_string(),"external":{}});
        let prepared = flow_model::prepared_project::is_prepared(source);
        let outgoing = if prepared { 3 } else { 1 };
        let native_count = env["payload"]["dependency_files"]
            .as_array()
            .ok_or(Error("INVALID_RECORD"))?
            .iter()
            .filter(|item| item["role"] == "PREPARED_NATIVE_EXTENSION")
            .count();
        let outgoing = outgoing + native_count;
        let candidate_slot = crate::candidate_slot::CandidateSlot::new(profile, outgoing)?;
        let mut grant = object!({"major":1,"kind":"BUILD","binding":self.config["binding"],"source_id":capture.record()["record_id"],
            "capture_policy_id":capture.record()["payload"]["capture_policy_id"],
            "source_work":profile.limit("parser_work")?.to_string(),
            "source_bytes":profile.limit("source_bytes")?.to_string(),
            "candidate_slot":candidate_slot.as_ref().map(|slot|slot.description()),
            "authoring_budget":{"schema_version":1,"graph_nodes":profile.limit("graph_nodes")?.to_string(),"graph_edges":profile.limit("graph_edges")?.to_string()},
            "blueprint_budget":{"depth":profile.limit("blueprint_depth")?.to_string(),"work":profile.limit("blueprint_work")?.to_string()},
            "source_digest":capture.record()["payload"]["original_digest"],
            "environment_id":env["record_id"],"context":{"module_name":MODULE,"source_id":capture.record()["record_id"],
                "environment_id":env["record_id"],"interpreter_identity":env["payload"]["interpreter_identity"],"policy_id":policy_id,"resources":resources}});
        if !prepared {
            grant["source_utf8"] = Value::from(source);
        }
        let package = crate::sdk_bundle::SdkPackage::shipped(profile)?
            .with_python_paths(self.gate.python_location()?["paths"].clone());
        let semantic_descriptor = flow_model::prepared_identity::derive(
            source,
            &env["payload"]["interpreter_identity"],
            profile.limits,
        )?;
        if let Some(descriptor) = &semantic_descriptor {
            grant["semantic_descriptor"] = descriptor.clone();
        }
        crate::source_handle::admit_payloads(
            source,
            if prepared {
                3 + usize::from(candidate_slot.is_some())
            } else {
                1 + usize::from(candidate_slot.is_some())
            },
            profile,
        )?;
        let file = package.sealed_file()?;
        self.tick()?;
        // Package and source are still withheld until the fresh authorization.
        let registry = authorization.authorize_registry(scope)?;
        self.send(&object!({"major":1,"kind":"SDK_BUNDLE_V1","binding":self.config["binding"],
            "source_id":capture.record()["record_id"],"environment_id":env["record_id"],"package":package.description()}))?;
        drop(package);
        self.remaining = self
            .remaining
            .checked_sub(1)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        loop {
            self.tick()?;
            match crate::sdk_bundle::send_descriptor(&self.stream, &file) {
                Ok(()) => break,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(2))
                }
                Err(_) => return Err(Error("SDK_HANDLE_IO")),
            }
        }
        self.tick()?;
        drop(file);
        let files = crate::source_handle::prepare_handles(&mut grant, prepared.then_some(source))?;
        let frame = prepare_grant(
            &grant,
            self.budget,
            &mut self.remaining,
            files.iter().flatten().count() + usize::from(candidate_slot.is_some()),
        )?;
        drop(grant);
        self.write_all(&frame)?;
        drop(frame);
        let mut send_handle = |file: &File| -> Result<(), Error> {
            loop {
                self.tick()?;
                match crate::sdk_bundle::send_descriptor(&self.stream, file) {
                    Ok(()) => return Ok(()),
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2))
                    }
                    Err(_) => return Err(Error("SOURCE_HANDLE_IO")),
                }
            }
        };
        for file in files.into_iter().flatten() {
            send_handle(&file)?;
        }
        if let Some(slot) = &candidate_slot {
            send_handle(slot.file())?;
        }
        let code = self.receive()?;
        exact_fields(
            code.as_object().ok_or(Error("INVALID_BUILDER_PROPOSAL"))?,
            &["major", "kind", "binding", "source_id", "descriptor"],
        )?;
        if code["major"] != 1
            || code["kind"] != "CODE_IDENTITY"
            || code["binding"] != self.config["binding"]
            || code["source_id"] != capture.record()["record_id"]
        {
            return Err(Error("BUILDER_BINDING_MISMATCH"));
        }
        let descriptor = &code["descriptor"];
        if let Some(expected) = &semantic_descriptor {
            if descriptor != expected {
                return Err(Error("BUILDER_BINDING_MISMATCH"));
            }
        } else {
            exact_fields(
                descriptor
                    .as_object()
                    .ok_or(Error("INVALID_BUILDER_PROPOSAL"))?,
                &["kind", "interpreter_identity", "ast_digest"],
            )?;
            if !matches!(
                descriptor["kind"].as_str(),
                Some("PYTHON_AST_V1" | "PYTHON_PREPARED_AST_V1" | "PYTHON_PREPARED_AST_V2")
            ) || descriptor["interpreter_identity"] != env["payload"]["interpreter_identity"]
                || !descriptor["ast_digest"]
                    .as_str()
                    .and_then(|s| s.strip_prefix("sha256:"))
                    .is_some_and(|s| {
                        s.len() == 64
                            && s.bytes()
                                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                    })
            {
                return Err(Error("BUILDER_BINDING_MISMATCH"));
            }
        }
        let implementation_id = identity::content_id("fingerprint", descriptor, profile.limits)?;
        let mut proposal = self.receive()?;
        if proposal["kind"] == "CANDIDATE_PAYLOAD_V1" {
            exact_fields(
                proposal
                    .as_object()
                    .ok_or(Error("INVALID_BUILDER_PROPOSAL"))?,
                &[
                    "major",
                    "kind",
                    "binding",
                    "source_id",
                    "environment_id",
                    "payload",
                ],
            )?;
            if proposal["major"] != 1
                || proposal["binding"] != self.config["binding"]
                || proposal["source_id"] != capture.record()["record_id"]
                || proposal["environment_id"] != env["record_id"]
            {
                return Err(Error("BUILDER_BINDING_MISMATCH"));
            }
            let mut payload = candidate_slot
                .ok_or(Error("INVALID_CANDIDATE_SLOT"))?
                .read(&proposal["payload"], || self.tick())?;
            let object = proposal
                .as_object_mut()
                .ok_or(Error("INVALID_BUILDER_PROPOSAL"))?;
            object.remove("payload");
            object.insert("kind".into(), "CANDIDATE".into());
            object.insert("definition".into(), payload["definition"].take());
            object.insert("source_map".into(), payload["source_map"].take());
        }
        if proposal["kind"] == "AUTHORING_REJECTED" {
            exact_fields(
                proposal
                    .as_object()
                    .ok_or(Error("INVALID_BUILDER_PROPOSAL"))?,
                &[
                    "major",
                    "kind",
                    "binding",
                    "source_id",
                    "environment_id",
                    "code",
                    "diagnostic",
                    "diagnostic_omitted",
                ],
            )?;
            if proposal["major"] != 1
                || proposal["binding"] != self.config["binding"]
                || proposal["source_id"] != capture.record()["record_id"]
                || proposal["environment_id"] != env["record_id"]
            {
                return Err(Error("BUILDER_BINDING_MISMATCH"));
            }
            let error = proposal["code"]
                .as_str()
                .and_then(flow_core::authoring_diagnostic::rejection_code)
                .ok_or(Error("INVALID_BUILDER_PROPOSAL"))?;
            flow_store::source_capture_budget(profile)?;
            let validated = flow_core::authoring_diagnostic::validate_prepared(
                error,
                &proposal["diagnostic"],
                &proposal["diagnostic_omitted"],
                capture,
                profile,
            );
            let (report, captures) = match validated {
                Ok(value) => value,
                Err(Error("RESOURCE_LIMIT")) => flow_core::authoring_diagnostic::validate_prepared(
                    error,
                    &Value::Null,
                    &object!(true),
                    capture,
                    profile,
                )?,
                Err(error) => return Err(error),
            };
            *diagnostic = report;
            pending_rejection.module_captures = captures;
            pending_rejection.origin = Some("AUTHORING_DECLARATION");
            return Err(error);
        }
        exact_fields(
            proposal
                .as_object()
                .ok_or(Error("INVALID_BUILDER_PROPOSAL"))?,
            &[
                "major",
                "kind",
                "binding",
                "source_id",
                "environment_id",
                "definition",
                "source_map",
            ],
        )?;
        if proposal["major"] != 1
            || proposal["kind"] != "CANDIDATE"
            || proposal["binding"] != self.config["binding"]
            || proposal["source_id"] != capture.record()["record_id"]
            || proposal["environment_id"] != env["record_id"]
        {
            return Err(Error("BUILDER_BINDING_MISMATCH"));
        }
        let mut candidate = flow_core::blueprint::bind(
            proposal["definition"].take(),
            source,
            capture.record()["record_id"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?,
            env["record_id"].as_str().ok_or(Error("INVALID_RECORD"))?,
            self.config["builder_inputs"]["approval_id"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?,
            profile,
        )?;
        let requests = candidate
            .as_object_mut()
            .ok_or(Error("INVALID_RECORD"))?
            .remove("configuration_requests")
            .unwrap_or_else(|| object!({}));
        let configuration_resolutions = flow_core::task_config::lower(
            &mut candidate,
            &requests,
            profile.limits,
            profile.limit("schema_work")?,
        )?;
        crate::provider_registry::bind_with_limits(
            &mut candidate,
            &env["record_id"],
            &self.provider_resources,
            profile.limits,
        )?;
        let mut modules = std::collections::BTreeSet::from([MODULE.to_owned()]);
        if let Some(project) = flow_model::prepared_project::parse(source, profile.limits)? {
            for module in project["modules"]
                .as_array()
                .ok_or(Error("INVALID_PREPARED_PROJECT"))?
            {
                modules.insert(
                    module["name"]
                        .as_str()
                        .ok_or(Error("INVALID_PREPARED_MODULE"))?
                        .to_owned(),
                );
            }
        }
        for task in candidate["tasks"]
            .as_array()
            .ok_or(Error("INVALID_RECORD"))?
        {
            if semantic_descriptor.is_some() {
                if task["implementation"]["kind"] != "python" {
                    return Err(Error("BUILDER_BINDING_MISMATCH"));
                }
                flow_model::prepared_identity::verify_callable(
                    descriptor,
                    &object!({
                        "module":task["implementation"]["module"],
                        "qualname":task["implementation"]["qualname"]
                    }),
                )?;
            }
            if task["implementation"]["kind"] == "python"
                && !task["implementation"]["module"]
                    .as_str()
                    .is_some_and(|name| modules.contains(name))
            {
                return Err(Error("BUILDER_BINDING_MISMATCH"));
            }
        }
        let normalization = flow_core::normalize::definition_detailed(
            candidate,
            &Value::String(implementation_id.clone()),
            &env["record_id"],
            policy_id,
            &resources,
            profile,
        );
        let mut mapping = object!({"schema_version":1,"record_type":"source_map","record_id":identity::content_id("source_map",&proposal["source_map"],profile.limits)?});
        mapping["payload"] = proposal["source_map"].take();
        let payload = match normalization {
            Ok(payload) => payload,
            Err((rejection, candidate)) => {
                let validated = if rejection.error == Error("GRAPH_CYCLE") {
                    flow_core::cycle_diagnostic::NativeCycleEvidence::capture(
                        candidate, &mapping, capture, profile,
                    )
                    .map(|(proof, captures)| {
                        (Some(proof.diagnostic().clone()), captures, Some(proof))
                    })
                } else {
                    Ok((None, Vec::new(), None))
                };
                let (report, captures, proof) = match validated {
                    Ok(value) => value,
                    // Diagnostic quota loss must not replace the native cycle.
                    // No captures or successful provenance accompany omission.
                    Err(Error("RESOURCE_LIMIT")) => {
                        let (report, captures) =
                            flow_core::authoring_diagnostic::validate_prepared(
                                rejection.error,
                                &Value::Null,
                                &object!(true),
                                capture,
                                profile,
                            )?;
                        (report, captures, None)
                    }
                    Err(error) => return Err(error),
                };
                *diagnostic = report;
                pending_rejection.module_captures = captures;
                pending_rejection.cycle_evidence = proof;
                // Qualification is by the validated response stage and the
                // existing public validation-report contract, not an arbitrary
                // error catch. Unsupported/protocol failures remain fenced.
                if let Some(code) =
                    flow_core::authoring_diagnostic::native_rejection_code(rejection.error)
                {
                    pending_rejection.origin = Some("NATIVE_DEFINITION");
                    return Err(code);
                }
                return Err(rejection.error);
            }
        };
        if let Some(targets) = payload
            .get("asset_graph")
            .and_then(|graph| graph.get("registered"))
            && let Err(error) = registry.validate_registered_asset_targets(targets)
        {
            if matches!(
                error.0,
                "REGISTERED_ASSET_BINDING_NOT_FOUND" | "REGISTERED_ASSET_TARGET_MISMATCH"
            ) {
                pending_rejection.origin = Some("NATIVE_DEFINITION");
            }
            return Err(error);
        }
        let record_id = identity::content_id("definition", &payload, profile.limits)?;
        let mut definition =
            object!({"schema_version":1,"record_type":"definition","record_id":record_id});
        definition["payload"] = payload;
        if mapping["payload"]["source_snapshot_ids"]
            .as_array()
            .ok_or(Error("INVALID_RECORD"))?
            .len()
            > profile.query_rows
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let module_captures = flow_model::prepared_project::map_captures(
            capture,
            &mapping,
            profile.limits,
            profile.limit("source_bytes")?,
        )?;
        let map_captures: Vec<_> = std::iter::once(capture)
            .chain(module_captures.iter())
            .collect();
        let mut metadata_left = profile.query_bytes;
        for capture in &map_captures {
            metadata_left = metadata_left
                .checked_sub(identity::canonical_size(capture.record(), profile.limits)?)
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
        source::validate_precise_map_refs(
            &mapping,
            &map_captures,
            profile.limits,
            profile.limit("source_bytes")?,
        )?;
        for entry in mapping["payload"]["entries"]
            .as_array()
            .ok_or(Error("INVALID_RECORD"))?
        {
            if definition["payload"]
                .pointer(
                    entry["semantic_pointer"]
                        .as_str()
                        .ok_or(Error("INVALID_SOURCE_POINTER"))?,
                )
                .is_none()
            {
                return Err(Error("SOURCE_POINTER_NOT_FOUND"));
            }
        }
        let observed = self.gate.observe_exit_until(self.deadline)?;
        if !observed.successful() {
            return Err(Error("BUILDER_EXIT_FAILED"));
        }
        Ok(BuilderOutput {
            definition,
            configuration_resolutions,
            mapping,
            module_captures,
            observed,
            implementation_id,
            implementation_descriptor: descriptor.clone(),
        })
    }
}

pub struct BuilderOutput {
    definition: Value,
    configuration_resolutions: Value,
    mapping: Value,
    module_captures: Vec<source::CapturedSource>,
    observed: ObservedExit,
    implementation_id: String,
    implementation_descriptor: Value,
}
impl BuilderOutput {
    /// Persist observed stop separately; an interrupted group remains unresolved.
    pub fn observe(
        self,
        store: &mut Store<'_>,
        launch: &LaunchIntent,
    ) -> Result<ObservedConstruction, Error> {
        let process = self.observed.commit(store, launch)?;
        // All candidate geometry and semantic pointers have been validated before
        // this physical phase. Reuse ordinary immutable source capture admission.
        for capture in self.module_captures {
            let intent = crate::python::event("command")?;
            let mut prepared = store.prepare_source_capture(&store.stamp(), &intent, capture)?;
            prepared.install()?;
            prepared.commit()?;
        }
        let mut proposal = object!({"process_receipt":process["receipt"]});
        proposal["definition"] = self.definition;
        proposal["source_map"] = self.mapping;
        proposal["implementation_identity"] = self.implementation_id.into();
        proposal["implementation_descriptor"] = self.implementation_descriptor;
        if self.configuration_resolutions != object!({}) {
            proposal["configuration_resolutions"] = self.configuration_resolutions;
        }
        Ok(ObservedConstruction { process, proposal })
    }
    pub fn commit(
        self,
        store: &mut Store<'_>,
        launch: &LaunchIntent,
        construction_intent: &str,
    ) -> Result<Value, Error> {
        self.observe(store, launch)?
            .commit(store, construction_intent)
    }
}

fn prepare_grant(
    grant: &Value,
    budget: ipc::Budget,
    remaining: &mut usize,
    handles: usize,
) -> Result<Vec<u8>, Error> {
    let mut available = remaining
        .checked_sub(handles)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let frame = ipc::encode_budgeted(grant, budget, &mut available)?;
    *remaining = available;
    Ok(frame)
}

pub struct ObservedConstruction {
    process: Value,
    proposal: Value,
}
impl ObservedConstruction {
    /// Inspectable data is not a permit; storage revalidates group bindings.
    pub fn proposal(&self) -> &Value {
        &self.proposal
    }
    pub fn commit(self, store: &mut Store<'_>, intent: &str) -> Result<Value, Error> {
        let receipt = store.commit_construction(&store.stamp(), intent, &self.proposal)?;
        Ok(
            object!({"definition":receipt["definition"],"source_map":receipt["source_map"],"process_result":self.process,
            "receipt":receipt,"replayed":false,"implementation_identity":self.proposal["implementation_identity"],
            "implementation_descriptor":self.proposal["implementation_descriptor"],"construction_status":"OPAQUE_NONCACHEABLE",
            "validation":"SHAPE_AND_BINDINGS_ONLY","execution_authorized":false}),
        )
    }
}

#[cfg(test)]
mod candidate_grant_tests {
    use super::*;
    #[test]
    fn build_frame_and_all_markers_charge_once_or_leave_budget_unchanged() {
        let profile = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        let budget = ipc::Budget::from_profile(&profile).unwrap();
        let grant = object!({"kind":"BUILD","candidate_slot":{"format":1}});
        let expected = ipc::encode_frame(&grant, budget.frame_bytes, budget.limits).unwrap();
        for handles in 0..=3 {
            let total = expected.len() + handles;
            let mut remaining = total;
            assert_eq!(
                prepare_grant(&grant, budget, &mut remaining, handles).unwrap(),
                expected
            );
            assert_eq!(remaining, 0);
            remaining = total - 1;
            assert_eq!(
                prepare_grant(&grant, budget, &mut remaining, handles),
                Err(Error("RESOURCE_LIMIT"))
            );
            assert_eq!(remaining, total - 1);
        }
    }
}

#[cfg(test)]
mod surfaced_failure_tests {
    use super::{Error, surfaced_failure};

    #[test]
    fn only_a_final_fixed_sdk_loader_line_replaces_the_transport_code() {
        assert_eq!(
            surfaced_failure(b"BUILDER_FAILED UNDECLARED_SDK_MODULE\n"),
            Some(Error("UNDECLARED_SDK_MODULE"))
        );
        assert_eq!(
            surfaced_failure(b"project output\nBUILDER_FAILED AMBIENT_SDK_IMPORT\n"),
            Some(Error("AMBIENT_SDK_IMPORT"))
        );
        for logs in [
            &b""[..],
            b"BUILDER_FAILED\n",
            b"BUILDER_FAILED UNDECLARED_SDK_MODULE",
            b"BUILDER_FAILED UNDECLARED_SDK_MODULE\nlater\n",
            b"BUILDER_FAILED UNDECLARED_SDK_MODULE \n",
            b"BUILDER_FAILED SECRET_VALUE\n",
            b"xBUILDER_FAILED UNDECLARED_SDK_IMPORT\n",
        ] {
            assert_eq!(surfaced_failure(logs), None, "{logs:?}");
        }
    }
}
