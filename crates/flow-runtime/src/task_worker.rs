//! Fresh literal-task worker; durable completion/release is parent-owned after
//! the separately observed local exit, never a worker's ACK or stdout assertion.
#[doc(hidden)]
pub mod sdk_named;

use crate::{ipc, python_worker, supervisor::GatedChild};
use flow_model::{
    Error, identity, json,
    profile::OperationalProfile,
    worker::{self, Binding, Sender},
};
use flow_store::{
    AdmittedTask, ControllerAttestedDriverReport, LaunchIntent, Store, TaskExecutionPermit,
};
use serde_json::{Value, json as object};
use std::{
    fs::File,
    io::{self, Read, Write},
    os::unix::net::UnixStream,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

pub struct TaskSession {
    gate: GatedChild,
    stream: UnixStream,
    binding: Binding,
    deadline: Instant,
    invocation_deadline: Option<flow_store::InvocationDeadline>,
    limits: flow_model::Limits,
    budget: ipc::Budget,
    remaining: usize,
    inputs: Value,
    scalar_limit: usize,
    secret_limit: usize,
    source_file: Option<File>,
    executor_file: Option<File>,
    archive_file: Option<File>,
    stop: Option<Arc<AtomicBool>>,
}

/// An already-authorized local worker. It owns its private delivery state and
/// process; waiting does not borrow the authoritative store. Completion still
/// requires observed quiescence and the existing fenced writer transaction.
pub struct RunningTask {
    session: TaskSession,
    execution: ExecutionInputs,
}

struct ExecutionInputs {
    driver_lease: Option<flow_store::DriverExecutionLease>,
    delivered: Option<crate::secrets::DeliveredDriverSecrets>,
    secrets: Option<crate::secrets::OrdinarySecrets>,
    reporting: flow_model::result_reporting::ResultReporting,
}

fn task_hello(capability: &str, challenge: &str) -> Value {
    object!({
        "worker_build_id":{"tag":"text","value":identity::blob_digest(python_worker::SOURCE.as_bytes())},
        "sdk_version":{"tag":"text","value":"0.0.0"},
        "supported_minor_versions":{"tag":"list","items":[{"tag":"int","decimal":"0"}]},
        "capabilities":{"tag":"list","items":[{"tag":"text","value":capability}]},
        "challenge_response":{"tag":"bytes","base64url":challenge}
    })
}

fn task_accept(capability: &str, profile: &OperationalProfile) -> Value {
    object!({
        "selected_minor":{"tag":"int","decimal":"0"},
        "capabilities":{"tag":"list","items":[{"tag":"text","value":capability}]},
        "profile_id":{"tag":"text","value":profile.profile_id}
    })
}

impl RunningTask {
    /// Keep recoverable ownership until the OS has created the IO waiter. A
    /// failed thread creation explicitly stops/observes the already-started task.
    pub fn spawn_wait_with_stop(
        self,
        stop: Arc<AtomicBool>,
        builder: thread::Builder,
    ) -> Result<thread::JoinHandle<Result<ObservedTask, TaskExecutionFailure>>, TaskExecutionFailure>
    {
        let handoff = Arc::new(Mutex::new(Some(self)));
        let receiver = Arc::clone(&handoff);
        let signal = Arc::clone(&stop);
        match builder.spawn(move || {
            let running = receiver
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .take()
                .expect("one owned worker handoff");
            running.wait_with_stop(signal)
        }) {
            Ok(worker) => Ok(worker),
            Err(_) => {
                stop.store(true, Ordering::Release);
                let mut running = handoff
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .take()
                    .expect("failed spawn retains its worker");
                Err(TaskExecutionFailure {
                    reason: Error("TASK_WORKER_THREAD_START_FAILED"),
                    shutdown: running.session.gate.stop(),
                })
            }
        }
    }

    /// Stop requests apply only to this owned local worker, never a remote job.
    /// A stop returns observed cleanup, not fabricated completion/release facts.
    pub fn wait_with_stop(
        mut self,
        stop: Arc<AtomicBool>,
    ) -> Result<ObservedTask, TaskExecutionFailure> {
        self.session.stop = Some(stop);
        self.wait()
    }

    pub fn wait(self) -> Result<ObservedTask, TaskExecutionFailure> {
        let Self {
            mut session,
            execution,
        } = self;
        match session.wait_inner(execution) {
            Ok(observed) => Ok(observed),
            Err(reason) => {
                if let Some(stop) = &session.stop {
                    stop.store(true, Ordering::Release);
                }
                Err(TaskExecutionFailure {
                    reason,
                    shutdown: session.gate.stop(),
                })
            }
        }
    }
}

fn bind_executor_and_check_sdk(
    inputs: &mut Value,
    sdk_description: Option<&Value>,
) -> Result<(), Error> {
    let executor = inputs
        .as_object_mut()
        .ok_or(Error("INVALID_TASK_INPUT"))?
        .remove("executor_digest")
        .ok_or(Error("EXECUTOR_BINDING_MISMATCH"))?;
    let source = if inputs.get("driver_authorization").is_some() {
        python_worker::PROVIDER_TASK_SOURCE
    } else {
        python_worker::TASK_SOURCE
    };
    if executor != identity::blob_digest(source.as_bytes()) {
        return Err(Error("EXECUTOR_BINDING_MISMATCH"));
    }
    inputs["executor"] = object!({"source_handle":crate::source_handle::description(source)?,"source_digest":executor});
    if let Some(digest) = inputs
        .as_object_mut()
        .ok_or(Error("INVALID_TASK_INPUT"))?
        .remove("sdk_bundle_digest")
    {
        let description = sdk_description.ok_or(Error("SDK_BINDING_MISMATCH"))?;
        if digest != description["sha256"] {
            return Err(Error("SDK_BINDING_MISMATCH"));
        }
    } else if sdk_description.is_some() {
        return Err(Error("SDK_BINDING_MISMATCH"));
    }
    Ok(())
}

fn bind_sdk(mut inputs: Value, sdk_description: Option<&Value>) -> Result<Value, Error> {
    bind_executor_and_check_sdk(&mut inputs, sdk_description)?;
    if let Some(description) = sdk_description {
        inputs["authoring"] = description.clone();
    }
    Ok(inputs)
}

fn require_fresh_inputs(expected: &Value, mut fresh: Value) -> Result<(), Error> {
    let sdk = expected.get("authoring");
    bind_executor_and_check_sdk(&mut fresh, sdk)?;
    crate::source_handle::detach_description(&mut fresh)?;
    // Binding would overwrite authoring with the exact description that is
    // already in expected. Compare the remaining fields without copying it.
    let matches = if sdk.is_some() {
        let actual = fresh.as_object_mut().ok_or(Error("INVALID_TASK_INPUT"))?;
        actual.remove("authoring");
        let expected = expected.as_object().ok_or(Error("INVALID_TASK_INPUT"))?;
        expected.len() == actual.len() + 1
            && actual
                .iter()
                .all(|(key, value)| key != "authoring" && expected.get(key) == Some(value))
    } else {
        expected == &fresh
    };
    if !matches {
        return Err(Error("PERMIT_BINDING_MISMATCH"));
    }
    Ok(())
}

#[derive(Debug)]
pub struct TaskExecutionFailure {
    reason: Error,
    shutdown: crate::supervisor::ShutdownReport,
}
impl TaskExecutionFailure {
    pub fn error(&self) -> Error {
        if self.shutdown.quiescent() {
            self.reason
        } else {
            Error("SHUTDOWN_UNRESOLVED")
        }
    }
    pub fn reason(&self) -> Error {
        self.reason
    }
    pub fn shutdown(&self) -> &crate::supervisor::ShutdownReport {
        &self.shutdown
    }
}
impl From<TaskExecutionFailure> for Error {
    fn from(failure: TaskExecutionFailure) -> Self {
        failure.error()
    }
}
impl TaskSession {
    pub(crate) fn send_driver_secret(
        &mut self,
        secrets: &crate::secrets::ResolvedSecrets,
    ) -> Result<(), Error> {
        let frame = secrets.frame(
            &self.binding_value(),
            &self.inputs["permission"]["entries"]["committed_permit_id"],
            &self.inputs["secret_bindings"],
        );
        self.send_secret(&frame.0)
    }
    /// Permit borrowing holds the owner while inputs are checked and negotiation
    /// proceeds. Negotiation itself is not execution; source is data only.
    pub fn connect(
        gate: GatedChild,
        permit: &TaskExecutionPermit<'_, '_>,
        profile: &OperationalProfile,
    ) -> Result<Self, Error> {
        Self::connect_inner(gate, permit, profile, None)
    }

    pub fn connect_with_stop(
        gate: GatedChild,
        permit: &TaskExecutionPermit<'_, '_>,
        profile: &OperationalProfile,
        stop: Arc<AtomicBool>,
    ) -> Result<Self, Error> {
        Self::connect_inner(gate, permit, profile, Some(stop))
    }

    fn connect_inner(
        mut gate: GatedChild,
        permit: &TaskExecutionPermit<'_, '_>,
        profile: &OperationalProfile,
        stop: Option<Arc<AtomicBool>>,
    ) -> Result<Self, Error> {
        let prepared = (|| {
            let (stream, config, deadline) = gate.bootstrap_channel()?;
            if config["task_mode"] != "LITERAL_FRESH_V1"
                || config["profile_id"] != profile.profile_id
            {
                return Err(Error("INVALID_TASK_BOOTSTRAP"));
            }
            let binding = python_worker::parse_binding(&config["binding"], profile.limits)?;
            let inputs = permit.prepare_inputs()?;
            let sdk_package = if inputs.get("sdk_bundle_digest").is_some() {
                Some(
                    crate::sdk_bundle::SdkPackage::shipped(profile)?
                        .with_python_paths(gate.python_location()?["paths"].clone()),
                )
            } else {
                None
            };
            let mut inputs = bind_sdk(
                inputs,
                sdk_package.as_ref().map(|package| package.description()),
            )?;
            let source = inputs["source_utf8"]
                .as_str()
                .ok_or(Error("INVALID_SOURCE_ENCODING"))?;
            let prepared = flow_model::prepared_project::is_prepared(source);
            let handles = usize::from(sdk_package.is_some())
                + 1
                + usize::from(prepared)
                + usize::from(prepared && inputs.get("driver_authorization").is_none());
            crate::source_handle::admit_payloads(source, handles, profile)?;
            let [source_file, archive_file] =
                crate::source_handle::prepare_handles(&mut inputs, None)?;
            let executor_file = Some(crate::source_handle::seal(
                if inputs.get("driver_authorization").is_some() {
                    python_worker::PROVIDER_TASK_SOURCE
                } else {
                    python_worker::TASK_SOURCE
                },
            )?);
            stream.set_nonblocking(true).map_err(|_| Error("IPC_IO"))?;
            Ok((
                stream,
                binding,
                deadline.min(permit.deadline()?),
                permit.invocation_deadline()?,
                inputs,
                ipc::Budget::from_profile(profile)?,
                sdk_package,
                source_file,
                executor_file,
                archive_file,
            ))
        })();
        let (
            stream,
            binding,
            deadline,
            invocation_deadline,
            inputs,
            budget,
            sdk_package,
            source_file,
            executor_file,
            archive_file,
        ) = match prepared {
            Ok(value) => value,
            Err(error) => {
                if let Some(stop) = &stop {
                    stop.store(true, Ordering::Release);
                }
                let cleanup = gate.stop();
                eprintln!(
                    "{}",
                    object!({"process":gate.process(),"startup_cleanup":cleanup.as_json()})
                );
                return Err(if cleanup.quiescent() {
                    error
                } else {
                    Error("SHUTDOWN_UNRESOLVED")
                });
            }
        };
        if inputs.get("secret_bindings").is_some() {
            gate.suppress_secret_logs();
        }
        let mut session = Self {
            gate,
            stream,
            binding,
            deadline,
            invocation_deadline,
            limits: profile.limits,
            budget,
            remaining: budget.total_bytes,
            inputs,
            scalar_limit: profile.limit("inline_value_bytes")?,
            secret_limit: profile.limit("redaction_state_bytes")?,
            source_file,
            executor_file,
            archive_file,
            stop,
        };
        if let Err(error) = session.handshake(profile, sdk_package) {
            if let Some(stop) = &session.stop {
                stop.store(true, Ordering::Release);
            }
            let cleanup = session.gate.stop();
            eprintln!(
                "{}",
                object!({"task_path":session.binding.task_path,"startup_cleanup":cleanup.as_json()})
            );
            return Err(if cleanup.quiescent() {
                error
            } else {
                Error("SHUTDOWN_UNRESOLVED")
            });
        }
        Ok(session)
    }

    fn handshake(
        &mut self,
        profile: &OperationalProfile,
        sdk_package: Option<crate::sdk_bundle::SdkPackage>,
    ) -> Result<(), Error> {
        let mut entropy = [0; 16];
        File::open("/dev/urandom")
            .and_then(|mut f| f.read_exact(&mut entropy))
            .map_err(|_| Error("ENTROPY_FAILED"))?;
        let challenge = identity::hex(&entropy);
        let file = sdk_package
            .map(|package| package.sealed_file())
            .transpose()?;
        self.send(&object!({"binding":self.binding_value(),"profile_id":profile.profile_id,"challenge":challenge,"task":self.inputs}))?;
        if let Some(file) = file {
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
        }
        if let Some(file) = self.source_file.take() {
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
                    Err(_) => return Err(Error("SOURCE_HANDLE_IO")),
                }
            }
        }
        for file in [self.archive_file.take(), self.executor_file.take()]
            .into_iter()
            .flatten()
        {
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
                    Err(_) => return Err(Error("SOURCE_HANDLE_IO")),
                }
            }
        }
        let hello = worker::validate(
            self.receive()?,
            &self.binding,
            Sender::Worker,
            0,
            self.limits,
        )?
        .envelope;
        let capability = "task.literal.v1";
        if hello["type"] != "HELLO"
            || hello["payload"]["entries"] != task_hello(capability, &challenge)
        {
            return Err(Error("TASK_HELLO_MISMATCH"));
        }
        let accept = self.envelope(
            "ACCEPT",
            object!({"tag":"map","entries":task_accept(capability, profile)}),
            0,
        )?;
        self.send(&accept)?;
        Ok(())
    }
    pub fn process(&self) -> &Value {
        self.gate.process()
    }
    pub fn launcher_pid(&self) -> u32 {
        self.gate.launcher_pid()
    }
    fn binding_value(&self) -> Value {
        object!({"channel_id":self.binding.channel_id,"incarnation":self.binding.incarnation,"owner_generation":self.binding.owner_generation.to_string(),
            "run_id":self.binding.run_id,"attempt_id":self.binding.attempt_id,"segment_id":self.binding.segment_id,"task_path":self.binding.task_path})
    }
    fn envelope(&self, kind: &str, payload: Value, sequence: u64) -> Result<Value, Error> {
        let mut value = self.binding_value();
        let fields = value.as_object_mut().ok_or(Error("INVALID_FRAME"))?;
        fields.extend(object!({"major":1,"minor":0,"type":kind,"sequence":sequence.to_string(),
            "message_id":worker::message_id(&self.binding.channel_id,Sender::Parent,sequence,self.limits)?,"payload":payload}).as_object().ok_or(Error("INVALID_FRAME"))?.clone());
        Ok(worker::validate(value, &self.binding, Sender::Parent, sequence, self.limits)?.envelope)
    }
    fn tick(&mut self) -> Result<(), Error> {
        if self
            .stop
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
        {
            return Err(Error("LOCAL_TASK_STOP_REQUESTED"));
        }
        if let Some(deadline) = &self.invocation_deadline {
            self.deadline = self.deadline.min(deadline.check()?);
        }
        if Instant::now() >= self.deadline {
            return Err(Error("TASK_DEADLINE"));
        }
        self.gate.pump_logs()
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
        self.write_frame(&frame)
    }
    fn send_secret(&mut self, value: &Value) -> Result<(), Error> {
        // Secrets are opaque UTF-8, not canonical identity data (NFC must not
        // change a credential). Bound the serializer before accepting any bytes.
        struct Writer {
            bytes: crate::secrets::SecretBytes,
            cap: usize,
        }
        impl Write for Writer {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                if bytes.len() > self.cap.saturating_sub(self.bytes.0.len()) {
                    return Err(io::Error::other("RESOURCE_LIMIT"));
                }
                self.bytes.0.extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let cap = self
            .budget
            .frame_bytes
            .min(self.budget.limits.bytes)
            .min(self.budget.partial_bytes.saturating_sub(4))
            .min(self.remaining.saturating_sub(4));
        let mut writer = Writer {
            bytes: crate::secrets::SecretBytes(vec![0; 4]),
            cap: cap.saturating_add(4),
        };
        serde_json::to_writer(&mut writer, value).map_err(|_| Error("RESOURCE_LIMIT"))?;
        let length =
            u32::try_from(writer.bytes.0.len() - 4).map_err(|_| Error("RESOURCE_LIMIT"))?;
        writer.bytes.0[..4].copy_from_slice(&length.to_be_bytes());
        self.remaining = self
            .remaining
            .checked_sub(writer.bytes.0.len())
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let frame = writer.bytes;
        self.write_frame(&frame.0)
    }
    fn write_frame(&mut self, mut bytes: &[u8]) -> Result<(), Error> {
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
    fn receive(&mut self) -> Result<Value, Error> {
        self.remaining = self
            .remaining
            .checked_sub(4)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let mut header = [0; 4];
        self.exact(&mut header)?;
        let length = u32::from_be_bytes(header) as usize;
        ipc::admit_payload(length, self.budget, &mut self.remaining)?;
        let mut raw = crate::secrets::SecretBytes(Vec::new());
        raw.0
            .try_reserve_exact(length)
            .map_err(|_| Error("RESOURCE_LIMIT"))?;
        raw.0.resize(length, 0);
        self.exact(&mut raw.0)?;
        json::parse(&raw.0, self.limits)
    }
    pub fn execute(
        self,
        permit: TaskExecutionPermit<'_, '_>,
    ) -> Result<ObservedTask, TaskExecutionFailure> {
        self.execute_with_grants(permit, &crate::secrets::EnvironmentGrants::default())
    }
    pub fn execute_with_grants(
        self,
        permit: TaskExecutionPermit<'_, '_>,
        grants: &crate::secrets::EnvironmentGrants,
    ) -> Result<ObservedTask, TaskExecutionFailure> {
        self.start_with_grants(permit, grants)?.wait()
    }

    /// Consume current native permission and finish private delivery before
    /// detaching the worker's wait phase. This grants no writer/release authority.
    pub fn start_with_grants(
        mut self,
        permit: TaskExecutionPermit<'_, '_>,
        grants: &crate::secrets::EnvironmentGrants,
    ) -> Result<RunningTask, TaskExecutionFailure> {
        match self.start_inner(permit, grants) {
            Ok(execution) => Ok(RunningTask {
                session: self,
                execution,
            }),
            Err(reason) => {
                if let Some(stop) = &self.stop {
                    stop.store(true, Ordering::Release);
                }
                Err(TaskExecutionFailure {
                    reason,
                    shutdown: self.gate.stop(),
                })
            }
        }
    }

    fn start_inner(
        &mut self,
        permit: TaskExecutionPermit<'_, '_>,
        grants: &crate::secrets::EnvironmentGrants,
    ) -> Result<ExecutionInputs, Error> {
        self.tick()?;
        self.deadline = self.deadline.min(permit.deadline()?);
        // The immutable handshake inputs captured the exact native description;
        // the fresh permit supplies the digest to compare, never that description.
        require_fresh_inputs(&self.inputs, permit.prepare_inputs()?)?;
        let reporting = flow_model::result_reporting::ResultReporting::parse(
            self.inputs.get("result_reporting"),
        )?;
        if reporting != grants.result_reporting() {
            return Err(Error("RESULT_REPORTING_BINDING_MISMATCH"));
        }
        let has_driver = self.inputs.get("driver_authorization").is_some();
        if let Some(expected) = self.inputs.get("driver_authorization") {
            let request = &expected["request"];
            let resources = crate::driver_authority::DriverResourceGrants::new(
                &grants.resource_metadata(),
                self.limits,
            )?;
            if grants
                .authorize_driver(request, &resources, self.limits)?
                .metadata()
                != *expected
            {
                return Err(Error("CREDENTIAL_DRIVER_BINDING_MISMATCH"));
            }
        }
        self.tick()?;
        let (payload, driver_lease) = if has_driver {
            let (payload, lease) = permit.authorize_driver(&self.binding, self.gate.process())?;
            (payload, Some(lease))
        } else {
            (permit.authorize(&self.binding, self.gate.process())?, None)
        };
        if self.inputs["permission"] != payload {
            return Err(Error("PERMIT_BINDING_MISMATCH"));
        }
        self.tick()?;
        // Resolve only after the actual owner/process/Definition-bound capability
        // has been consumed. The private data frame is never an audit record.
        let driver_resolved: Option<crate::secrets::DriverResolvedSecrets> =
            if driver_lease.is_some() {
                Some(grants.resolve_driver(
                    self.inputs.get("secret_bindings").unwrap_or(&object!({})),
                    self.secret_limit,
                )?)
            } else {
                None
            };
        let secrets = if driver_lease.is_none()
            && let Some(references) = self.inputs.get("secret_bindings")
        {
            let capacity =
                if reporting == flow_model::result_reporting::ResultReporting::TrustedPythonV1 {
                    self.secret_limit
                        .checked_sub(crate::secrets::DRIVER_SCREEN_WORKSPACE_BYTES)
                        .map(|n| n / 2)
                        .filter(|n| *n > 0)
                        .ok_or(Error("RESOURCE_LIMIT"))?
                } else {
                    self.secret_limit
                };
            let secrets = grants.resolve(references, capacity)?;
            Some(self.gate.retain_literal_secret_logs(
                secrets,
                self.secret_limit,
                reporting == flow_model::result_reporting::ResultReporting::TrustedPythonV1,
            ))
        } else {
            None
        };
        let frame = self.envelope("EXECUTE_PERMISSION", payload, 1)?;
        self.send(&frame)?;
        if driver_lease.is_some() {
            let selected = &self.inputs["driver_authorization"]["credential_use"];
            let source = crate::provider_registry::artifact(
                selected["driver_id"]
                    .as_str()
                    .ok_or(Error("UNSUPPORTED_CREDENTIAL_DRIVER"))?,
                selected["operation"]
                    .as_str()
                    .ok_or(Error("UNSUPPORTED_CREDENTIAL_DRIVER"))?,
            )?;
            let frame = object!({"kind":"DRIVER_CODE","binding":self.binding_value(),"permit_id":self.inputs["permission"]["entries"]["committed_permit_id"],
                "driver_build_digest":self.inputs["driver_authorization"]["credential_use"]["driver_build_digest"],
                "source_digest":self.inputs["driver_artifact_digest"],"source_utf8":source});
            self.send(&frame)?;
        }
        if let Some(secrets) = &secrets {
            let frame = secrets.frame(
                &self.binding_value(),
                &self.inputs["permission"]["entries"]["committed_permit_id"],
                &self.inputs["secret_bindings"],
            );
            self.send_secret(&frame.0)?;
        }
        let delivered: Option<crate::secrets::DeliveredDriverSecrets> = match driver_resolved {
            Some(resolved) => Some(resolved.deliver(self)?),
            None => None,
        };
        Ok(ExecutionInputs {
            driver_lease,
            delivered,
            secrets,
            reporting,
        })
    }

    fn wait_inner(&mut self, execution: ExecutionInputs) -> Result<ObservedTask, Error> {
        let ExecutionInputs {
            driver_lease,
            delivered,
            secrets,
            reporting,
        } = execution;
        let proposed = crate::secrets::EphemeralValue(self.receive()?);
        let fields = &proposed.0["payload"]["entries"];
        if fields.get("failure").is_some() {
            flow_model::task_failure::TaskFailureDiagnostic::validate_context(
                fields,
                self.inputs["source_record"]["record_id"]
                    .as_str()
                    .unwrap_or(""),
                self.inputs["secret_bindings"]
                    .as_object()
                    .is_some_and(|items| !items.is_empty()),
                self.inputs
                    .get("driver_authorization")
                    .is_some_and(|value| !value.is_null()),
            )?;
        }
        let driver_report = match (driver_lease, delivered) {
            (Some(lease), Some(delivered)) => Some(delivered.attest(
                lease,
                &proposed.0,
                &self.inputs["driver_authorization"]["credential_use"]["reporting"],
            )?),
            (None, None) => None,
            _ => return Err(Error("CREDENTIAL_DRIVER_BINDING_MISMATCH")),
        };
        if driver_report.is_none() && self.inputs.get("secret_bindings").is_some() {
            if reporting == flow_model::result_reporting::ResultReporting::TrustedPythonV1 {
                secrets
                    .as_ref()
                    .ok_or(Error("SECRET_NOT_AUTHORIZED"))?
                    .screen_value(&proposed.0)?;
            } else {
                crate::secrets::validate_completion(&proposed.0, &self.inputs["declared_outputs"])?;
            }
        }
        let completion = worker::validate(
            proposed.0.clone(),
            &self.binding,
            Sender::Worker,
            1,
            self.limits,
        )?;
        if completion.envelope["type"] != "COMPLETION_PROPOSED" {
            return Err(Error("UNEXPECTED_TASK_MESSAGE"));
        }
        let fields = &completion.envelope["payload"]["entries"];
        flow_model::task_output::validate_proposal(
            fields,
            &self.inputs["declared_outputs"],
            flow_model::task_context::uses_sdk(&self.inputs["callable"]),
            self.limits,
            self.scalar_limit,
        )?;
        let outcome = fields["outcome"]["value"]
            .as_str()
            .ok_or(Error("INVALID_TASK_COMPLETION"))?;
        if !["SUCCEEDED", "FAILED"].contains(&outcome) {
            return Err(Error("INVALID_TASK_COMPLETION"));
        }
        let outcome = outcome.to_owned();
        let observed = self.gate.observe_exit_until_or_stop_and_check(
            self.deadline,
            self.stop.as_deref(),
            || {
                if let Some(deadline) = &self.invocation_deadline {
                    deadline.check()?;
                }
                Ok(())
            },
        )?;
        if outcome == "SUCCEEDED" && !observed.successful() {
            return Err(Error("TASK_EXIT_CONFLICT"));
        }
        Ok(ObservedTask {
            observed,
            completion: completion.envelope,
            driver_report,
            result_secrets: if reporting
                == flow_model::result_reporting::ResultReporting::TrustedPythonV1
            {
                secrets
            } else {
                None
            },
        })
    }
}
pub struct ObservedTask {
    observed: crate::supervisor::ObservedExit,
    completion: Value,
    driver_report: Option<ControllerAttestedDriverReport>,
    result_secrets: Option<crate::secrets::OrdinarySecrets>,
}
impl ObservedTask {
    /// Preserve the genuine validated scalar proposal and native exit together.
    /// No completion or reservation release follows until explicit publication.
    /// Private/driver/file paths retain their existing full lifecycle.
    pub fn retain_scalar_proposal(
        self,
        store: &mut Store<'_>,
        admitted: &AdmittedTask,
        launch: &LaunchIntent,
    ) -> Result<LocalTaskCompletion, Error> {
        if self.driver_report.is_some() || self.result_secrets.is_some() {
            return Err(Error("UNSUPPORTED_TASK_PROPOSAL_RETENTION"));
        }
        let process =
            self.observed
                .commit_with_proposal(store, launch, admitted, &self.completion)?;
        Ok(LocalTaskCompletion {
            process,
            proposal: self.completion,
            driver_report: None,
            result_secrets: None,
        })
    }

    pub fn observe_local_exit(
        self,
        store: &mut Store<'_>,
        launch: &LaunchIntent,
    ) -> Result<LocalTaskCompletion, Error> {
        let process = self.observed.commit(store, launch)?;
        Ok(LocalTaskCompletion {
            process,
            proposal: self.completion,
            driver_report: self.driver_report,
            result_secrets: self.result_secrets,
        })
    }
}
pub struct LocalTaskCompletion {
    process: Value,
    proposal: Value,
    driver_report: Option<ControllerAttestedDriverReport>,
    result_secrets: Option<crate::secrets::OrdinarySecrets>,
}
impl LocalTaskCompletion {
    pub fn proposal(&self) -> &Value {
        &self.proposal
    }
    pub fn process_receipt(&self) -> &Value {
        &self.process["receipt"]
    }
    pub fn commit(self, store: &mut Store<'_>, admitted: &AdmittedTask) -> Result<Value, Error> {
        let receipt = match self.driver_report {
            Some(proof) => {
                store.commit_driver_task_completion(admitted, &self.process["receipt"], proof)?
            }
            None => {
                store.commit_task_completion(admitted, &self.proposal, &self.process["receipt"])?
            }
        };
        Ok(
            object!({"status":"TASK_COMPLETION_COMMITTED","execution_observed":receipt["execution"],"completion_proposal":receipt["completion_proposal"],
            "completion_digest":receipt["completion_digest"],"process_result":self.process,"completion_committed":true,
             "required_outputs":receipt["required_outputs"],"output_commit":receipt["output_commit"],"reservation_released":true,"publication":receipt["publication"],"receipt":receipt,"replayed":false}),
        )
    }
    pub fn commit_file(
        self,
        store: &mut Store<'_>,
        admitted: &AdmittedTask,
        launch: &LaunchIntent,
        stage: flow_store::ArtifactStage,
    ) -> Result<Value, Error> {
        self.commit_outputs(
            store,
            admitted,
            launch,
            std::collections::BTreeMap::from([("result".to_owned(), stage)]),
        )
    }
    pub fn commit_outputs(
        self,
        store: &mut Store<'_>,
        admitted: &AdmittedTask,
        launch: &LaunchIntent,
        mut stages: std::collections::BTreeMap<String, flow_store::ArtifactStage>,
    ) -> Result<Value, Error> {
        if stages.is_empty() {
            return self.commit(store, admitted);
        }
        if let Some(secrets) = &self.result_secrets {
            let checked = stages.values_mut().try_for_each(|stage| {
                store.validate_private_task_stage(stage, launch, |file, limit, deadline| {
                    secrets.screen_file(file, limit, deadline)
                })
            });
            if let Err(error) = checked {
                let mut cleanup_failed = false;
                for stage in stages.values() {
                    cleanup_failed |= store
                        .clear_private_task_stage_after_stop(stage, launch)
                        .is_err();
                }
                return Err(if cleanup_failed {
                    Error("SENSITIVE_STAGE_CLEANUP_FAILED")
                } else {
                    error
                });
            }
        }
        let succeeded = self.proposal["payload"]["entries"]["outcome"]["value"] == "SUCCEEDED";
        let slots = self.proposal["payload"]["entries"]["output_slots"]["items"]
            .as_array()
            .ok_or(Error("INVALID_OUTPUT_SLOT"))?;
        let mut installed = std::collections::BTreeMap::new();
        let mut retained = std::collections::BTreeMap::new();
        for (name, stage) in stages {
            let present = succeeded
                && slots.iter().any(|slot| {
                    slot["entries"]["output_name"]["value"] == name
                        && slot["entries"]["presence"]["value"] == "PRESENT"
                });
            if present {
                let blob = if let Some(secrets) = &self.result_secrets {
                    store.install_validated_computed_blob(
                        stage,
                        launch,
                        |file, limit, deadline| secrets.screen_file(file, limit, deadline),
                    )?
                } else {
                    store.install_computed_blob(stage, launch)?
                };
                installed.insert(name, blob);
            } else {
                retained.insert(name, store.retain_task_stage(stage, launch)?);
            }
        }
        let receipt = store.commit_output_set_completion(
            admitted,
            &self.proposal,
            &self.process["receipt"],
            installed,
            retained,
        )?;
        Ok(
            object!({"status":"TASK_COMPLETION_COMMITTED","execution_observed":receipt["execution"],"process_result":self.process,
            "required_outputs":receipt["required_outputs"],"output_commit":receipt["output_commit"],"receipt":receipt,"replayed":false}),
        )
    }
}

#[cfg(test)]
mod executor_binding_tests {
    use super::*;

    #[test]
    fn actual_selected_executor_bytes_must_match_the_native_permit() {
        let ordinary = identity::blob_digest(python_worker::TASK_SOURCE.as_bytes());
        let provider = identity::blob_digest(python_worker::PROVIDER_TASK_SOURCE.as_bytes());
        for (selected, opposite, authorization) in
            [(&ordinary, &provider, false), (&provider, &ordinary, true)]
        {
            let mut inputs = object!({"executor_digest":selected});
            if authorization {
                inputs["driver_authorization"] = object!({});
            }
            assert_eq!(
                bind_sdk(inputs.clone(), None).unwrap()["executor"]["source_digest"],
                *selected
            );
            inputs["executor_digest"] = opposite.clone().into();
            assert_eq!(
                bind_sdk(inputs, None),
                Err(Error("EXECUTOR_BINDING_MISMATCH"))
            );
        }
    }

    #[test]
    fn fresh_sdk_binding_checks_digest_against_captured_native_description() {
        let profile = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        let package = crate::sdk_bundle::SdkPackage::shipped(&profile)
            .unwrap()
            .with_python_paths(object!(["/selected/python/path"]));
        let permit = object!({
            "executor_digest": identity::blob_digest(python_worker::TASK_SOURCE.as_bytes()),
            "sdk_bundle_digest": package.description()["sha256"],
            "source_utf8": "# ordinary source\n",
        });
        let captured = bind_sdk(permit.clone(), Some(package.description())).unwrap();
        assert_eq!(&captured["authoring"], package.description());
        drop(package);

        let description = captured.get("authoring");
        assert_eq!(bind_sdk(permit.clone(), description), Ok(captured.clone()));
        assert_eq!(require_fresh_inputs(&captured, permit.clone()), Ok(()));
        let mut with_field = permit.clone();
        with_field["authoring"] = Value::Null;
        assert_eq!(require_fresh_inputs(&captured, with_field.clone()), Ok(()));
        with_field["unrelated"] = Value::Null;
        assert_eq!(
            require_fresh_inputs(&captured, with_field),
            Err(Error("PERMIT_BINDING_MISMATCH"))
        );
        assert_eq!(
            bind_sdk(permit.clone(), None),
            Err(Error("SDK_BINDING_MISMATCH"))
        );
        let mut fresh = permit;
        fresh.as_object_mut().unwrap().remove("sdk_bundle_digest");
        assert_eq!(
            bind_sdk(fresh.clone(), description),
            Err(Error("SDK_BINDING_MISMATCH"))
        );
        fresh["sdk_bundle_digest"] = identity::blob_digest(b"different SDK").into();
        assert_eq!(
            bind_sdk(fresh.clone(), description),
            Err(Error("SDK_BINDING_MISMATCH"))
        );
        fresh["source_utf8"] = Value::Null;
        assert_eq!(
            require_fresh_inputs(&captured, fresh.clone()),
            Err(Error("SDK_BINDING_MISMATCH"))
        );
        fresh["executor_digest"] =
            identity::blob_digest(python_worker::PROVIDER_TASK_SOURCE.as_bytes()).into();
        assert_eq!(
            bind_sdk(fresh, description),
            Err(Error("EXECUTOR_BINDING_MISMATCH"))
        );
    }
}
