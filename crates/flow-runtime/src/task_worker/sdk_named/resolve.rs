//! A private, one-child use of the existing bootstrap task channel.

use super::super::{task_accept, task_hello};
use super::{PreparedSdkNamedProducer, SdkNamedPreImport};
use crate::{ipc, python_worker, sdk_bundle::send_descriptor, source_handle};
use flow_model::{
    Error, identity,
    native_task::Fence,
    profile::OperationalProfile,
    worker::{Binding, Sender},
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{
        BoundSdkNamedProducer, SdkConsumerAttempt, SdkConsumerResult, SdkConsumerStages,
        SdkNamedProducerEvidence, SdkProducerResult, SdkProducerStages, SqliteTaskStore,
    },
};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::File,
    io::Read,
    os::{
        fd::{AsRawFd, OwnedFd},
        unix::net::UnixStream,
    },
    path::Path,
    process::{Child, Stdio},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

#[cfg(all(target_os = "linux", feature = "named-decoder-fixture"))]
#[doc(hidden)]
#[path = "reviewed_decoder.rs"]
pub mod reviewed_decoder;

const CAPABILITY: &str = "task.native-resolve.v1";
const REFUSED: Error = Error("NAMED_NATIVE_PREIMPORT_REFUSED");
const UNKNOWN: Error = Error("NAMED_RESOLVE_UNKNOWN");

/// Resources shared by the two typed named execution paths.
#[doc(hidden)]
pub struct SdkNamedRun<'a> {
    pub interpreter: &'a Path,
    pub cwd: &'a Path,
    pub profile: &'a OperationalProfile,
    pub cas: &'a LocalArtifacts,
    pub deadline: Instant,
}

/// The coordinator sees the role from the original staged attempt, not
/// from caller operands or the worker's reply.
#[doc(hidden)]
pub struct SdkNamedRelease<'a> {
    role: SdkNamedRole,
    fence: &'a Fence,
}

#[doc(hidden)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SdkNamedRole {
    Producer,
    Consumer,
}

impl<'a> SdkNamedRelease<'a> {
    pub fn into_parts(self) -> (SdkNamedRole, &'a Fence) {
        (self.role, self.fence)
    }
}

type ApprovalCheck<'a> = Box<dyn FnOnce(SdkNamedRelease<'_>) -> Result<i64, Error> + 'a>;

enum Release<'a> {
    Fixture {
        probe: ResolveProbe,
        before_release: Box<dyn FnOnce() -> Result<(), Error> + 'a>,
    },
    Approved(ApprovalCheck<'a>),
    #[cfg(all(target_os = "linux", feature = "named-decoder-fixture"))]
    Reviewed {
        deadline: Instant,
        approval: ApprovalCheck<'a>,
    },
}

impl Release<'_> {
    fn fixture() -> Self {
        Self::Fixture {
            probe: ResolveProbe::Exact,
            before_release: Box::new(|| Ok(())),
        }
    }
}

/// Finite faults for the private consuming fixture. None can select a
/// different executable or authorize the ordinary worker path.
#[doc(hidden)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ResolveProbe {
    Exact,
    Role,
    Source,
    Sdk,
    Abi,
    Fence,
    Channel,
    ExpiredFrame,
    Action,
    WorkspacePayload,
    LostResponse,
}

#[derive(Serialize)]
struct NativeResolvePermission<'a> {
    fence: &'a Fence,
    lease_until_ms: i64,
    origin_pin: Value,
    action: &'static str,
}

fn event(domain: &str) -> Result<String, Error> {
    let mut entropy = [0; 16];
    File::open("/dev/urandom")
        .and_then(|mut file| file.read_exact(&mut entropy))
        .map_err(|_| Error("ENTROPY_FAILED"))?;
    Ok(format!("{domain}:r128:{}", identity::hex(&entropy)))
}

fn left(deadline: Instant) -> Result<Duration, Error> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|time| !time.is_zero())
        .ok_or(Error("IPC_DEADLINE"))
}

fn lease_deadline(expires_ms: i64) -> Result<Instant, Error> {
    let monotonic = Instant::now();
    let remaining = (UNIX_EPOCH
        + Duration::from_millis(expires_ms.try_into().map_err(|_| REFUSED)?))
    .duration_since(SystemTime::now())
    .map_err(|_| REFUSED)?;
    monotonic.checked_add(remaining).ok_or(REFUSED)
}

struct OwnedChild(Child);

impl Drop for OwnedChild {
    fn drop(&mut self) {
        if !matches!(self.0.try_wait(), Ok(Some(_))) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

enum ProducerAuthority<'a> {
    Resolve(BoundSdkNamedProducer<'a>),
    Invoke(SdkProducerStages<'a>),
    Consume(Box<SdkConsumerStages<'a>>),
}

impl ProducerAuthority<'_> {
    fn verify(&self, native: &SqliteTaskStore) -> Result<SdkNamedProducerEvidence<'_>, Error> {
        match self {
            Self::Resolve(bound) => bound.verify(native),
            Self::Invoke(stages) => stages.verify(native),
            Self::Consume(stages) => stages.verify(native),
        }
        .map_err(|_| REFUSED)
    }
}

impl<'a> SdkNamedPreImport<'a> {
    /// Consume the sole native handoff, negotiate one isolated child, then
    /// reverify immediately before sending sequence 1. There is no retry or
    /// completion handle; each return destroys ownership of the exchange.
    #[doc(hidden)]
    pub fn resolve_fixture(
        self,
        native: &SqliteTaskStore,
        interpreter: &Path,
        cwd: &Path,
        profile: &OperationalProfile,
        probe: ResolveProbe,
        before_release: impl FnOnce() -> Result<(), Error>,
    ) -> Result<(), Error> {
        ProducerExchange {
            loader: self.loader,
            selector: self.selector,
            authority: ProducerAuthority::Resolve(self.bound),
            writers: Vec::new(),
            input: None,
        }
        .run(
            native,
            interpreter,
            cwd,
            profile,
            Release::Fixture {
                probe,
                before_release: Box::new(before_release),
            },
        )
        .map(|_| ())
    }

    #[doc(hidden)]
    pub fn run_producer_fixture(
        self,
        native: &SqliteTaskStore,
        interpreter: &Path,
        cwd: &Path,
        profile: &OperationalProfile,
        cas: &LocalArtifacts,
        deadline: Instant,
    ) -> Result<SdkProducerResult<'a>, Error> {
        self.invoke_producer(
            native,
            SdkNamedRun {
                interpreter,
                cwd,
                profile,
                cas,
                deadline,
            },
            Release::fixture(),
        )
    }

    /// Release only the owned producer attempt. The coordinator consumes
    /// current approval on that fence at the one permission send.
    #[doc(hidden)]
    pub fn run_approved_producer(
        self,
        native: &SqliteTaskStore,
        run: SdkNamedRun<'_>,
        consume_approval: impl FnOnce(SdkNamedRelease<'_>) -> Result<i64, Error>,
    ) -> Result<SdkProducerResult<'a>, Error> {
        self.invoke_producer(native, run, Release::Approved(Box::new(consume_approval)))
    }

    fn invoke_producer(
        self,
        native: &SqliteTaskStore,
        run: SdkNamedRun<'_>,
        release: Release<'_>,
    ) -> Result<SdkProducerResult<'a>, Error> {
        let (stages, writers) = self.bound.lend(native).map_err(|_| REFUSED)?;
        let (authority, sizes) = ProducerExchange {
            loader: self.loader,
            selector: self.selector,
            authority: ProducerAuthority::Invoke(stages),
            writers: writers.into_iter().map(File::from).collect(),
            input: None,
        }
        .run(native, run.interpreter, run.cwd, run.profile, release)?;
        let ProducerAuthority::Invoke(stages) = authority else {
            return Err(REFUSED);
        };
        stages
            .install(native, &sizes, run.cas, run.deadline)
            .map_err(|_| REFUSED)
    }
}

impl PreparedSdkNamedProducer {
    #[doc(hidden)]
    #[allow(
        clippy::too_many_arguments,
        reason = "explicit worker and artifact bounds for the private fixture"
    )]
    pub fn run_consumer_fixture<'a>(
        self,
        native: &SqliteTaskStore,
        attempt: SdkConsumerAttempt<'a>,
        interpreter: &Path,
        cwd: &Path,
        profile: &OperationalProfile,
        cas: &LocalArtifacts,
        deadline: Instant,
    ) -> Result<SdkConsumerResult<'a>, Error> {
        self.invoke_consumer(
            native,
            attempt,
            SdkNamedRun {
                interpreter,
                cwd,
                profile,
                cas,
                deadline,
            },
            Release::fixture(),
        )
    }

    /// Release only the owned consumer attempt and its claim-time input.
    #[doc(hidden)]
    pub fn run_approved_consumer<'a>(
        self,
        native: &SqliteTaskStore,
        attempt: SdkConsumerAttempt<'a>,
        run: SdkNamedRun<'_>,
        consume_approval: impl FnOnce(SdkNamedRelease<'_>) -> Result<i64, Error>,
    ) -> Result<SdkConsumerResult<'a>, Error> {
        self.invoke_consumer(
            native,
            attempt,
            run,
            Release::Approved(Box::new(consume_approval)),
        )
    }

    fn invoke_consumer<'a>(
        self,
        native: &SqliteTaskStore,
        attempt: SdkConsumerAttempt<'a>,
        run: SdkNamedRun<'_>,
        release: Release<'_>,
    ) -> Result<SdkConsumerResult<'a>, Error> {
        let (stages, writer) = attempt.lend(native, &self.origin).map_err(|_| REFUSED)?;
        let (receipt, codec, reference) = stages.argument();
        if codec.id != flow_model::ordinary_object::CodecId::Json {
            return Err(REFUSED);
        }
        let bytes = run
            .cas
            .read_verified(reference, codec.max_bytes, run.deadline)?;
        let sealed = crate::sdk_bundle::seal_bytes(&bytes, reference.blob_digest())?;
        let reader =
            File::open(format!("/proc/self/fd/{}", sealed.as_raw_fd())).map_err(|_| REFUSED)?;
        let (_, edge) = self.origin.consumer();
        let input = json!({
            "parameter": edge.parameter(), "slot": edge.slot(), "sha256": reference.blob_digest(),
            "commit": receipt.completion.commit, "outcome": receipt.completion.outcome,
            "handle": {"slot": 0, "codec": codec, "size": reference.byte_count()},
        });
        let (authority, sizes) = ProducerExchange {
            loader: self.loader,
            selector: self.consumer_selector,
            authority: ProducerAuthority::Consume(Box::new(stages)),
            writers: vec![writer],
            input: Some((input, reader)),
        }
        .run(native, run.interpreter, run.cwd, run.profile, release)?;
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
                run.deadline,
            )
            .map_err(|_| REFUSED)
    }
}

trait ExchangeLoader {
    fn task(&self) -> &Value;
    fn sdk_description(&self) -> &Value;
    fn sealed_sdk(&self) -> Result<File, Error>;
    fn executor(&self) -> Option<&str>;
}

impl ExchangeLoader for super::NamedSdkLoader {
    fn task(&self) -> &Value {
        self.task()
    }

    fn sdk_description(&self) -> &Value {
        self.package().description()
    }

    fn sealed_sdk(&self) -> Result<File, Error> {
        self.package().sealed_file()
    }

    fn executor(&self) -> Option<&str> {
        self.installed_executor.as_deref()
    }
}

struct ProducerExchange<'a, L> {
    loader: L,
    selector: Value,
    authority: ProducerAuthority<'a>,
    writers: Vec<File>,
    input: Option<(Value, File)>,
}

impl<'a, L: ExchangeLoader> ProducerExchange<'a, L> {
    fn run(
        self,
        native: &SqliteTaskStore,
        interpreter: &Path,
        cwd: &Path,
        profile: &OperationalProfile,
        release: Release<'_>,
    ) -> Result<(ProducerAuthority<'a>, BTreeMap<String, u64>), Error> {
        let probe = match &release {
            Release::Fixture { probe, .. } => *probe,
            Release::Approved(_) => ResolveProbe::Exact,
            #[cfg(all(target_os = "linux", feature = "named-decoder-fixture"))]
            Release::Reviewed { .. } => ResolveProbe::Exact,
        };
        let evidence = self.authority.verify(native)?;
        let invoke = !matches!(self.authority, ProducerAuthority::Resolve(_));
        let (capability, action) = match self.authority {
            ProducerAuthority::Resolve(_) => (CAPABILITY, "resolve_producer_only"),
            ProducerAuthority::Invoke(_) => {
                ("task.native-named-producer.v1", "invoke_named_producer")
            }
            ProducerAuthority::Consume(_) => {
                ("task.native-named-consumer.v1", "invoke_named_consumer")
            }
        };
        let fence = evidence.fence();
        let binding = Binding {
            channel_id: event("channel")?,
            incarnation: format!("incarnation:r128:{}", fence.deployment.incarnation),
            owner_generation: 1,
            run_id: event("run")?,
            attempt_id: format!("attempt:r128:{}", fence.attempt),
            segment_id: event("segment")?,
            task_path: fence.invocation.task.clone(),
        };
        let request = python_worker::task_request(interpreter, cwd, &binding, profile)?;
        let (image, location) = python_worker::interpreter_image(&request)?;
        let pin = flow_model::json::parse(evidence.origin_pin(), profile.limits)?;
        let loader = &pin[1]["loader"];
        if request["bootstrap"]["interpreter_digest"] != loader["interpreter_digest"]
            || location.hello()?["paths"] != self.loader.sdk_description()["python_paths"]
        {
            return Err(REFUSED);
        }
        let mut task = self.loader.task().clone();
        if probe == ResolveProbe::Source {
            let source = task["source_utf8"].as_str().ok_or(REFUSED)?;
            task["source_utf8"] = format!("{source}\n# substituted source\n").into();
        }
        if probe == ResolveProbe::Abi {
            task["interpreter_abi"] = "wrong-abi".into();
        } else {
            task["interpreter_abi"] = loader["abi"].clone();
        }
        let source = task["source_utf8"].take();
        let source = source.as_str().ok_or(REFUSED)?;
        let descriptor_count = 3 + self.writers.len() + usize::from(self.input.is_some());
        source_handle::admit_payloads(source, descriptor_count, profile)?;
        let project = source_handle::seal(source)?;
        let executor_source = if invoke {
            self.loader
                .executor()
                .unwrap_or(python_worker::NAMED_TASK_SOURCE)
        } else {
            python_worker::TASK_SOURCE
        };
        let executor = source_handle::seal(executor_source)?;
        let sdk = self.loader.sealed_sdk()?;
        task.as_object_mut().ok_or(REFUSED)?.remove("source_utf8");
        task["source_handle"] = source_handle::description(source)?;
        task["executor"] = json!({"source_handle": source_handle::description(executor_source)?,
            "source_digest": identity::blob_digest(executor_source.as_bytes())});
        task["authoring"] = self.loader.sdk_description().clone();
        if probe == ResolveProbe::Sdk {
            task["authoring"]["sha256"] =
                "sha256:0000000000000000000000000000000000000000000000000000000000000000".into();
        }
        task["callable"] = if probe == ResolveProbe::Role {
            json!({"module": pin[1]["consumer"]["module"], "qualname": pin[1]["consumer"]["qualname"]})
        } else {
            self.selector
        };
        task["native_resolve"] =
            json!({"fence": fence, "origin_digest": fence.invocation.revision});
        if invoke {
            let codecs = if let Some((input, _)) = &self.input {
                task["native_input"] = input.clone();
                json!({"result": pin[1]["consumer"]["codec"]})
            } else {
                pin[1]["producer"]["slots"].clone()
            };
            let slots = codecs.as_object().ok_or(REFUSED)?;
            if slots.len() != self.writers.len() {
                return Err(REFUSED);
            }
            let mut outputs = serde_json::Map::new();
            for (index, ((slot, codec), fd)) in slots.iter().zip(&self.writers).enumerate() {
                let stat = rustix::fs::fstat(fd).map_err(|_| REFUSED)?;
                outputs.insert(
                    slot.clone(),
                    json!({
                        "handle": {"slot":index, "codec":codec},
                        "identity":[stat.st_dev.to_string(), stat.st_ino.to_string()],
                    }),
                );
            }
            task["native_outputs"] = Value::Object(outputs);
        }
        let outputs = task.get("native_outputs").cloned();
        let challenge = event("channel")?;
        let challenge = challenge.trim_start_matches("channel:r128:");
        // This worker runs outside the namespace gate, so no namespace init
        // stops its task code when the host is lost. It arms a parent-death
        // SIGKILL against this pid before any task code and refuses if it was
        // already reparented. The signal follows the spawning thread: this
        // call spawns, then waits for or kills the child before it returns,
        // so the calling thread outlives the worker.
        let initial = json!({"binding":python_worker::binding_value(&binding),
            "profile_id":profile.profile_id,"challenge":challenge,"task":task,
            "parent_pid":std::process::id()});
        let mut budget = ipc::Budget::from_profile(profile)?;
        let mut remaining = budget
            .total_bytes
            .checked_sub(descriptor_count)
            .ok_or(REFUSED)?;
        let initial = ipc::encode_budgeted(&initial, budget, &mut remaining)?;
        let (mut parent, child_socket) = UnixStream::pair().map_err(|_| UNKNOWN)?;
        let argv0 = location.executable.to_str().ok_or(REFUSED)?;
        let deadline =
            (Instant::now() + budget.timeout).min(lease_deadline(evidence.lease_until_ms())?);
        #[cfg(all(target_os = "linux", feature = "named-decoder-fixture"))]
        let deadline = match &release {
            Release::Reviewed {
                deadline: cutoff, ..
            } => deadline.min(*cutoff),
            _ => deadline,
        };
        #[cfg(all(target_os = "linux", feature = "named-decoder-fixture"))]
        let reviewed = matches!(&release, Release::Reviewed { .. });
        #[cfg(not(all(target_os = "linux", feature = "named-decoder-fixture")))]
        let reviewed = false;
        left(deadline)?;
        let mut child = OwnedChild(
            location
                .command(&image, argv0)
                .args(["-I", "-S", "-c", python_worker::SOURCE])
                .env_clear()
                .current_dir(cwd)
                .stdin(Stdio::from(OwnedFd::from(child_socket)))
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .map_err(|_| UNKNOWN)?,
        );
        python_worker::write_until(&mut parent, &initial, deadline)?;
        for file in [&sdk, &project, &executor]
            .into_iter()
            .chain(&self.writers)
            .chain(self.input.iter().map(|(_, file)| file))
        {
            parent
                .set_write_timeout(Some(left(deadline)?))
                .map_err(|_| UNKNOWN)?;
            send_descriptor(&parent, file).map_err(|_| REFUSED)?;
        }
        budget.timeout = left(deadline)?;
        let mut receiver = ipc::BoundReceiver::new(
            parent.try_clone().map_err(|_| UNKNOWN)?,
            binding.clone(),
            Sender::Worker,
            ipc::Budget {
                total_bytes: remaining,
                ..budget
            },
        )?;
        let hello = receiver.receive(0).map_err(|_| REFUSED)?.envelope;
        remaining = remaining
            .checked_sub(receiver.counters().bytes_read())
            .ok_or(REFUSED)?;
        if hello["type"] != "HELLO"
            || hello["payload"]["entries"] != task_hello(capability, challenge)
        {
            return Err(REFUSED);
        }
        let accept = python_worker::envelope(
            &binding,
            "ACCEPT",
            task_accept(capability, profile),
            0,
            budget.limits,
        )?;
        python_worker::write_until(
            &mut parent,
            &ipc::encode_budgeted(&accept, budget, &mut remaining)?,
            deadline,
        )?;
        let approval = match release {
            Release::Fixture { before_release, .. } => {
                before_release()?;
                None
            }
            Release::Approved(approval) => Some(approval),
            #[cfg(all(target_os = "linux", feature = "named-decoder-fixture"))]
            Release::Reviewed { approval, .. } => Some(approval),
        };
        let live = self.authority.verify(native)?;
        if live.fence() != fence || live.origin_pin() != evidence.origin_pin() {
            return Err(REFUSED);
        }
        let release_deadline = deadline.min(lease_deadline(live.lease_until_ms())?);
        // Distinct from the native lease. The existing child frame carries a
        // no-later-than bound for project evaluation and body entry, not
        // authority to renew the claim or a deadline for native acceptance.
        let permission_until_ms = match approval {
            Some(consume) => {
                let role = match self.authority {
                    ProducerAuthority::Resolve(_) => return Err(REFUSED),
                    ProducerAuthority::Invoke(_) => SdkNamedRole::Producer,
                    ProducerAuthority::Consume(_) => SdkNamedRole::Consumer,
                };
                live.lease_until_ms().min(consume(SdkNamedRelease {
                    role,
                    fence: live.fence(),
                })?)
            }
            None => live.lease_until_ms(),
        };
        let send_deadline = release_deadline.min(lease_deadline(permission_until_ms)?);
        let mut fields = json!({"native_resolve": NativeResolvePermission {
            fence: live.fence(), lease_until_ms: permission_until_ms,
            origin_pin: pin.clone(), action,
        }});
        if let Some((input, _)) = &self.input {
            fields["native_resolve"]["input"] = input.clone();
        }
        if let Some(outputs) = outputs {
            fields["native_resolve"]["outputs"] = outputs;
        }
        if probe == ResolveProbe::Fence {
            fields["native_resolve"]["fence"]["worker_incarnation"] = "wrong-worker".into();
        }
        if probe == ResolveProbe::ExpiredFrame {
            fields["native_resolve"]["lease_until_ms"] = 1.into();
        }
        if probe == ResolveProbe::Action {
            fields["native_resolve"]["action"] = "invoke".into();
        }
        if probe == ResolveProbe::WorkspacePayload {
            // A syntactically valid workspace-shaped payload is still invalid
            // on this negotiated channel. These IDs have no workspace grant.
            let text = |value: &Value| json!({"tag":"text","value":value});
            fields = json!({
                "committed_permit_id":text(&json!("command:r128:00000000000000000000000000000000")),
                "plan_id":text(&json!("plan:sha256:0000000000000000000000000000000000000000000000000000000000000000")),
                "definition_id":text(&pin[1]["definition_id"]),
                "environment_id":text(&pin[1]["loader"]["environment_id"]),
                "input_bindings":{"tag":"map","entries":{}},
            });
        }
        let mut frame = if probe == ResolveProbe::WorkspacePayload {
            python_worker::envelope(&binding, "EXECUTE_PERMISSION", fields, 1, budget.limits)?
        } else {
            // The private resolve payload is checked by the negotiated child,
            // not accepted by the workspace's permission catalog.
            python_worker::frame(&binding, "EXECUTE_PERMISSION", fields, 1, budget.limits)?
        };
        if probe == ResolveProbe::Channel {
            frame["channel_id"] = event("channel")?.into();
        }
        let frame = ipc::encode_budgeted(&frame, budget, &mut remaining)?;
        python_worker::write_until(&mut parent, &frame, send_deadline).map_err(|_| UNKNOWN)?;
        if probe == ResolveProbe::LostResponse {
            // Observe channel closure but deliberately do not use the exit
            // status as a resolution receipt.
            parent
                .set_read_timeout(Some(left(release_deadline).map_err(|_| UNKNOWN)?))
                .map_err(|_| UNKNOWN)?;
            let _ = parent.read(&mut [0]);
            return Err(UNKNOWN);
        }
        let sizes = if invoke {
            let mut reply = ipc::BoundReceiver::new(
                parent.try_clone().map_err(|_| UNKNOWN)?,
                binding,
                Sender::Worker,
                ipc::Budget {
                    total_bytes: remaining,
                    timeout: left(release_deadline)?,
                    ..budget
                },
            )?;
            reply
                .receive(1)
                .map_err(|_| UNKNOWN)
                .and_then(|reply| reply_sizes(&reply.envelope))
        } else {
            Ok(BTreeMap::new())
        };
        // The reviewed fixture distinguishes an explicit child refusal from
        // an ambiguous exchange for its pre-body substitution probes only.
        let sizes = if reviewed { sizes } else { Ok(sizes?) };
        loop {
            left(release_deadline).map_err(|_| UNKNOWN)?;
            if let Some(exit) = child.0.try_wait().map_err(|_| UNKNOWN)? {
                return match exit.code() {
                    Some(0) => sizes.map(|sizes| (self.authority, sizes)),
                    Some(125) => Err(REFUSED),
                    _ => Err(UNKNOWN),
                };
            }
            thread::sleep(Duration::from_millis(2));
        }
    }
}

fn reply_sizes(frame: &Value) -> Result<BTreeMap<String, u64>, Error> {
    let entries = &frame["payload"]["entries"];
    if frame["type"] != "COMPLETION_PROPOSED"
        || entries.as_object().map(|v| v.len()) != Some(4)
        || entries["outcome"] != json!({"tag":"text","value":"SUCCEEDED"})
        || entries["effect_intent_ids"] != json!({"tag":"list","items":[]})
        || entries["diagnostic_id"] != json!({"tag":"null"})
    {
        return Err(REFUSED);
    }
    let mut sizes = BTreeMap::new();
    for slot in entries["output_slots"]["items"].as_array().ok_or(REFUSED)? {
        let fields = &slot["entries"];
        let name = fields["name"]["value"].as_str().ok_or(REFUSED)?;
        let size = fields["size"]["decimal"].as_str().ok_or(REFUSED)?;
        let size = flow_model::worker::unsigned(size)?;
        if fields.as_object().map(|v| v.len()) != Some(2)
            || fields["name"]["tag"] != "text"
            || fields["size"]["tag"] != "int"
            || sizes.insert(name.to_owned(), size).is_some()
        {
            return Err(REFUSED);
        }
    }
    Ok(sizes)
}
