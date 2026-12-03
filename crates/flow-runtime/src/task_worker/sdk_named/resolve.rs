//! A private, one-child use of the existing bootstrap task channel.

use super::super::{task_accept, task_hello};
use super::SdkNamedPreImport;
use crate::{ipc, python_worker, sdk_bundle::send_descriptor, source_handle};
use flow_model::{
    Error, identity,
    native_task::Fence,
    profile::OperationalProfile,
    worker::{Binding, Sender},
};
use flow_store::native_task::SqliteTaskStore;
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    fs::File,
    io::Read,
    os::{fd::OwnedFd, unix::net::UnixStream},
    path::Path,
    process::{Child, Stdio},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const CAPABILITY: &str = "task.native-resolve.v1";
const REFUSED: Error = Error("NAMED_NATIVE_PREIMPORT_REFUSED");
const UNKNOWN: Error = Error("NAMED_RESOLVE_UNKNOWN");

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

impl SdkNamedPreImport<'_> {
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
        let evidence = self.bound.verify(native).map_err(|_| REFUSED)?;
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
            || location.hello()?["paths"] != self.loader.package().description()["python_paths"]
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
        source_handle::admit_payloads(source, 3, profile)?;
        let project = source_handle::seal(source)?;
        let executor_source = python_worker::TASK_SOURCE;
        let executor = source_handle::seal(executor_source)?;
        let sdk = self.loader.package().sealed_file()?;
        task.as_object_mut().ok_or(REFUSED)?.remove("source_utf8");
        task["source_handle"] = source_handle::description(source)?;
        task["executor"] = json!({"source_handle": source_handle::description(executor_source)?,
            "source_digest": identity::blob_digest(executor_source.as_bytes())});
        task["authoring"] = self.loader.package().description().clone();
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
        let challenge = event("channel")?;
        let challenge = challenge.trim_start_matches("channel:r128:");
        let initial = json!({"binding":python_worker::binding_value(&binding),
            "profile_id":profile.profile_id,"challenge":challenge,"task":task});
        let mut budget = ipc::Budget::from_profile(profile)?;
        let mut remaining = budget.total_bytes.checked_sub(3).ok_or(REFUSED)?;
        let initial = ipc::encode_budgeted(&initial, budget, &mut remaining)?;
        let (mut parent, child_socket) = UnixStream::pair().map_err(|_| UNKNOWN)?;
        let argv0 = location.executable.to_str().ok_or(REFUSED)?;
        let deadline =
            (Instant::now() + budget.timeout).min(lease_deadline(evidence.lease_until_ms())?);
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
        for file in [&sdk, &project, &executor] {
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
            || hello["payload"]["entries"] != task_hello(CAPABILITY, challenge)
        {
            return Err(REFUSED);
        }
        let accept = python_worker::envelope(
            &binding,
            "ACCEPT",
            task_accept(CAPABILITY, profile),
            0,
            budget.limits,
        )?;
        python_worker::write_until(
            &mut parent,
            &ipc::encode_budgeted(&accept, budget, &mut remaining)?,
            deadline,
        )?;
        before_release()?;
        let live = self.bound.verify(native).map_err(|_| REFUSED)?;
        let release_deadline = deadline.min(lease_deadline(live.lease_until_ms())?);
        let mut fields = json!({"native_resolve": NativeResolvePermission {
            fence: live.fence(), lease_until_ms: live.lease_until_ms(),
            origin_pin: pin.clone(), action: "resolve_producer_only",
        }});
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
        python_worker::write_until(&mut parent, &frame, release_deadline).map_err(|_| UNKNOWN)?;
        if probe == ResolveProbe::LostResponse {
            // Observe channel closure but deliberately do not use the exit
            // status as a resolution receipt.
            parent
                .set_read_timeout(Some(left(release_deadline).map_err(|_| UNKNOWN)?))
                .map_err(|_| UNKNOWN)?;
            let _ = parent.read(&mut [0]);
            return Err(UNKNOWN);
        }
        loop {
            left(release_deadline).map_err(|_| UNKNOWN)?;
            if let Some(exit) = child.0.try_wait().map_err(|_| UNKNOWN)? {
                return match exit.code() {
                    Some(0) => Ok(()),
                    Some(125) => Err(REFUSED),
                    _ => Err(UNKNOWN),
                };
            }
            thread::sleep(Duration::from_millis(2));
        }
    }
}
