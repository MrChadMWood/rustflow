//! One launch grant, one named native claim. No discovery or retry loop.

use super::{
    Graph,
    admission::{Limits, LocalAdmission, provider_handoff::ProviderHandoff},
    child,
    lease::postgres::{CONTROL_FDS, ReservedControl},
    object_io::provider::ProviderObjects,
    provider_attempt::{self, Authority, Staged},
    recovery::prepared_ordinary::{self, PreparedOrdinary, inventory},
    wire::Plan,
};
use flow_model::{
    identity::blob_digest,
    native_task::{Completion, Deployment, InvocationId, OutcomeStatus, valid_key},
    ordinary_object::CodecId,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_runtime::provider_read::ProviderReadRoles;
use flow_store_postgres::owned_control::{
    Acceptance, FixtureEndpoint, ProvisionedTls, StartupAllowance, claim_ordinary_once_tls,
};
use rustix::{
    io::{FdFlags, fcntl_setfd},
    net::{
        self, RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, ReturnFlags, SocketType,
        sockopt,
    },
    time::{ClockId, clock_gettime},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    io::{self, IoSliceMut},
    mem::MaybeUninit,
    net::SocketAddr,
    os::{
        fd::{AsFd, OwnedFd},
        unix::net::UnixDatagram,
    },
    path::PathBuf,
    time::{Duration, Instant},
};

type Result<T> = std::result::Result<T, ()>;
const SQL: Duration = Duration::from_millis(900);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Grant {
    plan: String,
    plan_sha256: String,
    decoder_sha256: String,
    invocation: InvocationId,
    deployment: Deployment,
    worker: String,
    commit: String,
    cutoff_ns: u64,
    lease_ms: u32,
    ticket: [u8; 16],
    bucket: String,
    provider_path: PathBuf,
    provider_uid: u32,
    task_uid: u32,
    startup_budget: StartupBudget,
    stage_bytes: u64,
    fds: u64,
    address: SocketAddr,
    server_name: String,
    database: String,
    ca_der: Vec<u8>,
    claim: Login,
    renewal: Login,
    acceptance: Login,
    discovery: Login,
    replay: Login,
}

#[derive(Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct StartupBudget {
    renewal: u8,
    claim: u8,
    discovery: u8,
    replay: u8,
    acceptance: u8,
}

struct OperationStarts {
    renewal: StartupAllowance,
    claim: StartupAllowance,
    predecessor: Option<PredecessorStarts>,
    acceptance: StartupAllowance,
}

struct PredecessorStarts {
    discovery: StartupAllowance,
    replay: StartupAllowance,
}

impl StartupBudget {
    // Import only the exact suballocation of the durable debit for the
    // selected graph entry. There is no pool to draw replacement starts from.
    fn import(&self, predecessors: usize) -> Result<OperationStarts> {
        let input = match predecessors {
            0 => 0,
            1 => 1,
            _ => return Err(()),
        };
        if *self
            != (Self {
                renewal: 1,
                claim: 1,
                discovery: input,
                replay: input,
                acceptance: 1,
            })
        {
            return Err(());
        }
        Ok(OperationStarts {
            renewal: StartupAllowance::provisioned_once(),
            claim: StartupAllowance::provisioned_once(),
            predecessor: (input == 1).then(|| PredecessorStarts {
                discovery: StartupAllowance::provisioned_once(),
                replay: StartupAllowance::provisioned_once(),
            }),
            acceptance: StartupAllowance::provisioned_once(),
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Login {
    role: String,
    password: String,
}

impl Grant {
    fn endpoint<'a>(&'a self, login: &'a Login) -> ProvisionedTls<'a> {
        ProvisionedTls {
            address: self.address,
            server_name: &self.server_name,
            ca_der: &self.ca_der,
            database: &self.database,
            role: &login.role,
            password: login.password.as_bytes(),
        }
    }
}

fn timeout(until: Instant) -> Result<Duration> {
    let duration = until.saturating_duration_since(Instant::now());
    if duration.is_zero() {
        Err(())
    } else {
        Ok(duration)
    }
}

fn socket(fd: &impl AsFd, kind: SocketType, uid: u32, gid: u32) -> Result<()> {
    let peer = sockopt::socket_peercred(fd).map_err(|_| ())?;
    if sockopt::socket_type(fd) != Ok(kind)
        || sockopt::socket_domain(fd) != Ok(net::AddressFamily::UNIX)
        || (peer.uid.as_raw(), peer.gid.as_raw()) != (uid, gid)
    {
        return Err(());
    }
    Ok(())
}

fn receive(uid: u32, gid: u32) -> Result<(Grant, [OwnedFd; 3])> {
    let stdin = io::stdin();
    socket(&stdin, SocketType::SEQPACKET, uid, gid)?;
    fcntl_setfd(&stdin, FdFlags::CLOEXEC).map_err(|_| ())?;
    sockopt::set_socket_timeout(&stdin, sockopt::Timeout::Recv, Some(Duration::from_secs(2)))
        .map_err(|_| ())?;
    let mut bytes = vec![0; 128 * 1024];
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(3))];
    let mut rights = RecvAncillaryBuffer::new(&mut space);
    let msg = net::recvmsg(
        &stdin,
        &mut [IoSliceMut::new(&mut bytes)],
        &mut rights,
        RecvFlags::CMSG_CLOEXEC,
    )
    .map_err(|_| ())?;
    if msg.bytes == 0
        || msg
            .flags
            .intersects(ReturnFlags::TRUNC | ReturnFlags::CTRUNC)
    {
        return Err(());
    }
    let mut messages = rights.drain();
    let Some(RecvAncillaryMessage::ScmRights(fds)) = messages.next() else {
        return Err(());
    };
    let fds = fds.collect::<Vec<_>>().try_into().map_err(|_| ())?;
    if messages.next().is_some() {
        return Err(());
    }
    Ok((
        serde_json::from_slice(&bytes[..msg.bytes]).map_err(|_| ())?,
        fds,
    ))
}

fn exchange(
    port: &UnixDatagram,
    request: &impl Serialize,
    expected: u8,
    until: Instant,
) -> Result<()> {
    let frame = serde_json::to_vec(request).map_err(|_| ())?;
    if frame.len() > 8192 {
        return Err(());
    }
    port.set_write_timeout(Some(timeout(until)?))
        .map_err(|_| ())?;
    if port.send(&frame).map_err(|_| ())? != frame.len() {
        return Err(());
    }
    port.set_read_timeout(Some(timeout(until)?))
        .map_err(|_| ())?;
    let mut reply = [0; 2];
    if port.recv(&mut reply).map_err(|_| ())? != 1 || reply[0] != expected {
        return Err(());
    }
    timeout(until)?;
    Ok(())
}

fn read_shared_plan(bytes: &[u8]) -> Result<Plan> {
    let plan = Plan::read(bytes).map_err(|_| ())?;
    // Local managed retry also uses this parser. The shared operator route
    // does not support retry, even when declared on an unselected task.
    if plan.tasks.iter().any(|task| task.retry.is_some()) {
        return Err(());
    }
    Ok(plan)
}

#[cfg(test)]
#[allow(
    clippy::items_after_test_module,
    reason = "keep the shared entry point below its helpers"
)]
mod tests {
    use super::*;
    use serde_json::json;

    fn two_task_plan() -> serde_json::Value {
        json!({
            "version": 1, "source": "...", "artifacts": true,
            "tasks": [
                {"name": "producer", "inputs": {},
                 "output_codec": {"id": "json", "version": 1, "max_bytes": 4096}},
                {"name": "consumer", "inputs": {"value": "producer"},
                 "output_codec": {"id": "json", "version": 1, "max_bytes": 4096}}
            ]
        })
    }

    #[test]
    fn startup_budget_matches_selected_graph_and_never_replenishes() {
        let raw = two_task_plan().to_string();
        let plan = read_shared_plan(raw.as_bytes()).unwrap();
        let graph = Graph::new(&plan).unwrap();
        for (name, input) in [("producer", 0), ("consumer", 1)] {
            let entry = graph
                .entries
                .iter()
                .find(|entry| entry.task.name == name)
                .unwrap();
            let count = entry.predecessors.len();
            assert_eq!(count, input);
            let exact = json!({"renewal": 1, "claim": 1, "discovery": input,
                               "replay": input, "acceptance": 1});
            let validate = |value| {
                serde_json::from_value::<StartupBudget>(value)
                    .map_err(|_| ())?
                    .import(count)
            };
            let mut starts = validate(exact.clone()).unwrap();
            assert_eq!(starts.predecessor.is_some(), input == 1);

            // No dial: exercise the exact spend primitive used by transport.
            // Each second spend fails while other operations still have starts.
            let until = Instant::now() + Duration::from_secs(5);
            let spend_once = |start: &mut StartupAllowance| {
                assert!(!start.is_spent());
                start.begin(until).unwrap();
                assert!(matches!(
                    start.begin(until),
                    Err(flow_store_postgres::Error::StartupExhausted)
                ));
            };
            spend_once(&mut starts.claim);
            if let Some(input) = starts.predecessor.as_mut() {
                spend_once(&mut input.discovery);
                spend_once(&mut input.replay);
            }
            spend_once(&mut starts.renewal);
            spend_once(&mut starts.acceptance);

            for role in ["renewal", "claim", "discovery", "replay", "acceptance"] {
                let mut missing = exact.clone();
                missing.as_object_mut().unwrap().remove(role);
                assert!(validate(missing).is_err(), "missing {role}");
                let mut wrong = exact.clone();
                wrong[role] = if exact[role] == json!(0) {
                    json!(1)
                } else {
                    json!(0)
                };
                assert!(validate(wrong).is_err(), "wrong count for {role}");
            }
            let mut shifted = exact.clone();
            shifted["acceptance"] = json!(0);
            shifted["claim"] = json!(2);
            assert!(validate(shifted).is_err(), "same total, wrong operations");
            let mut extra = exact.clone();
            extra["issuer"] = json!(1);
            assert!(validate(extra).is_err());
            assert!(validate(json!(3 + 2 * input)).is_err());
            let budget = serde_json::from_value::<StartupBudget>(exact).unwrap();
            assert!(budget.import(1 - count).is_err());
            assert!(budget.import(2).is_err());
        }
    }

    #[test]
    fn shared_plan_refuses_retry_on_any_task() {
        let plan = two_task_plan();
        assert!(read_shared_plan(plan.to_string().as_bytes()).is_ok());

        // A launcher can select the producer alone, but the consumer is still
        // part of its exact plan. Exercise each location and retry spelling.
        for (index, name) in ["producer", "consumer"].into_iter().enumerate() {
            for retry in [
                json!({"delay_ms": 250}),
                json!({"delay_ms": 250, "max_retries": 1, "backoff": "fixed"}),
                json!({"delay_ms": 250, "max_retries": 3, "backoff": "exponential"}),
            ] {
                let mut declared = plan.clone();
                declared["tasks"][index]["retry"] = retry;
                let raw = declared.to_string();
                assert!(
                    Plan::read(raw.as_bytes())
                        .unwrap()
                        .tasks
                        .iter()
                        .any(|task| task.name == name && task.retry.is_some())
                );
                assert!(read_shared_plan(raw.as_bytes()).is_err(), "{declared}");
            }
        }
    }
}

pub(crate) fn run() -> Result<()> {
    let mut args = std::env::args().skip(1);
    if args.next().as_deref() != Some("--assigned-stdio") {
        return Err(());
    }
    let uid = args.next().ok_or(())?.parse().map_err(|_| ())?;
    let gid = args.next().ok_or(())?.parse().map_err(|_| ())?;
    let caller = rustix::process::geteuid().as_raw();
    if args.next().is_some() || caller == uid || caller == 0 {
        return Err(());
    }
    // A trusted launcher closes all non-stdio descriptors at exec. Refuse
    // extras rather than treating any inherited descriptor as authority.
    let inherited = std::fs::read_dir("/proc/self/fd")
        .map_err(|_| ())?
        .map(|entry| entry.map(|e| e.path()))
        .collect::<io::Result<Vec<_>>>()
        .map_err(|_| ())?;
    if inherited.iter().any(|fd| {
        !matches!(
            fd.file_name().and_then(|n| n.to_str()),
            Some("0" | "1" | "2")
        ) && fd.read_link().is_ok()
    }) {
        return Err(());
    }
    let (g, [task, provider, publisher]) =
        receive(uid, gid).inspect_err(|_| eprintln!("shared worker: launcher grant refused"))?;
    socket(&task, SocketType::SEQPACKET, uid, gid)?;
    socket(&provider, SocketType::SEQPACKET, uid, gid)?;
    socket(&publisher, SocketType::DGRAM, uid, gid)?;
    if g.provider_uid == g.task_uid
        || [0, caller, uid]
            .iter()
            .any(|id| *id == g.provider_uid || *id == g.task_uid)
        || ![&g.worker, &g.commit].into_iter().all(|v| valid_key(v))
        || !g.provider_path.is_absolute()
        || blob_digest(g.plan.as_bytes()) != g.plan_sha256
        || !flow_model::native_task::valid_digest(&g.decoder_sha256)
        || !(11_000..=35_000).contains(&g.lease_ms)
        || !(128..=1024).contains(&g.fds)
        || g.stage_bytes > 256 * 1024 * 1024
    {
        return Err(());
    }
    let handoff = ProviderHandoff {
        rendezvous: provider,
        ticket: g.ticket,
        cutoff_ns: g.cutoff_ns,
    };
    let cutoff = handoff.deadline().map_err(|_| ())?;
    if timeout(cutoff)? > Duration::from_secs(30) {
        return Err(());
    }
    let plan = read_shared_plan(g.plan.as_bytes())?;
    let graph = Graph::new(&plan).map_err(|_| ())?;
    let objects = graph.objects.as_ref().ok_or(())?;
    let entry = graph
        .entries
        .iter()
        .find(|e| e.invocation.id == g.invocation)
        .ok_or(())?;
    if entry.task.output_codec.is_none()
        || !entry.task.after.is_empty()
        || objects.outputs.values().any(|c| c.id != CodecId::Json)
        || entry
            .task
            .inputs
            .values()
            .any(|name| !objects.outputs.contains_key(name))
    {
        return Err(());
    }
    let mut starts = g.startup_budget.import(entry.predecessors.len())?;
    let pool = LocalAdmission::new(Limits {
        tasks: 1,
        stage_bytes: g.stage_bytes,
        fds: g.fds,
        providers: 1,
        control_slots: 4,
        control_fds: 32,
        attempt_fds: 24,
        provider_fds: 24,
    })
    .map_err(|_| ())?;
    let binding = ProviderObjects::new(
        &g.provider_path.join("put"),
        &g.provider_path.join("get"),
        ProviderReadRoles {
            caller_uid: caller,
            provider_uid: g.provider_uid,
            task_uid: g.task_uid,
        },
        &g.deployment.namespace,
        &g.bucket,
    )
    .map_err(|_| ())?;
    let control = ReservedControl::attach_tls(
        &pool,
        &g.endpoint(&g.renewal),
        &mut starts.renewal,
        g.deployment.clone(),
        cutoff,
    )
    .map_err(|_| eprintln!("shared worker: renewal attach unconfirmed"))?;
    let attempt = provider_attempt::claim_with(&pool, entry, objects, |id| {
        claim_ordinary_once_tls(
            &g.endpoint(&g.claim),
            &mut starts.claim,
            &g.deployment,
            id,
            &g.worker,
            g.lease_ms,
            cutoff.min(Instant::now() + SQL),
        )
    })
    .map_err(|_| eprintln!("shared worker: no usable claim acknowledgement"))?
    .ok_or(())?;
    let claim = attempt.admission();
    if claim.fence.deployment != g.deployment || claim.fence.worker_incarnation != g.worker {
        return Err(());
    }
    let port = UnixDatagram::from(publisher);
    exchange(
        &port,
        &serde_json::json!({"commit": g.commit, "fence": claim.fence}),
        b'A',
        cutoff.min(Instant::now() + Duration::from_secs(3)),
    )
    .inspect_err(|_| eprintln!("shared worker: scope bind unconfirmed"))?;
    let mut inputs = BTreeMap::new();
    for pin in &claim.predecessors {
        let predecessor = starts.predecessor.as_mut().ok_or(())?;
        pool.try_control(CONTROL_FDS).map_err(|_| ())?.retain();
        let until = cutoff.min(Instant::now() + SQL);
        let prepared = inventory::reopen(
            FixtureEndpoint::Tls(&g.endpoint(&g.discovery), &mut predecessor.discovery),
            &g.deployment,
            &pin.commit,
            until,
        )
        .map_err(|_| ())?
        .ok_or(())?;
        let mut replay = Acceptance::attach_tls(
            &g.endpoint(&g.replay),
            &mut predecessor.replay,
            g.deployment.clone(),
            until,
        )
        .map_err(|_| ())?;
        inputs.insert(
            entry.predecessors[0].as_str(), // check_claim matched the ordered names
            prepared_ordinary::resolve_claimed_input(&prepared, claim, pin, &mut replay, until)
                .map_err(|_| ())?
                .clone(),
        );
    }
    let launcher = child::DeploymentExchange::receive_connected(
        task,
        uid,
        gid,
        timeout(cutoff)?.min(Duration::from_secs(3)),
        &child::TaskLaunchBinding {
            plan_sha256: g.plan_sha256.clone(),
            invocation: g.invocation.clone(),
            deployment: g.deployment.clone(),
            worker: g.worker.clone(),
            commit: g.commit.clone(),
            cutoff_ns: g.cutoff_ns,
            decoder_sha256: g.decoder_sha256.clone(),
        },
    )
    .map_err(|_| eprintln!("shared worker: task endpoint handoff refused"))?;
    let Staged::Uploaded(upload) = provider_attempt::stage_with(
        attempt,
        (BTreeMap::new(), inputs),
        (&binding, handoff),
        (
            child::Launch::DeploymentFixture(&launcher),
            Authority::Renewable(Box::new(control), g.lease_ms),
        ),
    )
    .map_err(|error| {
        eprintln!(
            "shared worker: preparation failed: {}",
            match error {
                provider_attempt::Failure::Admission(_) => "provisioning",
                provider_attempt::Failure::ChildOrAuthority(super::Error::RetainedDecoder) =>
                    "retained decoder compatibility not verified",
                provider_attempt::Failure::ChildOrAuthority(_) => "task exchange or authority",
                provider_attempt::Failure::Stage(_) => "stage",
                provider_attempt::Failure::BodyFailed => "task body",
                provider_attempt::Failure::Upload(_) => "upload",
                provider_attempt::Failure::OutputUnverified => "verification",
                provider_attempt::Failure::CleanupUnconfirmed => "cleanup",
            }
        )
    })?
    else {
        return Err(());
    };
    let (claim, window) = upload.publication_authority().ok_or(())?;
    let bundle = ResultBundle::new(
        &g.deployment.namespace,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(upload.reference().clone())),
            outputs: vec![],
            checks: vec![],
        },
    )
    .map_err(|_| ())?;
    let prepared = PreparedOrdinary::new(
        Completion {
            fence: claim.fence.clone(),
            commit: g.commit.clone(),
            status: OutcomeStatus::Succeeded,
            outcome: bundle.outcome_digest(),
        },
        bundle,
    )
    .map_err(|_| ())?;
    let until = cutoff
        .min(window.io_deadline())
        .min(Instant::now() + Duration::from_secs(3));
    let now = clock_gettime(ClockId::Monotonic);
    let cutoff_ns = (now.tv_sec as u64 * 1_000_000_000 + now.tv_nsec as u64)
        .saturating_add(timeout(until)?.as_nanos() as u64);
    exchange(
        &port,
        &serde_json::json!({"admission": claim, "confirmed_until_ms": window.acknowledged_cutoffs().0,
        "cutoff_ns": cutoff_ns, "record": String::from_utf8(prepared.canonical_bytes().map_err(|_| ())?).map_err(|_| ())?}),
        b'F',
        until,
    ).inspect_err(|_| eprintln!("shared worker: publication unconfirmed"))?;
    pool.try_control(CONTROL_FDS).map_err(|_| ())?.retain();
    let until = cutoff.min(window.io_deadline());
    let mut accept = Acceptance::attach_tls(
        &g.endpoint(&g.acceptance),
        &mut starts.acceptance,
        g.deployment.clone(),
        until.min(Instant::now() + SQL),
    )
    .map_err(|_| ())?;
    let (completion, bundle) = prepared.envelope();
    upload
        .complete_owned(
            &mut accept,
            completion,
            bundle,
            until.min(Instant::now() + SQL),
            until,
        )
        .map_err(|_| ())?;
    Ok(())
}
