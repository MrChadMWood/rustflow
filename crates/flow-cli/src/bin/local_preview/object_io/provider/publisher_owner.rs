//! One private, preassigned port from the mapped original caller to the
//! deployment owner. No SQL authority or credential is delivered to the caller.

use super::*;
use flow_store_postgres::owned_control::{PeerStartup, StartupAllowance};
use inventory::{InventoryError, Publication};
use rustix::{
    io::{FdFlags, fcntl_setfd},
    time::{ClockId, clock_gettime},
};
use serde::{Deserialize, Serialize};
use std::{
    io::{self, Read, Write},
    os::unix::process::CommandExt,
    os::{fd::AsFd, unix::net::UnixDatagram},
    process::Stdio,
};

const LOGIN: &str = "rf_publisher";
const MAX_FRAME: usize = 8192;
const PORT_BUDGET: Duration = Duration::from_secs(3);
const PEER_CASE: &str = "runner::object_io::provider::attempt_fenced_fixture::publisher_owner::ssh_restricted_publisher";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PublicationRequest {
    admission: Admission,
    confirmed_until_ms: i64,
    cutoff_ns: u64,
    record: String,
}

pub(super) fn with_user(mut config: tokio_postgres::Config, user: &str) -> tokio_postgres::Config {
    config.user(user);
    config
}

#[test]
#[ignore = "deployment setup subprocess for the mapped replacement fixture"]
fn replacement_provision() {
    assert_eq!(rustix::process::geteuid().as_raw(), 0);
    let (dir, config) = pg_endpoint();
    let starts = SqlStarts::new(2);
    let admin = || {
        starts.take().expect("fixture setup startup");
        connect_via(&dir, with_user(config.clone(), "postgres"))
    };
    let deployment = PostgresTasks::initialize_local_preview(admin())
        .unwrap()
        .deployment()
        .clone();
    let mut admin = admin();
    let mut tx = admin.transaction().unwrap();
    inventory::initialize(&mut tx).unwrap();
    tx.batch_execute("CREATE ROLE rf_native LOGIN;
        CREATE ROLE rf_discovery LOGIN;
        REVOKE ALL ON DATABASE fenced_0 FROM PUBLIC;
        GRANT CONNECT ON DATABASE fenced_0 TO rf_native, rf_discovery;
        GRANT USAGE ON SCHEMA flow_native_v1 TO rf_native, rf_discovery;
        GRANT SELECT ON ALL TABLES IN SCHEMA flow_native_v1 TO rf_native, rf_discovery;
        GRANT UPDATE (singleton) ON flow_native_v1.deployment TO rf_discovery;
        GRANT INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA flow_native_v1 TO rf_native;
        REVOKE INSERT, UPDATE, DELETE ON flow_native_v1.deployment, flow_native_v1.deployment_incarnation FROM rf_native;
        GRANT UPDATE (singleton) ON flow_native_v1.deployment TO rf_native;
        GRANT USAGE ON SCHEMA flow_prepared_ordinary_test TO rf_discovery;
        GRANT SELECT ON flow_prepared_ordinary_test.deployment, flow_prepared_ordinary_test.pin TO rf_discovery;")
        .unwrap();
    if let Some(path) = env::var_os("RF_M201_TLS_PROVISION") {
        tx.batch_execute("CREATE ROLE rf_renew; CREATE ROLE rf_accept; CREATE ROLE rf_oracle;
            GRANT CONNECT ON DATABASE fenced_0 TO rf_renew, rf_accept, rf_oracle;
            GRANT USAGE ON SCHEMA flow_native_v1 TO rf_renew, rf_accept, rf_oracle;
            GRANT SELECT ON ALL TABLES IN SCHEMA flow_native_v1 TO rf_renew, rf_accept, rf_oracle;
            GRANT UPDATE (singleton) ON flow_native_v1.deployment TO rf_oracle;
            GRANT INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA flow_native_v1 TO rf_renew, rf_accept;
            REVOKE INSERT, UPDATE, DELETE ON flow_native_v1.deployment, flow_native_v1.deployment_incarnation FROM rf_renew, rf_accept;
            GRANT UPDATE (singleton) ON flow_native_v1.deployment TO rf_renew, rf_accept;
            GRANT USAGE ON ALL SEQUENCES IN SCHEMA flow_native_v1 TO rf_native, rf_accept, rf_renew;").unwrap();
        let passwords: std::collections::BTreeMap<String, String> =
            serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        tx.batch_execute("SET LOCAL password_encryption='scram-sha-256'; SET LOCAL log_min_error_statement=panic").unwrap();
        for role in [
            "rf_native",
            "rf_renew",
            "rf_accept",
            "rf_discovery",
            "rf_oracle",
        ] {
            let password = &passwords[role];
            assert!(password.len() == 48 && password.bytes().all(|b| b.is_ascii_hexdigit()));
            assert!(
                tx.batch_execute(&format!("ALTER ROLE {role} LOGIN PASSWORD '{password}'"))
                    .is_ok(),
                "TLS fixture identity provisioning refused"
            );
        }
    }
    tx.commit().unwrap();
    let cluster: String = admin
        .query_one(
            "SELECT system_identifier::text FROM pg_control_system()",
            &[],
        )
        .unwrap()
        .get(0);
    println!("ASSIGNMENT_CLUSTER {cluster}");
    println!(
        "ASSIGNMENT_DEPLOYMENT {}",
        serde_json::to_string(&deployment).unwrap()
    );
}

fn monotonic_ns() -> u64 {
    let now = clock_gettime(ClockId::Monotonic);
    u64::try_from(now.tv_sec).unwrap() * 1_000_000_000 + u64::try_from(now.tv_nsec).unwrap()
}

fn remaining(until: Instant) -> io::Result<Duration> {
    let left = until.saturating_duration_since(Instant::now());
    if left.is_zero() {
        Err(io::ErrorKind::TimedOut.into())
    } else {
        Ok(left)
    }
}

fn send(port: &UnixDatagram, frame: &[u8], until: Instant) -> io::Result<()> {
    port.set_write_timeout(Some(remaining(until)?))?;
    if port.send(frame)? != frame.len() {
        return Err(io::ErrorKind::WriteZero.into());
    }
    remaining(until).map(|_| ())
}

fn recv(port: &UnixDatagram, frame: &mut [u8], until: Instant) -> io::Result<usize> {
    port.set_read_timeout(Some(remaining(until)?))?;
    let count = port.recv(frame)?;
    remaining(until)?;
    Ok(count)
}

pub(super) fn caller_port() -> UnixDatagram {
    // The trusted launcher assigns this endpoint as stdio, like the existing
    // provider control fixture. The task launch replaces stdio independently.
    let stdin = io::stdin();
    fcntl_setfd(stdin.as_fd(), FdFlags::CLOEXEC).unwrap();
    UnixDatagram::from(stdin.as_fd().try_clone_to_owned().unwrap())
}

pub(super) fn assigned_commit(port: &UnixDatagram, until: Instant) -> (String, u8) {
    let mut frame = [0; 66];
    assert_eq!(recv(port, &mut frame, until).unwrap(), 65);
    assert!(
        frame[..64]
            .iter()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
    );
    assert!(frame[64] != 0);
    (String::from_utf8(frame[..64].to_vec()).unwrap(), frame[64])
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AssignedScope {
    pub(super) commit: String,
    pub(super) fence: flow_model::native_task::Fence,
}

pub(super) fn bind_claim(
    port: &UnixDatagram,
    claim: &Admission,
    commit: &str,
    until: Instant,
) -> bool {
    let mut scope = AssignedScope {
        commit: commit.into(),
        fence: claim.fence.clone(),
    };
    if assignment_fault() == "mismatch" {
        scope.commit.replace_range(..1, "x");
    }
    let frame = serde_json::to_vec(&scope).unwrap();
    assert!(frame.len() <= MAX_FRAME);
    let mut reply = [0; 2];
    send(port, &frame, until)
        .and_then(|()| recv(port, &mut reply, until))
        .is_ok_and(|count| count == 1 && reply[0] == b'A')
}

pub(super) fn assignment_fault() -> String {
    env::var("NATIVE_PROVIDER_FIXTURE_ASSIGNMENT_FAULT").unwrap_or_default()
}

#[test]
#[ignore = "distinct mapped Unix peer for the authenticated publication fixture"]
fn ssh_restricted_publisher() {
    assert_eq!(rustix::process::geteuid().as_raw(), 31);
    let cutoff: u64 = env::var("RF_M201_SSH_LOCAL_CUTOFF_NS")
        .unwrap()
        .parse()
        .unwrap();
    let until = Instant::now() + Duration::from_nanos(cutoff.saturating_sub(monotonic_ns()));
    let (dir, config) = pg_endpoint();
    let socket = dir.join(".s.PGSQL.5432");
    let config = with_user(config, LOGIN);
    assert_eq!(env::var("RF_M201_SSH_PUBLISH_STARTS").as_deref(), Ok("1"));
    let mut bytes = Vec::new();
    io::stdin().take(4097).read_to_end(&mut bytes).unwrap();
    let prepared = PreparedOrdinary::decode(&bytes).unwrap();
    let mut allowance = StartupAllowance::provisioned_once();
    let result = inventory::publish_bound(
        PeerStartup::guarded(&socket, &config, &mut allowance),
        &prepared,
        until,
    );
    assert!(allowance.is_spent());
    if matches!(result, Ok(Publication::Fresh)) {
        println!("RF_SSH_PEER_FRESH");
    }
}

fn publish_ssh_peer(
    prepared: &PreparedOrdinary,
    until: Instant,
) -> Result<Publication, InventoryError> {
    let ns = monotonic_ns().saturating_add(
        u64::try_from(
            remaining(until)
                .map_err(|_| InventoryError::Unacknowledged)?
                .as_nanos(),
        )
        .unwrap(),
    );
    // The scoped descriptor was opened on the DB host, not sent over SSH.
    // Explicitly preserve it for this one privilege-dropped child.
    let mut child = Command::new("/usr/bin/timeout")
        .args(["-k", "0.1s", "2s"])
        .uid(31)
        .gid(31)
        .arg(env::current_exe().unwrap())
        .args(["--ignored", "--exact", PEER_CASE, "--nocapture"])
        .env_clear()
        .env(
            "NATIVE_PROVIDER_FIXTURE_PG_FD",
            env::var_os("NATIVE_PROVIDER_FIXTURE_PG_FD").unwrap(),
        )
        .env(
            "NATIVE_PROVIDER_FIXTURE_PG_DB",
            env::var_os("NATIVE_PROVIDER_FIXTURE_PG_DB").unwrap(),
        )
        .env("RF_M201_SSH_LOCAL_CUTOFF_NS", ns.to_string())
        .env("RF_M201_SSH_PUBLISH_STARTS", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| InventoryError::Unacknowledged)?;
    let written = child.stdin.take().unwrap().write_all(
        &prepared
            .canonical_bytes()
            .map_err(|_| InventoryError::InvalidRecord)?,
    );
    let output = child
        .wait_with_output()
        .map_err(|_| InventoryError::Unacknowledged)?;
    if written.is_ok()
        && output.status.success()
        && Instant::now() < until
        && output
            .stdout
            .split(|b| *b == b'\n')
            .filter(|l| *l == b"RF_SSH_PEER_FRESH")
            .count()
            == 1
    {
        Ok(Publication::Fresh)
    } else {
        Err(InventoryError::Unacknowledged)
    }
}

pub(super) fn publish(
    port: UnixDatagram,
    upload: &UploadedReturn<'_>,
    prepared: &PreparedOrdinary,
) -> Result<Publication, InventoryError> {
    let (admission, window) = upload
        .publication_authority()
        .ok_or(InventoryError::Denied)?;
    if prepared.envelope().0.fence != admission.fence {
        return Err(InventoryError::Denied);
    }
    let until = window.io_deadline().min(Instant::now() + PORT_BUDGET);
    let sampled_ns = monotonic_ns();
    let left = remaining(until).map_err(|_| InventoryError::Denied)?;
    let record = prepared
        .canonical_bytes()
        .map_err(|_| InventoryError::InvalidRecord)?;
    let frame = serde_json::to_vec(&PublicationRequest {
        admission: admission.clone(),
        confirmed_until_ms: window.acknowledged_cutoffs().0,
        cutoff_ns: sampled_ns + u64::try_from(left.as_nanos()).unwrap(),
        record: String::from_utf8(record).map_err(|_| InventoryError::InvalidRecord)?,
    })
    .map_err(|_| InventoryError::InvalidRecord)?;
    if frame.len() > MAX_FRAME {
        return Err(InventoryError::InvalidRecord);
    }
    let mut reply = [0; 2];
    let publication = send(&port, &frame, until)
        .and_then(|()| recv(&port, &mut reply, until))
        .map_err(|_| InventoryError::Unacknowledged)
        .and_then(|count| match (count, reply[0]) {
            (1, b'F') => Ok(Publication::Fresh),
            (1, b'R') => Ok(Publication::ExactRepeat),
            _ => Err(InventoryError::Unacknowledged),
        });
    let _ = port.shutdown(std::net::Shutdown::Both);
    publication
}

#[test]
#[ignore = "one-shot deployment publisher subprocess for the mapped replacement fixture"]
fn replacement_publisher() {
    assert_eq!(rustix::process::geteuid().as_raw(), 0);
    let port = caller_port();
    let (dir, config) = pg_endpoint();
    let socket = dir.join(".s.PGSQL.5432");
    let issuer = with_user(config.clone(), "postgres");
    let config = with_user(config, LOGIN);
    let ssh_cutoff = env::var("RF_M201_SSH_LOCAL_CUTOFF_NS").ok();
    let cutoff_ns = ssh_cutoff.as_ref().map_or_else(
        || {
            env::var("NATIVE_PROVIDER_FIXTURE_CUTOFF")
                .unwrap()
                .parse::<u64>()
                .unwrap()
                * 1_000_000_000
        },
        |value| value.parse().unwrap(),
    );
    let deadline =
        |ns: u64| Instant::now() + Duration::from_nanos(ns.saturating_sub(monotonic_ns()));
    let mut frame = [0; MAX_FRAME + 1];
    let mut until = deadline(cutoff_ns);
    let scope: AssignedScope =
        serde_json::from_str(&env::var("NATIVE_PROVIDER_FIXTURE_ASSIGNED_SCOPE").unwrap()).unwrap();
    let starts = SqlStarts::new(
        env::var("NATIVE_PROVIDER_FIXTURE_ISSUER_STARTS")
            .unwrap()
            .parse()
            .unwrap(),
    );
    let mut bound_scope = None;
    let publication = (|| {
        send(&port, b"A", until).map_err(|_| InventoryError::Unacknowledged)?;
        let len = recv(&port, &mut frame, until).map_err(|_| InventoryError::Unacknowledged)?;
        if len > MAX_FRAME {
            return Err(InventoryError::Denied);
        }
        let request: PublicationRequest =
            serde_json::from_slice(&frame[..len]).map_err(|_| InventoryError::InvalidRecord)?;
        until = until
            .min(deadline(request.cutoff_ns))
            .min(Instant::now() + PORT_BUDGET);
        if request.admission.fence != scope.fence || scope.fence.invocation.task != "produce" {
            return Err(InventoryError::Denied);
        }
        let prepared = PreparedOrdinary::decode(request.record.as_bytes())
            .map_err(|_| InventoryError::InvalidRecord)?;
        if prepared.envelope().0.commit != scope.commit
            || prepared.envelope().0.fence != scope.fence
        {
            return Err(InventoryError::Denied);
        }
        starts.take().ok_or(InventoryError::Denied)?;
        let mut allocation = StartupAllowance::provisioned_once();
        inventory::allocate_original_publisher(
            PeerStartup::guarded(&socket, &issuer, &mut allocation),
            LOGIN,
            &request.admission,
            request.confirmed_until_ms,
            &scope.commit,
            &prepared,
            until.min(Instant::now() + SQL_BUDGET),
        )?;
        let fence = request.admission.fence;
        bound_scope = Some((fence.deployment, fence.attempt));
        let publish = |path| {
            starts.take().ok_or(InventoryError::Denied)?;
            if ssh_cutoff.is_some() {
                return publish_ssh_peer(&prepared, until.min(Instant::now() + SQL_BUDGET));
            }
            inventory::publish_bound(
                PeerStartup::guarded(path, &config, &mut StartupAllowance::provisioned_once()),
                &prepared,
                until.min(Instant::now() + SQL_BUDGET),
            )
        };
        if publication_lost() {
            withhold_commit(Path::new("publication.sock"), &socket, 1, || {
                publish(Path::new("publication.sock"))
            })
        } else {
            publish(&socket)
        }
    })();
    // Separate bounded retirement after acknowledged allocation, even if
    // publication is ambiguous. If allocation was unacknowledged, report
    // unknown. A replacement owner can reconcile by exact original scope.
    if let Some((deployment, attempt)) = bound_scope {
        starts.take().expect("assigned retirement startup");
        let mut retirement = StartupAllowance::provisioned_once();
        inventory::retire_bound_publisher(
            PeerStartup::guarded(&socket, &issuer, &mut retirement),
            &deployment,
            &attempt,
            &scope.commit,
            deadline(cutoff_ns).min(Instant::now() + SQL_BUDGET),
        )
        .unwrap();
    }
    let reply = match publication {
        Ok(Publication::Fresh) => b"F",
        Ok(Publication::ExactRepeat) => b"R",
        Err(_) => b"U",
    };
    let _ = send(&port, reply, until);
}
