use flow_core::worker_policy::Ineligible;
use flow_model::native_task::{Deployment, InvocationId, Rejection, valid_key};
use flow_store::native_task::{
    RetainedPlacementExplanation, RetainedPlacementStatus, RuntimeCompatibility,
};
use flow_store_postgres::{Error, PlacementDenial, PostgresTasks};
use postgres::{Config, NoTls, config::SslMode};
use rustix::fs::{Mode, OFlags};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    fs::{self, File, Metadata},
    io::{Read, Write},
    os::unix::fs::{FileTypeExt, MetadataExt},
    path::{Component, Path, PathBuf},
    time::Duration,
};

const INVALID: &str = "invalid_owner_profile";
const MAX_PROFILE: u64 = 4096;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    version: u8,
    socket_dir: PathBuf,
    port: u16,
    database: String,
    reader_role: String,
    namespace: String,
    deployment_incarnation: String,
    run: String,
    revision: String,
    task: String,
    worker_incarnation: String,
    worker_slot: String,
}

fn checked_parent(path: &Path, uid: u32) -> Result<(), &'static str> {
    let parent = path
        .parent()
        .filter(|_| path.is_absolute())
        .ok_or(INVALID)?;
    let mut prefix = PathBuf::new();
    for component in parent.components() {
        if !matches!(component, Component::RootDir | Component::Normal(_)) {
            return Err(INVALID);
        }
        prefix.push(component);
        let meta = fs::symlink_metadata(&prefix).map_err(|_| INVALID)?;
        // A root-owned sticky prefix is allowed (e.g. /tmp); an untrusted
        // owner or writable non-sticky prefix could substitute our endpoint.
        if !meta.is_dir()
            || (meta.uid() != uid && meta.uid() != 0)
            || (meta.mode() & 0o022 != 0 && !(meta.uid() == 0 && meta.mode() & 0o1000 != 0))
        {
            return Err(INVALID);
        }
        if prefix == parent && (meta.uid() != uid || mode(&meta) != 0o700) {
            return Err(INVALID);
        }
    }
    Ok(())
}

fn mode(meta: &Metadata) -> u32 {
    meta.mode() & 0o7777
}

fn pg_name(name: &str) -> bool {
    // Deliberately narrower than PostgreSQL's full identifier syntax.
    !name.is_empty()
        && name.len() <= 63
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

fn read_profile(path: &Path, uid: u32) -> Result<Profile, &'static str> {
    checked_parent(path, uid)?;
    let file: File = rustix::fs::open(
        path,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
        Mode::empty(),
    )
    .map_err(|_| INVALID)?
    .into();
    let meta = file.metadata().map_err(|_| INVALID)?;
    if !meta.is_file() || meta.uid() != uid || mode(&meta) != 0o600 {
        return Err(INVALID);
    }
    let mut bytes = Vec::new();
    file.take(MAX_PROFILE + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| INVALID)?;
    if bytes.len() as u64 > MAX_PROFILE
        || bytes.iter().find(|b| !b.is_ascii_whitespace()) != Some(&b'{')
    {
        return Err(INVALID);
    }
    let profile: Profile = serde_json::from_slice(&bytes).map_err(|_| INVALID)?;
    if profile.version != 1
        || profile.port == 0
        || !pg_name(&profile.database)
        || !pg_name(&profile.reader_role)
        || ![
            &profile.namespace,
            &profile.deployment_incarnation,
            &profile.run,
            &profile.revision,
            &profile.task,
            &profile.worker_incarnation,
            &profile.worker_slot,
        ]
        .into_iter()
        .all(|key| valid_key(key))
    {
        return Err(INVALID);
    }
    Ok(profile)
}

fn explain(profile: Profile, uid: u32) -> Result<RetainedPlacementExplanation, &'static str> {
    let socket = profile
        .socket_dir
        .join(format!(".s.PGSQL.{}", profile.port));
    checked_parent(&socket, uid)?;
    let meta = fs::symlink_metadata(&socket).map_err(|_| "private_pg_socket_unavailable")?;
    if !meta.file_type().is_socket() || meta.uid() != uid || mode(&meta) != 0o700 {
        return Err("private_pg_socket_unavailable");
    }
    // Do not parse DSNs or use PostgreSQL environment defaults. Provision a
    // separate SELECT-only login and a peer-authenticated Unix endpoint.
    let client = Config::new()
        .host_path(profile.socket_dir)
        .port(profile.port)
        .dbname(&profile.database)
        .user(&profile.reader_role)
        .ssl_mode(SslMode::Disable)
        .application_name("retained_placement")
        .connect_timeout(Duration::from_secs(3))
        .options(
            "-c default_transaction_read_only=on -c statement_timeout=5000 -c lock_timeout=2000",
        )
        .connect(NoTls)
        .map_err(|_| "retained_placement_connect_failed")?;
    let deployment = Deployment {
        namespace: profile.namespace,
        incarnation: profile.deployment_incarnation,
    };
    let id = InvocationId {
        run: profile.run,
        revision: profile.revision,
        task: profile.task,
    };
    let report = PostgresTasks::attach(client, deployment)
        .and_then(|store| store.explain_retained_placement(&id, &profile.worker_incarnation))
        .map_err(|error| match error {
            Error::Rejected(Rejection::Inactive) => "deployment_mismatch_or_inactive",
            Error::Rejected(Rejection::Stale) => "worker_incarnation_not_registered",
            _ => "retained_placement_read_failed",
        })?
        .ok_or("invocation_not_found")?;
    if report.worker_slot != profile.worker_slot {
        return Err("worker_slot_mismatch");
    }
    Ok(report)
}

fn reason(reason: Ineligible) -> Value {
    let code = match reason {
        Ineligible::UnknownTask => "unknown_task",
        Ineligible::UnsupportedRevision => "unsupported_revision",
        Ineligible::OutsideAllowList => "outside_allow_list",
        Ineligible::ExplicitlyExcluded => "explicitly_excluded",
        Ineligible::SlotMismatch => "slot_mismatch",
        Ineligible::PoolMismatch => "pool_mismatch",
        Ineligible::QueueMismatch => "queue_mismatch",
        Ineligible::MissingCapability(capability) => {
            return json!({"code": "missing_capability", "capability": capability});
        }
        runtime @ Ineligible::Runtime(_) => {
            return serde_json::to_value(
                flow_core::worker_policy::prebound::CompatibilityReason::from(runtime),
            )
            .expect("serializable reason");
        }
    };
    json!({"code": code})
}

fn render(report: RetainedPlacementExplanation) -> Value {
    let (policy, reasons) = match report.policy {
        RetainedPlacementStatus::Unconfigured => ("unconfigured", vec![]),
        RetainedPlacementStatus::Compatible => ("compatible", vec![]),
        RetainedPlacementStatus::Denied(denial) => (
            "denied",
            match denial {
                PlacementDenial::UnboundInvocation => vec![json!({"code": "unbound_invocation"})],
                PlacementDenial::WorkerNotAccepted => vec![json!({"code": "worker_not_accepted"})],
                PlacementDenial::Incompatible(reasons) => reasons.into_iter().map(reason).collect(),
            },
        ),
    };
    let runtime = match report.runtime {
        RuntimeCompatibility::NotRequired => "not_required",
        RuntimeCompatibility::Match(_) => "match",
        RuntimeCompatibility::Mismatch(..) => "mismatch",
    };
    json!({
        "version": 1,
        "deployment": report.deployment,
        "invocation": report.invocation,
        "definition": report.definition,
        "worker_incarnation": report.worker_incarnation,
        "worker_slot": report.worker_slot,
        "placement_revision": report.placement_revision,
        "policy": policy,
        "reasons": reasons,
        "runtime": runtime,
        "liveness": "not_assessed",
        "admission_authority": false,
    })
}

pub(super) fn run() -> Result<(), &'static str> {
    let mut args = std::env::args_os().skip(1);
    let (Some(path), None) = (args.next(), args.next()) else {
        return Err("usage: retained_placement OWNER_PROFILE");
    };
    let uid = rustix::process::geteuid().as_raw();
    let report = explain(read_profile(Path::new(&path), uid)?, uid)?;
    writeln!(std::io::stdout().lock(), "{}", render(report)).map_err(|_| "placement_output_failed")
}
