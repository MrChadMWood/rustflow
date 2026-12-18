//! One-shot PostgreSQL stock capture using a same-host private CAS.

use super::*;
use crate::runner::store::SocketEndpoint;
use flow_model::identity::{hex, is_event_id};
use flow_store_postgres::PostgresTasks;
use std::{
    fs,
    io::Read,
    os::unix::fs::{DirBuilderExt, MetadataExt},
};

#[path = "ordered.rs"]
mod ordered;
#[path = "schedule.rs"]
mod schedule;

pub(in crate::runner) fn execute(
    operation: &str,
    root: &Path,
    args: &[String],
    input: impl Read,
    uid: u32,
) -> Result<u8> {
    super::super::trusted_parents(root, uid).map_err(|_| Error::CaptureConfig)?;
    let endpoint = SocketEndpoint::from_env()?;
    if operation == "init" && args.is_empty() {
        return initialize(&endpoint, root);
    }
    let meta = fs::symlink_metadata(root).map_err(|_| Error::CaptureConfig)?;
    if !meta.is_dir() || meta.uid() != uid || meta.mode() & 0o077 != 0 {
        return Err(Error::CaptureConfig);
    }
    if operation.starts_with("ordered-") {
        return ordered::execute(operation, root, args, &endpoint, uid);
    }
    if operation.starts_with("scheduled-") {
        return schedule::execute(operation, root, args, input, &endpoint, uid);
    }
    if matches!(operation, "pending" | "checkpoint") {
        return read_source(operation, args, &endpoint, uid);
    }
    let (plan_path, snapshot, declaration, landing_pins) = match (operation, args) {
        ("ordinary-receipt", [plan]) => (plan.as_ref(), None, None, None),
        ("ordinary-receipt", [plan, commit, materialization]) => {
            (plan.as_ref(), None, None, Some((commit, materialization)))
        }
        ("ordinary-poll", [plan, snapshot, mode @ ..]) => (
            plan.as_ref(),
            Some(Path::new(snapshot)),
            super::super::read_declaration(mode, input)?,
            None,
        ),
        _ => return Err(Error::Usage),
    };
    let issued = load(plan_path, uid)?;
    if (snapshot.is_some() || landing_pins.is_some()) && issued.plan.scheduled_day.is_some() {
        return Err(Error::CaptureConfig);
    }
    let deployment = issued.plan.deployment.clone();
    issued.check_declaration(declaration.as_deref())?;
    let reader = PostgresTasks::attach(endpoint.connect(true)?, deployment.clone())?;
    let state = reader.read_local_owned_orders_capture(
        &issued.invocation,
        &issued.predecessor,
        &issued.capture,
    )?;
    if let Some((commit, materialization)) = landing_pins {
        let Some((receipt, [landing])) = state.accepted() else {
            return Err(Error::CaptureConfig);
        };
        if &receipt.completion.commit != commit || &landing.id != materialization {
            return Err(Error::CaptureConfig);
        }
        return report_landing(&issued.capture, receipt, landing, &root.join("cas"));
    }
    if let Some((receipt, records)) = state.accepted() {
        return issued.report(receipt, records);
    }
    let Some(snapshot) = snapshot else {
        return issued.report_status(state.status());
    };
    if !state.is_unissued() {
        return Err(Error::CompletionUnknown);
    }
    issued.require_declaration(declaration.as_deref())?;
    drop(reader);
    let writer = PostgresTasks::attach(endpoint.connect(false)?, deployment)?;
    poll(writer, &issued, snapshot, &root.join("cas"), uid)
}

fn load(path: &Path, uid: u32) -> Result<Issued> {
    let plan: Plan = read_private_json(path, uid)?;
    let deployment = plan.deployment.clone();
    if !is_event_id("workspace", &deployment.namespace) {
        return Err(Error::CaptureConfig);
    }
    let mut issued = Issued::from_plan(plan, &deployment)?;
    issued.invocation.inputs =
        PostgresTasks::owned_orders_inputs(&issued.predecessor, &issued.capture)?;
    if let Some(day) = issued.plan.scheduled_day {
        schedule::bind(&mut issued, day)?;
    }
    Ok(issued)
}

/// Read-only source progress and identity-based pending selection through
/// the dedicated socket. Any issued plan of the workspace names the
/// deployment; nothing is submitted, claimed, dispatched or verified.
fn read_source(
    operation: &str,
    args: &[String],
    endpoint: &SocketEndpoint,
    uid: u32,
) -> Result<u8> {
    let (plan, source, rest) = match args {
        [plan, source, rest @ ..] => (plan, source, rest),
        _ => return Err(Error::Usage),
    };
    let deployment = load(plan.as_ref(), uid)?.plan.deployment;
    let reader = PostgresTasks::attach(endpoint.connect(true)?, deployment)?;
    match (operation, rest) {
        ("checkpoint", []) => {
            let head = reader.checkpoint(source)?;
            write_response(&json!({
                "version": 1, "source": source, "revision": head.revision, "cursor": head.cursor
            }))?;
            Ok(0)
        }
        (
            "pending",
            [
                cut,
                after,
                limit,
                consumer,
                target,
                target_incarnation,
                policy,
                pins @ ..,
            ],
        ) => {
            let mut readers = std::collections::BTreeMap::new();
            for pin in pins {
                let (schema, reader) = pin.split_once('=').ok_or(Error::InboxConfig)?;
                if readers
                    .insert(schema.to_owned(), reader.to_owned())
                    .is_some()
                {
                    return Err(Error::InboxConfig);
                }
            }
            let request = flow_model::native_selection::CaptureSelectionRequest {
                source,
                consumer,
                target,
                target_incarnation,
                policy,
                readers: &readers,
                generation: std::num::NonZeroU64::MIN,
                cut: cut.parse().map_err(|_| Error::InboxConfig)?,
                after: after.parse().map_err(|_| Error::InboxConfig)?,
                limit: limit.parse().map_err(|_| Error::InboxConfig)?,
                exact_inputs: None,
            };
            let selection = reader.plan_pending_capture_inputs(&request)?;
            super::super::super::pending::report_selection(&selection, &request)
        }
        _ => Err(Error::Usage),
    }
}

fn initialize(endpoint: &SocketEndpoint, root: &Path) -> Result<u8> {
    endpoint.require_fresh()?;
    let mut client = endpoint.connect(false)?;
    let mut nonce = [0; 32];
    fs::File::open("/dev/urandom")
        .and_then(|mut file| file.read_exact(&mut nonce))
        .map_err(|_| Error::Native)?;
    let deployment = Deployment {
        namespace: format!("workspace:r128:{}", hex(&nonce[..16])),
        incarnation: hex(&nonce[16..]),
    };
    let mut mkdir = fs::DirBuilder::new();
    mkdir.mode(0o700);
    mkdir.create(root).map_err(|_| Error::DatabasePath)?;
    let artifacts = root.join("cas");
    mkdir.create(&artifacts).map_err(|_| Error::Artifact)?;
    LocalArtifacts::initialize(&artifacts, &deployment.namespace).map_err(|_| Error::Artifact)?;
    for dir in [root, root.parent().ok_or(Error::DatabasePath)?] {
        fs::File::open(dir)
            .and_then(|file| file.sync_all())
            .map_err(|_| Error::DatabasePath)?;
    }
    PostgresTasks::initialize(&mut client, &deployment)?;
    write_response(&json!({
        "version": 1, "status": "initialized",
        "namespace": deployment.namespace, "incarnation": deployment.incarnation,
    }))?;
    Ok(0)
}

fn poll(
    mut writer: PostgresTasks,
    issued: &Issued,
    snapshot: &Path,
    root: &Path,
    uid: u32,
) -> Result<u8> {
    if writer.checkpoint(&issued.capture.source)? != issued.predecessor {
        return Err(Error::CompletionStale);
    }
    match issued.plan.coverage {
        Coverage::Empty => writer.submit(&issued.invocation)?,
        Coverage::Batch => writer.submit_capture_batch(
            &issued.invocation,
            &CaptureBatch::output_contract(&issued.capture.source)
                .map_err(|_| Error::CaptureConfig)?,
            &issued.capture.source,
            issued.predecessor.revision,
        )?,
    }
    execute_claim(writer, issued, snapshot, root, uid)
}

fn execute_claim(
    mut writer: PostgresTasks,
    issued: &Issued,
    snapshot: &Path,
    root: &Path,
    uid: u32,
) -> Result<u8> {
    let worker = writer.register_worker("ordinary-orders-reader")?;
    let Some(admitted) = writer.claim(&issued.invocation.id, &worker, 60_000)? else {
        // A concurrent handoff of this request claimed it first. This command
        // claimed and read nothing: report the winner's original receipt, or
        // the definite conflict while that attempt is unsettled or held.
        let state = writer.read_local_owned_orders_capture(
            &issued.invocation,
            &issued.predecessor,
            &issued.capture,
        )?;
        if let Some((receipt, records)) = state.accepted() {
            return issued.report(receipt, records);
        }
        // Still claimable or unissued: the refusal is not explained by a
        // concurrent owner, so the outcome stays unconfirmed.
        if state.is_ready() || state.is_unissued() {
            return Err(Error::CompletionUnknown);
        }
        return Err(Error::HandoffClaimed(state.status()));
    };
    issued.check_admission(&admitted, writer.deployment())?;
    let deadline = Instant::now() + Duration::from_secs(5);
    let prepare = || {
        if writer.checkpoint(&issued.capture.source)? != issued.predecessor {
            return Err(Error::CompletionStale);
        }
        issued.prepare(snapshot, root, uid, deadline)
    };
    let prepared = match prepare() {
        Ok(prepared) => prepared,
        Err(error) => {
            if writer.cancel(&issued.invocation.id)? != Cancellation::HeldForRecovery {
                return Err(Error::CompletionUnknown);
            }
            return Err(error);
        }
    };
    let completion =
        issued.completion(admitted.fence, prepared.as_ref().map(|(_, batch)| batch))?;
    // After any unconfirmed write, resolve the retained operation. No fresh
    // body, source read, or cancellation is authorized by a failed response.
    let receipt = writer.complete_local_owned_orders_capture(
        &completion,
        &issued.predecessor,
        &issued.capture,
        prepared.as_ref().map(|(cas, batch)| (&batch.bundle, cas)),
        deadline,
    )?;
    let state = writer.read_local_owned_orders_capture(
        &issued.invocation,
        &issued.predecessor,
        &issued.capture,
    )?;
    let (resolved, records) = state.accepted().ok_or(Error::CompletionUnknown)?;
    if &receipt != resolved {
        return Err(Error::CompletionUnknown);
    }
    issued.report(resolved, records)
}
