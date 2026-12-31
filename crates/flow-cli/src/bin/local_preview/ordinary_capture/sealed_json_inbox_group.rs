//! Explicitly declared atomic source-order groups for the sealed JSON append
//! inbox. The target incarnation is bound to `AtomicGroupInSourceOrder` when it
//! is created; strict per-materialization delivery stays the default route.
//! Members keep their per-materialization application keys, so a landing
//! already admitted by any inbox target cannot be regrouped.
use super::{
    Error, INBOX, InvocationId, READER, Result, SqliteTaskStore, binding, read_private_json,
    sealed_json, store,
};
use crate::runner::inbox_delivery::{trusted_parents, validate_file};
use flow_core::capture_order::InitialBoundary;
use flow_model::{
    identity::{blob_digest, hex},
    native_consumption::{
        ConsumptionConfirmation, ConsumptionScope, ProtectedConsumptionHistory,
        ProtectedConsumptionIntent,
    },
    native_selection::{CaptureSelectionRequest, ExactCaptureRequest},
    native_task::{EmptyCapture, MAX_CAPTURE_BATCH_PAGE, Receipt, TaskCommands},
};
use flow_runtime::{
    capture_inbox::{InboxBinding, InboxDelivery},
    protected_consumption::DispatchResult,
};
use flow_store::native_artifacts::unbounded_deadline;
use flow_store::{
    destination_inbox::Inbox,
    native_artifacts::LocalArtifacts,
    native_task::{
        OrderedCaptureBoundary,
        capture_order::{CaptureOrderSuffix, atomic_group_operation},
    },
};
use serde_json::json;
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::Read,
    num::NonZeroU64,
    os::unix::fs::MetadataExt,
    path::Path,
};

const GROUP_RUN: &str = "sealed-json-append-inbox-group-v1";
const GROUP_POLICY: &[u8] = b"rustflow/sealed-json-inbox/append-atomic-group-in-source-order/v1";
const ACCEPTANCE: &str = "atomic-group-in-source-order";

struct Member {
    commit: String,
    materialization: String,
    capture: EmptyCapture,
    revision: i64,
}

fn members(reader: &SqliteTaskStore, uid: u32, triples: &[String]) -> Result<Vec<Member>> {
    let (triples, []) = triples.as_chunks::<3>() else {
        return Err(Error::Usage);
    };
    if triples.is_empty() {
        return Err(Error::Usage);
    }
    let mut members: Vec<Member> = Vec::with_capacity(triples.len());
    for [plan, commit, materialization] in triples {
        let issued =
            sealed_json::Issued::new(read_private_json(plan.as_ref(), uid)?, reader.deployment())?;
        let capture = issued
            .accepted_landing(reader, commit, materialization)?
            .clone();
        let revision = capture.revision().ok_or(Error::CaptureConfig)?;
        // Members are named in strictly increasing source order of one source.
        if members.last().is_some_and(|prior| {
            prior.capture.source != capture.source || prior.revision >= revision
        }) {
            return Err(Error::InboxConfig);
        }
        members.push(Member {
            commit: commit.clone(),
            materialization: materialization.clone(),
            capture,
            revision,
        });
    }
    Ok(members)
}

/// Create a fresh inbox target incarnation whose native ordered scope is bound
/// to the atomic group contract, rooted at the source's first accepted landing.
pub(super) fn initialize(
    root: &Path,
    args: &[String],
    uid: u32,
    reader: SqliteTaskStore,
) -> Result<u8> {
    let [plan, commit, materialization, destination] = args else {
        return Err(Error::Usage);
    };
    let path = Path::new(destination);
    trusted_parents(path, uid).map_err(|_| Error::InboxConfig)?;
    let parent = fs::symlink_metadata(path.parent().ok_or(Error::InboxConfig)?)
        .map_err(|_| Error::InboxConfig)?;
    if parent.uid() != uid || parent.mode() & 0o077 != 0 {
        return Err(Error::InboxConfig);
    }
    let [origin] = members(
        &reader,
        uid,
        &[plan.clone(), commit.clone(), materialization.clone()],
    )?
    .try_into()
    .map_err(|_| Error::Usage)?;
    let mut nonce = [0; 16];
    File::open("/dev/urandom")
        .and_then(|mut file| file.read_exact(&mut nonce))
        .map_err(|_| Error::Native)?;
    let incarnation = format!("incarnation:r128:{}", hex(&nonce));
    let (scope, writes) = binding(&reader, &incarnation)?;
    let deployment = reader.deployment().clone();
    drop(reader);
    let mut writer = store::open_sqlite_worker(&root.join("native.sqlite"), &deployment)?;
    writer
        .bind_grouped_ordered_capture_scope(
            &deployment,
            &scope,
            &origin.capture.source,
            &blob_digest(GROUP_POLICY),
            InitialBoundary {
                revision: origin.revision,
                commit: &origin.commit,
            },
        )
        .map_err(|_| Error::InboxConfig)?;
    Inbox::initialize(path, &scope.digest(), &writes).map_err(|_| Error::InboxConfig)?;
    super::super::write_response(&json!({
        "version": 1,
        "status": "initialized",
        "consumer": INBOX,
        "target": INBOX,
        "target_incarnation": incarnation,
        "acceptance": ACCEPTANCE,
        "origin": {"revision": origin.revision, "commit": origin.commit},
        "policy": blob_digest(GROUP_POLICY),
        "reader": blob_digest(READER),
    }))?;
    Ok(0)
}

/// The adjacent nonempty acceptance before `revision`, from immutable history.
fn prior_batch(
    reader: &SqliteTaskStore,
    source: &str,
    revision: i64,
) -> Result<Option<(i64, String)>> {
    let cut = revision - 1;
    let mut after = 0;
    let mut prior = None;
    while after < cut {
        let page = reader.capture_batches(source, cut, after, MAX_CAPTURE_BATCH_PAGE)?;
        if let Some(last) = page.batches.last() {
            prior = Some((
                last.capture.revision().ok_or(Error::CaptureConfig)?,
                last.commit.clone(),
            ));
        }
        match page.next_after {
            Some(next) if next > after => after = next,
            Some(_) => return Err(Error::CaptureConfig),
            None => break,
        }
    }
    Ok(prior)
}

/// Deliver one exact contiguous group to a grouped target incarnation.
pub(super) fn record(
    root: &Path,
    args: &[String],
    uid: u32,
    reader: SqliteTaskStore,
) -> Result<u8> {
    let [incarnation, destination, triples @ ..] = args else {
        return Err(Error::Usage);
    };
    let members = members(&reader, uid, triples)?;
    let (first, last) = (&members[0], &members[members.len() - 1]);
    let (scope, writes) = binding(&reader, incarnation)?;
    let inputs: Vec<String> = members.iter().map(|m| m.materialization.clone()).collect();
    let operation = atomic_group_operation(&scope, &inputs).ok_or(Error::InboxConfig)?;
    let id = InvocationId {
        run: GROUP_RUN.into(),
        revision: operation.clone(),
        task: "record".into(),
    };
    let policy = blob_digest(GROUP_POLICY);
    let readers: BTreeMap<_, _> = members
        .iter()
        .map(|m| (m.capture.schema.clone(), blob_digest(READER)))
        .collect();
    let request = CaptureSelectionRequest {
        consumer: INBOX,
        target: INBOX,
        target_incarnation: incarnation,
        generation: NonZeroU64::MIN,
        policy: &policy,
        source: &first.capture.source,
        cut: last.revision,
        after: first.revision - 1,
        limit: u32::try_from(members.len()).map_err(|_| Error::InboxConfig)?,
        readers: &readers,
        exact_inputs: Some(&inputs),
    };
    let exact = ExactCaptureRequest::from_request(&request).map_err(|_| Error::InboxConfig)?;
    // A read: named members that are not the adjacent nonempty landings in
    // source order are a definite refusal.
    let selection = reader
        .plan_capture_inputs(&request)
        .map_err(|error| match error {
            flow_store::native_task::CommandError::Selection(_) => {
                Error::OrderRefused(flow_core::capture_order::OrderRefusal::SelectionMismatch)
            }
            other => other.into(),
        })?;
    let intent = ProtectedConsumptionIntent::for_selection(&selection, &operation)
        .map_err(|_| Error::InboxConfig)?;
    let prior = prior_batch(&reader, &first.capture.source, first.revision)?;
    let boundary = || match &prior {
        None => OrderedCaptureBoundary::Initial,
        Some((revision, commit)) => OrderedCaptureBoundary::After(CaptureOrderSuffix {
            prior: InitialBoundary {
                revision: *revision,
                commit,
            },
            first: InitialBoundary {
                revision: first.revision,
                commit: &first.commit,
            },
        }),
    };
    let report = |store: &SqliteTaskStore, pending: &str| -> Result<bool> {
        let settled = accepted(store, &scope, &inputs, &id, &intent)?;
        let mut response = json!({
            "version": 1,
            "status": pending,
            "acceptance": ACCEPTANCE,
            "members": members.iter().map(|m| json!({
                "capture_commit": m.commit,
                "materialization": m.materialization,
            })).collect::<Vec<_>>(),
        });
        match settled {
            Some((receipt, confirmation)) => {
                response["status"] = json!("accepted");
                response["receipt"] = json!(receipt);
                response["confirmation"] = json!(confirmation);
            }
            None if pending.is_empty() => return Ok(false),
            None => {
                if let Some(held) = store.inspect_held_consumption(&id)? {
                    response["status"] = json!("held");
                    response["hold_generation"] = json!(held.hold.summary.generation);
                    response["attempt"] = json!(held.hold.summary.attempt);
                }
            }
        }
        super::super::write_response(&response)?;
        Ok(true)
    };
    if consumed_elsewhere(&reader, &scope, &inputs, &id)? {
        return Err(Error::MemberConsumed);
    }
    if report(&reader, "")? {
        return Ok(0);
    }

    let path = Path::new(destination);
    validate_file(path, uid)?;
    Inbox::open_reader(path, &scope.digest(), &writes).map_err(|_| Error::InboxConfig)?;
    let deployment = reader.deployment().clone();
    drop(reader);
    let artifacts = LocalArtifacts::open(&root.join("cas"), &deployment.namespace)
        .map_err(|_| Error::Artifact)?;
    let mut writer = store::open_sqlite_worker(&root.join("native.sqlite"), &deployment)?;
    let delivery = InboxDelivery::submit_grouped_ordered(
        &mut writer,
        InboxBinding {
            deployment: &deployment,
            path,
            scope: &scope,
            writes: &writes,
        },
        id.clone(),
        blob_digest(b"rustflow/sealed-json-inbox/atomic-group-definition/v1"),
        &exact,
        boundary(),
    )
    // Only an ordered refusal is definite (decided before the declaration's
    // write); any other declaration failure stays unconfirmed.
    .map_err(|error| match error {
        flow_store::native_task::CommandError::OrderRefused(refusal) => {
            Error::OrderRefused(refusal)
        }
        _ => Error::InboxUnconfirmed,
    })?;
    let worker = writer.register_worker(GROUP_RUN)?;
    let deadline = unbounded_deadline();
    match delivery.run(
        &mut writer,
        &worker,
        60_000,
        &artifacts,
        sealed_json::LIMIT,
        deadline,
    ) {
        Ok(DispatchResult::Accepted(_)) if report(&writer, "unconfirmed")? => Ok(0),
        Ok(DispatchResult::NotAdmitted) if report(&writer, "not_admitted")? => Ok(0),
        _ => Err(Error::InboxUnconfirmed),
    }
}

/// Before any declaration: whether another invocation already consumed a
/// member. Accepted consumption is immutable, so this refusal is definite.
fn consumed_elsewhere(
    store: &SqliteTaskStore,
    scope: &ConsumptionScope,
    inputs: &[String],
    id: &InvocationId,
) -> Result<bool> {
    for input in inputs {
        if let Some((receipt, _)) = store.read_consumed_input_confirmation(scope, input)?
            && receipt.completion.fence.invocation != *id
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// One native confirmation of exactly this group's original invocation, or
/// none. A member consumed by another invocation is a conflict, not success.
fn accepted(
    store: &SqliteTaskStore,
    scope: &ConsumptionScope,
    inputs: &[String],
    id: &InvocationId,
    intent: &ProtectedConsumptionIntent,
) -> Result<Option<(Receipt, ConsumptionConfirmation)>> {
    let mut found: Option<(Receipt, ConsumptionConfirmation)> = None;
    let mut missing = false;
    for input in inputs {
        match store.read_consumed_input_confirmation(scope, input)? {
            None => missing = true,
            Some((receipt, confirmation)) => {
                if receipt.completion.fence.invocation != *id
                    || !intent.matches_confirmation(&confirmation)
                    || found.as_ref().is_some_and(|(prior, _)| prior != &receipt)
                {
                    return Err(Error::InboxUnconfirmed);
                }
                found = Some((receipt, confirmation));
            }
        }
    }
    if missing && found.is_some() {
        return Err(Error::InboxUnconfirmed);
    }
    Ok(found)
}
