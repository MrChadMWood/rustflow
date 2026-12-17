//! Record exact manual sealed JSON materializations in a local append-only inbox.
use super::{Error, InvocationId, Result, SqliteTaskStore, read_private_json, sealed_json, store};
use crate::runner::inbox_delivery::{trusted_parents, validate_file};
use flow_model::{
    identity::{blob_digest, hex, is_event_id},
    native_consumption::{ConsumptionScope, ProtectedConsumptionIntent},
    native_selection::{CaptureSelectionRequest, ExactCaptureRequest},
    native_task::TaskCommands,
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_runtime::{
    capture_inbox::{InboxBinding, InboxDelivery},
    protected_consumption::DispatchResult,
};
use flow_store::{destination_inbox::Inbox, native_artifacts::LocalArtifacts};
use serde_json::json;
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::Read,
    num::NonZeroU64,
    os::unix::fs::MetadataExt,
    path::Path,
    time::{Duration, Instant},
};

#[path = "sealed_json_inbox_group.rs"]
mod group;

const INBOX: &str = "sealed-json-append-inbox-v1";
const POLICY: &[u8] = b"rustflow/sealed-json-inbox/append-once-per-materialization/v1";
const READER: &[u8] = b"rustflow/sealed-json-inbox/verified-landing-bytes/v1";

pub(in crate::runner) fn execute(
    verb: &str,
    root: &Path,
    args: &[String],
    uid: u32,
    reader: SqliteTaskStore,
) -> Result<u8> {
    if let ("append-inbox-init", [destination]) = (verb, args) {
        return initialize(&reader, destination.as_ref(), uid);
    }
    match verb {
        "append-inbox-init-group" => return group::initialize(root, args, uid, reader),
        "append-inbox-record-group" => return group::record(root, args, uid, reader),
        _ => (),
    }
    let ("append-inbox-record", [plan, commit, materialization, incarnation, destination]) =
        (verb, args)
    else {
        return Err(Error::Usage);
    };

    let issued =
        sealed_json::Issued::new(read_private_json(plan.as_ref(), uid)?, reader.deployment())?;
    let capture = issued.accepted_landing(&reader, commit, materialization)?;
    let cut = capture.revision().ok_or(Error::CaptureConfig)?;
    let (scope, writes) = binding(&reader, incarnation)?;
    let operation = scope
        .application_digest(materialization)
        .map_err(|_| Error::InboxConfig)?;
    let id = InvocationId {
        run: INBOX.into(),
        revision: operation.clone(),
        task: "record".into(),
    };
    let policy = blob_digest(POLICY);
    let readers = BTreeMap::from([(capture.schema.clone(), blob_digest(READER))]);
    let request = CaptureSelectionRequest {
        consumer: INBOX,
        target: INBOX,
        target_incarnation: incarnation,
        generation: NonZeroU64::MIN,
        policy: &policy,
        source: &capture.source,
        cut,
        after: cut - 1,
        limit: 1,
        readers: &readers,
        exact_inputs: Some(std::slice::from_ref(materialization)),
    };
    let exact = ExactCaptureRequest::from_request(&request).map_err(|_| Error::InboxConfig)?;
    let selection = reader.plan_capture_inputs(&request)?;
    let intent = ProtectedConsumptionIntent::for_selection(&selection, &operation)
        .map_err(|_| Error::InboxConfig)?;
    let report = |store: &SqliteTaskStore| -> Result<bool> {
        let Some((receipt, confirmation)) =
            store.read_consumed_input_confirmation(&scope, materialization)?
        else {
            return Ok(false);
        };
        if receipt.completion.fence.invocation != id || !intent.matches_confirmation(&confirmation)
        {
            return Err(Error::InboxUnconfirmed);
        }
        super::write_response(&json!({
            "version": 1,
            "status": "accepted",
            "capture_commit": commit,
            "materialization": materialization,
            "receipt": receipt,
            "confirmation": confirmation,
        }))?;
        Ok(true)
    };
    if report(&reader)? {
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
    let delivery = InboxDelivery::submit(
        &mut writer,
        InboxBinding {
            deployment: &deployment,
            path,
            scope: &scope,
            writes: &writes,
        },
        id.clone(),
        policy,
        &exact,
    )
    .map_err(|_| Error::InboxUnconfirmed)?;
    let worker = writer.register_worker(INBOX)?;
    let deadline = Instant::now() + Duration::from_secs(5);
    match delivery.run(
        &mut writer,
        &worker,
        60_000,
        &artifacts,
        sealed_json::LIMIT,
        deadline,
    ) {
        Ok(DispatchResult::Accepted(_) | DispatchResult::NotAdmitted) if report(&writer)? => Ok(0),
        _ => Err(Error::InboxUnconfirmed),
    }
}

fn binding(reader: &SqliteTaskStore, incarnation: &str) -> Result<(ConsumptionScope, WriteSet)> {
    if !is_event_id("incarnation", incarnation) {
        return Err(Error::InboxConfig);
    }
    let namespace = &reader.deployment().namespace;
    let scope = ConsumptionScope::new(namespace, INBOX, INBOX, incarnation, NonZeroU64::MIN)
        .map_err(|_| Error::InboxConfig)?;
    let key = |name| StableKey::new(name).map_err(|_| Error::InboxConfig);
    let writes = WriteSet::new(
        key(namespace.as_str())?,
        &[WriteScope::Resource(key(incarnation)?)],
    )
    .map_err(|_| Error::InboxConfig)?;
    Ok((scope, writes))
}

fn initialize(reader: &SqliteTaskStore, path: &Path, uid: u32) -> Result<u8> {
    trusted_parents(path, uid).map_err(|_| Error::InboxConfig)?;
    let parent = fs::symlink_metadata(path.parent().ok_or(Error::InboxConfig)?)
        .map_err(|_| Error::InboxConfig)?;
    if parent.uid() != uid || parent.mode() & 0o077 != 0 {
        return Err(Error::InboxConfig);
    }
    let mut nonce = [0; 16];
    File::open("/dev/urandom")
        .and_then(|mut file| file.read_exact(&mut nonce))
        .map_err(|_| Error::Native)?;
    let incarnation = format!("incarnation:r128:{}", hex(&nonce));
    let (scope, writes) = binding(reader, &incarnation)?;
    Inbox::initialize(path, &scope.digest(), &writes).map_err(|_| Error::InboxConfig)?;
    super::write_response(&json!({
        "version": 1,
        "status": "initialized",
        "consumer": INBOX,
        "target": INBOX,
        "target_incarnation": incarnation,
        "policy": blob_digest(POLICY),
        "reader": blob_digest(READER),
    }))?;
    Ok(0)
}
