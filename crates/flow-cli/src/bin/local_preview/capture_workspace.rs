//! Installed local entry points for recording and selecting completed polls.
use super::{Error, Result, capture, pending, trusted_parents, validate_file, write_response};
use crate::runner::{restore_artifact_bytes, store};
use crate::{
    capture_batch::stock_capture_landing_slot, private_operator_config::read_private_file,
};
use flow_model::{
    identity,
    native_selection::CaptureSelectionRequest,
    native_task::{Checkpoint, EmptyCapture, STOCK_ORDERS_SNAPSHOT_LIMIT, TaskCommands},
};
use flow_runtime::orders_snapshot;
use flow_store::native_task::capture_event_time::{self, Pins};
use flow_store::{native_artifacts::LocalArtifacts, native_task::SqliteTaskStore};
use serde_json::json;
use std::{
    collections::BTreeMap,
    ffi::OsString,
    fs::{self, File},
    io::{self, Read, Write},
    num::NonZeroU64,
    os::unix::fs::{DirBuilderExt, MetadataExt},
    path::PathBuf,
    time::{Duration, Instant},
};

#[path = "capture_link.rs"]
mod linked;
#[path = "ordinary_capture.rs"]
mod ordinary;

pub(in crate::runner) fn execute(
    mut args: impl Iterator<Item = OsString>,
    input: impl Read,
) -> Result<u8> {
    let mut operation = args.next().ok_or(Error::Usage)?;
    let root = PathBuf::from(args.next().ok_or(Error::Usage)?);
    let file = if operation == "poll" || operation == "repair-landing" {
        Some(PathBuf::from(args.next().ok_or(Error::Usage)?))
    } else {
        None
    };
    let operands = args
        .map(|arg| arg.into_string().map_err(|_| Error::Usage))
        .collect::<Result<Vec<_>>>()?;
    let uid = rustix::process::geteuid().as_raw();
    if let Some(postgres) = operation
        .to_str()
        .and_then(|operation| operation.strip_prefix("pg-"))
    {
        if postgres.starts_with("scheduled-")
            && ordinary::scheduled::selects_sqlite(&operands, uid)?
        {
            operation = OsString::from(postgres);
        } else {
            return ordinary::postgres::execute(postgres, &root, &operands, input, uid);
        }
    }
    trusted_parents(&root, uid).map_err(|_| Error::InboxConfig)?;
    let db = root.join("native.sqlite");
    let artifacts = root.join("cas");
    if operation == "init" {
        if !operands.is_empty() {
            return Err(Error::Usage);
        }
        let mut nonce = [0; 16];
        File::open("/dev/urandom")
            .and_then(|mut file| file.read_exact(&mut nonce))
            .map_err(|_| Error::Native)?;
        let namespace = format!("workspace:r128:{}", identity::hex(&nonce));
        let mut mkdir = fs::DirBuilder::new();
        mkdir.mode(0o700);
        mkdir.create(&root).map_err(|_| Error::DatabasePath)?;
        mkdir.create(&artifacts).map_err(|_| Error::Artifact)?;
        LocalArtifacts::initialize(&artifacts, &namespace).map_err(|_| Error::Artifact)?;
        for hold in [
            capture_event_time::SOURCE_HOLD,
            capture_event_time::POLICY_HOLD,
        ] {
            let hold = root.join(hold);
            mkdir.create(&hold).map_err(|_| Error::Artifact)?;
            LocalArtifacts::initialize(&hold, &namespace).map_err(|_| Error::Artifact)?;
        }
        let store = SqliteTaskStore::initialize(&db, &namespace)?;
        for directory in [&root, root.parent().ok_or(Error::DatabasePath)?] {
            File::open(directory)
                .and_then(|file| file.sync_all())
                .map_err(|_| Error::DatabasePath)?;
        }
        write_response(&json!({
            "version": 1, "status": "initialized", "namespace": store.deployment().namespace,
            "incarnation": store.deployment().incarnation
        }))?;
        return Ok(0);
    }

    let meta = fs::symlink_metadata(&root).map_err(|_| Error::InboxConfig)?;
    if !meta.is_dir() || meta.uid() != uid || meta.mode() & 0o077 != 0 {
        return Err(Error::InboxConfig);
    }
    validate_file(&db, uid)?;
    let reader = store::open_sqlite_read_only(&db)?;
    if !identity::is_event_id("workspace", &reader.deployment().namespace) {
        return Err(Error::InboxConfig);
    }
    match (operation.to_str(), operands.as_slice()) {
        (Some(operation), _) if operation.starts_with("scheduled-") => {
            ordinary::scheduled::execute(operation, &root, &operands, input, uid, reader)
        }
        (Some(operation), _) if operation.starts_with("append-inbox-") => {
            ordinary::sealed_json_inbox::execute(operation, &root, &operands, uid, reader)
        }
        (Some("run-linked"), [plan, materialization, producer, target, cas, python, stop]) => {
            let pin = ordinary::read_input(&reader, plan.as_ref(), materialization, uid)?;
            drop(reader);
            let target = store::rerun_target(&db, target.as_ref())?;
            linked::run(
                pin,
                &artifacts,
                &target,
                cas.as_ref(),
                python.as_ref(),
                producer,
                stop,
                input,
            )
        }
        (Some("ordinary-poll"), [plan, snapshot, declaration_mode @ ..]) => {
            let declaration = match declaration_mode {
                [mode] if mode == "sealed-json-declaration" => Some(
                    ordinary::Declaration::SealedJson(read_declaration_bytes(input)?),
                ),
                _ => read_declaration(declaration_mode, input)?.map(ordinary::Declaration::Orders),
            };
            ordinary::poll(
                reader,
                &db,
                &artifacts,
                plan.as_ref(),
                snapshot.as_ref(),
                uid,
                declaration,
            )
        }
        (Some("ordinary-receipt"), [plan]) => ordinary::inspect(&reader, plan.as_ref(), uid),
        (Some("ordinary-receipt"), [plan, commit, materialization]) => ordinary::inspect_landing(
            &reader,
            plan.as_ref(),
            commit,
            materialization,
            &artifacts,
            uid,
        ),
        (Some("checkpoint"), [source]) => {
            let head = reader.checkpoint(source)?;
            write_response(&json!({
                "version": 1, "source": source, "revision": head.revision, "cursor": head.cursor
            }))?;
            Ok(0)
        }
        (Some("fetch"), [source, revision, commit, materialization]) => {
            let revision: i64 = revision.parse().map_err(|_| Error::InboxConfig)?;
            let after = revision.checked_sub(1).ok_or(Error::InboxConfig)?;
            let page = reader.capture_batches(source, revision, after, 1)?;
            let [batch] = page.batches.as_slice() else {
                return Err(Error::InboxConfig);
            };
            if &batch.commit != commit || batch.capture.revision() != Some(revision) {
                return Err(Error::InboxConfig);
            }
            let input = batch
                .materializations
                .iter()
                .find(|input| &input.id == materialization)
                .ok_or(Error::InboxConfig)?;
            let cas = LocalArtifacts::open(&artifacts, &reader.deployment().namespace)
                .map_err(|_| Error::Artifact)?;
            // Verify the complete immutable value before emitting any bytes.
            let bytes = cas
                .read_verified(
                    &input.artifact,
                    capture::MAX_BATCH_BYTES as u64,
                    Instant::now() + Duration::from_secs(5),
                )
                .map_err(|_| Error::Artifact)?;
            io::stdout()
                .lock()
                .write_all(&bytes)
                .map_err(|_| Error::Output)?;
            Ok(0)
        }
        (Some("repair-landing"), [source, revision, commit, materialization]) => {
            let revision: i64 = revision.parse().map_err(|_| Error::InboxConfig)?;
            let artifact =
                reader.read_orders_landing_for_repair(source, revision, commit, materialization)?;
            let namespace = reader.deployment().namespace.clone();
            drop(reader);
            restore_artifact_bytes(
                &artifact,
                &file.ok_or(Error::Usage)?,
                &artifacts,
                &namespace,
                STOCK_ORDERS_SNAPSHOT_LIMIT,
            )?;
            write_response(&json!({
                "version": 1, "source": source, "revision": revision, "commit": commit,
                "materialization": materialization, "artifact": artifact.to_value(),
            }))?;
            Ok(0)
        }
        (Some("freshness"), [source, revision, commit, materialization, at_ms, max_age_ms]) => {
            let revision: i64 = revision.parse().map_err(|_| Error::InboxConfig)?;
            let at_ms: i64 = at_ms.parse().map_err(|_| Error::InboxConfig)?;
            let max_age_ms: i64 = max_age_ms.parse().map_err(|_| Error::InboxConfig)?;
            let point = reader.read_capture_freshness(
                source,
                revision,
                commit,
                materialization,
                at_ms,
                max_age_ms,
            )?;
            write_response(&json!({
                "version": 1,
                "basis": "native_materialization_recency",
                "status": point.status,
                "at_ms": at_ms.to_string(),
                "max_age_ms": max_age_ms.to_string(),
                "fresh_until_ms": point.fresh_until_ms.to_string(),
                "evidence": {
                    "source": point.capture.source,
                    "revision": revision.to_string(),
                    "window": point.capture.window,
                    "schema": point.capture.schema,
                    "materialization": materialization,
                    "receipt": point.receipt,
                    "accepted_ms": point.accepted_ms.to_string(),
                },
            }))?;
            Ok(0)
        }
        (Some("freshness-event-time"), [source, revision, commit, materialization, at]) => {
            let report = reader.read_capture_event_time(
                source,
                revision.parse().map_err(|_| Error::InboxConfig)?,
                commit,
                materialization,
                at.parse().map_err(|_| Error::InboxConfig)?,
                Instant::now() + Duration::from_secs(5),
            )?;
            write_response(&report)?;
            Ok(0)
        }
        (Some("record"), [source, revision, cursor, window, schema, kind]) => {
            let poll = EmptyCapture {
                source: source.clone(),
                expected_revision: revision.parse().map_err(|_| Error::InboxConfig)?,
                next_cursor: cursor.clone(),
                window: window.clone(),
                schema: schema.clone(),
            };
            let batch = match kind.as_str() {
                "empty" => None,
                "batch" => {
                    let mut bytes = Vec::new();
                    input
                        .take(capture::MAX_BATCH_BYTES as u64 + 1)
                        .read_to_end(&mut bytes)
                        .map_err(|_| Error::Artifact)?;
                    Some((artifacts, bytes))
                }
                _ => return Err(Error::Usage),
            };
            let deployment = reader.deployment().clone();
            drop(reader);
            capture::record(
                store::open_sqlite_worker(&db, &deployment)?,
                poll,
                batch,
                uid,
            )
        }
        (Some("poll"), [source, revision, after, through, snapshot_pin]) => {
            let snapshot = file.ok_or(Error::Usage)?;
            let expected_revision: i64 = revision.parse().map_err(|_| Error::CaptureSnapshot)?;
            let after: u64 = after.parse().map_err(|_| Error::CaptureSnapshot)?;
            let through = through.parse().map_err(|_| Error::CaptureSnapshot)?;
            if source != orders_snapshot::STREAM
                || expected_revision < 0
                || (expected_revision == 0) != (after == 0)
            {
                return Err(Error::CaptureSnapshot);
            }
            let head = reader.checkpoint(source)?;
            let predecessor = match expected_revision.cmp(&head.revision) {
                std::cmp::Ordering::Equal => head,
                // Reconstruct the historical proposal. The shared recorder
                // accepts it only if the exact original is already retained.
                std::cmp::Ordering::Less => Checkpoint {
                    revision: expected_revision,
                    cursor: (after != 0).then(|| orders_snapshot::cursor(after)),
                },
                std::cmp::Ordering::Greater => return Err(Error::CompletionStale),
            };
            let observed =
                orders_snapshot::observe(&snapshot, snapshot_pin, &predecessor, after, through)
                    .map_err(|_| Error::CaptureSnapshot)?;
            let deployment = reader.deployment().clone();
            drop(reader);
            capture::record_typed_poll(
                store::open_sqlite_worker(&db, &deployment)?,
                observed,
                artifacts,
                uid,
            )
        }
        (
            Some("poll"),
            [
                source,
                revision,
                after,
                through,
                snapshot_pin,
                attestation_path,
                attestation_pin,
                policy_path,
                policy_pin,
            ],
        ) if source == capture_event_time::SOURCE
            && revision == "0"
            && after == "0"
            && through == "1" =>
        {
            let pins = Pins {
                snapshot: snapshot_pin,
                attestation: attestation_pin,
                policy: policy_pin,
            };
            let exact = pins.capture().map_err(|_| Error::CaptureSnapshot)?;
            let commit = capture::commit_key(&exact)?;
            if reader.lookup(&commit)?.is_some() {
                reader.check_capture_prefix_replay(&exact, &commit, pins)?;
                return capture::report(&reader, &commit, 1, &exact.schema);
            }
            let read = |path: &std::path::Path| {
                read_private_file(path, uid, capture_event_time::OPERAND_LIMIT as u64)
                    .map_err(|_| Error::CaptureSnapshot)
            };
            let held = reader.hold_capture_prefix(
                pins,
                &read(&file.ok_or(Error::Usage)?)?,
                &read(&PathBuf::from(attestation_path))?,
                &read(&PathBuf::from(policy_path))?,
                &capture::attested_id(&exact)?,
                &stock_capture_landing_slot(source),
                Instant::now() + Duration::from_secs(5),
            )?;
            let deployment = reader.deployment().clone();
            drop(reader);
            capture::record_attested(
                store::open_sqlite_worker(&db, &deployment)?,
                artifacts,
                uid,
                held,
            )
        }
        (
            Some("pending"),
            [
                source,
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
            let mut readers = BTreeMap::new();
            for pin in pins {
                let (schema, reader) = pin.split_once('=').ok_or(Error::InboxConfig)?;
                if readers
                    .insert(schema.to_owned(), reader.to_owned())
                    .is_some()
                {
                    return Err(Error::InboxConfig);
                }
            }
            pending::report(
                &reader,
                &CaptureSelectionRequest {
                    source,
                    consumer,
                    target,
                    target_incarnation,
                    policy,
                    readers: &readers,
                    generation: NonZeroU64::MIN,
                    cut: cut.parse().map_err(|_| Error::InboxConfig)?,
                    after: after.parse().map_err(|_| Error::InboxConfig)?,
                    limit: limit.parse().map_err(|_| Error::InboxConfig)?,
                    exact_inputs: None,
                },
            )
        }
        _ => Err(Error::Usage),
    }
}

fn read_declaration(mode: &[String], input: impl Read) -> Result<Option<Vec<u8>>> {
    match mode {
        [] => Ok(None),
        [mode] if mode == "python-declaration" => Ok(Some(read_declaration_bytes(input)?)),
        _ => Err(Error::Usage),
    }
}

fn read_declaration_bytes(input: impl Read) -> Result<Vec<u8>> {
    let limit = crate::runner::wire::MAX_SOURCE_BYTES;
    let mut source = Vec::new();
    input
        .take(limit as u64 + 1)
        .read_to_end(&mut source)
        .map_err(|_| Error::CaptureConfig)?;
    if source.is_empty() || source.len() > limit {
        return Err(Error::CaptureConfig);
    }
    Ok(source)
}
