//! One page of metadata from an explicitly pinned capture cut. This is not
//! an exact delivery request and never opens the destination or artifact store.
use super::{Error, Result, read_private_json, validate_file, write_response};
use flow_model::{
    native_selection::{CaptureSelectionRequest, PendingCaptureSelection},
    native_task::{Deployment, TaskCommands},
};
use flow_store::native_task::SqliteTaskStore;
use serde::Deserialize;
use serde_json::json;
use std::{
    collections::BTreeMap,
    num::NonZeroU64,
    path::{Path, PathBuf},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    version: u8,
    native_db: PathBuf,
    namespace: String,
    incarnation: String,
    source: String,
    cut: i64,
    after: i64,
    limit: u32,
    consumer: String,
    target: String,
    target_incarnation: String,
    generation: NonZeroU64,
    policy: String,
    readers: Vec<ReaderPin>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReaderPin {
    schema: String,
    reader: String,
}

pub(super) fn inspect(path: &Path, uid: u32) -> Result<u8> {
    let config: Config = read_private_json(path, uid)?;
    let count = config.readers.len();
    let readers: BTreeMap<_, _> = config
        .readers
        .into_iter()
        .map(|pin| (pin.schema, pin.reader))
        .collect();
    let request = CaptureSelectionRequest {
        consumer: &config.consumer,
        target: &config.target,
        target_incarnation: &config.target_incarnation,
        generation: config.generation,
        policy: &config.policy,
        source: &config.source,
        cut: config.cut,
        after: config.after,
        limit: config.limit,
        readers: &readers,
        exact_inputs: None,
    };
    if config.version != 1 || readers.len() != count || !request.is_valid() {
        return Err(Error::InboxConfig);
    }
    validate_file(&config.native_db, uid)?;
    let store = super::super::store::open_sqlite_read_only(&config.native_db)?;
    if store.deployment()
        != &(Deployment {
            namespace: config.namespace,
            incarnation: config.incarnation,
        })
    {
        return Err(Error::InboxConfig);
    }
    report(&store, &request)
}

pub(super) fn report(store: &SqliteTaskStore, request: &CaptureSelectionRequest<'_>) -> Result<u8> {
    report_selection(&store.plan_pending_capture_inputs(request)?, request)
}

/// Report one pending page read from either native store.
pub(super) fn report_selection(
    selection: &PendingCaptureSelection,
    request: &CaptureSelectionRequest<'_>,
) -> Result<u8> {
    let batches: Vec<_> = selection
        .batches()
        .iter()
        .map(|selected| {
            let batch = &selected.batch;
            json!({
                "revision": batch.capture.revision(),
                "commit": batch.commit,
                "schema": batch.capture.schema,
                "reader": selected.reader,
                "materializations": batch.materializations.iter().map(|m| &m.id).collect::<Vec<_>>(),
            })
        })
        .collect();
    write_response(&json!({
        "version": 1, "status": "pending_page", "source": request.source,
        "cut": request.cut, "after": request.after, "next_after": selection.next_after(),
        "scope": selection.scope().digest(), "digest": selection.digest(), "batches": batches,
    }))?;
    Ok(0)
}
