//! Owner-facing projection of positive, read-only retention evidence.
use super::{CONFIG, Profile, read_private_config};
use flow_model::{Error, native_history::ObjectPin};
use flow_store::{
    native_history::BatchArchiveReferences,
    native_task::history_scope::{PendingExport, PublishedRoot, read_retention_report},
};
use serde_json::{Value, json};
use std::path::Path;

pub(super) fn inspect(profile: &Path, previous: &Path) -> Result<Value, Error> {
    let (paths, deployment, scope) = Profile::read(profile)?.authority();
    let scope = scope.ok_or(CONFIG)?;
    let uid = rustix::process::geteuid().as_raw();
    let observed: ObjectPin =
        read_private_config(previous, uid, 1024).map_err(|_| Error("INVALID_HISTORY_ROOT_PIN"))?;
    // The passive entry point deliberately opens the sidecar read-only.
    // ScopeGuard::acquire is a writer entry point and can recover a journal.
    let report = read_retention_report(paths, &scope, &deployment, &observed)
        .map_err(|_| Error("HISTORY_RETENTION_UNAVAILABLE"))?;
    let pending = match report.pending_export {
        PendingExport::Absent => json!({"status": "absent"}),
        PendingExport::Pinned { batch, archive } => json!({
            "status": "pinned", "batch_id": batch.batch_id, "archive": archive_pins(archive),
        }),
        PendingExport::Indeterminate { batch, .. } => json!({
            "status": "indeterminate", "batch_id": batch.map(|batch| batch.batch_id),
        }),
    };
    Ok(json!({
        "format": "rustflow.history-retention-report/1",
        "previous": published_root(report.previous),
        "head": published_root(report.head),
        "pending_export": pending,
    }))
}

fn published_root(published: PublishedRoot) -> Value {
    let archives: Vec<_> = published
        .archives
        .into_iter()
        .map(|entry| {
            json!({
                "batch_id": entry.batch.batch_id,
                "catalog_copy": entry.catalog_copy,
                "archive": archive_pins(entry.archive),
            })
        })
        .collect();
    let mut root = json!({"root": published.root, "pages": published.pages, "archives": archives});
    if let Some(layout) = published.packed_layout {
        root["packed_layout"] = json!(layout);
    }
    root
}

fn archive_pins(archive: BatchArchiveReferences) -> Value {
    json!({"manifest": archive.manifest, "parquet": archive.parquet})
}
