//! Owner-facing projection of positive, read-only retention evidence.
use super::{CONFIG, Profile, read_private_config};
use flow_model::{Error, native_history::ObjectPin};
use flow_store::{
    native_history::BatchArchiveReferences,
    native_task::history_scope::{
        HistoryReference, HistoryRoot, PendingExport, PublishedRoot, RetainedHistoryPins,
        read_archive_root_inventory, read_retention_report,
    },
};
use serde::Deserialize;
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RootReferences {
    version: u32,
    acknowledgements: Vec<ObjectPin>,
    retained: Vec<Holder>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Holder {
    holder: String,
    reference: Reference,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Reference {
    Generation {
        root: ObjectPin,
    },
    Batch {
        acknowledgement: ObjectPin,
    },
    Pack {
        acknowledgements: Vec<ObjectPin>,
        layout: Option<ObjectPin>,
    },
}

pub(super) fn inspect_roots(profile: &Path, references: &Path) -> Result<Value, Error> {
    const REFERENCES: Error = Error("INVALID_HISTORY_ROOT_REFERENCES");
    let (paths, deployment, scope) = Profile::read(profile)?.authority();
    let scope = scope.ok_or(CONFIG)?;
    let uid = rustix::process::geteuid().as_raw();
    let request: RootReferences =
        read_private_config(references, uid, 32 * 1024).map_err(|_| REFERENCES)?;
    if request.version != 1 {
        return Err(REFERENCES);
    }
    let mut retained = RetainedHistoryPins::default();
    for holder in request.retained {
        let reference = match holder.reference {
            Reference::Generation { root } => HistoryReference::Generation(root),
            Reference::Batch { acknowledgement } => HistoryReference::Batch(acknowledgement),
            Reference::Pack {
                acknowledgements,
                layout,
            } => HistoryReference::Pack {
                acknowledgements,
                layout,
            },
        };
        retained
            .pin(&holder.holder, reference)
            .map_err(|_| REFERENCES)?;
    }

    let inventory = read_archive_root_inventory(
        paths,
        &scope,
        &deployment,
        &request.acknowledgements,
        &retained,
    )
    .map_err(|_| Error("HISTORY_ROOT_INVENTORY_UNAVAILABLE"))?;
    let roots: Vec<_> = inventory
        .roots
        .into_iter()
        .map(|entry| {
            let root = match entry.root {
                HistoryRoot::CompletedHead => json!({"kind": "completed_head"}),
                HistoryRoot::CatalogRecovery => json!({"kind": "catalog_recovery"}),
                HistoryRoot::ExportRecovery => json!({"kind": "export_recovery"}),
                HistoryRoot::Retained(holder) => json!({"kind": "retained", "holder": holder}),
                HistoryRoot::Acknowledged(batch) => {
                    json!({"kind": "acknowledged", "batch_id": batch})
                }
            };
            json!({
                "root": root, "batches": entry.batches, "archive_objects": entry.archive_objects,
                "generation": entry.generation, "pack_output_unknown": entry.pack_output_unknown,
            })
        })
        .collect();
    Ok(json!({
        "format": "rustflow.history-archive-root-inventory/1",
        "removal_authority": false,
        "roots": roots,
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
