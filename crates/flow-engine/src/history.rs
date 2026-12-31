//! The `history.export` maintenance job: what the engine decides.
//!
//! The export itself is done by the worker outside the engine, with the
//! publisher `rflow history export-engine` uses: it reserves accepted
//! outcomes under batches and writes each as Parquet with its manifest
//! ([`flow_store_api::read::reserve_history`]), then reserves the manifests
//! of finished runs whose outcomes are all exported and writes each batch of
//! them as one file ([`flow_store_api::history`]), acknowledging every
//! batch once its files are in place. The runs of a registered flow with
//! `generate.history.export: false` are left out of every reservation and
//! probe ([`crate::generation::FlowExports`]), and run retention does not
//! wait for their archive. The engine decides whether the job exists, who
//! may claim it and where it writes:
//!
//! - it is due only while the applied project declares a history
//!   destination and `generate.history.export` resolves on ([`applied`]);
//!   without one no `history.export` job is due or claimed and nothing is
//!   written;
//! - only a worker whose roles hold the kind (the `history` family) claims
//!   it, and a worker profile that declares `destinations` must list the
//!   history destination ([`destination_refusal`]);
//! - the claim carries the destination's location (a directory or an S3
//!   bucket and prefix, [`crate::destination`]), read in the claim
//!   transaction.
//!
//! Whether there is anything to export is the publisher's to compute: a
//! worker probes, read-only, before it claims, so a deployment with nothing
//! new gives no claim and no write. A successful step leaves the job due
//! (the probe gates the next one); a failed one makes it due again after
//! [`crate::MaintenanceSettings::history_interval_ms`], which also spaces
//! the probes of a resident worker. The job deletes nothing.
//!
//! While history is exported, run retention keeps a run until an
//! acknowledged batch holds its manifest (`unexported_history`,
//! [`crate::retention`]), and the run's tombstone names that batch.

use crate::destination::Location;
use crate::eligibility::WorkerProfile;
use crate::maintenance::MaintenanceRefusal;
use crate::project::{SINGLETON, stored_values};
use crate::{Engine, Result, require};
use flow_store_api::history::HistoryRunsPin;
use flow_store_api::{Intent, ResourceKind, Store, StoreError, StoreResult, Tx};

/// Default `history.export` interval: a resident worker probes for newly
/// finished runs at most this often (a worker about to exit after running
/// tasks probes once more), and a failed step is retried after it.
pub const DEFAULT_HISTORY_INTERVAL_MS: i64 = 60 * 1000;

/// The applied history export: the project's one history destination.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryExport {
    pub destination: String,
    /// Where batches are written: an absolute directory or an S3 bucket
    /// and prefix.
    pub location: Location,
    /// The project generation that last changed the `generation` resource.
    pub generation: i64,
}

fn corrupt(what: &str) -> StoreError {
    StoreError::Corrupt(format!("applied history setting {what}"))
}

/// The applied history export, or `None` when no project declared a
/// history destination or `generate.history.export` resolves off.
pub(crate) fn applied<T: Tx + ?Sized>(tx: &mut T) -> StoreResult<Option<HistoryExport>> {
    let Some(row) = tx.load_resource(ResourceKind::Generation, SINGLETON)? else {
        return Ok(None);
    };
    let values = stored_values(&row.document).ok_or_else(|| corrupt("document"))?;
    let get = |path: &str| values.iter().find(|value| value.path == path);
    if get("history.export").and_then(|value| value.value.as_bool()) != Some(true) {
        return Ok(None);
    }
    let mut found = None;
    for value in &values {
        let Some(name) = value
            .path
            .strip_prefix("destinations.")
            .and_then(|rest| rest.strip_suffix(".kind"))
        else {
            continue;
        };
        if value.value.as_str() != Some("history") {
            continue;
        }
        if found.is_some() {
            return Err(corrupt("destinations: more than one history destination"));
        }
        let location =
            crate::destination::applied(|path| get(path).map(|value| &value.value), name)
                .map_err(corrupt)?;
        found = Some(HistoryExport {
            destination: name.to_owned(),
            location,
            generation: row.changed_generation,
        });
    }
    Ok(found)
}

/// The destination guard of a `history.export` claim: a worker whose
/// profile declares `destinations` must list the history destination.
pub fn destination_refusal(
    profile: &WorkerProfile,
    export: &HistoryExport,
) -> Option<MaintenanceRefusal> {
    let declared = profile.destinations.as_ref()?;
    (!declared.contains(&export.destination)).then_some(MaintenanceRefusal::DestinationNotHeld)
}

impl<S: Store> Engine<S> {
    /// Where a removed run's manifest is, from one read: the applied
    /// history export and the acknowledged pin of run batch `batch` (a
    /// tombstone's `archive_batch`), each `None` when absent.
    pub fn history_archive(
        &mut self,
        batch: &str,
    ) -> Result<(Option<HistoryExport>, Option<HistoryRunsPin>)> {
        require(flow_model::native_task::valid_digest(batch))?;
        let mut tx = self.store.begin(Intent::Read)?;
        let export = applied(&mut tx)?;
        let pin = tx.load_history_runs_pin(batch)?;
        Ok((export, pin))
    }
}
