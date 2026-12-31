//! The `catalog.export` maintenance job: what the engine decides.
//!
//! The export itself (reading the deployment's own store and sealing a
//! `rustflow.read/2` generation) is done by the worker outside the store,
//! with the exporter the export commands use. The engine decides whether
//! the job exists, who may claim it and what it publishes:
//!
//! - it is due only while the applied project declares a catalog
//!   destination and `generate.catalog.export` resolves on
//!   ([`applied`]); without one no `catalog.export` job is due or claimed;
//! - only a worker whose roles hold the kind (the `catalog` family) claims
//!   it, and a worker profile that declares `destinations` must list every
//!   catalog destination ([`destination_refusal`]);
//! - the claim carries the applied settings, read in the claim
//!   transaction: the destinations' directories, the window
//!   (`generate.catalog.window`), whether failure messages are published
//!   (`generate.failure-text.export: message`) and
//!   `retention.catalog.keep-generations`.
//!
//! Whether the export would change anything is the exporter's content
//! identity, which only the worker can compute: a worker probes, read-only,
//! before it claims, so an unchanged store gives no claim and no write. A
//! successful step leaves the job due (the probe gates the next one); a
//! failed one makes it due again after
//! [`crate::MaintenanceSettings::catalog_interval_ms`], which also spaces
//! the probes of a resident worker.

use crate::eligibility::WorkerProfile;
use crate::maintenance::MaintenanceRefusal;
use crate::project::{SINGLETON, stored_values};
use flow_store_api::{ResourceKind, StoreError, StoreResult, Tx};

/// The `retention_policy` resource that holds `keep-generations`.
pub const CATALOG_RETENTION: &str = "catalog";
/// Default `catalog.export` interval: a resident worker probes for a
/// change at most this often (a worker about to exit after running tasks
/// probes once more), and a failed step is retried after it.
pub const DEFAULT_CATALOG_INTERVAL_MS: i64 = 60 * 1000;

/// One local-directory catalog destination of the applied project.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogDestination {
    pub name: String,
    /// The absolute directory the catalog is published to.
    pub directory: String,
}

/// What one `catalog.export` step publishes, from the applied project.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogExport {
    /// In name order; never empty.
    pub destinations: Vec<CatalogDestination>,
    /// `generate.catalog.window.runs-per-flow`.
    pub runs_per_flow: u32,
    /// `generate.catalog.window.days`.
    pub days: u32,
    /// `generate.failure-text.export` is `message`.
    pub failure_messages: bool,
    /// `retention.catalog.keep-generations`; `None` keeps every generation.
    pub keep_generations: Option<u32>,
    /// `generate.source-in-exports`: each declared task carries its source
    /// text (a flow's `source-in-exports: false` still leaves it out).
    pub source: bool,
    /// The project generation that last changed the `generation` resource.
    pub generation: i64,
}

impl CatalogExport {
    /// The export command options these settings stand for, in the order
    /// `rflow catalog export-engine` takes them.
    pub fn options(&self) -> Vec<String> {
        let mut options = vec![
            "--runs-per-flow".to_owned(),
            self.runs_per_flow.to_string(),
            "--days".to_owned(),
            self.days.to_string(),
        ];
        if self.failure_messages {
            options.push("--failure-messages".to_owned());
        }
        if self.source {
            options.push("--source".to_owned());
        }
        if let Some(keep) = self.keep_generations {
            options.push("--keep-generations".to_owned());
            options.push(keep.to_string());
        }
        options
    }
}

fn corrupt(what: &str) -> StoreError {
    StoreError::Corrupt(format!("applied catalog setting {what}"))
}

/// The applied catalog export, or `None` when no project declared a catalog
/// destination or `generate.catalog.export` resolves off.
pub(crate) fn applied<T: Tx + ?Sized>(tx: &mut T) -> StoreResult<Option<CatalogExport>> {
    let Some(row) = tx.load_resource(ResourceKind::Generation, SINGLETON)? else {
        return Ok(None);
    };
    let values = stored_values(&row.document).ok_or_else(|| corrupt("document"))?;
    let get = |path: &str| values.iter().find(|value| value.path == path);
    if get("catalog.export").and_then(|value| value.value.as_bool()) != Some(true) {
        return Ok(None);
    }
    let mut destinations = Vec::new();
    for value in &values {
        let Some(name) = value
            .path
            .strip_prefix("destinations.")
            .and_then(|rest| rest.strip_suffix(".kind"))
        else {
            continue;
        };
        if value.value.as_str() != Some("catalog") {
            continue;
        }
        let directory = get(&format!("destinations.{name}.directory"))
            .and_then(|value| value.value.as_str())
            .filter(|directory| directory.starts_with('/'))
            .ok_or_else(|| corrupt("destination directory"))?;
        destinations.push(CatalogDestination {
            name: name.to_owned(),
            directory: directory.to_owned(),
        });
    }
    if destinations.is_empty() {
        return Ok(None);
    }
    destinations.sort_by(|a, b| a.name.cmp(&b.name));
    let number = |path: &str, default: u32| match get(path) {
        None => Ok(default),
        Some(value) => value
            .value
            .as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .ok_or_else(|| corrupt(path)),
    };
    let keep_generations =
        match tx.load_resource(ResourceKind::RetentionPolicy, CATALOG_RETENTION)? {
            None => None,
            Some(row) => stored_values(&row.document)
                .ok_or_else(|| corrupt("retention"))?
                .into_iter()
                .find(|value| value.path == "keep-generations")
                .map(|value| {
                    value
                        .value
                        .as_u64()
                        .and_then(|n| u32::try_from(n).ok())
                        .filter(|n| *n >= 1)
                        .ok_or_else(|| corrupt("keep-generations"))
                })
                .transpose()?,
        };
    Ok(Some(CatalogExport {
        destinations,
        runs_per_flow: number("catalog.window.runs-per-flow", 200)?,
        days: number("catalog.window.days", 30)?,
        failure_messages: get("failure-text.export").and_then(|value| value.value.as_str())
            == Some("message"),
        keep_generations,
        source: get("source-in-exports").and_then(|value| value.value.as_bool()) == Some(true),
        generation: row.changed_generation,
    }))
}

/// The destination guard of a `catalog.export` claim: a worker whose
/// profile declares `destinations` must list every catalog destination.
pub fn destination_refusal(
    profile: &WorkerProfile,
    export: &CatalogExport,
) -> Option<MaintenanceRefusal> {
    let declared = profile.destinations.as_ref()?;
    export
        .destinations
        .iter()
        .any(|destination| !declared.contains(&destination.name))
        .then_some(MaintenanceRefusal::DestinationNotHeld)
}
