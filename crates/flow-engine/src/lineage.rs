//! The `lineage.emit` maintenance job: what the engine decides.
//!
//! The emission itself (deriving OpenLineage events from a reader snapshot,
//! reserving them under a batch, writing one immutable NDJSON segment and
//! its manifest per batch, then acknowledging) is done by the worker outside
//! the engine, with the emitter `rflow lineage emit` uses
//! ([`flow_store_api::lineage`]). The engine decides whether the job exists,
//! who may claim it and what it emits:
//!
//! - it is due only while the applied project declares a lineage
//!   destination and `generate.lineage.emit` resolves on ([`applied`]);
//!   without one no `lineage.emit` job is due or claimed and nothing is
//!   written;
//! - only a worker whose roles hold the kind (the `lineage` family) claims
//!   it, and a worker profile that declares `destinations` must list every
//!   lineage destination ([`destination_refusal`]);
//! - the claim carries the applied settings, read in the claim
//!   transaction: the destinations' locations (directories or S3 buckets
//!   and prefixes, [`crate::destination`]), the event families
//!   (`generate.lineage.events`) and whether failure messages are published
//!   (`generate.failure-text.export: message`).
//!
//! Whether there is anything to emit is the emitter's to compute: a worker
//! probes, read-only, before it claims, so a deployment with nothing new
//! gives no claim and no write. A successful step leaves the job due (the
//! probe gates the next one); a failed one makes it due again after
//! [`crate::MaintenanceSettings::lineage_interval_ms`], which also spaces
//! the probes of a resident worker.
//!
//! While run events are emitted, run retention keeps a run until its
//! terminal event is acknowledged (`unemitted_lineage`,
//! [`crate::retention`]).

use crate::destination::Location;
use crate::eligibility::WorkerProfile;
use crate::maintenance::MaintenanceRefusal;
use crate::project::{SINGLETON, stored_values};
use flow_store_api::{ResourceKind, StoreError, StoreResult, Tx};

/// Default `lineage.emit` interval: a resident worker probes for new events
/// at most this often (a worker about to exit after running tasks probes
/// once more), and a failed step is retried after it.
pub const DEFAULT_LINEAGE_INTERVAL_MS: i64 = 60 * 1000;
/// Event families, in `generate.lineage.events` order.
pub const FAMILIES: [&str; 3] = ["run", "job", "dataset"];

/// One lineage destination of the applied project.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LineageDestination {
    pub name: String,
    /// Where segments are written: an absolute directory or an S3 bucket
    /// and prefix.
    pub location: Location,
}

/// What one `lineage.emit` step emits, from the applied project.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LineageEmit {
    /// In name order; never empty.
    pub destinations: Vec<LineageDestination>,
    /// `generate.lineage.events`, in [`FAMILIES`] order; never empty.
    pub events: Vec<String>,
    /// `generate.failure-text.export` is `message`.
    pub failure_messages: bool,
    /// `generate.lineage.include-evaluations`: a sensor's evaluator runs
    /// are emitted too (by default they are not).
    pub include_evaluations: bool,
    /// `generate.source-in-exports`: each declared task carries its source
    /// text (a flow's `source-in-exports: false` still leaves it out).
    pub source: bool,
    /// The project generation that last changed the `generation` resource.
    pub generation: i64,
}

impl LineageEmit {
    /// Run events are emitted: their terminal events guard run removal.
    pub fn runs(&self) -> bool {
        self.events.iter().any(|family| family == "run")
    }

    /// The emitter options these settings stand for, in the order
    /// `rflow lineage emit` takes them.
    pub fn options(&self) -> Vec<String> {
        let mut options = vec!["--events".to_owned(), self.events.join(",")];
        if self.failure_messages {
            options.push("--failure-messages".to_owned());
        }
        if self.include_evaluations {
            options.push("--include-evaluations".to_owned());
        }
        if self.source {
            options.push("--source".to_owned());
        }
        options
    }
}

fn corrupt(what: &str) -> StoreError {
    StoreError::Corrupt(format!("applied lineage setting {what}"))
}

/// The applied lineage emission, or `None` when no project declared a
/// lineage destination or `generate.lineage.emit` resolves off.
pub(crate) fn applied<T: Tx + ?Sized>(tx: &mut T) -> StoreResult<Option<LineageEmit>> {
    let Some(row) = tx.load_resource(ResourceKind::Generation, SINGLETON)? else {
        return Ok(None);
    };
    let values = stored_values(&row.document).ok_or_else(|| corrupt("document"))?;
    let get = |path: &str| values.iter().find(|value| value.path == path);
    if get("lineage.emit").and_then(|value| value.value.as_bool()) != Some(true) {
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
        if value.value.as_str() != Some("lineage") {
            continue;
        }
        let location =
            crate::destination::applied(|path| get(path).map(|value| &value.value), name)
                .map_err(corrupt)?;
        destinations.push(LineageDestination {
            name: name.to_owned(),
            location,
        });
    }
    if destinations.is_empty() {
        return Ok(None);
    }
    destinations.sort_by(|a, b| a.name.cmp(&b.name));
    let events = match get("lineage.events") {
        None => FAMILIES.iter().map(|f| (*f).to_owned()).collect(),
        Some(value) => {
            let listed = value
                .value
                .as_array()
                .ok_or_else(|| corrupt("lineage.events"))?;
            if listed
                .iter()
                .any(|f| f.as_str().is_none_or(|f| !FAMILIES.contains(&f)))
            {
                return Err(corrupt("lineage.events"));
            }
            FAMILIES
                .iter()
                .filter(|family| listed.iter().any(|f| f.as_str() == Some(family)))
                .map(|family| (*family).to_owned())
                .collect::<Vec<_>>()
        }
    };
    if events.is_empty() {
        return Ok(None);
    }
    Ok(Some(LineageEmit {
        destinations,
        events,
        failure_messages: get("failure-text.export").and_then(|value| value.value.as_str())
            == Some("message"),
        include_evaluations: get("lineage.include-evaluations")
            .and_then(|value| value.value.as_bool())
            .unwrap_or(false),
        source: get("source-in-exports").and_then(|value| value.value.as_bool()) == Some(true),
        generation: row.changed_generation,
    }))
}

/// The destination guard of a `lineage.emit` claim: a worker whose profile
/// declares `destinations` must list every lineage destination.
pub fn destination_refusal(
    profile: &WorkerProfile,
    emit: &LineageEmit,
) -> Option<MaintenanceRefusal> {
    let declared = profile.destinations.as_ref()?;
    emit.destinations
        .iter()
        .any(|destination| !declared.contains(&destination.name))
        .then_some(MaintenanceRefusal::DestinationNotHeld)
}
