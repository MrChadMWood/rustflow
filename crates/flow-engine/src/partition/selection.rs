//! A run's resolved selection, for every task of the run (R32-M4-01).
//!
//! A task that records a partitioned asset learns its own partitions from
//! its port slices ([`super::task_slices`]). Every other task of a run that
//! selects partitions reads the same answer here: for each domain the run
//! pins, the `required` keys of its selection at the run's pins (membership
//! at the pinned revision, time partitions ended at the run's cut), and for
//! each partitioned asset of the plan whose domain the run selects, those
//! keys within the asset's extent, which are exactly the keys a task that
//! records the asset produces. Pins and member rows are history, so this is
//! read without a lock, outside the claim, and a membership change after
//! submission is never seen.

use super::document::AssetPartitionSpec;
use super::pins::{Pins, StoreMembership};
use flow_core::slices::{self, Domain, Extent, Pinned, Selection, SliceState, page};
use flow_store_api::partitions::SliceWindow;
use flow_store_api::{StoreError, StoreResult, Tx};
use std::collections::BTreeMap;

/// One selected domain's keys or an asset's keys in it: the `required`
/// keys in selection order and, for a time domain, each key's window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Resolved {
    Keys {
        keys: Vec<String>,
        windows: Vec<Option<SliceWindow>>,
    },
    /// The selection does not resolve here (over the slice limit, or `all`
    /// of a time domain with no start); the message says why.
    Refused(String),
}

/// An asset of the plan bound to a domain the run pins.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssetSelection {
    pub domain: String,
    /// `None` when the run does not select the domain.
    pub keys: Option<Resolved>,
}

/// A run's resolved selection.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunSelection {
    /// Every domain the run pins; `None` for one it does not select. A
    /// multi domain selected through its dimensions holds their product.
    pub domains: BTreeMap<String, Option<Resolved>>,
    /// Each named binding whose domain the run pins.
    pub assets: BTreeMap<String, AssetSelection>,
}

fn resolve(
    pins: &Pins,
    pinned: &Pinned<'_>,
    domain: &str,
    selection: &Selection,
    extent: &Extent,
    limit: usize,
) -> Result<Resolved, slices::Error> {
    let found = match page(
        &pins.domains,
        domain,
        selection,
        extent,
        pinned,
        None,
        limit,
    ) {
        Ok(found) => found,
        Err(slices::Error::Diagnostic(why)) => return Ok(Resolved::Refused(why.message)),
        Err(error) => return Err(error),
    };
    if found.next.is_some() {
        return Ok(Resolved::Refused(format!(
            "the run selects more than {limit} partitions of {domain}"
        )));
    }
    let time = match pins.domains.get(domain) {
        Ok(Domain::Time(time)) => Some(time),
        _ => None,
    };
    let keys: Vec<String> = found
        .slices
        .into_iter()
        .filter(|slice| slice.state == SliceState::Required)
        .map(|slice| slice.key)
        .collect();
    let windows = keys
        .iter()
        .map(|key| {
            time.and_then(|time| time.window(key).ok())
                .map(|window| SliceWindow {
                    start_s: window.start_s,
                    end_s: window.end_s,
                })
        })
        .collect();
    Ok(Resolved::Keys { keys, windows })
}

/// The resolved selection of `run`, or `None` for a run that pins no
/// domain. `bindings` are the plan's partitioned assets; at most `limit`
/// keys per domain or asset.
pub fn run_selection<T: Tx + ?Sized>(
    tx: &mut T,
    run: &str,
    bindings: &BTreeMap<String, AssetPartitionSpec>,
    limit: usize,
) -> StoreResult<Option<RunSelection>> {
    let rows = tx.load_run_partitions(run)?;
    if rows.is_empty() {
        return Ok(None);
    }
    let Some(summary) = tx.load_run_summary(run)? else {
        return Err(StoreError::Corrupt(format!(
            "run {run} has partition pins and no run row"
        )));
    };
    let pins = Pins::from_rows(tx, &summary.run, &rows)?;
    let membership = StoreMembership::new(&mut *tx, &pins.revisions);
    let pinned = Pinned {
        cut_s: pins.cut_s,
        membership: &membership,
        selections: &pins.selections,
    };
    let resolved = collect(&pins, &pinned, bindings, limit);
    if let Some(error) = membership.finish() {
        return Err(error);
    }
    resolved.map(Some).map_err(|why| {
        StoreError::Corrupt(format!(
            "run {run}: its pinned selection does not resolve: {why}"
        ))
    })
}

/// [`run_selection`] at the pins; an error only for a membership read.
fn collect(
    pins: &Pins,
    pinned: &Pinned<'_>,
    bindings: &BTreeMap<String, AssetPartitionSpec>,
    limit: usize,
) -> Result<RunSelection, slices::Error> {
    let mut out = RunSelection::default();
    for domain in pins.revisions.keys() {
        let resolved = match pins.selections.get(domain) {
            None => None,
            Some(selection) => Some(resolve(
                pins,
                pinned,
                domain,
                selection,
                &Extent::default(),
                limit,
            )?),
        };
        out.domains.insert(domain.clone(), resolved);
    }
    for (asset, binding) in bindings {
        if !pins.revisions.contains_key(&binding.domain) {
            continue;
        }
        let keys = match pins.selections.get(&binding.domain) {
            None => None,
            Some(selection) => Some(
                match binding.extent.extent(&pins.domains, &binding.domain) {
                    Err(slices::Error::Diagnostic(why)) => Resolved::Refused(why.message),
                    Err(error) => return Err(error),
                    Ok(extent) => {
                        resolve(pins, pinned, &binding.domain, selection, &extent, limit)?
                    }
                },
            ),
        };
        let domain = binding.domain.clone();
        out.assets
            .insert(asset.clone(), AssetSelection { domain, keys });
    }
    Ok(out)
}
