//! Completion with partitions (R32-M4-01, PT-04b): what an accepted
//! success records per slice, prepared from the run's pins.
//!
//! The completion transaction, after the invocation's own locks:
//!
//! 1. [`prepare`] recomputes the invocation's port slices from its stored
//!    partition document and the run's pins (the requested coverage, fixed
//!    at submission), and resolves each slice the envelope names to its
//!    `order_key`. On a `reported` output port a named key is resolved
//!    against the domain at the completion's own instant: a key of the
//!    domain, inside the asset's extent, whose window has ended (unless the
//!    asset includes open windows); a dynamic key need not be a member yet.
//!    Nothing here refuses: a key it cannot resolve is left out, and
//!    [`crate::assets::records`] refuses the envelope for it.
//! 2. The decision writes one record per reported slice
//!    ([`crate::assets::records`]).
//! 3. Last, after every other lock (unit facts take lock 9),
//!    [`register_keys`] takes lock 10 on each dynamic domain a reported key
//!    is new to, in name order, adds the keys as members (source
//!    `completion`, one new revision per domain) and gives their records
//!    the members' ordinals as order keys.
//!
//! Requested and actual coverage are never conflated: the requested
//! slices are recomputed from the pins, the actual ones are the records
//! ([`SliceCoverage`]).

use super::pins::{Pins, StoreMembership};
use super::ports::{TaskSlices, task_slices};
use crate::assets::TaskAssets;
use crate::envelope::{Envelope, instance};
use crate::plan::SlotContract;
use flow_core::slices::{self, Domain, Membership, Pinned, SliceState};
use flow_store_api::partitions::PartitionMutation;
use flow_store_api::{InvocationRow, MaterializationRow, Mutation, RunRow, StoreError, Tx};
use std::collections::{BTreeMap, BTreeSet};

/// The `source` a completion records on the members it adds.
pub const SOURCE: &str = "completion";

/// One partitioned output of an invocation, as its completion checks it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Requested {
    pub domain: String,
    /// A `reported` port: the body names its slices.
    pub reported: bool,
    /// The slot must report every requested slice (value or empty).
    pub required: bool,
    /// The required output slices fixed at submission.
    pub requested: BTreeSet<String>,
    /// The order key of each slice the envelope names that the asset may
    /// hold. A named key absent here is refused.
    pub order: BTreeMap<String, i64>,
}

/// What [`crate::assets::records`] needs of an invocation with
/// partitions.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Recording {
    /// By asset key.
    pub outputs: BTreeMap<String, Requested>,
    /// Dynamic domain to the reported keys that are not live members now:
    /// [`register_keys`] makes them members.
    pub new_keys: BTreeMap<String, BTreeSet<String>>,
}

/// An invocation's stored partition document, the run's pins and the port
/// slices they give, or `None` for an invocation without partitions.
pub struct Stored {
    pub assets: TaskAssets,
    pub pins: Pins,
    pub slices: TaskSlices,
}

/// Recompute an invocation's port slices from the stored rows: the
/// requirements its submission fixed.
pub fn stored<T: Tx + ?Sized>(
    tx: &mut T,
    run: &RunRow,
    invocation: &InvocationRow,
    limit: usize,
) -> Result<Option<Stored>, StoreError> {
    let Some(assets) = TaskAssets::parse(&invocation.assets) else {
        return Ok(None);
    };
    let Some(partitions) = &assets.partitions else {
        return Ok(None);
    };
    // A plan whose ports use no domain stores no pins.
    let pins = Pins::load(tx, run)?.unwrap_or_else(|| Pins::empty(run.created_at_ms));
    let outputs: Vec<&str> = assets.outputs.keys().map(String::as_str).collect();
    let membership = StoreMembership::new(tx, &pins.revisions);
    let slices = task_slices(&outputs, partitions, &pins, &membership, limit);
    if let Some(error) = membership.finish() {
        return Err(error);
    }
    let slices = slices.map_err(|why| {
        StoreError::Corrupt(format!(
            "task {} of run {}: its pinned slices no longer compute: {why}",
            invocation.id.task, run.run
        ))
    })?;
    Ok(Some(Stored {
        assets,
        pins,
        slices,
    }))
}

/// Dynamic keys as members, for the extent and window checks of a reported
/// key: whether a dynamic key exists is the completion's to decide, by
/// adding it.
struct AnyDynamic;

impl Membership for AnyDynamic {
    fn ordinal(&self, _: &str, _: &str) -> Result<Option<i64>, String> {
        Ok(Some(0))
    }

    fn after(&self, _: &str, _: Option<i64>, _: usize) -> Result<Vec<(String, i64)>, String> {
        Ok(Vec::new())
    }

    fn last(&self, _: &str, _: usize) -> Result<Vec<(String, i64)>, String> {
        Ok(Vec::new())
    }
}

fn corrupt(what: String) -> StoreError {
    StoreError::Corrupt(what)
}

fn library(error: slices::Error) -> StoreError {
    corrupt(format!("partition slices: {error}"))
}

/// The recording of `envelope`'s success for `invocation` of `run`, or
/// `None` for an invocation without partitions. Reads only, without a
/// lock: pins, definitions and member rows are history.
pub fn prepare<T: Tx + ?Sized>(
    tx: &mut T,
    run: &RunRow,
    invocation: &InvocationRow,
    envelope: &Envelope,
    limit: usize,
    now_ms: i64,
) -> Result<Option<Recording>, StoreError> {
    let Some(Stored {
        assets,
        pins,
        slices,
    }) = stored(tx, run, invocation, limit)?
    else {
        return Ok(None);
    };
    let partitions = assets.partitions.as_ref().expect("stored has partitions");
    let Ok(contracts) = serde_json::from_str::<Vec<SlotContract>>(&invocation.output_slots) else {
        return Err(corrupt("stored output slots do not parse".into()));
    };
    let domains = &pins.domains;
    let now = Pinned {
        cut_s: now_ms.div_euclid(1000),
        membership: &AnyDynamic,
        selections: &pins.selections,
    };
    let mut recording = Recording::default();
    for (asset, port) in &slices.outputs {
        let Some(domain) = &port.domain else {
            continue;
        };
        let Some(slot) = assets.outputs.get(asset) else {
            return Err(corrupt(format!("output {asset} has no slot")));
        };
        let mut requested = Requested {
            domain: domain.clone(),
            reported: port.reported,
            required: contracts
                .iter()
                .any(|contract| &contract.slot == slot && contract.required),
            requested: port.required().map(str::to_owned).collect(),
            order: BTreeMap::new(),
        };
        let named: BTreeSet<&str> = envelope
            .outputs
            .iter()
            .map(|output| output.slot.as_str())
            .chain(envelope.empty.iter().map(String::as_str))
            .filter_map(|name| match instance(name) {
                (base, Some(key)) if base == slot => Some(key),
                _ => None,
            })
            .collect();
        for key in named {
            if !port.reported {
                if requested.requested.contains(key) {
                    let membership = StoreMembership::new(&mut *tx, &pins.revisions);
                    let order = domains.order_key(domain, key, &membership);
                    if let Some(error) = membership.finish() {
                        return Err(error);
                    }
                    if let Some(order) = order.map_err(library)? {
                        requested.order.insert(key.to_owned(), order);
                    }
                }
                continue;
            }
            if domains.check_key(domain, key).is_err() {
                continue;
            }
            let binding = partitions
                .bindings
                .get(asset)
                .ok_or_else(|| corrupt(format!("output {asset} has no binding")))?;
            let extent = binding.extent.extent(domains, domain).map_err(library)?;
            if domains.state(domain, key, &extent, &now).map_err(library)? != SliceState::Required {
                continue;
            }
            // Each dynamic key of the slice (the key itself, or one
            // coordinate of a multi key) that is not a live member is new.
            let dynamic: Vec<(&str, &str)> = match domains.get(domain).map_err(library)? {
                Domain::Dynamic => vec![(domain.as_str(), key)],
                Domain::Multi(multi) => multi
                    .dimensions
                    .iter()
                    .zip(slices::key::split(key))
                    .filter(|((_, target), _)| matches!(domains.get(target), Ok(Domain::Dynamic)))
                    .map(|((_, target), part)| (target.as_str(), part))
                    .collect(),
                _ => Vec::new(),
            };
            let mut order = None;
            for (target, part) in dynamic {
                let member = tx.load_partition_member(target, part)?;
                if member
                    .as_ref()
                    .is_none_or(|member| member.retired_revision.is_some())
                {
                    recording
                        .new_keys
                        .entry(target.to_owned())
                        .or_default()
                        .insert(part.to_owned());
                }
                // A known key keeps its ordinal; a new one gets its own
                // under the domain lock.
                order = Some(member.map_or(0, |member| member.ordinal));
            }
            let order = match domains.get(domain).map_err(library)? {
                Domain::Dynamic => order.unwrap_or(0),
                _ => domains
                    .order_key(domain, key, &AnyDynamic)
                    .map_err(library)?
                    .unwrap_or(0),
            };
            requested.order.insert(key.to_owned(), order);
        }
        recording.outputs.insert(asset.clone(), requested);
    }
    Ok(Some(recording))
}

/// Make the reported keys that are new to their dynamic domain members, in
/// the completion's transaction, and give their records the members'
/// ordinals. Takes lock 10 (each domain row, ascending by name) and must be
/// the transaction's last lock. A key another transaction added meanwhile
/// is unchanged and keeps its ordinal.
pub fn register_keys<T: Tx>(
    tx: &mut T,
    recording: &Recording,
    mutations: &mut Vec<Mutation>,
    now_ms: i64,
) -> crate::Result<()> {
    for (domain, keys) in &recording.new_keys {
        let row = tx.load_partition_domain(domain)?.ok_or_else(|| {
            corrupt(format!(
                "pinned partition domain {domain} is not registered"
            ))
        })?;
        let keys: Vec<String> = keys.iter().cloned().collect();
        let (added, _) = crate::partition_domains::membership_mutations(
            tx,
            &row,
            &keys,
            &[],
            SOURCE,
            None,
            now_ms,
        )?;
        let mut ordinals: BTreeMap<String, i64> = BTreeMap::new();
        for mutation in &added {
            if let Mutation::Partitions(PartitionMutation::InsertMember(member)) = mutation {
                ordinals.insert(member.key.clone(), member.ordinal);
            }
        }
        for key in &keys {
            if !ordinals.contains_key(key)
                && let Some(member) = tx.load_partition_member(domain, key)?
            {
                ordinals.insert(key.clone(), member.ordinal);
            }
        }
        for mutation in mutations.iter_mut() {
            let Mutation::InsertMaterialization(record) = mutation else {
                continue;
            };
            let direct = recording
                .outputs
                .get(&record.asset)
                .is_some_and(|requested| &requested.domain == domain);
            if let (true, Some(key)) = (direct, &record.partition)
                && let Some(ordinal) = ordinals.get(key)
            {
                record.order_key = *ordinal;
            }
        }
        mutations.extend(added);
    }
    Ok(())
}

/// An invocation's requested coverage beside its actual coverage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SliceCoverage {
    /// Each output port's slices at the run's pins, by asset: what the
    /// submission requested (`required` slices), and those it did not.
    pub requested: BTreeMap<String, super::PortSlices>,
    /// The records the invocation's accepted success wrote, by `(asset,
    /// partition)`: a value or an accepted empty slice each. Empty until a
    /// success is accepted.
    pub actual: Vec<MaterializationRow>,
}

impl SliceCoverage {
    /// The requested slices of `asset` with no record: requested and
    /// unfilled.
    pub fn unfilled(&self, asset: &str) -> Vec<&str> {
        let Some(port) = self.requested.get(asset) else {
            return Vec::new();
        };
        port.required()
            .filter(|key| {
                !self.actual.iter().any(|record| {
                    record.asset == asset && record.partition.as_deref().unwrap_or("") == *key
                })
            })
            .collect()
    }
}
