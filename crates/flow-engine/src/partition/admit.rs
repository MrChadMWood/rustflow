//! Guard 8's asset inputs on the claim path (R32-M4-01, PT-04a).
//!
//! An invocation whose partition document has input ports reads each
//! port's slices at its run's pins ([`super::task_slices`]). Its first
//! admission resolves every required slice against the current record
//! (`Tx::load_slice_records`, the newest by `(accepted_at_ms, commit)`,
//! whichever run wrote it) and pins the result in `asset_input` rows under
//! the invocation lock; every later admission (a retry, a re-entry, a
//! recovery or a resume) reads those rows back, so inputs never move
//! under it (S07). Records are immutable and read without a lock; the cut
//! is the statement's, and `resolved_at_ms` records it.
//!
//! A slice is pinned `bound` to a value record, `empty` to an empty one
//! (delivered as absent, not missing), `missing` when it has none (only
//! admitted under `missing: allow`; `fail` and `wait` are decided by
//! guard 8 before anything is pinned), or `out_of_range` when it lies
//! outside the asset's extent (no dependency). A retired (`nonexistent`)
//! slice is still required: its record, if any, is bound.

use super::pins::{Pins, StoreMembership};
use super::ports::{Missing, task_slices};
use crate::assets::TaskAssets;
use flow_core::slices::{Domain, SliceState};
use flow_store_api::partitions::{
    AssetInputContext, AssetInputRow, AssetInputState, AssetPort, Coverage, MissingPolicy,
    SliceWindow,
};
use flow_store_api::{ClaimContext, StoreError, StoreResult, Tx};
use std::collections::BTreeMap;

pub(crate) fn policy(missing: Missing) -> MissingPolicy {
    match missing {
        Missing::Fail => MissingPolicy::Fail,
        Missing::Wait => MissingPolicy::Wait,
        Missing::Allow => MissingPolicy::Allow,
    }
}

/// Fill `ctx.asset_inputs`: the pins of an earlier admission, else each
/// port's slices resolved against the current records as the rows an
/// admission at the next epoch would insert. Nothing for an invocation
/// without input ports.
pub fn fill<T: Tx + ?Sized>(tx: &mut T, ctx: &mut ClaimContext, limit: usize) -> StoreResult<()> {
    let row = &ctx.invocation;
    let corrupt = |what: String| {
        StoreError::Corrupt(format!(
            "task {} of run {}: {what}",
            row.id.task, row.id.run
        ))
    };
    // As `explain` reads it: no document, no ports.
    let Some(assets) = TaskAssets::parse(&row.assets) else {
        return Ok(());
    };
    let Some(partitions) = &assets.partitions else {
        return Ok(());
    };
    if partitions.ports.inputs.is_empty() {
        return Ok(());
    }
    let pins = Pins::load(tx, &ctx.run)?.unwrap_or_else(|| Pins::empty(ctx.run.created_at_ms));
    let window = |asset: &str, key: &str| -> Option<SliceWindow> {
        let binding = partitions.bindings.get(asset)?;
        match pins.domains.get(&binding.domain).ok()? {
            Domain::Time(time) => time.window(key).ok().map(|w| SliceWindow {
                start_s: w.start_s,
                end_s: w.end_s,
            }),
            _ => None,
        }
    };
    let mut out = AssetInputContext::default();
    let pinned = tx.load_asset_inputs(&row.id.run, Some(&row.id.task))?;
    if !pinned.is_empty() {
        out.pinned = true;
        let mut by_parameter: BTreeMap<String, Vec<AssetInputRow>> = BTreeMap::new();
        for input in pinned {
            by_parameter
                .entry(input.parameter.clone())
                .or_default()
                .push(input);
        }
        for input in &partitions.ports.inputs {
            let rows = by_parameter.remove(&input.parameter).unwrap_or_default();
            out.ports.push(AssetPort {
                parameter: input.parameter.clone(),
                asset: input.asset.clone(),
                missing: policy(input.missing),
                rows,
            });
        }
        if !by_parameter.is_empty() {
            return Err(corrupt("pinned asset inputs of an undeclared port".into()));
        }
    } else {
        let outputs: Vec<&str> = assets.outputs.keys().map(String::as_str).collect();
        let slices = {
            let membership = StoreMembership::new(&mut *tx, &pins.revisions);
            let slices = task_slices(&outputs, partitions, &pins, &membership, limit);
            if let Some(error) = membership.finish() {
                return Err(error);
            }
            slices.map_err(|why| corrupt(format!("its pinned slices no longer compute: {why}")))?
        };
        let epoch = row.epoch.saturating_add(1);
        for input in &partitions.ports.inputs {
            let Some(port) = slices.inputs.get(&input.parameter) else {
                return Err(corrupt(format!("input {} has no slices", input.parameter)));
            };
            let keys: Vec<String> = port
                .slices
                .iter()
                .filter(|slice| slice.state != SliceState::OutOfRange)
                .map(|slice| slice.key.clone())
                .collect();
            let records: BTreeMap<String, _> = if keys.is_empty() {
                BTreeMap::new()
            } else {
                tx.load_slice_records(&input.asset, &keys)?
                    .into_iter()
                    .map(|record| (record.partition.clone().unwrap_or_default(), record))
                    .collect()
            };
            let rows = port
                .slices
                .iter()
                .map(|slice| {
                    let mut pin = AssetInputRow {
                        run: row.id.run.clone(),
                        task: row.id.task.clone(),
                        parameter: input.parameter.clone(),
                        partition_key: slice.key.clone(),
                        asset: input.asset.clone(),
                        state: AssetInputState::Missing,
                        commit: None,
                        slot: None,
                        source_run: None,
                        epoch,
                        resolved_at_ms: ctx.now_ms,
                    };
                    if slice.state == SliceState::OutOfRange {
                        pin.state = AssetInputState::OutOfRange;
                    } else if let Some(record) = records.get(&slice.key) {
                        pin.commit = Some(record.commit.clone());
                        pin.source_run = Some(record.run.clone());
                        if record.coverage == Coverage::Empty {
                            pin.state = AssetInputState::Empty;
                        } else {
                            pin.state = AssetInputState::Bound;
                            pin.slot = Some(record.slot.clone());
                        }
                    }
                    pin
                })
                .collect();
            out.ports.push(AssetPort {
                parameter: input.parameter.clone(),
                asset: input.asset.clone(),
                missing: policy(input.missing),
                rows,
            });
        }
    }
    for input in out.ports.iter().flat_map(|port| port.rows.iter()) {
        if let Some(found) = window(&input.asset, &input.partition_key) {
            out.windows
                .insert((input.asset.clone(), input.partition_key.clone()), found);
        }
    }
    ctx.asset_inputs = out;
    Ok(())
}
