//! The memory store's partitions and ordering: the same
//! contract as `crate::partitions` and `crate::orders` implement in SQL,
//! with the schema's checks, keys and guards applied directly.

use super::{State, conflict};
use crate::StoreResult;
use crate::orders::*;
use crate::partitions::*;
use crate::rows::*;
use std::collections::BTreeMap;

/// `(run, task, parameter, partition_key)`.
pub(super) type InputKey = (String, String, String, String);

/// The partition and ordering tables of the memory store.
#[derive(Clone, Default)]
pub(super) struct PartitionsOrders {
    pub(super) domains: BTreeMap<String, PartitionDomainRow>,
    /// `(domain, revision)`.
    pub(super) domain_revisions: BTreeMap<(String, i64), DomainRevisionRow>,
    /// `(domain, key, added_revision)`.
    pub(super) members: BTreeMap<(String, String, i64), PartitionMemberRow>,
    pub(super) asset_partitions: BTreeMap<String, AssetPartitionRow>,
    /// `(run, domain)`.
    pub(super) run_partitions: BTreeMap<(String, String), RunPartitionRow>,
    pub(super) asset_inputs: BTreeMap<InputKey, AssetInputRow>,
    pub(super) evaluation_batches: BTreeMap<String, EvaluationBatchRow>,
    /// `automation.exported_evaluation`; absent is 0.
    pub(super) exported: BTreeMap<String, i64>,
    pub(super) streams: BTreeMap<String, OrderStreamRow>,
    /// `(stream, position)`.
    pub(super) units: BTreeMap<(String, String), OrderUnitRow>,
    /// `(stream, position, action, record_digest)`.
    pub(super) marks: BTreeMap<(String, String, &'static str, String), OrderMarkRow>,
    /// `(run, task, stream, position)`.
    pub(super) order_members: BTreeMap<(String, String, String, String), OrderMemberRow>,
    /// `(run, task, epoch, kind)`.
    pub(super) decisions: BTreeMap<(String, String, i64, &'static str), OrderDecisionRow>,
}

fn checked(result: Result<(), &'static str>) -> StoreResult<()> {
    result.or_else(|what| conflict(format!("{what}: check rejected")))
}

/// `(accepted_at_ms, commit)`: the order of a slice's records.
fn newer(a: &MaterializationRow, b: &MaterializationRow) -> bool {
    (a.accepted_at_ms, &a.commit) > (b.accepted_at_ms, &b.commit)
}

impl State {
    /// Whether `run` is unfinished: unsealed, or with an invocation not
    /// terminal, and without a tombstone.
    pub(super) fn unfinished(&self, run: &str) -> bool {
        if self.tombstones.contains_key(run) {
            return false;
        }
        self.runs.get(run).is_some_and(|row| {
            !row.sealed
                || self
                    .invocations
                    .range((run.to_owned(), String::new())..)
                    .take_while(|((owner, _), _)| owner == run)
                    .any(|(_, invocation)| !invocation.state.is_terminal())
        })
    }

    /// The newest record of every slice of `asset` (`None`: of every
    /// asset), by slice.
    pub(super) fn newest_records(
        &self,
        asset: Option<&str>,
    ) -> BTreeMap<(String, String), &MaterializationRow> {
        let mut newest: BTreeMap<(String, String), &MaterializationRow> = BTreeMap::new();
        for row in self.materializations.values() {
            if asset.is_some_and(|asset| asset != row.asset) {
                continue;
            }
            let slice = (row.asset.clone(), row.partition.clone().unwrap_or_default());
            match newest.get(&slice) {
                Some(stored) if !newer(row, stored) => {}
                _ => {
                    newest.insert(slice, row);
                }
            }
        }
        newest
    }

    /// `RetentionFacts::current_records` of `run`.
    pub(super) fn current_records(&self, run: &str) -> i64 {
        self.newest_records(None)
            .values()
            .filter(|row| row.run == run)
            .count() as i64
    }

    /// `RunValue::consumed` of the output `(commit, slot)`.
    pub(super) fn consumed(&self, commit: &str, slot: &str) -> bool {
        self.partitions_orders.asset_inputs.values().any(|input| {
            input.state == AssetInputState::Bound
                && input.commit.as_deref() == Some(commit)
                && input.slot.as_deref() == Some(slot)
                && self.unfinished(&input.run)
        })
    }

    /// `RetentionFacts::pending_consumers` of `run`.
    pub(super) fn pending_consumers(&self, run: &str) -> i64 {
        self.partitions_orders
            .asset_inputs
            .values()
            .filter(|input| {
                input.state == AssetInputState::Bound
                    && input.source_run.as_deref() == Some(run)
                    && input.run != run
                    && self.unfinished(&input.run)
            })
            .count() as i64
    }

    /// `FlowUsage::gate_waiting`.
    pub(super) fn gate_waiting(&self, flow: &str) -> i64 {
        self.invocations
            .values()
            .filter(|invocation| {
                invocation.state == InvocationState::Ready
                    && invocation.gate != "{}"
                    && self
                        .runs
                        .get(&invocation.id.run)
                        .is_some_and(|run| run.flow.as_deref() == Some(flow))
            })
            .count() as i64
    }

    pub(super) fn apply_partition(&mut self, mutation: PartitionMutation) -> StoreResult<()> {
        let p = &mut self.partitions_orders;
        match mutation {
            PartitionMutation::PutDomain {
                expect_revision,
                row,
            } => {
                checked(check_domain(&row))?;
                match (expect_revision, p.domains.get_mut(&row.name)) {
                    (None, None) => {
                        p.domains.insert(row.name.clone(), row);
                    }
                    (None, Some(_)) => return conflict("partition domain exists"),
                    (Some(expect), Some(stored))
                        if stored.revision == expect && stored.kind == row.kind =>
                    {
                        *stored = row;
                    }
                    (Some(expect), _) => {
                        return conflict(format!(
                            "partition domain {} missing or not at revision {expect}",
                            row.name
                        ));
                    }
                }
            }
            PartitionMutation::InsertDomainRevision(row) => {
                if row.revision <= 0 {
                    return conflict("partition domain revision: check rejected");
                }
                let position = (row.domain.clone(), row.revision);
                if p.domain_revisions.contains_key(&position) {
                    return conflict("partition domain revision exists");
                }
                p.domain_revisions.insert(position, row);
            }
            PartitionMutation::InsertMember(row) => {
                checked(check_member(&row))?;
                let position = (row.domain.clone(), row.key.clone(), row.added_revision);
                let live = row.retired_revision.is_none()
                    && p.members.values().any(|stored| {
                        stored.domain == row.domain
                            && stored.key == row.key
                            && stored.retired_revision.is_none()
                    });
                if live || p.members.contains_key(&position) {
                    return conflict("partition member exists");
                }
                p.members.insert(position, row);
            }
            PartitionMutation::RetireMember {
                domain,
                key,
                added_revision,
                retired_revision,
                retired_at_ms,
                reason,
            } => match p
                .members
                .get_mut(&(domain.clone(), key.clone(), added_revision))
            {
                Some(stored) if stored.retired_revision.is_none() => {
                    let mut row = stored.clone();
                    row.retired_revision = Some(retired_revision);
                    row.retired_at_ms = Some(retired_at_ms);
                    row.retired_reason = reason;
                    checked(check_member(&row))?;
                    *stored = row;
                }
                _ => {
                    return conflict(format!(
                        "partition member {domain}/{key}@{added_revision} missing or retired"
                    ));
                }
            },
            PartitionMutation::PutAssetPartition {
                expect_generation,
                row,
            } => {
                if row.changed_generation < 0 {
                    return conflict("asset partition: check rejected");
                }
                match (expect_generation, p.asset_partitions.get_mut(&row.asset)) {
                    (None, None) => {
                        p.asset_partitions.insert(row.asset.clone(), row);
                    }
                    (None, Some(_)) => return conflict("asset partition exists"),
                    (Some(expect), Some(stored))
                        if stored.changed_generation == expect && stored.domain == row.domain =>
                    {
                        *stored = row;
                    }
                    (Some(expect), _) => {
                        return conflict(format!(
                            "asset partition {} missing, of another domain, or not at \
                             generation {expect}",
                            row.asset
                        ));
                    }
                }
            }
            PartitionMutation::InsertRunPartition(row) => {
                if row.revision <= 0 || row.count < 0 {
                    return conflict("run partition: check rejected");
                }
                let position = (row.run.clone(), row.domain.clone());
                if p.run_partitions.contains_key(&position) {
                    return conflict("run partition exists");
                }
                p.run_partitions.insert(position, row);
            }
            PartitionMutation::InsertAssetInput(row) => {
                checked(check_asset_input(&row))?;
                let position = (
                    row.run.clone(),
                    row.task.clone(),
                    row.parameter.clone(),
                    row.partition_key.clone(),
                );
                if p.asset_inputs.contains_key(&position) {
                    return conflict("asset input exists");
                }
                p.asset_inputs.insert(position, row);
            }
            PartitionMutation::InsertEvaluationBatch(row) => {
                checked(check_evaluation_batch(&row))?;
                if p.evaluation_batches.contains_key(&row.batch) {
                    return conflict("evaluation batch exists");
                }
                p.evaluation_batches.insert(row.batch.clone(), row);
            }
            PartitionMutation::AcknowledgeEvaluationBatch {
                batch,
                manifest_sha256,
                manifest_size,
            } => match p.evaluation_batches.get_mut(&batch) {
                Some(stored) if stored.manifest_sha256.is_none() => {
                    let mut row = stored.clone();
                    row.manifest_sha256 = Some(manifest_sha256);
                    row.manifest_size = Some(manifest_size);
                    checked(check_evaluation_batch(&row))?;
                    *stored = row;
                }
                _ => return conflict(format!("evaluation batch {batch} missing or acknowledged")),
            },
            PartitionMutation::SetExportedEvaluation {
                automation,
                expect,
                exported,
            } => {
                let stored = p.exported.get(&automation).copied().unwrap_or(0);
                let valid = self.automations.get(&automation).is_some_and(|row| {
                    stored == expect && exported >= expect && exported <= row.evaluation
                });
                if !valid {
                    return conflict(format!(
                        "automation {automation} missing, not exported to {expect}, or \
                         {exported} outside it"
                    ));
                }
                self.partitions_orders.exported.insert(automation, exported);
            }
        }
        Ok(())
    }

    pub(super) fn apply_order(&mut self, mutation: OrderMutation) -> StoreResult<()> {
        let o = &mut self.partitions_orders;
        match mutation {
            OrderMutation::PutOrderStream {
                expect_revision,
                row,
            } => {
                if row.stream.is_empty() || row.revision < 0 {
                    return conflict("order stream: check rejected");
                }
                match (expect_revision, o.streams.get_mut(&row.stream)) {
                    (None, None) => {
                        o.streams.insert(row.stream.clone(), row);
                    }
                    (None, Some(_)) => {}
                    (Some(expect), Some(stored)) if stored.revision == expect => {
                        stored.start = row.start;
                        stored.revision = row.revision;
                        stored.changed_at_ms = row.changed_at_ms;
                    }
                    (Some(expect), _) => {
                        return conflict(format!(
                            "order stream {} missing or not at revision {expect}",
                            row.stream
                        ));
                    }
                }
            }
            OrderMutation::PutOrderUnit {
                expect_revision,
                row,
            } => {
                checked(check_unit(&row, expect_revision.is_none()))?;
                let position = (row.stream.clone(), row.position.clone());
                match (expect_revision, o.units.get_mut(&position)) {
                    (None, None) => {
                        o.units.insert(position, row);
                    }
                    (None, Some(_)) => {}
                    (Some(expect), Some(stored))
                        if stored.revision == expect && stored.label == row.label =>
                    {
                        *stored = row;
                    }
                    (Some(expect), _) => {
                        return conflict(format!(
                            "order unit {}/{} missing, relabelled or not at revision {expect}",
                            row.stream, row.position
                        ));
                    }
                }
            }
            OrderMutation::InsertOrderMember(row) => {
                let position = (
                    row.run.clone(),
                    row.task.clone(),
                    row.stream.clone(),
                    row.position.clone(),
                );
                if o.order_members.contains_key(&position) {
                    return conflict("order member exists");
                }
                o.order_members.insert(position, row);
            }
            OrderMutation::InsertOrderDecision(row) => {
                checked(check_decision(&row))?;
                let position = (
                    row.run.clone(),
                    row.task.clone(),
                    row.epoch,
                    row.kind.as_str(),
                );
                if o.decisions.contains_key(&position) {
                    return conflict("order decision exists");
                }
                o.decisions.insert(position, row);
            }
            OrderMutation::InsertOrderMark(row) => {
                checked(check_mark(&row))?;
                let position = (
                    row.stream.clone(),
                    row.position.clone(),
                    row.action.as_str(),
                    row.record_digest.clone(),
                );
                if o.marks.contains_key(&position) {
                    return conflict("order mark exists");
                }
                o.marks.insert(position, row);
            }
            OrderMutation::WakeGated {
                stream,
                after,
                limit,
                now_ms,
            } => {
                let woken: Vec<(String, String)> = o
                    .order_members
                    .values()
                    .filter(|m| m.stream == stream && m.position > after)
                    .map(|m| (m.position.clone(), m.run.clone(), m.task.clone()))
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .map(|(_, run, task)| (run, task))
                    .filter(|key| {
                        self.invocations.get(key).is_some_and(|row| {
                            row.state == InvocationState::Ready && row.not_before_ms > now_ms
                        })
                    })
                    .take(limit as usize)
                    .collect();
                for key in woken {
                    if let Some(row) = self.invocations.get_mut(&key) {
                        row.not_before_ms = now_ms;
                    }
                }
            }
        }
        Ok(())
    }

    pub(super) fn stream_standing(&self, leaf: &StreamLeaf) -> StreamStanding {
        let o = &self.partitions_orders;
        let unit = match &leaf.unit {
            UnitLookup::At(at) => o.units.get(&(leaf.stream.clone(), at.clone())),
            UnitLookup::Before(at) => o
                .units
                .range((leaf.stream.clone(), String::new())..(leaf.stream.clone(), at.clone()))
                .next_back()
                .map(|(_, unit)| unit),
        };
        let occupied = match &leaf.unit {
            UnitLookup::At(at) => Some(at.clone()),
            UnitLookup::Before(_) => unit.map(|unit| unit.position.clone()),
        };
        let mut counts: BTreeMap<InvocationState, i64> = BTreeMap::new();
        if let Some(position) = occupied {
            for member in o.order_members.values() {
                if member.stream == leaf.stream
                    && member.position == position
                    && let Some(row) = self
                        .invocations
                        .get(&(member.run.clone(), member.task.clone()))
                {
                    *counts.entry(row.state).or_insert(0) += 1;
                }
            }
        }
        StreamStanding {
            stream: o.streams.get(&leaf.stream).cloned(),
            unit: unit.cloned(),
            occupancy: InvocationState::ALL
                .iter()
                .filter_map(|state| counts.get(state).map(|count| (*state, *count)))
                .collect(),
        }
    }

    pub(super) fn asset_standing(&self, leaf: &AssetLeaf) -> AssetStanding {
        let key = leaf.partition.clone().unwrap_or_default();
        let materialization = self
            .newest_records(Some(&leaf.asset))
            .get(&(leaf.asset.clone(), key.clone()))
            .map(|row| (*row).clone());
        let checks = match &materialization {
            Some(record) => self
                .check_results
                .values()
                .filter(|c| {
                    c.commit == record.commit
                        && c.asset == leaf.asset
                        && c.partition.clone().unwrap_or_default() == key
                })
                .cloned()
                .collect(),
            None => Vec::new(),
        };
        let reserved = self.reservations.values().any(|r| {
            r.state != ReservationState::Released
                && r.scope.kind == ScopeKind::Asset
                && r.scope.name == leaf.asset
                && (r.scope.slice.is_empty() || key.is_empty() || r.scope.slice == key)
        });
        AssetStanding {
            materialization,
            checks,
            reserved,
        }
    }
}
