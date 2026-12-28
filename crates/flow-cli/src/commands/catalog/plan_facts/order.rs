//! The ordering facts of one reader snapshot: every stream with its start
//! boundary, its units (the facts each unit's latest accepted success
//! established, with that success, and the retained invocations occupying
//! it) and its operator marks; and, per gated or ordered invocation, the
//! units it occupies and guard 9's retained decisions.
//!
//! Nothing is evaluated here: a unit's facts are shown as stored, and
//! whether they satisfy a successor is that successor's gate, recorded in
//! its decisions.

use flow_store::native_task::{
    CatalogWorkspaceDecision, CatalogWorkspaceGate, CatalogWorkspaceMark, CatalogWorkspaceStream,
    CatalogWorkspaceUnit,
};
use flow_store_api::read::Snapshot;
use std::collections::{BTreeMap, BTreeSet};

/// Every stream a stream, unit or mark row names, by name.
pub(crate) fn streams(snapshot: &Snapshot) -> Vec<CatalogWorkspaceStream> {
    let names: BTreeSet<&str> = snapshot
        .order_streams
        .iter()
        .map(|s| s.stream.as_str())
        .chain(snapshot.order_units.iter().map(|u| u.stream.as_str()))
        .chain(snapshot.order_marks.iter().map(|m| m.stream.as_str()))
        .collect();
    // The retained invocations occupying each unit, by (run, task), with
    // their engine state.
    let mut occupants = BTreeMap::<(&str, &str), Vec<(String, String, String, String)>>::new();
    for m in &snapshot.order_members {
        if let Some(invocation) = snapshot.invocation(&m.run, &m.task) {
            occupants
                .entry((m.stream.as_str(), m.position.as_str()))
                .or_default()
                .push((
                    m.run.clone(),
                    invocation.id.revision.clone(),
                    m.task.clone(),
                    invocation.state.as_str().to_owned(),
                ));
        }
    }
    names
        .into_iter()
        .map(|name| {
            let row = snapshot
                .order_streams
                .binary_search_by(|s| s.stream.as_str().cmp(name))
                .ok()
                .map(|at| &snapshot.order_streams[at]);
            CatalogWorkspaceStream {
                name: name.to_owned(),
                start: row.and_then(|r| r.start.clone()),
                revision: row.map(|r| r.revision),
                created_at_ms: row.map(|r| r.created_at_ms),
                changed_at_ms: row.map(|r| r.changed_at_ms),
                units: snapshot
                    .units_of(name)
                    .iter()
                    .map(|u| CatalogWorkspaceUnit {
                        position: u.position.clone(),
                        label: u.label.clone(),
                        revision: u.revision,
                        facts: u.facts.iter().map(|f| f.as_str().to_owned()).collect(),
                        grouped: u.grouped,
                        commit: u.commit.clone(),
                        run: u.run.clone(),
                        task: u.task.clone(),
                        accepted_at_ms: u.accepted_at_ms,
                        changed_at_ms: u.changed_at_ms,
                        occupants: occupants
                            .remove(&(name, u.position.as_str()))
                            .unwrap_or_default(),
                    })
                    .collect(),
                marks: snapshot
                    .order_marks
                    .iter()
                    .filter(|m| m.stream == name)
                    .map(|m| CatalogWorkspaceMark {
                        position: m.position.clone(),
                        action: m.action.as_str().to_owned(),
                        value: m.value.clone(),
                        actor: m.actor.clone(),
                        explanation: m.explanation.clone(),
                        at_ms: m.at_ms,
                    })
                    .collect(),
            }
        })
        .collect()
}

/// The units and decisions of every invocation that has either, by (run,
/// task).
pub(crate) fn gates(snapshot: &Snapshot) -> Vec<CatalogWorkspaceGate> {
    let keys: BTreeSet<(&str, &str)> = snapshot
        .order_members
        .iter()
        .map(|m| (m.run.as_str(), m.task.as_str()))
        .chain(
            snapshot
                .order_decisions
                .iter()
                .map(|d| (d.run.as_str(), d.task.as_str())),
        )
        .collect();
    keys.into_iter()
        .map(|(run, task)| CatalogWorkspaceGate {
            run: run.to_owned(),
            task: task.to_owned(),
            units: snapshot
                .members_of(run, task)
                .iter()
                .map(|m| (m.stream.clone(), m.position.clone()))
                .collect(),
            decisions: snapshot
                .decisions_of(run, task)
                .iter()
                .map(|d| CatalogWorkspaceDecision {
                    epoch: d.epoch,
                    kind: d.kind.as_str().to_owned(),
                    gates: d.gates.clone(),
                    cut_ms: d.cut_ms,
                    decided_at_ms: d.decided_at_ms,
                })
                .collect(),
        })
        .collect()
}
