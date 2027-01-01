//! The automation facts of one reader snapshot: each
//! automation's stored definition and state, its newest evaluations and
//! requests and its request counts, and what started each run, read from
//! the run's stored context through the one reading the engine gives
//! ([`flow_engine::automation::started::StartedBy`]).
//!
//! Extension point for sensor, condition and backfill kinds: the per-kind pages read only these
//! rows. A kind that needs more on its page (a sensor's cursor view, a
//! backfill's member coverage beyond `request_counts`) adds it in
//! [`automation`] under its kind's match arm.

use flow_engine::automation::started::StartedBy;
use flow_store::native_task::{
    CatalogWorkspaceAutomation, CatalogWorkspaceAutomationEvaluation,
    CatalogWorkspaceAutomationRequest, CatalogWorkspaceStartedBy,
};
use flow_store_api::read::Snapshot;
use flow_store_api::{AutomationRequestRow, AutomationRow};
use serde_json::Value;
use std::collections::BTreeMap;

/// Evaluations per automation the catalog shows, newest.
pub(crate) const RECENT_EVALUATIONS: usize = 60;
/// Requests per automation the catalog shows, newest.
pub(crate) const RECENT_REQUESTS: usize = 50;

pub(crate) fn automations(snapshot: &Snapshot) -> Vec<CatalogWorkspaceAutomation> {
    snapshot
        .automations
        .iter()
        .map(|row| {
            let requests: Vec<&AutomationRequestRow> = snapshot
                .automation_requests
                .iter()
                .filter(|r| r.automation == row.name)
                .collect();
            let evaluations: Vec<_> = snapshot
                .automation_evaluations
                .iter()
                .filter(|e| e.automation == row.name)
                .collect();
            automation(row, &requests, &evaluations)
        })
        .collect()
}

fn automation(
    row: &AutomationRow,
    requests: &[&AutomationRequestRow],
    evaluations: &[&flow_store_api::AutomationEvaluationRow],
) -> CatalogWorkspaceAutomation {
    let mut request_counts = BTreeMap::new();
    for r in requests {
        let label = match r.outcome {
            Some(outcome) => format!("{}:{}", r.state.as_str(), outcome.as_str()),
            None => r.state.as_str().to_owned(),
        };
        *request_counts.entry(label).or_insert(0) += 1;
    }
    let mut newest: Vec<&&AutomationRequestRow> = requests.iter().collect();
    newest.sort_by(|a, b| (b.created_at_ms, &b.key).cmp(&(a.created_at_ms, &a.key)));
    let from = evaluations.len().saturating_sub(RECENT_EVALUATIONS);
    CatalogWorkspaceAutomation {
        name: row.name.clone(),
        kind: row.kind.as_str().to_owned(),
        state: row.state.as_str().to_owned(),
        flow: row.flow.clone(),
        definition: definition(&row.document),
        managed_by: row.managed_by.clone(),
        next_due_at_ms: row.due_at_ms.filter(|_| !row.state.ended()),
        last_evaluated_at_ms: row.last_evaluated_at_ms,
        last_result: row.last_result.map(|r| r.as_str().to_owned()),
        paused_at_ms: row.paused_at_ms,
        evaluations: evaluations[from..]
            .iter()
            .map(|e| CatalogWorkspaceAutomationEvaluation {
                evaluation: e.evaluation,
                at_ms: e.at_ms,
                result: e.result.as_str().to_owned(),
                requests: e.requests,
                explanation: e.explanation.clone(),
                run: e.run.clone(),
            })
            .collect(),
        evaluation_count: row.evaluation,
        requests: newest
            .into_iter()
            .take(RECENT_REQUESTS)
            .map(|r| CatalogWorkspaceAutomationRequest {
                key: r.key.clone(),
                evaluation: r.evaluation,
                state: r.state.as_str().to_owned(),
                reason: r.reason.map(|x| x.as_str().to_owned()),
                run: r.run.clone(),
                created_at_ms: r.created_at_ms,
                outcome: r.outcome.map(|x| x.as_str().to_owned()),
                finished_at_ms: r.finished_at_ms,
            })
            .collect(),
        request_counts,
    }
}

/// The stored definition document (`[{path, value, ...}]`) as `(path,
/// value)`; a document that does not parse shows nothing.
fn definition(document: &str) -> Vec<(String, String)> {
    let Ok(Value::Array(values)) = serde_json::from_str::<Value>(document) else {
        return Vec::new();
    };
    let mut out: Vec<(String, String)> = values
        .iter()
        .filter_map(|v| Some((v["path"].as_str()?.to_owned(), v["value"].to_string())))
        .collect();
    out.sort();
    out
}

/// What started each run an automation started.
pub(crate) fn run_started(snapshot: &Snapshot) -> BTreeMap<String, CatalogWorkspaceStartedBy> {
    snapshot
        .runs
        .iter()
        .filter_map(|run| {
            let started = StartedBy::of(run.context.as_deref())?;
            Some((
                run.run.clone(),
                CatalogWorkspaceStartedBy {
                    automation: started.automation,
                    kind: started.kind,
                    key: started.key,
                    scheduled_at: started.scheduled_at,
                    upstream_run: started.upstream_run,
                    evaluation: started.evaluation,
                },
            ))
        })
        .collect()
}
