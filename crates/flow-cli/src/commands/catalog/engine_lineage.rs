//! Native engine runs as standard OpenLineage 2-0-2 run events.
//!
//! A deterministic function of one v2 reader snapshot: each attempt is an
//! OpenLineage run (`START`, then `COMPLETE`, `FAIL` or `ABORT` once its
//! dispatch ended) whose parent is the RustFlow run (`START`, and a
//! terminal event once every invocation is terminal). Run IDs are derived
//! from the deployment incarnation and the native IDs, so replaying the
//! same snapshot produces byte-identical events and a consumer deduplicates
//! a replay by (runId, eventType, eventTime). Named DATA inputs and accepted
//! output slots are the datasets. Every event is checked by the same
//! standard parser that ingests OpenLineage before it is returned.
use super::workspace::instant;
use flow_model::identity;
use flow_model::native_task::OutcomeStatus;
use flow_model::observation::{Budget, event::parse_standard};
use flow_store_api::read::Snapshot;
use flow_store_api::{AttemptState, EdgeKind, InvocationState};
use serde_json::{Value, json};

const UNAVAILABLE: flow_model::Error = flow_model::Error("CATALOG_SELECTION_UNAVAILABLE");
const PRODUCER: &str = "urn:rustflow:flow-engine";
const SCHEMA: &str = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent";
const PARENT: &str =
    "https://openlineage.io/spec/facets/1-1-0/ParentRunFacet.json#/$defs/ParentRunFacet";
const ERROR: &str = "https://openlineage.io/spec/facets/1-0-1/ErrorMessageRunFacet.json#/$defs/ErrorMessageRunFacet";

/// A UUID-shaped run ID (version 8, RFC 9562 variant) from native IDs.
fn run_id(parts: &[&str]) -> String {
    let mut text = String::from("rustflow/openlineage-run/v1");
    for part in parts {
        text.push('\0');
        text.push_str(part);
    }
    let mut b = identity::sha256_bytes(text.as_bytes());
    b[6] = (b[6] & 0x0f) | 0x80;
    b[8] = (b[8] & 0x3f) | 0x80;
    let h = identity::hex(&b[..16]);
    format!(
        "{}-{}-{}-{}-{}",
        &h[..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..32]
    )
}

fn time(ms: i64) -> Result<String, flow_model::Error> {
    instant(u64::try_from(ms).map_err(|_| UNAVAILABLE)?).map_err(|_| UNAVAILABLE)
}

/// The run events of one native run (or of every run in the snapshot when
/// `run` is `None`), ordered by event time and then by a stable key.
pub(crate) fn events(
    snapshot: &Snapshot,
    run: Option<&str>,
) -> Result<Vec<Value>, flow_model::Error> {
    let inc = snapshot.deployment.incarnation.as_str();
    let namespace = format!("rustflow:{}", snapshot.deployment.namespace);
    let datasets = format!("rustflow-output:{inc}");
    let mut out: Vec<(i64, String, Value)> = Vec::new();
    for r in snapshot
        .runs
        .iter()
        .filter(|r| run.is_none_or(|run| r.run == run))
    {
        let parent_id = run_id(&[inc, &r.run]);
        let parent_job = json!({"namespace":namespace,"name":r.run});
        let invocations: Vec<_> = snapshot
            .invocations
            .iter()
            .filter(|i| i.id.run == r.run)
            .collect();
        let event = |kind: &str,
                     at: i64,
                     run: Value,
                     job: Value,
                     io: (Value, Value)|
         -> Result<Value, flow_model::Error> {
            let mut e = json!({"eventType":kind,"eventTime":time(at)?,"run":run,"job":job,
                "producer":PRODUCER,"schemaURL":SCHEMA});
            if !io.0.is_null() {
                e["inputs"] = io.0;
            }
            if !io.1.is_null() {
                e["outputs"] = io.1;
            }
            Ok(e)
        };
        let none = || (Value::Null, Value::Null);
        out.push((
            r.created_at_ms,
            format!("{}\0", r.run),
            event(
                "START",
                r.created_at_ms,
                json!({"runId":parent_id}),
                parent_job.clone(),
                none(),
            )?,
        ));
        if r.sealed && invocations.iter().all(|i| i.state.is_terminal()) {
            let ended = snapshot
                .attempts
                .iter()
                .filter(|a| a.invocation.run == r.run)
                .filter_map(|a| a.ended_at_ms)
                .max()
                .unwrap_or(r.created_at_ms);
            let kind = if invocations.iter().all(|i| {
                matches!(
                    i.state,
                    InvocationState::Succeeded | InvocationState::Skipped
                )
            }) {
                "COMPLETE"
            } else if invocations
                .iter()
                .any(|i| i.state == InvocationState::Cancelled)
            {
                "ABORT"
            } else {
                "FAIL"
            };
            out.push((
                ended,
                format!("{}\u{10ffff}", r.run),
                event(
                    kind,
                    ended,
                    json!({"runId":parent_id}),
                    parent_job.clone(),
                    none(),
                )?,
            ));
        }
        for i in &invocations {
            let task = i.id.task.as_str();
            let job = json!({"namespace":namespace,"name":format!("{}.{task}", r.run)});
            let accepted = snapshot.acceptance(&r.run, task);
            let inputs: Vec<Value> = snapshot
                .edges_into(&r.run, task)
                .iter()
                .filter(|e| e.kind == EdgeKind::Data)
                .filter(|e| {
                    snapshot
                        .acceptance(&r.run, &e.predecessor)
                        .is_some_and(|a| a.status == OutcomeStatus::Succeeded)
                })
                .map(|e| {
                    json!({"namespace":datasets,"name":format!("{}/{}/{}", r.run, e.predecessor,
                        e.slot.as_deref().unwrap_or_default())})
                })
                .collect();
            let inputs = if inputs.is_empty() {
                Value::Null
            } else {
                json!(inputs)
            };
            for a in snapshot.attempts_of(&r.run, task) {
                let id = run_id(&[inc, &a.id]);
                let facets = |extra: Option<(&str, Value)>| {
                    let mut f = json!({"parent":{"_producer":PRODUCER,"_schemaURL":PARENT,
                        "run":{"runId":parent_id},"job":parent_job}});
                    if let Some((key, value)) = extra {
                        f[key] = value;
                    }
                    f
                };
                let key = format!("{}\0{task}\0{:020}", r.run, a.epoch);
                out.push((
                    a.started_at_ms,
                    format!("{key}\0start"),
                    event(
                        "START",
                        a.started_at_ms,
                        json!({"runId":id,"facets":facets(None)}),
                        job.clone(),
                        (inputs.clone(), Value::Null),
                    )?,
                ));
                let Some(ended) = a.ended_at_ms else {
                    continue;
                };
                let this = accepted.filter(|c| c.attempt == a.id);
                let (kind, extra, outputs) = match (a.state, this) {
                    (AttemptState::Succeeded, Some(c)) => {
                        let slots: Vec<Value> = snapshot
                            .outputs_of(&c.commit)
                            .iter()
                            .map(|o| {
                                json!({"namespace":datasets,
                                    "name":format!("{}/{task}/{}", r.run, o.slot)})
                            })
                            .collect();
                        (
                            "COMPLETE",
                            None,
                            if slots.is_empty() {
                                Value::Null
                            } else {
                                json!(slots)
                            },
                        )
                    }
                    (AttemptState::Failed, _) => {
                        // The worker's redacted failure text, else the class.
                        let message = serde_json::from_slice::<
                            flow_model::native_lifecycle::AttemptReport,
                        >(&a.report)
                        .ok()
                        .and_then(|r| r.failure_message)
                        .or_else(|| a.failure_class.clone())
                        .unwrap_or_else(|| "failed".into());
                        (
                            "FAIL",
                            Some((
                                "errorMessage",
                                json!({"_producer":PRODUCER,"_schemaURL":ERROR,
                                "message":message,"programmingLanguage":"python"}),
                            )),
                            Value::Null,
                        )
                    }
                    (AttemptState::Expired | AttemptState::Held, _) => ("ABORT", None, Value::Null),
                    _ => return Err(UNAVAILABLE),
                };
                out.push((
                    ended,
                    format!("{key}\0end"),
                    event(
                        kind,
                        ended,
                        json!({"runId":id,"facets":facets(extra)}),
                        job.clone(),
                        (inputs.clone(), outputs),
                    )?,
                ));
            }
        }
    }
    out.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
    let profile = flow_model::profile::parse(
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../profiles/candidates/builder-linux.json"
        )),
        true,
    )
    .map_err(|_| UNAVAILABLE)?;
    out.into_iter()
        .map(|(_, _, event)| {
            let bytes = serde_json::to_vec(&event).map_err(|_| UNAVAILABLE)?;
            let mut budget = Budget::new(&profile).map_err(|_| UNAVAILABLE)?;
            parse_standard(&bytes, &mut budget)?;
            Ok(event)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_ids_are_uuid_shaped_and_stable() {
        let id = run_id(&["inc", "attempt"]);
        assert_eq!(id, run_id(&["inc", "attempt"]));
        assert_ne!(id, run_id(&["inc", "other"]));
        assert_eq!(id.len(), 36);
        assert_eq!(&id[14..15], "8");
    }
}
