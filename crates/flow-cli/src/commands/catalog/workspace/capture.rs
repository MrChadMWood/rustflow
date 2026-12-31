//! The capture collections of the read model (CAP-06): `sources` with
//! their `polls` relation and reported schema history, `consumers` with
//! their `applications` relation and current counts, and `lineage_imports`
//! with their `occurrences` and `claims` relations. A materialization lists
//! the consumers that were given it ([`consumers_of`]).
//!
//! Imported occurrences are observations: their claims never stand for a
//! native run, attempt or materialization (`native_authority: false`).

use super::files::{Files, cursor};
use super::{Error, UNAVAILABLE, asset_ref, at, deployment_ref, run_ref};
use flow_store::native_task::{
    CatalogWorkspaceApplication, CatalogWorkspaceCapture, CatalogWorkspaceCaptureSource,
    CatalogWorkspaceConsumer, CatalogWorkspaceImport,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn parsed(text: Option<&str>) -> Value {
    text.and_then(|t| serde_json::from_str(t).ok())
        .unwrap_or(Value::Null)
}

pub(super) fn source_ref(inc: &str, name: &str) -> Value {
    json!({"type":"source","id":name,"deployment":inc})
}

pub(super) fn consumer_ref(inc: &str, name: &str) -> Value {
    json!({"type":"consumer","id":name,"deployment":inc})
}

pub(super) fn import_ref(inc: &str, name: &str) -> Value {
    json!({"type":"lineage_import","id":name,"deployment":inc})
}

/// Every capture resource of one source into `rows`, with its relations.
pub(super) fn rows(
    files: &mut Files,
    rows: &mut BTreeMap<&'static str, Vec<Value>>,
    inc: &str,
    capture: &CatalogWorkspaceCapture,
) -> Result<(), Error> {
    for source in &capture.sources {
        let data = source_json(files, inc, source)?;
        rows.entry("sources").or_default().push(data);
    }
    for consumer in &capture.consumers {
        let data = consumer_json(files, inc, consumer)?;
        rows.entry("consumers").or_default().push(data);
    }
    for import in &capture.imports {
        let data = import_json(files, inc, import)?;
        rows.entry("lineage_imports").or_default().push(data);
    }
    Ok(())
}

fn source_json(
    files: &mut Files,
    inc: &str,
    source: &CatalogWorkspaceCaptureSource,
) -> Result<Value, Error> {
    let sref = source_ref(inc, &source.name);
    let polls: Vec<Value> = source
        .polls
        .iter()
        .rev()
        .map(|p| {
            Ok(
                json!({"type":"source_poll","id":format!("{}@{}", source.name, p.revision),
                "source":sref,"revision":p.revision,"coverage":p.coverage,"commit":p.commit,
                "run":p.run.as_deref().map(|r| run_ref(inc, r)),"task":p.task,"epoch":p.epoch,
                "cursor":p.cursor,"range":parsed(p.range.as_deref()),
                "gap":parsed(p.gap.as_deref()),"schema":p.schema,
                "schema_changed":p.schema_changed,"landed":p.landed,"actor":p.actor,
                "reason":p.reason,"accepted_at":at(Some(p.accepted_at_ms))?}),
            )
        })
        .collect::<Result<_, Error>>()?;
    // Schema history: each reported schema with the first poll that
    // reported it, oldest first.
    let schema_history: Vec<Value> = source
        .polls
        .iter()
        .filter(|p| p.schema_changed)
        .map(|p| {
            let body = source
                .schemas
                .iter()
                .find(|(digest, ..)| Some(digest) == p.schema.as_ref());
            Ok(json!({"revision":p.revision,"schema":p.schema,
                "format":body.map(|(_, format, _)| format),
                "fields":body.map(|(.., text)| parsed(Some(text))["fields"].clone()),
                "accepted_at":at(Some(p.accepted_at_ms))?}))
        })
        .collect::<Result<_, Error>>()?;
    let count = |coverage: &str| {
        source
            .polls
            .iter()
            .filter(|p| p.coverage == coverage)
            .count()
    };
    let mut data = json!({"type":"source","id":source.name,"deployment":deployment_ref(inc),
        "revision":source.revision,"cursor":source.cursor,"flow":source.flow,"task":source.task,
        "schema":source.schema,"schema_history":schema_history,
        "created_at":at(Some(source.created_at_ms))?,"changed_at":at(Some(source.changed_at_ms))?,
        "counts":{"polls":source.polls.len(),"batch":count("batch"),"empty":count("empty"),
            "reset":count("reset"),
            "landed":source.polls.iter().map(|p| p.landed).sum::<i64>()}});
    if !polls.is_empty() {
        let first = files.relation(&sref, "polls", &polls)?;
        data["links"] = json!({"polls":cursor(first)});
    }
    Ok(data)
}

fn application_json(
    inc: &str,
    consumer: &str,
    a: &CatalogWorkspaceApplication,
) -> Result<Value, Error> {
    Ok(json!({"type":"application",
        "id":format!("{consumer}:{}:{}", a.generation, a.materialization),
        "consumer":consumer_ref(inc, consumer),"generation":a.generation,
        "asset":asset_ref(&a.asset),"partition_key":a.partition,"commit":a.commit,
        "materialization":{"type":"materialization","id":a.materialization},
        "state":a.state,"reason":a.reason,"run":a.run.as_deref().map(|r| run_ref(inc, r)),
        "task":a.task,"epoch":a.epoch,"operation":a.operation,"sequence":a.sequence,
        "version_at":at(Some(a.version_at_ms))?,"admitted_at":at(Some(a.admitted_at_ms))?,
        "decided_at":at(a.decided_at_ms)?,"confirmed_commit":a.confirmed_commit,
        "changed_rows":a.changed_rows,"receipt":a.receipt}))
}

fn consumer_json(
    files: &mut Files,
    inc: &str,
    consumer: &CatalogWorkspaceConsumer,
) -> Result<Value, Error> {
    let cref = consumer_ref(inc, &consumer.name);
    // Newest generation first, then newest version first.
    let mut ordered: Vec<&CatalogWorkspaceApplication> = consumer.applications.iter().collect();
    ordered.sort_by(|a, b| {
        (b.generation, b.version_at_ms, &b.commit).cmp(&(a.generation, a.version_at_ms, &a.commit))
    });
    let applications: Vec<Value> = ordered
        .into_iter()
        .map(|a| application_json(inc, &consumer.name, a))
        .collect::<Result<_, Error>>()?;
    let (pending, admitted, confirmed, skipped) = consumer.counts;
    let mut data = json!({"type":"consumer","id":consumer.name,"deployment":deployment_ref(inc),
        "asset":asset_ref(&consumer.asset),"task":consumer.task,"parameter":consumer.parameter,
        "generation":consumer.generation,"versions":consumer.versions,"order":consumer.order,
        "start":at(consumer.start_ms)?,"limit":consumer.limit,"allow_empty":consumer.allow_empty,
        "revision":consumer.revision,"created_at":at(Some(consumer.created_at_ms))?,
        "changed_at":at(Some(consumer.changed_at_ms))?,
        "counts":{"pending":pending,"admitted":admitted,"confirmed":confirmed,"skipped":skipped}});
    if !applications.is_empty() {
        let first = files.relation(&cref, "applications", &applications)?;
        data["links"] = json!({"applications":cursor(first)});
    }
    Ok(data)
}

fn import_json(
    files: &mut Files,
    inc: &str,
    import: &CatalogWorkspaceImport,
) -> Result<Value, Error> {
    let iref = import_ref(inc, &import.name);
    let occurrences: Vec<Value> = import
        .occurrences
        .iter()
        .map(|o| {
            Ok(
                json!({"type":"lineage_occurrence","id":o.id,"import":iref,"object":o.object,
                "position":o.position,"length":o.length,"ordinal":o.ordinal,"sha256":o.sha256,
                "kind":o.kind,"error":o.error,"event_type":o.event_type,
                "event_time":o.event_time,"producer":o.producer,"run_id":o.run_id,
                "state":o.state,"text":o.text,"imported_at":at(Some(o.imported_at_ms))?}),
            )
        })
        .collect::<Result<_, Error>>()?;
    let claims: Value = serde_json::from_str(&import.claims).map_err(|_| UNAVAILABLE)?;
    let mut claim_rows = Vec::new();
    for (kind, list) in [
        ("run", "runs"),
        ("job", "jobs"),
        ("dataset", "datasets"),
        ("edge", "edges"),
        ("facet", "facets"),
    ] {
        for claim in claims[list].as_array().into_iter().flatten() {
            let mut row = claim.clone();
            row["type"] = json!("lineage_claim");
            row["kind"] = json!(kind);
            claim_rows.push(row);
        }
    }
    let count = |kind: &str| claim_rows.iter().filter(|c| c["kind"] == kind).count();
    let mut data = json!({"type":"lineage_import","id":import.name,
        "deployment":deployment_ref(inc),"location_kind":import.location_kind,
        "objects":import.objects,"consumed_bytes":import.consumed,
        "occurrences":import.occurrences.len(),"invalid":import.invalid,"raw":import.raw,
        "claims":{"runs":count("run"),"jobs":count("job"),"datasets":count("dataset"),
            "edges":count("edge"),"facets":count("facet")},
        "native_authority":false});
    let mut links = serde_json::Map::new();
    if !occurrences.is_empty() {
        let first = files.relation(&iref, "occurrences", &occurrences)?;
        links.insert("occurrences".into(), cursor(first));
    }
    if !claim_rows.is_empty() {
        let first = files.relation(&iref, "claims", &claim_rows)?;
        links.insert("claims".into(), cursor(first));
    }
    if !links.is_empty() {
        data["links"] = Value::Object(links);
    }
    Ok(data)
}

/// The consumers given each materialization of one source, by its keyed
/// ID: what a materialization resource lists as its `consumers`.
pub(super) fn consumers_of(
    inc: &str,
    capture: &CatalogWorkspaceCapture,
) -> BTreeMap<String, Vec<Value>> {
    let mut out = BTreeMap::<String, Vec<Value>>::new();
    for consumer in &capture.consumers {
        for a in &consumer.applications {
            out.entry(a.materialization.clone())
                .or_default()
                .push(json!({
                "consumer":consumer_ref(inc, &consumer.name),"generation":a.generation,
                "current":a.generation == consumer.generation,"state":a.state,
                "reason":a.reason,"run":a.run.as_deref().map(|r| run_ref(inc, r))}));
        }
    }
    out
}
