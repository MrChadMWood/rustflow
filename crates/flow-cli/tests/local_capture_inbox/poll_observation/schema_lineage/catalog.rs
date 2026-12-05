//! Allowlisted fixture handoff into the existing static asset and lineage pages.
use super::{INCARNATION, LANDING_DATASET, NORMALIZATION, Refusal, STREAM, TARGET, TARGET_DATASET};
use flow_model::{identity::blob_digest, native_selection::CaptureSelection};
use serde_json::{Value, json};

pub(super) fn project(
    selection: &CaptureSelection,
    requested_materialization: &str,
    evidence: &Value,
) -> Result<[Value; 3], Refusal> {
    let [selected] = selection.batches() else {
        return Err(Refusal::WrongSelection);
    };
    let [landing] = selected.batch.materializations.as_slice() else {
        return Err(Refusal::WrongSelection);
    };
    let source = &evidence["source"];
    let observed_landing = &evidence["landing"];
    if requested_materialization != landing.id
        || evidence["selection"] != selection.digest()
        || observed_landing["materialization"] != landing.id
        || observed_landing["commit"] != selected.batch.commit
    {
        return Err(Refusal::WrongSelection);
    }
    if source["window"] != selected.batch.capture.window
        || source["schema"] != selected.batch.capture.schema
        || observed_landing["artifact"] != landing.artifact.to_value()
        || evidence["reader"] != selected.reader
        || evidence["normalization"] != NORMALIZATION
    {
        return Err(Refusal::WrongObservation);
    }
    // The target point is named by the exact selection, not a native target
    // asset/materialization ID. Even the positive carries no effect receipt.
    let source_id = format!("source-snapshot:{}", source["snapshot"].as_str().unwrap());
    let point_id = format!("target-schema-point:{}", selection.digest());
    let target = &evidence["target_observation"];
    let declaration = &evidence["declared_lineage"];
    let transform = if target.is_null() && declaration.is_null() {
        Value::Null
    } else {
        if target["dataset"] != json!(TARGET_DATASET)
            || target["target"] != TARGET
            || target["incarnation"] != INCARNATION
            || declaration["kind"] != "declared"
        {
            return Err(Refusal::WrongObservation);
        }
        let [columns] = declaration["legacy_columns"]
            .as_array()
            .map(Vec::as_slice)
            .ok_or(Refusal::WrongObservation)?
        else {
            return Err(Refusal::WrongObservation);
        };
        if columns["dataset"] != json!(TARGET_DATASET) || columns["effective"] != true {
            return Err(Refusal::WrongObservation);
        }
        let fields = columns["body"]["fields"]
            .as_object()
            .ok_or(Refusal::WrongObservation)?;
        let mappings: Vec<_> = fields
            .iter()
            .map(|(output, field)| {
                let input = &field["inputFields"][0];
                if input["namespace"] != LANDING_DATASET[0] || input["name"] != LANDING_DATASET[1] {
                    return Err(Refusal::WrongObservation);
                }
                let name = input["field"].as_str().ok_or(Refusal::WrongObservation)?;
                let subtype = input["transformations"][0]["subtype"]
                    .as_str()
                    .ok_or(Refusal::WrongObservation)?;
                Ok(format!("{name} → {output} ({subtype})"))
            })
            .collect::<Result<_, _>>()?;
        json!([{
            "kind":"declared",
            "source":format!("OpenLineage JobEvent (normalization declaration): {}", mappings.join("; ")),
            "evidence_id":blob_digest(NORMALIZATION.as_bytes()), "at":null,
            "confidence":"reported", "mapping":null, "target":landing.id
        }])
    };
    Ok([
        json!({
            "id":source_id, "label":"Source snapshot",
            "status":"Verified sealed source observation", "source_url":null, "lineage":null,
            "partitions":[{"key":format!("{STREAM} window {}", selected.batch.capture.window),
                "version":source["snapshot"], "schema":source["schema"], "checks":null}]
        }),
        json!({
            "id":landing.id, "label":"Accepted landing batch",
            "status":format!("Verified landing representation; reader {}", selected.reader),
            "source_url":null,
            "partitions":[{"key":selected.batch.commit, "version":landing.id,
                "schema":observed_landing["schema"], "checks":null}],
            "lineage":[{"kind":"supplied", "source":"Exact accepted capture window",
                "evidence_id":source["window"], "at":null, "confidence":"reported",
                "mapping":null, "target":source_id}]
        }),
        json!({
            "id":point_id, "label":"Target schema point",
            "status":"Read-only snapshot metadata; target materialization and consumption finality not evaluated",
            "source_url":null,
            "partitions":[{"key":format!("{TARGET} / {INCARNATION}"), "version":target["version"],
                "schema":target["schema"], "checks":null}],
            "lineage":transform
        }),
    ])
}
