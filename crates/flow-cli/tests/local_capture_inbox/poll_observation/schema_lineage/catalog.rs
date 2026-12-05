//! Allowlisted fixture handoff into the existing static asset and lineage pages.
use super::{
    Checked, INCARNATION, LANDING_DATASET, Refusal, STREAM, TARGET, TARGET_DATASET, schema_id,
};
use flow_model::identity::blob_digest;
use serde_json::{Value, json};

pub(super) fn project(
    requested_materialization: &str,
    evidence: &Checked<'_>,
) -> Result<Value, Refusal> {
    let selection = &evidence.native.plan;
    let [selected] = selection.batches() else {
        return Err(Refusal::WrongSelection);
    };
    let [landing] = selected.batch.materializations.as_slice() else {
        return Err(Refusal::WrongSelection);
    };
    if requested_materialization != landing.id {
        return Err(Refusal::WrongSelection);
    }
    let source = &evidence.source;
    // The target point is named by the exact selection, not a native target
    // asset/materialization ID. Even the positive carries no effect receipt.
    let source_id = format!("source-snapshot:{}", source.snapshot_pin);
    let point_id = format!("target-schema-point:{}", selection.digest());
    let (version, schema, transform) = if let Some(target) = &evidence.target {
        let declaration = &evidence.declaration;
        let [columns] = declaration.lineage["legacy_columns"]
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
        (
            json!(target.version),
            json!(schema_id("sqlite-table-xinfo-v1", &target.columns)),
            json!([{
                "kind":"declared",
                "source":format!("OpenLineage JobEvent (normalization declaration): {}", mappings.join("; ")),
                "evidence_id":declaration.digest, "at":null,
                "confidence":"reported", "mapping":null, "target":landing.id
            }]),
        )
    } else {
        (Value::Null, Value::Null, Value::Null)
    };
    let details = [
        json!({
            "id":source_id, "label":"Source snapshot",
            "status":"Verified sealed source observation", "source_url":null, "lineage":null,
            "partitions":[{"key":format!("{STREAM} window {}", selected.batch.capture.window),
                "version":source.snapshot_pin, "schema":source.capture.schema, "checks":null}]
        }),
        json!({
            "id":landing.id, "label":"Accepted landing batch",
            "status":format!("Verified landing representation; reader {}", selected.reader),
            "source_url":null,
            "partitions":[{"key":selected.batch.commit, "version":landing.id,
                "schema":evidence.landing_schema, "checks":null}],
            "lineage":[{"kind":"supplied", "source":"Exact accepted capture window",
                "evidence_id":source.capture.window, "at":null, "confidence":"reported",
                "mapping":null, "target":source_id}]
        }),
        json!({
            "id":point_id, "label":"Target schema point",
            "status":"Read-only snapshot metadata; target materialization and consumption finality not evaluated",
            "source_url":null,
            "partitions":[{"key":format!("{TARGET} / {INCARNATION}"), "version":version,
                "schema":schema, "checks":null}],
            "lineage":transform
        }),
    ];
    let native = evidence.native;
    let payload = json!({
        "native": {
            "workspace": native.deployment.namespace,
            "incarnation": native.deployment.incarnation,
            "read_cut": native.digest().strip_prefix("sha256:").unwrap(),
            "cut_kind": "selected-native-sha256",
        },
        "source_revision_cut": native.cut.to_string(),
        "selection": selection.digest(),
        "details": details,
    })
    .to_string();
    // Bind the allowlisted projection to the native selection across the
    // private subprocess handoff. This is integrity, not issuer authentication.
    Ok(json!({"sha256":blob_digest(payload.as_bytes()),"payload":payload}))
}
