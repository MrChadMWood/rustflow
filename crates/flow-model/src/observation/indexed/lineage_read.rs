//! Allowlisted static-read data derived from an already authenticated projection.
use super::*;
use std::collections::BTreeSet;

struct Endpoint<'a> {
    kind: &'a str,
    namespace: &'a str,
    name: &'a str,
    field: Option<&'a str>,
    run_id: Option<&'a str>,
}

impl<'a> Endpoint<'a> {
    fn explicit(v: &'a Value, job: &'a Value, field: Option<&'a str>) -> Option<Self> {
        let kind = v["type"].as_str()?;
        let (namespace, name) = match (v["namespace"].as_str(), v["name"].as_str()) {
            (Some(ns), Some(name)) => (ns, name),
            (None, None) if kind == "JOB" => (job[0].as_str()?, job[1].as_str()?),
            _ => return None,
        };
        let run_id = if kind == "JOB" {
            match v.get("runId") {
                Some(id) => Some(id.as_str().filter(|id| {
                    id.len() == 36
                        && id.bytes().enumerate().all(|(i, b)| {
                            if [8, 13, 18, 23].contains(&i) {
                                b == b'-'
                            } else {
                                b.is_ascii_hexdigit()
                            }
                        })
                })?),
                None => None,
            }
        } else {
            None
        };
        Some(Self {
            kind,
            namespace,
            name,
            field,
            run_id,
        })
    }

    fn dataset(v: &'a Value, field: Option<&'a str>) -> Option<Self> {
        Some(Self {
            kind: "DATASET",
            namespace: v[0].as_str()?,
            name: v[1].as_str()?,
            field,
            run_id: None,
        })
    }

    fn value(&self, b: &mut Budget) -> Result<Value, Error> {
        let size = self.namespace.len() + self.name.len() + self.field.map_or(0, str::len);
        b.bytes(size, 2)?;
        b.memory(512 + size * 2)?;
        Ok(
            object!({"kind":self.kind,"namespace":self.namespace,"name":self.name,"field":self.field,"run_id":self.run_id.map(str::to_ascii_lowercase)}),
        )
    }
}

fn edge(
    source: Endpoint<'_>,
    target: &Endpoint<'_>,
    input: &Value,
    evidence: &str,
    out: &mut Vec<Value>,
    limits: (&mut usize, bool),
    b: &mut Budget,
) -> Result<(), Error> {
    let (remaining, subtypes) = limits;
    *remaining = remaining.checked_sub(1).ok_or(Error("RESOURCE_LIMIT"))?;
    let mut direct = false;
    let mut indirect = false;
    let mut reported = BTreeSet::new();
    if let Some(transformations) = input["transformations"].as_array() {
        for t in transformations {
            b.work(1)?;
            direct |= t["type"] == "DIRECT";
            indirect |= t["type"] == "INDIRECT";
            if subtypes
                && let (Some(kind @ ("DIRECT" | "INDIRECT")), Some(subtype)) =
                    (t["type"].as_str(), t["subtype"].as_str())
            {
                super::transform_read::bounded_text(subtype, 64)?;
                reported.insert((kind, subtype));
                if reported.len() > 16 {
                    return Err(Error("OBSERVATION_TRANSFORM_UNAVAILABLE"));
                }
            }
        }
    }
    let relation = match (direct, indirect) {
        (true, true) => "DIRECT_AND_INDIRECT",
        (true, false) => "DIRECT",
        (false, true) => "INDIRECT",
        (false, false) => "UNSPECIFIED",
    };
    b.work(1)?;
    b.memory(512)?;
    let mut row = object!({"from":source.value(b)?,"to":target.value(b)?,"evidence":evidence,"relation":relation});
    if subtypes {
        row["subtypes"] = object!(reported);
    }
    out.push(row);
    Ok(())
}

pub(super) fn event_edges(
    payload: &Value,
    remaining: &mut usize,
    subtypes: bool,
    b: &mut Budget,
) -> Result<Vec<Value>, Error> {
    let lineage = &payload["lineage"];
    let mut edges = Vec::new();
    let job = &payload["job"];
    for target in array(&lineage["explicit"])? {
        b.work(1)?;
        let mut add = |to: Option<Endpoint<'_>>, items: &Value| -> Result<(), Error> {
            if let (Some(to), Some(inputs)) = (to, items.as_array()) {
                for input in inputs {
                    b.work(1)?;
                    if let Some(from) = Endpoint::explicit(input, job, input["field"].as_str()) {
                        edge(
                            from,
                            &to,
                            input,
                            "EXPLICIT_LINEAGE",
                            &mut edges,
                            (remaining, subtypes),
                            b,
                        )?;
                    }
                }
            }
            Ok(())
        };
        add(Endpoint::explicit(target, job, None), &target["inputs"])?;
        if let Some(fields) = target["fields"].as_object() {
            for (field, v) in fields {
                add(Endpoint::explicit(target, job, Some(field)), &v["inputs"])?;
            }
        }
    }
    for entry in array(&lineage["legacy_columns"])? {
        b.work(1)?;
        // False is explicit precedence; null is uninterpreted precedence.
        // Neither is sufficient to claim an effective legacy edge.
        if entry["effective"] != true {
            continue;
        }
        let mut add = |field, items: &Value| -> Result<(), Error> {
            if let (Some(to), Some(inputs)) = (
                Endpoint::dataset(&entry["dataset"], field),
                items.as_array(),
            ) {
                for input in inputs {
                    b.work(1)?;
                    if let (Some(namespace), Some(name), Some(field)) = (
                        input["namespace"].as_str(),
                        input["name"].as_str(),
                        input["field"].as_str(),
                    ) {
                        let from = Endpoint {
                            kind: "DATASET",
                            namespace,
                            name,
                            field: Some(field),
                            run_id: None,
                        };
                        edge(
                            from,
                            &to,
                            input,
                            "COLUMN_LINEAGE",
                            &mut edges,
                            (remaining, subtypes),
                            b,
                        )?;
                    }
                }
            }
            Ok(())
        };
        add(None, &entry["body"]["dataset"])?;
        if let Some(fields) = entry["body"]["fields"].as_object() {
            for (field, v) in fields {
                add(Some(field.as_str()), &v["inputFields"])?;
            }
        }
    }
    Ok(edges)
}

fn array(v: &Value) -> Result<&[Value], Error> {
    v.as_array()
        .map(Vec::as_slice)
        .ok_or(Error("CORRUPT_STORE"))
}

/// No event URI, raw facet, extension body, version locator, SQL, logical
/// producer key or grant is copied. Identifiers are nonsecret producer claims.
pub fn lineage_claims(
    state: &Value,
    registration: &Registration,
    applied: &BTreeSet<String>,
    maximum_edges: usize,
    b: &mut Budget,
) -> Result<Value, Error> {
    let mut remaining = maximum_edges;
    let mut result = Vec::new();
    let r = registration.value();
    let qualifier = [
        &r["source"]["producer_registration_id"],
        &r["producer_id"],
        &r["generation_id"],
        &r["producer_order_contract"],
    ];
    for entry in array(state)? {
        if !matches!(
            entry["context"][0].as_str(),
            Some("openlineage-run-state" | "openlineage-event")
        ) {
            continue;
        }
        for alternative in array(&entry["alternatives"])? {
            b.work(1)?;
            if !array(&alternative["qualifier"])?.iter().eq(qualifier) {
                continue;
            }
            let mut occurrences = Vec::new();
            for physical in array(&alternative["physical_witnesses"])? {
                let id = lineage_occurrence_id(physical, b)?;
                if applied.contains(&id) {
                    occurrences.push(id);
                }
            }
            if occurrences.is_empty() {
                continue;
            }
            let payload = &alternative["payload"];
            let edges = event_edges(payload, &mut remaining, false, b)?;
            if edges.is_empty() {
                continue;
            }
            let event_time = payload["event_time"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            b.bytes(event_time.len(), 2)?;
            b.memory(event_time.len() + 1024)?;
            result.push(object!({"event_family":payload["family"],"observed_event_time":event_time,"lineage_kind":payload["lineage"]["kind"],
                "logical_conflict":alternative["logical_conflict"],"occurrences":occurrences,"edges":edges}));
        }
    }
    Ok(Value::Array(result))
}

pub fn lineage_occurrence_id(physical: &Value, b: &mut Budget) -> Result<String, Error> {
    let bytes = identity::canonical_size(physical, b.limits)?;
    b.bytes(bytes, 3)?;
    b.memory(bytes + 256)?;
    Ok(identity::blob_digest(&identity::canonical(
        physical, b.limits,
    )?))
}
