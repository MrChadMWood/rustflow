//! Pure version-bound facet reduction. Arrival, publication and event clocks
//! deliberately do not participate in semantic comparison.
use flow_model::{
    Error, identity,
    observation::{Budget, count, fields, indexed, text},
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
#[cfg(test)]
#[path = "observation/tests.rs"]
mod tests;

/// Qualified evidence is minted from a registered source and a verified frame.
/// This type does not grant launch, check or publication eligibility.
pub struct Evidence {
    physical: Value,
    logical: Value,
    qualifier: Value,
    order: Value,
    payload_digest: String,
    summary: Value,
    contexts: Vec<Value>,
    logical_conflict: bool,
    exact_republication: Option<Value>,
}
impl Evidence {
    pub fn physical(&self) -> &Value {
        &self.physical
    }
    pub fn logical(&self) -> &Value {
        &self.logical
    }
    pub fn payload_digest(&self) -> &str {
        &self.payload_digest
    }
    pub fn with_logical_conflict(mut self, conflict: bool) -> Self {
        self.logical_conflict = conflict;
        self
    }
    pub fn is_logical_conflict(&self) -> bool {
        self.logical_conflict
    }
    pub fn contexts(&self) -> &[Value] {
        &self.contexts
    }

    /// Supply a physical target only after the native caller has compared the
    /// complete captured event bytes and producer order. This is reduction input,
    /// not native receipt authority; Store recomputes it during cold validation.
    pub fn with_exact_republication(mut self, physical: Value) -> Self {
        self.exact_republication = Some(physical);
        self
    }
}

fn summary_contexts(summary: &Value, b: &mut Budget) -> Result<Vec<Value>, Error> {
    let size = identity::canonical_size(summary, b.limits)?;
    b.bytes(size, 2)?;
    b.memory(
        size.checked_mul(128)
            .and_then(|n| n.checked_add(4096))
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    let mut contexts = if let Some(event) = summary.get("standard_event") {
        vec![if event["family"] == "RunEvent" {
            json!(["openlineage-run-state", event["job"], event["run"]])
        } else {
            json!([
                "openlineage-event",
                event["family"],
                event["job"],
                event["dataset"]
            ])
        }]
    } else {
        vec![json!(["run-state", summary["job"], summary["run"]])]
    };
    for facet in summary["facets"]
        .as_array()
        .ok_or(Error("INVALID_OBSERVATION_PROJECTION"))?
    {
        if facet["context"][0] == "openlineage" {
            contexts.push(json!([facet["context"], facet["group"], facet["name"]]));
        } else {
            contexts.push(json!([
                facet["context"],
                facet["group"],
                facet["name"],
                facet["schema_url"]
            ]));
        }
    }
    Ok(contexts)
}

/// Compact sufficient statistics per dirty context. Each alternative retains
/// physical provenance; eliminated facet payloads remain in authoritative captures.
/// Logical conflict witnesses are retained independently of semantic maxima.
pub fn reduce(previous: &Value, evidence: &Evidence, b: &mut Budget) -> Result<Value, Error> {
    let bytes = identity::canonical_size(previous, b.limits)?;
    b.structured(bytes)?;
    reduce_owned(previous.clone(), evidence, b)
}

/// Consume a private accumulator without cloning its entire preceding delta.
/// Context/alternative shapes and growth are checked before transferring trees.
/// Errors consume this private accumulator; the borrowed entry point above
/// preserves its caller's input on every error.
pub fn reduce_owned(
    mut previous: Value,
    evidence: &Evidence,
    b: &mut Budget,
) -> Result<Value, Error> {
    let facets = evidence.summary["facets"]
        .as_array()
        .ok_or(Error("INVALID_OBSERVATION_PROJECTION"))?;
    let metadata = identity::canonical_size(&evidence.physical, b.limits)?
        .checked_add(identity::canonical_size(&evidence.logical, b.limits)?)
        .and_then(|n| n.checked_add(identity::canonical_size(&evidence.qualifier, b.limits).ok()?))
        .and_then(|n| n.checked_add(512))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let previous_bytes = identity::canonical_size(&previous, b.limits)?;
    let envelope = previous_bytes
        .checked_add(identity::canonical_size(&evidence.summary, b.limits)?)
        .and_then(|n| n.checked_add(metadata.checked_mul(facets.len() + 1)?))
        .and_then(|n| n.checked_add(4096))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    // Includes map/Vec cells, context/payload/candidate copies and simultaneous
    // sort encodings. Existing per-component work charges below remain unchanged.
    b.memory(envelope.checked_mul(128).ok_or(Error("RESOURCE_LIMIT"))?)?;
    // Three byte-visits cover the preceding-size traversal, closed-field/value
    // validation and context-key encoding. Map transfer and the final array move
    // owned entries; there is no final serializer-driven deep tree clone.
    // New candidates and sort encodings retain their separate charges below.
    b.bytes(previous_bytes, 3)?;
    let mut state = BTreeMap::<String, Value>::new();
    let old = previous
        .as_array_mut()
        .ok_or(Error("INVALID_OBSERVATION_PROJECTION"))?;
    for entry in old.iter() {
        b.work(1)?;
        fields(entry, &["context", "alternatives"])?;
        if !entry["context"].is_array() {
            return Err(Error("INVALID_OBSERVATION_PROJECTION"));
        }
        let alternatives = entry["alternatives"]
            .as_array()
            .filter(|a| !a.is_empty())
            .ok_or(Error("INVALID_OBSERVATION_PROJECTION"))?;
        for alternative in alternatives {
            fields(
                alternative,
                &[
                    "qualifier",
                    "order",
                    "payload",
                    "physical",
                    "logical",
                    "payload_digest",
                    "logical_conflict",
                    "physical_witnesses",
                ],
            )?;
            let physical = alternative["physical"]
                .as_array()
                .filter(|a| a.len() == 3)
                .ok_or(Error("INVALID_OBSERVATION_PROJECTION"))?;
            text(&physical[0])?;
            text(&physical[1])?;
            count(&physical[2])?;
            let witnesses = alternative["physical_witnesses"]
                .as_array()
                .filter(|a| !a.is_empty())
                .ok_or(Error("INVALID_OBSERVATION_PROJECTION"))?;
            if witnesses.first() != Some(&alternative["physical"])
                || (witnesses.len() > 1
                    && (alternative["logical"].is_null()
                        || alternative["logical_conflict"] == true))
            {
                return Err(Error("INVALID_OBSERVATION_PROJECTION"));
            }
            let mut last = None;
            for witness in witnesses {
                let parts = witness
                    .as_array()
                    .filter(|a| a.len() == 3)
                    .ok_or(Error("INVALID_OBSERVATION_PROJECTION"))?;
                text(&parts[0])?;
                text(&parts[1])?;
                count(&parts[2])?;
                let key = identity::canonical(witness, b.limits)?;
                if last.as_ref().is_some_and(|previous| previous >= &key) {
                    return Err(Error("INVALID_OBSERVATION_PROJECTION"));
                }
                last = Some(key);
            }
            let qualifier = alternative["qualifier"]
                .as_array()
                .filter(|a| a.len() == 4)
                .ok_or(Error("INVALID_OBSERVATION_PROJECTION"))?;
            for member in qualifier {
                text(member)?;
            }
            if !alternative["logical"].is_null() {
                let logical = alternative["logical"]
                    .as_array()
                    .filter(|a| a.len() == 5)
                    .ok_or(Error("INVALID_OBSERVATION_PROJECTION"))?;
                for member in logical {
                    text(member)?;
                }
            }
            if !alternative["order"].is_null() {
                count(&alternative["order"])?;
            }
            flow_model::observation::digest(&alternative["payload_digest"])?;
            if !alternative["logical_conflict"].is_boolean() {
                return Err(Error("INVALID_OBSERVATION_PROJECTION"));
            }
            let payload = &alternative["payload"];
            if entry["context"][0] == "run-state" {
                fields(payload, &["event_type"])?;
                if !["START", "RUNNING", "COMPLETE", "ABORT", "FAIL", "OTHER"]
                    .contains(&text(&payload["event_type"])?)
                {
                    return Err(Error("INVALID_OBSERVATION_PROJECTION"));
                }
            } else if ["openlineage-run-state", "openlineage-event"]
                .iter()
                .any(|k| entry["context"][0] == *k)
            {
                if !payload.is_object() || !payload["family"].is_string() {
                    return Err(Error("INVALID_OBSERVATION_PROJECTION"));
                }
            } else if entry["context"][0][0] == "openlineage" {
                fields(
                    payload,
                    &[
                        "raw",
                        "support",
                        "producer",
                        "schema_url",
                        "normalized",
                        "position",
                    ],
                )?;
                if !payload["raw"].is_string()
                    || !["NORMALIZED", "UNKNOWN"].contains(&text(&payload["support"])?)
                {
                    return Err(Error("INVALID_OBSERVATION_PROJECTION"));
                }
            } else {
                fields(payload, &["raw", "support"])?;
                if !payload["raw"].is_string()
                    || !["QUALIFIED", "UNKNOWN"].contains(&text(&payload["support"])?)
                {
                    return Err(Error("INVALID_OBSERVATION_PROJECTION"));
                }
            }
        }
    }
    for entry in old.drain(..) {
        let key = String::from_utf8(identity::canonical(&entry["context"], b.limits)?)
            .map_err(|_| Error("INVALID_OBSERVATION_PROJECTION"))?;
        if state.insert(key, entry).is_some() {
            return Err(Error("INVALID_OBSERVATION_PROJECTION"));
        }
    }
    let s = &evidence.summary;
    let mut contexts = evidence.contexts().iter();
    let run = contexts
        .next()
        .ok_or(Error("INVALID_OBSERVATION_PROJECTION"))?;
    let mut updates = vec![(
        run,
        s.get("standard_event")
            .cloned()
            .unwrap_or_else(|| json!({"event_type":s["event_type"]})),
        false,
    )];
    for facet in s["facets"]
        .as_array()
        .ok_or(Error("INVALID_OBSERVATION_PROJECTION"))?
    {
        updates.push((
            contexts
                .next()
                .ok_or(Error("INVALID_OBSERVATION_PROJECTION"))?,
            if facet["context"][0] == "openlineage" {
                json!({"raw":facet["raw"],"support":facet["support"],"producer":facet["producer"],"schema_url":facet["schema_url"],"normalized":facet["normalized"],"position":facet["position"]})
            } else {
                json!({"raw":facet["raw"],"support":facet["support"]})
            },
            true,
        ));
    }
    for (context, payload, ordered) in updates {
        b.work(1)?;
        let key = String::from_utf8(identity::canonical(context, b.limits)?)
            .map_err(|_| Error("INVALID_OBSERVATION_PROJECTION"))?;
        let candidate = json!({"qualifier":evidence.qualifier,"order":evidence.order,
            "payload":payload,"physical":evidence.physical,"logical":evidence.logical,
            "payload_digest":evidence.payload_digest,"logical_conflict":evidence.logical_conflict,
            "physical_witnesses":[evidence.physical]});
        // Candidate construction copies already validated fields; it does not
        // parse a source document. The admitted envelope above covers all of
        // these trees before growth. Two byte-visits cover field copies and
        // this size traversal; sort encodings/comparisons are charged below.
        // Do not charge a second twelve-pass source decode that never occurs.
        b.bytes(identity::canonical_size(&candidate, b.limits)?, 2)?;
        let entry = state
            .entry(key)
            .or_insert_with(|| json!({"context":context,"alternatives":[]}));
        let alternatives = entry["alternatives"]
            .as_array_mut()
            .ok_or(Error("INVALID_OBSERVATION_PROJECTION"))?;
        if evidence.logical_conflict && !evidence.logical.is_null() {
            // A conflict removes the equality grouping, never its witnesses.
            // Expand before physical replay so every arrival permutation yields
            // the same per-physical alternatives even if some arrived grouped.
            let mut expanded = Vec::new();
            for mut alternative in alternatives.drain(..) {
                if alternative["logical"] == evidence.logical {
                    let witnesses = alternative["physical_witnesses"]
                        .as_array()
                        .ok_or(Error("INVALID_OBSERVATION_PROJECTION"))?;
                    if witnesses.len() == 1 {
                        // No grouping to undo: update the private owned flag
                        // without cloning the payload or sorting its identity.
                        alternative["logical_conflict"] = json!(true);
                        expanded.push(alternative);
                        continue;
                    }
                    let size = identity::canonical_size(&alternative, b.limits)?
                        .checked_mul(witnesses.len())
                        .ok_or(Error("RESOURCE_LIMIT"))?;
                    b.memory(size.checked_mul(128).ok_or(Error("RESOURCE_LIMIT"))?)?;
                    b.bytes(size, 3)?;
                    for physical in witnesses {
                        let mut variant = alternative.clone();
                        variant["physical"] = physical.clone();
                        variant["physical_witnesses"] = json!([physical]);
                        variant["logical_conflict"] = json!(true);
                        expanded.push(variant);
                    }
                } else {
                    expanded.push(alternative.take());
                }
            }
            *alternatives = expanded;
            sort_values(alternatives, b)?;
        }
        if !evidence.logical_conflict
            && !evidence.logical.is_null()
            && let Some(target) = &evidence.exact_republication
            && let Some(group) = alternatives.iter_mut().find(|a| {
                a["logical_conflict"] == false
                    && a["logical"] == evidence.logical
                    && a["qualifier"] == candidate["qualifier"]
                    && a["order"] == candidate["order"]
                    && a["payload"] == candidate["payload"]
                    && a["payload_digest"] == candidate["payload_digest"]
                    && a["physical_witnesses"]
                        .as_array()
                        .is_some_and(|ws| ws.contains(target))
            })
        {
            let witnesses = group["physical_witnesses"]
                .as_array_mut()
                .ok_or(Error("INVALID_OBSERVATION_PROJECTION"))?;
            if !witnesses.contains(&evidence.physical) {
                witnesses.push(evidence.physical.clone());
                sort_values(witnesses, b)?;
            }
            group["physical"] = witnesses[0].clone();
            sort_values(alternatives, b)?;
            continue;
        }
        // Physical replay is once, including membership inside a logical group.
        if alternatives.iter().any(|a| {
            a["physical_witnesses"]
                .as_array()
                .is_some_and(|ws| ws.contains(&evidence.physical))
                && a["payload"] == candidate["payload"]
                && a["qualifier"] == candidate["qualifier"]
                && a["order"] == candidate["order"]
        }) {
            continue;
        }
        let comparable = |a: &Value| {
            ordered
                && a["logical_conflict"] != true
                && candidate["logical_conflict"] != true
                && a["qualifier"] == candidate["qualifier"]
                && !a["order"].is_null()
                && !candidate["order"].is_null()
        };
        let order = if candidate["order"].is_null() {
            None
        } else {
            Some(count(&candidate["order"])?)
        };
        let mut dominated = false;
        for a in alternatives.iter() {
            b.work(1)?;
            if comparable(a)
                && count(&a["order"])? > order.ok_or(Error("INVALID_OBSERVATION_PROJECTION"))?
            {
                dominated = true;
            }
        }
        if dominated {
            continue;
        }
        let mut keep = Vec::new();
        for a in alternatives.drain(..) {
            if !comparable(&a) || Some(count(&a["order"])?) >= order {
                keep.push(a);
            }
        }
        keep.push(candidate);
        sort_values(&mut keep, b)?;
        *alternatives = keep;
    }
    Ok(Value::Array(state.into_values().collect()))
}

fn sort_values(values: &mut Vec<Value>, b: &mut Budget) -> Result<(), Error> {
    let mut encoded = Vec::new();
    for value in values.drain(..) {
        // Native physical immutability guarantees one interpretation per
        // occurrence. Sort alternatives by that unique identity, not another
        // encoding/copy of the entire interpreted payload. Witness-list items
        // are already physical identities and use their own encoding.
        let identity = if value.is_object() {
            &value["physical"]
        } else {
            &value
        };
        let key = identity::canonical(identity, b.limits)?;
        b.bytes(key.len(), 4)?;
        b.memory(key.len())?;
        encoded.push((key, value));
    }
    b.work(
        encoded
            .len()
            .checked_mul(encoded.len())
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    encoded.sort_by(|a, c| a.0.cmp(&c.0));
    *values = encoded.into_iter().map(|(_, value)| value).collect();
    Ok(())
}

pub fn diagnostics(state: &Value, b: &mut Budget) -> Result<Value, Error> {
    // Diagnostics reads context, payload, start identities and comparison
    // qualifiers, not witness lists. Measure only the fields actually inspected;
    // do not serialize the complete projection merely to admit a small view.
    let entries = state
        .as_array()
        .ok_or(Error("INVALID_OBSERVATION_PROJECTION"))?;
    let mut bytes = 2usize;
    for entry in entries {
        b.work(1)?;
        bytes = bytes
            .checked_add(identity::canonical_size(&entry["context"], b.limits)?)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        for alternative in entry["alternatives"]
            .as_array()
            .ok_or(Error("INVALID_OBSERVATION_PROJECTION"))?
        {
            b.work(1)?;
            let payload = identity::canonical_size(&alternative["payload"], b.limits)?;
            let identity = if alternative["logical"].is_null() {
                &alternative["physical"]
            } else {
                &alternative["logical"]
            };
            let identity_bytes = if alternative["payload"]["event_type"] == "START" {
                identity::canonical_size(identity, b.limits)?
            } else {
                0
            };
            let qualifier_bytes = if entry["context"][0] == "run-state" {
                0
            } else {
                identity::canonical_size(&alternative["qualifier"], b.limits)?
            };
            bytes = bytes
                .checked_add(payload)
                .and_then(|n| n.checked_add(identity_bytes))
                .and_then(|n| n.checked_add(qualifier_bytes))
                .and_then(|n| n.checked_add(128))
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
    }
    // Size/field traversal, payload/qualifier comparison and output context
    // copying. Start uniqueness below borrows identities: no JSON key encoder,
    // deep temporary clone or owned encoded-key set remains.
    b.bytes(bytes, 3)?;
    b.memory(
        bytes
            .checked_add(
                entries
                    .len()
                    .checked_mul(512)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )
            .ok_or(Error("RESOURCE_LIMIT"))?
            .checked_mul(128)
            .and_then(|n| n.checked_add(4096))
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    let mut result = Vec::new();
    for entry in entries {
        let alternatives = entry["alternatives"]
            .as_array()
            .ok_or(Error("INVALID_OBSERVATION_PROJECTION"))?;
        if entry["context"][0] == "run-state" || entry["context"][0] == "openlineage-run-state" {
            fn start_identity(a: &Value) -> &Value {
                if a["logical"].is_null() {
                    &a["physical"]
                } else {
                    &a["logical"]
                }
            }
            let mut starts = 0usize;
            for (position, alternative) in alternatives.iter().enumerate() {
                if alternative["payload"]["event_type"] != "START" {
                    continue;
                }
                let mut duplicate = false;
                for earlier in &alternatives[..position] {
                    b.work(1)?;
                    if earlier["payload"]["event_type"] != "START" {
                        continue;
                    }
                    let bytes = identity::canonical_size(start_identity(alternative), b.limits)?
                        .checked_add(128)
                        .ok_or(Error("RESOURCE_LIMIT"))?;
                    b.bytes(bytes, 1)?;
                    if start_identity(earlier) == start_identity(alternative)
                        && earlier["payload_digest"] == alternative["payload_digest"]
                    {
                        duplicate = true;
                        break;
                    }
                }
                if !duplicate {
                    starts += 1;
                }
            }
            let terminals: std::collections::BTreeSet<_> = alternatives
                .iter()
                .filter_map(|a| {
                    let kind = a["payload"]["event_type"].as_str()?;
                    ["COMPLETE", "FAIL", "ABORT"]
                        .contains(&kind)
                        .then_some(kind)
                })
                .collect();
            result.push(json!({"context":entry["context"],"missing_start":starts==0,
                "ambiguous_start":starts>1,"terminal_conflict":terminals.len()>1,
                "state":if terminals.len()>1 {"CONFLICT"} else if let Some(t)=terminals.first(){t} else {"NONTERMINAL"}}));
        } else if entry["context"][0] != "openlineage-event" {
            let first = alternatives
                .first()
                .ok_or(Error("INVALID_OBSERVATION_PROJECTION"))?;
            result.push(json!({"context":entry["context"],"conflict":alternatives.iter().any(|a| a["logical_conflict"]==true || a["payload"] != first["payload"] || a["qualifier"] != first["qualifier"] || a["order"].is_null()),"support":first["payload"]["support"]}));
        }
    }
    Ok(json!({"projector_version":indexed::PROJECTOR,"contexts":result,"native_authority":false}))
}

pub fn evidence(
    registration: &indexed::Registration,
    version: &Value,
    ordinal: u64,
    envelope: &Value,
    event: &flow_model::observation::event::ValidatedEvent<'_>,
    b: &mut Budget,
) -> Result<Evidence, Error> {
    let r = registration.value();
    let raw = event.bytes();
    let envelope_size = identity::canonical_size(envelope, b.limits)?;
    if envelope_size > b.object_bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    b.bytes(envelope_size, 2)?;
    text(version)?;
    fields(
        envelope,
        &["event_id", "producer_order", "event_byte_count"],
    )?;
    if count(&envelope["event_byte_count"])? != raw.len() as u64 {
        return Err(Error("INVALID_OBSERVATION"));
    }
    if !envelope["event_id"].is_null() {
        text(&envelope["event_id"])?;
    }
    b.memory(
        identity::canonical_size(r, b.limits)?
            .checked_mul(128)
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    let summary = event.indexed_summary(b)?;
    if !r["required_facets"]
        .as_array()
        .ok_or(Error("INVALID_OBSERVATION"))?
        .is_empty()
    {
        let facets = summary["facets"]
            .as_array()
            .ok_or(Error("INVALID_OBSERVATION"))?;
        if !facets.iter().any(|f| f["name"] == "rfStringFields")
            || facets
                .iter()
                .any(|f| f["name"] == "rfStringFields" && f["support"] != "QUALIFIED")
        {
            return Err(Error("UNSUPPORTED_REQUIRED_OBSERVATION"));
        }
    }
    let contexts = summary_contexts(&summary, b)?;
    let physical = json!([r["source"]["source_id"], version, ordinal.to_string()]);
    let logical = if r["event_key_contract"].is_null() || envelope["event_id"].is_null() {
        Value::Null
    } else {
        json!([
            r["source"]["producer_registration_id"],
            r["producer_id"],
            r["generation_id"],
            r["event_key_contract"],
            envelope["event_id"]
        ])
    };
    if !envelope["producer_order"].is_null() {
        count(&envelope["producer_order"])?;
    }
    text(&r["producer_order_contract"])?;
    Ok(Evidence {
        physical,
        logical,
        qualifier: json!([
            r["source"]["producer_registration_id"],
            r["producer_id"],
            r["generation_id"],
            r["producer_order_contract"]
        ]),
        order: envelope["producer_order"].clone(),
        payload_digest: if summary.get("standard_event").is_some() {
            identity::blob_digest(raw)
        } else {
            identity::blob_digest(&identity::canonical(
                &json!({"event_digest":identity::blob_digest(raw),"producer_order":envelope["producer_order"]}),
                b.limits,
            )?)
        },
        summary,
        contexts,
        logical_conflict: false,
        exact_republication: None,
    })
}
