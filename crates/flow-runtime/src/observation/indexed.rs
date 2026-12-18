//! Finite registered-head local fixture. Source handles are read-only; all
//! durable progress and projection use the existing fenced observation writer.
use super::files::ReadScope;
use flow_model::{
    Error, identity,
    observation::{self as model, indexed as wire},
};
use flow_store::{IndexedTurnInput, Store};
use serde_json::{Value, json};
use std::path::Path;

pub fn register(
    store: &mut Store<'_>,
    intent: &str,
    directory: &Path,
    r: &wire::Registration,
) -> Result<Value, Error> {
    if r.is_sealed_s3() {
        return Err(Error("OBSERVATION_SCOPE_MISMATCH"));
    }
    store.observation_invocation(|store, b| {
        let scope = ReadScope::granted(directory, b)?;
        store.indexed_register(intent, r, scope.root_witness()?, b)
    })
}
pub fn catalog(store: &mut Store<'_>, intent: &str, sources: &[Value]) -> Result<Value, Error> {
    store.observation_invocation(|store, b| store.indexed_catalog(intent, sources, b))
}
pub fn step(
    store: &mut Store<'_>,
    intent: &str,
    catalog: &str,
    directory: &Path,
) -> Result<Value, Error> {
    store.observation_invocation(|store, b| step_admitted(store, intent, catalog, directory, b))
}

fn step_admitted(
    store: &mut Store<'_>,
    intent: &str,
    catalog: &str,
    directory: &Path,
    b: &mut model::Budget,
) -> Result<Value, Error> {
    let context = store.indexed_context(intent, catalog, b)?;
    step_in_context(store, intent, &context, directory, b)
}

pub(super) fn step_in_context(
    store: &mut Store<'_>,
    intent: &str,
    context: &flow_store::IndexedContext,
    directory: &Path,
    b: &mut model::Budget,
) -> Result<Value, Error> {
    if let Some(original) = context.get("original") {
        if super::sealed_s3::sealed_turn(&original["record"]["payload"]["data"]) {
            return Err(Error("OBSERVATION_SCOPE_MISMATCH"));
        }
        return Ok(json!({"turn":original,"source_access":"NOT_REQUIRED"}));
    }
    let source = &context["source"];
    let sd = &source["record"]["payload"]["data"];
    let r = wire::Registration::parse(&sd["registration"], b.limits)?;
    if r.is_sealed_s3() {
        return Err(Error("OBSERVATION_SCOPE_MISMATCH"));
    }
    if let Some(turn) = store.indexed_resume_raw(intent, context, b)? {
        return Ok(json!({"turn":turn,"source_access":"NOT_REQUIRED","reads":"0","lists":"0"}));
    }
    let prior = &context["previous_source"]["record"]["payload"]["data"];
    if prior["progress"]["closed"] == true || !context["closed_generation"].is_null() {
        let turn = store.indexed_turn(
            intent,
            context,
            IndexedTurnInput {
                discovery: None,
                selection: None,
                raw: &[],
                file: Value::Null,
                status: "CLOSED",
                retry: Value::Null,
            },
            b,
            || Ok(()),
        )?;
        return Ok(json!({"turn":turn,"source_access":"NOT_REQUIRED","reads":"0","lists":"0"}));
    }
    let scope = match ReadScope::granted(directory, b) {
        Ok(scope) => scope,
        Err(e) if unavailable(e.0) => return record_unavailable(store, intent, context, e, b),
        Err(e) => return Err(e),
    };
    if scope.root_witness()? != sd["root"] {
        return record_unavailable(
            store,
            intent,
            context,
            Error("OBSERVATION_SCOPE_MISMATCH"),
            b,
        );
    }
    let head_file = match scope.read_indexed(model::locator(&r.value()["head_locator"])?, b) {
        Ok(file) => file,
        Err(e) if unavailable(e.0) => return record_unavailable(store, intent, context, e, b),
        Err(e) => return Err(e),
    };
    if head_file.witness()["uid"] != sd["root"]["uid"]
        || model::count(&head_file.witness()["mode"])? & 0o022 != 0
    {
        return record_unavailable(
            store,
            intent,
            context,
            Error("UNSAFE_OBSERVATION_SOURCE"),
            b,
        );
    }
    let retry = json!({"scope":r.id(b.limits)?,"head_digest":identity::blob_digest(head_file.bytes()),"head_witness":head_file.witness(),"schema":r.value()["event_schema_bundle_digest"],"facet_schema":r.value()["facet_schema_bundle_digest"],"policy":wire::WIRE});
    // Bind an interrupted request before parsing a replacement head, including
    // malformed/empty replacements. A committed discovery is not a new head window.
    if !context["pending_discovery"].is_null() {
        let previous = &context["pending_discovery"]["record"]["payload"]["data"];
        let expected = identity::canonical(&previous["head"], b.limits)?;
        b.bytes(expected.len(), 2)?;
        if expected != head_file.bytes() || previous["head_witness"] != head_file.witness() {
            return Err(Error("INTENT_COLLISION"));
        }
    }
    if let Some(blocked) =
        store.indexed_poison(model::text(&source["receipt"]["intent_id"])?, &retry, b)?
    {
        let turn = store.indexed_turn(
            intent,
            context,
            IndexedTurnInput {
                discovery: None,
                selection: None,
                raw: &[],
                file: Value::Null,
                status: "POISON_UNCHANGED",
                retry: blocked["record"]["payload"]["data"]["retry_key"].clone(),
            },
            b,
            || Ok(()),
        )?;
        return Ok(
            json!({"turn":turn,"source_access":"HEAD_ONLY","reads":"1","lists":"0","parsed_objects":"0"}),
        );
    }
    let mut reads = 1usize;
    let result = (|| {
        let discovery = if !context["pending_discovery"].is_null() {
            let bytes = identity::canonical_size(&context["pending_discovery"], b.limits)?;
            b.bytes(bytes, 2)?;
            b.memory(bytes.checked_mul(128).ok_or(Error("RESOURCE_LIMIT"))?)?;
            context["pending_discovery"].clone()
        } else {
            let head = wire::canonical_document(head_file.bytes(), b)?;
            wire::head(&head, &r, b.limits)?;
            if !prior["progress"]["manifest_digest"].is_null() {
                let old_sequence = model::count(&prior["progress"]["publication_sequence"])?;
                let new_sequence = model::count(&head["publication_sequence"])?;
                if new_sequence < old_sequence
                    || (new_sequence == old_sequence
                        && head["manifest_digest"] != prior["progress"]["manifest_digest"])
                {
                    return Err(Error("OBSERVATION_CONFLICT"));
                }
            }
            let retained = store.indexed_retained_chain(context, &head, b)?;
            let chain = if let Some(chain) = retained {
                chain
            } else {
                let mut digest = model::digest(&head["manifest_digest"])?.to_owned();
                let mut sequence = model::count(&head["publication_sequence"])?;
                let mut chain = Vec::new();
                // Registered immutable chain only, never arbitrary prefix discovery.
                loop {
                    b.work(1)?;
                    let name = format!("{}.manifest.json", &digest[7..]);
                    let file = scope.read_indexed(&name, b).map_err(|e| {
                        if e.0 == "OBSERVATION_SOURCE_UNAVAILABLE" {
                            Error("OBSERVATION_GAP")
                        } else {
                            e
                        }
                    })?;
                    reads += 1;
                    if identity::blob_digest(file.bytes()) != digest {
                        return Err(Error("OBSERVATION_SOURCE_CORRUPT"));
                    }
                    let manifest = wire::canonical_document(file.bytes(), b)?;
                    wire::manifest(&manifest, &r, b.limits, b.object_bytes)?;
                    if !chain.is_empty() && manifest["seal"] == true {
                        return Err(Error("INVALID_OBSERVATION_SEAL"));
                    }
                    if model::count(&manifest["publication_sequence"])? != sequence {
                        return Err(Error("OBSERVATION_CONFLICT"));
                    }
                    let previous = manifest["previous_manifest_digest"].clone();
                    b.memory(128)?; // bounded Vec cell growth; the parsed AST moves.
                    chain.push(manifest);
                    b.work(4)?;
                    file.check(&scope)?;
                    if sequence == 0 {
                        break;
                    }
                    if chain.len() >= 128 {
                        return Err(Error("RESOURCE_LIMIT"));
                    }
                    sequence -= 1;
                    digest = model::digest(&previous)?.to_owned();
                }
                Value::Array(chain)
            };
            b.work(4)?;
            head_file.check(&scope)?;
            let did = flow_store::observation_intent("indexed-discovery", intent, b.limits)?;
            store.indexed_discovery(&did, context, head, head_file.witness(), chain, b)?
        };
        let selection = store.indexed_selection(context, &discovery)?;
        let index = model::count(&selection["index"])? as usize;
        let segment = selection["manifest"]["segments"]
            .as_array()
            .and_then(|a| a.get(index))
            .ok_or(Error("INVALID_OBSERVATION"))?;
        let file = scope.read_indexed(model::locator(&segment["locator"])?, b)?;
        reads += 1;
        // Complete size, digest, grammar, schema and count are checked before
        // the existing atomic receipt/index/cursor append can become eligible.
        b.work(8)?;
        head_file.check(&scope)?;
        file.check(&scope)?;
        store.indexed_turn(
            intent,
            context,
            IndexedTurnInput {
                discovery: Some(&discovery),
                selection: Some(&selection),
                raw: file.bytes(),
                file: file.witness(),
                status: "APPLIED",
                // The discovery already retains the successful head and witness.
                // Retry identity is needed for poison dispositions, not a duplicate
                // copy in every verified capture. Null is an existing allowed value.
                retry: Value::Null,
            },
            b,
            || {
                head_file.check(&scope)?;
                file.check(&scope)
            },
        )
    })();
    let turn = match result {
        Ok(turn) => turn,
        Err(Error("OBSERVATION_UNCHANGED")) => store.indexed_turn(
            intent,
            context,
            IndexedTurnInput {
                discovery: None,
                selection: None,
                raw: &[],
                file: Value::Null,
                status: "UNCHANGED",
                retry: json!({"object":retry,"outcome":null}),
            },
            b,
            || Ok(()),
        )?,
        Err(e) if poisoned(e.0) => store.indexed_turn(
            intent,
            context,
            IndexedTurnInput {
                discovery: None,
                selection: None,
                raw: &[],
                file: Value::Null,
                status: "POISON",
                retry: json!({"object":retry,"outcome":e.0}),
            },
            b,
            || Ok(()),
        )?,
        Err(e) => return Err(e),
    };
    Ok(json!({"turn":turn,"source_access":"READ_ONLY","reads":reads.to_string(),"lists":"0"}))
}

/// Deterministic refusals of the selected immutable bytes or registered
/// publication chain. They record a non-applying disposition that advances
/// the fair turn cursor and blocks the same retry identity without reparsing.
pub(super) fn poisoned(code: &str) -> bool {
    [
        "INVALID_OBSERVATION_SEAL",
        "INVALID_OBSERVATION",
        "INVALID_FIELDS",
        "INVALID_JSON",
        "INVALID_COUNTER",
        "OBSERVATION_OBJECT_LIMIT",
        "DUPLICATE_JSON_KEY",
        "OBSERVATION_GAP",
        "OBSERVATION_CONFLICT",
        "OBSERVATION_IMMUTABILITY_CONFLICT",
        "OBSERVATION_SOURCE_CORRUPT",
        "OBSERVATION_SOURCE_UNAVAILABLE",
        "OBSERVATION_TRUNCATED_FRAME",
        "OBSERVATION_FRAME_COUNT_MISMATCH",
        "INVALID_OBSERVATION_EVENT",
        "UNSUPPORTED_OBSERVATION_EVENT",
        "UNSUPPORTED_REQUIRED_OBSERVATION",
        "OBSERVATION_REGISTRATION_MISMATCH",
    ]
    .contains(&code)
}

fn unavailable(code: &str) -> bool {
    [
        "OBSERVATION_SOURCE_UNAVAILABLE",
        "UNSAFE_OBSERVATION_SOURCE",
        "OBSERVATION_SCOPE_MISMATCH",
        "OBSERVATION_OBJECT_LIMIT",
    ]
    .contains(&code)
}

fn record_unavailable(
    store: &mut Store<'_>,
    intent: &str,
    context: &flow_store::IndexedContext,
    error: Error,
    b: &mut model::Budget,
) -> Result<Value, Error> {
    // No whole-object identity or completeness is asserted for an unavailable
    // head. A stable policy-scoped negative still advances the fair cursor.
    b.memory(8192)?;
    let source = &context["source"]["receipt"]["intent_id"];
    let r = &context["source"]["record"]["payload"]["data"]["registration"];
    let object = json!({"source":source,"head_version":"UNAVAILABLE_OR_UNSAFE","schema":r["event_schema_bundle_digest"],"facet_schema":r["facet_schema_bundle_digest"],"policy":wire::WIRE});
    let prior = store.indexed_poison(model::text(source)?, &object, b)?;
    let retry = prior
        .as_ref()
        .map(|v| v["record"]["payload"]["data"]["retry_key"].clone())
        .unwrap_or_else(|| json!({"object":object,"outcome":error.0}));
    let turn = store.indexed_turn(
        intent,
        context,
        IndexedTurnInput {
            discovery: None,
            selection: None,
            raw: &[],
            file: Value::Null,
            status: if prior.is_some() {
                "POISON_UNCHANGED"
            } else {
                "POISON"
            },
            retry,
        },
        b,
        || Ok(()),
    )?;
    Ok(
        json!({"turn":turn,"source_access":"UNAVAILABLE_OR_UNSAFE","parsed_objects":"0","lists":"0"}),
    )
}
