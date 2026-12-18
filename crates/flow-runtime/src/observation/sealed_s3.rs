//! Trusted in-process wiring for one preconfigured managed S3 object version.
//! The deployment supplies the exact reader; no credentials, endpoints, listing
//! or object-selection authority come from an OpenLineage event.
use crate::provider_read::ProviderReadEndpoint;
use flow_model::{
    Error,
    artifact_ref::ArtifactRef,
    observation::indexed::{Registration, SealedS3, WIRE},
};
use flow_store::{
    IndexedTurnInput, Store,
    artifact_verification::{S3VersionReader, read_configured_s3_version},
};
use serde_json::{Value, json};
use std::time::Instant;

/// Trusted operator wiring for one registration in one observation catalog.
/// Neither identifiers nor the endpoint should come from a task or request.
/// The registration already seals the sole eligible artifact reference.
pub struct ProviderSource<'a> {
    pub catalog_intent: &'a str,
    pub source_intent: &'a str,
    pub endpoint: &'a ProviderReadEndpoint,
}

impl ProviderSource<'_> {
    /// Step the configured registration. Only the command intent varies;
    /// the exact key/version is derived after retained replay and scope checks.
    pub fn step(
        &self,
        store: &mut Store<'_>,
        intent: &str,
        deadline: Instant,
    ) -> Result<Value, Error> {
        step_with_reader(
            store,
            intent,
            self.catalog_intent,
            Some(self.source_intent),
            |reference| {
                let bound = self.endpoint.bind(reference)?;
                read_configured_s3_version(&bound, reference, reference.byte_count(), deadline)
            },
        )
    }
}

/// Called only with trusted configuration. The workspace, immutable source and
/// projection contract are durably bound before attempting transport access.
pub fn register(
    store: &mut Store<'_>,
    intent: &str,
    r: &Registration,
    source: &SealedS3,
) -> Result<Value, Error> {
    if !r.is_sealed_s3() {
        return Err(Error("OBSERVATION_SCOPE_MISMATCH"));
    }
    store.observation_invocation(|store, b| store.indexed_register(intent, r, source.witness(), b))
}

/// There is no caller-selected object path, version or alternate request on
/// failure. A committed intent is resolved from the journal before any GET.
/// The deployment must enforce the configured reader's endpoint/account, scope
/// and blocking-I/O deadline contract.
pub fn step(
    store: &mut Store<'_>,
    intent: &str,
    catalog: &str,
    reader: &impl S3VersionReader,
    deadline: Instant,
) -> Result<Value, Error> {
    step_with_reader(store, intent, catalog, None, |reference| {
        read_configured_s3_version(reader, reference, reference.byte_count(), deadline)
    })
}

/// A retained turn produced by this adapter: an applied capture carries the
/// sealed witness; a refusal of its verified content carries it in the retry key.
pub(super) fn sealed_turn(data: &Value) -> bool {
    SealedS3::matches_wire(&data["file_witness"])
        || (data["file_witness"].is_null()
            && SealedS3::matches_wire(&data["retry_key"]["object"]["sealed"]))
}

fn step_with_reader(
    store: &mut Store<'_>,
    intent: &str,
    catalog: &str,
    selected_source: Option<&str>,
    capture: impl FnOnce(&ArtifactRef) -> Result<Vec<u8>, Error>,
) -> Result<Value, Error> {
    store.observation_invocation(|store, b| {
        let context = store.indexed_context(intent, catalog, b)?;
        if let Some(original) = context.get("original") {
            let data = &original["record"]["payload"]["data"];
            if !sealed_turn(data)
                || selected_source.is_some_and(|source| data["source_intent"] != source)
            {
                return Err(Error("OBSERVATION_SCOPE_MISMATCH"));
            }
            return Ok(json!({"turn":original,"source_access":"NOT_REQUIRED"}));
        }
        if selected_source.is_some_and(|source| context["source"]["receipt"]["intent_id"] != source)
        {
            return Err(Error("OBSERVATION_SCOPE_MISMATCH"));
        }
        let sd = &context["source"]["record"]["payload"]["data"];
        let r = Registration::parse(&sd["registration"], b.limits)?;
        let source = SealedS3::parse(&sd["root"])?;
        if let Some(turn) = store.indexed_resume_raw(intent, &context, b)? {
            return Ok(json!({"turn":turn,"source_access":"NOT_REQUIRED"}));
        }
        if !context["closed_generation"].is_null() {
            return Err(Error("OBSERVATION_GENERATION_CLOSED"));
        }
        // The seal fixes the only eligible bytes. Once their exact content has
        // been refused, the same registration cannot change: record the
        // retained refusal without another GET so the fair cursor advances.
        let retry = json!({"scope":r.id(b.limits)?,"sealed":source.witness(),
            "schema":r.value()["event_schema_bundle_digest"],
            "facet_schema":r.value()["facet_schema_bundle_digest"],"policy":WIRE});
        let source_intent =
            flow_model::observation::text(&context["source"]["receipt"]["intent_id"])?;
        if let Some(blocked) = store.indexed_poison(source_intent, &retry, b)? {
            let turn = store.indexed_turn(
                intent,
                &context,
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
            return Ok(json!({"turn":turn,"source_access":"NOT_REQUIRED"}));
        }
        let (head, manifest) = source.publication(&r, b.limits, b.object_bytes)?;
        let reference = source.reference();
        let size = usize::try_from(reference.byte_count()).map_err(|_| Error("RESOURCE_LIMIT"))?;
        b.bytes(size, 4)?;
        b.memory(size.checked_add(65536).ok_or(Error("RESOURCE_LIMIT"))?)?;
        // Transport, version and digest failures do not identify the sealed
        // bytes and remain uncommitted errors; only verified content is judged.
        let raw = capture(reference)?;
        let applied = (|| {
            let discovery = if context["pending_discovery"].is_null() {
                let child = flow_store::observation_intent("indexed-discovery", intent, b.limits)?;
                store.indexed_discovery(
                    &child,
                    &context,
                    head,
                    source.witness(),
                    json!([manifest]),
                    b,
                )?
            } else {
                let pending = &context["pending_discovery"];
                let bytes = flow_model::identity::canonical_size(pending, b.limits)?;
                b.bytes(bytes, 2)?;
                b.memory(bytes.checked_mul(128).ok_or(Error("RESOURCE_LIMIT"))?)?;
                pending.clone()
            };
            let selection = store.indexed_selection(&context, &discovery)?;
            store.indexed_turn(
                intent,
                &context,
                IndexedTurnInput {
                    discovery: Some(&discovery),
                    selection: Some(&selection),
                    raw: &raw,
                    file: source.witness(),
                    status: "APPLIED",
                    retry: Value::Null,
                },
                b,
                || Ok(()),
            )
        })();
        let turn = match applied {
            Ok(turn) => turn,
            Err(e) if super::indexed::poisoned(e.0) => store.indexed_turn(
                intent,
                &context,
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
        Ok(json!({"turn":turn,"source_access":"EXACT_VERSION"}))
    })
}
