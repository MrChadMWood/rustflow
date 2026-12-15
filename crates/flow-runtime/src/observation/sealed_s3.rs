//! Trusted in-process wiring for one preconfigured managed S3 object version.
//! The deployment supplies the exact reader; no credentials, endpoints, listing
//! or object-selection authority come from an OpenLineage event.
use crate::provider_read::ProviderReadEndpoint;
use flow_model::{
    Error,
    artifact_ref::ArtifactRef,
    observation::indexed::{Registration, SealedS3},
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
            if !SealedS3::matches_wire(&data["file_witness"])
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
        let (head, manifest) = source.publication(&r, b.limits, b.object_bytes)?;
        let reference = source.reference();
        let size = usize::try_from(reference.byte_count()).map_err(|_| Error("RESOURCE_LIMIT"))?;
        b.bytes(size, 4)?;
        b.memory(size.checked_add(65536).ok_or(Error("RESOURCE_LIMIT"))?)?;
        let raw = capture(reference)?;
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
        let turn = store.indexed_turn(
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
        )?;
        Ok(json!({"turn":turn,"source_access":"EXACT_VERSION"}))
    })
}
