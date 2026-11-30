//! Immutable input plans, without admission or consumption authority.
use crate::native_consumption::ConsumptionScope;
use crate::{
    Error,
    identity::blob_digest,
    native_task::{AcceptedCaptureBatch, CaptureBatchPage, valid_digest, valid_key},
    protected_admission::MAX_APPLICATIONS,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
};

const INVALID: Error = Error("INVALID_CAPTURE_SELECTION");

/// `target_incarnation` changes when the actual destination is replaced, not
/// when a RustFlow worker is replaced. `policy` pins the processing policy.
pub struct CaptureSelectionRequest<'a> {
    pub consumer: &'a str,
    pub target: &'a str,
    pub target_incarnation: &'a str,
    pub generation: NonZeroU64,
    pub policy: &'a str,
    pub source: &'a str,
    pub cut: i64,
    pub after: i64,
    pub limit: u32,
    /// Exact accepted schema digest -> reader/normalizer contract digest.
    pub readers: &'a BTreeMap<String, String>,
    /// Explicit ordered IDs to reconstruct from this immutable history page.
    /// None selects the whole page. Pending discovery requires None.
    pub exact_inputs: Option<&'a [String]>,
}

/// Owned pins for reconstructing an explicit selection from immutable history.
/// Contains logical identifiers and digests only, not destination credentials,
/// connection configuration, or authority to claim or dispatch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExactCaptureRequest(ExactCapturePins);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExactCapturePins {
    consumer: String,
    target: String,
    target_incarnation: String,
    generation: NonZeroU64,
    policy: String,
    source: String,
    cut: i64,
    after: i64,
    limit: u32,
    readers: BTreeMap<String, String>,
    exact_inputs: Vec<String>,
}

impl ExactCaptureRequest {
    /// Maximum UTF-8 bytes of the retained encoding. Fits the full bounded
    /// reader map and application list even at their maximum valid lengths.
    pub const MAX_BYTES: usize = 64 * 1024;
    const FORMAT: &str = "rustflow/exact-capture-request/v1";

    pub fn from_request(request: &CaptureSelectionRequest<'_>) -> Result<Self, Error> {
        let exact_inputs = Self::validate(request)?;
        let owned = Self(ExactCapturePins {
            consumer: request.consumer.into(),
            target: request.target.into(),
            target_incarnation: request.target_incarnation.into(),
            generation: request.generation,
            policy: request.policy.into(),
            source: request.source.into(),
            cut: request.cut,
            after: request.after,
            limit: request.limit,
            readers: request.readers.clone(),
            exact_inputs: exact_inputs.to_vec(),
        });
        if owned.canonical_json().len() > Self::MAX_BYTES {
            return Err(INVALID);
        }
        Ok(owned)
    }

    pub fn as_request(&self) -> CaptureSelectionRequest<'_> {
        let pins = &self.0;
        CaptureSelectionRequest {
            consumer: &pins.consumer,
            target: &pins.target,
            target_incarnation: &pins.target_incarnation,
            generation: pins.generation,
            policy: &pins.policy,
            source: &pins.source,
            cut: pins.cut,
            after: pins.after,
            limit: pins.limit,
            readers: &pins.readers,
            exact_inputs: Some(&pins.exact_inputs),
        }
    }

    pub fn canonical_json(&self) -> String {
        serde_json::to_string(&(Self::FORMAT, &self.0)).expect("serializable exact capture pins")
    }

    /// Accept only this format's exact encoding; do not normalize stored pins.
    pub fn parse_retained(raw: &str) -> Result<Self, Error> {
        if raw.len() > Self::MAX_BYTES {
            return Err(INVALID);
        }
        let (format, pins): (&str, ExactCapturePins) =
            serde_json::from_str(raw).map_err(|_| INVALID)?;
        if format != Self::FORMAT {
            return Err(INVALID);
        }
        let owned = Self(pins);
        Self::validate(&owned.as_request())?;
        // Also rejects duplicate reader keys: deserializing a map can collapse
        // entries, but serializing it cannot reproduce the duplicate keys.
        if owned.canonical_json() != raw {
            return Err(INVALID);
        }
        Ok(owned)
    }

    fn validate<'a>(request: &CaptureSelectionRequest<'a>) -> Result<&'a [String], Error> {
        let ids = request.exact_inputs.ok_or(INVALID)?;
        if ids.len() > MAX_APPLICATIONS || !request.is_valid() {
            return Err(INVALID);
        }
        let mut seen = BTreeSet::new();
        if ids.iter().any(|id| !seen.insert(id.as_str())) {
            return Err(INVALID);
        }
        Ok(ids)
    }
}

#[derive(Clone, Copy)]
enum SelectionKind {
    Whole,
    Pending,
    Exact,
}

#[derive(Debug, PartialEq, Eq)]
pub struct SelectedCapture {
    pub batch: AcceptedCaptureBatch,
    pub reader: String,
}

#[derive(Debug, PartialEq, Eq)]
pub struct CaptureSelection {
    scope: ConsumptionScope,
    digest: String,
    batches: Vec<SelectedCapture>,
    next_after: Option<i64>,
}

/// Snapshot of pending inputs. Not a replayable confirmation plan.
#[derive(Debug, PartialEq, Eq)]
pub struct PendingCaptureSelection(CaptureSelection);

impl PendingCaptureSelection {
    /// Filter a bounded store-read page using confirmations from the same snapshot.
    pub fn from_scan(
        namespace: &str,
        request: &CaptureSelectionRequest<'_>,
        mut page: CaptureBatchPage,
        confirmed: &BTreeSet<String>,
    ) -> Result<Self, Error> {
        if request.exact_inputs.is_some() {
            return Err(INVALID);
        }
        for batch in &mut page.batches {
            batch
                .materializations
                .retain(|m| !confirmed.contains(&m.id));
        }
        page.batches
            .retain(|batch| !batch.materializations.is_empty());
        CaptureSelection::build(namespace, request, page, SelectionKind::Pending).map(Self)
    }

    pub fn digest(&self) -> &str {
        self.0.digest()
    }
    pub fn scope(&self) -> &ConsumptionScope {
        self.0.scope()
    }
    pub fn batches(&self) -> &[SelectedCapture] {
        self.0.batches()
    }
    /// Advances past the scanned history page, even when no inputs remain.
    pub fn next_after(&self) -> Option<i64> {
        self.0.next_after()
    }
}

impl CaptureSelectionRequest<'_> {
    pub fn is_valid(&self) -> bool {
        [
            self.consumer,
            self.target,
            self.target_incarnation,
            self.source,
        ]
        .into_iter()
        .all(valid_key)
            && valid_digest(self.policy)
            && CaptureBatchPage::valid_range(self.cut, self.after, self.limit)
            && self.readers.len() <= 256
            && self.exact_inputs.is_none_or(|ids| {
                !ids.is_empty()
                    && ids.len() <= self.limit as usize * 64
                    && ids
                        .iter()
                        .all(|id| crate::asset::content_ref(id, "materialization").is_ok())
            })
            && self
                .readers
                .iter()
                .all(|(schema, reader)| valid_digest(schema) && valid_digest(reader))
    }
}

impl CaptureSelection {
    /// Bind one store-read page. Validation here cannot authenticate a caller-
    /// constructed page, attest bytes, or grant dispatch authority.
    pub fn from_page(
        namespace: &str,
        request: &CaptureSelectionRequest<'_>,
        mut page: CaptureBatchPage,
    ) -> Result<Self, Error> {
        if !request.is_valid() {
            return Err(INVALID);
        }
        let Some(ids) = request.exact_inputs else {
            return Self::build(namespace, request, page, SelectionKind::Whole);
        };
        let wanted: BTreeSet<_> = ids.iter().map(String::as_str).collect();
        for batch in &mut page.batches {
            batch
                .materializations
                .retain(|m| wanted.contains(m.id.as_str()));
        }
        page.batches.retain(|b| !b.materializations.is_empty());
        if !page
            .batches
            .iter()
            .flat_map(|b| &b.materializations)
            .map(|m| m.id.as_str())
            .eq(ids.iter().map(String::as_str))
        {
            return Err(INVALID);
        }
        page.next_after = None;
        Self::build(namespace, request, page, SelectionKind::Exact)
    }

    fn build(
        namespace: &str,
        request: &CaptureSelectionRequest<'_>,
        page: CaptureBatchPage,
        kind: SelectionKind,
    ) -> Result<Self, Error> {
        if !valid_key(namespace)
            || !request.is_valid()
            || page.cut_revision != request.cut
            || page.batches.len() > request.limit as usize
        {
            return Err(INVALID);
        }
        let mut prior = request.after;
        let mut batches = Vec::with_capacity(page.batches.len());
        for batch in page.batches {
            let revision = batch.capture.revision().ok_or(INVALID)?;
            if revision <= prior
                || revision > request.cut
                || batch.capture.source != request.source
                || !valid_key(&batch.commit)
                || !(1..=64).contains(&batch.materializations.len())
            {
                return Err(INVALID);
            }
            if batch.materializations.iter().any(|m| {
                m.commit != batch.commit
                    || m.artifact.workspace_id() != namespace
                    || crate::asset::content_ref(&m.id, "materialization").is_err()
                    || crate::asset::content_ref(&m.binding, "asset_binding").is_err()
                    || crate::asset::content_ref(&m.coordinate, "asset_coordinate").is_err()
            }) || batch
                .materializations
                .windows(2)
                .any(|pair| pair[0].coordinate >= pair[1].coordinate)
            {
                return Err(INVALID);
            }
            let reader = request
                .readers
                .get(&batch.capture.schema)
                .ok_or(Error("MISSING_CAPTURE_READER"))?;
            prior = revision;
            batches.push(SelectedCapture {
                batch,
                reader: reader.clone(),
            });
        }
        if page.next_after.is_some_and(|after| {
            if matches!(kind, SelectionKind::Pending) {
                after < prior || after <= request.after || after >= request.cut
            } else {
                after != prior || batches.len() != request.limit as usize
            }
        }) {
            return Err(INVALID);
        }
        // Arrays preserve source order and output order. Length-delimited JSON
        // is used instead of concatenating potentially ambiguous nested fields.
        let evidence: Vec<_> = batches
            .iter()
            .map(|selected| {
                let batch = &selected.batch;
                let materials: Vec<_> = batch
                    .materializations
                    .iter()
                    .map(|m| {
                        (
                            &m.id,
                            &m.commit,
                            &m.binding,
                            &m.coordinate,
                            m.artifact.to_value(),
                        )
                    })
                    .collect();
                (
                    &batch.commit,
                    batch.capture.expected_revision,
                    &batch.capture.next_cursor,
                    &batch.capture.window,
                    &batch.capture.schema,
                    &selected.reader,
                    materials,
                )
            })
            .collect();
        let encoded = serde_json::to_vec(&(
            match kind {
                SelectionKind::Pending => "rustflow/pending-capture-selection/v1",
                SelectionKind::Whole => "rustflow/capture-selection/v1",
                SelectionKind::Exact => "rustflow/exact-capture-selection/v1",
            },
            namespace,
            request.consumer,
            request.target,
            request.target_incarnation,
            request.generation.get(),
            request.policy,
            request.source,
            request.cut,
            request.after,
            page.next_after,
            evidence,
        ))
        .map_err(|_| INVALID)?;
        Ok(Self {
            scope: ConsumptionScope::new(
                namespace,
                request.consumer,
                request.target,
                request.target_incarnation,
                request.generation,
            )?,
            digest: blob_digest(&encoded),
            batches,
            next_after: page.next_after,
        })
    }

    pub fn digest(&self) -> &str {
        &self.digest
    }
    pub fn scope(&self) -> &ConsumptionScope {
        &self.scope
    }
    pub fn batches(&self) -> &[SelectedCapture] {
        &self.batches
    }
    pub fn next_after(&self) -> Option<i64> {
        self.next_after
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn materialization(n: usize) -> String {
        format!("materialization:sha256:{n:064x}")
    }

    fn request<'a>(
        policy: &'a str,
        readers: &'a BTreeMap<String, String>,
        inputs: &'a [String],
    ) -> CaptureSelectionRequest<'a> {
        CaptureSelectionRequest {
            consumer: "loader",
            target: "warehouse",
            target_incarnation: "warehouse:2",
            generation: NonZeroU64::new(3).unwrap(),
            policy,
            source: "events",
            cut: 21,
            after: 8,
            limit: 5,
            readers,
            exact_inputs: Some(inputs),
        }
    }

    #[test]
    fn exact_capture_request_retains_all_pins_and_input_order() {
        let owned = {
            let policy = blob_digest(b"policy");
            let readers = BTreeMap::from([
                (blob_digest(b"schema B"), blob_digest(b"reader B")),
                (blob_digest(b"schema A"), blob_digest(b"reader A")),
            ]);
            ExactCaptureRequest::from_request(&request(
                &policy,
                &readers,
                &[materialization(2), materialization(1)],
            ))
            .unwrap()
        };
        let raw = owned.canonical_json();
        let parsed = ExactCaptureRequest::parse_retained(&raw).unwrap();
        assert_eq!(parsed, owned);
        assert_eq!(parsed.canonical_json(), raw);
        let pins = parsed.as_request();
        assert_eq!(pins.consumer, "loader");
        assert_eq!(pins.target, "warehouse");
        assert_eq!(pins.target_incarnation, "warehouse:2");
        assert_eq!(pins.generation.get(), 3);
        assert_eq!(pins.policy, blob_digest(b"policy"));
        assert_eq!(pins.source, "events");
        assert_eq!((pins.cut, pins.after, pins.limit), (21, 8, 5));
        assert_eq!(
            pins.readers,
            &BTreeMap::from([
                (blob_digest(b"schema A"), blob_digest(b"reader A")),
                (blob_digest(b"schema B"), blob_digest(b"reader B")),
            ])
        );
        assert_eq!(
            pins.exact_inputs.unwrap(),
            [materialization(2), materialization(1)]
        );
    }

    #[test]
    fn exact_capture_request_requires_valid_explicit_unique_inputs() {
        let policy = blob_digest(b"policy");
        let readers = BTreeMap::new();
        let inputs = [materialization(1)];
        let duplicates = [materialization(1), materialization(1)];
        let latest = ["latest".into()];
        let request = request(&policy, &readers, &inputs);
        for candidate in [
            CaptureSelectionRequest {
                exact_inputs: None,
                ..request
            },
            CaptureSelectionRequest {
                exact_inputs: Some(&[]),
                ..request
            },
            CaptureSelectionRequest {
                exact_inputs: Some(&duplicates),
                ..request
            },
            CaptureSelectionRequest {
                exact_inputs: Some(&latest),
                ..request
            },
            CaptureSelectionRequest {
                policy: "current",
                ..request
            },
            CaptureSelectionRequest {
                target: "https://user:password@example.test",
                ..request
            },
            CaptureSelectionRequest {
                after: request.cut + 1,
                ..request
            },
        ] {
            assert_eq!(ExactCaptureRequest::from_request(&candidate), Err(INVALID));
        }
    }

    #[test]
    fn exact_capture_request_enforces_application_and_byte_bounds() {
        let key = "x".repeat(128);
        let policy = blob_digest(b"policy");
        let readers = (0..256)
            .map(|n| (format!("sha256:{n:064x}"), policy.clone()))
            .collect();
        let inputs: Vec<_> = (0..=MAX_APPLICATIONS).map(materialization).collect();
        let request = CaptureSelectionRequest {
            consumer: &key,
            target: &key,
            target_incarnation: &key,
            source: &key,
            generation: NonZeroU64::MAX,
            cut: i64::MAX,
            after: i64::MAX - 1,
            ..request(&policy, &readers, &inputs[..MAX_APPLICATIONS])
        };
        let owned = ExactCaptureRequest::from_request(&request).unwrap();
        let raw = owned.canonical_json();
        assert!(raw.len() <= ExactCaptureRequest::MAX_BYTES);
        assert_eq!(ExactCaptureRequest::parse_retained(&raw).unwrap(), owned);
        let oversized = format!(
            "{raw}{}",
            " ".repeat(ExactCaptureRequest::MAX_BYTES - raw.len() + 1)
        );
        assert_eq!(
            ExactCaptureRequest::parse_retained(&oversized),
            Err(INVALID)
        );

        let too_many = CaptureSelectionRequest {
            exact_inputs: Some(&inputs),
            ..request
        };
        assert!(too_many.is_valid()); // Borrowed selection permits more than protected admission.
        assert_eq!(ExactCaptureRequest::from_request(&too_many), Err(INVALID));
        let mut invalid_pins = owned.0;
        invalid_pins.exact_inputs = inputs;
        assert_eq!(
            ExactCaptureRequest::parse_retained(
                &ExactCaptureRequest(invalid_pins).canonical_json()
            ),
            Err(INVALID)
        );
    }

    #[test]
    fn exact_capture_request_rejects_malformed_or_noncanonical_retained_data() {
        let policy = blob_digest(b"policy");
        let schema = blob_digest(b"schema");
        let reader = blob_digest(b"reader");
        let readers = BTreeMap::from([(schema.clone(), reader.clone())]);
        let input = materialization(1);
        let raw = ExactCaptureRequest::from_request(&request(
            &policy,
            &readers,
            std::slice::from_ref(&input),
        ))
        .unwrap()
        .canonical_json();
        let reader_entry = format!(r#""{schema}":"{reader}""#);
        for candidate in [
            format!(" {raw}"),
            raw.replace("/v1", "/v2"),
            raw.replace(r#""generation":3"#, r#""generation":0"#),
            raw.replace(
                r#""consumer":"loader""#,
                r#""credential":"not-a-pin","consumer":"loader""#,
            ),
            raw.replace(r#""exact_inputs":["#, r#""not_exact_inputs":["#),
            raw.replace(&reader_entry, &format!("{reader_entry},{reader_entry}")),
            raw.replace(&input, &format!(r#"{input}","{input}"#)),
        ] {
            assert_ne!(candidate, raw);
            assert_eq!(
                ExactCaptureRequest::parse_retained(&candidate),
                Err(INVALID)
            );
        }
    }
}
