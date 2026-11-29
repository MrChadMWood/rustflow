//! Immutable input plans, without admission or consumption authority.
use crate::native_consumption::ConsumptionScope;
use crate::{
    Error,
    identity::blob_digest,
    native_task::{AcceptedCaptureBatch, CaptureBatchPage, valid_digest, valid_key},
};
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
