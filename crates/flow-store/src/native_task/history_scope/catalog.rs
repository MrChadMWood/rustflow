//! Private catalog capture, registration and expected-head switch.

use super::*;
use crate::native_task::{
    CatalogAcceptedRun, CatalogCaptureWindowSelection, CatalogCrossRunCaptureDeliverySelection,
    CatalogExportCaptureDelivery, CatalogOrderedPass, CatalogOrderedPassSelection,
    CatalogSuppliedInputSelection, CatalogSuppliedInputs, MAX_CATALOG_BATCHES, TransactionBehavior,
    capture_event_time::{self, CatalogAttestedCaptureSelection},
    outbox::load_batch,
    require,
};
use flow_model::{
    identity::is_event_id,
    native_history::{BatchManifest, OutcomeBatch},
    native_selection::CaptureSelectionRequest,
    native_task::valid_digest,
};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};

pub(super) mod packed;
pub(super) mod retention;

pub(super) const SCHEMA: &str = "
CREATE TABLE catalog_capture (
    generation TEXT PRIMARY KEY,
    request BLOB NOT NULL
) STRICT;
CREATE TABLE catalog_capture_binding (
    generation TEXT PRIMARY KEY REFERENCES catalog_capture,
    binding BLOB NOT NULL
) STRICT;
CREATE TABLE catalog_intent (
    generation TEXT PRIMARY KEY REFERENCES catalog_capture_binding,
    candidate BLOB NOT NULL
) STRICT;
CREATE TABLE catalog_completion (
    sequence INTEGER PRIMARY KEY,
    generation TEXT NOT NULL UNIQUE REFERENCES catalog_intent
) STRICT;";

const HEAD: &str = "catalog-v1.json";
const MAX_BYTES: usize = 65_536;
// Trusted, bundled application files have a separate budget from sealed
// data pages and manifests. They are still checked byte-for-byte on reuse.
const MAX_FRONTEND_BYTES: usize = 128 * 1024;
const MAX_PAGES: usize = 16;
const DIR_FLAGS: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC);

/// Retain this request before making the call. An exact retry uses the
/// original generation, predecessor pin and selection, not the served head.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogRequest {
    pub generation: String,
    pub expected: Option<ObjectPin>,
    pub run: String,
    pub assets: Vec<String>,
    pub batches: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observation: Option<CatalogObservation>,
    /// Set by the joined publisher from the authenticated profile bytes.
    /// Omission preserves the retained ordinary request encoding.
    #[doc(hidden)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checked_capture_profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub packed_layout: Option<ObjectPin>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supplied_inputs: Option<CatalogSuppliedInputSelection>,
}

/// One stock source, or the exact ordered pair from one stock catalog.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CatalogObservation {
    Single(CatalogObservationSelection),
    Pair([CatalogObservationSelection; 2]),
}

impl CatalogObservation {
    fn is_valid(&self) -> bool {
        match self {
            Self::Single(selection) => selection.is_valid(),
            Self::Pair([a, b]) => {
                a.is_valid()
                    && b.is_valid()
                    && a.workspace == b.workspace
                    && a.workspace_id == b.workspace_id
                    && a.incarnation == b.incarnation
                    && a.catalog_intent == b.catalog_intent
                    && a.source_intent != b.source_intent
                    && a.source_registration_record_id != b.source_registration_record_id
            }
        }
    }

    fn matches_cut(&self, cut: &Value) -> bool {
        match self {
            Self::Single(selection) => selection.matches_cut(cut),
            Self::Pair([a, b]) => {
                let Some([first, second]) = cut.as_array().map(Vec::as_slice) else {
                    return false;
                };
                a.matches_cut(first)
                    && b.matches_cut(second)
                    && first["as_of_cut"].is_string()
                    && first["as_of_cut"] == second["as_of_cut"]
                    && first["scope"]["source_id"].is_string()
                    && second["scope"]["source_id"].is_string()
                    && first["scope"]["source_id"] != second["scope"]["source_id"]
                    && [first, second].into_iter().all(|cut| {
                        cut["applied_progress"].is_object()
                            && matches!(
                                cut["latest_source_turn"]["status"].as_str(),
                                Some("APPLIED" | "UNCHANGED" | "CLOSED")
                            )
                    })
            }
        }
    }
}

/// Owner-supplied identities for a separately acquired stock observation cut.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogObservationSelection {
    pub workspace: PathBuf,
    pub workspace_id: String,
    pub incarnation: String,
    pub catalog_intent: String,
    pub source_intent: String,
    pub source_registration_record_id: String,
}

impl CatalogObservationSelection {
    fn is_valid(&self) -> bool {
        self.workspace.is_absolute()
            && self.workspace.as_os_str().len() <= 4096
            && is_event_id("workspace", &self.workspace_id)
            && is_event_id("incarnation", &self.incarnation)
            && is_event_id("command", &self.catalog_intent)
            && is_event_id("command", &self.source_intent)
            && self.catalog_intent != self.source_intent
            && self
                .source_registration_record_id
                .strip_prefix("observation:")
                .is_some_and(valid_digest)
    }

    fn matches_cut(&self, cut: &Value) -> bool {
        let scope = &cut["scope"];
        scope["workspace_id"] == self.workspace_id
            && scope["incarnation"] == self.incarnation
            && scope["catalog_intent"] == self.catalog_intent
            && scope["source_intent"] == self.source_intent
            && scope["source_registration_record_id"] == self.source_registration_record_id
    }
}

/// The installed adapter parses the exact owner profile once and supplies
/// its digest together with the native selectors derived from those bytes.
pub struct CatalogCapturePublication<'a> {
    pub profile_digest: &'a str,
    pub window: &'a CatalogCaptureWindowSelection<'a>,
    pub pending: &'a CaptureSelectionRequest<'a>,
    pub delivery: &'a CatalogCrossRunCaptureDeliverySelection<'a>,
}

/// Output of the trusted catalog formatter. The scope owns all disk writes,
/// including the archive manifest copies (which are not supplied by callers).
pub struct CatalogCandidate {
    pub root: Value,
    pub pages: Vec<(String, Vec<u8>)>,
    pub frontend: Option<CatalogFrontend>,
}

/// The trusted publisher's reader (from the optional `rflow-ui` files),
/// shared across generations. Callers supply bytes for only these fixed names.
pub struct CatalogFrontend {
    pub index_html: &'static [u8],
    pub catalog_js: &'static [u8],
    pub source_js: &'static [u8],
    pub catalog_css: &'static [u8],
}

impl CatalogFrontend {
    pub fn files(&self) -> [(&'static str, &'static [u8]); 4] {
        [
            ("index.html", self.index_html),
            ("catalog.js", self.catalog_js),
            ("source.js", self.source_js),
            ("catalog.css", self.catalog_css),
        ]
    }
}

#[derive(Debug)]
pub enum CatalogPublicationError {
    /// This call refused. An earlier call may still have exposed the root.
    Refused(CommandError),
    /// The rename may have occurred. Reopen the original request.
    Unknown(CommandError),
}

impl From<CommandError> for CatalogPublicationError {
    fn from(error: CommandError) -> Self {
        Self::Refused(error)
    }
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
struct Archive {
    batch_id: String,
    source: Deployment,
    manifest: ObjectPin,
    parquet: ObjectPin,
    copy: ObjectPin,
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Capture {
    deployment: Deployment,
    captured_at: u64,
    cut: String,
    coverage: Value,
    archives: Vec<Archive>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    observation: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    packed_layout: Option<ObjectPin>,
    #[cfg(test)]
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    packed_fixture: bool,
}

impl Capture {
    fn verify_observation(&self, request: &CatalogRequest) -> Result<()> {
        require(match (&request.observation, &self.observation) {
            (None, None) => true,
            (Some(selection), Some(cut)) => selection.matches_cut(cut),
            _ => false,
        })
    }
}

#[derive(Serialize, Deserialize)]
struct Candidate {
    root: ObjectPin,
    pages: Vec<ObjectPin>,
}

type Publication = std::result::Result<ObjectPin, CatalogPublicationError>;
type ResumeValidation<'a> = &'a dyn Fn(&SqliteTaskStore) -> Result<()>;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Boundary {
    Captured,
    Intent,
    Renaming,
    Renamed,
    Synced,
    Completed,
}

impl ScopeGuard {
    /// Render one exact accepted, same-run archive selection, or reopen the
    /// already registered generation. The trusted formatter receives the
    /// read cut and exact ACKed manifest bytes, never a store or directory.
    pub fn publish_catalog(
        &mut self,
        request: &CatalogRequest,
        render: impl FnOnce(CatalogAcceptedRun, &[Vec<u8>]) -> Result<CatalogCandidate>,
    ) -> Publication {
        require(request.packed_layout.is_none() || self.opened.format.packed_fixture())?;
        self.catalog(request, render, |_| Ok(()))
    }

    /// Serve the exact ACKed rows from one retained stock pack through the
    /// ordinary managed generation protocol and, when given, the static reader.
    pub fn publish_packed_catalog(
        &mut self,
        request: &CatalogRequest,
        frontend: Option<CatalogFrontend>,
    ) -> Publication {
        require(self.opened.format == SidecarFormat::Managed && request.packed_layout.is_some())?;
        self.catalog(
            request,
            |read, manifests| {
                let layout = request.packed_layout.as_ref().ok_or(CommandError::Format)?;
                let (rows, _) = packed::read_stock_layout(&self.archive, layout, &read.archives)?;
                packed::project(request, read, manifests, rows, frontend)
            },
            |_| Ok(()),
        )
    }

    pub(super) fn catalog(
        &self,
        request: &CatalogRequest,
        render: impl FnOnce(CatalogAcceptedRun, &[Vec<u8>]) -> Result<CatalogCandidate>,
        boundary: impl FnMut(Boundary) -> Result<()>,
    ) -> Publication {
        require(request.checked_capture_profile.is_none() && request.supplied_inputs.is_none())?;
        self.catalog_with(
            request,
            |reader| {
                let run = reader.read_accepted_catalog_run_with_batches(
                    &request.run,
                    &request.assets,
                    &request.batches,
                )?;
                Ok((run, ()))
            },
            |read, (), manifests| render(read, manifests),
            None,
            boundary,
        )
    }

    /// Seal the exact materialization, its supplied-input evidence and its
    /// acknowledged same-run batches from one native snapshot.
    pub fn publish_supplied_inputs_catalog(
        &mut self,
        request: &CatalogRequest,
        render: impl FnOnce(
            CatalogAcceptedRun,
            CatalogSuppliedInputs,
            &[Vec<u8>],
        ) -> Result<CatalogCandidate>,
    ) -> Publication {
        require(self.opened.format == SidecarFormat::Managed)?;
        let selection = request
            .supplied_inputs
            .as_ref()
            .ok_or(CommandError::Format)?;
        let [asset] = request.assets.as_slice() else {
            return Err(CommandError::Format.into());
        };
        self.catalog_with(
            request,
            |reader| {
                reader.read_catalog_export_with_supplied_inputs(
                    &request.run,
                    asset,
                    &selection.materialization,
                    &selection.commit,
                    &request.batches,
                )
            },
            render,
            None,
            |_| Ok(()),
        )
    }

    /// Publish one checked cross-run capture delivery and its same-run
    /// archive selection under the ordinary managed publication protocol.
    pub fn publish_capture_catalog(
        &mut self,
        request: &CatalogRequest,
        selection: CatalogCapturePublication<'_>,
        render: impl FnOnce(CatalogExportCaptureDelivery, &[Vec<u8>]) -> Result<CatalogCandidate>,
    ) -> Publication {
        require(
            self.opened.format == SidecarFormat::Managed
                && request.checked_capture_profile.is_none()
                && request.assets.is_empty()
                && selection.window.deployment == &self.deployment
                && selection
                    .delivery
                    .delivery
                    .confirmed
                    .consumer_invocation
                    .run
                    == request.run,
        )?;
        require(request.packed_layout.is_none())?;
        let request = CatalogRequest {
            checked_capture_profile: Some(selection.profile_digest.into()),
            ..request.clone()
        };
        self.catalog_with(
            &request,
            |reader| {
                let (read, window, confirmation, hold) = reader.read_cross_run_capture_delivery(
                    &request.run,
                    selection.window,
                    selection.pending,
                    selection.delivery,
                    &request.batches,
                )?;
                Ok((read, (window, confirmation, hold)))
            },
            |read, (window, confirmation, hold), manifests| {
                render((read, window, confirmation, hold), manifests)
            },
            None,
            |_| Ok(()),
        )
    }

    /// Publish a passive point for one verified PASS-gated delivery or correction.
    pub fn publish_ordered_pass_catalog(
        &mut self,
        request: &CatalogRequest,
        profile_digest: &str,
        selection: &CatalogOrderedPassSelection<'_>,
        render: impl FnOnce(
            CatalogAcceptedRun,
            CatalogOrderedPass,
            &[Vec<u8>],
        ) -> Result<CatalogCandidate>,
    ) -> Publication {
        require(
            self.opened.format == SidecarFormat::Managed
                && request.checked_capture_profile.is_none()
                && request.assets.is_empty()
                && request.batches.len() == 1
                && selection.delivery.deployment == self.deployment
                && selection.delivery.consumer_invocation.run == request.run,
        )?;
        require(request.packed_layout.is_none())?;
        let request = CatalogRequest {
            checked_capture_profile: Some(profile_digest.into()),
            ..request.clone()
        };
        self.catalog_with(
            &request,
            |reader| reader.read_catalog_ordered_pass(&request.run, &request.batches, selection),
            render,
            None,
            |_| Ok(()),
        )
    }

    /// Seal one owner-attested original and its singleton ACKed batch, with
    /// no delivery, backlog, evaluation commit, or other capture selected.
    pub fn publish_attested_capture_catalog(
        &mut self,
        request: &CatalogRequest,
        profile_digest: &str,
        selection: &CatalogAttestedCaptureSelection,
        render: impl FnOnce(CatalogAcceptedRun, Value, &[Vec<u8>]) -> Result<CatalogCandidate>,
    ) -> Publication {
        self.attested_capture_catalog(request, profile_digest, selection, render, |_| Ok(()))
    }

    pub(super) fn attested_capture_catalog(
        &self,
        request: &CatalogRequest,
        profile_digest: &str,
        selection: &CatalogAttestedCaptureSelection,
        render: impl FnOnce(CatalogAcceptedRun, Value, &[Vec<u8>]) -> Result<CatalogCandidate>,
        boundary: impl FnMut(Boundary) -> Result<()>,
    ) -> Publication {
        let [batch] = request.batches.as_slice() else {
            return Err(CommandError::Format.into());
        };
        require(
            self.opened.format == SidecarFormat::Managed
                && request.run == capture_event_time::RUN
                && request.checked_capture_profile.is_none()
                && request.assets.is_empty()
                && request.observation.is_none()
                && request.packed_layout.is_none()
                && request.supplied_inputs.is_none(),
        )?;
        let request = CatalogRequest {
            checked_capture_profile: Some(profile_digest.into()),
            ..request.clone()
        };
        self.catalog_with(
            &request,
            |reader| reader.read_attested_capture_catalog(selection, batch),
            render,
            Some(&|reader| {
                reader.read_attested_capture_catalog(selection, batch)?;
                Ok(())
            }),
            boundary,
        )
    }

    fn catalog_with<T>(
        &self,
        request: &CatalogRequest,
        read_snapshot: impl FnOnce(&SqliteTaskStore) -> Result<(CatalogAcceptedRun, T)>,
        render: impl FnOnce(CatalogAcceptedRun, T, &[Vec<u8>]) -> Result<CatalogCandidate>,
        before_resume: Option<ResumeValidation<'_>>,
        mut boundary: impl FnMut(Boundary) -> Result<()>,
    ) -> Publication {
        request.validate()?;
        require(request.observation.is_none() || self.opened.format == SidecarFormat::Managed)?;
        require(
            request.packed_layout.is_none()
                || self.opened.format == SidecarFormat::Managed
                || self.opened.format.packed_fixture(),
        )?;
        let reader = self.open_active_native(true)?;
        let mut sidecar = self
            .opened
            .sidecar(OpenFlags::SQLITE_OPEN_READ_WRITE)
            .map_err(CatalogPublicationError::from)?;
        self.verify_authority()?;
        let dst = &self.opened.guard.dir;
        let id = &request.generation;
        let intent = retained_intent(&sidecar, id)?;
        let (capture, candidate, complete, new_intent) =
            if let Some((original, capture, candidate, complete)) = intent {
                require(&original == request)?;
                (capture, candidate, complete, false)
            } else {
                require(!pending(&sidecar)? && head_matches(dst, request.expected.as_ref())?)?;
                require(last_head(&sidecar)? == request.expected)?;
                // A capture-only interruption is not a switch grant. Retain its
                // records and files; a successor capture must pick a fresh ID.
                record(
                    &mut sidecar,
                    "INSERT INTO catalog_capture VALUES (?1, ?2)",
                    id,
                    request,
                )?;
                self.opened.control.sync_all().map_err(io_error)?;
                let (read, selected) = read_snapshot(&reader)?;
                let (archives, manifests) = self.catalog_archives(id, &read.archives)?;
                let layout_batches = request
                    .packed_layout
                    .as_ref()
                    .map(|_| read.archives.clone());
                let deployment = read.deployment.clone();
                let captured_at = read.captured_at;
                let rendered = render(read, selected, &manifests)?;
                let capture = Capture {
                    deployment,
                    captured_at,
                    cut: rendered.root["native"]["read_cut"]
                        .as_str()
                        .ok_or(CommandError::Format)?
                        .into(),
                    coverage: rendered.root["coverage"].clone(),
                    archives,
                    observation: rendered
                        .root
                        .get("observation")
                        .filter(|cut| !cut.is_null())
                        .cloned(),
                    packed_layout: request.packed_layout.clone(),
                    #[cfg(test)]
                    packed_fixture: request.packed_layout.is_some()
                        && self.opened.format.packed_fixture(),
                };
                capture.verify_observation(request)?;
                verify_root(id, &capture, &rendered.root)?;
                record(
                    &mut sidecar,
                    "INSERT INTO catalog_capture_binding VALUES (?1, ?2)",
                    id,
                    &capture,
                )?;
                self.opened.control.sync_all().map_err(io_error)?;
                boundary(Boundary::Captured)?;
                packed::verify_layout(
                    &self.archive,
                    request,
                    &capture,
                    layout_batches.as_deref().unwrap_or_default(),
                    self.opened.format,
                )?;
                let candidate = prepare(dst, id, rendered, &capture, &manifests)?;
                self.open_active_native(true)?;
                require(head_matches(dst, request.expected.as_ref())?)?;
                record(
                    &mut sidecar,
                    "INSERT INTO catalog_intent VALUES (?1, ?2)",
                    id,
                    &candidate,
                )?;
                (capture, candidate, false, true)
            };
        // Includes reopening an intent whose SQLite/directory ACK was lost.
        // Do not touch the serving head until the control dir is durable.
        self.opened.control.sync_all().map_err(io_error)?;
        if new_intent {
            boundary(Boundary::Intent)?;
        } else if let Some(reverify) = before_resume
            && !complete
            && !head_matches(dst, Some(&candidate.root))?
        {
            // A retained intent can still become visible. Reopen any external
            // evidence required for its head switch without rendering again.
            reverify(&reader)?;
        }

        let batches = request
            .batches
            .iter()
            .map(|id| reader.history_batch(id)?.ok_or(CommandError::Format))
            .collect::<Result<Vec<_>>>()?;
        let (archives, _) = self.catalog_archives(id, &batches)?;
        require(capture.deployment == reader.deployment && capture.archives == archives)?;
        let generation = verify_candidate(dst, id, &capture, &candidate)?;
        // Hash and decode packed files while the scope is held, before
        // taking the native writer. The proof keeps both verified files open.
        let packed_proof = packed::verify_layout(
            &self.archive,
            request,
            &capture,
            &batches,
            self.opened.format,
        )?;
        if complete {
            return Ok(candidate.root);
        }
        require(last_head(&sidecar)? == request.expected)?;
        let mut writer = self.open_active_native(false)?;
        let mut visible = false;
        let switched = writer.write(|tx, deployment| {
            self.verify_authority()?;
            let already_visible = head_matches(dst, Some(&candidate.root))?;
            if !already_visible {
                require(head_matches(dst, request.expected.as_ref())?)?;
                boundary(Boundary::Renaming)?;
            }
            if let Some(proof) = &packed_proof {
                for batch in &batches {
                    require(
                        load_batch(tx, &deployment.namespace, &batch.batch_id)?.as_ref()
                            == Some(batch),
                    )?;
                }
                // Check the opened files and their archive names after the
                // last pre-rename boundary, without reading their contents.
                proof.revalidate(&self.archive)?;
            }
            if already_visible {
                visible = true;
                return Ok(());
            }
            stage_and_rename(dst, &generation)?;
            visible = true;
            boundary(Boundary::Renamed)
        });
        if let Err(error) = switched {
            return Err(if visible {
                CatalogPublicationError::Unknown(error)
            } else {
                error.into()
            });
        }
        // Once the candidate has been observed at the head, neither a sync
        // failure nor a completion failure can establish nonpublication.
        (|| {
            dst.sync_all()?;
            boundary(Boundary::Synced)?;
            writer.write(|_, _| {
                self.verify_authority()?;
                require(head_matches(dst, Some(&candidate.root))?)?;
                let tx = sidecar.transaction_with_behavior(TransactionBehavior::Immediate)?;
                tx.execute(
                    "INSERT INTO catalog_completion (generation) VALUES (?1)",
                    [id],
                )?;
                tx.commit()?;
                Ok(())
            })?;
            self.opened.control.sync_all()?;
            boundary(Boundary::Completed)?;
            Ok(())
        })()
        .map_err(CatalogPublicationError::Unknown)?;
        Ok(candidate.root)
    }

    fn catalog_archives(
        &self,
        generation: &str,
        batches: &[OutcomeBatch],
    ) -> Result<(Vec<Archive>, Vec<Vec<u8>>)> {
        batches
            .iter()
            .map(|batch| catalog_archive(&self.archive, generation, batch))
            .collect()
    }
}

fn catalog_archive(
    archive: &HistoryArchive,
    generation: &str,
    batch: &OutcomeBatch,
) -> Result<(Archive, Vec<u8>)> {
    let bytes = archive.read_acknowledged_manifest(batch)?;
    Ok((archive_record(generation, batch, &bytes)?, bytes))
}

fn archive_record(generation: &str, batch: &OutcomeBatch, bytes: &[u8]) -> Result<Archive> {
    let manifest = batch.manifest.clone().ok_or(CommandError::Format)?;
    let parquet = BatchManifest::decode_pinned(&manifest, bytes)
        .filter(|proof| proof.matches(batch))
        .ok_or(CommandError::Format)?
        .parquet;
    let path = member_path(generation, "manifests", &manifest.sha256)?;
    Ok(Archive {
        batch_id: batch.batch_id.clone(),
        source: batch.source.clone(),
        copy: pin(path, bytes),
        manifest,
        parquet,
    })
}

impl CatalogRequest {
    fn validate(&self) -> Result<()> {
        require(
            valid_generation(&self.generation)
                && valid_key(&self.run)
                && self.assets.len() <= 4
                && self
                    .assets
                    .iter()
                    .all(|asset| super::super::local_preview::valid_preview_asset_key(asset))
                && self.assets.windows(2).all(|p| p[0] < p[1])
                && !self.batches.is_empty()
                && self.batches.len() <= MAX_CATALOG_BATCHES
                && self.batches.iter().all(|id| valid_digest(id))
                && self.batches.windows(2).all(|p| p[0] < p[1]),
        )?;
        if let Some(pin) = &self.expected {
            require(root_generation(pin)? != self.generation)?;
        }
        if let Some(profile) = &self.checked_capture_profile {
            require(valid_digest(profile) && self.assets.is_empty())?;
        }
        if let Some(selection) = &self.observation {
            require(self.checked_capture_profile.is_none() && selection.is_valid())?;
        }
        if let Some(layout) = &self.packed_layout {
            require(
                (2..=crate::native_history::MAX_PACK_BATCHES).contains(&self.batches.len())
                    && self.assets.is_empty()
                    && self.observation.is_none()
                    && self.checked_capture_profile.is_none()
                    && crate::native_history::compaction::valid_layout_pin(layout),
            )?;
        }
        if let Some(selection) = &self.supplied_inputs {
            require(
                self.run == crate::native_task::preview_materialization::RUN
                    && self.assets.len() == 1
                    && self.observation.is_none()
                    && self.checked_capture_profile.is_none()
                    && self.packed_layout.is_none()
                    && selection.is_valid(),
            )?;
        }
        Ok(())
    }
}

fn root_generation(pin: &ObjectPin) -> Result<&str> {
    let generation = pin
        .path
        .strip_prefix("generations/")
        .and_then(|suffix| suffix.strip_suffix("/root.json"))
        .ok_or(CommandError::Format)?;
    require(valid_generation(generation) && valid_pin(pin))?;
    Ok(generation)
}

fn valid_generation(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 48
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn valid_pin(pin: &ObjectPin) -> bool {
    valid_digest(&pin.sha256) && (1..=MAX_BYTES as u64).contains(&pin.size)
}

fn pin(path: String, bytes: &[u8]) -> ObjectPin {
    ObjectPin {
        path,
        sha256: blob_digest(bytes),
        size: bytes.len() as u64,
    }
}

fn root_path(id: &str) -> String {
    format!("generations/{id}/root.json")
}

fn member_path(id: &str, dir: &str, digest: &str) -> Result<String> {
    require(valid_digest(digest))?;
    Ok(format!(
        "generations/{id}/{dir}/{}.json",
        &digest["sha256:".len()..]
    ))
}

fn record(conn: &mut Connection, sql: &str, id: &str, data: &impl Serialize) -> Result<()> {
    let raw = serde_json::to_vec(data).map_err(|_| CommandError::Format)?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute(sql, params![id, raw])?;
    tx.commit()?;
    Ok(())
}

fn decode<T: DeserializeOwned>(raw: &[u8]) -> Result<T> {
    serde_json::from_slice(raw).map_err(|_| CommandError::Format)
}

type Intent = (CatalogRequest, Capture, Candidate, bool);

fn retained_intent(conn: &Connection, id: &str) -> Result<Option<Intent>> {
    conn.query_row(
        "SELECT request, binding, candidate, c.generation IS NOT NULL
         FROM catalog_intent AS i
         JOIN catalog_capture USING (generation)
         JOIN catalog_capture_binding USING (generation)
         LEFT JOIN catalog_completion AS c USING (generation)
         WHERE i.generation = ?1",
        [id],
        |row| {
            Ok((
                row.get::<_, Vec<u8>>(0)?,
                row.get::<_, Vec<u8>>(1)?,
                row.get::<_, Vec<u8>>(2)?,
                row.get::<_, bool>(3)?,
            ))
        },
    )
    .optional()?
    .map(|(r, b, i, c)| {
        let request = decode(&r)?;
        let capture: Capture = decode(&b)?;
        capture.verify_observation(&request)?;
        Ok((request, capture, decode(&i)?, c))
    })
    .transpose()
}

fn pending(conn: &Connection) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM catalog_intent AS i
         LEFT JOIN catalog_completion AS c USING (generation) WHERE c.generation IS NULL)",
        [],
        |row| row.get(0),
    )?)
}

fn last_head(conn: &Connection) -> Result<Option<ObjectPin>> {
    // Read the completion key before opening its intent. A malformed latest
    // join is a refusal, not evidence that the older completion is current.
    let last: Option<String> = conn
        .query_row(
            "SELECT generation FROM catalog_completion ORDER BY sequence DESC LIMIT 1",
            [],
            |row| row.get(0),
        )
        .optional()?;
    last.map(|id| completed_intent(conn, &id).map(|(_, _, candidate, _)| candidate.root))
        .transpose()
}

fn completed_intent(facts: &Connection, id: &str) -> Result<Intent> {
    let intent = retained_intent(facts, id)?.ok_or(CommandError::Format)?;
    require(intent.3 && intent.0.generation == id && root_generation(&intent.2.root)? == id)?;
    intent.0.validate()?;
    Ok(intent)
}

// Fixture-only restore preflight. Do not derive the predecessor from an
// unregistered root, or abandon a registered but unresolved switch.
#[cfg(test)]
impl ScopeGuard {
    pub(super) fn check_restore_catalog(
        &self,
        native: &SqliteTaskStore,
        copy: &SqliteTaskStore,
    ) -> Result<Option<ObjectPin>> {
        let snapshot = copy.conn.unchecked_transaction()?;
        self.check_restore_catalog_in(native, &snapshot)
    }

    pub(super) fn check_restore_catalog_in(
        &self,
        native: &SqliteTaskStore,
        target: &Connection,
    ) -> Result<Option<ObjectPin>> {
        self.verify()?;
        let conn = self.opened.sidecar(OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        self.opened.verify_enrollment(&conn, &self.binding)?;
        let dst = &self.opened.guard.dir;
        let head = last_head(&conn)?;
        require(!pending(&conn)? && head_matches(dst, head.as_ref())?)?;
        let mut statement =
            conn.prepare("SELECT generation FROM catalog_completion ORDER BY sequence LIMIT 17")?;
        let mut rows = statement.query([])?;
        let mut remaining = 16;
        let mut predecessor = None;
        while let Some(row) = rows.next()? {
            require(remaining > 0)?;
            remaining -= 1;
            let id: String = row.get(0)?;
            let (request, capture, candidate, complete) =
                retained_intent(&conn, &id)?.ok_or(CommandError::Format)?;
            require(
                complete
                    && request.generation == id
                    && request.expected == predecessor
                    && request.checked_capture_profile.is_none()
                    && request.supplied_inputs.is_none()
                    && request.observation.is_none()
                    && request.packed_layout.is_none()
                    && capture.packed_layout.is_none()
                    && capture.deployment == native.deployment,
            )?;
            request.validate()?;
            verify_candidate(dst, &id, &capture, &candidate)?;
            let batches = request
                .batches
                .iter()
                .map(|batch| {
                    let namespace = &native.deployment.namespace;
                    let original =
                        load_batch(&native.conn, namespace, batch)?.ok_or(CommandError::Format)?;
                    require(load_batch(target, namespace, batch)?.as_ref() == Some(&original))?;
                    Ok(original)
                })
                .collect::<Result<Vec<_>>>()?;
            require(self.catalog_archives(&id, &batches)?.0 == capture.archives)?;
            predecessor = Some(candidate.root);
        }
        require(predecessor == head && head_matches(dst, head.as_ref())?)?;
        self.verify()?;
        Ok(head)
    }
}

fn open_subdir(parent: &File, name: &str) -> Result<File> {
    let dir = fs::openat(parent, name, DIR_FLAGS, Mode::empty())
        .map_err(io_error)?
        .into();
    dir_stat(&dir)?;
    Ok(dir)
}

fn make_subdir(parent: &File, name: &str, existing_ok: bool) -> Result<File> {
    match fs::mkdirat(parent, name, Mode::from_bits_truncate(0o755)) {
        Ok(()) => (),
        Err(Errno::EXIST) if existing_ok => (),
        Err(err) => return Err(io_error(err)),
    }
    open_subdir(parent, name)
}

fn read_bytes(dir: &File, name: &str) -> Result<Option<Vec<u8>>> {
    read_bounded_file(dir, name, MAX_BYTES)
}

fn read_bounded_file(dir: &File, name: &str, max_bytes: usize) -> Result<Option<Vec<u8>>> {
    let file = match fs::openat(dir, name, FILE_FLAGS | OFlags::RDONLY, Mode::empty()) {
        Ok(fd) => File::from(fd),
        Err(Errno::NOENT) if absent(dir, name)? => return Ok(None),
        Err(err) => return Err(io_error(err)),
    };
    let stat = fs::fstat(&file).map_err(io_error)?;
    // Sealed and served roots can legitimately have several hard links.
    require(
        FileType::from_raw_mode(stat.st_mode) == FileType::RegularFile
            && stat.st_uid == rustix::process::geteuid().as_raw()
            && stat.st_mode & 0o022 == 0
            && (1..=max_bytes as i64).contains(&stat.st_size),
    )?;
    let mut bytes = Vec::new();
    file.take(max_bytes as u64 + 1).read_to_end(&mut bytes)?;
    require(bytes.len() == stat.st_size as usize)?;
    Ok(Some(bytes))
}

fn read_pin(dir: &File, name: &str, expected: &ObjectPin) -> Result<Vec<u8>> {
    let bytes = read_bytes(dir, name)?.ok_or(CommandError::Format)?;
    require(pin(expected.path.clone(), &bytes) == *expected)?;
    Ok(bytes)
}

fn head_matches(dir: &File, expected: Option<&ObjectPin>) -> Result<bool> {
    Ok(match (read_bytes(dir, HEAD)?, expected) {
        (None, None) => true,
        (Some(bytes), Some(expected)) => pin(expected.path.clone(), &bytes) == *expected,
        _ => false,
    })
}

fn file_name(path: &str) -> Result<&str> {
    path.rsplit_once('/')
        .map(|(_, name)| name)
        .ok_or(CommandError::Format)
}

fn write_file(dir: &File, name: &str, bytes: &[u8]) -> Result<()> {
    let mut file = File::from(
        fs::openat(
            dir,
            name,
            FILE_FLAGS | OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL,
            Mode::from_bits_truncate(0o644),
        )
        .map_err(io_error)?,
    );
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(())
}

fn verify_root(id: &str, capture: &Capture, root: &Value) -> Result<()> {
    let layout = capture.packed_layout.as_ref();
    let format = "rustflow.static-catalog/1";
    #[cfg(test)]
    let format = if capture.packed_fixture {
        packed::ROOT_FORMAT
    } else {
        format
    };
    require(match layout {
        Some(pin) => root.get("packed_layout") == Some(&json!(pin)),
        None => root.get("packed_layout").is_none(),
    })?;
    require(
        root["format"] == format
            && root["mode"] == "export"
            && root["generation"] == id
            && root["native"]
                == json!({"workspace": capture.deployment.namespace,
            "incarnation":capture.deployment.incarnation, "read_cut":capture.cut,
            "cut_kind":"selected-native-sha256"})
            && valid_digest(&format!("sha256:{}", capture.cut))
            && root["freshness"]["captured_at"] == capture.captured_at
            && root["coverage"] == capture.coverage
            && root["coverage"]["archive"] == "partial"
            && root["coverage"]["archive_watermark"].is_null()
            && root.get("observation") == Some(&json!(capture.observation))
            && (capture.observation.is_none()
                || (root["coverage"]["observed"] == "partial"
                    && root["coverage"]["observed_watermark"].is_null()
                    && root["indexes"]["observed"].is_array()
                    && (root["observation"].is_array()
                        || !root["observation"]["applied_progress"].is_null()
                        || root["indexes"]["observed"] == json!([]))))
            && root["archives"]
                == json!(capture.archives.iter().map(|a| json!({
            "path":a.copy.path, "sha256":a.copy.sha256.strip_prefix("sha256:"), "size":a.copy.size
        })).collect::<Vec<_>>()),
    )
}

fn prepare(
    dst: &File,
    id: &str,
    rendered: CatalogCandidate,
    capture: &Capture,
    manifests: &[Vec<u8>],
) -> Result<Candidate> {
    require(rendered.pages.len() <= MAX_PAGES)?;
    let root = serde_json::to_vec(&rendered.root).map_err(|_| CommandError::Format)?;
    require(root.len() <= MAX_BYTES)?;
    let generations = make_subdir(dst, "generations", true)?;
    let generation = make_subdir(&generations, id, false)?;
    let pages = make_subdir(&generation, "pages", false)?;
    let copies = make_subdir(&generation, "manifests", false)?;
    let mut pins = Vec::new();
    for (path, bytes) in rendered.pages {
        let pin = pin(path, &bytes);
        require(valid_pin(&pin) && pin.path == member_path(id, "pages", &pin.sha256)?)?;
        write_file(&pages, file_name(&pin.path)?, &bytes)?;
        pins.push(pin);
    }
    for (archive, bytes) in capture.archives.iter().zip(manifests) {
        write_file(&copies, file_name(&archive.copy.path)?, bytes)?;
    }
    if let Some(frontend) = rendered.frontend {
        for (name, bytes) in frontend.files() {
            require(!bytes.is_empty() && bytes.len() <= MAX_FRONTEND_BYTES)?;
            if let Some(existing) = read_bounded_file(dst, name, MAX_FRONTEND_BYTES)? {
                require(existing == bytes)?;
            } else {
                // Sync a private file before making its fixed name visible.
                // A stopped publisher cannot leave a partial shared asset.
                let stage = format!(".{name}.tmp");
                write_file(&generation, &stage, bytes)?;
                fs::linkat(&generation, &stage, dst, name, AtFlags::empty()).map_err(io_error)?;
                fs::unlinkat(&generation, &stage, AtFlags::empty()).map_err(io_error)?;
            }
        }
    }
    write_file(&generation, "root.json", &root)?;
    for dir in [&pages, &copies, &generation, &generations, dst] {
        dir.sync_all()?;
    }
    let candidate = Candidate {
        root: pin(root_path(id), &root),
        pages: pins,
    };
    verify_candidate(dst, id, capture, &candidate)?;
    Ok(candidate)
}

fn verify_candidate(
    dst: &File,
    id: &str,
    capture: &Capture,
    candidate: &Candidate,
) -> Result<File> {
    require(
        candidate.root.path == root_path(id)
            && valid_pin(&candidate.root)
            && candidate.pages.len() <= MAX_PAGES,
    )?;
    let generation = open_subdir(&open_subdir(dst, "generations")?, id)?;
    let root = read_pin(&generation, "root.json", &candidate.root)?;
    verify_root(id, capture, &decode(&root)?)?;
    let pages = open_subdir(&generation, "pages")?;
    for pin in &candidate.pages {
        require(valid_pin(pin) && pin.path == member_path(id, "pages", &pin.sha256)?)?;
        read_pin(&pages, file_name(&pin.path)?, pin)?;
    }
    let copies = open_subdir(&generation, "manifests")?;
    for archive in &capture.archives {
        require(
            valid_pin(&archive.copy)
                && archive.copy.path == member_path(id, "manifests", &archive.copy.sha256)?,
        )?;
        read_pin(&copies, file_name(&archive.copy.path)?, &archive.copy)?;
    }
    Ok(generation)
}

fn stage_and_rename(dst: &File, generation: &File) -> Result<()> {
    let mut nonce = [0; 16];
    File::open("/dev/urandom")?.read_exact(&mut nonce)?;
    let stage = format!(
        ".rustflow-catalog-{}.tmp",
        flow_model::identity::hex(&nonce)
    );
    fs::linkat(generation, "root.json", dst, &stage, AtFlags::empty()).map_err(io_error)?;
    fs::renameat(dst, stage, dst, HEAD).map_err(io_error)?;
    Ok(())
}
