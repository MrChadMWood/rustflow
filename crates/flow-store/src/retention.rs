//! Finite exact-cut root proof. No payload is removed by this module.
use super::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "id",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum RetentionRoot {
    Blob(String),
    Acceptance(String),
    Candidate(String),
    Workflow(String),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PinState {
    pub root: RetentionRoot,
    pub pinned: bool,
}

/// Invocation-local closure proofs, never stored or shared across read cuts.
/// Only completed native proofs enter this table. Equal results from different
/// producers remain distinct, and every use checks the producer's birth cut.
pub(super) struct ResultRoots<'a> {
    operation: &'a read_operation::Operation,
    connection: &'a Connection,
    profile: &'a OperationalProfile,
    changes: u64,
    proofs:
        std::collections::BTreeMap<String, std::collections::BTreeMap<String, (i64, Vec<String>)>>,
    count: usize,
    bytes: usize,
}
impl<'a> ResultRoots<'a> {
    fn new(
        operation: &'a read_operation::Operation,
        connection: &'a Connection,
        profile: &'a OperationalProfile,
    ) -> Self {
        Self {
            operation,
            connection,
            profile,
            changes: connection.total_changes(),
            proofs: std::collections::BTreeMap::new(),
            count: 0,
            bytes: 0,
        }
    }
    fn check(&self, c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
        self.operation.check(c)?;
        if !std::ptr::eq(self.connection, c)
            || !std::ptr::eq(self.profile, p)
            || c.total_changes() != self.changes
        {
            return Err(Error("RETENTION_CUT_CHANGED"));
        }
        Ok(())
    }
}

/// Known root inventories stream one bounded identity at a time. SQL
/// work and native proofs share the enclosing read_operation meter; this helper
/// never starts a new operation or treats an incomplete scan as complete.
pub(super) fn visit_ids(
    c: &Connection,
    p: &OperationalProfile,
    sql: &str,
    cut: i64,
    mut visit: impl FnMut(&str) -> Result<(), Error>,
) -> Result<(), Error> {
    let mut after = String::new();
    let mut count = 0usize;
    let mut query = c.prepare(sql).map_err(db_error)?;
    let cap = i64::try_from(p.query_rows)
        .map_err(|_| Error("RESOURCE_LIMIT"))?
        .checked_add(1)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let mut rows = query.query(params!["", cut, cap]).map_err(db_error)?;
    while let Some(row) = rows.next().map_err(db_error)? {
        read_operation::step(c, 1)?;
        let value = row.get_ref(0).map_err(db_error)?;
        let text = value.as_str().map_err(|_| Error("CORRUPT_STORE"))?;
        if text.len() > 256 {
            return Err(Error("CORRUPT_STORE"));
        }
        read_operation::native_owned_memory(c, 256 + text.len() * 4)?;
        let id = text.to_owned();
        count = count.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        if count > p.query_rows || id <= after {
            return Err(Error("RESOURCE_LIMIT"));
        }
        visit(&id)?;
        after = id;
    }
    Ok(())
}

pub(super) fn result_blob(
    roots: &mut ResultRoots<'_>,
    c: &Connection,
    p: &OperationalProfile,
    cut: i64,
    id: &str,
    producer: &str,
    visit: &mut impl FnMut(&str) -> Result<(), Error>,
) -> Result<(), Error> {
    result_closure(roots, c, p, cut, ResultOrigin { id, producer }, 0, visit)
}

/// Native collection/family proofs are not scalar Result edges. In particular,
/// an empty keyed family must not be mistaken for an empty supported closure.
pub(super) fn retained_outputs(receipt: &Value) -> Result<&serde_json::Map<String, Value>, Error> {
    if receipt.get("kind").is_some() {
        return Err(Error("UNSUPPORTED_RETENTION_ROOT"));
    }
    receipt["outputs"]
        .as_object()
        .ok_or(Error("UNSUPPORTED_RETENTION_ROOT"))
}

pub(super) fn input_reference(input: &Value) -> Result<(&str, &str), Error> {
    if input.get("kind").is_some() {
        return Err(Error("UNSUPPORTED_RETENTION_ROOT"));
    }
    Ok((
        input["result_id"]
            .as_str()
            .ok_or(Error("UNSUPPORTED_RETENTION_ROOT"))?,
        input["producer_command_id"]
            .as_str()
            .ok_or(Error("UNSUPPORTED_RETENTION_ROOT"))?,
    ))
}

struct ResultOrigin<'a> {
    id: &'a str,
    producer: &'a str,
}

fn result_closure(
    roots: &mut ResultRoots<'_>,
    c: &Connection,
    p: &OperationalProfile,
    cut: i64,
    origin: ResultOrigin<'_>,
    depth: usize,
    visit: &mut dyn FnMut(&str) -> Result<(), Error>,
) -> Result<(), Error> {
    let ResultOrigin { id, producer } = origin;
    roots.check(c, p)?;
    if depth >= p.limits.depth {
        return Err(Error("RESOURCE_LIMIT"));
    }
    // Like native memo_prepared, a bounded invocation-local proof lookup costs
    // one work unit. Borrowed keys avoid constructing a candidate tuple/tree.
    // A miss still pays the full closure reservation and every native reader.
    read_operation::step(c, 1)?;
    flow_model::asset::content_ref(id, "result")?;
    valid_intent(producer)?;
    if let Some((sequence, blobs)) = roots.proofs.get(producer).and_then(|values| values.get(id)) {
        if *sequence > cut {
            return Err(Error("CONTEXT_NOT_AT_CUT"));
        }
        for digest in blobs {
            read_operation::step(c, 1)?;
            visit(digest)?;
        }
        return Ok(());
    }
    read_operation::step(c, 1024)?;
    // Reserve the complete maximum retained list and map entry before growth;
    // reservations include in-progress recursive proofs as well as completed ones.
    let added = p
        .query_rows
        .checked_mul(256 + std::mem::size_of::<String>())
        .and_then(|n| n.checked_add(1024))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    roots.bytes = roots
        .bytes
        .checked_add(added)
        .filter(|n| *n <= p.limits.bytes)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    read_operation::native_owned_memory(c, added)?;
    let completion = task_completions::read(c, p, producer)?.ok_or(Error("CORRUPT_STORE"))?;
    let sequence = completion["committed_sequence"]
        .as_str()
        .and_then(|s| s.parse::<i64>().ok())
        .filter(|n| *n > 0 && *n <= cut)
        .ok_or(Error("CONTEXT_NOT_AT_CUT"))?;
    let record = retained_outputs(&completion)?
        .values()
        .find(|slot| slot["presence"] == "PRESENT" && slot["result"]["record_id"] == id)
        .map(|slot| &slot["result"])
        .ok_or(Error("CORRUPT_STORE"))?;
    let mut blobs = Vec::with_capacity(p.query_rows);
    let mut retain = |digest: &str| -> Result<(), Error> {
        if !blobs.iter().any(|prior| prior == digest) {
            if blobs.len() >= p.query_rows || digest.len() > 256 {
                return Err(Error("RESOURCE_LIMIT"));
            }
            read_operation::step(c, 256)?;
            blobs.push(digest.to_owned());
        }
        Ok(())
    };
    match record["payload"]["codec"].as_str() {
        Some("file") => {
            // The exact producer's native completion already proved this slot's
            // stage, availability fact and registered Result. Retention adds
            // current availability/path identity, not a second historical read.
            let digest = record["payload"]["blob_digest"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            let state = retention_state::blob(c, p, digest, publication::cut(c)?)?
                .ok_or(Error("CONTENT_ROOT_UNAVAILABLE"))?;
            if state.availability != retention_state::BlobAvailability::AvailableVerified {
                return Err(Error("CONTENT_ROOT_UNAVAILABLE"));
            }
            let root = read_operation::operation_root(c)?;
            let file = root
                .open_file(&artifacts::object_name(digest)?, false, false)?
                .ok_or(Error("CONTENT_ROOT_UNAVAILABLE"))?;
            let observed = retention_state::FileIdentity::observe(&file)?;
            if root.copied_payload(&artifacts::object_name(digest)?, digest, state.file.bytes)? {
                // A copied inactive payload has a new inode. The historical
                // opener verifies manifest bytes before this inventory, then
                // binds every native digest/length to that same manifest before
                // exposing a Snapshot or publishing a restore. Original file
                // identity remains testimony, not the copy's installation stamp.
                // Recheck the inactive layout: a live metadata pair cannot use
                // this representation, even if a historical file is substituted.
                root.historical_sqlite_path()?;
                if observed.bytes != state.file.bytes {
                    return Err(Error("CORRUPT_STORE"));
                }
            } else if observed != state.file {
                return Err(Error("ARTIFACT_INSTALL_REPLACED"));
            }
            retain(
                record["payload"]["blob_digest"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
            )?;
        }
        Some("json") => (),
        _ => return Err(Error("UNSUPPORTED_RETENTION_ROOT")),
    }
    // Result identity alone cannot select provenance: equal results may have
    // different producers/inputs. Follow the exact authenticated producer.
    let admission = runtime_admissions::load(c, p, producer)?.ok_or(Error("CORRUPT_STORE"))?;
    let inputs = admission["context"]["input_provenance"]
        .as_object()
        .ok_or(Error("UNSUPPORTED_RETENTION_ROOT"))?;
    for input in inputs.values() {
        let (id, producer) = input_reference(input)?;
        result_closure(
            roots,
            c,
            p,
            sequence - 1,
            ResultOrigin { id, producer },
            depth + 1,
            &mut retain,
        )?;
    }
    if roots.count >= p.query_rows {
        return Err(Error("RESOURCE_LIMIT"));
    }
    for digest in &blobs {
        visit(digest)?;
    }
    roots
        .proofs
        .entry(producer.to_owned())
        .or_default()
        .insert(id.to_owned(), (sequence, blobs));
    roots.count += 1;
    Ok(())
}

pub(super) fn visit_root(
    roots: &mut ResultRoots<'_>,
    c: &Connection,
    p: &OperationalProfile,
    cut: i64,
    root: &RetentionRoot,
    visit: &mut impl FnMut(&str) -> Result<(), Error>,
) -> Result<(), Error> {
    match root {
        RetentionRoot::Blob(digest) => {
            let state =
                retention_state::blob(c, p, digest, cut)?.ok_or(Error("ARTIFACT_UNREGISTERED"))?;
            if state.availability != retention_state::BlobAvailability::AvailableVerified {
                return Err(Error("ARTIFACT_UNAVAILABLE"));
            }
            visit(digest)
        }
        RetentionRoot::Acceptance(id) => {
            publication::visit_retained_results(c, p, cut, Some((id, true)), &mut |id, producer| {
                result_blob(roots, c, p, cut, id, producer, visit)
            })
        }
        RetentionRoot::Candidate(id) => publication::visit_retained_results(
            c,
            p,
            cut,
            Some((id, false)),
            &mut |id, producer| result_blob(roots, c, p, cut, id, producer, visit),
        ),
        RetentionRoot::Workflow(id) => {
            workflows::visit_retained_blobs(roots, c, p, cut, id, true, visit)
        }
    }
}

pub(super) fn validate_saved_plan_roots(
    operation: &read_operation::Operation,
    c: &Connection,
    p: &OperationalProfile,
    cut: i64,
    plan: &Value,
) -> Result<(), Error> {
    let mut roots = ResultRoots::new(operation, c, p);
    saved_plans::visit_plan_roots(c, plan, &mut |root| {
        visit_root(&mut roots, c, p, cut, &root, &mut |_| Ok(()))
    })
}

pub(super) fn pin_key(root: &RetentionRoot, p: &OperationalProfile) -> Result<String, Error> {
    match root {
        RetentionRoot::Blob(id) => {
            artifacts::object_name(id)?;
        }
        RetentionRoot::Acceptance(id) if identity::is_event_id("acceptance", id) => (),
        RetentionRoot::Acceptance(_) => return Err(Error("INVALID_RETENTION_ROOT")),
        RetentionRoot::Candidate(id) => flow_model::asset::content_ref(id, "candidate")?,
        RetentionRoot::Workflow(id) => valid_intent(id)?,
    }
    Ok(identity::blob_digest(&canonical(
        &serde_json::to_value(root).map_err(|_| Error("ENCODE_FAILED"))?,
        p,
    )?))
}

/// Successful return certifies this complete selected native root set. Callers
/// must discard the answer on any error, including RESOURCE_LIMIT (UNKNOWN).
pub(super) fn protected(
    operation: &read_operation::Operation,
    c: &Connection,
    p: &OperationalProfile,
    cut: i64,
    digest: &str,
) -> Result<Vec<String>, Error> {
    protected_inner(operation, c, p, cut, digest, true)
}

/// Backup's ordinary native phase only. This does not establish root absence:
/// the collector must still authenticate the entire observation journal and
/// refuse every erased capture before it can seal the final copied cut.
pub(super) fn backup_native_protected(
    operation: &read_operation::Operation,
    c: &Connection,
    p: &OperationalProfile,
    cut: i64,
    digest: &str,
) -> Result<Vec<String>, Error> {
    protected_inner(operation, c, p, cut, digest, false)
}

type RetainedBlobVisitor<'a> = dyn FnMut(&str) -> Result<(), Error> + 'a;
type RetentionSource<'a> = dyn FnMut(&mut RetainedBlobVisitor<'_>) -> Result<(), Error> + 'a;

fn protected_inner(
    operation: &read_operation::Operation,
    c: &Connection,
    p: &OperationalProfile,
    cut: i64,
    digest: &str,
    observations: bool,
) -> Result<Vec<String>, Error> {
    // An unrecognized retention fact or index may represent a root this reader
    // cannot prove. Never turn an incomplete inventory into proof of absence.
    // Restrict both inventories to the selected cut, including on old readers.
    let unknown: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM facts WHERE sequence<=?1 AND kind GLOB 'RETENTION_*' AND kind NOT IN ('RETENTION_BLOB_STATE','RETENTION_PIN_STATE')) OR EXISTS(SELECT 1 FROM read_projection_versions WHERE valid_from<=?1 AND projection_name GLOB 'retention*' AND (projection_name!='retention-v1' OR projection_version NOT IN ('RETENTION_BLOB_STATE','RETENTION_PIN_STATE')))",
        [cut], |r| r.get(0),
    ).map_err(db_error)?;
    if unknown {
        return Err(Error("UNSUPPORTED_RETENTION_ROOT"));
    }
    let mut roots = ResultRoots::new(operation, c, p);
    let mut reasons = Vec::new();
    let mut selected =
        |reason: &'static str, action: &mut RetentionSource<'_>| -> Result<(), Error> {
            let mut found = false;
            action(&mut |blob| {
                if blob == digest {
                    found = true;
                }
                Ok(())
            })?;
            if found && !reasons.iter().any(|r| r == reason) {
                read_operation::native_owned_memory(c, 256 + reason.len() * 4)?;
                reasons.push(reason.to_owned());
            }
            Ok(())
        };
    let mut accepted = None;
    selected("CURRENT_ACCEPTANCE", &mut |visitor| {
        accepted = Some(publication::visit_current_retained_results(
            c,
            p,
            cut,
            &mut |id, producer| {
                result_blob(&mut roots, c, p, cut, id, producer, &mut |blob| {
                    visitor(blob)
                })
            },
        )?);
        Ok(())
    })?;
    // Unaccepted candidates remain explicit native proposal roots. Accepted old
    // revisions are retained only through pins/current head, not history alone.
    selected("PENDING_CANDIDATE", &mut |visitor| {
        publication::visit_pending_retained_results(
            accepted.as_ref().ok_or(Error("CORRUPT_STORE"))?,
            &mut |id, producer| {
                result_blob(&mut roots, c, p, cut, id, producer, &mut |blob| {
                    visitor(blob)
                })
            },
        )
    })?;
    selected("OPERATOR_PIN", &mut |visitor| {
        visit_ids(
            c,
            p,
            "SELECT id FROM (SELECT entity_id AS id FROM facts WHERE kind='RETENTION_PIN_STATE' AND sequence<=?2 UNION SELECT entity_key AS id FROM read_projection_versions WHERE projection_name='retention-v1' AND projection_version='RETENTION_PIN_STATE' AND valid_from<=?2) WHERE id>=?1 ORDER BY id LIMIT ?3",
            cut,
            |key| {
                let body = retention_state::load(c, p, retention_state::PIN, key, cut)?
                    .ok_or(Error("CORRUPT_STORE"))?;
                read_operation::copy_value(c, p, &body["value"], 0)?;
                let pin: PinState = serde_json::from_value(body["value"].clone())
                    .map_err(|_| Error("CORRUPT_STORE"))?;
                if pin_key(&pin.root, p)? != key {
                    return Err(Error("CORRUPT_STORE"));
                }
                if pin.pinned {
                    if let RetentionRoot::Acceptance(id) = &pin.root {
                        publication::visit_retained_ancestor_results(
                            accepted.as_ref().ok_or(Error("CORRUPT_STORE"))?,
                            id,
                            &mut |id, producer| {
                                result_blob(&mut roots, c, p, cut, id, producer, &mut |blob| {
                                    visitor(blob)
                                })
                            },
                        )?;
                    } else {
                        visit_root(&mut roots, c, p, cut, &pin.root, &mut |blob| visitor(blob))?;
                    }
                }
                Ok(())
            },
        )
    })?;
    selected("WORKFLOW_AUTHORITY", &mut |visitor| {
        visit_ids(
            c,
            p,
            "SELECT id FROM (SELECT command_id AS id FROM workflows WHERE intended_sequence<=?2 UNION SELECT entity_id AS id FROM facts WHERE kind='WORKFLOW_INTENDED' AND sequence<=?2) WHERE id>=?1 ORDER BY id LIMIT ?3",
            cut,
            |id| {
                workflows::visit_retained_blobs(&mut roots, c, p, cut, id, false, &mut |blob| {
                    visitor(blob)
                })
            },
        )
    })?;
    selected("ACTIVE_ADMISSION", &mut |visitor| {
        runtime_admissions::visit_retained_blobs(&mut roots, c, p, cut, &mut |blob| visitor(blob))
    })?;
    selected("SAVED_PLAN", &mut |visitor| {
        saved_plans::visit_roots(c, p, cut, &mut |root| {
            visit_root(&mut roots, c, p, cut, &root, &mut |blob| visitor(blob))
        })
    })?;
    if observations {
        selected("RETAINED_OBSERVATION", &mut |visitor| {
            observation_receipts::visit_retained(c, p, visitor)
        })?;
    }
    // A planning request contains source/definition/environment and selection,
    // not a captured result version. Authenticate its native binding; all source
    // and metadata bytes are outside this blob-only erasure route.
    visit_ids(
        c,
        p,
        "SELECT id FROM (SELECT command_id AS id FROM plan_requests WHERE committed_sequence<=?2 UNION SELECT entity_id AS id FROM facts WHERE kind='PLAN_REQUEST_BOUND' AND sequence<=?2) WHERE id>=?1 ORDER BY id LIMIT ?3",
        cut,
        |id| {
            // stamp() owns the incarnation string too. This phase follows
            // observation admission, so admit its bytes before that SQL read.
            let length: i64 = c.query_row(
                "SELECT length(CAST(incarnation AS BLOB)) FROM workspace_header WHERE singleton=1",
                [], |row| row.get(0),
            ).map_err(db_error)?;
            if length < 0 || length as u64 > p.limits.bytes as u64 {
                return Err(Error("RESOURCE_LIMIT"));
            }
            read_operation::native_owned_memory(
                c,
                (length as usize)
                    .checked_mul(128)
                    .and_then(|n| n.checked_add(4096))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            plan_requests::read(c, p, &stamp(c)?, cut, id)?.ok_or(Error("CORRUPT_STORE"))?;
            Ok(())
        },
    )?;
    if publication::cut(c)? != cut {
        return Err(Error("RETENTION_CUT_CHANGED"));
    }
    Ok(reasons)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RetentionPinAction {
    Pin,
    Unpin,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionPinPreview {
    pub workspace_id: String,
    pub incarnation: String,
    pub profile_id: String,
    pub root: RetentionRoot,
    pub action: RetentionPinAction,
    pub cut: i64,
    #[serde(deserialize_with = "required_nullable")]
    pub prior_version: Option<i64>,
    pub prior_pinned: bool,
    pub capability_loss: Vec<String>,
    pub required_roots_released: bool,
    pub confirmation: String,
    #[serde(deserialize_with = "required_nullable")]
    file: Option<retention_state::FileIdentity>,
}

// A custom field deserializer without `default` requires presence. Explicit
// JSON null remains meaningful; an omitted member is not an equivalent plan.
fn required_nullable<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer)
}

#[allow(clippy::too_many_arguments)]
fn pin_preview(
    operation: &read_operation::Operation,
    c: &Connection,
    p: &OperationalProfile,
    directory: &Root,
    header: &Value,
    cut: i64,
    root: &RetentionRoot,
    action: RetentionPinAction,
) -> Result<RetentionPinPreview, Error> {
    retention_state::require(c, p)?;
    if publication::cut(c)? != cut {
        return Err(Error("RETENTION_CUT_CHANGED"));
    }
    let key = pin_key(root, p)?;
    let prior = retention_state::load(c, p, retention_state::PIN, &key, cut)?;
    let (prior_version, prior_pinned) = match prior {
        Some(prior) => {
            let state: PinState = serde_json::from_value(prior["value"].clone())
                .map_err(|_| Error("CORRUPT_STORE"))?;
            if state.root != *root {
                return Err(Error("CORRUPT_STORE"));
            }
            let version = prior["committed_sequence"]
                .as_str()
                .and_then(|s| s.parse::<i64>().ok())
                .filter(|n| *n > 0 && *n <= cut)
                .ok_or(Error("CORRUPT_STORE"))?;
            (Some(version), state.pinned)
        }
        None => (None, false),
    };
    visit_root(
        &mut ResultRoots::new(operation, c, p),
        c,
        p,
        cut,
        root,
        &mut |_| Ok(()),
    )?;
    let file = if let RetentionRoot::Blob(digest) = root {
        let state =
            retention_state::blob(c, p, digest, cut)?.ok_or(Error("ARTIFACT_UNREGISTERED"))?;
        let file = directory
            .open_file(&artifacts::object_name(digest)?, false, false)?
            .ok_or(Error("ARTIFACT_UNAVAILABLE"))?;
        if retention_state::FileIdentity::observe(&file)? != state.file {
            return Err(Error("ARTIFACT_INSTALL_REPLACED"));
        }
        Some(state.file)
    } else {
        None
    };
    let mut preview = RetentionPinPreview {
        workspace_id: header["workspace_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?
            .into(),
        incarnation: header["incarnation"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?
            .into(),
        profile_id: p.profile_id.clone(),
        root: root.clone(),
        action,
        cut,
        prior_version,
        prior_pinned,
        file,
        capability_loss: if action == RetentionPinAction::Unpin && prior_pinned {
            vec![
                "OPERATOR_RETENTION_ROOT".into(),
                "FUTURE_DELETION_MAY_REMOVE_INSPECTION_REPLAY_REUSE".into(),
            ]
        } else {
            Vec::new()
        },
        required_roots_released: false,
        confirmation: String::new(),
    };
    // Seal only the natively derived bounded plan, never caller-asserted fields.
    preview.confirmation = identity::blob_digest(&canonical(
        &serde_json::to_value(&preview).map_err(|_| Error("ENCODE_FAILED"))?,
        p,
    )?);
    read_operation::response(
        p,
        &serde_json::to_value(&preview).map_err(|_| Error("ENCODE_FAILED"))?,
    )?;
    Ok(preview)
}

impl Store<'_> {
    /// Pins are additive. Unpin removes this operator root only; current, active
    /// and authority-required dependencies are independently retained.
    pub fn set_retention_pin(
        path: &Path,
        p: &OperationalProfile,
        preview: &RetentionPinPreview,
        action: RetentionPinAction,
        confirmation: &str,
    ) -> Result<Value, Error> {
        let started = std::time::Instant::now();
        admit(p)?;
        let root = Root::open(path, false)?;
        root.filesystem(0)?;
        let owner = Owner::acquire(&root, false)?;
        owner.verify(&root)?;
        let header = header(&root, p)?.ok_or(Error("INCOMPLETE_WORKSPACE"))?;
        if header["profile_id"] != p.profile_id {
            return Err(Error("PROFILE_CONFLICT"));
        }
        let guard = ContentGuard::shared(&root, false)?;
        root.validate_database_files()?;
        let mut c = sqlite::connect(&root.sqlite_path()?, p, true, false)?;
        sqlite::validate_schema(&c)?;
        check_header(&c, &header, p)?;
        let operation = read_operation::Operation::begin_at_root(&c, p, &root, started)?;
        let result = (|| {
            launch::reject_unfinished(&c, p)?;
            retention_state::reject_pending(&c, p)?;
            runtime_admissions::ensure_free(&c, p).map_err(|error| {
                if error.0 == "RESOURCE_BUSY" {
                    Error("UNFINISHED_ADMISSION")
                } else {
                    error
                }
            })?;
            file_outputs::ensure_free(&c, p)?;
            workflows::ensure_free(&c, p)?;
            source_commands::ensure_free(&c, p)?;
            if preview.action != action || preview.confirmation != confirmation {
                return Err(Error("RETENTION_CONFIRMATION_REQUIRED"));
            }
            if header["workspace_id"] != preview.workspace_id
                || header["incarnation"] != preview.incarnation
                || p.profile_id != preview.profile_id
            {
                return Err(Error("RETENTION_WORKSPACE_MISMATCH"));
            }
            let cut = publication::cut(&c)?;
            if cut != preview.cut {
                return Err(Error("STALE_RETENTION_PREVIEW"));
            }
            let current = pin_preview(
                &operation,
                &c,
                p,
                &root,
                &header,
                cut,
                &preview.root,
                action,
            )?;
            if current != *preview || current.confirmation != confirmation {
                return Err(Error("STALE_RETENTION_PREVIEW"));
            }
            guard.verify(&root)?;
            let key = pin_key(&current.root, p)?;
            let value = serde_json::to_value(PinState {
                root: current.root,
                pinned: action == RetentionPinAction::Pin,
            })
            .map_err(|_| Error("ENCODE_FAILED"))?;
            let stamp = acquire_generation(&root, &owner, &mut c, p)?;
            retention_state::append(&c, &root, p, &stamp, retention_state::PIN, &key, &value)
        })();
        operation.finish(&c, result)
    }
}

impl Snapshot<'_> {
    pub fn retention_pin_preview(
        &self,
        root: &RetentionRoot,
        action: RetentionPinAction,
    ) -> Result<RetentionPinPreview, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            self._guard.verify(&self._root)?;
            pin_preview(
                &operation,
                &self.connection,
                self.profile,
                &self._root,
                &self.header,
                self.cut,
                root,
                action,
            )
        })();
        operation.finish(&self.connection, result)
    }
}
