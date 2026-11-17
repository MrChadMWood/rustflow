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
    result_closure(roots, c, p, cut, id, producer, 0, visit)
}

fn result_closure(
    roots: &mut ResultRoots<'_>,
    c: &Connection,
    p: &OperationalProfile,
    cut: i64,
    id: &str,
    producer: &str,
    depth: usize,
    visit: &mut dyn FnMut(&str) -> Result<(), Error>,
) -> Result<(), Error> {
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
    let completion = task_completions::read(c, p, producer)?.ok_or(Error("CORRUPT_STORE"))?;
    let sequence = completion["committed_sequence"]
        .as_str()
        .and_then(|s| s.parse::<i64>().ok())
        .filter(|n| *n > 0 && *n <= cut)
        .ok_or(Error("CONTEXT_NOT_AT_CUT"))?;
    let record = completion["outputs"]
        .as_object()
        .ok_or(Error("UNSUPPORTED_RETENTION_ROOT"))?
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
            if retention_state::FileIdentity::observe(&file)? != state.file {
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
        result_closure(
            roots,
            c,
            p,
            sequence - 1,
            input["result_id"]
                .as_str()
                .ok_or(Error("UNSUPPORTED_RETENTION_ROOT"))?,
            input["producer_command_id"]
                .as_str()
                .ok_or(Error("UNSUPPORTED_RETENTION_ROOT"))?,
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
    let mut roots = ResultRoots::new(operation, c, p);
    let mut reasons = Vec::new();
    let mut selected =
        |reason: &'static str,
         action: &mut dyn FnMut(&mut dyn FnMut(&str) -> Result<(), Error>) -> Result<(), Error>|
         -> Result<(), Error> {
            let mut found = false;
            action(&mut |blob| {
                if blob == digest {
                    found = true;
                }
                Ok(())
            })?;
            if found && !reasons.iter().any(|r| r == reason) {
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
    // A planning request contains source/definition/environment and selection,
    // not a captured result version. Authenticate its native binding; all source
    // and metadata bytes are outside this blob-only erasure route.
    visit_ids(
        c,
        p,
        "SELECT id FROM (SELECT command_id AS id FROM plan_requests WHERE committed_sequence<=?2 UNION SELECT entity_id AS id FROM facts WHERE kind='PLAN_REQUEST_BOUND' AND sequence<=?2) WHERE id>=?1 ORDER BY id LIMIT ?3",
        cut,
        |id| {
            plan_requests::read(c, p, &stamp(c)?, cut, id)?.ok_or(Error("CORRUPT_STORE"))?;
            Ok(())
        },
    )?;
    if publication::cut(c)? != cut {
        return Err(Error("RETENTION_CUT_CHANGED"));
    }
    Ok(reasons)
}

impl Store<'_> {
    /// Pins are additive. Unpin removes this operator root only; current, active
    /// and authority-required dependencies are independently retained.
    pub fn set_retention_pin(
        &self,
        root: &RetentionRoot,
        pinned: bool,
        confirmation: &str,
    ) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin_at_root(
            &self.connection,
            self.profile,
            &self.root,
            self.owner_started,
        )?;
        let result = (|| {
            self.artifact_owner()?;
            retention_state::require(&self.connection, self.profile)?;
            let key = pin_key(root, self.profile)?;
            if confirmation != key {
                return Err(Error("RETENTION_CONFIRMATION_REQUIRED"));
            }
            let cut = publication::cut(&self.connection)?;
            visit_root(
                &mut ResultRoots::new(&operation, &self.connection, self.profile),
                &self.connection,
                self.profile,
                cut,
                root,
                &mut |_| Ok(()),
            )?;
            let value = serde_json::to_value(PinState {
                root: root.clone(),
                pinned,
            })
            .map_err(|_| Error("ENCODE_FAILED"))?;
            if let Some(prior) = retention_state::load(
                &self.connection,
                self.profile,
                retention_state::PIN,
                &key,
                cut,
            )? {
                if prior["value"] == value {
                    return Ok(prior);
                }
            }
            retention_state::append(
                &self.connection,
                &self.root,
                self.profile,
                &self.stamp,
                retention_state::PIN,
                &key,
                &value,
            )
        })();
        operation.finish(&self.connection, result)
    }
}

impl Snapshot<'_> {
    pub fn retention_pin_preview(&self, root: &RetentionRoot) -> Result<Value, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            self._guard.verify(&self._root)?;
            retention_state::require(&self.connection, self.profile)?;
            visit_root(
                &mut ResultRoots::new(&operation, &self.connection, self.profile),
                &self.connection,
                self.profile,
                self.cut,
                root,
                &mut |_| Ok(()),
            )?;
            Ok(
                object!({"root":root,"confirmation":pin_key(root,self.profile)?,"unpin_scope":"OPERATOR_PIN_ONLY","required_roots_released":false}),
            )
        })();
        operation.finish(&self.connection, result)
    }
}
