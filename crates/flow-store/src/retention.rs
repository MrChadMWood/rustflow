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

/// Known root inventories are keyset-read, one bounded identity at a time. SQL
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
    loop {
        read_operation::step(c, 1)?;
        let next = query
            .query_row(params![after, cut], |row| {
                let text = row
                    .get_ref(0)?
                    .as_str()
                    .map_err(|_| rusqlite::Error::InvalidQuery)?;
                if text.len() > 256 {
                    return Err(rusqlite::Error::InvalidQuery);
                }
                Ok(text.to_owned())
            })
            .optional()
            .map_err(db_error)?;
        let Some(id) = next else { return Ok(()) };
        count = count.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        if count > p.query_rows || id <= after {
            return Err(Error("RESOURCE_LIMIT"));
        }
        visit(&id)?;
        after = id;
    }
}

pub(super) fn result_blob(
    c: &Connection,
    p: &OperationalProfile,
    cut: i64,
    id: &str,
    visit: &mut impl FnMut(&str) -> Result<(), Error>,
) -> Result<(), Error> {
    let record = assets::native_result(c, p, cut, id)?;
    match record["payload"]["codec"].as_str() {
        Some("file") => {
            task_files::verify_result(c, p, &record, cut)?;
            visit(
                record["payload"]["blob_digest"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
            )
        }
        Some("json") => Ok(()),
        _ => Err(Error("UNSUPPORTED_RETENTION_ROOT")),
    }
}

pub(super) fn visit_root(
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
            publication::visit_retained_results(c, p, cut, Some((id, true)), &mut |id| {
                result_blob(c, p, cut, id, visit)
            })
        }
        RetentionRoot::Candidate(id) => {
            publication::visit_retained_results(c, p, cut, Some((id, false)), &mut |id| {
                result_blob(c, p, cut, id, visit)
            })
        }
        RetentionRoot::Workflow(id) => workflows::visit_retained_blobs(c, p, cut, id, true, visit),
    }
}

pub(super) fn pin_key(root: &RetentionRoot, p: &OperationalProfile) -> Result<String, Error> {
    Ok(identity::blob_digest(&canonical(
        &serde_json::to_value(root).map_err(|_| Error("ENCODE_FAILED"))?,
        p,
    )?))
}

/// Successful return certifies this complete selected native root set. Callers
/// must discard the answer on any error, including RESOURCE_LIMIT (UNKNOWN).
pub(super) fn protected(
    c: &Connection,
    p: &OperationalProfile,
    cut: i64,
    digest: &str,
) -> Result<Vec<String>, Error> {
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
    selected("CURRENT_ACCEPTANCE", &mut |visitor| {
        publication::visit_retained_results(c, p, cut, None, &mut |id| {
            result_blob(c, p, cut, id, &mut |blob| visitor(blob))
        })
    })?;
    // Unaccepted candidates remain explicit native proposal roots. Accepted old
    // revisions are retained only through pins/current head, not history alone.
    selected("PENDING_CANDIDATE", &mut |visitor| {
        visit_ids(
            c,
            p,
            "SELECT candidate_id FROM candidates WHERE candidate_id>?1 AND candidate_id IN (SELECT record_id FROM records WHERE created_sequence<=?2) AND NOT EXISTS(SELECT 1 FROM accepted_events WHERE accepted_events.candidate_id=candidates.candidate_id AND committed_sequence<=?2) ORDER BY candidate_id LIMIT 1",
            cut,
            |id| {
                publication::visit_retained_results(c, p, cut, Some((id, false)), &mut |id| {
                    result_blob(c, p, cut, id, &mut |blob| visitor(blob))
                })
            },
        )
    })?;
    selected("WORKFLOW_AUTHORITY", &mut |visitor| {
        visit_ids(
            c,
            p,
            "SELECT id FROM (SELECT command_id AS id FROM workflows WHERE intended_sequence<=?2 UNION SELECT entity_id AS id FROM facts WHERE kind='WORKFLOW_INTENDED' AND sequence<=?2) WHERE id>?1 ORDER BY id LIMIT 1",
            cut,
            |id| workflows::visit_retained_blobs(c, p, cut, id, false, &mut |blob| visitor(blob)),
        )
    })?;
    selected("ACTIVE_ADMISSION", &mut |visitor| {
        runtime_admissions::visit_retained_blobs(c, p, cut, &mut |blob| visitor(blob))
    })?;
    selected("OPERATOR_PIN", &mut |visitor| {
        visit_ids(
            c,
            p,
            "SELECT id FROM (SELECT entity_id AS id FROM facts WHERE kind='RETENTION_PIN_STATE' AND sequence<=?2 UNION SELECT entity_key AS id FROM read_projection_versions WHERE projection_name='retention-v1' AND projection_version='RETENTION_PIN_STATE' AND valid_from<=?2) WHERE id>?1 ORDER BY id LIMIT 1",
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
                    visit_root(c, p, cut, &pin.root, &mut |blob| visitor(blob))?;
                }
                Ok(())
            },
        )
    })?;
    // A planning request contains source/definition/environment and selection,
    // not a captured result version. Authenticate its native binding; all source
    // and metadata bytes are outside this blob-only erasure route.
    visit_ids(
        c,
        p,
        "SELECT id FROM (SELECT command_id AS id FROM plan_requests WHERE committed_sequence<=?2 UNION SELECT entity_id AS id FROM facts WHERE kind='PLAN_REQUEST_BOUND' AND sequence<=?2) WHERE id>?1 ORDER BY id LIMIT 1",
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
            visit_root(&self.connection, self.profile, cut, root, &mut |_| Ok(()))?;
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
            visit_root(&self.connection, self.profile, self.cut, root, &mut |_| {
                Ok(())
            })?;
            Ok(
                object!({"root":root,"confirmation":pin_key(root,self.profile)?,"unpin_scope":"OPERATOR_PIN_ONLY","required_roots_released":false}),
            )
        })();
        operation.finish(&self.connection, result)
    }
}
