//! Selected ordinary workflow archive inventory, under the existing native read
//! operation and lifetime-held content guard. No writer or SQL import authority.
use super::*;
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Read,
};

pub struct ArchiveWorkflow<'s, 'p> {
    snapshot: &'s Snapshot<'p>,
    view: Value,
    payloads: Vec<ArchivePayload>,
}
struct ArchivePayload {
    path: String,
    locator: String,
    digest: String,
    size: u64,
}
pub struct ArchivePayloadReader<'s> {
    file: File,
    _guard: &'s ContentGuard,
    deadline: std::time::Instant,
}
impl Read for ArchivePayloadReader<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        if std::time::Instant::now() >= self.deadline {
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "archive reader expired",
            ));
        }
        self.file.read(buffer)
    }
}
impl ArchiveWorkflow<'_, '_> {
    pub fn ensure_live(&self) -> Result<(), Error> {
        self.snapshot._guard.verify(&self.snapshot._root)?;
        let lifetime = std::time::Duration::from_millis(
            u64::try_from(self.snapshot.profile.limit("reader_lifetime_ms")?)
                .map_err(|_| Error("RESOURCE_LIMIT"))?,
        );
        if self.snapshot.opened_at.elapsed() >= lifetime {
            return Err(Error("ARTIFACT_DEADLINE"));
        }
        Ok(())
    }
    pub fn view(&self) -> &Value {
        &self.view
    }
    pub fn payload_count(&self) -> usize {
        self.payloads.len()
    }
    pub fn payload(
        &self,
        index: usize,
    ) -> Result<(&str, &str, u64, ArchivePayloadReader<'_>), Error> {
        self.ensure_live()?;
        let entry = self.payloads.get(index).ok_or(Error("INVALID_ARCHIVE"))?;
        let deadline = self
            .snapshot
            .opened_at
            .checked_add(std::time::Duration::from_millis(
                u64::try_from(self.snapshot.profile.limit("reader_lifetime_ms")?)
                    .map_err(|_| Error("RESOURCE_LIMIT"))?,
            ))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if std::time::Instant::now() >= deadline {
            return Err(Error("ARTIFACT_DEADLINE"));
        }
        let file = self
            .snapshot
            ._root
            .open_file(&entry.locator, false, false)?
            .ok_or(Error("ARTIFACT_UNAVAILABLE"))?;
        if file.metadata().map_err(|_| Error("ARTIFACT_IO"))?.len() != entry.size {
            return Err(Error("CORRUPT_ARTIFACT"));
        }
        Ok((
            &entry.path,
            &entry.digest,
            entry.size,
            ArchivePayloadReader {
                file,
                _guard: &self.snapshot._guard,
                deadline,
            },
        ))
    }
}

fn sequence_at(c: &Connection, kind: &str, id: &str, cut: i64) -> Result<Option<i64>, Error> {
    c.query_row("SELECT sequence FROM facts WHERE kind=?1 AND entity_id=?2 AND sequence<=?3 ORDER BY sequence DESC LIMIT 1",
        params![kind, id, cut], |row| row.get(0)).optional().map_err(db_error)
}

fn matches_sequence(field: &Value, expected: i64) -> bool {
    let Some(text) = field.as_str().filter(|text| text.len() <= 20) else {
        return false;
    };
    let digits = text.strip_prefix('-').unwrap_or(text);
    !text.starts_with('+')
        && (text == "0" || !digits.starts_with('0'))
        && text.parse::<i64>() == Ok(expected)
}

/// Explicit closed subset: static, non-reused ordinary tasks; no partitions,
/// branch/join/control extensions, dynamic membership, publication or effects.
fn ordinary(initial: &workflows::WorkflowInitialView) -> Result<(), Error> {
    flow_model::archive::validate_scope(
        &initial["command"],
        &initial["construction"]["definition"],
        initial.get("reuse").is_some_and(|v| !v.is_null()),
        initial.get("declared_expansions").is_some(),
    )
}

#[cfg(test)]
#[path = "archive_inventory_tests.rs"]
mod tests;

// Record identities are closed transitively. Raw digests, command IDs and process
// IDs are provenance scalars, not record references. User values remain data;
// collecting an ID-looking string conservatively adds a requirement, never an
// omission or execution/fetch capability.
fn references(
    c: &Connection,
    value: &Value,
    pending: &mut BTreeSet<String>,
    maximum: usize,
) -> Result<(), Error> {
    read_operation::step(c, 1)?;
    match value {
        Value::String(text) => {
            read_operation::step(c, text.len())?;
            if let Some((domain, tail)) = text.split_once(':')
                && identity::CONTENT_DOMAINS.contains(&domain)
                && domain != "message"
                && (tail.starts_with("sha256:")
                    || (matches!(domain, "run" | "attempt" | "segment" | "acceptance")
                        && tail.starts_with("r128:")))
            {
                if !pending.contains(text) && pending.len() >= maximum {
                    return Err(Error("RESOURCE_LIMIT"));
                }
                pending.insert(text.clone());
            }
        }
        Value::Array(values) => {
            for value in values {
                references(c, value, pending, maximum)?;
            }
        }
        Value::Object(values) => {
            // D03 strings/maps are application DATA, not registered references.
            if values.contains_key("tag") {
                return Ok(());
            }
            for (key, value) in values {
                // Environment and implementation descriptors retain this observed
                // fingerprint as a scalar identity, not a registered record ID.
                if key != "interpreter_identity" {
                    references(c, value, pending, maximum)?;
                }
            }
        }
        _ => (),
    }
    Ok(())
}

impl<'p> Snapshot<'p> {
    pub fn archive_workflow(
        &self,
        id: &str,
        include_outputs: bool,
        include_source: bool,
    ) -> Result<ArchiveWorkflow<'_, 'p>, Error> {
        valid_intent(id)?;
        let operation = self.read_operation()?;
        let result = self.archive_workflow_inner(id, include_outputs, include_source);
        operation.finish(&self.connection, result)
    }

    fn archive_workflow_inner(
        &self,
        id: &str,
        include_outputs: bool,
        include_source: bool,
    ) -> Result<ArchiveWorkflow<'_, 'p>, Error> {
        self._guard.verify(&self._root)?;
        let c = &self.connection;
        let p = self.profile;
        let summary = self.summary_fields()?;
        // This is a selected-workflow export, not a whole-workspace dump. Keep
        // source/cut identity without implying inclusion of unrelated heads.
        let workspace = object!({"workspace_id":summary["workspace_id"],"incarnation":summary["incarnation"],
            "generation":summary["generation"],"read_cut":summary["read_cut"],"profile_id":summary["profile_id"]});
        // Presence is selected at the saved cut before ANY workflow/terminal
        // proof. A later workflow or terminal is not an old-cut dependency.
        let birth = sequence_at(c, "WORKFLOW_INTENDED", id, self.cut)?
            .ok_or(Error("WORKFLOW_NOT_AT_CUT"))?;
        let terminal_sequence = sequence_at(c, "WORKFLOW_COMPLETED", id, self.cut)?;
        let recovered: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND sequence<=?2 AND kind IN ('WORKFLOW_FINALIZATION_RECOVERED','WORKFLOW_GENERATIONS_FINALIZATION_RECOVERED','WORKFLOW_INVOCATION_SEGMENT_ACQUIRED'))",
            params![id, self.cut], |row| row.get(0)).map_err(db_error)?;
        if recovered {
            return Err(Error("UNSUPPORTED_ARCHIVE_SCOPE"));
        }
        let initial = workflows::initial(c, p, id)?.ok_or(Error("CORRUPT_STORE"))?;
        if !matches_sequence(&initial["committed_sequence"], birth) {
            return Err(Error("CORRUPT_STORE"));
        }
        ordinary(&initial)?;
        retention_state::archive_scope(c, p, self.cut)?;
        // Account retained report representations together, before attaching
        // another task/terminal/record. This does not renew native reader work.
        let maximum = p.query_bytes.min(p.limit("parser_memory_bytes")? / 128);
        let mut retained = 0usize;
        let mut retain = |value: &Value| -> Result<(), Error> {
            let size = identity::canonical_size(value, p.limits)?;
            retained = retained.checked_add(size).ok_or(Error("RESOURCE_LIMIT"))?;
            if retained > maximum {
                return Err(Error("RESOURCE_LIMIT"));
            }
            Ok(())
        };
        // This owned logical initial replaces its private native view below;
        // it is bounded before task results begin accumulating.
        let initial = initial.into_owned(c)?;
        retain(&initial)?;
        let mut tasks = serde_json::Map::new();
        for (path, command) in initial["task_commands"]
            .as_object()
            .ok_or(Error("CORRUPT_STORE"))?
        {
            let task_id = command.as_str().ok_or(Error("CORRUPT_STORE"))?;
            let controlled: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND sequence<=?2 AND kind IN ('WORKFLOW_TASK_CANCELED_UNSTARTED','WORKFLOW_TASK_UNKNOWN_RECONCILED'))",
                params![task_id, self.cut], |row| row.get(0)).map_err(db_error)?;
            if controlled {
                return Err(Error("UNSUPPORTED_ARCHIVE_SCOPE"));
            }
            // Enrollment is native history, not necessarily a Definition field:
            // ordinary OPAQUE Python can carry a declared external operation.
            // Authenticate the exact-cut effect view, including its projections,
            // rather than dropping that meaning from a generic record closure.
            if effects::read(c, p, task_id, self.cut)?.is_some() {
                return Err(Error("UNSUPPORTED_ARCHIVE_SCOPE"));
            }
            // Use the common authenticated inventory before interpreting absence.
            // Snapshot's scalar receipt adapter alone selects TASK_COMPLETED at
            // the cut and cannot detect an orphan projection or enrollment.
            let (physical, family) = workflows::completion_sequences(c, p, task_id, self.cut)?;
            if family.is_some() {
                return Err(Error("UNSUPPORTED_ARCHIVE_SCOPE"));
            }
            if physical.is_some() {
                let receipt = self
                    .task_completion(task_id)?
                    .ok_or(Error("CORRUPT_STORE"))?;
                retain(&receipt)?;
                tasks.insert(path.clone(), receipt);
            }
        }
        let terminal = if let Some(sequence) = terminal_sequence {
            let terminal =
                workflows::outcome_at_root(c, p, &self._root, id)?.ok_or(Error("CORRUPT_STORE"))?;
            if !matches_sequence(&terminal["committed_sequence"], sequence) {
                return Err(Error("CORRUPT_STORE"));
            }
            retain(&terminal)?;
            Some(terminal)
        } else {
            None
        };
        let mut pending = BTreeSet::new();
        references(c, &initial, &mut pending, p.query_rows)?;
        for task in tasks.values() {
            references(c, task, &mut pending, p.query_rows)?;
        }
        if let Some(terminal) = &terminal {
            references(c, terminal, &mut pending, p.query_rows)?;
        }
        pending.insert(p.profile_id.clone());
        let mut records = BTreeMap::new();
        let mut payloads = Vec::new();
        let mut payload_inventory = Vec::new();
        let mut payload_names = BTreeSet::new();
        while let Some(record_id) = pending.pop_first() {
            if records.contains_key(&record_id) {
                continue;
            }
            if records.len() >= p.query_rows {
                return Err(Error("RESOURCE_LIMIT"));
            }
            let (domain, _) = record_id.split_once(':').ok_or(Error("CORRUPT_STORE"))?;
            let (length, sequence): (i64, i64) = c.query_row(
                "SELECT length(canonical_body),created_sequence FROM records WHERE record_id=?1 AND created_sequence<=?2",
                params![record_id, self.cut], |row| Ok((row.get(0)?, row.get(1)?))).optional().map_err(db_error)?.ok_or(Error(match domain {
                    "attempt" => "ARCHIVE_ATTEMPT_REFERENCE_UNAVAILABLE",
                    "segment" => "ARCHIVE_SEGMENT_REFERENCE_UNAVAILABLE",
                    "policy" => "ARCHIVE_POLICY_REFERENCE_UNAVAILABLE",
                    "environment" => "ARCHIVE_ENVIRONMENT_REFERENCE_UNAVAILABLE",
                    "source_snapshot" => "ARCHIVE_SOURCE_REFERENCE_UNAVAILABLE",
                    _ => "ARCHIVE_REFERENCE_UNAVAILABLE",
                }))?;
            let born: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM facts WHERE sequence=?1 AND incarnation=?2 AND owner_generation BETWEEN 1 AND ?3)",
                params![sequence, workspace["incarnation"].as_str(), workspace["generation"].as_str().and_then(|s| s.parse::<i64>().ok()).ok_or(Error("CORRUPT_STORE"))?], |row| row.get(0)).map_err(db_error)?;
            if sequence < 1 || !born {
                return Err(Error("CORRUPT_STORE"));
            }
            if length < 0 || length as u64 > p.limits.bytes as u64 {
                return Err(Error("RESOURCE_LIMIT"));
            }
            retained = retained
                .checked_add(length as usize)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            if retained > maximum {
                return Err(Error("RESOURCE_LIMIT"));
            }
            read_operation::step(c, length as usize)?;
            let (raw, digest): (Vec<u8>, String) = c.query_row(
                "SELECT canonical_body,body_digest FROM records WHERE record_id=?1 AND domain=?2 AND format_major=1 AND created_sequence=?3",
                params![record_id, domain, sequence], |row| Ok((row.get(0)?, row.get(1)?))).map_err(db_error)?;
            if identity::blob_digest(&raw) != digest {
                return Err(Error("CORRUPT_STORE"));
            }
            let payload = json::parse(&raw, p.limits)?;
            if !identity::canonical_matches(&payload, &raw, p.limits)? {
                return Err(Error("CORRUPT_STORE"));
            }
            if domain == "profile" && (record_id != p.profile_id || payload != p.payload) {
                return Err(Error("PROFILE_CONFLICT"));
            }
            // Output slots persist the entire Result envelope, unlike context
            // records, whose canonical_body is their payload. Keep this native
            // physical distinction; never hash a second invented envelope.
            let record = if domain == "result" {
                payload
            } else {
                object!({"schema_version":1,"record_type":domain,"record_id":record_id,"payload":payload})
            };
            exact_fields(
                record.as_object().ok_or(Error("CORRUPT_STORE"))?,
                &["schema_version", "record_type", "record_id", "payload"],
            )?;
            if record["schema_version"] != 1
                || record["record_type"] != domain
                || record["record_id"] != record_id
            {
                return Err(Error("CORRUPT_STORE"));
            }
            if record_id.contains(":sha256:")
                && identity::content_id(domain, &record["payload"], p.limits)? != record_id
            {
                return Err(Error("CORRUPT_STORE"));
            }
            // Native workflow/task proofs establish event identity/provenance;
            // this inventory preserves and independently seals their exact rows.
            references(c, &record["payload"], &mut pending, p.query_rows)?;
            let source = domain == "source_snapshot";
            if source || (domain == "result" && record["payload"]["codec"] == "file") {
                let body = &record["payload"];
                let digest = body[if source { "source_blob" } else { "blob_digest" }]
                    .as_str()
                    .ok_or(Error("ARCHIVE_REFERENCE_UNAVAILABLE"))?;
                let hash = digest
                    .strip_prefix("sha256:")
                    .filter(|s| {
                        s.len() == 64
                            && s.bytes()
                                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                    })
                    .ok_or(Error("CORRUPT_STORE"))?;
                let size = body["byte_count"]
                    .as_str()
                    .and_then(|s| s.parse::<u64>().ok())
                    .ok_or(Error("CORRUPT_STORE"))?;
                let include = if source {
                    include_source
                } else {
                    include_outputs
                };
                let path = if source {
                    format!("source/{hash}")
                } else {
                    format!("objects/sha256/{hash}")
                };
                if payload_names.insert(path.clone()) {
                    payload_inventory.push(object!({"path":path,"digest":digest,"size":size.to_string(),"included":include,"role":if source {"source"} else {"output"},"reason":if include {"SELECTED"} else {"CAPTURE_POLICY_OMITTED"}}));
                    if include {
                        payloads.push(ArchivePayload {
                            path,
                            locator: if source {
                                format!("source-{hash}.utf8")
                            } else {
                                format!("blob-{hash}")
                            },
                            digest: digest.to_owned(),
                            size,
                        });
                    }
                }
            }
            records.insert(record_id, record);
        }
        let mut view = object!({"schema_version":1,"scope":"ordinary-workflow/1","workspace":workspace,
            "workflow_id":id,"initial":initial,"tasks":tasks,"terminal":terminal,"records":records,"payloads":payload_inventory,
            "capabilities":{"metadata_inspection":"AVAILABLE","report_regeneration":"AVAILABLE","logical_replay":"UNAVAILABLE",
                "environment_reconstruction":"UNAVAILABLE","numerical_repeatability":"UNKNOWN","statistical_reproduction":"UNKNOWN"},
            "capability_reasons":["PASSIVE_ARCHIVE_NOT_EXECUTION_AUTHORITY","ENVIRONMENT_BYTES_NOT_CAPTURED","OUTPUTS_ARE_NOT_CORRECTNESS_ORACLES"],
            "integrity":"CHECKSUM_NOT_AUTHENTICITY"});
        view["capabilities"] = flow_model::archive::capabilities(&view)?;
        read_operation::response(p, &view)?;
        Ok(ArchiveWorkflow {
            snapshot: self,
            view,
            payloads,
        })
    }
}
