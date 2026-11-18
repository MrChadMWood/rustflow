//! The final copied connection is the only metadata authority here. This is an
//! available-payload inventory, not a retention/deletion root visitor.
use super::*;
use std::collections::BTreeMap;

fn each_id(
    snapshot: &Snapshot<'_>,
    sql: &str,
    mut visit: impl FnMut(&str) -> Result<(), Error>,
) -> Result<(), Error> {
    let c = &snapshot.connection;
    let mut statement = c.prepare(sql).map_err(db_error)?;
    let mut rows = statement.query([]).map_err(db_error)?;
    while let Some(row) = rows.next().map_err(db_error)? {
        read_operation::step(c, 1)?;
        let id = row
            .get_ref(0)
            .map_err(db_error)?
            .as_str()
            .map_err(|_| Error("CORRUPT_STORE"))?;
        if id.len() > 256 {
            return Err(Error("CORRUPT_STORE"));
        }
        visit(id)?;
    }
    Ok(())
}

fn add(
    entries: &mut BTreeMap<String, Payload>,
    entry: Payload,
    p: &OperationalProfile,
) -> Result<(), Error> {
    if let Some(existing) = entries.get(&entry.locator) {
        if existing.digest != entry.digest
            || existing.byte_count != entry.byte_count
            || existing.availability != entry.availability
        {
            return Err(Error("CORRUPT_STORE"));
        }
        return Ok(());
    }
    if entries.len() >= entry_limit(p)? {
        return Err(Error("RESOURCE_LIMIT"));
    }
    entries.insert(entry.locator.clone(), entry);
    Ok(())
}

pub(in crate::workspace) fn collect(
    snapshot: &Snapshot<'_>,
    budget: &mut Budget,
) -> Result<Vec<Payload>, Error> {
    let operation = snapshot.read_operation()?;
    let result = collect_inner(snapshot, &operation, budget);
    operation.finish(&snapshot.connection, result)
}

fn collect_inner(
    s: &Snapshot<'_>,
    operation: &read_operation::Operation,
    budget: &mut Budget,
) -> Result<Vec<Payload>, Error> {
    let c = &s.connection;
    let p = s.profile;
    s._guard.verify(&s._root)?;
    s.summary_fields()?;
    let owner = stamp(c)?;
    let unsupported: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM records WHERE domain IN ('collection','family')) OR EXISTS(SELECT 1 FROM facts WHERE kind='WORKFLOW_EXPANSION_FAMILY_COMPLETED') OR EXISTS(SELECT 1 FROM read_projection_versions WHERE projection_name='workflow-expansion-family')", [], |r|r.get(0)).map_err(db_error)?;
    if unsupported {
        return Err(Error("UNSUPPORTED_BACKUP_SCOPE"));
    }
    let orphan: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM records r WHERE NOT EXISTS(SELECT 1 FROM facts f WHERE f.sequence=r.created_sequence))", [], |r|r.get(0)).map_err(db_error)?;
    if orphan {
        return Err(Error("CORRUPT_STORE"));
    }
    // Structural corruption is detected even in rows not selected by a current
    // workflow. SQL resident records/facts/projections remain in the copied DB.
    // Row bodies are borrowed from SQLite, bounded before decoding, never all
    // materialized into a second database/JSON document.
    for sql in [
        "SELECT canonical_body,body_digest,created_sequence FROM records",
        "SELECT canonical_body,body_digest,sequence FROM facts",
        "SELECT body,body_digest,valid_from FROM read_projection_versions",
    ] {
        let mut statement = c.prepare(sql).map_err(db_error)?;
        let mut rows = statement.query([]).map_err(db_error)?;
        while let Some(row) = rows.next().map_err(db_error)? {
            let raw = row
                .get_ref(0)
                .map_err(db_error)?
                .as_blob()
                .map_err(|_| Error("CORRUPT_STORE"))?;
            if raw.len() > p.limits.bytes {
                return Err(Error("RESOURCE_LIMIT"));
            }
            // Opaque SHA input bytes use the existing processed-byte allowance,
            // not JSON parser units. Charge before hashing, without renewing
            // either this allowance or the enclosing SQL/native read operation.
            budget.charge(u64::try_from(raw.len()).map_err(|_| Error("RESOURCE_LIMIT"))?)?;
            read_operation::step(c, 1)?;
            let digest = row
                .get_ref(1)
                .map_err(db_error)?
                .as_str()
                .map_err(|_| Error("CORRUPT_STORE"))?;
            let sequence: i64 = row.get(2).map_err(db_error)?;
            if !(1..=s.cut).contains(&sequence) || identity::blob_digest(raw) != digest {
                return Err(Error("CORRUPT_STORE"));
            }
        }
    }
    let invalid: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM read_projection_versions AS v WHERE (valid_to IS NOT NULL AND (valid_to<=valid_from OR valid_to>?1)) OR NOT EXISTS(SELECT 1 FROM facts AS f WHERE f.sequence=v.valid_from))", [s.cut], |r| r.get(0)).map_err(db_error)?;
    if invalid {
        return Err(Error("CORRUPT_STORE"));
    }
    let mut foreign = c.prepare("PRAGMA foreign_key_check").map_err(db_error)?;
    if foreign
        .query([])
        .map_err(db_error)?
        .next()
        .map_err(db_error)?
        .is_some()
    {
        return Err(Error("CORRUPT_STORE"));
    }

    each_id(
        s,
        "SELECT command_id FROM source_commands UNION SELECT entity_id FROM facts WHERE kind IN ('SOURCE_COMMAND_INTENDED','SOURCE_COMMAND_COMPLETED','SOURCE_COMMAND_REJECTED') ORDER BY 1",
        |id| {
            source_commands::initial(c, p, id)?.ok_or(Error("CORRUPT_STORE"))?;
            source_commands::verify_backup(c, p, id)?;
            Ok(())
        },
    )?;
    each_id(
        s,
        "SELECT command_id FROM workflows UNION SELECT entity_id FROM facts WHERE kind IN ('WORKFLOW_INTENDED','WORKFLOW_COMPLETED') ORDER BY 1",
        |id| {
            workflows::initial(c, p, id)?.ok_or(Error("CORRUPT_STORE"))?;
            // Inventory needs native terminal authority, not a hydrated report
            // containing cloned task results. This existing lifecycle verifier
            // authenticates the same complete history under the bound Root.
            if workflows::verified_terminal_sequence(c, p, id)?
                .is_some_and(|sequence| sequence > s.cut)
            {
                return Err(Error("CORRUPT_STORE"));
            }
            Ok(())
        },
    )?;
    each_id(
        s,
        "SELECT command_id FROM task_completions UNION SELECT entity_id FROM facts WHERE kind='TASK_COMPLETED' ORDER BY 1",
        |id| {
            let completion = task_completions::read(c, p, id)?.ok_or(Error("CORRUPT_STORE"))?;
            if completion["committed_sequence"]
                .as_str()
                .and_then(|s| s.parse::<i64>().ok())
                .is_none_or(|sequence| sequence > s.cut)
            {
                return Err(Error("CORRUPT_STORE"));
            }
            Ok(())
        },
    )?;
    each_id(
        s,
        "SELECT command_id FROM runtime_admissions UNION SELECT entity_id FROM facts WHERE kind='TASK_ADMITTED' ORDER BY 1",
        |id| {
            runtime_admissions::load(c, p, id)?.ok_or(Error("CORRUPT_STORE"))?;
            Ok(())
        },
    )?;
    each_id(
        s,
        "SELECT launch_id FROM launches UNION SELECT entity_id FROM facts WHERE kind='LAUNCH_TRANSITION' ORDER BY 1",
        |id| {
            launch::read_body(c, p, id)?;
            Ok(())
        },
    )?;
    each_id(
        s,
        "SELECT intent_id FROM file_outputs UNION SELECT entity_id FROM facts WHERE kind IN ('FILE_OUTPUT_INTENDED','FILE_OUTPUT_COMMITTED') ORDER BY 1",
        |id| {
            s.pending_file_output(id)?.ok_or(Error("CORRUPT_STORE"))?;
            s.file_output_receipt(id)?;
            Ok(())
        },
    )?;
    for id in effects::backup_commands(c, p, s.cut)? {
        effects::read(c, p, &id, s.cut)?.ok_or(Error("CORRUPT_STORE"))?;
    }
    {
        let mut statement = c.prepare("SELECT entity_id,sequence FROM facts WHERE kind='EXTERNAL_EFFECT_RECONCILIATION_OWNER_V1' ORDER BY sequence").map_err(db_error)?;
        let mut rows = statement.query([]).map_err(db_error)?;
        while let Some(row) = rows.next().map_err(db_error)? {
            read_operation::step(c, 1)?;
            let command = row
                .get_ref(0)
                .map_err(db_error)?
                .as_str()
                .map_err(|_| Error("CORRUPT_STORE"))?;
            effects::validate_backup_observer(c, p, command, row.get(1).map_err(db_error)?)?;
        }
    }
    publication::verify_backup_roots(c, p, s.cut)?;
    // Saved review records remain roots even when stale for execution. Discover
    // all three native witness lanes, including an orphan-only inventory, and
    // authenticate the original construction/capture and exact retained closure.
    saved_plans::verify_backup(s, operation)?;
    saved_plan_validation::verify_backup(c, p, s.cut)?;

    let mut entries = BTreeMap::new();
    for state in retention_state::backup_states(c, p, s.cut)? {
        // An interrupted deletion is not copied as available even if its old
        // pathname survives. Recovery belongs only to the original writer.
        if state.availability == retention_state::BlobAvailability::Deleting {
            return Err(Error("UNSUPPORTED_BACKUP_SCOPE"));
        }
        if state.availability == retention_state::BlobAvailability::Erased
            && !retention::backup_native_protected(operation, c, p, s.cut, &state.digest)?
                .is_empty()
        {
            return Err(Error("CORRUPT_STORE"));
        }
        // Original installation identity applies only to the live source.
        // Inactive containers retain that testimony, but their copied inodes
        // are deliberately new and verified by manifest digest/length instead.
        if state.availability == retention_state::BlobAvailability::AvailableVerified
            && !s._root.copied_payload(
                &artifacts::object_name(&state.digest)?,
                &state.digest,
                state.file.bytes,
            )?
        {
            let file = payload_file(&s._root, &artifacts::object_name(&state.digest)?)?;
            if retention_state::FileIdentity::observe(&file)? != state.file {
                return Err(Error("ARTIFACT_INSTALL_REPLACED"));
            }
        }
        add(
            &mut entries,
            Payload {
                subject: state.digest.clone(),
                role: "managed_blob".into(),
                locator: artifacts::object_name(&state.digest)?,
                digest: state.digest,
                byte_count: state.file.bytes,
                availability: if state.availability
                    == retention_state::BlobAvailability::AvailableVerified
                {
                    "AVAILABLE"
                } else {
                    "ERASED"
                }
                .into(),
            },
            p,
        )?;
    }
    context_records::verify_backup_registrations(c, p, s.cut)?;
    // SQLite-resident partition/calendar bytes require no external payload
    // locator. Authenticate every native record, registration and full sparse
    // closure, including roots not currently selected by a workflow.
    each_id(
        s,
        "SELECT record_id FROM records WHERE domain IN ('partition_space','partition_mapping','partition_time_axis','partition_membership') UNION SELECT entity_id FROM facts WHERE kind='ASSET_RECORD_REGISTERED' AND (entity_id LIKE 'partition_space:%' OR entity_id LIKE 'partition_mapping:%' OR entity_id LIKE 'partition_time_axis:%' OR entity_id LIKE 'partition_membership:%') UNION SELECT entity_key FROM read_projection_versions WHERE projection_name='metadata' AND (entity_key LIKE 'partition_space:%' OR entity_key LIKE 'partition_mapping:%' OR entity_key LIKE 'partition_time_axis:%' OR entity_key LIKE 'partition_membership:%') ORDER BY 1",
        |id| {
            s.asset_record(id)?;
            Ok(())
        },
    )?;
    source_capture::verify_backup_registrations(c, p, s.cut)?;
    each_id(
        s,
        "SELECT intent_id FROM constructions UNION SELECT entity_id FROM facts WHERE kind IN ('CONSTRUCTION_INTENDED','CONSTRUCTION_COMMITTED','CONSTRUCTION_REJECTED') ORDER BY 1",
        |id| {
            constructions::read(c, p, id)?.ok_or(Error("CORRUPT_STORE"))?;
            Ok(())
        },
    )?;
    // Authenticate capture intentions independently of terminal registration;
    // an uninstalled intention is not an AVAILABLE source payload.
    each_id(
        s,
        "SELECT entity_id FROM facts WHERE kind='SOURCE_CAPTURE_INTENDED' UNION SELECT intent_id FROM source_capture_intents ORDER BY 1",
        |id| {
            let sequence: i64 = c.query_row("SELECT sequence FROM facts WHERE kind='SOURCE_CAPTURE_INTENDED' AND entity_id=?1", [id], |r| r.get(0)).map_err(db_error)?;
            let fact = file_outputs::read_fact(c, p, sequence, "SOURCE_CAPTURE_INTENDED", id)?;
            let digest = fact["request_digest"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            source_capture::check_intent(c, id, digest, p)?.ok_or(Error("CORRUPT_STORE"))?;
            Ok(())
        },
    )?;
    each_id(
        s,
        "SELECT record_id FROM records WHERE domain='source_snapshot' UNION SELECT entity_id FROM facts WHERE kind='SOURCE_SNAPSHOT_REGISTERED' UNION SELECT entity_key FROM read_projection_versions WHERE projection_name='metadata' AND entity_key LIKE 'source_snapshot:%' ORDER BY 1",
        |id| {
            let record = context_records::read(
                c,
                p,
                &owner,
                s.cut,
                id,
                context_records::Kind::SourceSnapshot,
            )?;
            let capture = source_capture::read_bytes(
                &s._root,
                record.into_owned(c)?,
                p,
                p.limit("source_bytes")?,
            )?;
            let body = &capture.record()["payload"];
            let digest = body["source_blob"].as_str().ok_or(Error("CORRUPT_STORE"))?;
            let hash = digest
                .strip_prefix("sha256:")
                .ok_or(Error("CORRUPT_STORE"))?;
            add(
                &mut entries,
                Payload {
                    subject: id.into(),
                    role: "captured_source".into(),
                    locator: format!("source-{hash}.utf8"),
                    digest: digest.into(),
                    byte_count: capture.bytes().len() as u64,
                    availability: "AVAILABLE".into(),
                },
                p,
            )
        },
    )?;
    // Only the native file Result grammar contains these payload references;
    // application DATA strings, maps and opaque SDK values are not traversed.
    each_id(
        s,
        "SELECT record_id FROM records WHERE domain='result' UNION SELECT entity_id FROM facts WHERE kind='BLOB_AVAILABLE_VERIFIED' UNION SELECT entity_key FROM read_projection_versions WHERE projection_name='metadata' AND entity_key LIKE 'result:%' ORDER BY 1",
        |id| {
            let mut statement = c
                .prepare("SELECT canonical_body FROM records WHERE record_id=?1")
                .map_err(db_error)?;
            let mut rows = statement.query([id]).map_err(db_error)?;
            let row = rows
                .next()
                .map_err(db_error)?
                .ok_or(Error("CORRUPT_STORE"))?;
            let bytes = row
                .get_ref(0)
                .map_err(db_error)?
                .as_blob()
                .map_err(|_| Error("CORRUPT_STORE"))?;
            if bytes.len() > p.limits.bytes {
                return Err(Error("RESOURCE_LIMIT"));
            }
            read_operation::native_owned_memory(
                c,
                bytes
                    .len()
                    .checked_mul(128)
                    .and_then(|n| n.checked_add(4096))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            let record = json::parse(bytes, p.limits)?;
            if record["payload"]["codec"] == "collection" {
                return Err(Error("UNSUPPORTED_BACKUP_SCOPE"));
            }
            if record["payload"]["codec"] != "file" {
                return Ok(());
            }
            task_files::verify_result(c, p, &record, s.cut)?;
            let body = &record["payload"];
            let digest = body["blob_digest"].as_str().ok_or(Error("CORRUPT_STORE"))?;
            let hash = digest
                .strip_prefix("sha256:")
                .ok_or(Error("CORRUPT_STORE"))?;
            let size = body["byte_count"]
                .as_str()
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or(Error("CORRUPT_STORE"))?;
            if retention_state::enabled(c, p)? && !entries.contains_key(&format!("blob-{hash}")) {
                return Err(Error("ARTIFACT_UNREGISTERED"));
            }
            // Producer testimony stays immutable. Current authenticated state
            // independently determines whether its historical bytes are copied.
            let availability = entries
                .get(&format!("blob-{hash}"))
                .map(|entry| entry.availability.clone())
                .unwrap_or_else(|| "AVAILABLE".into());
            add(
                &mut entries,
                Payload {
                    subject: id.into(),
                    role: "file_result".into(),
                    locator: format!("blob-{hash}"),
                    digest: digest.into(),
                    byte_count: size,
                    availability,
                },
                p,
            )
        },
    )?;
    for entry in s.backup_diagnostics()? {
        add(&mut entries, entry, p)?;
    }
    // Retained inventory/map, returned vector, manifest and serialized shells
    // overlap. Admission precedes the observation join, and its pool subtracts
    // this monotone native debt. entry_limit independently bounds earlier growth.
    read_operation::native_owned_memory(
        c,
        entries
            .len()
            .checked_mul(4096)
            .and_then(|n| n.checked_add(65536))
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    observation_receipts::verify_backup(s)?;
    s._guard.verify(&s._root)?;
    Ok(entries.into_values().collect())
}
