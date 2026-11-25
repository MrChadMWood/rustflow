//! Inactive restore containers preserve the original native history verbatim.
//! The outer incarnation is never a producer/owner stamp for that history.
use super::backup::{BACKUP_MAGIC, Budget, Manifest, Payload, RESTORE_MAGIC, copy_payload};
use super::*;
use crate::protected_publication::directory::directory;
use std::{collections::BTreeSet, time::Instant};

pub(super) fn is_restored(root: &Root) -> Result<bool, Error> {
    let Some(mut file) = root.open_file("format.json", false, false)? else {
        return Ok(false);
    };
    let mut prefix = [0u8; 6];
    Ok(file.read_exact(&mut prefix).is_ok() && prefix == RESTORE_MAGIC)
}

pub(super) fn identity(root: &Root, p: &OperationalProfile) -> Result<Option<Value>, Error> {
    if is_restored(root)? {
        envelope(root, p, true).map(Some)
    } else {
        Ok(None)
    }
}

fn envelope(root: &Root, p: &OperationalProfile, restored: bool) -> Result<Value, Error> {
    let bytes = root
        .read("format.json", 4096)?
        .ok_or(Error("INCOMPLETE_BACKUP"))?;
    let prefix = if restored {
        RESTORE_MAGIC
    } else {
        BACKUP_MAGIC
    };
    let raw = bytes
        .strip_prefix(prefix)
        .ok_or(Error("UNSUPPORTED_FORMAT"))?;
    let value = json::parse(raw, p.limits)?;
    let fields = value.as_object().ok_or(Error("INVALID_BACKUP"))?;
    if restored {
        exact_fields(
            fields,
            &["format", "manifest_digest", "incarnation", "policy"],
        )?;
        if value["format"] != "rustflow-inactive-restore/2"
            || value["policy"] != "INACTIVE_NO_INHERITED_AUTHORITY"
            || !valid_event("incarnation", &value["incarnation"])
        {
            return Err(Error("UNSUPPORTED_RESTORE_CONTRACT"));
        }
    } else {
        exact_fields(fields, &["format", "manifest_digest"])?;
        if value["format"] != "rustflow-native-backup/2" {
            return Err(Error("UNSUPPORTED_BACKUP_CONTRACT"));
        }
    }
    Ok(value)
}

fn validate_entry(entry: &Payload) -> Result<(), Error> {
    if !(entry.availability == "AVAILABLE"
        || (entry.role == "managed_blob" && entry.availability == "ERASED"))
        || entry.subject.len() > 256
    {
        return Err(Error("INVALID_BACKUP"));
    }
    let hash = entry
        .digest
        .strip_prefix("sha256:")
        .filter(|s| {
            s.len() == 64
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
        .ok_or(Error("INVALID_BACKUP"))?;
    let valid = match entry.role.as_str() {
        "native_metadata" => entry.locator == "historical.sqlite",
        "historical_format" => entry.locator == "historical-format.json",
        "captured_source" => entry.locator == format!("source-{hash}.utf8"),
        "file_result" | "managed_blob" => entry.locator == format!("blob-{hash}"),
        "diagnostic" => entry
            .locator
            .strip_prefix("task-logs-v1/")
            .or_else(|| entry.locator.strip_prefix("task-logs-v2/"))
            .is_some_and(|s| s.ends_with(".report") && !s.contains('/') && !s.contains('\\')),
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(Error("INVALID_BACKUP_PATH"))
    }
}

fn verify_files(
    root: &Root,
    p: &OperationalProfile,
    restored: bool,
    budget: &mut Budget,
) -> Result<(Manifest, Value, Vec<u8>), Error> {
    let outer = envelope(root, p, restored)?;
    let bytes = root
        .read("backup-manifest.json", p.limits.bytes)?
        .ok_or(Error("INCOMPLETE_BACKUP"))?;
    if outer["manifest_digest"] != identity::blob_digest(&bytes) {
        return Err(Error("BACKUP_INTEGRITY"));
    }
    // Raw bytes, parsed tree, typed manifest and later copied-root map overlap.
    // Admit the structured representation before parsing, not after expansion.
    manifest_memory(bytes.len(), 0, p)?;
    let value = json::parse(&bytes, p.limits)?;
    let manifest: Manifest = serde_json::from_value(value).map_err(|_| Error("INVALID_BACKUP"))?;
    if manifest.format != "rustflow-native-backup/2"
        || manifest.profile_id != p.profile_id
        || manifest.cut < 1
        || manifest.payloads.len()
            > backup::entry_limit(p)?
                .checked_add(2)
                .ok_or(Error("RESOURCE_LIMIT"))?
        || manifest.omissions
            != [
                "UNCOMMITTED_MUTABLE_STAGES_NOT_AVAILABLE",
                "EXTERNAL_RESOURCES_NOT_CAPTURED",
                "UNREFERENCED_OBJECTS_NOT_CAPTURED",
            ]
    {
        return Err(Error("INVALID_BACKUP"));
    }
    if restored && outer["incarnation"] == manifest.historical_incarnation {
        return Err(Error("INVALID_RESTORE_IDENTITY"));
    }
    manifest_memory(bytes.len(), manifest.payloads.len(), p)?;
    let mut names = BTreeSet::new();
    for entry in &manifest.payloads {
        validate_entry(entry)?;
        if !names.insert(entry.locator.as_str()) {
            return Err(Error("INVALID_BACKUP"));
        }
        if entry.availability == "AVAILABLE" {
            copy_payload(root, entry, None, budget)?;
        }
    }
    if !names.contains("historical.sqlite") || !names.contains("historical-format.json") {
        return Err(Error("INCOMPLETE_BACKUP"));
    }
    Ok((manifest, outer, bytes))
}

fn historical<'p>(
    root: Root,
    p: &'p OperationalProfile,
    started: Instant,
    manifest: &Manifest,
    manifest_bytes: usize,
    budget: &mut Budget,
) -> Result<Snapshot<'p>, Error> {
    let memory = manifest_memory(manifest_bytes, manifest.payloads.len(), p)?;
    let root = root.bind_verified_copy(
        manifest
            .payloads
            .iter()
            .filter(|entry| entry.availability == "AVAILABLE")
            .map(|entry| {
                (
                    entry.locator.clone(),
                    entry.digest.clone(),
                    entry.byte_count,
                )
            }),
        memory,
    )?;
    let header = decode_header(
        root.open_file("historical-format.json", false, false)?
            .ok_or(Error("INCOMPLETE_BACKUP"))?,
        p,
    )?;
    if header["workspace_id"] != manifest.workspace_id
        || header["incarnation"] != manifest.historical_incarnation
        || header["profile_id"] != p.profile_id
    {
        return Err(Error("BACKUP_INTEGRITY"));
    }
    let connection = sqlite::inactive(&root.historical_sqlite_path()?, p)?;
    sqlite::validate_schema(&connection)?;
    check_header(&connection, &header, p)?;
    if publication::cut(&connection)? != manifest.cut {
        return Err(Error("BACKUP_INTEGRITY"));
    }
    let guard = ContentGuard::shared(&root, false)?;
    let snapshot = Snapshot {
        task_logs: task_logs::inventory(&root, p),
        connection,
        _guard: guard,
        _root: root,
        profile: p,
        cut: manifest.cut,
        header,
        restored: true,
        opened_at: started,
    };
    let actual = backup::inventory::collect(&snapshot, budget)?;
    let expected: Vec<_> = manifest
        .payloads
        .iter()
        .filter(|e| !matches!(e.role.as_str(), "native_metadata" | "historical_format"))
        .cloned()
        .collect();
    if actual != expected {
        return Err(Error("BACKUP_INVENTORY_MISMATCH"));
    }
    Ok(snapshot)
}

/// Restore into a new inactive container. Existing destinations are never
/// overwritten. No original owner/worker lock or execution permission is copied.
pub fn restore(source: &Path, destination: &Path, p: &OperationalProfile) -> Result<Value, Error> {
    admit(p)?;
    let started = Instant::now();
    let mut budget = Budget::new(p, started)?;
    let root = Root::open(source, false)?;
    root.filesystem(0)?;
    let _guard = ContentGuard::shared(&root, false)?;
    let (manifest, outer, bytes) = verify_files(&root, p, false, &mut budget)?;
    // A backup also carries only a content guard, never an owner lock. Validate
    // native facts before copying it to a separately named incarnation.
    let snapshot = historical(root, p, started, &manifest, bytes.len(), &mut budget)?;
    directory(
        destination,
        source,
        backup::entry_limit(p)?
            .checked_add(8)
            .ok_or(Error("RESOURCE_LIMIT"))?,
        |stage| {
            for entry in &manifest.payloads {
                if entry.availability != "AVAILABLE" {
                    continue;
                }
                if let Some((dir, _)) = entry.locator.split_once('/') {
                    stage.directory(dir)?;
                }
                let mut out = stage.create(&entry.locator)?;
                copy_payload(&snapshot._root, entry, Some(&mut out), &mut budget)?;
            }
            budget.charge(bytes.len() as u64)?;
            stage.write("backup-manifest.json", &bytes)?;
            stage.write("retention.lock", b"")?;
            let incarnation = event_id("incarnation")?;
            let restore = object!({"format":"rustflow-inactive-restore/2","manifest_digest":outer["manifest_digest"],"incarnation":incarnation,"policy":"INACTIVE_NO_INHERITED_AUTHORITY"});
            let mut format = RESTORE_MAGIC.to_vec();
            format.extend(canonical(&restore, p)?);
            budget.charge(format.len() as u64)?;
            budget.check()?;
            stage.write("format.json", &format)?;
            Ok(
                object!({"status":"RESTORED_INACTIVE","restoration":restore,"workspace_id":manifest.workspace_id,"historical_incarnation":manifest.historical_incarnation,"read_cut":manifest.cut.to_string(),"execution_authority":"NONE"}),
            )
        },
    )
}

pub(super) fn open<'p>(
    root: Root,
    p: &'p OperationalProfile,
    started: Instant,
) -> Result<Snapshot<'p>, Error> {
    let _guard = ContentGuard::shared(&root, false)?;
    let mut budget = Budget::new(p, started)?;
    let (manifest, _, bytes) = verify_files(&root, p, true, &mut budget)?;
    historical(root, p, started, &manifest, bytes.len(), &mut budget)
}

fn manifest_memory(bytes: usize, entries: usize, p: &OperationalProfile) -> Result<usize, Error> {
    bytes
        .checked_mul(128)
        .and_then(|n| entries.checked_mul(4096).and_then(|e| n.checked_add(e)))
        .and_then(|n| n.checked_add(65536))
        .filter(|n| *n <= p.limit("parser_memory_bytes").unwrap_or(0))
        .ok_or(Error("RESOURCE_LIMIT"))
}

impl Snapshot<'_> {
    /// Separate restore identity plus a passive continuation plan. Original
    /// external request keys remain in the authenticated historical effect view.
    /// This API cannot approve, reconcile, launch, cancel or acquire an owner.
    pub fn restoration_plan(&self) -> Result<Value, Error> {
        if !is_restored(&self._root)? {
            return Err(Error("NOT_RESTORED_WORKSPACE"));
        }
        let operation = self.read_operation()?;
        let result = (|| {
            let identity = envelope(&self._root, self.profile, true)?;
            let mut launches = Vec::new();
            let mut launch_statement = self
                .connection
                .prepare("SELECT launch_id FROM launches ORDER BY launch_id")
                .map_err(db_error)?;
            let mut launch_rows = launch_statement.query([]).map_err(db_error)?;
            while let Some(row) = launch_rows.next().map_err(db_error)? {
                if launches.len() >= self.profile.query_rows {
                    return Err(Error("RESOURCE_LIMIT"));
                }
                let id: String = row.get(0).map_err(db_error)?;
                let body = launch::read_body(&self.connection, self.profile, &id)?;
                launches.push(object!({"launch_id":id,"historical_state":body["state"],"execution_authority":"NONE"}));
            }
            let mut effects = Vec::new();
            for id in effects::backup_commands(&self.connection, self.profile, self.cut)? {
                if effects.len() >= self.profile.query_rows {
                    return Err(Error("RESOURCE_LIMIT"));
                }
                let effect = effects::read(&self.connection, self.profile, &id, self.cut)?
                    .ok_or(Error("CORRUPT_STORE"))?;
                effects.push(effect);
            }
            let raw = self
                ._root
                .read("backup-manifest.json", self.profile.limits.bytes)?
                .ok_or(Error("INCOMPLETE_BACKUP"))?;
            read_operation::step(&self.connection, raw.len())?;
            let manifest: Manifest =
                serde_json::from_value(json::parse(&raw, self.profile.limits)?)
                    .map_err(|_| Error("INVALID_BACKUP"))?;
            let losses: Vec<_> = manifest.payloads.into_iter()
                .filter(|entry| entry.availability == "ERASED")
                .map(|entry| object!({"digest":entry.digest,"availability":"ERASED","unavailable_capabilities":["PAYLOAD_INSPECTION","REPLAY_USING_THIS_BLOB","REUSE_USING_THIS_BLOB"]}))
                .collect();
            let plan = object!({"restoration":identity,"historical_workspace":self.summary_fields()?,"automatic_continuation":"FORBIDDEN","next_action":"EXPLICIT_RECONCILIATION_AND_FRESH_AUTHORIZATION_REQUIRED","continuation_execution":"NOT_IMPLEMENTED","launches":launches,"effects":effects,"payload_capability_losses":losses});
            read_operation::response(self.profile, &plan)?;
            Ok(plan)
        })();
        operation.finish(&self.connection, result)
    }
}
