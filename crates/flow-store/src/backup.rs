//! Native online metadata copy and copied-cut payload closure. This is not LFAR.
use super::*;
use crate::protected_publication::directory::{Stage, directory};
use serde::{Deserialize, Serialize};
use std::{
    io::Write,
    time::{Duration, Instant},
};

#[path = "backup_inventory.rs"]
pub(super) mod inventory;

pub(super) const BACKUP_MAGIC: &[u8] = b"lf/b2\n";
pub(super) const RESTORE_MAGIC: &[u8] = b"lf/r2\n";

pub(super) fn entry_limit(p: &OperationalProfile) -> Result<usize, Error> {
    // Reserve bounded strings, ordered-map nodes and manifest/serialization
    // shells together, before growing the retained inventory.
    let limit = p
        .query_rows
        .min(p.limit("parser_memory_bytes")? / 4096)
        .min(p.limits.bytes / 512);
    if limit == 0 {
        Err(Error("RESOURCE_LIMIT"))
    } else {
        Ok(limit)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Payload {
    pub subject: String,
    pub role: String,
    pub locator: String,
    pub digest: String,
    pub byte_count: u64,
    pub availability: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Manifest {
    pub format: String,
    pub workspace_id: String,
    pub historical_incarnation: String,
    pub cut: i64,
    pub profile_id: String,
    pub payloads: Vec<Payload>,
    pub omissions: Vec<String>,
}

/// One finite copy allowance, including repeated SQLite pages after restart.
/// It derives from the selected staging capacity and invocation deadline, not
/// the unrelated LFAR transport limits. Native proof work retains one reader
/// operation's existing parser-work/cache/deadline allowance.
pub(super) struct Budget {
    pub deadline: Instant,
    remaining: u64,
}
impl Budget {
    pub fn new(p: &OperationalProfile, started: Instant) -> Result<Self, Error> {
        Ok(Self {
            deadline: started
                .checked_add(Duration::from_millis(
                    p.limit("invocation_deadline_ms")? as u64
                ))
                .ok_or(Error("RESOURCE_LIMIT"))?,
            remaining: p.limit("staging_bytes")? as u64,
        })
    }
    pub fn charge(&mut self, bytes: u64) -> Result<(), Error> {
        self.check()?;
        self.remaining = self
            .remaining
            .checked_sub(bytes)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(())
    }
    pub fn check(&self) -> Result<(), Error> {
        if crate::deadline_clock::now() >= self.deadline {
            Err(Error("BACKUP_DEADLINE"))
        } else {
            Ok(())
        }
    }
}

pub(super) fn payload_file(root: &Root, name: &str) -> Result<File, Error> {
    if let Some((directory, leaf)) = name.split_once('/') {
        let version = match directory {
            "task-logs-v1" => 1,
            "task-logs-v2" => 2,
            _ => return Err(Error("INVALID_BACKUP_PATH")),
        };
        if leaf.is_empty() || leaf.contains('/') || matches!(leaf, "." | "..") {
            return Err(Error("INVALID_BACKUP_PATH"));
        }
        return root
            .diagnostic_directory_version(version, false)?
            .ok_or(Error("ARTIFACT_UNAVAILABLE"))?
            .open_file(leaf, false, false)?
            .ok_or(Error("ARTIFACT_UNAVAILABLE"));
    }
    if name.is_empty() || matches!(name, "." | "..") {
        return Err(Error("INVALID_BACKUP_PATH"));
    }
    if name == "historical.sqlite" {
        // Only sealed backup/restore roots or our closed private destination can
        // call this. Their SQLite handles are closed or immutable, never WAL.
        root.database_file_size(name)?
            .ok_or(Error("INCOMPLETE_BACKUP"))?;
        return rustix::fs::openat(
            &root.file,
            name,
            rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::CLOEXEC,
            rustix::fs::Mode::empty(),
        )
        .map(File::from)
        .map_err(|_| Error("STORAGE_IO"));
    }
    root.open_file(name, false, false)?
        .ok_or(Error("ARTIFACT_UNAVAILABLE"))
}

pub(super) fn copy_file(
    mut source: File,
    mut target: Option<&mut File>,
    expected: Option<(&str, u64)>,
    budget: &mut Budget,
) -> Result<(String, u64), Error> {
    use std::os::unix::fs::MetadataExt;
    let before = source.metadata().map_err(|_| Error("STORAGE_IO"))?;
    if !before.is_file()
        || before.nlink() != 1
        || before.mode() & 0o777 != 0o600
        || before.uid() != rustix::process::geteuid().as_raw()
    {
        return Err(Error("UNSAFE_ARTIFACT"));
    }
    budget.charge(before.len())?;
    let mut hash = identity::BlobHasher::default();
    let mut bytes = [0; 65536];
    let mut count = 0u64;
    loop {
        budget.check()?;
        let n = source.read(&mut bytes).map_err(|_| Error("STORAGE_IO"))?;
        if n == 0 {
            break;
        }
        count = count
            .checked_add(n as u64)
            .filter(|n| *n <= before.len())
            .ok_or(Error("ARTIFACT_CHANGED_DURING_VERIFY"))?;
        hash.update(&bytes[..n])?;
        if let Some(target) = &mut target {
            target
                .write_all(&bytes[..n])
                .map_err(|_| Error("STORAGE_IO"))?;
        }
    }
    let after = source.metadata().map_err(|_| Error("STORAGE_IO"))?;
    let signature = |m: &std::fs::Metadata| {
        (
            m.dev(),
            m.ino(),
            m.len(),
            m.mtime(),
            m.mtime_nsec(),
            m.ctime(),
            m.ctime_nsec(),
        )
    };
    let result = hash.finish();
    if signature(&before) != signature(&after)
        || count != before.len()
        || expected.is_some_and(|(digest, length)| digest != result.0 || length != count)
    {
        return Err(Error("BACKUP_INTEGRITY"));
    }
    if let Some(target) = target {
        target.sync_all().map_err(|_| Error("STORAGE_IO"))?;
    }
    Ok(result)
}

pub(super) fn copy_payload(
    root: &Root,
    entry: &Payload,
    target: Option<&mut File>,
    budget: &mut Budget,
) -> Result<(), Error> {
    use std::os::unix::fs::MetadataExt;
    let file = payload_file(root, &entry.locator)?;
    let before = file.metadata().map_err(|_| Error("STORAGE_IO"))?;
    copy_file(
        file,
        target,
        Some((&entry.digest, entry.byte_count)),
        budget,
    )?;
    let named = payload_file(root, &entry.locator)?
        .metadata()
        .map_err(|_| Error("STORAGE_IO"))?;
    if (
        before.dev(),
        before.ino(),
        before.len(),
        before.ctime(),
        before.ctime_nsec(),
    ) != (
        named.dev(),
        named.ino(),
        named.len(),
        named.ctime(),
        named.ctime_nsec(),
    ) {
        return Err(Error("ARTIFACT_CHANGED_DURING_VERIFY"));
    }
    Ok(())
}

pub(super) fn seal(
    stage: &mut Stage,
    manifest: &Manifest,
    p: &OperationalProfile,
    budget: &mut Budget,
) -> Result<String, Error> {
    let value = serde_json::to_value(manifest).map_err(|_| Error("INVALID_BACKUP"))?;
    let bytes = canonical(&value, p)?;
    let digest = identity::blob_digest(&bytes);
    budget.charge(bytes.len() as u64)?;
    stage.write("backup-manifest.json", &bytes)?;
    let mut format = BACKUP_MAGIC.to_vec();
    format.extend(canonical(
        &object!({"format":"rustflow-native-backup/2","manifest_digest":digest}),
        p,
    )?);
    budget.charge(format.len() as u64)?;
    stage.write("format.json", &format)?;
    Ok(digest)
}

/// Back up a live native workspace into a new protected directory. The source
/// writer is never acquired. No complete seal/public destination exists on a
/// prepublication failure; postpublication sync failure is honestly uncertain.
pub fn backup(
    source: &Path,
    destination: &Path,
    profile: &OperationalProfile,
) -> Result<Value, Error> {
    backup_with_step(source, destination, profile, |_, _| Ok(()))
}

pub(super) fn backup_with_step(
    source: &Path,
    destination: &Path,
    p: &OperationalProfile,
    step: impl FnMut(usize, i32) -> Result<(), Error>,
) -> Result<Value, Error> {
    admit(p)?;
    let started = Instant::now();
    let budget = Budget::new(p, started)?;
    backup_with_copy_budget(source, destination, p, started, budget, step)
}

fn backup_with_copy_budget(
    source: &Path,
    destination: &Path,
    p: &OperationalProfile,
    started: Instant,
    mut budget: Budget,
    mut step: impl FnMut(usize, i32) -> Result<(), Error>,
) -> Result<Value, Error> {
    let root = Root::open(source, false)?;
    root.filesystem(0)?;
    // Before any source metadata read, and retained through payload copy/seal.
    let guard = ContentGuard::shared(&root, false)?;
    let header = header(&root, p)?.ok_or(Error("INCOMPLETE_WORKSPACE"))?;
    if header["profile_id"] != p.profile_id {
        return Err(Error("PROFILE_CONFLICT"));
    }
    root.validate_database_files()?;
    let source_connection = sqlite::connect(&root.sqlite_path()?, p, false, false)?;
    sqlite::validate_schema(&source_connection)?;
    check_header(&source_connection, &header, p)?;
    let original_format = root
        .read("format.json", 4101)?
        .ok_or(Error("INCOMPLETE_WORKSPACE"))?;
    let maximum = entry_limit(p)?
        .checked_add(8)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    directory(destination, source, maximum, |stage| {
        drop(stage.create("historical.sqlite")?);
        let mut copied = sqlite::backup_destination(&stage.path().join("historical.sqlite"), p)?;
        let page_size: i64 = source_connection
            .pragma_query_value(None, "page_size", |r| r.get(0))
            .map_err(db_error)?;
        if page_size != 4096 {
            return Err(Error("UNSUPPORTED_STORE_SETTINGS"));
        }
        {
            let engine =
                rusqlite::backup::Backup::new(&source_connection, &mut copied).map_err(db_error)?;
            let mut rounds = 0usize;
            loop {
                guard.verify(&root)?;
                budget.charge(page_size as u64)?;
                let result = engine.step(1).map_err(db_error)?;
                rounds = rounds.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
                step(rounds, engine.progress().remaining)?;
                match result {
                    rusqlite::backup::StepResult::Done => break,
                    rusqlite::backup::StepResult::More => (),
                    rusqlite::backup::StepResult::Busy | rusqlite::backup::StepResult::Locked => {
                        return Err(Error("BACKUP_INCOMPLETE"));
                    }
                    _ => return Err(Error("BACKUP_INCOMPLETE")),
                }
            }
        }
        // The engine's completed destination is authoritative. No earlier source
        // inventory or cut is used, including after SQLite restarts its copy.
        sqlite::validate_schema(&copied)?;
        check_header(&copied, &header, p)?;
        let cut = publication::cut(&copied)?;
        let snapshot = Snapshot {
            task_logs: task_logs::inventory(&root, p),
            connection: copied,
            _guard: guard,
            _root: root,
            profile: p,
            cut,
            header,
            restored: false,
            opened_at: started,
        };
        let payloads = inventory::collect(&snapshot, &mut budget)?;
        let workspace_id = snapshot.header["workspace_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?
            .to_owned();
        let historical_incarnation = snapshot.header["incarnation"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?
            .to_owned();
        let mut manifest = Manifest {
            format: "rustflow-native-backup/2".into(),
            workspace_id,
            historical_incarnation,
            cut,
            profile_id: p.profile_id.clone(),
            payloads: Vec::new(),
            omissions: vec![
                "UNCOMMITTED_MUTABLE_STAGES_NOT_AVAILABLE".into(),
                "EXTERNAL_RESOURCES_NOT_CAPTURED".into(),
                "UNREFERENCED_OBJECTS_NOT_CAPTURED".into(),
            ],
        };
        for entry in payloads {
            snapshot._guard.verify(&snapshot._root)?;
            if entry.availability != "AVAILABLE" {
                manifest.payloads.push(entry);
                continue;
            }
            if let Some((directory, _)) = entry.locator.split_once('/') {
                stage.directory(directory)?;
            }
            let mut out = stage.create(&entry.locator)?;
            copy_payload(&snapshot._root, &entry, Some(&mut out), &mut budget)?;
            manifest.payloads.push(entry);
        }
        // Drop the copied SQLite connection before hashing that inode. Its
        // source guard/root live independently until after final seal creation.
        let Snapshot {
            connection,
            _guard: guard,
            _root: root,
            ..
        } = snapshot;
        connection.close().map_err(|(_, e)| db_error(e))?;
        let destination_root = Root::open(stage.path(), false)?;
        let metadata_file = payload_file(&destination_root, "historical.sqlite")?;
        metadata_file.sync_all().map_err(|_| Error("STORAGE_IO"))?;
        let (digest, count) = copy_file(metadata_file, None, None, &mut budget)?;
        manifest.payloads.push(Payload {
            subject: manifest.workspace_id.clone(),
            role: "native_metadata".into(),
            locator: "historical.sqlite".into(),
            digest,
            byte_count: count,
            availability: "AVAILABLE".into(),
        });
        budget.charge(original_format.len() as u64)?;
        stage.write("historical-format.json", &original_format)?;
        manifest.payloads.push(Payload {
            subject: manifest.workspace_id.clone(),
            role: "historical_format".into(),
            locator: "historical-format.json".into(),
            digest: identity::blob_digest(&original_format),
            byte_count: original_format.len() as u64,
            availability: "AVAILABLE".into(),
        });
        guard.verify(&root)?;
        budget.check()?;
        stage.write("retention.lock", b"")?;
        let digest = seal(stage, &manifest, p, &mut budget)?;
        guard.verify(&root)?;
        Ok(
            object!({"status":"BACKUP_COMPLETE","manifest_digest":digest,"read_cut":cut.to_string(),"workspace_id":manifest.workspace_id,"historical_incarnation":manifest.historical_incarnation,"payload_count":manifest.payloads.len(),"execution_authority":"NONE"}),
        )
    })
}

#[cfg(test)]
#[path = "backup_tests.rs"]
mod tests;
