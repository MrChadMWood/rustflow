//! One launch-bound staging slot and durable unreferenced blobs. Result/output
//! facts and reusable references are intentionally not issued by this boundary.
use super::*;
use flow_model::artifact_ref::ArtifactRef;
use rustix::fs::{self, AtFlags, Mode, OFlags, RenameFlags};
use std::{
    io::{Read, Seek, SeekFrom},
    os::unix::fs::MetadataExt,
    path::PathBuf,
    time::Instant,
};

const STAGE: &str = "artifact.stage.pending";
const BUFFER: usize = 65536;

pub struct ArtifactStage {
    file: File,
    root: File,
    launch_id: String,
    owner: OwnerStamp,
    inode: (u64, u64),
    registration_sequence: Option<String>,
    locator: String,
    output_name: Option<String>,
    byte_limit: u64,
}

/// Native install authority cannot be deserialized from a worker's report.
/// ```compile_fail
/// let _: flow_store::InstalledBlob = serde_json::from_str("{}").unwrap();
/// ```
pub struct InstalledBlob {
    pub(super) file: File,
    pub(super) root: File,
    pub(super) launch_id: String,
    pub(super) owner: OwnerStamp,
    pub(super) digest: String,
    pub(super) count: u64,
    pub(super) installed: std::fs::Metadata,
    pub(super) output_name: Option<String>,
    pub(super) registration_sequence: String,
    report: Value,
}

/// Native retained-stage ownership; not reconstructible from worker metadata.
pub struct RetainedTaskStage {
    file: File,
    root: File,
    owner: OwnerStamp,
    pub(super) launch_id: String,
    pub(super) output_name: String,
    pub(super) locator: String,
    pub(super) registration_sequence: String,
    info: std::fs::Metadata,
}
impl RetainedTaskStage {
    pub fn byte_count(&self) -> u64 {
        self.info.len()
    }
}
impl InstalledBlob {
    pub fn report(&self) -> Value {
        self.report.clone()
    }
}

fn io_error(error: rustix::io::Errno) -> Error {
    if matches!(error, rustix::io::Errno::NOSPC | rustix::io::Errno::DQUOT) {
        Error("RESOURCE_LIMIT")
    } else {
        Error("ARTIFACT_IO")
    }
}
fn metadata(file: &File) -> Result<std::fs::Metadata, Error> {
    let info = file.metadata().map_err(|_| Error("ARTIFACT_IO"))?;
    if !info.is_file()
        || info.nlink() != 1
        || info.uid() != rustix::process::geteuid().as_raw()
        || info.mode() & 0o777 != 0o600
    {
        return Err(Error("UNSAFE_ARTIFACT"));
    }
    Ok(info)
}
fn unchanged(before: &std::fs::Metadata, after: &std::fs::Metadata) -> bool {
    (
        before.dev(),
        before.ino(),
        before.len(),
        before.mtime(),
        before.mtime_nsec(),
        before.ctime(),
        before.ctime_nsec(),
    ) == (
        after.dev(),
        after.ino(),
        after.len(),
        after.mtime(),
        after.mtime_nsec(),
        after.ctime(),
        after.ctime_nsec(),
    )
}
pub(super) fn object_name(digest: &str) -> Result<String, Error> {
    let hex = digest
        .strip_prefix("sha256:")
        .ok_or(Error("INVALID_BLOB_DIGEST"))?;
    if hex.len() != 64
        || !hex
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(Error("INVALID_BLOB_DIGEST"));
    }
    Ok(format!("blob-{hex}"))
}
fn verify_file(file: &mut File, cap: usize, deadline: Instant) -> Result<(String, u64), Error> {
    let before = metadata(file)?;
    if before.len() > cap as u64 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    file.seek(SeekFrom::Start(0))
        .map_err(|_| Error("ARTIFACT_IO"))?;
    let mut buffer = [0u8; BUFFER];
    let mut hasher = identity::BlobHasher::default();
    let mut total = 0u64;
    loop {
        if crate::deadline_clock::now() >= deadline {
            return Err(Error("ARTIFACT_DEADLINE"));
        }
        let count = file.read(&mut buffer).map_err(|_| Error("ARTIFACT_IO"))?;
        if count == 0 {
            break;
        }
        total = total
            .checked_add(count as u64)
            .filter(|value| *value <= cap as u64)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        hasher.update(&buffer[..count])?;
    }
    if !unchanged(&before, &metadata(file)?) || total != before.len() {
        return Err(Error("ARTIFACT_CHANGED_DURING_VERIFY"));
    }
    Ok(hasher.finish())
}
fn stage_entry(root: &Root, file: &File, locator: &str) -> Result<(), Error> {
    let entry = root
        .open_file(locator, false, false)?
        .ok_or(Error("ARTIFACT_STAGE_REPLACED"))?;
    let actual = metadata(&entry)?;
    let expected = metadata(file)?;
    if (actual.dev(), actual.ino()) != (expected.dev(), expected.ino()) {
        return Err(Error("ARTIFACT_STAGE_REPLACED"));
    }
    Ok(())
}

/// Private streaming expansion validation over the exact owned managed blob.
/// The caller hashes every consumed byte and matches the committed result.
pub(super) struct ExpansionBlobObservation {
    name: String,
    metadata: std::fs::Metadata,
}
impl ExpansionBlobObservation {
    pub(super) fn verify(&self, root: &Root) -> Result<(), Error> {
        let file = root
            .open_file(&self.name, false, false)?
            .ok_or(Error("ARTIFACT_UNAVAILABLE"))?;
        if !unchanged(&self.metadata, &metadata(&file)?) {
            return Err(Error("ARTIFACT_CHANGED_DURING_VERIFY"));
        }
        Ok(())
    }
}

pub(super) fn with_expansion_blob<T>(
    connection: &Connection,
    root: &Root,
    profile: &OperationalProfile,
    digest: &str,
    count: u64,
    validate: impl FnOnce(&mut File) -> Result<T, Error>,
) -> Result<(T, ExpansionBlobObservation), Error> {
    if count > profile.limit("staging_bytes")? as u64 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let name = object_name(digest)?;
    retention_state::check_available(connection, profile, digest)?;
    let mut file = root
        .open_file(&name, false, false)?
        .ok_or(Error("ARTIFACT_UNAVAILABLE"))?;
    let before = metadata(&file)?;
    if before.len() != count {
        return Err(Error("CORRUPT_ARTIFACT"));
    }
    let result = validate(&mut file)?;
    let current = root
        .open_file(&name, false, false)?
        .ok_or(Error("ARTIFACT_UNAVAILABLE"))?;
    if !unchanged(&before, &metadata(&file)?) || !unchanged(&before, &metadata(&current)?) {
        return Err(Error("ARTIFACT_CHANGED_DURING_VERIFY"));
    }
    Ok((
        result,
        ExpansionBlobObservation {
            name,
            metadata: before,
        },
    ))
}

impl Store<'_> {
    /// Hash immutable managed inputs under Store's existing content guard. The
    /// worker opens a read-only descriptor and verifies these exact observations.
    pub(super) fn prepare_file_inputs(&self, provenance: &Value) -> Result<Value, Error> {
        self.artifact_owner()?;
        self._guard.verify(&self.root)?;
        let bindings = inspect_file_inputs(
            &self.connection,
            &self.root,
            self.profile,
            provenance,
            self.artifact_deadline()?,
        )?;
        self.artifact_owner()?;
        self._guard.verify(&self.root)?;
        Ok(bindings)
    }
    fn artifact_deadline(&self) -> Result<Instant, Error> {
        let millis = u64::try_from(self.profile.limit("invocation_deadline_ms")?)
            .map_err(|_| Error("RESOURCE_LIMIT"))?;
        self.owner_started
            .checked_add(std::time::Duration::from_millis(millis))
            .ok_or(Error("RESOURCE_LIMIT"))
    }
    pub(super) fn artifact_owner(&self) -> Result<(), Error> {
        read_operation::bind_root(&self.connection, self.profile, &self.root)?;
        self._owner.verify(&self.root)?;
        if stamp(&self.connection)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        if crate::deadline_clock::now() >= self.artifact_deadline()? {
            return Err(Error("ARTIFACT_DEADLINE"));
        }
        Ok(())
    }
    /// Locator only, not permission. The committed launch request must bind this
    /// target before a producer may run; all parent IO uses the held root/handle.
    pub fn artifact_staging_path(&self) -> Result<PathBuf, Error> {
        self.artifact_owner()?;
        let database = self.root.sqlite_path()?;
        Ok(database
            .parent()
            .ok_or(Error("UNSAFE_WORKSPACE_PATH"))?
            .join(STAGE))
    }
    pub fn begin_artifact_stage(&self, launch: &LaunchIntent) -> Result<ArtifactStage, Error> {
        self.begin_bound_stage(launch, None)
    }
    pub(super) fn begin_task_artifact_stage(
        &self,
        launch: &LaunchIntent,
        name: &str,
    ) -> Result<ArtifactStage, Error> {
        self.begin_bound_stage(launch, Some(name))
    }
    fn begin_bound_stage(
        &self,
        launch: &LaunchIntent,
        output: Option<&str>,
    ) -> Result<ArtifactStage, Error> {
        self.artifact_owner()?;
        if launch.owner_stamp() != &self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let body = launch::read_body(&self.connection, self.profile, launch.id())?;
        if body["state"] != "INTENT" {
            return Err(Error("ARTIFACT_STAGE_ORDER"));
        }
        let operation = read_operation::Operation::begin_at_root(
            &self.connection,
            self.profile,
            &self.root,
            Instant::now(),
        )?;
        let expected = stage_registration::expected(&self.connection, self.profile, &body, output);
        let (locator, byte_limit) = operation.finish(&self.connection, expected)?;
        self.root
            .filesystem(usize::try_from(byte_limit).map_err(|_| Error("RESOURCE_LIMIT"))?)?;
        let file: File = match fs::openat(
            &self.root.file,
            locator.as_str(),
            OFlags::RDWR
                | OFlags::CREATE
                | OFlags::EXCL
                | OFlags::NOFOLLOW
                | OFlags::CLOEXEC
                | OFlags::NONBLOCK,
            Mode::from_raw_mode(0o600),
        ) {
            Ok(fd) => fd.into(),
            Err(rustix::io::Errno::EXIST) => return Err(Error("ARTIFACT_STAGE_BUSY")),
            Err(error) => return Err(io_error(error)),
        };
        let info = metadata(&file)?;
        self.root.sync()?;
        Ok(ArtifactStage {
            file,
            root: self
                .root
                .file
                .try_clone()
                .map_err(|_| Error("ARTIFACT_IO"))?,
            launch_id: launch.id().to_owned(),
            owner: self.stamp.clone(),
            inode: (info.dev(), info.ino()),
            registration_sequence: None,
            locator,
            output_name: output.map(str::to_owned),
            byte_limit,
        })
    }

    /// Consume the native creation handle only after recording its synced local
    /// identity. Failed registration retains the file without granting authority.
    pub fn register_artifact_stage(
        &mut self,
        mut stage: ArtifactStage,
        launch: &LaunchIntent,
    ) -> Result<ArtifactStage, Error> {
        self.artifact_owner()?;
        let root = self
            .root
            .file
            .metadata()
            .map_err(|_| Error("ARTIFACT_IO"))?;
        let selected = stage.root.metadata().map_err(|_| Error("ARTIFACT_IO"))?;
        let info = metadata(&stage.file)?;
        if launch.owner_stamp() != &self.stamp
            || stage.owner != self.stamp
            || stage.launch_id != launch.id()
            || stage.inode != (info.dev(), info.ino())
            || (root.dev(), root.ino()) != (selected.dev(), selected.ino())
        {
            return Err(Error("ARTIFACT_STAGE_BINDING"));
        }
        stage_entry(&self.root, &stage.file, &stage.locator)?;
        stage.file.sync_all().map_err(|_| Error("ARTIFACT_IO"))?;
        self.root.sync()?;
        admit_write(&self.root, &self.connection, self.profile)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if stamp(&tx)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let launch_body = launch::read_body(&tx, self.profile, launch.id())?;
        if launch_body["state"] != "INTENT" {
            return Err(Error("ARTIFACT_STAGE_ORDER"));
        }
        if stage_registration::load_slot_at_root(
            &tx,
            &self.root,
            self.profile,
            &launch_body,
            stage.output_name.as_deref(),
            i64::MAX,
        )?
        .is_some()
        {
            return Err(Error("ARTIFACT_STAGE_ALREADY_REGISTERED"));
        }
        let mut current = state(&tx)?;
        let next = flow_model::worker::unsigned(
            current["last_sequence"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
        )?
        .checked_add(1)
        .and_then(|n| i64::try_from(n).ok())
        .ok_or(Error("RESOURCE_LIMIT"))?;
        let body = object!({"launch_id":launch.id(),"launch_request_digest":launch_body["request_digest"],
            "profile_id":self.profile.profile_id,"incarnation":self.stamp.incarnation,"owner_generation":self.stamp.generation.to_string(),
            "locator":stage.locator,"output_name":stage.output_name,"byte_limit":stage.byte_limit.to_string(),"root_device":root.dev().to_string(),"root_inode":root.ino().to_string(),
            "device":info.dev().to_string(),"inode":info.ino().to_string(),"committed_sequence":next.to_string()});
        current["last_sequence"] = next.to_string().into();
        let budget = canonical(&body, self.profile)?
            .len()
            .checked_mul(2)
            .and_then(|n| n.checked_add(canonical(&current, self.profile).ok()?.len()))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if budget > self.profile.limit("transaction_batch_bytes")?
            || self.profile.limit("transaction_batch_events")? < 1
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        stage_entry(&self.root, &stage.file, &stage.locator)?;
        fact(
            &tx,
            next,
            &self.stamp,
            &stage_registration::entity(&launch_body, stage.output_name.as_deref(), self.profile)?,
            stage_registration::KIND,
            &body,
            self.profile,
        )?;
        tx.execute(
            "UPDATE workspace_header SET last_sequence=?1 WHERE singleton=1",
            [next],
        )
        .map_err(db_error)?;
        projection(&tx, "workspace", next, &current, self.profile)?;
        tx.commit().map_err(db_error)?;
        self.root.validate_database_files()?;
        stage.registration_sequence = Some(next.to_string());
        Ok(stage)
    }
    /// Trusted native writer boundary: only a matching durable local-exit fact
    /// authorizes final verification. Worker strings/early hashes do not do so.
    /// Successful installation produces a durable orphan, never a ResultRef.
    pub fn install_unreferenced_blob(
        &self,
        stage: ArtifactStage,
        launch: &LaunchIntent,
        expected_digest: &str,
    ) -> Result<Value, Error> {
        Ok(self.install_blob(stage, launch, expected_digest)?.report())
    }
    pub fn install_blob(
        &self,
        stage: ArtifactStage,
        launch: &LaunchIntent,
        expected_digest: &str,
    ) -> Result<InstalledBlob, Error> {
        object_name(expected_digest)?;
        self.install_blob_inner(stage, launch, Some(expected_digest), |_, _, _| Ok(()))
    }
    /// Derive identity from final bytes after the same registered-writer boundary.
    pub fn install_computed_blob(
        &self,
        stage: ArtifactStage,
        launch: &LaunchIntent,
    ) -> Result<InstalledBlob, Error> {
        self.install_blob_inner(stage, launch, None, |_, _, _| Ok(()))
    }
    /// A trusted native validator examines the same owned stage, after durable
    /// quiescence and before hashing. The stability interval covers validation
    /// and hashing together. Secret bytes remain private to the caller.
    pub fn install_validated_computed_blob(
        &self,
        stage: ArtifactStage,
        launch: &LaunchIntent,
        validate: impl FnOnce(&mut File, usize, std::time::Instant) -> Result<(), Error>,
    ) -> Result<InstalledBlob, Error> {
        self.install_blob_inner(stage, launch, None, validate)
    }
    /// Trusted native cleanup only: the caller must first observe all owned
    /// writers stopped. This clears no path selected by Python and grants no
    /// terminal receipt, reservation release or acceptance authority.
    pub fn clear_private_task_stage_after_stop(
        &self,
        stage: &ArtifactStage,
        launch: &LaunchIntent,
    ) -> Result<(), Error> {
        self.artifact_owner()?;
        let root = self
            .root
            .file
            .metadata()
            .map_err(|_| Error("SENSITIVE_STAGE_CLEANUP_FAILED"))?;
        let selected = stage
            .root
            .metadata()
            .map_err(|_| Error("SENSITIVE_STAGE_CLEANUP_FAILED"))?;
        let info = stage
            .file
            .metadata()
            .map_err(|_| Error("SENSITIVE_STAGE_CLEANUP_FAILED"))?;
        if stage.owner != self.stamp
            || stage.launch_id != launch.id()
            || launch.owner_stamp() != &self.stamp
            || (root.dev(), root.ino()) != (selected.dev(), selected.ino())
            || (info.dev(), info.ino()) != stage.inode
            || !info.is_file()
            || info.nlink() > 1
            || info.uid() != rustix::process::geteuid().as_raw()
        {
            return Err(Error("SENSITIVE_STAGE_CLEANUP_FAILED"));
        }
        stage
            .file
            .set_len(0)
            .map_err(|_| Error("SENSITIVE_STAGE_CLEANUP_FAILED"))?;
        stage
            .file
            .sync_all()
            .map_err(|_| Error("SENSITIVE_STAGE_CLEANUP_FAILED"))
    }

    /// Preflight every managed private stage, including failed/omitted outputs,
    /// before moving any stage into installation or retained-output ownership.
    /// Successful files are validated again inside their installation interval.
    pub fn validate_private_task_stage(
        &self,
        stage: &mut ArtifactStage,
        launch: &LaunchIntent,
        validate: impl FnOnce(&mut File, usize, Instant) -> Result<(), Error>,
    ) -> Result<(), Error> {
        self.artifact_owner()?;
        if stage.owner != self.stamp
            || stage.launch_id != launch.id()
            || launch.owner_stamp() != &self.stamp
        {
            return Err(Error("ARTIFACT_STAGE_BINDING"));
        }
        let body = launch::read_body(&self.connection, self.profile, launch.id())?;
        if body["state"] != "QUIESCENT" {
            return Err(Error("ARTIFACT_WRITERS_NOT_QUIESCENT"));
        }
        stage_entry(&self.root, &stage.file, &stage.locator)?;
        let stable = metadata(&stage.file)?;
        validate(
            &mut stage.file,
            usize::try_from(stage.byte_limit).map_err(|_| Error("RESOURCE_LIMIT"))?,
            self.artifact_deadline()?,
        )?;
        if !unchanged(&stable, &metadata(&stage.file)?) {
            return Err(Error("ARTIFACT_CHANGED_DURING_VERIFY"));
        }
        Ok(())
    }
    fn install_blob_inner(
        &self,
        mut stage: ArtifactStage,
        launch: &LaunchIntent,
        expected_digest: Option<&str>,
        validate: impl FnOnce(&mut File, usize, std::time::Instant) -> Result<(), Error>,
    ) -> Result<InstalledBlob, Error> {
        // Phase 1: owner/root/inode, durable writer quiescence and registered
        // stage authority. No namespace mutation or Result is granted here.
        self.artifact_owner()?;
        if stage.owner != self.stamp
            || launch.owner_stamp() != &self.stamp
            || stage.launch_id != launch.id()
        {
            return Err(Error("ARTIFACT_STAGE_BINDING"));
        }
        let root = self
            .root
            .file
            .metadata()
            .map_err(|_| Error("ARTIFACT_IO"))?;
        let selected = stage.root.metadata().map_err(|_| Error("ARTIFACT_IO"))?;
        let info = metadata(&stage.file)?;
        if (root.dev(), root.ino()) != (selected.dev(), selected.ino())
            || (info.dev(), info.ino()) != stage.inode
        {
            return Err(Error("ARTIFACT_STAGE_BINDING"));
        }
        let body = launch::read_body(&self.connection, self.profile, launch.id())?;
        if body["state"] != "QUIESCENT" {
            return Err(Error("ARTIFACT_WRITERS_NOT_QUIESCENT"));
        }
        if body["observed_exit"]["exit_code"] != 0 || !body["observed_exit"]["signal"].is_null() {
            return Err(Error("OUTPUT_PRODUCER_FAILED"));
        }
        stage_entry(&self.root, &stage.file, &stage.locator)?;
        let binding = stage_registration::require_current_slot(
            &self.connection,
            &self.root,
            self.profile,
            &body,
            stage.output_name.as_deref(),
        )?;
        if stage.registration_sequence.as_deref() != binding["committed_sequence"].as_str() {
            return Err(Error("ARTIFACT_STAGE_BINDING"));
        }
        let stable = metadata(&stage.file)?;
        // Phase 2: native validation and final hashing cover one stable owned
        // file. Only explicit private-stage denial may truncate these bytes.
        if let Err(error) = validate(
            &mut stage.file,
            usize::try_from(stage.byte_limit).map_err(|_| Error("RESOURCE_LIMIT"))?,
            self.artifact_deadline()?,
        ) {
            if error.0 == "SECRET_OUTPUT_REFUSED" {
                // Clear only this owned managed stage after quiescence. This is
                // logical truncation, not physical-erasure or arbitrary-code
                // non-exfiltration. Failure to clear is an explicit blocker.
                stage
                    .file
                    .set_len(0)
                    .map_err(|_| Error("SENSITIVE_STAGE_CLEANUP_FAILED"))?;
                stage
                    .file
                    .sync_all()
                    .map_err(|_| Error("SENSITIVE_STAGE_CLEANUP_FAILED"))?;
            }
            return Err(error);
        }
        if !unchanged(&stable, &metadata(&stage.file)?) {
            return Err(Error("ARTIFACT_CHANGED_DURING_VERIFY"));
        }
        let (actual, size) = verify_file(
            &mut stage.file,
            usize::try_from(stage.byte_limit).map_err(|_| Error("RESOURCE_LIMIT"))?,
            self.artifact_deadline()?,
        )?;
        if expected_digest.is_some_and(|expected| actual != expected) {
            return Err(Error("ARTIFACT_DIGEST_MISMATCH"));
        }
        let name = object_name(&actual)?;
        if retention_state::enabled(&self.connection, self.profile)?
            && retention_state::blob(
                &self.connection,
                self.profile,
                &actual,
                publication::cut(&self.connection)?,
            )?
            .is_some_and(|state| state.availability == retention_state::BlobAvailability::Deleting)
        {
            return Err(Error("DELETION_PENDING"));
        }
        stage.file.sync_all().map_err(|_| Error("ARTIFACT_IO"))?;
        if !unchanged(&stable, &metadata(&stage.file)?) {
            return Err(Error("ARTIFACT_CHANGED_DURING_VERIFY"));
        }
        stage_entry(&self.root, &stage.file, &stage.locator)?;
        self.artifact_owner()?;
        // Phase 3: first namespace mutation. NOREPLACE either installs this
        // inode or verifies an equal object before unlinking only this stage.
        // Errors after either syscall may leave an object without a capability.
        let (reused, installed) = match fs::renameat_with(
            &self.root.file,
            stage.locator.as_str(),
            &self.root.file,
            name.as_str(),
            RenameFlags::NOREPLACE,
        ) {
            Ok(()) => {
                let installed = metadata(&stage.file)?;
                if (
                    stable.dev(),
                    stable.ino(),
                    stable.len(),
                    stable.mtime(),
                    stable.mtime_nsec(),
                ) != (
                    installed.dev(),
                    installed.ino(),
                    installed.len(),
                    installed.mtime(),
                    installed.mtime_nsec(),
                ) {
                    return Err(Error("ARTIFACT_INSTALL_REPLACED"));
                }
                (false, installed)
            }
            Err(rustix::io::Errno::EXIST) => {
                let mut existing = self
                    .root
                    .open_file(&name, false, false)?
                    .ok_or(Error("ARTIFACT_IO"))?;
                let stable_existing = metadata(&existing)?;
                let verified = verify_file(
                    &mut existing,
                    self.profile.limit("staging_bytes")?,
                    self.artifact_deadline()?,
                )?;
                if verified != (actual.clone(), size) {
                    return Err(Error("ARTIFACT_OBJECT_COLLISION"));
                }
                existing.sync_all().map_err(|_| Error("ARTIFACT_IO"))?;
                if !unchanged(&stable_existing, &metadata(&existing)?) {
                    return Err(Error("ARTIFACT_CHANGED_DURING_VERIFY"));
                }
                stage_entry(&self.root, &stage.file, &stage.locator)?;
                fs::unlinkat(&self.root.file, stage.locator.as_str(), AtFlags::empty())
                    .map_err(io_error)?;
                (true, stable_existing)
            }
            Err(error) if crate::storage_capability::unsupported_operation(error) => {
                return Err(crate::storage_capability::UNSUPPORTED);
            }
            Err(error) => return Err(io_error(error)),
        };
        self.root.sync()?;
        self.artifact_owner()?;
        // Phase 4: acknowledge only after directory durability and final-entry
        // identity. InstalledBlob is still unreferenced; completion owns the
        // separate metadata transaction. No error cleanup deletes installed data.
        let final_entry = self
            .root
            .open_file(&name, false, false)?
            .ok_or(Error("ARTIFACT_INSTALL_REPLACED"))?;
        if !unchanged(&installed, &metadata(&final_entry)?) {
            return Err(Error("ARTIFACT_INSTALL_REPLACED"));
        }
        retention_state::installed(self, &actual, &final_entry, launch.id())?;
        let report = object!({"blob_digest":actual,"byte_count":size.to_string(),"content_state":"DURABLE_UNREFERENCED",
            "existing_object_verified":reused,"final_bytes_hashed":size.to_string(),"buffer_bytes":BUFFER.to_string(),
            "existing_bytes_hashed":if reused {size.to_string()} else {"0".to_owned()},
            "hash_scope":"FINAL_STAGE_AND_EQUAL_OBJECT_VERIFICATION",
            "result_record":"NOT_COMMITTED","publication":"NOT_PUBLISHED"});
        Ok(InstalledBlob {
            file: final_entry,
            root: self
                .root
                .file
                .try_clone()
                .map_err(|_| Error("ARTIFACT_IO"))?,
            launch_id: launch.id().to_owned(),
            owner: self.stamp.clone(),
            digest: actual,
            count: size,
            installed,
            output_name: stage.output_name,
            registration_sequence: stage
                .registration_sequence
                .ok_or(Error("ARTIFACT_STAGE_UNREGISTERED"))?,
            report,
        })
    }

    pub fn retain_task_stage(
        &self,
        stage: ArtifactStage,
        launch: &LaunchIntent,
    ) -> Result<RetainedTaskStage, Error> {
        self.artifact_owner()?;
        let output = stage
            .output_name
            .as_deref()
            .ok_or(Error("ARTIFACT_STAGE_BINDING"))?;
        let current = launch::read_body(&self.connection, self.profile, launch.id())?;
        if current["state"] != "QUIESCENT"
            || stage.owner != self.stamp
            || stage.launch_id != launch.id()
            || launch.owner_stamp() != &self.stamp
        {
            return Err(Error("ARTIFACT_WRITERS_NOT_QUIESCENT"));
        }
        let binding = stage_registration::require_current_slot(
            &self.connection,
            &self.root,
            self.profile,
            &current,
            Some(output),
        )?;
        if stage.registration_sequence.as_deref() != binding["committed_sequence"].as_str() {
            return Err(Error("ARTIFACT_STAGE_BINDING"));
        }
        stage_entry(&self.root, &stage.file, &stage.locator)?;
        let info = metadata(&stage.file)?;
        if (info.dev(), info.ino()) != stage.inode || info.len() > stage.byte_limit {
            return Err(Error("ARTIFACT_STAGE_BINDING"));
        }
        stage.file.sync_all().map_err(|_| Error("ARTIFACT_IO"))?;
        self.root.sync()?;
        Ok(RetainedTaskStage {
            file: stage.file,
            root: stage.root,
            owner: stage.owner,
            launch_id: stage.launch_id,
            output_name: stage.output_name.ok_or(Error("ARTIFACT_STAGE_BINDING"))?,
            locator: stage.locator,
            registration_sequence: stage
                .registration_sequence
                .ok_or(Error("ARTIFACT_STAGE_UNREGISTERED"))?,
            info,
        })
    }

    pub(super) fn verify_retained_task_stage(
        &self,
        stage: &RetainedTaskStage,
    ) -> Result<(), Error> {
        self.artifact_owner()?;
        let root = self
            .root
            .file
            .metadata()
            .map_err(|_| Error("ARTIFACT_IO"))?;
        let selected = stage.root.metadata().map_err(|_| Error("ARTIFACT_IO"))?;
        if stage.owner != self.stamp || (root.dev(), root.ino()) != (selected.dev(), selected.ino())
        {
            return Err(Error("ARTIFACT_STAGE_BINDING"));
        }
        stage_entry(&self.root, &stage.file, &stage.locator)?;
        if !unchanged(&stage.info, &metadata(&stage.file)?) {
            return Err(Error("ARTIFACT_STAGE_BINDING"));
        }
        Ok(())
    }

    pub(super) fn verify_installed_blob(&self, blob: &mut InstalledBlob) -> Result<(), Error> {
        self.artifact_owner()?;
        retention_state::check_available(&self.connection, self.profile, &blob.digest)?;
        let expected = self
            .root
            .file
            .metadata()
            .map_err(|_| Error("ARTIFACT_IO"))?;
        let actual = blob.root.metadata().map_err(|_| Error("ARTIFACT_IO"))?;
        if blob.owner != self.stamp
            || (expected.dev(), expected.ino()) != (actual.dev(), actual.ino())
        {
            return Err(Error("ARTIFACT_STAGE_BINDING"));
        }
        let entry = self
            .root
            .open_file(&object_name(&blob.digest)?, false, false)?
            .ok_or(Error("ARTIFACT_UNAVAILABLE"))?;
        if !unchanged(&blob.installed, &metadata(&entry)?)
            || !unchanged(&blob.installed, &metadata(&blob.file)?)
        {
            return Err(Error("ARTIFACT_INSTALL_REPLACED"));
        }
        if verify_file(
            &mut blob.file,
            self.profile.limit("staging_bytes")?,
            self.artifact_deadline()?,
        )? != (blob.digest.clone(), blob.count)
        {
            return Err(Error("CORRUPT_ARTIFACT"));
        }
        Ok(())
    }
}

/// Shared physical inspection. Calling this does not acquire ownership or turn
/// the returned metadata into a worker grant; Store/Snapshot guard their scope.
pub(super) fn inspect_file_inputs(
    connection: &Connection,
    root: &Root,
    profile: &OperationalProfile,
    provenance: &Value,
    deadline: Instant,
) -> Result<Value, Error> {
    let cap = profile.limit("staging_bytes")?;
    let mut bindings = serde_json::Map::new();
    let mut total = 0u64;
    for (input, proof) in provenance.as_object().ok_or(Error("CORRUPT_STORE"))? {
        if proof.get("codec").is_none() {
            continue;
        }
        if proof["codec"] != "file" {
            return Err(Error("UNSUPPORTED_DATA_RESULT"));
        }
        let count = flow_model::worker::unsigned(
            proof["byte_count"].as_str().ok_or(Error("CORRUPT_STORE"))?,
        )?;
        total = total
            .checked_add(count)
            .filter(|n| *n <= cap as u64)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let digest = proof["blob_digest"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let name = object_name(digest)?;
        retention_state::check_available(connection, profile, digest)?;
        let mut file = root
            .open_file(&name, false, false)?
            .ok_or(Error("ARTIFACT_UNAVAILABLE"))?;
        let before = metadata(&file)?;
        if before.len() != count {
            return Err(Error("CORRUPT_ARTIFACT"));
        }
        if verify_file(
            &mut file,
            usize::try_from(count).map_err(|_| Error("RESOURCE_LIMIT"))?,
            deadline,
        )? != (digest.to_owned(), count)
        {
            return Err(Error("CORRUPT_ARTIFACT"));
        }
        let current = root
            .open_file(&name, false, false)?
            .ok_or(Error("ARTIFACT_UNAVAILABLE"))?;
        if !unchanged(&before, &metadata(&current)?) {
            return Err(Error("ARTIFACT_CHANGED_DURING_VERIFY"));
        }
        let path = root
            .sqlite_path()?
            .parent()
            .ok_or(Error("UNSAFE_WORKSPACE_PATH"))?
            .join(&name);
        bindings.insert(input.clone(),object!({"result_id":proof["result_id"],"blob_digest":digest,"byte_count":count.to_string(),"path":path,"device":before.dev().to_string(),"inode":before.ino().to_string(),
            "mtime_ns":(i128::from(before.mtime())*1_000_000_000+i128::from(before.mtime_nsec())).to_string(),"ctime_ns":(i128::from(before.ctime())*1_000_000_000+i128::from(before.ctime_nsec())).to_string()}));
    }
    Ok(Value::Object(bindings))
}

pub(super) fn pending_files(root: &Root, digest: &str) -> Result<Value, Error> {
    let observe = |name: &str, attribution: &str| -> Result<Value, Error> {
        let Some(file) = root.open_file(name, false, false)? else {
            return Ok(
                object!({"locator":name,"state":"ABSENT","attribution":attribution,"content_verification":"NOT_RUN"}),
            );
        };
        let info = metadata(&file)?;
        Ok(
            object!({"locator":name,"state":"PRESENT_UNVERIFIED","attribution":attribution,
            "content_verification":"NOT_RUN","byte_count":info.len().to_string(),
            "device":info.dev().to_string(),"inode":info.ino().to_string()}),
        )
    };
    Ok(object!({"stage":observe(STAGE,"UNPROVEN_CURRENT_SLOT")?,
        "expected_blob":observe(&object_name(digest)?,"EXPECTED_DIGEST_LOCATOR_ONLY")?}))
}

impl Snapshot<'_> {
    /// Observe exact bytes now, not a grant or proof of a committed reference.
    /// Resolves only within this snapshot's managed workspace root.
    pub fn verify_local_artifact(&self, reference: &ArtifactRef) -> Result<(), Error> {
        self.check_local_artifact(reference, |_| Ok(()))
    }

    pub(super) fn stage_local_artifact(
        &self,
        reference: &ArtifactRef,
        limit: u64,
    ) -> Result<Vec<u8>, Error> {
        let size = usize::try_from(reference.byte_count()).map_err(|_| Error("RESOURCE_LIMIT"))?;
        if reference.byte_count() > limit {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(size)
            .map_err(|_| Error("RESOURCE_LIMIT"))?;
        self.check_local_artifact(reference, |chunk| {
            bytes.extend_from_slice(chunk);
            Ok(())
        })?;
        Ok(bytes)
    }

    fn check_local_artifact(
        &self,
        reference: &ArtifactRef,
        capture: impl FnMut(&[u8]) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let name = reference
            .local_blob_name()
            .ok_or(Error("ARTIFACT_BACKEND_MISMATCH"))?;
        self._guard.verify(&self._root)?;
        let workspace_id: String = self
            .connection
            .query_row(
                "SELECT workspace_id FROM workspace_header WHERE singleton=1",
                [],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        if reference.workspace_id() != workspace_id {
            return Err(Error("ARTIFACT_WORKSPACE_MISMATCH"));
        }
        let deadline = self.artifact_read_deadline()?;
        let cap = self.profile.limit("staging_bytes")? as u64;
        if reference.byte_count() > cap {
            return Err(Error("RESOURCE_LIMIT"));
        }
        retention_state::check_available(&self.connection, self.profile, reference.blob_digest())?;
        let mut file = self
            ._root
            .open_file(&name, false, false)?
            .ok_or(Error("ARTIFACT_UNAVAILABLE"))?;
        let before = metadata(&file)?;
        if before.len() != reference.byte_count() {
            return Err(Error("ARTIFACT_LENGTH_MISMATCH"));
        }
        crate::artifact_verification::verify_stream(reference, &mut file, cap, deadline, capture)?;
        let current = self
            ._root
            .open_file(&name, false, false)?
            .ok_or(Error("ARTIFACT_UNAVAILABLE"))?;
        if !unchanged(&before, &metadata(&file)?) || !unchanged(&before, &metadata(&current)?) {
            return Err(Error("ARTIFACT_CHANGED_DURING_VERIFY"));
        }
        if crate::deadline_clock::now() >= deadline {
            return Err(Error("ARTIFACT_DEADLINE"));
        }
        self._guard.verify(&self._root)
    }

    fn artifact_read_deadline(&self) -> Result<Instant, Error> {
        let deadline = self
            .opened_at
            .checked_add(std::time::Duration::from_millis(
                u64::try_from(self.profile.limit("reader_lifetime_ms")?)
                    .map_err(|_| Error("RESOURCE_LIMIT"))?,
            ))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if crate::deadline_clock::now() >= deadline {
            return Err(Error("ARTIFACT_DEADLINE"));
        }
        Ok(deadline)
    }

    pub fn inspect_unreferenced_blob(&self, digest: &str) -> Result<Value, Error> {
        self._guard.verify(&self._root)?;
        retention_state::check_available(&self.connection, self.profile, digest)?;
        let name = object_name(digest)?;
        let deadline = self.artifact_read_deadline()?;
        let mut file = self
            ._root
            .open_file(&name, false, false)?
            .ok_or(Error("ARTIFACT_UNAVAILABLE"))?;
        let (actual, size) =
            verify_file(&mut file, self.profile.limit("staging_bytes")?, deadline)?;
        if actual != digest {
            return Err(Error("CORRUPT_ARTIFACT"));
        }
        Ok(
            object!({"blob_digest":actual,"byte_count":size.to_string(),"integrity":"VERIFIED_NOW","metadata_reference":"NOT_IMPLEMENTED"}),
        )
    }
}
