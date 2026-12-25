//! One confirmed managed blob per invocation. DELETING precedes unlink; only
//! directory durability permits an ERASED tombstone. Dropping never rolls back
//! availability or deletes a file. Recovery uses the original confirmation.
use super::*;
use retention_state::{BlobAvailability, BlobState, FileIdentity};
use serde::{Deserialize, Serialize};
use std::time::Instant;

#[cfg(test)]
#[path = "deletion_tests.rs"]
mod tests;
#[cfg(test)]
thread_local! {
    static IO_FAULT: std::cell::Cell<&'static str> = const { std::cell::Cell::new("") };
}
#[cfg(test)]
fn io_fault(point: &str) -> bool {
    IO_FAULT.with(|fault| {
        if fault.get() == point {
            fault.set("");
            true
        } else {
            false
        }
    })
}

/// Elapses the operation's deadline before its next SQLite step, so that step
/// is interrupted by the operation's own meter.
#[cfg(test)]
fn expire_at(point: &str, connection: &Connection) {
    if io_fault(point) {
        read_operation::advance_clock_to_deadline_for_test(connection);
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeletionPreview {
    pub workspace_id: String,
    pub incarnation: String,
    pub profile_id: String,
    pub cut: i64,
    pub digest: String,
    pub byte_count: u64,
    pub protected_by: Vec<String>,
    pub capability_loss: Vec<String>,
    pub not_erased: Vec<String>,
    pub confirmation: String,
    file: FileIdentity,
}
impl DeletionPreview {
    fn seal(&self, p: &OperationalProfile) -> Result<String, Error> {
        // Admit the complete caller-owned representation before cloning it.
        let mut bytes = 1024usize;
        for text in [
            &self.workspace_id,
            &self.incarnation,
            &self.profile_id,
            &self.digest,
            &self.confirmation,
        ]
        .into_iter()
        .chain(self.protected_by.iter())
        .chain(self.capability_loss.iter())
        .chain(self.not_erased.iter())
        {
            bytes = bytes
                .checked_add(text.len().checked_mul(4).ok_or(Error("RESOURCE_LIMIT"))?)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            if bytes > p.limits.bytes {
                return Err(Error("RESOURCE_LIMIT"));
            }
        }
        if self.cut < 1
            || self.capability_loss
                != [
                    "PAYLOAD_INSPECTION",
                    "REPLAY_USING_THIS_BLOB",
                    "REUSE_USING_THIS_BLOB",
                ]
            || self.not_erased
                != [
                    "EXPORTS",
                    "BACKUPS",
                    "EXTERNAL_STORES",
                    "USER_AND_DEVICE_COPIES",
                ]
        {
            return Err(Error("INVALID_DELETION_PREVIEW"));
        }
        let mut unsigned = self.clone();
        unsigned.confirmation.clear();
        Ok(identity::blob_digest(&canonical(
            &serde_json::to_value(unsigned).map_err(|_| Error("ENCODE_FAILED"))?,
            p,
        )?))
    }
}

impl Snapshot<'_> {
    pub fn deletion_preview(&self, digest: &str) -> Result<DeletionPreview, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            self._guard.verify(&self._root)?;
            retention_state::require(&self.connection, self.profile)?;
            if publication::cut(&self.connection)? != self.cut {
                return Err(Error("RETENTION_CUT_CHANGED"));
            }
            let state = retention_state::blob(&self.connection, self.profile, digest, self.cut)?
                .ok_or(Error("ARTIFACT_UNREGISTERED"))?;
            if state.availability != BlobAvailability::AvailableVerified {
                return Err(Error("ARTIFACT_UNAVAILABLE"));
            }
            let file = self
                ._root
                .open_file(&artifacts::object_name(digest)?, false, false)?
                .ok_or(Error("ARTIFACT_UNAVAILABLE"))?;
            if FileIdentity::observe(&file)? != state.file {
                return Err(Error("ARTIFACT_INSTALL_REPLACED"));
            }
            let protected_by =
                retention::protected(&operation, &self.connection, self.profile, self.cut, digest)?;
            let mut preview = DeletionPreview {
                workspace_id: self.header["workspace_id"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?
                    .into(),
                incarnation: self.header["incarnation"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?
                    .into(),
                profile_id: self.profile.profile_id.clone(),
                cut: self.cut,
                digest: digest.into(),
                byte_count: state.file.bytes,
                protected_by,
                capability_loss: vec![
                    "PAYLOAD_INSPECTION".into(),
                    "REPLAY_USING_THIS_BLOB".into(),
                    "REUSE_USING_THIS_BLOB".into(),
                ],
                not_erased: vec![
                    "EXPORTS".into(),
                    "BACKUPS".into(),
                    "EXTERNAL_STORES".into(),
                    "USER_AND_DEVICE_COPIES".into(),
                ],
                confirmation: String::new(),
                file: state.file,
            };
            preview.confirmation = preview.seal(self.profile)?;
            read_operation::response(
                self.profile,
                &serde_json::to_value(&preview).map_err(|_| Error("ENCODE_FAILED"))?,
            )?;
            Ok(preview)
        })();
        operation.finish(&self.connection, result)
    }

    /// Current availability is distinct from immutable producer observations.
    pub fn blob_availability(&self, digest: &str) -> Result<Value, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            self._guard.verify(&self._root)?;
            retention_state::require(&self.connection, self.profile)?;
            let state = retention_state::blob(
                &self.connection,
                self.profile,
                digest,
                publication::cut(&self.connection)?,
            )?
            .ok_or(Error("ARTIFACT_UNREGISTERED"))?;
            Ok(
                object!({"blob_digest":digest,"current_availability":state.availability,"availability_scope":"CURRENT_NOT_PRODUCER_HISTORY","deletion_confirmation":state.deletion,"byte_integrity":"NOT_CHECKED_BY_METADATA_QUERY","secure_erasure":false}),
            )
        })();
        operation.finish(&self.connection, result)
    }
}

pub struct BlobDeletion<'p> {
    // Operation is dropped before its stable-address connection. The same
    // allowance covers open, final root proof and every durable deletion step.
    operation: Option<read_operation::Operation>,
    connection: Box<Connection>,
    guard: ContentGuard,
    owner: Owner,
    root: Root,
    profile: &'p OperationalProfile,
    stamp: OwnerStamp,
    state: BlobState,
    started: Instant,
}

impl<'p> BlobDeletion<'p> {
    /// Acquires the existing sole writer and exclusive content lock. A preview
    /// is never authority by itself: current roots and file identity are proved
    /// again before committing the unavailable intent.
    pub fn confirm(
        path: &Path,
        p: &'p OperationalProfile,
        preview: &DeletionPreview,
        confirmation: &str,
    ) -> Result<Self, Error> {
        if preview.confirmation != confirmation || preview.seal(p)? != confirmation {
            return Err(Error("RETENTION_CONFIRMATION_REQUIRED"));
        }
        if !preview.protected_by.is_empty() {
            return Err(Error("CONTENT_PROTECTED"));
        }
        let mut work = Self::open(path, p, &preview.digest)?;
        let result = (|| {
            let header = header(&work.root, p)?.ok_or(Error("INCOMPLETE_WORKSPACE"))?;
            if header["workspace_id"] != preview.workspace_id
                || header["incarnation"] != preview.incarnation
                || p.profile_id != preview.profile_id
            {
                return Err(Error("RETENTION_WORKSPACE_MISMATCH"));
            }
            if work.state.availability != BlobAvailability::AvailableVerified {
                return Err(Error("DELETION_PENDING"));
            }
            let cut = publication::cut(&work.connection)?;
            let reasons = retention::protected(
                work.operation
                    .as_ref()
                    .ok_or(Error("INVALID_READ_OPERATION"))?,
                &work.connection,
                p,
                cut,
                &preview.digest,
            )?;
            if !reasons.is_empty() {
                return Err(Error("CONTENT_PROTECTED"));
            }
            if cut != preview.cut {
                return Err(Error("STALE_RETENTION_PREVIEW"));
            }
            if preview.file != work.state.file || preview.byte_count != work.state.file.bytes {
                return Err(Error("ARTIFACT_INSTALL_REPLACED"));
            }
            work.verify_file(true)?;
            #[cfg(test)]
            expire_at("deadline", &work.connection);
            work.stamp = acquire_generation(&work.root, &work.owner, &mut work.connection, p)?;
            work.state.availability = BlobAvailability::Deleting;
            work.state.deletion = Some(confirmation.into());
            work.commit_state()?;
            work.check()
        })();
        work.bounded(result)?;
        Ok(work)
    }

    pub fn resume(
        path: &Path,
        p: &'p OperationalProfile,
        digest: &str,
        confirmation: &str,
    ) -> Result<Self, Error> {
        let mut work = Self::open(path, p, digest)?;
        if work.state.deletion.as_deref() != Some(confirmation)
            || work.state.availability == BlobAvailability::AvailableVerified
        {
            return Err(Error("RETENTION_CONFIRMATION_REQUIRED"));
        }
        #[cfg(test)]
        expire_at("deadline", &work.connection);
        let stamp = acquire_generation(&work.root, &work.owner, &mut work.connection, p);
        work.stamp = work.bounded(stamp)?;
        Ok(work)
    }

    fn open(path: &Path, p: &'p OperationalProfile, digest: &str) -> Result<Self, Error> {
        let started = Instant::now();
        admit(p)?;
        artifacts::object_name(digest)?;
        let root = Root::open(path, false)?;
        root.filesystem(0)?;
        let owner = Owner::acquire(&root, false)?;
        owner.verify(&root)?;
        let guard = ContentGuard::exclusive(&root)?;
        guard.verify(&root)?;
        let header = header(&root, p)?.ok_or(Error("INCOMPLETE_WORKSPACE"))?;
        if header["profile_id"] != p.profile_id {
            return Err(Error("PROFILE_CONFLICT"));
        }
        root.validate_database_files()?;
        let connection = Box::new(sqlite::connect(&root.sqlite_path()?, p, true, false)?);
        sqlite::validate_schema(&connection)?;
        check_header(&connection, &header, p)?;
        let operation = read_operation::Operation::begin_at_root(&connection, p, &root, started)?;
        let result = (|| {
            retention_state::require(&connection, p)?;
            retention_state::blob(&connection, p, digest, publication::cut(&connection)?)?
                .ok_or(Error("ARTIFACT_UNREGISTERED"))
        })();
        let state = result.map_err(|error| operation.bound(error))?;
        let stamp = stamp(&connection)?;
        Ok(Self {
            operation: Some(operation),
            connection,
            guard,
            owner,
            root,
            profile: p,
            stamp,
            state,
            started,
        })
    }

    /// Every step runs under the opening operation's allowance; an error it
    /// caused (an interrupted SQLite step) reports the latched bound instead.
    fn bounded<T>(&self, result: Result<T, Error>) -> Result<T, Error> {
        result.map_err(|error| match &self.operation {
            Some(operation) => operation.bound(error),
            None => error,
        })
    }

    fn check(&self) -> Result<(), Error> {
        self.operation
            .as_ref()
            .ok_or(Error("INVALID_READ_OPERATION"))?
            .check(&self.connection)?;
        self.owner.verify(&self.root)?;
        self.guard.verify(&self.root)?;
        if crate::deadline_clock::now()
            .saturating_duration_since(self.started)
            .as_millis()
            >= self.profile.limit("invocation_deadline_ms")? as u128
        {
            return Err(Error("ARTIFACT_DEADLINE"));
        }
        if stamp(&self.connection)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        Ok(())
    }

    fn verify_file(&self, required: bool) -> Result<Option<File>, Error> {
        let file =
            self.root
                .open_file(&artifacts::object_name(&self.state.digest)?, false, false)?;
        if let Some(file) = &file {
            if FileIdentity::observe(file)? != self.state.file {
                return Err(Error("ARTIFACT_INSTALL_REPLACED"));
            }
        } else if required {
            return Err(Error("ARTIFACT_UNAVAILABLE"));
        }
        Ok(file)
    }

    fn commit_state(&self) -> Result<(), Error> {
        self.check()?;
        retention_state::append(
            &self.connection,
            &self.root,
            self.profile,
            &self.stamp,
            retention_state::BLOB,
            &self.state.digest,
            &serde_json::to_value(&self.state).map_err(|_| Error("ENCODE_FAILED"))?,
        )?;
        Ok(())
    }

    /// Actual owned unlink. Safe to repeat after a crash; surviving replacement
    /// files are refused, not adopted as the original object or deleted.
    pub fn unlink(&self) -> Result<(), Error> {
        self.bounded(self.unlink_owned())
    }

    fn unlink_owned(&self) -> Result<(), Error> {
        self.check()?;
        if self.state.availability == BlobAvailability::Erased {
            return Ok(());
        }
        if self.state.availability != BlobAvailability::Deleting {
            return Err(Error("DELETION_NOT_COMMITTED"));
        }
        let held = self.verify_file(false)?;
        if held.is_some() {
            self.verify_file(true)?;
            #[cfg(test)]
            if io_fault("unlink") {
                return Err(Error("ARTIFACT_UNLINK_FAILED"));
            }
            rustix::fs::unlinkat(
                &self.root.file,
                artifacts::object_name(&self.state.digest)?.as_str(),
                rustix::fs::AtFlags::empty(),
            )
            .map_err(|_| Error("ARTIFACT_UNLINK_FAILED"))?;
        }
        Ok(())
    }

    pub fn synchronize(&self) -> Result<(), Error> {
        self.bounded(self.synchronize_owned())
    }

    fn synchronize_owned(&self) -> Result<(), Error> {
        self.check()?;
        if self.state.availability == BlobAvailability::Erased {
            return Ok(());
        }
        if self.verify_file(false)?.is_some() {
            return Err(Error("DELETION_BYTES_REMAIN"));
        }
        #[cfg(test)]
        if io_fault("sync") {
            return Err(Error("STORAGE_IO"));
        }
        self.root.sync()
    }

    /// Rechecks absence and synchronizes again so API call ordering cannot
    /// manufacture an ERASED receipt. A failed flush leaves durable DELETING.
    pub fn finish(mut self) -> Result<Value, Error> {
        let erased = (|| {
            self.check()?;
            if self.state.availability != BlobAvailability::Erased {
                self.synchronize_owned()?;
                self.state.availability = BlobAvailability::Erased;
                self.commit_state()?;
            }
            Ok(())
        })();
        self.bounded(erased)?;
        let result = object!({"blob_digest":self.state.digest,"availability":"ERASED","confirmation":self.state.deletion,"secure_erasure":false,"not_erased":["EXPORTS","BACKUPS","EXTERNAL_STORES","USER_AND_DEVICE_COPIES"]});
        self.operation
            .take()
            .ok_or(Error("INVALID_READ_OPERATION"))?
            .finish(&self.connection, Ok(result))
    }
}
