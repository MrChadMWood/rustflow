//! A versioned inactive-only target seal and its owner-sidecar receipt.
//! Neither is an enrollment marker or an activation Handoff.

use super::*;
use crate::native_task::history_scope::catalog::packed::inactive_fixture::{
    Selection, checked_selection,
};

const FORMAT: &str = "rustflow.inactive-packed-selection/1";
const CUSTODY_FORMAT: &str = "rustflow.inactive-packed-custody/1";
const MAX_SEAL_BYTES: usize = 16 * 1024;

pub(in crate::native_task::history_scope) const IMMUTABLE_INTENT: &str = "
CREATE TRIGGER packed_custody_once BEFORE INSERT ON restore_intent
WHEN EXISTS (SELECT 1 FROM restore_intent)
BEGIN SELECT RAISE(ABORT, 'packed custody already recorded'); END;
CREATE TRIGGER packed_custody_no_update BEFORE UPDATE ON restore_intent
BEGIN SELECT RAISE(ABORT, 'immutable packed custody'); END;
CREATE TRIGGER packed_custody_no_delete BEFORE DELETE ON restore_intent
BEGIN SELECT RAISE(ABORT, 'immutable packed custody'); END;";

pub(in crate::native_task::history_scope) struct CopyPaths<'a> {
    pub native: &'a Path,
    pub destination: &'a Path,
    pub archive: &'a Path,
}

/// Kept in the original owner sidecar, not in the detached target's domain.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::native_task::history_scope) struct Receipt {
    marker: Identity,
    digest: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Custody {
    format: String,
    receipt: Receipt,
}

fn custody(guard: &ScopeGuard) -> Result<Option<Receipt>> {
    require(guard.opened.format == SidecarFormat::PackedCatalogFixture)?;
    guard.verify()?;
    preparation::no_journals(&guard.opened.control, SIDECAR)?;
    let conn = guard.opened.sidecar(OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let tx = conn.unchecked_transaction()?;
    guard.opened.verify_enrollment(&tx, &guard.binding)?;
    let bytes: Option<Vec<u8>> = tx
        .query_row(
            "SELECT intent FROM restore_intent WHERE singleton = 1",
            [],
            |r| r.get(0),
        )
        .optional()?;
    bytes
        .map(|bytes| {
            let recorded: Custody =
                serde_json::from_slice(&bytes).map_err(|_| CommandError::Format)?;
            require(recorded.format == CUSTODY_FORMAT && encode(&recorded)? == bytes)?;
            Ok(recorded.receipt)
        })
        .transpose()
}

#[derive(PartialEq, Eq, Serialize)]
struct Target {
    parent: Identity,
    inode: Identity,
    destination: Identity,
    archive: Identity,
}

#[derive(Serialize)]
struct Record<'a> {
    format: &'static str,
    enrollment: String,
    deployment: &'a Deployment,
    native: &'a Path,
    destination: &'a Path,
    archive: &'a Path,
    target: Target,
    database: String,
    run: &'a str,
    selection: Selection,
}

type Rows = [Vec<flow_model::native_history::OutcomeEvent>; 2];

impl CopyPaths<'_> {
    fn bind(&self, guard: &ScopeGuard) -> Result<(File, &str, Target)> {
        require(
            guard.opened.format == SidecarFormat::PackedCatalogFixture
                && [self.native, self.destination, self.archive]
                    .into_iter()
                    .all(exact_locator)
                && self.native != guard.opened.paths.native,
        )?;
        let parent = open_directory(self.native.parent().ok_or(CommandError::Format)?)?;
        let stat = dir_stat(&parent)?;
        require(stat.st_mode & 0o077 == 0)?;
        let name = self
            .native
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or(CommandError::Format)?;
        let target = Target {
            parent: stat.into(),
            inode: entry(&parent, name)?.into(),
            destination: dir_stat(&open_directory(self.destination)?)?.into(),
            archive: dir_stat(&open_directory(self.archive)?)?.into(),
        };
        require(
            target.destination != dir_stat(&guard.opened.guard.dir)?.into()
                && target.archive != dir_stat(&guard.opened.archive)?.into()
                && target.archive != target.destination,
        )?;
        Ok((parent, name, target))
    }

    fn checked(
        &self,
        guard: &ScopeGuard,
        completed: &ObjectPin,
        run: &str,
        sync: bool,
    ) -> Result<(File, Vec<u8>, Rows)> {
        let (parent, name, target) = self.bind(guard)?;
        let database = preparation::digest_closed_target(&parent, name, 1, &target.inode, false)?;
        let (rows, selection) = checked_selection(
            guard,
            self.native,
            self.destination,
            self.archive,
            completed,
            run,
        )?;
        require(
            self.bind(guard)?.2 == target
                && preparation::digest_closed_target(&parent, name, 1, &target.inode, sync)?
                    == database,
        )?;
        let bytes = encode(&Record {
            format: FORMAT,
            enrollment: blob_digest(&guard.binding),
            deployment: &guard.deployment,
            native: self.native,
            destination: self.destination,
            archive: self.archive,
            target,
            database,
            run,
            selection,
        })?;
        require(bytes.len() <= MAX_SEAL_BYTES)?;
        Ok((parent, bytes, rows))
    }

    /// The caller provisions a private, quiescent and durably copied target.
    /// Exclusively create and sync its marker, then retain the receipt in
    /// the original owner journal. Never replace or adopt a marker.
    pub(in crate::native_task::history_scope) fn seal(
        &self,
        guard: &ScopeGuard,
        completed: &ObjectPin,
        run: &str,
        before_intent: impl FnOnce(),
    ) -> Result<Receipt> {
        require(custody(guard)?.is_none())?;
        let marker = native_marker(self.native)?;
        let (parent, bytes, _) = self.checked(guard, completed, run, true)?;
        let receipt = Receipt {
            marker: write_sealed_file(&parent, &marker, &bytes)?,
            digest: blob_digest(&bytes),
        };
        self.reopen(guard, completed, run, &receipt)?;
        before_intent();
        let record = Custody {
            format: CUSTODY_FORMAT.into(),
            receipt,
        };
        write_owner_record(
            guard,
            "INSERT INTO restore_intent VALUES (1, ?1)",
            encode(&record)?,
        )?;
        Ok(record.receipt)
    }

    /// Reacquire the enrolled scope without write-open or journal recovery.
    /// Explicit original inputs are required; missing owner evidence holds,
    /// even if a valid-looking marker exists. No Handoff can result.
    pub(in crate::native_task::history_scope) fn recover(
        &self,
        owner: Locators,
        scope: &str,
        deployment: &Deployment,
        completed: &ObjectPin,
        run: &str,
    ) -> Result<(Receipt, Rows)> {
        let guard = reopen_enrollment(
            owner,
            scope,
            deployment,
            SidecarFormat::PackedCatalogFixture,
            false,
        )?;
        let receipt = custody(&guard)?.ok_or(CommandError::Format)?;
        let rows = self.reopen(&guard, completed, run, &receipt)?;
        Ok((receipt, rows))
    }

    /// Reread the original receipt-pinned marker and reproduce its exact
    /// bytes from live completion facts and a new read-only target snapshot.
    pub(in crate::native_task::history_scope) fn reopen(
        &self,
        guard: &ScopeGuard,
        completed: &ObjectPin,
        run: &str,
        receipt: &Receipt,
    ) -> Result<Rows> {
        let (parent, _, _) = self.bind(guard)?;
        let marker = native_marker(self.native)?;
        let file: File = fs::openat(&parent, &marker, FILE_FLAGS | OFlags::RDONLY, Mode::empty())
            .map_err(io_error)?
            .into();
        require(receipt.marker == regular(fs::fstat(&file).map_err(io_error)?)?.into())?;
        let mut retained = Vec::new();
        (&file)
            .take(MAX_SEAL_BYTES as u64 + 1)
            .read_to_end(&mut retained)?;
        require(retained.len() <= MAX_SEAL_BYTES && blob_digest(&retained) == receipt.digest)?;
        let (checked_parent, checked, rows) = self.checked(guard, completed, run, false)?;
        require(
            checked == retained
                && checked_parent_identity(&parent)? == checked_parent_identity(&checked_parent)?
                && receipt.marker == entry(&checked_parent, &marker)?.into(),
        )?;
        Ok(rows)
    }
}

fn checked_parent_identity(parent: &File) -> Result<Identity> {
    Ok(dir_stat(parent)?.into())
}
