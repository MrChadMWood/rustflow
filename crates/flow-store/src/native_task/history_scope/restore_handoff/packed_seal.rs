//! A versioned, inactive-only target seal. This marker is not an enrollment
//! marker or a restore intent and cannot be joined into an activation Handoff.

use super::*;
use crate::native_task::history_scope::catalog::packed::inactive_fixture::{
    Selection, checked_selection,
};

const FORMAT: &str = "rustflow.inactive-packed-selection/1";
const MAX_SEAL_BYTES: usize = 16 * 1024;

pub(in crate::native_task::history_scope) struct CopyPaths<'a> {
    pub native: &'a Path,
    pub destination: &'a Path,
    pub archive: &'a Path,
}

/// Keep this in trusted caller custody, not beside the restorable bytes as
/// their sole authority. Reopen does not discover or mint a replacement.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::native_task::history_scope) struct Receipt {
    marker: Identity,
    digest: String,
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
    /// Exclusively create and sync its marker; never replace or adopt one.
    pub(in crate::native_task::history_scope) fn seal(
        &self,
        guard: &ScopeGuard,
        completed: &ObjectPin,
        run: &str,
    ) -> Result<Receipt> {
        let marker = native_marker(self.native)?;
        let (parent, bytes, _) = self.checked(guard, completed, run, true)?;
        let receipt = Receipt {
            marker: write_sealed_file(&parent, &marker, &bytes)?,
            digest: blob_digest(&bytes),
        };
        self.reopen(guard, completed, run, &receipt)?;
        Ok(receipt)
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
