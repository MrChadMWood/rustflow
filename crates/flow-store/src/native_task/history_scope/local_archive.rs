//! Descriptor-pinned archive for the dedicated SQL history operator.
use super::*;
use crate::native_history::{DurableBatch, PinnedBatchReadError};
use flow_model::native_history::{OutcomeBatch, OutcomeEvent};

const BINDING_FORMAT: &str = "rustflow.pg-local-history/1";
const MARKER_PREFIX: &str = "pg1:";

pub struct LocalHistoryArchive(DestinationLock);

impl Drop for LocalHistoryArchive {
    fn drop(&mut self) {
        // Release on the description itself; see `crate::advisory_lock`.
        let _ = self.0.dir.unlock();
    }
}

impl LocalHistoryArchive {
    pub fn acquire(path: &Path, enroll: bool) -> Result<Self> {
        if !exact_locator(path) || dir_stat(&open_directory(path)?)?.st_mode & 0o077 != 0 {
            return Err(CommandError::Format);
        }
        let guard = Self(DestinationLock::acquire(path, enroll)?);
        // Exclude both other enrollments and ordinary HistoryArchive writers.
        // Drop releases it; unlocking a description that did not get it is a
        // no-op, so a refused acquire releases nothing another holder owns.
        guard.0.dir.try_lock().map_err(io_error)?;
        if enroll {
            empty_except(&guard.0.dir, &[LOCK.as_bytes()])?;
        } else {
            guard.binding()?;
        }
        Ok(guard)
    }

    /// Publish the exclusive marker before recording the binding in SQL.
    /// A torn enrollment is unusable, including through the unmanaged writer.
    pub fn seal(&self, nonce: &str) -> Result<String> {
        if !valid_nonce(nonce.as_bytes()) {
            return Err(CommandError::Format);
        }
        self.0.verify()?;
        empty_except(&self.0.dir, &[LOCK.as_bytes()])?;
        write_marker(&self.0.dir, MARKER, &format!("{MARKER_PREFIX}{nonce}"))?;
        self.binding()
    }

    pub fn binding(&self) -> Result<String> {
        let (archive, lock) = self.0.verify()?;
        if dir_stat(&self.0.dir)?.st_mode & 0o077 != 0 {
            return Err(CommandError::Format);
        }
        let (marker, contents) =
            read_marker_bytes(&self.0.dir, MARKER, 1, MARKER_PREFIX.len() as u64 + 33)?;
        if !contents
            .strip_prefix(MARKER_PREFIX.as_bytes())
            .is_some_and(valid_nonce)
        {
            return Err(CommandError::Format);
        }
        let bytes = serde_json::to_vec(&(
            BINDING_FORMAT,
            &self.0.path,
            archive,
            lock,
            marker,
            contents,
        ))
        .map_err(|_| CommandError::Format)?;
        Ok(blob_digest(&bytes))
    }

    pub fn publish(
        &self,
        batch: &OutcomeBatch,
        finalize: impl FnMut(&dyn Fn() -> io::Result<()>) -> Result<()>,
    ) -> Result<DurableBatch> {
        HistoryArchive::from_bound_directory(self.0.dir.try_clone()?)
            .publish_checked(batch, finalize)
    }

    /// Publish an additional layout through the backend's existing archive
    /// link fence, leaving the original batch ACKs and objects in place.
    pub fn pack(
        &self,
        batches: &[OutcomeBatch],
        finalize: impl FnMut(&dyn Fn() -> io::Result<()>) -> Result<()>,
    ) -> Result<PackedHistoryReferences> {
        HistoryArchive::from_bound_directory(self.0.dir.try_clone()?)
            .pack_enrolled(batches, finalize)
    }

    /// Return the compact rows and data pin only after checking the exact
    /// layout against independently selected SQL ACKs and their typed rows.
    pub fn read_acknowledged_pack(
        &self,
        layout: &ObjectPin,
        batches: &[OutcomeBatch],
    ) -> Result<(Vec<Vec<OutcomeEvent>>, ObjectPin)> {
        let (rows, proof) = HistoryArchive::from_bound_directory(self.0.dir.try_clone()?)
            .read_acknowledged_pack(layout, batches)?;
        Ok((rows, proof.parquet_pin().clone()))
    }

    /// Read the acknowledged objects through the same pinned directory, without
    /// running publication or recovery. Verify the typed rows against SQL too.
    pub fn read_acknowledged_manifest(&self, batch: &OutcomeBatch) -> Result<Vec<u8>> {
        self.inspect_acknowledged_manifest(batch)
            .map_err(|error| io::Error::from(error).into())
    }

    /// As above, preserving the exact failing archive pin for the retained
    /// catalog reader's diagnostics.
    pub fn inspect_acknowledged_manifest(
        &self,
        batch: &OutcomeBatch,
    ) -> std::result::Result<Vec<u8>, PinnedBatchReadError> {
        use PinnedBatchReadError::Evidence;
        let invalid = || Evidence(io::ErrorKind::InvalidData.into());
        let pin = batch.manifest.as_ref().ok_or_else(invalid)?;
        let (bytes, manifest, events) =
            HistoryArchive::from_bound_directory(self.0.dir.try_clone().map_err(Evidence)?)
                .read_pinned_batch_bytes(pin)?;
        if !manifest.matches(batch) || events != batch.events {
            return Err(invalid());
        }
        Ok(bytes)
    }
}

fn valid_nonce(bytes: &[u8]) -> bool {
    bytes.len() == 32 && bytes.iter().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}
