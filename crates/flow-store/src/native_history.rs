//! Trusted filesystem publication and inspection of bounded native outcome batches.

use std::{
    fs::File,
    io::{self, Read, Write},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use bytes::Bytes;
use flow_model::{
    identity::blob_digest,
    native_history::{
        BATCH_FORMAT, BatchManifest, MAX_MANIFEST_BYTES, MAX_PARQUET_BYTES, ObjectPin,
        OutcomeBatch, OutcomeEvent,
    },
    native_task::{Deployment, InvocationId, MAX_DISCOVERY_PAGE, valid_digest},
};
use parquet::{
    basic::Compression,
    data_type::{BoolType, ByteArray, ByteArrayType, Int64Type},
    file::{
        properties::WriterProperties,
        reader::{ChunkReader, FileReader, RowGroupReader, SerializedFileReader},
        writer::SerializedFileWriter,
    },
    record::RowAccessor,
    schema::parser::parse_message_type,
};
use rustix::{
    fs::{self, AtFlags, Mode, OFlags},
    io::Errno,
};

/// Only the publisher can produce this proof. Backends must compare the entire
/// batch against the reservation before persisting its manifest pin.
pub struct DurableBatch(OutcomeBatch);

impl DurableBatch {
    pub fn batch(&self) -> &OutcomeBatch {
        &self.0
    }
}

/// Recheck exact membership and refuse any change to a previously stored pin.
pub fn check_ack<'a>(stored: &OutcomeBatch, published: &'a OutcomeBatch) -> Option<&'a ObjectPin> {
    let pin = published.manifest.as_ref()?;
    (stored.batch_id == published.batch_id
        && stored.source == published.source
        && stored.events == published.events
        && stored.manifest.as_ref().is_none_or(|p| p == pin))
    .then_some(pin)
}

pub trait HistoryOutbox {
    type Error;

    /// Resume the single outstanding reservation, or make one from at most
    /// `limit` unassigned committed events. The limit never truncates a replay.
    fn reserve_history(&mut self, limit: u32) -> Result<Option<OutcomeBatch>, Self::Error>;

    /// Look up exact reservation or acknowledged manifest evidence by batch ID.
    fn history_batch(&self, id: &str) -> Result<Option<OutcomeBatch>, Self::Error>;

    /// Persist the pin and acknowledge exactly the reservation, idempotently.
    fn acknowledge_history(&mut self, durable: &DurableBatch) -> Result<(), Self::Error>;
}

#[derive(Debug)]
pub enum ExportError<E> {
    Outbox(E),
    Archive(io::Error),
}

/// Exact objects under the same archive root. A catalog copy of the manifest
/// has a different path, even when its digest and size are identical.
#[derive(Debug, PartialEq, Eq)]
pub struct BatchArchiveReferences {
    pub manifest: ObjectPin,
    pub parquet: ObjectPin,
}

/// Failures while checking an immutable batch, with the expected object pin
/// when the failure occurred while reading that object.
#[derive(Debug)]
pub enum PinnedBatchReadError {
    Evidence(io::Error),
    Object { pin: ObjectPin, error: io::Error },
}

impl From<PinnedBatchReadError> for io::Error {
    fn from(failure: PinnedBatchReadError) -> Self {
        match failure {
            PinnedBatchReadError::Evidence(error) | PinnedBatchReadError::Object { error, .. } => {
                error
            }
        }
    }
}

/// This directory must already be provisioned durably and writable only by
/// trusted operators. All exporters for a store must share this archive root.
/// The directory handle pins it for this exporter. No file is opened by a path
/// supplied independently of a validated batch or content digest.
pub struct HistoryArchive(File);

#[cfg(target_os = "linux")]
pub(crate) const MANAGED_MARKER: &str = ".rustflow-history.managed";

mod engine;
pub use engine::EngineOutbox;
mod objects;
pub use objects::{BatchObjects, diverged, export_next_objects, is_diverged, publish_objects};

#[cfg(target_os = "linux")]
pub(crate) mod compaction;
#[cfg(target_os = "linux")]
#[doc(hidden)]
pub use compaction::ordered_acks as ordered_pack_acks;
#[cfg(target_os = "linux")]
pub use compaction::{MAX_PACK_BATCHES, PackedHistoryBatch, PackedHistoryReferences};

impl HistoryArchive {
    pub fn open(path: &Path) -> io::Result<Self> {
        Ok(Self(
            fs::open(
                path,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )?
            .into(),
        ))
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn from_bound_directory(directory: File) -> Self {
        Self(directory)
    }

    /// One bounded reserve/publish/ack cycle. Schedule externally; an idle
    /// caller does not wait for a full batch before publishing a partial one.
    pub fn export_next<S: HistoryOutbox>(
        &self,
        store: &mut S,
        limit: u32,
    ) -> Result<Option<ObjectPin>, ExportError<S::Error>> {
        #[cfg(target_os = "linux")]
        let _unmanaged = self.unmanaged_writer().map_err(ExportError::Archive)?;
        let Some(batch) = store.reserve_history(limit).map_err(ExportError::Outbox)? else {
            return Ok(None);
        };
        let durable = self
            .publish_checked(&batch, |link| link())
            .map_err(ExportError::Archive)?;
        store
            .acknowledge_history(&durable)
            .map_err(ExportError::Outbox)?;
        Ok(durable.0.manifest)
    }

    pub fn publish(&self, batch: &OutcomeBatch) -> io::Result<DurableBatch> {
        #[cfg(target_os = "linux")]
        let _unmanaged = self.unmanaged_writer()?;
        self.publish_checked(batch, |link| link())
    }

    #[cfg(target_os = "linux")]
    fn unmanaged_writer(&self) -> io::Result<crate::advisory_lock::Locked<File>> {
        // Open an independent description: concurrent calls on one archive
        // handle must not release each other's advisory locks.
        let dir: File = fs::openat(
            &self.0,
            ".",
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
        )?
        .into();
        let dir = crate::advisory_lock::Locked::shared(dir).map_err(io::Error::from)?;
        match fs::statat(&*dir, MANAGED_MARKER, AtFlags::SYMLINK_NOFOLLOW) {
            Err(Errno::NOENT) => Ok(dir),
            Err(err) => Err(err.into()),
            Ok(_) => Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "managed history archive",
            )),
        }
    }

    /// The managed caller supplies the live authority check at each final
    /// no-replace link, not merely before preparing or syncing the bytes.
    pub(crate) fn publish_checked<E: From<io::Error>>(
        &self,
        batch: &OutcomeBatch,
        mut finalize: impl FnMut(&dyn Fn() -> io::Result<()>) -> Result<(), E>,
    ) -> Result<DurableBatch, E> {
        if !batch.is_valid() {
            return Err(invalid().into());
        }
        let path = OutcomeBatch::manifest_path(&batch.batch_id).ok_or_else(invalid)?;
        if let Some(proof) = self.recover(batch, &path)? {
            return Ok(proof);
        }
        if batch.manifest.is_some() {
            return Err(invalid().into());
        }

        let parquet = encode(batch).map_err(|_| invalid())?;
        let digest = blob_digest(&parquet);
        let file_path = BatchManifest::parquet_path(&digest).ok_or_else(invalid)?;
        let file_pin = pin(&file_path, &parquet);
        if file_pin.size > MAX_PARQUET_BYTES {
            return Err(invalid().into());
        }
        self.install_checked(&file_path, &parquet, &mut finalize)?;
        self.verify_file(&file_pin)?;
        // Establish durability of the data filename before linking the manifest.
        self.0.sync_all()?;

        let manifest = BatchManifest {
            format: BATCH_FORMAT.into(),
            batch_id: batch.batch_id.clone(),
            namespace: batch.source.namespace.clone(),
            reserved_incarnation: batch.source.incarnation.clone(),
            member_ids: batch.member_ids(),
            parquet: file_pin,
        };
        let bytes = serde_json::to_vec(&manifest).map_err(|_| invalid())?;
        if bytes.len() as u64 > MAX_MANIFEST_BYTES {
            return Err(invalid().into());
        }
        self.install_checked(&path, &bytes, &mut finalize)?;
        // A concurrent exporter (or a different writer version) may have won
        // the no-replace link. Validate the winner, not the staged candidate.
        self.recover(batch, &path)?.ok_or_else(|| invalid().into())
    }

    /// Read exact bytes from a previously SQL-acknowledged batch. This neither
    /// recovers nor publishes anything. Check the referenced Parquet identity
    /// too, but return only manifest bytes for the static metadata export.
    pub fn read_acknowledged_manifest(&self, batch: &OutcomeBatch) -> io::Result<Vec<u8>> {
        if batch.manifest.is_none() {
            return Err(invalid());
        }
        let (bytes, _) = self.read_batch_objects(batch)?.ok_or_else(invalid)?;
        Ok(bytes)
    }

    /// Read positive retention references for a trusted native batch record
    /// from this store's archive root, including publication before SQL ACK.
    /// `None` means a reservation with no visible manifest. It does not rule
    /// out a staged write or an installed Parquet file. A missing acknowledged
    /// manifest or invalid object is an error. This read does not prove
    /// durability, acknowledge a batch, or establish retirement eligibility.
    pub fn read_batch_references(
        &self,
        batch: &OutcomeBatch,
    ) -> io::Result<Option<BatchArchiveReferences>> {
        Ok(self.read_batch_objects(batch)?.map(|(_, objects)| objects))
    }

    /// Read a detached batch using the caller's retained manifest pin.
    /// The pin authenticates exact bytes; only the caller's provenance for
    /// the pin can establish that SQL acknowledged the original export.
    pub fn read_pinned_batch(
        &self,
        expected: &ObjectPin,
    ) -> io::Result<(BatchManifest, Vec<OutcomeEvent>)> {
        let (_, manifest, events) = self.read_pinned_batch_bytes(expected)?;
        Ok((manifest, events))
    }

    pub(crate) fn read_pinned_batch_bytes(
        &self,
        expected: &ObjectPin,
    ) -> Result<(Vec<u8>, BatchManifest, Vec<OutcomeEvent>), PinnedBatchReadError> {
        use PinnedBatchReadError::{Evidence, Object};
        let read = |pin: &ObjectPin| {
            self.read_pinned(pin).map_err(|error| Object {
                pin: pin.clone(),
                error,
            })
        };
        manifest_batch_id(expected).map_err(Evidence)?;
        let bytes = read(expected)?;
        let manifest =
            BatchManifest::decode_pinned(expected, &bytes).ok_or_else(|| Evidence(invalid()))?;
        let parquet = read(&manifest.parquet)?;
        let events = read_rows(Bytes::from(parquet), manifest.member_ids.len())
            .map_err(|_| Evidence(invalid()))?;
        verify_manifest_rows(&manifest, &events).map_err(Evidence)?;
        Ok((bytes, manifest, events))
    }

    fn read_batch_objects(
        &self,
        batch: &OutcomeBatch,
    ) -> io::Result<Option<(Vec<u8>, BatchArchiveReferences)>> {
        if !batch.is_valid() {
            return Err(invalid());
        }
        let path = OutcomeBatch::manifest_path(&batch.batch_id).ok_or_else(invalid)?;
        let max = batch
            .manifest
            .as_ref()
            .map_or(MAX_MANIFEST_BYTES, |p| p.size);
        let Some((_, bytes)) = self.read_file(&path, max)? else {
            return if batch.manifest.is_some() {
                Err(invalid())
            } else {
                Ok(None)
            };
        };
        let manifest_pin = batch.manifest.clone().unwrap_or_else(|| pin(&path, &bytes));
        let manifest = BatchManifest::decode_pinned(&manifest_pin, &bytes)
            .filter(|m| m.matches(batch))
            .ok_or_else(invalid)?;
        self.read_pinned(&manifest.parquet)?;
        Ok(Some((
            bytes,
            BatchArchiveReferences {
                manifest: manifest_pin,
                parquet: manifest.parquet,
            },
        )))
    }

    fn read_pinned(&self, expected: &ObjectPin) -> io::Result<Vec<u8>> {
        let (_, bytes) = self
            .read_file(&expected.path, expected.size)?
            .ok_or(io::ErrorKind::NotFound)?;
        if pin(&expected.path, &bytes) != *expected {
            return Err(invalid());
        }
        Ok(bytes)
    }

    fn recover(&self, batch: &OutcomeBatch, path: &str) -> io::Result<Option<DurableBatch>> {
        let Some((_, bytes)) = self.read_sync(path, MAX_MANIFEST_BYTES)? else {
            return Ok(None);
        };
        let manifest: BatchManifest = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
        let manifest_pin = pin(path, &bytes);
        if !manifest.matches(batch) || batch.manifest.as_ref().is_some_and(|p| p != &manifest_pin) {
            return Err(invalid());
        }
        let file = self.verify_file(&manifest.parquet)?;
        verify_rows(file, batch).map_err(|_| invalid())?;
        self.0.sync_all()?;
        let mut batch = batch.clone();
        batch.manifest = Some(manifest_pin);
        Ok(Some(DurableBatch(batch)))
    }

    fn verify_file(&self, expected: &ObjectPin) -> io::Result<File> {
        let (file, bytes) = self
            .read_sync(&expected.path, expected.size)?
            .ok_or_else(invalid)?;
        if pin(&expected.path, &bytes) != *expected {
            return Err(invalid());
        }
        Ok(file)
    }

    fn read_sync(&self, name: &str, max: u64) -> io::Result<Option<(File, Vec<u8>)>> {
        let result = self.read_file(name, max)?;
        if let Some((file, _)) = &result {
            file.sync_all()?;
        }
        Ok(result)
    }

    fn read_file(&self, name: &str, max: u64) -> io::Result<Option<(File, Vec<u8>)>> {
        let Some(file) = self.open_file(name)? else {
            return Ok(None);
        };
        let meta = file.metadata()?;
        if !meta.is_file() || meta.len() == 0 || meta.len() > max {
            return Err(invalid());
        }
        let mut bytes = Vec::new();
        (&file).take(max + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 != meta.len() {
            return Err(invalid());
        }
        Ok(Some((file, bytes)))
    }

    fn open_file(&self, name: &str) -> io::Result<Option<File>> {
        match fs::openat(
            &self.0,
            name,
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
        ) {
            Ok(fd) => Ok(Some(fd.into())),
            Err(Errno::NOENT) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    fn install_checked<E: From<io::Error>>(
        &self,
        name: &str,
        bytes: &[u8],
        finalize: &mut impl FnMut(&dyn Fn() -> io::Result<()>) -> Result<(), E>,
    ) -> Result<(), E> {
        static SERIAL: AtomicU64 = AtomicU64::new(0);
        for _ in 0..64 {
            let stage = format!(
                ".stage-{}-{}",
                std::process::id(),
                SERIAL.fetch_add(1, Ordering::Relaxed)
            );
            let file = fs::openat(
                &self.0,
                stage.as_str(),
                OFlags::CREATE | OFlags::EXCL | OFlags::WRONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::RUSR | Mode::WUSR,
            );
            let mut file: File = match file {
                Ok(fd) => fd.into(),
                Err(Errno::EXIST) => continue,
                Err(e) => return Err(io::Error::from(e).into()),
            };
            let publish: Result<(), E> = (|| {
                file.write_all(bytes)?;
                file.sync_all()?;
                finalize(&|| match fs::linkat(
                    &self.0,
                    stage.as_str(),
                    &self.0,
                    name,
                    AtFlags::empty(),
                ) {
                    Ok(()) | Err(Errno::EXIST) => Ok(()),
                    Err(e) => Err(e.into()),
                })
            })();
            let cleanup = fs::unlinkat(&self.0, stage.as_str(), AtFlags::empty());
            publish?;
            cleanup.map_err(io::Error::from)?;
            return Ok(());
        }
        Err(io::Error::other("archive staging slots unavailable").into())
    }
}

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid native history archive")
}

pub(crate) fn manifest_batch_id(expected: &ObjectPin) -> io::Result<String> {
    let hex = expected
        .path
        .strip_prefix("batch-")
        .and_then(|path| path.strip_suffix(".json"))
        .filter(|hex| hex.len() == 64)
        .ok_or_else(invalid)?;
    let id = format!("sha256:{hex}");
    if !valid_digest(&id)
        || !valid_digest(&expected.sha256)
        || !(1..=MAX_MANIFEST_BYTES).contains(&expected.size)
    {
        return Err(invalid());
    }
    Ok(id)
}

fn verify_manifest_rows(manifest: &BatchManifest, events: &[OutcomeEvent]) -> io::Result<()> {
    let source = Deployment {
        namespace: manifest.namespace.clone(),
        incarnation: manifest.reserved_incarnation.clone(),
    };
    if OutcomeBatch::identity(&source, events).as_ref() != Some(&manifest.batch_id)
        || !manifest
            .member_ids
            .iter()
            .map(String::as_str)
            .eq(events.iter().map(|event| event.event_id.as_str()))
    {
        return Err(invalid());
    }
    Ok(())
}

fn pin(path: &str, bytes: &[u8]) -> ObjectPin {
    ObjectPin {
        path: path.into(),
        sha256: blob_digest(bytes),
        size: bytes.len() as u64,
    }
}

const SCHEMA: &str = "message native_outcome_v1 {
      REQUIRED BINARY event_id (UTF8); REQUIRED BINARY run (UTF8);
      REQUIRED BINARY revision (UTF8); REQUIRED BINARY task (UTF8);
      REQUIRED INT64 epoch; REQUIRED BOOLEAN succeeded;
      REQUIRED BINARY outcome_digest (UTF8);
    }";
fn encode(batch: &OutcomeBatch) -> parquet::errors::Result<Vec<u8>> {
    let mut data = Vec::new();
    let mut writer = SerializedFileWriter::new(
        &mut data,
        Arc::new(parse_message_type(SCHEMA)?),
        Arc::new(
            WriterProperties::builder()
                .set_compression(Compression::UNCOMPRESSED)
                .set_created_by(BATCH_FORMAT.into())
                .build(),
        ),
    )?;
    let mut group = writer.next_row_group()?;
    macro_rules! column {
        ($kind:ty, $value:expr) => {{
            let values: Vec<_> = batch.events.iter().map($value).collect();
            let mut col = group.next_column()?.ok_or_else(|| {
                parquet::errors::ParquetError::General("missing history column".into())
            })?;
            col.typed::<$kind>().write_batch(&values, None, None)?;
            col.close()?;
        }};
    }
    column!(ByteArrayType, |e| ByteArray::from(e.event_id.as_str()));
    column!(ByteArrayType, |e| ByteArray::from(
        e.invocation.run.as_str()
    ));
    column!(ByteArrayType, |e| ByteArray::from(
        e.invocation.revision.as_str()
    ));
    column!(ByteArrayType, |e| ByteArray::from(
        e.invocation.task.as_str()
    ));
    column!(Int64Type, |e| e.epoch);
    column!(BoolType, |e| e.succeeded);
    column!(ByteArrayType, |e| ByteArray::from(
        e.outcome_digest.as_str()
    ));
    group.close()?;
    writer.close()?;
    Ok(data)
}

fn verify_rows(file: File, batch: &OutcomeBatch) -> parquet::errors::Result<()> {
    if read_rows(file, batch.events.len())? != batch.events {
        return Err(parquet::errors::ParquetError::General(
            "native history row mismatch".into(),
        ));
    }
    Ok(())
}

fn read_rows(
    data: impl ChunkReader + 'static,
    count: usize,
) -> parquet::errors::Result<Vec<OutcomeEvent>> {
    let mismatch = || parquet::errors::ParquetError::General("native history row mismatch".into());
    let size = data.len();
    if !(1..=MAX_DISCOVERY_PAGE as usize).contains(&count) || size > MAX_PARQUET_BYTES {
        return Err(mismatch());
    }
    let reader = SerializedFileReader::new(data)?;
    let metadata = reader.metadata().file_metadata();
    if metadata.schema() != &parse_message_type(SCHEMA)?
        || metadata.num_rows() != count as i64
        || reader.num_row_groups() != 1
    {
        return Err(mismatch());
    }
    read_group_rows(reader.get_row_group(0)?.as_ref(), count, size)
}

fn read_group_rows(
    group: &dyn RowGroupReader,
    count: usize,
    size: u64,
) -> parquet::errors::Result<Vec<OutcomeEvent>> {
    let mismatch = || parquet::errors::ParquetError::General("native history row mismatch".into());
    let metadata = group.metadata();
    if !(1..=MAX_DISCOVERY_PAGE as usize).contains(&count) || metadata.num_rows() != count as i64 {
        return Err(mismatch());
    }
    for column in metadata.columns() {
        let data_start = column.data_page_offset();
        let start = column.dictionary_page_offset().unwrap_or(data_start);
        let length = column.compressed_size();
        if column.file_path().is_some()
            || column.compression() != Compression::UNCOMPRESSED
            || column.num_values() != count as i64
            || start < 4
            || data_start < start
            || length <= 0
            || length != column.uncompressed_size()
            || start
                .checked_add(length)
                .is_none_or(|end| end <= data_start || end as u64 > size)
        {
            return Err(mismatch());
        }
    }
    let mut rows = group.get_row_iter(None)?;
    let mut events = Vec::with_capacity(count);
    for _ in 0..count {
        let row = rows.next().ok_or_else(mismatch)??;
        let event = OutcomeEvent {
            event_id: row.get_string(0)?.clone(),
            invocation: InvocationId {
                run: row.get_string(1)?.clone(),
                revision: row.get_string(2)?.clone(),
                task: row.get_string(3)?.clone(),
            },
            epoch: row.get_long(4)?,
            succeeded: row.get_bool(5)?,
            outcome_digest: row.get_string(6)?.clone(),
        };
        if !event.is_valid() {
            return Err(mismatch());
        }
        events.push(event);
    }
    if rows.next().is_some() {
        return Err(mismatch());
    }
    Ok(events)
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use crate::{native_task::SqliteTaskStore, test_scratch::Scratch};
    use flow_model::native_task::{
        Completion, Invocation, InvocationId, LossPolicy, OutcomeStatus, TaskCommands,
    };

    fn accept(store: &mut SqliteTaskStore, worker: &str, key: &str, status: OutcomeStatus) {
        let id = InvocationId {
            run: "run".into(),
            revision: "revision".into(),
            task: key.into(),
        };
        store
            .submit(&Invocation {
                id: id.clone(),
                definition: blob_digest(b"def"),
                inputs: blob_digest(b"inputs"),
                output_contract: blob_digest(b"ordinary"),
                loss_policy: LossPolicy::Hold,
            })
            .unwrap();
        let fence = store.claim(&id, worker, 60_000).unwrap().unwrap().fence;
        store
            .complete(&Completion {
                fence,
                commit: key.into(),
                status,
                outcome: blob_digest(key.as_bytes()),
            })
            .unwrap();
    }

    #[test]
    fn native_history_exact_recovery_and_pinned_publication() {
        let scratch = Scratch::new("native-history");
        let db = scratch.path().join("store.db");
        let root = scratch.path().join("archive");
        std::fs::create_dir(&root).unwrap();
        let archive = HistoryArchive::open(&root).unwrap();
        let mut store = SqliteTaskStore::initialize(&db, "history-fixture").unwrap();
        let worker = store.register_worker("worker").unwrap();
        assert!(archive.export_next(&mut store, 1).unwrap().is_none());
        assert!(store.reserve_history(0).is_err());
        accept(&mut store, &worker, "z", OutcomeStatus::Succeeded);
        accept(&mut store, &worker, "y", OutcomeStatus::Failed);
        assert!(store.acknowledge_outcome("z").unwrap());
        let batch = store.reserve_history(2).unwrap().unwrap();
        assert_eq!(batch.member_ids(), ["y", "z"]);
        assert!(!batch.events[0].succeeded);
        accept(&mut store, &worker, "a", OutcomeStatus::Succeeded);
        drop(store);
        let mut store = SqliteTaskStore::open(&db).unwrap();
        assert_eq!(store.reserve_history(1).unwrap(), Some(batch.clone()));

        // Simulate the boundary after only the data filename was committed.
        let bytes = encode(&batch).unwrap();
        let parquet_path = BatchManifest::parquet_path(&blob_digest(&bytes)).unwrap();
        archive
            .install_checked::<io::Error>(&parquet_path, &bytes, &mut |link| link())
            .unwrap();
        archive.0.sync_all().unwrap();
        let manifest_path = OutcomeBatch::manifest_path(&batch.batch_id).unwrap();
        assert!(!root.join(&manifest_path).exists());
        assert_eq!(archive.read_batch_references(&batch).unwrap(), None);
        let pub1 = std::thread::scope(|scope| {
            let concurrent = scope.spawn(|| archive.publish(&batch).unwrap());
            let first = archive.publish(&batch).unwrap();
            assert_eq!(concurrent.join().unwrap().batch(), first.batch());
            first
        });

        // Crash after manifest publication, before SQL acknowledgement.
        drop(store);
        let mut store = SqliteTaskStore::open(&db).unwrap();
        let replay = store.reserve_history(1).unwrap().unwrap();
        assert_eq!(replay, batch);
        let pub2 = archive.publish(&replay).unwrap();
        assert_eq!(pub1.batch(), pub2.batch());
        let pinned = pub1.batch().manifest.as_ref().unwrap();
        let bytes = std::fs::read(root.join(&pinned.path)).unwrap();
        let manifest = BatchManifest::decode_pinned(pinned, &bytes).unwrap();
        assert_eq!(manifest.member_ids, ["y", "z"]);
        assert!(archive.read_acknowledged_manifest(&replay).is_err());
        assert_eq!(
            archive.read_batch_references(&replay).unwrap().unwrap(),
            BatchArchiveReferences {
                manifest: pinned.clone(),
                parquet: manifest.parquet.clone(),
            }
        );
        assert_eq!(store.history_batch(&replay.batch_id).unwrap(), Some(replay));
        let mut wrong_pin = pinned.clone();
        wrong_pin.path = "other.json".into();
        assert!(BatchManifest::decode_pinned(&wrong_pin, &bytes).is_none());
        store.acknowledge_history(&pub2).unwrap();
        store.acknowledge_history(&pub1).unwrap();
        let late = store.reserve_history(1).unwrap().unwrap();
        assert_eq!(late.member_ids(), ["a"]);

        // Existing data name with different bytes is not replaced or ACKed.
        let bytes = encode(&late).unwrap();
        let late_data = root.join(BatchManifest::parquet_path(&blob_digest(&bytes)).unwrap());
        std::fs::write(&late_data, b"wrong").unwrap();
        assert!(matches!(
            archive.export_next(&mut store, 1),
            Err(ExportError::Archive(_))
        ));
        assert_eq!(std::fs::read(&late_data).unwrap(), b"wrong");
        assert_eq!(store.reserve_history(2).unwrap(), Some(late));
        std::fs::remove_file(late_data).unwrap();
        assert!(archive.export_next(&mut store, 1).unwrap().is_some());
        assert!(archive.export_next(&mut store, 1).unwrap().is_none());

        let acknowledged = store.history_batch(&batch.batch_id).unwrap().unwrap();
        assert_eq!(&acknowledged, pub1.batch());
        assert_eq!(
            archive.read_pinned_batch(pinned).unwrap(),
            (manifest, acknowledged.events.clone())
        );
        let mut conflicting = acknowledged.clone();
        conflicting.manifest.as_mut().unwrap().sha256 = blob_digest(b"other manifest");
        assert!(archive.read_batch_references(&conflicting).is_err());
        assert_eq!(
            archive.publish(&acknowledged).unwrap().batch(),
            &acknowledged
        );
        assert_eq!(std::fs::read_dir(&root).unwrap().count(), 4);

        accept(&mut store, &worker, "b", OutcomeStatus::Succeeded);
        let outstanding = store.reserve_history(1).unwrap().unwrap();
        let proof = archive.publish(&outstanding).unwrap();
        store.deactivate().unwrap();
        let copy = scratch.path().join("inactive.db");
        let mut restored = SqliteTaskStore::restore_inactive(&db, &copy).unwrap();
        assert!(restored.reserve_history(1).is_err());
        assert_ne!(restored.activate_restored().unwrap(), outstanding.source);
        let mut restored = SqliteTaskStore::open(&copy).unwrap();
        assert_eq!(restored.reserve_history(1).unwrap(), Some(outstanding));
        assert_eq!(
            archive.export_next(&mut restored, 1).unwrap(),
            proof.batch().manifest
        );
        assert_eq!(
            restored.history_batch(&batch.batch_id).unwrap(),
            Some(acknowledged)
        );
    }

    #[test]
    fn pinned_history_rejects_resealed_invalid_rows() {
        let root = Scratch::new("native-history-typed-pins");
        let archive = HistoryArchive::open(root.path()).unwrap();
        let source = Deployment {
            namespace: "workspace".into(),
            incarnation: "incarnation".into(),
        };
        let events: Vec<_> = ["first", "second"]
            .into_iter()
            .map(|task| OutcomeEvent {
                event_id: task.into(),
                invocation: InvocationId {
                    run: "run".into(),
                    revision: "rev".into(),
                    task: task.into(),
                },
                epoch: 1,
                succeeded: task == "first",
                outcome_digest: blob_digest(task.as_bytes()),
            })
            .collect();
        let original = OutcomeBatch {
            batch_id: OutcomeBatch::identity(&source, &events).unwrap(),
            source,
            events,
            manifest: None,
        };
        let durable = archive.publish(&original).unwrap();
        let ack = durable.batch().manifest.as_ref().unwrap();
        let (manifest, rows) = archive.read_pinned_batch(ack).unwrap();
        assert_eq!(rows, original.events);
        let reseal = |bytes: &[u8]| {
            let data = BatchManifest::parquet_path(&blob_digest(bytes)).unwrap();
            std::fs::write(root.path().join(&data), bytes).unwrap();
            let mut changed = manifest.clone();
            changed.parquet = pin(&data, bytes);
            let bytes = serde_json::to_vec(&changed).unwrap();
            let forged = pin(&ack.path, &bytes);
            std::fs::write(root.path().join(&ack.path), bytes).unwrap();
            assert_eq!(
                archive.read_pinned_batch(&forged).unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
        };
        let mut wrong_schema = encode(&original).unwrap();
        let name = b"native_outcome_v1";
        let offset = wrong_schema
            .windows(name.len())
            .position(|part| part == name)
            .unwrap();
        wrong_schema[offset + name.len() - 1] = b'2';
        reseal(&wrong_schema);
        let mut wrong = original.clone();
        wrong.events.swap(0, 1);
        reseal(&encode(&wrong).unwrap());
        let mut wrong = original.clone();
        wrong.events.pop();
        reseal(&encode(&wrong).unwrap());
        let mut wrong = original.clone();
        wrong.events[1].epoch = 0;
        reseal(&encode(&wrong).unwrap());
        let mut wrong = original.clone();
        wrong.events[1].invocation.run = "invalid/run".into();
        reseal(&encode(&wrong).unwrap());
        let mut wrong = original.clone();
        wrong.events[1].outcome_digest = "not a digest".into();
        reseal(&encode(&wrong).unwrap());
    }
}
