//! Outcome batches published as named immutable objects instead of files of
//! a directory handle: an S3 history destination. The layout and bytes are
//! those of [`super::HistoryArchive`] (`outcomes-<hex>.parquet`, then
//! `batch-<hex>.json`), so either archive answers the same pins.
//!
//! Every object is placed once and never replaced ([`BatchObjects::place`]);
//! the data object precedes the manifest, so a manifest never names a missing
//! data object, and a stop before acknowledgement leaves objects that the
//! next publication of the same reservation finds and verifies.

use super::{DurableBatch, ExportError, HistoryOutbox, encode, invalid, pin, read_rows};
use bytes::Bytes;
use flow_model::{
    identity::blob_digest,
    native_history::{
        BATCH_FORMAT, BatchManifest, MAX_MANIFEST_BYTES, MAX_PARQUET_BYTES, ObjectPin, OutcomeBatch,
    },
};
use std::io;

/// Named immutable objects under one archive root.
pub trait BatchObjects {
    /// The bytes of object `name`, at most `max` of them, or `None` when the
    /// store holds no such object.
    fn read(&self, name: &str, max: u64) -> io::Result<Option<Vec<u8>>>;

    /// Place `bytes` as object `name` once, never replacing an object. An
    /// object already there with the same bytes is success; one with other
    /// bytes is [`diverged`].
    fn place(&self, name: &str, bytes: &[u8]) -> io::Result<()>;
}

/// The error of an object that holds other bytes than the batch's.
pub fn diverged() -> io::Error {
    io::Error::new(
        io::ErrorKind::AlreadyExists,
        "the archive holds other bytes under a batch's name",
    )
}

/// Whether `error` is [`diverged`].
pub fn is_diverged(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::AlreadyExists
}

/// One bounded reserve/publish/ack cycle against `objects`, as
/// [`super::HistoryArchive::export_next`] does against a directory.
pub fn export_next_objects<S: HistoryOutbox>(
    objects: &dyn BatchObjects,
    store: &mut S,
    limit: u32,
) -> Result<Option<ObjectPin>, ExportError<S::Error>> {
    let Some(batch) = store.reserve_history(limit).map_err(ExportError::Outbox)? else {
        return Ok(None);
    };
    let durable = publish_objects(objects, &batch).map_err(ExportError::Archive)?;
    store
        .acknowledge_history(&durable)
        .map_err(ExportError::Outbox)?;
    Ok(durable.0.manifest)
}

/// Publish `batch` to `objects`, or find and verify its earlier
/// publication: the proof its acknowledgement needs.
pub fn publish_objects(
    objects: &dyn BatchObjects,
    batch: &OutcomeBatch,
) -> io::Result<DurableBatch> {
    if !batch.is_valid() {
        return Err(invalid());
    }
    let path = OutcomeBatch::manifest_path(&batch.batch_id).ok_or_else(invalid)?;
    if let Some(proof) = recover(objects, batch, &path)? {
        return Ok(proof);
    }
    if batch.manifest.is_some() {
        // Acknowledged, and its manifest is gone.
        return Err(invalid());
    }
    let parquet = encode(batch).map_err(|_| invalid())?;
    let file_path = BatchManifest::parquet_path(&blob_digest(&parquet)).ok_or_else(invalid)?;
    let file_pin = pin(&file_path, &parquet);
    if file_pin.size > MAX_PARQUET_BYTES {
        return Err(invalid());
    }
    objects.place(&file_path, &parquet)?;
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
        return Err(invalid());
    }
    objects.place(&path, &bytes)?;
    recover(objects, batch, &path)?.ok_or_else(invalid)
}

/// The proof of an earlier publication of `batch`: its manifest object
/// matches the reservation (and its pin, once acknowledged), and the data
/// object it names holds exactly the reserved rows.
fn recover(
    objects: &dyn BatchObjects,
    batch: &OutcomeBatch,
    path: &str,
) -> io::Result<Option<DurableBatch>> {
    let Some(bytes) = objects.read(path, MAX_MANIFEST_BYTES)? else {
        return Ok(None);
    };
    let manifest: BatchManifest = serde_json::from_slice(&bytes).map_err(|_| diverged())?;
    let manifest_pin = pin(path, &bytes);
    if !manifest.matches(batch) || batch.manifest.as_ref().is_some_and(|p| p != &manifest_pin) {
        return Err(diverged());
    }
    let data = objects
        .read(&manifest.parquet.path, manifest.parquet.size)?
        .ok_or_else(invalid)?;
    if pin(&manifest.parquet.path, &data) != manifest.parquet {
        return Err(diverged());
    }
    if read_rows(Bytes::from(data), batch.events.len()).map_err(|_| diverged())? != batch.events {
        return Err(diverged());
    }
    let mut batch = batch.clone();
    batch.manifest = Some(manifest_pin);
    Ok(Some(DurableBatch(batch)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use flow_model::native_history::OutcomeEvent;
    use flow_model::native_task::{Deployment, InvocationId};
    use std::cell::RefCell;
    use std::collections::BTreeMap;

    #[derive(Default)]
    struct Objects(RefCell<BTreeMap<String, Vec<u8>>>);

    impl BatchObjects for Objects {
        fn read(&self, name: &str, max: u64) -> io::Result<Option<Vec<u8>>> {
            match self.0.borrow().get(name) {
                Some(bytes) if bytes.len() as u64 > max => Err(diverged()),
                found => Ok(found.cloned()),
            }
        }

        fn place(&self, name: &str, bytes: &[u8]) -> io::Result<()> {
            let mut objects = self.0.borrow_mut();
            match objects.get(name) {
                Some(existing) if existing == bytes => Ok(()),
                Some(_) => Err(diverged()),
                None => {
                    objects.insert(name.to_owned(), bytes.to_vec());
                    Ok(())
                }
            }
        }
    }

    fn batch(tasks: &[&str]) -> OutcomeBatch {
        let source = Deployment {
            namespace: "workspace".into(),
            incarnation: "incarnation".into(),
        };
        let events: Vec<_> = tasks
            .iter()
            .map(|task| OutcomeEvent {
                event_id: (*task).into(),
                invocation: InvocationId {
                    run: "run".into(),
                    revision: "rev".into(),
                    task: (*task).into(),
                },
                epoch: 1,
                succeeded: true,
                outcome_digest: blob_digest(task.as_bytes()),
            })
            .collect();
        OutcomeBatch {
            batch_id: OutcomeBatch::identity(&source, &events).unwrap(),
            source,
            events,
            manifest: None,
        }
    }

    #[test]
    fn objects_publish_once_replay_identically_and_refuse_other_bytes() {
        let objects = Objects::default();
        let open = batch(&["a", "b"]);
        let first = publish_objects(&objects, &open).unwrap();
        let written = objects.0.borrow().clone();
        assert_eq!(written.len(), 2);
        // A stop before acknowledgement: the same reservation finds the
        // same objects and the same proof, writing nothing.
        let again = publish_objects(&objects, &open).unwrap();
        assert_eq!(again.batch(), first.batch());
        assert_eq!(*objects.0.borrow(), written);
        // The same bytes as a directory archive would hold.
        let pin = first.batch().manifest.clone().unwrap();
        let manifest = BatchManifest::decode_pinned(&pin, &written[&pin.path]).unwrap();
        assert_eq!(manifest.member_ids, ["a", "b"]);
        // Acknowledged: verified against its pin.
        assert_eq!(
            publish_objects(&objects, first.batch()).unwrap().batch(),
            first.batch()
        );
        // Other bytes under the data name: nothing replaced, diverged.
        let late = batch(&["c"]);
        let data = BatchManifest::parquet_path(&blob_digest(&encode(&late).unwrap())).unwrap();
        objects
            .0
            .borrow_mut()
            .insert(data.clone(), b"wrong".to_vec());
        assert!(is_diverged(
            &publish_objects(&objects, &late).err().unwrap()
        ));
        assert_eq!(objects.0.borrow()[&data], b"wrong");
        // A manifest of other members under the batch's name: diverged.
        let other = OutcomeBatch::manifest_path(&late.batch_id).unwrap();
        objects.0.borrow_mut().remove(&data);
        objects
            .0
            .borrow_mut()
            .insert(other, written[&pin.path].clone());
        assert!(is_diverged(
            &publish_objects(&objects, &late).err().unwrap()
        ));
        // An acknowledged batch whose manifest is gone is not republished.
        objects.0.borrow_mut().remove(&pin.path);
        assert!(!is_diverged(
            &publish_objects(&objects, first.batch()).err().unwrap()
        ));
    }
}
