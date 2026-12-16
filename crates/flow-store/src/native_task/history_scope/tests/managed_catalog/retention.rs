use super::*;
use std::os::unix::fs::OpenOptionsExt;

mod compaction;
mod export_restart;
mod root_inventory;
mod stock_pack;

fn write_private_json(path: &Path, value: serde_json::Value) {
    let file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .unwrap();
    serde_json::to_writer(file, &value).unwrap();
}

struct Switched {
    fixture: Fixture,
    scope: String,
    old: ObjectPin,
    head: ObjectPin,
}

impl Switched {
    fn new(before_switch: impl FnOnce(&Fixture, &str)) -> Self {
        let fixture = Fixture::new();
        let scope = fixture.enroll().unwrap();
        let batch = selection(&fixture, &scope, "original");
        let req = request("original", &batch, None);
        publish(&fixture, &scope, &req);
        let old = observed_head(&fixture, "original");
        let successor = selection(&fixture, &scope, "successor");
        before_switch(&fixture, &scope);
        let req = request("successor", &successor, Some(old.clone()));
        let head = publish(&fixture, &scope, &req);
        assert_eq!(head, observed_head(&fixture, "successor"));
        assert_ne!(head, old);
        Self {
            fixture,
            scope,
            old,
            head,
        }
    }

    fn read(&self) -> Result<RetentionReport> {
        read_retention_report(
            self.fixture.paths.clone(),
            &self.scope,
            &self.fixture.deployment,
            &self.old,
        )
    }
}

fn publish(f: &Fixture, scope: &str, req: &CatalogRequest) -> ObjectPin {
    f.acquire(scope)
        .unwrap()
        .publish_catalog(req, |read, bytes| render(req, read, bytes))
        .unwrap()
}

fn observed_head(f: &Fixture, generation: &str) -> ObjectPin {
    let raw = fs::read(f.paths.destination.join("catalog-v1.json")).unwrap();
    ObjectPin {
        path: format!("generations/{generation}/root.json"),
        sha256: blob_digest(&raw),
        size: raw.len() as u64,
    }
}

fn assert_pin(base: &Path, pin: &ObjectPin) -> Vec<u8> {
    let raw = fs::read(base.join(&pin.path)).unwrap();
    assert_eq!(blob_digest(&raw), pin.sha256);
    assert_eq!(raw.len() as u64, pin.size);
    raw
}

fn stop_before_ack(f: &Fixture, scope: &str) -> OutcomeBatch {
    let mut native = f.accept("pending");
    let batch = native.reserve_history(1).unwrap().unwrap();
    assert!(
        f.acquire(scope)
            .unwrap()
            .export(1, |at| {
                if at == ExportBoundary::BeforeAck {
                    Err(CommandError::Format)
                } else {
                    Ok(())
                }
            })
            .is_err()
    );
    assert_eq!(
        native.history_batch(&batch.batch_id).unwrap(),
        Some(batch.clone())
    );
    batch
}

#[test]
fn retains_the_observed_reader_and_pre_switch_unacknowledged_export() {
    let mut reserved = None;
    let s = Switched::new(|f, scope| reserved = Some(stop_before_ack(f, scope)));
    let reserved = reserved.unwrap();
    let f = &s.fixture;
    let native = SqliteTaskStore::open_read_only(&f.paths.native).unwrap();
    let sidecar = f.paths.control.join(SIDECAR);
    let before_sidecar = fs::read(&sidecar).unwrap();
    let before_native = fs::read(&f.paths.native).unwrap();
    let before_wal = fs::read(f.paths.native.with_file_name("native.sqlite-wal")).ok();

    let report = s.read().unwrap();
    assert_eq!(report.previous.root, s.old);
    assert_eq!(report.head.root, s.head);
    for (served, event) in [(&report.previous, "original"), (&report.head, "successor")] {
        assert_pin(&f.paths.destination, &served.root);
        assert_eq!(served.pages.len(), 1);
        assert_pin(&f.paths.destination, &served.pages[0]);
        let [entry] = served.archives.as_slice() else {
            panic!("one selected batch")
        };
        assert_eq!(entry.batch.events[0].event_id, event);
        assert_eq!(
            native
                .history_batch(&entry.batch.batch_id)
                .unwrap()
                .as_ref(),
            Some(&entry.batch)
        );
        assert_eq!(entry.batch.manifest.as_ref(), Some(&entry.archive.manifest));
        let copy = assert_pin(&f.paths.destination, &entry.catalog_copy);
        assert_ne!(entry.catalog_copy.path, entry.archive.manifest.path);
        assert_eq!(copy, assert_pin(&f.paths.archive, &entry.archive.manifest));
        let proof = BatchManifest::decode_pinned(&entry.archive.manifest, &copy).unwrap();
        assert!(proof.matches(&entry.batch));
        assert_eq!(proof.parquet, entry.archive.parquet);
        assert_pin(&f.paths.archive, &proof.parquet);
    }
    let PendingExport::Pinned { batch, archive } = report.pending_export else {
        panic!("expected published, unacknowledged batch")
    };
    assert_eq!(batch, reserved);
    assert!(batch.manifest.is_none());
    let manifest = assert_pin(&f.paths.archive, &archive.manifest);
    let manifest = BatchManifest::decode_pinned(&archive.manifest, &manifest).unwrap();
    assert!(manifest.matches(&reserved));
    assert_eq!(manifest.parquet, archive.parquet);
    assert_pin(&f.paths.archive, &archive.parquet);
    assert_eq!(
        native.history_batch(&reserved.batch_id).unwrap(),
        Some(reserved)
    );
    assert_eq!(fs::read(sidecar).unwrap(), before_sidecar);
    assert_eq!(fs::read(&f.paths.native).unwrap(), before_native);
    assert_eq!(
        fs::read(f.paths.native.with_file_name("native.sqlite-wal")).ok(),
        before_wal
    );
    assert_eq!(observed_head(f, "successor"), s.head);

    // Ordinary recovery still owns the ACK, using the very objects reported.
    assert_eq!(
        f.acquire(&s.scope).unwrap().export_next(1).unwrap(),
        Some(archive.manifest)
    );
    assert!(matches!(
        s.read().unwrap().pending_export,
        PendingExport::Absent
    ));
}

#[test]
fn absent_reservation_is_not_absent_manifest_or_invalid_pending_proof() {
    let s = Switched::new(|_, _| {});
    let f = &s.fixture;
    let mut native = f.accept("pending");
    assert!(matches!(
        s.read().unwrap().pending_export,
        PendingExport::Absent
    ));
    let pending = native.reserve_history(1).unwrap().unwrap();
    // Stop after linking Parquet but before linking the manifest.
    let mut links = 0;
    let result = f.acquire(&s.scope).unwrap().export(1, |at| {
        if at == ExportBoundary::BeforeLink {
            links += 1;
            if links == 2 {
                return Err(CommandError::Format);
            }
        }
        Ok(())
    });
    assert!(result.is_err());
    assert_eq!(links, 2);
    let count_files = || fs::read_dir(&f.paths.archive).unwrap().count();
    let before = count_files();
    let evidence = s.read().unwrap();
    assert_eq!(evidence.previous.root, s.old);
    assert!(matches!(
        evidence.pending_export,
        PendingExport::Indeterminate { batch: Some(batch), cause: CommandError::Io(error) }
            if batch == pending && error.kind() == io::ErrorKind::NotFound
    ));
    assert_eq!(count_files(), before);
    let path = f
        .paths
        .archive
        .join(OutcomeBatch::manifest_path(&pending.batch_id).unwrap());
    fs::write(&path, b"malformed manifest").unwrap();
    assert!(matches!(
        s.read().unwrap().pending_export,
        PendingExport::Indeterminate { batch: Some(batch), cause: CommandError::Io(error) }
            if batch == pending && error.kind() == io::ErrorKind::InvalidData
    ));
    assert_eq!(fs::read(path).unwrap(), b"malformed manifest");

    native
        .conn
        .execute(
            "UPDATE outcome_outbox SET history_batch = NULL WHERE history_batch = ?1",
            [&pending.batch_id],
        )
        .unwrap();
    assert!(matches!(
        s.read().unwrap().pending_export,
        PendingExport::Indeterminate {
            batch: None,
            cause: CommandError::Format
        }
    ));
}

#[test]
fn refuses_unproved_catalog_switches_and_incomplete_old_generation() {
    let s = Switched::new(|_, _| {});
    let f = &s.fixture;
    let wrong = ObjectPin {
        sha256: blob_digest(b"not the observed bytes"),
        ..s.old.clone()
    };
    let read = |pin| read_retention_report(f.paths.clone(), &s.scope, &f.deployment, pin);
    assert!(read(&wrong).is_err());
    assert!(read(&s.head).is_err());
    let guard = f.acquire(&s.scope).unwrap();
    io_kind(s.read(), io::ErrorKind::WouldBlock);
    drop(guard);
    let before = s.read().unwrap();

    let copy = f
        .paths
        .destination
        .join(&before.previous.archives[0].catalog_copy.path);
    let raw = fs::read(&copy).unwrap();
    fs::write(&copy, b"invalid generation-local manifest").unwrap();
    assert!(s.read().is_err());
    assert_eq!(
        fs::read(&copy).unwrap(),
        b"invalid generation-local manifest"
    );
    fs::write(&copy, raw).unwrap();
    let old_parquet = f
        .paths
        .archive
        .join(&before.previous.archives[0].archive.parquet.path);
    let saved = f.root.path().join("saved-parquet");
    fs::rename(&old_parquet, &saved).unwrap();
    assert!(s.read().is_err());
    assert!(saved.is_file());
    fs::rename(saved, old_parquet).unwrap();
    s.read()
        .expect("retention report must reopen after restoring the exact predecessor Parquet");

    let head_path = f.paths.destination.join("catalog-v1.json");
    let saved = f.root.path().join("saved-head");
    fs::rename(&head_path, &saved).unwrap();
    fs::write(&head_path, assert_pin(&f.paths.destination, &s.old)).unwrap();
    assert!(s.read().is_err());
    assert_eq!(observed_head(f, "original"), s.old);
    fs::rename(saved, head_path).unwrap();

    let native = SqliteTaskStore::open(&f.paths.native).unwrap();
    let old_batch = &before.previous.archives[0].batch;
    let ack = old_batch.manifest.as_ref().unwrap();
    native
        .conn
        .execute(
            "UPDATE history_batch SET manifest_hash = NULL, manifest_size = NULL WHERE id = ?1",
            [&old_batch.batch_id],
        )
        .unwrap();
    assert!(s.read().is_err());
    assert_pin(&f.paths.archive, ack);
    native
        .conn
        .execute(
            "UPDATE history_batch SET manifest_hash = ?1, manifest_size = ?2 WHERE id = ?3",
            rusqlite::params![
                ack.sha256,
                i64::try_from(ack.size).unwrap(),
                old_batch.batch_id
            ],
        )
        .unwrap();
    assert!(s.read().is_ok());

    let sidecar = Connection::open(f.paths.control.join(SIDECAR)).unwrap();
    // The exact successor is visible but not completed. The sealed root and
    // matching head bytes alone cannot prove a completed switch.
    sidecar
        .execute(
            "DELETE FROM catalog_completion WHERE generation = 'successor'",
            [],
        )
        .unwrap();
    assert!(s.read().is_err());
    assert_eq!(observed_head(f, "successor"), s.head);
    assert_pin(&f.paths.destination, &s.old);
}
