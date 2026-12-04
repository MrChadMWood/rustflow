use super::*;
use std::{io::Read, os::unix::fs::MetadataExt};

fn copies(generation: &str, manifests: &[Vec<u8>]) -> serde_json::Value {
    json!(
        manifests
            .iter()
            .map(|bytes| {
                let digest = blob_digest(bytes);
                let hash = &digest[7..];
                json!({"path": format!("generations/{generation}/manifests/{hash}.json"),
            "sha256": hash, "size": bytes.len()})
            })
            .collect::<Vec<_>>()
    )
}

#[test]
fn packed_history_reads_both_exact_batches_without_changing_served_roots() {
    let f = Fixture::new();
    let scope = f.enroll().unwrap();
    let mut ids = Vec::new();
    for tasks in [["z-first", "b-first"], ["m-late", "a-late"]] {
        for task in tasks {
            f.accept(task);
        }
        let pin = f.acquire(&scope).unwrap().export_next(2).unwrap().unwrap();
        let bytes = assert_pin(&f.paths.archive, &pin);
        ids.push(BatchManifest::decode_pinned(&pin, &bytes).unwrap().batch_id);
    }
    ids.sort();
    let load = || {
        let native = SqliteTaskStore::open_read_only(&f.paths.native).unwrap();
        std::array::from_fn(|i| native.history_batch(&ids[i]).unwrap().unwrap())
    };
    let batches: [OutcomeBatch; 2] = load();
    assert!(batches.iter().all(|b| b.events.len() == 2));

    // Publish the ordinary root with both ACKs; lose its response after rename.
    let mut req = request("original", &ids[0], None);
    req.batches.clone_from(&ids);
    let result = f.acquire(&scope).unwrap().catalog(
        &req,
        |read, manifests| {
            let mut candidate = render(&req, read, manifests)?;
            candidate.root["archives"] = copies(&req.generation, manifests);
            Ok(candidate)
        },
        |at| {
            if at == Boundary::Renamed {
                return Err(CommandError::Format);
            }
            Ok(())
        },
    );
    assert!(matches!(result, Err(CatalogPublicationError::Unknown(_))));
    let head = f.paths.destination.join("catalog-v1.json");
    let mut old_reader = File::open(&head).unwrap();
    let old = observed_head(&f, "original");
    assert_eq!(
        f.acquire(&scope)
            .unwrap()
            .publish_catalog(&req, |_, _| panic!("replay must not recapture"))
            .unwrap(),
        old
    );
    let old_root = assert_pin(&f.paths.destination, &old);
    let head_inode = fs::metadata(&head).unwrap().ino();
    let pending = stop_before_ack(&f, &scope);
    let archive = HistoryArchive::open(&f.paths.archive).unwrap();
    let pending_refs = archive.read_batch_references(&pending).unwrap().unwrap();
    let pending_bytes = [
        assert_pin(&f.paths.archive, &pending_refs.manifest),
        assert_pin(&f.paths.archive, &pending_refs.parquet),
    ];

    let pack = || {
        let guard = f.acquire(&scope).unwrap();
        let mut store = guard.open_active_native(false).unwrap();
        guard.archive.pack_two::<CommandError>(&load(), |link| {
            store.write(|_, _| {
                guard.verify_authority()?;
                link()?;
                Ok(())
            })
        })
    };
    // Discard the successful response. Reopen under original authority and
    // prove retry names the same object without replacing its inode.
    let installed = pack().unwrap();
    let packed_path = f.paths.archive.join(&installed.data.path);
    let inode = fs::metadata(&packed_path).unwrap().ino();
    let mut packed = pack().unwrap();
    assert_eq!(packed, installed);
    assert_eq!(fs::metadata(&packed_path).unwrap().ino(), inode);
    assert!(packed.originals.iter().all(|p| p.parquet != packed.data));
    assert_eq!(load(), batches);

    // A separate reader opens only the packed data for this scan. Each row
    // group is checked against the corresponding exact retained SQL batch.
    let reader = HistoryArchive::open(&f.paths.archive).unwrap();
    assert_eq!(
        reader.read_packed(&packed, &load()).unwrap(),
        batches.clone().map(|b| b.events)
    );
    packed.originals.swap(0, 1);
    assert!(reader.read_packed(&packed, &load()).is_err());
    packed.originals.swap(0, 1);
    let mut edited = load();
    edited[0].events[0].succeeded = !edited[0].events[0].succeeded;
    assert!(reader.read_packed(&packed, &edited).is_err());

    // A wrong head refuses before capture. Even with the right head, a
    // v1-looking repin cannot stand in for the original SQL ACK bytes.
    req.generation = "wrong-head".into();
    req.expected = Some(ObjectPin {
        sha256: blob_digest(b"a different read cut"),
        ..old.clone()
    });
    assert!(matches!(
        f.acquire(&scope)
            .unwrap()
            .publish_catalog(&req, |_, _| panic!("stale head must fail before capture")),
        Err(CatalogPublicationError::Refused(CommandError::Rejected(
            Rejection::Invalid
        )))
    ));
    req.generation = "packed-candidate".into();
    req.expected = Some(old.clone());
    let result = f
        .acquire(&scope)
        .unwrap()
        .publish_catalog(&req, |read, manifests| {
            let mut candidate = render(&req, read, manifests)?;
            let mut repinned = manifests.to_vec();
            for (bytes, original) in repinned.iter_mut().zip(&packed.originals) {
                let mut manifest = BatchManifest::decode_pinned(&original.manifest, bytes).unwrap();
                assert_eq!(manifest.parquet, original.parquet);
                manifest.parquet = packed.data.clone();
                *bytes = serde_json::to_vec(&manifest).unwrap();
                assert!(BatchManifest::decode_pinned(&original.manifest, bytes).is_none());
            }
            candidate.root["archives"] = copies(&req.generation, &repinned);
            Ok(candidate)
        });
    assert!(matches!(
        result,
        Err(CatalogPublicationError::Refused(CommandError::Rejected(
            Rejection::Invalid
        )))
    ));
    let sidecar = Connection::open_with_flags(
        f.paths.control.join(SIDECAR),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let generations = |table| {
        sidecar
            .prepare(&format!(
                "SELECT generation FROM {table} ORDER BY generation"
            ))
            .unwrap()
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    };
    assert_eq!(
        generations("catalog_capture"),
        ["original", "packed-candidate"]
    );
    assert_eq!(generations("catalog_intent"), ["original"]);
    assert!(
        !f.paths
            .destination
            .join("generations/packed-candidate")
            .exists()
    );
    assert_eq!(fs::metadata(&head).unwrap().ino(), head_inode);
    assert_eq!(fs::read(&head).unwrap(), old_root);
    let mut still_pinned = Vec::new();
    old_reader.read_to_end(&mut still_pinned).unwrap();
    assert_eq!(still_pinned, old_root);
    let root: serde_json::Value = serde_json::from_slice(&still_pinned).unwrap();
    let mut manifests = Vec::new();
    for (batch, original) in batches.iter().zip(&packed.originals) {
        let bytes = assert_pin(&f.paths.archive, &original.manifest);
        let proof = BatchManifest::decode_pinned(&original.manifest, &bytes).unwrap();
        assert!(proof.matches(batch));
        assert_eq!(proof.parquet, original.parquet);
        assert_pin(&f.paths.archive, &proof.parquet);
        manifests.push(bytes);
    }
    assert_eq!(root["archives"], copies("original", &manifests));
    for (member, manifest) in root["archives"].as_array().unwrap().iter().zip(manifests) {
        assert_eq!(
            fs::read(f.paths.destination.join(member["path"].as_str().unwrap())).unwrap(),
            manifest
        );
    }
    let native = SqliteTaskStore::open_read_only(&f.paths.native).unwrap();
    assert_eq!(
        native.history_batch(&pending.batch_id).unwrap(),
        Some(pending.clone())
    );
    assert_eq!(
        archive.read_batch_references(&pending).unwrap().unwrap(),
        pending_refs
    );
    assert_eq!(
        assert_pin(&f.paths.archive, &pending_refs.manifest),
        pending_bytes[0]
    );
    assert_eq!(
        assert_pin(&f.paths.archive, &pending_refs.parquet),
        pending_bytes[1]
    );
    assert_eq!(
        f.acquire(&scope).unwrap().export_next(1).unwrap(),
        Some(pending_refs.manifest.clone())
    );
    let mut acknowledged = pending;
    acknowledged.manifest = Some(pending_refs.manifest);
    assert_eq!(
        native.history_batch(&acknowledged.batch_id).unwrap(),
        Some(acknowledged)
    );
    assert_eq!(load(), batches);
    assert_eq!(observed_head(&f, "original"), old);
}
