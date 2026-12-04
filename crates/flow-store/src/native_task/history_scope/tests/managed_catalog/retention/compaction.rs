use super::*;
use crate::native_history::compaction_fixture::layout_path;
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

fn check_layout_reopen(
    root: &Path,
    reference: &ObjectPin,
    layout_bytes: &[u8],
    data: &ObjectPin,
    data_bytes: &[u8],
    batches: &[OutcomeBatch; 2],
) {
    // A fresh reader with only the two pinned files and independently loaded
    // SQL evidence: there is no catalog or original archive to fall back to.
    let copy = Scratch::in_dir(root, "packed-reader");
    let reference_path = copy.path().join(&reference.path);
    let data_path = copy.path().join(&data.path);
    fs::write(&reference_path, layout_bytes).unwrap();
    fs::write(&data_path, data_bytes).unwrap();
    let reader = HistoryArchive::open(copy.path()).unwrap();
    assert_eq!(
        reader.read_packed(reference, batches).unwrap(),
        batches.clone().map(|b| b.events)
    );

    let mut edited = batches.clone();
    edited[0].events[0].succeeded = !edited[0].events[0].succeeded;
    assert!(reader.read_packed(reference, &edited).is_err());

    let layout: serde_json::Value = serde_json::from_slice(layout_bytes).unwrap();
    let mut duplicated = layout.clone();
    duplicated["groups"][1]["row_group"] = json!(0);
    let changed = serde_json::to_vec(&duplicated).unwrap();
    assert_eq!(changed.len(), layout_bytes.len());
    fs::write(&reference_path, &changed).unwrap();
    assert!(reader.read_packed(reference, batches).is_err());
    fs::write(&reference_path, layout_bytes).unwrap();

    // Even under the changed descriptor's own content pin, the original
    // ACKed membership cannot borrow the other group's rows or evidence.
    let mut swapped = layout.clone();
    swapped["groups"].as_array_mut().unwrap().swap(0, 1);
    swapped["groups"][0]["row_group"] = json!(0);
    swapped["groups"][1]["row_group"] = json!(1);
    let mut truncated = layout.clone();
    truncated["groups"][0]["row_count"] = json!(1);
    let mut rewritten_ack = layout;
    let original_bytes = rewritten_ack["groups"][0]["manifest_bytes"]
        .as_str()
        .unwrap();
    rewritten_ack["groups"][0]["manifest_bytes"] = json!(format!("{original_bytes} "));
    for invalid in [duplicated, swapped, truncated, rewritten_ack] {
        let bytes = serde_json::to_vec(&invalid).unwrap();
        let sha256 = blob_digest(&bytes);
        let path = layout_path(&sha256).unwrap();
        assert_ne!(path, reference.path);
        fs::write(copy.path().join(&path), &bytes).unwrap();
        let substitute = ObjectPin {
            path,
            sha256,
            size: bytes.len() as u64,
        };
        assert!(reader.read_packed(&substitute, batches).is_err());
    }

    let mut changed_data = data_bytes.to_vec();
    changed_data[0] ^= 1;
    fs::write(&data_path, changed_data).unwrap();
    assert!(reader.read_packed(reference, batches).is_err());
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
    // prove retry names the same objects without replacing either inode.
    let installed = pack().unwrap();
    let layout_bytes = assert_pin(&f.paths.archive, &installed);
    let layout: serde_json::Value = serde_json::from_slice(&layout_bytes).unwrap();
    let data: ObjectPin = serde_json::from_value(layout["data"].clone()).unwrap();
    let data_bytes = assert_pin(&f.paths.archive, &data);
    let inodes = || {
        [&installed, &data].map(|pin| fs::metadata(f.paths.archive.join(&pin.path)).unwrap().ino())
    };
    let before = inodes();
    let reference = pack().unwrap();
    assert_eq!(reference, installed);
    assert_eq!(inodes(), before);

    let reopened_batches = load();
    assert_eq!(reopened_batches, batches);
    assert_eq!(
        HistoryArchive::open(&f.paths.archive)
            .unwrap()
            .read_packed(&reference, &reopened_batches)
            .unwrap(),
        batches.clone().map(|b| b.events)
    );
    check_layout_reopen(
        f.root.path(),
        &reference,
        &layout_bytes,
        &data,
        &data_bytes,
        &reopened_batches,
    );

    let originals = batches
        .iter()
        .map(|batch| archive.read_batch_references(batch).unwrap().unwrap())
        .collect::<Vec<_>>();
    assert!(originals.iter().all(|p| p.parquet != data));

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
            for (bytes, original) in repinned.iter_mut().zip(&originals) {
                let mut manifest = BatchManifest::decode_pinned(&original.manifest, bytes).unwrap();
                assert_eq!(manifest.parquet, original.parquet);
                manifest.parquet = data.clone();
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
    for (batch, original) in batches.iter().zip(&originals) {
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
