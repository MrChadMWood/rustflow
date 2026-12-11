use super::*;
use crate::native_history::compaction::layout_path;
use crate::native_task::{history_scope::restore_handoff, restore};
use catalog::packed::{ROOT_FORMAT, inactive_fixture, read_head, static_fixture};
use restore_handoff::packed_seal::CopyPaths;
use std::{io::Read, os::unix::fs::MetadataExt};

mod reachability;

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

fn render_generation(
    req: &CatalogRequest,
    read: CatalogAcceptedRun,
    manifests: &[Vec<u8>],
) -> Result<CatalogCandidate> {
    let mut candidate = render(req, read, manifests)?;
    candidate.root["archives"] = copies(&req.generation, manifests);
    if let Some(layout) = &req.packed_layout {
        candidate.root["format"] = json!(ROOT_FORMAT);
        candidate.root["packed_layout"] = json!(layout);
    }
    Ok(candidate)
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
fn guarded_packed_generation_serves_exact_batches_after_switch_replay() {
    let f = Fixture::new_format(SidecarFormat::PackedCatalogFixture);
    let scope = f.enroll().unwrap();
    assert!(ScopeGuard::acquire(f.paths.clone(), &scope, &f.deployment).is_err());
    io_kind(
        UnregisteredGuard::acquire(&f.paths.destination),
        io::ErrorKind::PermissionDenied,
    );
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
        |read, manifests| render_generation(&req, read, manifests),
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
    let read = || read_head(f.paths.clone(), &scope, &f.deployment);
    assert!(
        read().is_err(),
        "the original head is not a packed selection"
    );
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

    // An alternate valid layout with identical decoded rows is still a
    // different object. It cannot substitute for the producer's exact pin.
    let mut alternate_bytes = layout_bytes.clone();
    alternate_bytes.push(b' ');
    let sha256 = blob_digest(&alternate_bytes);
    let alternate = ObjectPin {
        path: layout_path(&sha256).unwrap(),
        sha256,
        size: alternate_bytes.len() as u64,
    };
    fs::write(f.paths.archive.join(&alternate.path), alternate_bytes).unwrap();
    let exact_rows = batches.clone().map(|batch| batch.events);
    assert_eq!(
        archive.read_packed(&alternate, &batches).unwrap(),
        exact_rows
    );
    let mut req = CatalogRequest {
        generation: "wrong-root-pin".into(),
        packed_layout: Some(reference.clone()),
        ..req
    };
    assert!(matches!(
        f.acquire(&scope)
            .unwrap()
            .publish_catalog(&req, |read, manifests| {
                let mut root = render_generation(&req, read, manifests)?;
                root.root["packed_layout"] = json!(alternate);
                Ok(root)
            }),
        Err(CatalogPublicationError::Refused(_))
    ));
    assert!(
        !f.paths
            .destination
            .join("generations/wrong-root-pin")
            .exists()
    );

    let layout_file = f.paths.archive.join(&reference.path);
    let data_file = f.paths.archive.join(&data.path);
    let no_render = |_, _: &[Vec<u8>]| panic!("must not render or recapture");
    let publish = |request: &CatalogRequest| {
        f.acquire(&scope)
            .unwrap()
            .publish_catalog(request, no_render)
    };
    let boundary_facts = |table: &str, column: &str, id: &str| {
        let raw: Vec<u8> = sidecar
            .query_row(
                &format!("SELECT {column} FROM {table} WHERE generation = ?1"),
                [id],
                |row| row.get(0),
            )
            .unwrap();
        serde_json::from_slice::<serde_json::Value>(&raw).unwrap()
    };

    req.generation = "pre-intent".into();
    let result = f.acquire(&scope).unwrap().catalog(
        &req,
        |read, manifests| render_generation(&req, read, manifests),
        |at| {
            if at == Boundary::Captured {
                fs::write(&layout_file, b"changed after binding").unwrap();
            }
            Ok(())
        },
    );
    assert!(matches!(result, Err(CatalogPublicationError::Refused(_))));
    fs::write(&layout_file, &layout_bytes).unwrap();
    assert_eq!(
        boundary_facts("catalog_capture_binding", "binding", "pre-intent")["packed_layout"],
        json!(reference)
    );
    assert_eq!(generations("catalog_intent"), ["original"]);
    assert!(publish(&req).is_err(), "capture-only cannot be replayed");
    assert_eq!(fs::read(&head).unwrap(), old_root);

    req.generation = "packed".into();
    let result = f.acquire(&scope).unwrap().catalog(
        &req,
        |read, manifests| static_fixture::project(&archive, &req, read, manifests),
        |at| {
            if at == Boundary::Intent {
                return Err(CommandError::Format);
            }
            Ok(())
        },
    );
    assert!(matches!(result, Err(CatalogPublicationError::Refused(_))));
    assert_eq!(fs::read(&head).unwrap(), old_root);
    assert_eq!(generations("catalog_intent"), ["original", "packed"]);
    assert_eq!(generations("catalog_completion"), ["original"]);
    assert!(read().is_err(), "pending intent is not a serving grant");
    for (table, column) in [
        ("catalog_capture", "request"),
        ("catalog_capture_binding", "binding"),
    ] {
        assert_eq!(
            boundary_facts(table, column, "packed")["packed_layout"],
            json!(reference)
        );
    }
    let sealed: ObjectPin = serde_json::from_value(
        boundary_facts("catalog_intent", "candidate", "packed")["root"].clone(),
    )
    .unwrap();
    let sealed_bytes = assert_pin(&f.paths.destination, &sealed);
    let sealed_root: serde_json::Value = serde_json::from_slice(&sealed_bytes).unwrap();
    assert_eq!(sealed_root["format"], ROOT_FORMAT);
    assert_eq!(sealed_root["packed_layout"], json!(reference));
    for substituted in [
        CatalogRequest {
            packed_layout: None,
            ..req.clone()
        },
        CatalogRequest {
            packed_layout: Some(alternate),
            ..req.clone()
        },
        CatalogRequest {
            generation: "competing".into(),
            ..req.clone()
        },
    ] {
        assert!(matches!(
            publish(&substituted),
            Err(CatalogPublicationError::Refused(_))
        ));
    }
    for path in [
        &layout_file,
        &data_file,
        &f.paths.destination.join(&sealed.path),
    ] {
        let bytes = fs::read(path).unwrap();
        let mut changed = bytes.clone();
        changed[0] ^= 1;
        fs::write(path, changed).unwrap();
        assert!(matches!(
            publish(&req),
            Err(CatalogPublicationError::Refused(_))
        ));
        fs::write(path, bytes).unwrap();
        assert_eq!(fs::read(&head).unwrap(), old_root);
    }
    let parked_head = f.root.path().join("parked-head");
    fs::rename(&head, &parked_head).unwrap();
    fs::write(&head, b"unregistered head").unwrap();
    assert!(publish(&req).is_err());
    assert_eq!(fs::read(&head).unwrap(), b"unregistered head");
    fs::rename(&parked_head, &head).unwrap();

    let result = f.acquire(&scope).unwrap().catalog(&req, no_render, |at| {
        if at == Boundary::Renamed {
            return Err(CommandError::Format);
        }
        Ok(())
    });
    assert!(matches!(result, Err(CatalogPublicationError::Unknown(_))));
    assert_eq!(observed_head(&f, "packed"), sealed);
    let packed_inode = fs::metadata(&head).unwrap().ino();
    assert_ne!(packed_inode, head_inode);
    assert!(
        read().is_err(),
        "visible bytes cannot settle the missing completion"
    );
    assert_eq!(generations("catalog_completion"), ["original"]);

    fs::write(&data_file, b"changed after rename").unwrap();
    assert!(matches!(
        publish(&req),
        Err(CatalogPublicationError::Refused(_))
    ));
    assert_eq!(observed_head(&f, "packed"), sealed);
    assert_eq!(generations("catalog_completion"), ["original"]);
    fs::write(&data_file, &data_bytes).unwrap();
    let result = f.acquire(&scope).unwrap().catalog(&req, no_render, |at| {
        assert!(at != Boundary::Renaming && at != Boundary::Renamed);
        if at == Boundary::Completed {
            return Err(CommandError::Format);
        }
        Ok(())
    });
    assert!(matches!(result, Err(CatalogPublicationError::Unknown(_))));
    assert_eq!(generations("catalog_completion"), ["original", "packed"]);
    assert_eq!(read().unwrap(), (sealed.clone(), exact_rows.clone()));
    let completed = f
        .acquire(&scope)
        .unwrap()
        .catalog(&req, no_render, |_| {
            panic!("completed replay does not write or rename")
        })
        .unwrap();
    assert_eq!(completed, sealed);
    assert_eq!(fs::metadata(&head).unwrap().ino(), packed_inode);
    assert_eq!(inodes(), before);

    fs::rename(&head, &parked_head).unwrap();
    fs::write(&head, &old_root).unwrap();
    assert!(
        read().is_err(),
        "the prior root at the head is not current evidence"
    );
    fs::rename(&parked_head, &head).unwrap();

    // No fallback with the original file pins still present. Conversely,
    // the fresh reader does not need those original files to serve the rows.
    let parked_data = f.root.path().join("parked-packed-data");
    fs::rename(&data_file, &parked_data).unwrap();
    assert!(read().is_err());
    assert!(
        publish(&req).is_err(),
        "completed replay still verifies the exact layout"
    );
    fs::rename(parked_data, &data_file).unwrap();
    let mut parked_originals = Vec::new();
    for original in &originals {
        for pin in [&original.manifest, &original.parquet] {
            let path = f.paths.archive.join(&pin.path);
            let parked = f.root.path().join(&pin.path);
            fs::rename(&path, &parked).unwrap();
            parked_originals.push((parked, path));
        }
    }
    assert_eq!(read().unwrap(), (sealed.clone(), exact_rows.clone()));
    assert!(
        publish(&req).is_err(),
        "writer replay still verifies originals"
    );
    for (parked, path) in parked_originals {
        fs::rename(parked, path).unwrap();
    }

    // The static consumer starts from the completed immutable root pin,
    // not the native reader or the mutable serving pointer. Unmount all
    // sources by parking their paths after closing our handles. Even the
    // packed descriptor/Parquet are now unreachable.
    drop(sidecar);
    drop(archive);
    let parked = Scratch::in_dir(f.root.path(), "offline-sources");
    let sources = [&f.paths.native, &f.paths.archive, &f.paths.control];
    for source in sources {
        fs::rename(source, parked.path().join(source.file_name().unwrap())).unwrap();
        assert!(!source.exists());
    }
    fs::rename(&head, &parked_head).unwrap();
    fs::write(&head, &old_root).unwrap();
    let read_static = |pin, run| static_fixture::read_run(&f.paths.destination, pin, run);
    assert_eq!(
        read_static(&completed, &req.run).unwrap(),
        (
            reference,
            [originals[0].manifest.clone(), originals[1].manifest.clone()],
            exact_rows,
        )
    );
    assert!(read_static(&old, &req.run).is_err());
    assert!(read_static(&completed, "other-run").is_err());
    static_fixture::check_refusals(&f.paths.destination, &completed, &req.run, f.root.path());
    fs::rename(&parked_head, &head).unwrap();
    for source in sources {
        fs::rename(parked.path().join(source.file_name().unwrap()), source).unwrap();
    }
    let archive = HistoryArchive::open(&f.paths.archive).unwrap();

    let mut still_pinned = Vec::new();
    old_reader.read_to_end(&mut still_pinned).unwrap();
    assert_eq!(still_pinned, old_root);
    assert_eq!(assert_pin(&f.paths.destination, &old), old_root);
    let root: serde_json::Value = serde_json::from_slice(&still_pinned).unwrap();
    assert_eq!(root["format"], "rustflow.static-catalog/1");
    assert!(root.get("packed_layout").is_none());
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
    assert_eq!(observed_head(&f, "packed"), sealed);
}

const PACKED_CHILD_ENV: &str = "RUSTFLOW_TEST_PACKED_SEAL_CHILD";
const PACKED_CHILD_TEST: &str =
    "native_task::history_scope::tests::managed_catalog::retention::compaction::packed_seal_child";
const PACKED_EXIT: i32 = 73;

#[test]
fn packed_seal_child() {
    let Ok(args) = std::env::var(PACKED_CHILD_ENV) else {
        return;
    };
    let (root, target, scope, deployment, pin, run, marker_only): (
        PathBuf,
        PathBuf,
        String,
        Deployment,
        ObjectPin,
        String,
        bool,
    ) = serde_json::from_str(&args).unwrap();
    let owner = Locators {
        native: root.join("native.sqlite"),
        archive: root.join("archive"),
        destination: root.join("catalog"),
        control: root.join("control"),
    };
    let guard = ScopeGuard::acquire_format(
        owner,
        &scope,
        &deployment,
        SidecarFormat::PackedCatalogFixture,
    )
    .unwrap();
    let paths = CopyPaths {
        native: &target.join("inactive.sqlite"),
        destination: &target.join("catalog"),
        archive: &target.join("archive"),
    };
    let _receipt = paths
        .seal(&guard, &pin, &run, || {
            if marker_only {
                std::process::exit(PACKED_EXIT);
            }
        })
        .unwrap();
    // The real producer committed and synced the receipt. The outer
    // caller receives no receipt, and no guard destructors run here.
    std::process::exit(PACKED_EXIT);
}

#[test]
fn checked_inactive_packed_copy_reopens_only_the_completed_run() {
    checked_inactive_packed_copy(false);
}

#[test]
fn packed_marker_without_owner_intent_has_no_recovery_authority() {
    checked_inactive_packed_copy(true);
}

fn checked_inactive_packed_copy(marker_only: bool) {
    let f = Fixture::new_format(SidecarFormat::PackedCatalogFixture);
    let scope = f.enroll().unwrap();
    let mut ids = Vec::new();
    for tasks in [["first-b", "first-a"], ["second-b", "second-a"]] {
        for task in tasks {
            f.accept(task);
        }
        let ack = f.acquire(&scope).unwrap().export_next(2).unwrap().unwrap();
        let bytes = assert_pin(&f.paths.archive, &ack);
        ids.push(BatchManifest::decode_pinned(&ack, &bytes).unwrap().batch_id);
    }
    ids.sort();
    let pending = stop_before_ack(&f, &scope);
    let head = f.paths.destination.join("catalog-v1.json");
    let mut guard = f.acquire(&scope).unwrap();
    let mut req = request("original", &ids[0], None);
    req.batches.clone_from(&ids);
    let old = guard
        .publish_catalog(&req, |read, bytes| render_generation(&req, read, bytes))
        .unwrap();
    let mut reader = File::open(&head).unwrap();

    let live = guard.open_active_native(true).unwrap();
    let batches: [OutcomeBatch; 2] =
        std::array::from_fn(|i| live.history_batch(&ids[i]).unwrap().unwrap());
    let mut writer = guard.open_active_native(false).unwrap();
    let layout = guard
        .archive
        .pack_two::<CommandError>(&batches, |link| {
            writer.write(|_, _| {
                guard.verify_authority()?;
                link()?;
                Ok(())
            })
        })
        .unwrap();
    let layout_bytes = assert_pin(&f.paths.archive, &layout);
    let descriptor: serde_json::Value = serde_json::from_slice(&layout_bytes).unwrap();
    let data: ObjectPin = serde_json::from_value(descriptor["data"].clone()).unwrap();
    let original_refs = batches
        .each_ref()
        .map(|batch| guard.archive.read_batch_references(batch).unwrap().unwrap());
    let pending_refs = guard
        .archive
        .read_batch_references(&pending)
        .unwrap()
        .unwrap();

    req.generation = "packed".into();
    req.expected = Some(old.clone());
    req.packed_layout = Some(layout.clone());
    let lost = guard.catalog(
        &req,
        |read, bytes| static_fixture::project(&guard.archive, &req, read, bytes),
        |at| {
            if at == Boundary::Renamed {
                Err(CommandError::Format)
            } else {
                Ok(())
            }
        },
    );
    assert!(matches!(lost, Err(CatalogPublicationError::Unknown(_))));
    let renamed = observed_head(&f, "packed");

    let scratch = Scratch::in_dir(f.root.path(), "inactive-packed-copy");
    let stage = scratch.path().join("source-snapshot.sqlite");
    let target = scratch.path().join("inactive.sqlite");
    let destination = scratch.path().join("catalog");
    let archive = scratch.path().join("archive");
    fs::create_dir(&archive).unwrap();
    let archive_pins = [&layout, &data]
        .into_iter()
        .chain(
            original_refs
                .iter()
                .chain([&pending_refs])
                .flat_map(|r| [&r.manifest, &r.parquet]),
        )
        .collect::<Vec<_>>();
    for pin in &archive_pins {
        fs::write(archive.join(&pin.path), assert_pin(&f.paths.archive, pin)).unwrap();
    }
    for root in [&old, &renamed] {
        // Transport just the two known immutable fixture generations. No
        // copied mutable head, scope enrollment or sidecar goes to the target.
        let generation = Path::new(&root.path).parent().unwrap();
        fs::create_dir_all(destination.join(generation)).unwrap();
        fs::write(
            destination.join(&root.path),
            assert_pin(&f.paths.destination, root),
        )
        .unwrap();
        for dir in ["pages", "manifests"] {
            let rel = generation.join(dir);
            fs::create_dir(destination.join(&rel)).unwrap();
            for file in fs::read_dir(f.paths.destination.join(&rel)).unwrap() {
                let file = file.unwrap();
                fs::copy(file.path(), destination.join(&rel).join(file.file_name())).unwrap();
            }
        }
    }
    let live_wal = f.paths.native.with_file_name("native.sqlite-wal");
    let live_bytes = || (fs::read(&f.paths.native).unwrap(), fs::read(&live_wal).ok());
    let before = live_bytes();
    // The only deactivation is on an unpublished detached snapshot inside
    // the backup callback. The real inactive restore then copies that file.
    restore::copy_snapshot(
        live.conn.unchecked_transaction().unwrap(),
        &stage,
        |detached| {
            assert_eq!(
                detached.execute(
                    "UPDATE deployment SET active = 0 WHERE singleton = 1 AND active = 1",
                    []
                )?,
                1
            );
            Ok(())
        },
    )
    .unwrap();
    drop(SqliteTaskStore::restore_inactive(&stage, &target).unwrap());
    let check = |pin: &ObjectPin, run: &str| {
        inactive_fixture::check_copy(&guard, &target, &destination, &archive, pin, run)
    };
    let paths = CopyPaths {
        native: &target,
        destination: &destination,
        archive: &archive,
    };
    let marker = target.with_file_name(native_marker(&target).unwrap());
    assert_eq!(live_bytes(), before);
    assert!(
        check(&renamed, &req.run).is_err(),
        "renamed is not completed"
    );
    assert!(paths.seal(&guard, &renamed, &req.run, || {}).is_err());
    assert!(!marker.exists(), "an unresolved switch cannot leave a seal");

    let complete = guard
        .catalog(
            &req,
            |_, _| panic!("exact replay must not render"),
            |_| Ok(()),
        )
        .unwrap();
    assert_eq!(complete, renamed);
    let sidecar = f.paths.control.join(SIDECAR);
    let facts = fs::read(&sidecar).unwrap();
    let served = fs::read(&head).unwrap();
    let before = live_bytes();
    let rows = batches.clone().map(|batch| batch.events);
    assert_eq!(rows.iter().map(Vec::len).sum::<usize>(), 4);
    assert_eq!(check(&complete, &req.run).unwrap(), rows);
    assert!(
        check(&old, &req.run).is_err(),
        "never substitute the predecessor"
    );
    assert!(check(&complete, "another-run").is_err());
    assert!(
        check(
            &ObjectPin {
                sha256: blob_digest(b"wrong completed root"),
                ..complete.clone()
            },
            &req.run
        )
        .is_err()
    );
    assert!(
        inactive_fixture::check_copy(
            &guard,
            &f.paths.native,
            &destination,
            &archive,
            &complete,
            &req.run,
        )
        .is_err(),
        "active native state is not an inactive copy"
    );
    assert!(
        guard.check_restore_catalog(&live, &live).is_err(),
        "existing restore preflight still refuses packed pins"
    );
    let wal = target.with_file_name("inactive.sqlite-wal");
    assert!(!wal.exists(), "packed readers leave the target closed");
    let recover = || paths.recover(f.paths.clone(), &scope, &f.deployment, &complete, &req.run);
    let exact_database = fs::read(&target).unwrap();
    drop(guard);
    assert!(matches!(recover(), Err(CommandError::Format)));
    let outcome = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", PACKED_CHILD_TEST])
        .env(
            PACKED_CHILD_ENV,
            serde_json::to_string(&(
                f.root.path(),
                scratch.path(),
                &scope,
                &f.deployment,
                &complete,
                &req.run,
                marker_only,
            ))
            .unwrap(),
        )
        .output()
        .unwrap();
    assert_eq!(outcome.status.code(), Some(PACKED_EXIT), "{outcome:?}");
    let sealed = fs::read(&marker).unwrap();
    let sealed_identity = fs::metadata(&marker).unwrap().ino();
    let journaled = fs::read(&sidecar).unwrap();
    let recovered = recover();
    assert_eq!(fs::read(&sidecar).unwrap(), journaled);
    assert_eq!(fs::read(&target).unwrap(), exact_database);
    assert_eq!(fs::read(&head).unwrap(), served);
    assert_eq!(live_bytes(), before);
    assert!(!wal.exists());

    let guard = f.acquire(&scope).unwrap();
    assert!(paths.seal(&guard, &complete, &req.run, || {}).is_err());
    assert_eq!(fs::read(&marker).unwrap(), sealed);
    assert_eq!(fs::metadata(&marker).unwrap().ino(), sealed_identity);
    assert_eq!(fs::read(&sidecar).unwrap(), journaled);
    if marker_only {
        assert!(matches!(recovered, Err(CommandError::Format)));
        assert_eq!(journaled, facts, "the orphan is not adopted");
        assert_eq!(
            inactive_fixture::check_copy(
                &guard,
                &target,
                &destination,
                &archive,
                &complete,
                &req.run
            )
            .unwrap(),
            rows,
            "a fully checked copy and original marker are still insufficient"
        );
        return;
    }
    assert_ne!(journaled, facts, "the child must have retained the receipt");
    let (receipt, recovered_rows) = recovered.unwrap();
    assert_eq!(recovered_rows, rows);
    let receipt_value = serde_json::to_value(&receipt).unwrap();
    assert_eq!(
        receipt_value,
        json!({
            "marker": {"dev": fs::metadata(&marker).unwrap().dev(), "ino": sealed_identity},
            "digest": blob_digest(&sealed),
        })
    );
    let reopen = || paths.reopen(&guard, &complete, &req.run, &receipt);
    let check = |pin: &ObjectPin, run: &str| {
        inactive_fixture::check_copy(&guard, &target, &destination, &archive, pin, run)
    };
    assert_eq!(reopen().unwrap(), rows);
    assert!(paths.reopen(&guard, &old, &req.run, &receipt).is_err());
    assert!(
        paths
            .reopen(&guard, &complete, "another-run", &receipt)
            .is_err()
    );
    assert!(
        restore_handoff::Handoff::reopen(&guard, &target).is_err(),
        "the packed seal must not enter the scoped activation path"
    );

    // Neither a byte-identical database/marker placed at the sealed path
    // nor a byte-identical directory moved underneath it inherits custody.
    let replace = |path: &Path| {
        let saved = path.with_extension("original");
        fs::rename(path, &saved).unwrap();
        fs::copy(&saved, path).unwrap();
        assert!(reopen().is_err(), "substituted {}", path.display());
        fs::rename(saved, path).unwrap();
    };
    replace(&target);
    replace(&marker);
    fs::write(&wal, []).unwrap();
    assert!(
        reopen().is_err(),
        "a closed seal never ignores a WAL overlay"
    );
    fs::remove_file(&wal).unwrap();
    let original_archive = archive.with_extension("original");
    fs::rename(&archive, &original_archive).unwrap();
    fs::create_dir(&archive).unwrap();
    for pin in &archive_pins {
        fs::copy(original_archive.join(&pin.path), archive.join(&pin.path)).unwrap();
    }
    assert!(reopen().is_err(), "same-byte archive directory substitute");
    fs::remove_dir_all(&archive).unwrap();
    fs::rename(original_archive, &archive).unwrap();

    // The same inode with a different valid native snapshot is insufficient
    // even when the packed verifier alone selects the very same rows.
    {
        let detached = SqliteTaskStore::open(&target).unwrap();
        detached
            .conn
            .execute(
                "INSERT INTO worker (incarnation, deployment, logical_id)
                 VALUES ('0123456789fedcba0123456789fedcba', ?1, 'unrelated-worker')",
                [&f.deployment.incarnation],
            )
            .unwrap();
    }
    assert_eq!(check(&complete, &req.run).unwrap(), rows);
    assert!(
        reopen().is_err(),
        "valid SQL at a different closed database cut"
    );
    fs::write(&target, &exact_database).unwrap();
    let mut wrong_version = sealed.clone();
    let version = wrong_version
        .windows(b"selection/1".len())
        .position(|b| b == b"selection/1")
        .unwrap();
    wrong_version[version + b"selection/".len()] = b'0';
    fs::write(&marker, wrong_version).unwrap();
    assert!(reopen().is_err(), "same-inode marker rollback");
    fs::write(&marker, &sealed).unwrap();

    // Substitute a structurally valid ACK in only the candidate database,
    // leaving the exact source SQL and all objects readable.
    let ack = batches[0].manifest.as_ref().unwrap();
    let set_ack = |hash: &str| {
        let detached = SqliteTaskStore::open(&target).unwrap();
        assert_eq!(
            detached
                .conn
                .execute(
                    "UPDATE history_batch SET manifest_hash = ?2 WHERE id = ?1",
                    [&batches[0].batch_id, hash],
                )
                .unwrap(),
            1
        );
        restore::validate_history(&detached.conn).unwrap();
        assert_eq!(
            detached
                .history_batch(&batches[0].batch_id)
                .unwrap()
                .unwrap()
                .manifest
                .unwrap()
                .sha256,
            hash
        );
    };
    set_ack(&blob_digest(b"not the original ACK"));
    assert!(
        check(&complete, &req.run).is_err(),
        "candidate must supply its original ACK"
    );
    assert!(reopen().is_err());
    set_ack(&ack.sha256);
    // SQLite may have changed its physical header on the two commits.
    // Put back the exact sealed closed cut before testing object custody.
    fs::write(&target, &exact_database).unwrap();
    assert_eq!(check(&complete, &req.run).unwrap(), rows);

    // The origin still has every pin; refusing each omission proves there
    // is no fallback to it (or to the standalone static projection).
    let root: serde_json::Value = serde_json::from_slice(&served).unwrap();
    let index_path = root["indexes"]["run"][0]["ref"]["path"].as_str().unwrap();
    let index: serde_json::Value =
        serde_json::from_slice(&fs::read(destination.join(index_path)).unwrap()).unwrap();
    let detail_path = index["data"][0]["detail"]["path"].as_str().unwrap();
    let ack_copy = root["archives"][0]["path"].as_str().unwrap();
    for path in [
        &layout,
        &data,
        &pending_refs.manifest,
        &pending_refs.parquet,
        &original_refs[0].manifest,
        &original_refs[0].parquet,
    ]
    .map(|pin| archive.join(&pin.path))
    .into_iter()
    .chain([&old.path, index_path, detail_path, ack_copy].map(|path| destination.join(path)))
    {
        let bytes = fs::read(&path).unwrap();
        fs::remove_file(&path).unwrap();
        assert!(
            check(&complete, &req.run).is_err(),
            "missing {}",
            path.display()
        );
        assert!(reopen().is_err(), "sealed copy missing {}", path.display());
        fs::write(&path, bytes).unwrap();
    }
    let packed_file = archive.join(&data.path);
    let exact_data = assert_pin(&archive, &data);
    let mut corrupt = exact_data.clone();
    corrupt[0] ^= 1;
    fs::write(&packed_file, corrupt).unwrap();
    assert!(
        check(&complete, &req.run).is_err(),
        "same-length packed corruption"
    );
    assert!(reopen().is_err());
    fs::write(&packed_file, exact_data).unwrap();
    assert_eq!(check(&complete, &req.run).unwrap(), rows);
    drop(guard);
    let saved_target = target.with_extension("original");
    fs::rename(&target, &saved_target).unwrap();
    fs::copy(&saved_target, &target).unwrap();
    assert!(
        recover().is_err(),
        "the retained receipt cannot adopt a byte-identical replacement"
    );
    fs::rename(saved_target, &target).unwrap();
    assert!(
        paths
            .recover(f.paths.clone(), &scope, &f.deployment, &old, &req.run)
            .is_err()
    );
    assert_eq!(
        serde_json::to_value(recover().unwrap().0).unwrap(),
        receipt_value,
        "fresh recovery returns the same original receipt"
    );
    assert_eq!(fs::read(&marker).unwrap(), sealed);
    assert!(!wal.exists());
    let copy = restore_handoff::preparation::open_closed_target(&target).unwrap();
    assert_eq!(
        copy.query_row("SELECT incarnation, active FROM deployment", [], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?))
        })
        .unwrap(),
        (f.deployment.incarnation.clone(), false)
    );
    assert_eq!(
        restore_handoff::pending_in(&copy, &f.deployment.namespace)
            .unwrap()
            .as_ref(),
        Some(&pending)
    );
    drop(copy);

    // Reopen the exact run as a static-only consumer without the candidate
    // DB or archive, and without any catalog head or sidecar in that copy.
    fs::remove_file(&target).unwrap();
    fs::remove_dir_all(&archive).unwrap();
    assert!(!destination.join("catalog-v1.json").exists());
    assert_eq!(
        static_fixture::read_run(&destination, &complete, &req.run).unwrap(),
        (
            layout.clone(),
            original_refs.each_ref().map(|r| r.manifest.clone()),
            rows
        )
    );

    assert_eq!(fs::read(&sidecar).unwrap(), journaled);
    assert_eq!(fs::read(&head).unwrap(), served);
    assert_eq!(live_bytes(), before);
    assert!(restore_handoff::active(&live).unwrap());
    assert_eq!(live.deployment(), &f.deployment);
    assert_eq!(
        restore_handoff::pending(&live).unwrap().as_ref(),
        Some(&pending)
    );
    let mut held_root = Vec::new();
    reader.read_to_end(&mut held_root).unwrap();
    assert_eq!(held_root, assert_pin(&f.paths.destination, &old));
    for pin in archive_pins {
        assert_pin(&f.paths.archive, pin);
    }
}

#[test]
fn managed_v2_refuses_packed_request_and_root_without_opt_in() {
    let f = Fixture::new();
    let scope = f.enroll().unwrap();
    let batch = selection(&f, &scope, "stock");
    let next = selection(&f, &scope, "stock-next");
    let mut req = request("stock", &batch, None);
    req.batches.push(next);
    req.batches.sort();
    let sha256 = blob_digest(b"layout");
    let packed = ObjectPin {
        path: layout_path(&sha256).unwrap(),
        sha256,
        size: 6,
    };
    req.packed_layout = Some(packed.clone());
    let mut guard = f.acquire(&scope).unwrap();
    assert!(matches!(
        guard.publish_catalog(&req, |_, _| panic!("stock must refuse before capture")),
        Err(CatalogPublicationError::Refused(_))
    ));
    let conn = Connection::open_with_flags(
        f.paths.control.join(SIDECAR),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM catalog_capture", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
    req.packed_layout = None;
    assert!(matches!(
        guard.publish_catalog(&req, |read, bytes| {
            let mut root = render_generation(&req, read, bytes)?;
            root.root["packed_layout"] = json!(packed);
            Ok(root)
        }),
        Err(CatalogPublicationError::Refused(_))
    ));
    req.generation = "stock-fresh-id".into();
    let root = guard
        .publish_catalog(&req, |read, bytes| render_generation(&req, read, bytes))
        .unwrap();
    assert_eq!(root, observed_head(&f, &req.generation));
    drop(guard);
    assert!(read_head(f.paths.clone(), &scope, &f.deployment).is_err());
}

#[test]
fn stock_pack_rechecks_proof_at_rename_and_reuses_the_sealed_intent() {
    let f = Fixture::new();
    let scope = f.enroll().unwrap();
    let first = selection(&f, &scope, "first");
    let old = publish(&f, &scope, &request("old", &first, None));
    let old_bytes = assert_pin(&f.paths.destination, &old);
    let mut ids = vec![first, selection(&f, &scope, "second")];
    ids.sort();
    let native = SqliteTaskStore::open_read_only(&f.paths.native).unwrap();
    let acks = ids
        .iter()
        .map(|id| native.history_batch(id).unwrap().unwrap().manifest.unwrap())
        .collect::<Vec<_>>();
    let mut guard = f.acquire(&scope).unwrap();
    let pack = guard.pack_history(&acks).unwrap();
    let mut req = request("packed-stock", &ids[0], Some(old.clone()));
    req.batches = ids;
    req.packed_layout = Some(pack.layout);
    let data = f.paths.archive.join(&pack.parquet.path);
    let modified = fs::metadata(&data).unwrap().modified().unwrap();
    let original = fs::read(&data).unwrap();
    let damaged = [&[original[0] ^ 1], &original[1..]].concat();
    let before_rename = guard.catalog(
        &req,
        |read, bytes| {
            let mut candidate = render_generation(&req, read, bytes)?;
            candidate.root["format"] = json!("rustflow.static-catalog/1");
            Ok(candidate)
        },
        |boundary| {
            if boundary == Boundary::Renaming {
                fs::write(&data, &damaged)?;
                fs::OpenOptions::new()
                    .write(true)
                    .open(&data)?
                    .set_modified(modified)?;
            }
            Ok(())
        },
    );
    assert!(matches!(
        before_rename,
        Err(CatalogPublicationError::Refused(_))
    ));
    assert_eq!(observed_head(&f, "old"), old);
    assert_eq!(fs::read(&data).unwrap(), damaged);
    assert_eq!(fs::metadata(&data).unwrap().modified().unwrap(), modified);
    fs::write(&data, original).unwrap();
    drop(guard);

    // Even byte-identical replacement at a verified name needs a new proof
    // from a fresh call. An earlier verified descriptor is not enough.
    let pin = req.packed_layout.as_ref().unwrap();
    let layout = f.paths.archive.join(&pin.path);
    let parked = f.root.path().join("parked-layout");
    let guard = f.acquire(&scope).unwrap();
    let replaced = guard.catalog(
        &req,
        |_, _| panic!("sealed intent was rebuilt"),
        |boundary| {
            if boundary == Boundary::Renaming {
                fs::rename(&layout, &parked)?;
                fs::copy(&parked, &layout)?;
            }
            Ok(())
        },
    );
    assert!(matches!(replaced, Err(CatalogPublicationError::Refused(_))));
    assert_eq!(observed_head(&f, "old"), old);
    assert_eq!(
        assert_pin(&f.paths.archive, pin),
        fs::read(&parked).unwrap()
    );
    assert_ne!(
        fs::metadata(&layout).unwrap().ino(),
        fs::metadata(&parked).unwrap().ino()
    );
    fs::rename(&layout, f.root.path().join("substituted-layout")).unwrap();
    fs::rename(parked, &layout).unwrap();
    drop(guard);

    let guard = f.acquire(&scope).unwrap();
    let after_rename = guard.catalog(
        &req,
        |_, _| panic!("sealed intent was rebuilt"),
        |boundary| {
            if boundary == Boundary::Renamed {
                return Err(CommandError::Format);
            }
            Ok(())
        },
    );
    assert!(matches!(
        after_rename,
        Err(CatalogPublicationError::Unknown(_))
    ));
    let visible = observed_head(&f, &req.generation);
    drop(guard);
    let guard = f.acquire(&scope).unwrap();
    assert_eq!(
        guard
            .catalog(
                &req,
                |_, _| panic!("sealed intent was rebuilt"),
                |boundary| {
                    assert!(boundary != Boundary::Renaming && boundary != Boundary::Renamed);
                    Ok(())
                }
            )
            .unwrap(),
        visible
    );
    assert_eq!(assert_pin(&f.paths.destination, &old), old_bytes);
}
