use super::*;

#[test]
fn retained_packed_reader_reopens_its_exact_chain_after_managed_switch() {
    let f = Fixture::new_format(SidecarFormat::PackedCatalogFixture);
    let scope = f.enroll().unwrap();
    let mut ids = [
        selection(&f, &scope, "original-first"),
        selection(&f, &scope, "original-second"),
    ];
    ids.sort();
    let mut original = request("original", &ids[0], None);
    original.batches = ids.to_vec();
    let mut old_pages = Vec::new();
    let predecessor = f
        .acquire(&scope)
        .unwrap()
        .publish_catalog(&original, |read, acks| {
            let candidate = render_generation(&original, read, acks)?;
            old_pages.clone_from(&candidate.pages);
            Ok(candidate)
        })
        .unwrap();
    let load_batches = || {
        let native = SqliteTaskStore::open_read_only(&f.paths.native).unwrap();
        ids.each_ref()
            .map(|id| native.history_batch(id).unwrap().unwrap())
    };
    let batches = load_batches();
    let rows = batches.clone().map(|batch| batch.events);
    let acks = batches.each_ref().map(|b| b.manifest.clone().unwrap());
    let (root, layout) = {
        let mut guard = f.acquire(&scope).unwrap();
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
        let packed = CatalogRequest {
            packed_layout: Some(layout.clone()),
            batches: ids.to_vec(),
            ..request("packed", &ids[0], Some(predecessor.clone()))
        };
        let archive = HistoryArchive::open(&f.paths.archive).unwrap();
        let root = guard
            .publish_catalog(&packed, |read, acks| {
                static_fixture::project(&archive, &packed, read, acks)
            })
            .unwrap();
        (root, layout)
    };
    let read_current = || read_head(f.paths.clone(), &scope, &f.deployment);
    assert_eq!(read_current().unwrap(), (root.clone(), rows.clone()));

    // Carry the completed immutable root and the independent original SQL
    // operands forward, not a head lookup or a descriptor supplied by a caller.
    let reopen = || -> Result<_> {
        let (selected, copied_acks, projected) =
            static_fixture::read_run(&f.paths.destination, &root, &original.run)?;
        assert_eq!(selected, layout);
        assert_eq!(copied_acks, acks);
        let packed = HistoryArchive::open(&f.paths.archive)?.read_packed(&selected, &batches)?;
        assert_eq!(packed, projected);
        Ok(packed)
    };
    assert_eq!(reopen().unwrap(), rows);
    let descriptor: serde_json::Value =
        serde_json::from_slice(&assert_pin(&f.paths.archive, &layout)).unwrap();
    let data: ObjectPin = serde_json::from_value(descriptor["data"].clone()).unwrap();
    let archive = HistoryArchive::open(&f.paths.archive).unwrap();
    let originals = batches
        .each_ref()
        .map(|batch| archive.read_batch_references(batch).unwrap().unwrap());
    let old_root = assert_pin(&f.paths.destination, &predecessor);
    let old: serde_json::Value = serde_json::from_slice(&old_root).unwrap();
    let retained = [&layout, &data]
        .into_iter()
        .chain(originals.iter().flat_map(|r| [&r.manifest, &r.parquet]));
    let identities = || {
        retained
            .clone()
            .map(|pin| {
                assert_pin(&f.paths.archive, pin);
                fs::metadata(f.paths.archive.join(&pin.path)).unwrap().ino()
            })
            .collect::<Vec<_>>()
    };
    let before = identities();

    // Move the real managed head to a different selection. The old reader
    // must not get the new selection or rely on a hold of the destination lock.
    let later = selection(&f, &scope, "later-only");
    assert!(!ids.contains(&later));
    let successor = request("later", &later, Some(root.clone()));
    let next = publish(&f, &scope, &successor);
    assert_ne!(next, root);
    assert_eq!(observed_head(&f, "later"), next);
    assert!(read_current().is_err(), "the current head is not packed");
    assert_eq!(reopen().unwrap(), rows);
    assert_eq!(load_batches(), batches);
    assert_eq!(identities(), before);
    assert_eq!(assert_pin(&f.paths.destination, &predecessor), old_root);
    for (path, bytes) in old_pages {
        assert_eq!(fs::read(f.paths.destination.join(path)).unwrap(), bytes);
    }
    for (copy, refs) in old["archives"].as_array().unwrap().iter().zip(&originals) {
        assert_eq!(
            fs::read(f.paths.destination.join(copy["path"].as_str().unwrap())).unwrap(),
            assert_pin(&f.paths.archive, &refs.manifest)
        );
    }
    assert!(
        matches!(
            read_retention_report(f.paths.clone(), &scope, &f.deployment, &root),
            Err(CommandError::Format)
        ),
        "the stock retention report does not admit format-5 packed roots"
    );

    let journal = f.paths.control.join(SIDECAR);
    let facts = fs::read(&journal).unwrap();
    let parked = f.root.path().join("parked-original");
    for pin in [&layout, &data] {
        let path = f.paths.archive.join(&pin.path);
        let mut substitute = assert_pin(&f.paths.archive, pin);
        fs::rename(&path, &parked).unwrap();
        io_kind(reopen(), io::ErrorKind::InvalidData);
        substitute[0] ^= 1;
        fs::write(&path, substitute).unwrap();
        io_kind(reopen(), io::ErrorKind::InvalidData);
        fs::rename(&parked, &path).unwrap();
        assert_eq!(reopen().unwrap(), rows);
    }
    assert_eq!(fs::read(&journal).unwrap(), facts);
    assert_eq!(observed_head(&f, "later"), next);
    assert_eq!(identities(), before);
}
