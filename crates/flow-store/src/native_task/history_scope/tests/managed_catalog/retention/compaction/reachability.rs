use super::*;

mod detached_http;

#[test]
fn retained_packed_reader_reopens_its_exact_chain_after_managed_switch() {
    check_retained_packed_reader(false);
}

#[test]
#[ignore = "requires Python 3 and a disposable loopback static HTTP origin"]
fn detached_packed_generation_reads_exact_retained_rows_over_get_only() {
    check_retained_packed_reader(true);
}

fn check_retained_packed_reader(detached: bool) {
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
    let read_current = || read_head(f.paths.clone(), &scope, &f.deployment);
    let (root, layout, data) = {
        let layout = {
            let guard = f.acquire(&scope).unwrap();
            let mut writer = guard.open_active_native(false).unwrap();
            guard
                .archive
                .pack_two::<CommandError>(&batches, |link| {
                    writer.write(|_, _| {
                        guard.verify_authority()?;
                        link()?;
                        Ok(())
                    })
                })
                .unwrap()
        };
        let acquire = || f.acquire(&scope).unwrap();
        let packed = CatalogRequest {
            packed_layout: Some(layout.clone()),
            batches: ids.to_vec(),
            ..request("packed", &ids[0], Some(predecessor.clone()))
        };
        let archive = HistoryArchive::open(&f.paths.archive).unwrap();
        let head = f.paths.destination.join("catalog-v1.json");
        let original_head = fs::read(&head).unwrap();
        let original_inode = fs::metadata(&head).unwrap().ino();
        assert!(matches!(
            acquire().catalog(
                &packed,
                |read, acks| static_fixture::project(&archive, &packed, read, acks),
                |at| if at == Boundary::Intent {
                    Err(CommandError::Format)
                } else {
                    Ok(())
                },
            ),
            Err(CatalogPublicationError::Refused(CommandError::Format))
        ));
        let no_render = |_, _: &[Vec<u8>]| panic!("must replay the original intent");
        let descriptor: serde_json::Value =
            serde_json::from_slice(&assert_pin(&f.paths.archive, &layout)).unwrap();
        let data: ObjectPin = serde_json::from_value(descriptor["data"].clone()).unwrap();
        let parked = f.root.path().join("before-switch");
        let journal = f.paths.control.join(SIDECAR);
        let intent = fs::read(&journal).unwrap();
        for pin in [&layout, &data] {
            let path = f.paths.archive.join(&pin.path);
            let mut substitute = assert_pin(&f.paths.archive, pin);
            substitute[0] ^= 1;
            for replaced in [false, true] {
                let mut reached = false;
                assert!(matches!(
                    acquire().catalog(&packed, no_render, |at| {
                        assert!(at == Boundary::Renaming);
                        reached = true;
                        // Lose or substitute the verified object after the
                        // preflight, at the actual head replacement boundary.
                        fs::rename(&path, &parked)?;
                        if replaced {
                            fs::write(&path, &substitute)?;
                        }
                        Ok(())
                    }),
                    Err(CatalogPublicationError::Refused(CommandError::Io(ref err)))
                        if err.kind() == io::ErrorKind::InvalidData
                            || (!replaced && err.kind() == io::ErrorKind::NotFound)
                ));
                assert!(reached, "must refuse at the pre-replacement packed check");
                assert_eq!(fs::read(&head).unwrap(), original_head);
                assert_eq!(fs::metadata(&head).unwrap().ino(), original_inode);
                assert_eq!(fs::read(&journal).unwrap(), intent);
                fs::rename(&parked, &path).unwrap();
            }
        }
        assert!(matches!(
            acquire().catalog(&packed, no_render, |at| {
                if at == Boundary::Renamed {
                    return Err(CommandError::Format);
                }
                Ok(())
            }),
            Err(CatalogPublicationError::Unknown(_))
        ));
        let switched = observed_head(&f, "packed");
        let switched_inode = fs::metadata(&head).unwrap().ino();
        assert_ne!(switched_inode, original_inode);
        assert!(read_current().is_err(), "a visible root is not completion");
        let root = acquire()
            .catalog(&packed, no_render, |at| {
                assert!(!matches!(at, Boundary::Renaming | Boundary::Renamed));
                Ok(())
            })
            .unwrap();
        assert_eq!(root, switched);
        assert_eq!(fs::metadata(&head).unwrap().ino(), switched_inode);
        (root, layout, data)
    };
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
    let archive = HistoryArchive::open(&f.paths.archive).unwrap();
    let originals = batches
        .each_ref()
        .map(|batch| archive.read_batch_references(batch).unwrap().unwrap());
    let old_root = assert_pin(&f.paths.destination, &predecessor);
    let old: serde_json::Value = serde_json::from_slice(&old_root).unwrap();
    let identities = || {
        [&layout, &data]
            .into_iter()
            .chain(originals.iter().flat_map(|r| [&r.manifest, &r.parquet]))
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
    drop(archive);

    if detached {
        detached_http::check(&f, &root, &original.run, (layout, acks, rows));
    }
}
