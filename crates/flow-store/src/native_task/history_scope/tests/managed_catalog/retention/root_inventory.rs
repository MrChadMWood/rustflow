use super::*;
use std::{collections::BTreeMap, os::unix::fs::MetadataExt, process::Command};

fn packed_request(
    name: &str,
    batches: &[&str],
    layout: &ObjectPin,
    previous: Option<ObjectPin>,
) -> CatalogRequest {
    let mut req = request(name, batches[0], previous);
    req.batches = batches.iter().map(|id| id.to_string()).collect();
    req.batches.sort();
    req.packed_layout = Some(layout.clone());
    req
}

// The static application is out of scope; the writer still uses the stock
// root format, layout binding, sealed pages and all ACK copies.
const FRONTEND: CatalogFrontend = CatalogFrontend {
    index_html: b"fixture index",
    catalog_js: b"fixture catalog",
    source_js: b"fixture source",
    catalog_css: b"fixture css",
};

fn render_packed(
    f: &Fixture,
    req: &CatalogRequest,
    read: CatalogAcceptedRun,
    manifests: &[Vec<u8>],
) -> Result<CatalogCandidate> {
    let archive = HistoryArchive::open(&f.paths.archive)?;
    let (rows, _) =
        archive.read_acknowledged_pack(req.packed_layout.as_ref().unwrap(), &read.archives)?;
    catalog::packed::project(req, read, manifests, rows, Some(FRONTEND))
}

fn origins(inventory: &ArchiveRootInventory, pin: &ObjectPin) -> Vec<HistoryRoot> {
    inventory
        .roots
        .iter()
        .filter(|entry| entry.archive_objects.contains(pin))
        .map(|entry| entry.root.clone())
        .collect()
}

#[test]
fn writer_inventory_keeps_independent_roots_at_one_retained_cut() {
    exercise_inventory(true, None);
}

#[test]
fn passive_inventory_keeps_independent_roots_at_one_retained_cut() {
    exercise_inventory(false, None);
}

#[test]
#[ignore = "requires RF_M503_INSTALLED_FLOW with the public history commands"]
fn wheel_installed_history_inspects_archive_roots() {
    let flow = PathBuf::from(std::env::var_os("RF_M503_INSTALLED_FLOW").unwrap());
    assert!(flow.is_absolute() && flow.ends_with("bin/rflow") && flow.is_file());
    exercise_inventory(false, Some(&flow));
}

#[test]
fn passive_inventory_requires_the_existing_lock_and_exact_enrollment() {
    let f = Fixture::new();
    let scope = f.enroll().unwrap();
    let inspect = |scope, deployment| {
        read_archive_root_inventory(
            f.paths.clone(),
            scope,
            deployment,
            &[],
            &RetainedHistoryPins::default(),
        )
    };
    assert!(inspect(&scope, &f.deployment).unwrap().roots.is_empty());
    let different_scope = if scope == "0".repeat(32) {
        "1".repeat(32)
    } else {
        "0".repeat(32)
    };
    assert!(inspect(&different_scope, &f.deployment).is_err());
    let other = Deployment {
        incarnation: "other".into(),
        ..f.deployment.clone()
    };
    assert!(inspect(&scope, &other).is_err());

    let guard = f.acquire(&scope).unwrap();
    assert!(inspect(&scope, &f.deployment).is_err());
    drop(guard);

    let lock = f.paths.destination.join(LOCK);
    let parked = f.root.path().join("parked-lock");
    fs::rename(&lock, &parked).unwrap();
    assert!(inspect(&scope, &f.deployment).is_err());
    assert!(!lock.exists(), "passive inspection must not create a lock");
    fs::rename(&parked, &lock).unwrap();
    assert!(inspect(&scope, &f.deployment).unwrap().roots.is_empty());
}

fn exercise_inventory(writer: bool, installed: Option<&Path>) {
    let f = Fixture::new();
    let scope = f.enroll().unwrap();
    let [a, b, c, d] =
        ["shared", "pack-ab", "pack-ac", "disjoint"].map(|task| selection(&f, &scope, task));
    let native = SqliteTaskStore::open_read_only(&f.paths.native).unwrap();
    let [ack_a, ack_b, ack_c] =
        [&a, &b, &c].map(|id| native.history_batch(id).unwrap().unwrap().manifest.unwrap());
    let publish_pack = |req: &CatalogRequest| {
        f.acquire(&scope)
            .unwrap()
            .publish_packed_catalog(req, Some(FRONTEND))
            .unwrap()
    };
    let pack = |acks: &[ObjectPin]| f.acquire(&scope).unwrap().pack_history(acks).unwrap();
    let ab = pack(&[ack_a.clone(), ack_b.clone()]);
    let ac = pack(&[ack_a.clone(), ack_c.clone()]);
    let first = publish_pack(&packed_request("first", &[&a, &b], &ab.layout, None));
    let second = publish_pack(&packed_request(
        "second",
        &[&a, &c],
        &ac.layout,
        Some(first.clone()),
    ));
    let disjoint = publish(&f, &scope, &request("third", &d, Some(second.clone())));
    let pending = stop_before_ack(&f, &scope);
    let archive = HistoryArchive::open(&f.paths.archive).unwrap();
    let export = archive.read_batch_references(&pending).unwrap().unwrap();
    let replay = [ack_a.clone(), ack_b, ack_c];
    let mut links = 0;
    assert!(
        f.acquire(&scope)
            .unwrap()
            .pack_history_with(&replay, |at| {
                if at == ExportBoundary::BeforeLink {
                    links += 1;
                    if links == 2 {
                        return Err(CommandError::Format);
                    }
                }
                Ok(())
            })
            .is_err()
    );
    assert_eq!(links, 2, "data linked, layout boundary interrupted");

    let switching = packed_request("switching", &[&a, &c], &ac.layout, Some(disjoint.clone()));
    let mut reached = false;
    assert!(
        f.acquire(&scope)
            .unwrap()
            .catalog(
                &switching,
                |read, bytes| render_packed(&f, &switching, read, bytes),
                |at| {
                    if at == Boundary::Intent {
                        reached = true;
                        return Err(CommandError::Format);
                    }
                    Ok(())
                },
            )
            .is_err()
    );
    assert!(reached);
    let journal = f.paths.control.join(SIDECAR);
    let head = f.paths.destination.join("catalog-v1.json");
    let original_head = fs::read(&head).unwrap();
    let read = |retained: &RetainedHistoryPins| {
        let acks = std::slice::from_ref(&ack_a);
        if writer {
            f.acquire(&scope)
                .unwrap()
                .archive_root_inventory(acks, retained)
        } else {
            read_archive_root_inventory(f.paths.clone(), &scope, &f.deployment, acks, retained)
        }
    };
    let inspect = installed.map(|flow| InstalledInventory::new(flow, &f, &scope));
    let mut selection = BTreeMap::new();
    let mut pins = RetainedHistoryPins::default();
    for (id, reference) in [
        ("reader-one", HistoryReference::Generation(first.clone())),
        ("reader-two", HistoryReference::Generation(second)),
        ("snapshot", HistoryReference::Generation(first.clone())),
        ("archive-consumer", HistoryReference::Batch(ack_a.clone())),
        (
            "pack-replay",
            HistoryReference::Pack {
                acknowledgements: replay.to_vec(),
                layout: None,
            },
        ),
    ] {
        if installed.is_some() {
            let input = match &reference {
                HistoryReference::Generation(root) => json!({"kind": "generation", "root": root}),
                HistoryReference::Batch(ack) => json!({"kind": "batch", "acknowledgement": ack}),
                HistoryReference::Pack {
                    acknowledgements, ..
                } => json!({"kind": "pack", "acknowledgements": acknowledgements}),
            };
            selection.insert(id, json!({"holder": id, "reference": input}));
        }
        pins.pin(id, reference).unwrap();
    }
    let named = |id: &str| HistoryRoot::Retained(id.into());
    let prior_journal = fs::read(&journal).unwrap();
    let prior_native = fs::read(&f.paths.native).unwrap();
    let inv = read(&pins).unwrap();
    if let Some(cli) = &inspect {
        cli.check(&ack_a, &selection, Some(&inv));
    }
    assert_eq!(
        origins(&inv, &ab.parquet),
        [named("reader-one"), named("snapshot")]
    );
    assert_eq!(
        origins(&inv, &ac.parquet),
        [HistoryRoot::CatalogRecovery, named("reader-two")]
    );
    assert_eq!(
        origins(&inv, &export.manifest),
        [HistoryRoot::ExportRecovery]
    );
    assert_eq!(
        origins(&inv, &export.parquet),
        [HistoryRoot::ExportRecovery]
    );
    assert_eq!(
        origins(&inv, &ack_a),
        [
            HistoryRoot::CatalogRecovery,
            HistoryRoot::Acknowledged(a.clone()),
            named("archive-consumer"),
            named("pack-replay"),
            named("reader-one"),
            named("reader-two"),
            named("snapshot"),
        ]
    );
    let recovering = inv
        .roots
        .iter()
        .find(|root| root.root == named("pack-replay"))
        .unwrap();
    assert!(recovering.pack_output_unknown);
    assert_eq!(recovering.batches.len(), 3);

    assert!(
        pins.pin("snapshot", HistoryReference::Batch(ack_a.clone()))
            .is_err()
    );
    pins.unpin("reader-one").unwrap();
    assert!(pins.unpin("reader-one").is_err());
    selection.remove("reader-one");
    let inv = read(&pins).unwrap();
    if let Some(cli) = &inspect {
        cli.check(&ack_a, &selection, Some(&inv));
    }
    assert_eq!(origins(&inv, &ab.parquet), [named("snapshot")]);
    assert!(origins(&inv, &ack_a).contains(&named("reader-two")));
    assert!(!origins(&inv, &ack_a).contains(&named("reader-one")));
    assert_eq!(fs::read(&journal).unwrap(), prior_journal);
    assert_eq!(fs::read(&f.paths.native).unwrap(), prior_native);
    assert_eq!(fs::read(&head).unwrap(), original_head);

    let mut bad = first;
    for change_path in [false, true] {
        bad.sha256 = blob_digest(b"crossed root pin");
        if change_path {
            bad.path = "generations/not-registered/root.json".into();
        }
        pins.pin("unknown", HistoryReference::Generation(bad.clone()))
            .unwrap();
        assert!(read(&pins).is_err());
        pins.unpin("unknown").unwrap();
    }
    let data = f.paths.archive.join(&ab.parquet.path);
    let good = fs::read(&data).unwrap();
    let mut corrupt = good.clone();
    corrupt[0] ^= 1;
    fs::write(&data, corrupt).unwrap();
    assert!(
        read(&pins).is_err(),
        "snapshot still roots the damaged pack"
    );
    if let Some(cli) = &inspect {
        cli.check(&ack_a, &selection, None);
    }
    fs::write(&data, good).unwrap();
    let manifest = f.paths.archive.join(&export.manifest.path);
    let parked = f.root.path().join("parked");
    fs::rename(&manifest, &parked).unwrap();
    assert!(
        read(&pins).is_err(),
        "reservation without manifest is not absent"
    );
    if let Some(cli) = &inspect {
        cli.check(&ack_a, &selection, None);
    }
    fs::rename(&parked, &manifest).unwrap();
    fs::write(&head, b"unregistered serving pointer").unwrap();
    assert!(read(&pins).is_err());
    fs::write(&head, &original_head).unwrap();
    assert!(read(&pins).is_ok());

    pins.pin(
        "packed-reader",
        HistoryReference::Pack {
            acknowledgements: vec![ack_a.clone(), replay[1].clone()],
            layout: Some(ab.layout.clone()),
        },
    )
    .unwrap();
    if let Some(cli) = &inspect {
        selection.insert(
            "packed-reader",
            json!({
                "holder": "packed-reader",
                "reference": {
                    "kind": "pack", "acknowledgements": [&ack_a, &replay[1]], "layout": ab.layout,
                },
            }),
        );
        cli.check(&ack_a, &selection, Some(&read(&pins).unwrap()));
        selection.remove("packed-reader");
    }
    assert_eq!(
        origins(&read(&pins).unwrap(), &ab.parquet),
        [named("packed-reader"), named("snapshot")]
    );
    pins.unpin("snapshot").unwrap();
    selection.remove("snapshot");
    assert_eq!(
        origins(&read(&pins).unwrap(), &ab.parquet),
        [named("packed-reader")]
    );
    pins.unpin("packed-reader").unwrap();
    assert_pin(&f.paths.archive, &ab.parquet);
    pins.pin(
        "crossed-pack",
        HistoryReference::Pack {
            acknowledgements: vec![ack_a.clone(), replay[1].clone()],
            layout: Some(ac.layout.clone()),
        },
    )
    .unwrap();
    assert!(
        read(&pins).is_err(),
        "valid layout with the wrong ACK operands"
    );
    pins.unpin("crossed-pack").unwrap();

    assert!(matches!(
        f.acquire(&scope).unwrap().catalog(
            &switching,
            |_, _| panic!("must replay original capture"),
            |at| if at == Boundary::Renamed {
                Err(CommandError::Format)
            } else {
                Ok(())
            },
        ),
        Err(CatalogPublicationError::Unknown(_))
    ));
    let inv = read(&pins).unwrap();
    if let Some(cli) = &inspect {
        cli.check(&ack_a, &selection, Some(&inv));
    }
    assert_eq!(
        origins(&inv, &ac.parquet),
        [HistoryRoot::CatalogRecovery, named("reader-two")]
    );
    assert!(
        inv.roots
            .iter()
            .any(|r| r.root == HistoryRoot::CompletedHead
                && r.generation.as_ref() == Some(&disjoint))
    );

    let damaged = Connection::open(journal).unwrap();
    damaged
        .execute_batch(
            "PRAGMA foreign_keys = OFF;
         DELETE FROM catalog_capture_binding WHERE generation = 'switching';",
        )
        .unwrap();
    // Even with the pointer restored to the completed head, the broken
    // pending join cannot be misclassified as no recovery root.
    fs::write(&head, original_head).unwrap();
    assert!(read(&pins).is_err());
}

struct InstalledInventory<'a> {
    flow: &'a Path,
    fixture: &'a Fixture,
    profile: PathBuf,
    references: PathBuf,
}

impl<'a> InstalledInventory<'a> {
    fn new(flow: &'a Path, fixture: &'a Fixture, scope: &str) -> Self {
        let profile = fixture.root.path().join("history.json");
        let references = fixture.root.path().join("references.json");
        write_private_json(
            &profile,
            json!({
                "version": 1, "scope": scope, "namespace": fixture.deployment.namespace,
                "incarnation": fixture.deployment.incarnation, "native_db": fixture.paths.native,
                "archive": fixture.paths.archive, "destination": fixture.paths.destination,
                "control": fixture.paths.control,
            }),
        );
        write_private_json(&references, json!({}));
        Self {
            flow,
            fixture,
            profile,
            references,
        }
    }

    fn check(
        &self,
        ack: &ObjectPin,
        retained: &BTreeMap<&str, serde_json::Value>,
        expected: Option<&ArchiveRootInventory>,
    ) {
        let request = json!({
            "version": 1, "acknowledgements": [ack], "retained": retained.values().collect::<Vec<_>>(),
        });
        fs::write(&self.references, request.to_string()).unwrap();
        let before = self.snapshot();
        let output = Command::new(self.flow)
            .args(["history", "inspect-roots"])
            .arg(&self.profile)
            .arg(&self.references)
            .env_remove("PYTHONPATH")
            .output()
            .unwrap();
        assert_eq!(self.snapshot(), before);
        let Some(expected) = expected else {
            assert!(!output.status.success(), "{output:?}");
            assert!(output.stdout.is_empty(), "{output:?}");
            assert!(
                String::from_utf8_lossy(&output.stderr)
                    .contains("HISTORY_ROOT_INVENTORY_UNAVAILABLE"),
                "{output:?}"
            );
            return;
        };
        assert!(
            output.status.success() && output.stderr.is_empty(),
            "{output:?}"
        );
        let actual: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(
            actual["format"],
            "rustflow.history-archive-root-inventory/1"
        );
        assert_eq!(actual["removal_authority"], false);
        let roots = actual["roots"].as_array().unwrap();
        assert_eq!(roots.len(), expected.roots.len());
        for (root, proof) in roots.iter().zip(&expected.roots) {
            let identity = match &proof.root {
                HistoryRoot::CompletedHead => json!({"kind": "completed_head"}),
                HistoryRoot::CatalogRecovery => json!({"kind": "catalog_recovery"}),
                HistoryRoot::ExportRecovery => json!({"kind": "export_recovery"}),
                HistoryRoot::Retained(holder) => json!({"kind": "retained", "holder": holder}),
                HistoryRoot::Acknowledged(batch) => {
                    json!({"kind": "acknowledged", "batch_id": batch})
                }
            };
            assert_eq!(
                root,
                &json!({
                    "root": identity, "batches": proof.batches, "generation": proof.generation,
                    "archive_objects": proof.archive_objects, "pack_output_unknown": proof.pack_output_unknown,
                }),
            );
        }
    }

    fn snapshot(&self) -> BTreeMap<PathBuf, (u64, String)> {
        let paths = &self.fixture.paths;
        let mut files = [
            paths.control.join(SIDECAR),
            paths.native.clone(),
            paths.destination.join("catalog-v1.json"),
        ]
        .to_vec();
        let wal = paths.native.with_file_name("native.sqlite-wal");
        if wal.is_file() {
            files.push(wal);
        }
        files.extend(
            fs::read_dir(&paths.archive)
                .unwrap()
                .map(|entry| entry.unwrap().path()),
        );
        files
            .into_iter()
            .map(|path| {
                let inode = fs::metadata(&path).unwrap().ino();
                let digest = blob_digest(&fs::read(&path).unwrap());
                (path, (inode, digest))
            })
            .collect()
    }
}
