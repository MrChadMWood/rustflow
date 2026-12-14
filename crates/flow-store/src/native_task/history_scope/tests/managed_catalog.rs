use super::*;
use crate::native_task::CatalogAcceptedRun;
use catalog::Boundary;
use serde_json::json;

mod attested_capture;
mod restore_handoff;
mod retention;

fn selection(f: &Fixture, scope: &str, task: &str) -> String {
    f.accept(task);
    let pin = f.acquire(scope).unwrap().export_next(1).unwrap().unwrap();
    BatchManifest::decode_pinned(&pin, &fs::read(f.paths.archive.join(&pin.path)).unwrap())
        .unwrap()
        .batch_id
}

fn request(generation: &str, batch: &str, expected: Option<ObjectPin>) -> CatalogRequest {
    CatalogRequest {
        generation: generation.into(),
        expected,
        run: "run".into(),
        assets: vec![],
        batches: vec![batch.into()],
        observation: None,
        checked_capture_profile: None,
        packed_layout: None,
        supplied_inputs: None,
    }
}

// Protocol tests use a small trusted formatter. The real shared projection
// and passive page lookups are exercised by the flow-cli composition fixture.
fn render(
    req: &CatalogRequest,
    read: CatalogAcceptedRun,
    manifests: &[Vec<u8>],
) -> Result<CatalogCandidate> {
    let generation = &req.generation;
    let bytes = &manifests[0];
    let digest = blob_digest(bytes);
    let hash = &digest[7..];
    let page = b"exact page bytes".to_vec();
    let page_path = format!(
        "generations/{generation}/pages/{}.json",
        &blob_digest(&page)[7..]
    );
    Ok(CatalogCandidate {
        frontend: None,
        root: json!({"format":"rustflow.static-catalog/1", "mode":"export", "generation":generation,
            "native":{"workspace":read.deployment.namespace,"incarnation":read.deployment.incarnation,
                "read_cut":&blob_digest(req.run.as_bytes())[7..],"cut_kind":"selected-native-sha256"},
            "freshness":{"captured_at":read.captured_at},
            "coverage":{"archive":"partial","archive_watermark":null},
            "observation":null,
            "archives":[{"path":format!("generations/{generation}/manifests/{hash}.json"),
                "sha256":hash,"size":bytes.len()}]}),
        pages: vec![(page_path, page)],
    })
}

#[test]
fn lost_catalog_ack_reopens_original_intent_without_second_rename() {
    for loss in [Boundary::Renamed, Boundary::Synced, Boundary::Completed] {
        let f = Fixture::new();
        let scope = f.enroll().unwrap();
        let batch = selection(&f, &scope, "first");
        let mut lifecycle = SqliteTaskStore::open(&f.paths.native).unwrap();
        lifecycle
            .conn
            .busy_timeout(std::time::Duration::ZERO)
            .unwrap();
        let req = request("first", &batch, None);
        let head = f.paths.destination.join("catalog-v1.json");
        let result = f.acquire(&scope).unwrap().catalog(
            &req,
            |read, bytes| render(&req, read, bytes),
            |at| {
                if at == Boundary::Renaming {
                    io_kind(f.acquire(&scope), io::ErrorKind::WouldBlock);
                    assert!(matches!(
                        lifecycle.deactivate(),
                        Err(CommandError::Sqlite(rusqlite::Error::SqliteFailure(err, _)))
                            if err.code == rusqlite::ErrorCode::DatabaseBusy
                    ));
                    assert!(!head.exists());
                }
                if at == loss {
                    Err(CommandError::Format)
                } else {
                    Ok(())
                }
            },
        );
        assert!(matches!(result, Err(CatalogPublicationError::Unknown(_))));
        let served = fs::read(&head).unwrap();
        assert_eq!(
            served,
            fs::read(f.paths.destination.join("generations/first/root.json")).unwrap()
        );
        let replay = f
            .acquire(&scope)
            .unwrap()
            .catalog(
                &req,
                |_, _| panic!("cannot recapture committed intent"),
                |at| {
                    assert!(at != Boundary::Renaming && at != Boundary::Renamed);
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(replay.sha256, blob_digest(&served));
        assert_eq!(fs::read(&head).unwrap(), served);
        let sidecar = Connection::open(f.paths.control.join(SIDECAR)).unwrap();
        for table in [
            "catalog_capture",
            "catalog_capture_binding",
            "catalog_intent",
            "catalog_completion",
        ] {
            assert_eq!(
                sidecar
                    .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r
                        .get::<_, i64>(0))
                    .unwrap(),
                1
            );
        }
    }
}

#[test]
fn pending_catalog_intent_requires_exact_replay_and_valid_head_and_pins() {
    let f = Fixture::new();
    let scope = f.enroll().unwrap();
    let batch = selection(&f, &scope, "first");
    let first = request("first", &batch, None);
    let first_pin = f
        .acquire(&scope)
        .unwrap()
        .publish_catalog(&first, |read, bytes| render(&first, read, bytes))
        .unwrap();
    let next_batch = selection(&f, &scope, "second");
    let next = request("next", &next_batch, Some(first_pin.clone()));
    let head = f.paths.destination.join("catalog-v1.json");
    let original = fs::read(&head).unwrap();
    assert!(
        f.acquire(&scope)
            .unwrap()
            .catalog(
                &next,
                |read, bytes| render(&next, read, bytes),
                |at| {
                    if at == Boundary::Intent {
                        Err(CommandError::Format)
                    } else {
                        Ok(())
                    }
                }
            )
            .is_err()
    );
    assert_eq!(fs::read(&head).unwrap(), original);

    let mut guard = f.acquire(&scope).unwrap();
    let no_render = |_, _: &[Vec<u8>]| panic!("must not render");
    assert!(
        guard
            .publish_catalog(&request("other", &next_batch, Some(first_pin)), no_render)
            .is_err()
    );
    assert!(
        guard
            .publish_catalog(
                &CatalogRequest {
                    batches: vec![batch],
                    ..next.clone()
                },
                no_render
            )
            .is_err()
    );
    let saved_head = f.root.path().join("saved-head");
    fs::rename(&head, &saved_head).unwrap();
    fs::write(&head, b"third head").unwrap();
    assert!(guard.publish_catalog(&next, no_render).is_err());
    assert_eq!(fs::read(&head).unwrap(), b"third head");
    fs::rename(saved_head, &head).unwrap();

    let candidate = f.paths.destination.join("generations/next/root.json");
    let raw = fs::read(&candidate).unwrap();
    fs::write(&candidate, b"changed sealed root").unwrap();
    assert!(guard.publish_catalog(&next, no_render).is_err());
    fs::write(&candidate, raw).unwrap();
    let pages = f.paths.destination.join("generations/next/pages");
    let page = fs::read_dir(pages).unwrap().next().unwrap().unwrap().path();
    let exact = fs::read(&page).unwrap();
    fs::write(&page, b"changed page").unwrap();
    assert!(guard.publish_catalog(&next, no_render).is_err());
    fs::write(&page, exact).unwrap();
    let batch = SqliteTaskStore::open_read_only(&f.paths.native)
        .unwrap()
        .history_batch(&next_batch)
        .unwrap()
        .unwrap();
    let refs = guard
        .archive
        .read_batch_references(&batch)
        .unwrap()
        .unwrap();
    let parquet = f.paths.archive.join(refs.parquet.path);
    let saved = f.root.path().join("saved-parquet");
    fs::rename(&parquet, &saved).unwrap();
    assert!(guard.publish_catalog(&next, no_render).is_err());
    assert_eq!(fs::read(&head).unwrap(), original);
    fs::rename(saved, parquet).unwrap();
    let pin = guard.publish_catalog(&next, no_render).unwrap();
    assert_eq!(pin.sha256, blob_digest(&fs::read(&head).unwrap()));
    assert_ne!(fs::read(&head).unwrap(), original);
    // Completed replay does not compare against the newer head.
    assert_eq!(
        guard.publish_catalog(&first, no_render).unwrap().sha256,
        blob_digest(&original)
    );
    assert!(
        guard
            .publish_catalog(&request("stale", &next_batch, None), no_render)
            .is_err()
    );
}

#[test]
fn capture_only_can_start_fresh_but_stale_deployment_cannot_switch() {
    let f = Fixture::new();
    let scope = f.enroll().unwrap();
    let batch = selection(&f, &scope, "first");
    let req = request("interrupted", &batch, None);
    assert!(
        f.acquire(&scope)
            .unwrap()
            .catalog(
                &req,
                |read, bytes| render(&req, read, bytes),
                |at| {
                    if at == Boundary::Captured {
                        Err(CommandError::Format)
                    } else {
                        Ok(())
                    }
                }
            )
            .is_err()
    );
    let mut guard = f.acquire(&scope).unwrap();
    assert!(
        guard
            .publish_catalog(&req, |_, _| panic!("cannot reuse capture ID"))
            .is_err()
    );
    let next = request("fresh", &batch, None);
    let result = guard.catalog(
        &next,
        |read, bytes| render(&next, read, bytes),
        |at| {
            if at == Boundary::Intent {
                SqliteTaskStore::open(&f.paths.native)
                    .unwrap()
                    .deactivate()?;
            }
            Ok(())
        },
    );
    assert!(matches!(result, Err(CatalogPublicationError::Refused(_))));
    assert!(!f.paths.destination.join("catalog-v1.json").exists());
    drop(guard);
    assert!(f.acquire(&scope).is_err());
}

#[test]
fn latest_completion_without_intent_cannot_authorize_an_older_head() {
    let f = Fixture::new();
    let scope = f.enroll().unwrap();
    let batch = selection(&f, &scope, "original");
    let first = request("original", &batch, None);
    let pin = f
        .acquire(&scope)
        .unwrap()
        .publish_catalog(&first, |read, bytes| render(&first, read, bytes))
        .unwrap();
    // Simulate damaged sidecar evidence; normal publishers cannot do this.
    let sidecar = Connection::open(f.paths.control.join(SIDECAR)).unwrap();
    sidecar
        .execute_batch(
            "PRAGMA foreign_keys = OFF;
             INSERT INTO catalog_completion (generation) VALUES ('missing-intent');",
        )
        .unwrap();
    drop(sidecar);
    let next = request("successor", &batch, Some(pin.clone()));
    assert!(matches!(
        f.acquire(&scope)
            .unwrap()
            .publish_catalog(&next, |_, _| panic!(
                "broken latest completion cannot be skipped"
            )),
        Err(CatalogPublicationError::Refused(_))
    ));
    let head = fs::read(f.paths.destination.join("catalog-v1.json")).unwrap();
    assert_eq!(blob_digest(&head), pin.sha256);
}
