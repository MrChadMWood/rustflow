//! Trusted formatter shared by the installed owner and native regression.

use super::*;
use flow_model::native_history::ObjectPin;
use flow_store::native_task::{
    CommandError,
    history_scope::{CatalogCandidate, CatalogPublicationError, CatalogRequest, ScopeGuard},
};

#[allow(dead_code, reason = "installed entry point lives in flow-local")]
pub(crate) fn publish(
    guard: &mut ScopeGuard,
    request: &CatalogRequest,
) -> Result<ObjectPin, CatalogPublicationError> {
    if request.packed_layout.is_some() {
        return guard.publish_packed_catalog(request, ui_files::reader());
    }
    let render = |read, supplied_inputs, manifests: &[Vec<u8>]| {
        // The scope calls the formatter only for a fresh capture, never for
        // a registered intent (including one whose response was lost).
        let observation = request
            .observation
            .as_ref()
            .map(observed::capture_managed)
            .transpose()
            .map_err(|_| CommandError::Format)?;
        let projection = project_with_invocations(
            NativeBackend::Sqlite,
            &request.generation,
            &request.run,
            &read,
            manifests.to_vec(),
            observation,
            Details {
                supplied_inputs,
                ..Details::default()
            },
        )
        .map_err(|_| CommandError::Format)?;
        candidate(&request.generation, projection)
    };
    if request.supplied_inputs.is_some() {
        guard.publish_supplied_inputs_catalog(request, |read, inputs, manifests| {
            render(read, Some(inputs), manifests)
        })
    } else {
        guard.publish_catalog(request, |read, manifests| render(read, None, manifests))
    }
}

#[cfg(not(test))]
#[allow(dead_code, reason = "installed entry point lives in flow-local")]
pub(crate) fn publish_attested_capture(
    guard: &mut ScopeGuard,
    request: &CatalogRequest,
    pins: &Path,
) -> Result<Value, Error> {
    use flow_store::native_task::capture_event_time::CatalogAttestedCaptureSelection;

    const INVALID: Error = Error("INVALID_ATTESTED_CAPTURE_PINS");
    let bytes = crate::private_operator_config::read_private_file(
        pins,
        rustix::process::geteuid().as_raw(),
        4096,
    )
    .map_err(|_| INVALID)?;
    let pins: CatalogAttestedCaptureSelection =
        serde_json::from_slice(&bytes).map_err(|_| INVALID)?;
    let digest = identity::blob_digest(
        &[b"rustflow/catalog-attested-capture/1\0".as_slice(), &bytes].concat(),
    );
    let published = guard.publish_attested_capture_catalog(
        request,
        &digest,
        &pins,
        |read, point, manifests| {
            let projection = project_with_invocations(
                NativeBackend::Sqlite,
                &request.generation,
                &request.run,
                &read,
                manifests.to_vec(),
                None,
                Details {
                    attested_capture: Some(point),
                    ..Details::default()
                },
            )
            .map_err(|_| CommandError::Format)?;
            candidate(&request.generation, projection)
        },
    );
    acknowledgment(request, published)
}

pub(super) fn candidate(
    generation: &str,
    projection: Projection,
) -> Result<CatalogCandidate, CommandError> {
    let pages = projection
        .pages
        .into_iter()
        .map(|(_, bytes, reference)| {
            let path = catalog::member_path(generation, MemberKind::Page, &reference)
                .map_err(|_| CommandError::Format)?;
            Ok((path.to_owned(), bytes))
        })
        .collect::<Result<_, CommandError>>()?;
    Ok(CatalogCandidate {
        root: projection.root,
        pages,
        frontend: ui_files::reader(),
    })
}

#[allow(dead_code, reason = "installed entry point lives in flow-local")]
pub(crate) fn acknowledgment(
    request: &CatalogRequest,
    result: Result<ObjectPin, CatalogPublicationError>,
) -> Result<Value, Error> {
    let root = result.map_err(|err| match err {
        CatalogPublicationError::Refused(_) => Error("CATALOG_MANAGED_REFUSED"),
        CatalogPublicationError::Unknown(_) => PUBLICATION_UNKNOWN,
    })?;
    Ok(json!({"status": "acknowledged", "generation": request.generation, "root": root}))
}

#[cfg(test)]
#[test]
fn private_managed_catalog_formats_and_preserves_exact_same_run_generations() {
    use flow_model::{
        native_history::BatchManifest,
        native_task::{
            Completion, Invocation, InvocationId, LossPolicy, OutcomeStatus, TaskCommands,
        },
    };
    use flow_store::{
        native_history::HistoryOutbox,
        native_task::history_scope::{Locators, enroll},
    };
    use std::os::unix::fs::DirBuilderExt;

    let mut nonce = [0; 16];
    File::open("/dev/urandom")
        .unwrap()
        .read_exact(&mut nonce)
        .unwrap();
    let root = std::env::temp_dir().join(format!("flow-catalog-managed-{}", identity::hex(&nonce)));
    fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
    let root = fs::canonicalize(root).unwrap();
    let paths = Locators {
        native: root.join("native.sqlite"),
        archive: root.join("archive"),
        destination: root.join("output"),
        control: root.join("control"),
    };
    for dir in [&paths.archive, &paths.destination, &paths.control] {
        fs::DirBuilder::new().mode(0o700).create(dir).unwrap();
    }
    let mut writer = SqliteTaskStore::initialize(&paths.native, "catalog-managed").unwrap();
    let deployment = writer.deployment().clone();
    let scope = enroll(paths.clone(), &deployment).unwrap();
    let acquire = || ScopeGuard::acquire(paths.clone(), &scope, &deployment).unwrap();
    let worker = writer.register_worker("worker").unwrap();
    let mut accept = |run: &str, task: &str| {
        let invocation = Invocation {
            id: InvocationId {
                run: run.into(),
                revision: "rev".into(),
                task: task.into(),
            },
            definition: identity::blob_digest(b"definition"),
            inputs: identity::blob_digest(b"inputs"),
            output_contract: identity::blob_digest(b"contract"),
            loss_policy: LossPolicy::Hold,
        };
        writer.submit(&invocation).unwrap();
        let fence = writer
            .claim(&invocation.id, &worker, 60_000)
            .unwrap()
            .unwrap()
            .fence;
        writer
            .complete(&Completion {
                fence,
                commit: task.into(),
                status: OutcomeStatus::Succeeded,
                outcome: identity::blob_digest(task.as_bytes()),
            })
            .unwrap();
        let pin = acquire().export_next(1).unwrap().unwrap();
        let bytes = fs::read(paths.archive.join(&pin.path)).unwrap();
        BatchManifest::decode_pinned(&pin, &bytes).unwrap()
    };
    let first = accept("run", "first");
    let other = accept("other", "unrelated");
    let req = CatalogRequest {
        generation: "first".into(),
        expected: None,
        run: "run".into(),
        assets: vec![],
        batches: vec![first.batch_id.clone()],
        observation: None,
        checked_capture_profile: None,
        packed_layout: None,
        supplied_inputs: None,
    };
    assert!(
        publish(
            &mut acquire(),
            &CatalogRequest {
                generation: "wrong-run".into(),
                batches: vec![other.batch_id],
                ..req.clone()
            }
        )
        .is_err()
    );
    let head = paths.destination.join("catalog-v1.json");
    assert!(!head.exists());
    let pin = publish(&mut acquire(), &req).unwrap();
    let original = fs::read(&head).unwrap();
    assert_eq!(identity::blob_digest(&original), pin.sha256);
    let next = accept("run", "second");
    let next_pin = publish(
        &mut acquire(),
        &CatalogRequest {
            generation: "second".into(),
            expected: Some(pin.clone()),
            batches: vec![next.batch_id],
            ..req.clone()
        },
    )
    .unwrap();
    assert_eq!(publish(&mut acquire(), &req).unwrap(), pin);
    assert_eq!(
        identity::blob_digest(&fs::read(&head).unwrap()),
        next_pin.sha256
    );
    assert_eq!(
        fs::read(paths.destination.join(&pin.path)).unwrap(),
        original
    );
    let view: Value = serde_json::from_slice(&original).unwrap();
    let read_page = |kind, reference| {
        let path = catalog::member_path("first", MemberKind::Page, reference).unwrap();
        catalog::read_page(
            File::open(paths.destination.join(path)).unwrap(),
            "first",
            kind,
            reference,
        )
        .unwrap()
    };
    let index = read_page(PageKind::RunIndex, &view["indexes"]["run"][0]["ref"]);
    let detail = read_page(PageKind::RunDetail, &index[0]["detail"]);
    assert_eq!(detail["attempts"].as_array().unwrap().len(), 1);
    assert!(
        detail["attempts"][0]["status"]
            .as_str()
            .unwrap()
            .ends_with("(task first)")
    );
    let reference = &view["archives"][0];
    let copy = catalog::member_path("first", MemberKind::ArchiveManifest, reference).unwrap();
    let original_batch = writer.history_batch(&first.batch_id).unwrap().unwrap();
    let manifest = BatchManifest::decode_pinned(
        original_batch.manifest.as_ref().unwrap(),
        &fs::read(paths.destination.join(copy)).unwrap(),
    )
    .unwrap();
    assert_eq!(manifest, first);
    assert_eq!(
        identity::blob_digest(&fs::read(paths.archive.join(&manifest.parquet.path)).unwrap()),
        first.parquet.sha256
    );
    drop(writer);
    fs::remove_dir_all(root).unwrap();
}
