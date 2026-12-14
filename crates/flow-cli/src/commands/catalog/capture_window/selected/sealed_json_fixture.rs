use super::*;
use crate::commands::catalog::export_capture;
use flow_core::capture_order::InitialBoundary;
use flow_model::{
    identity::blob_digest,
    native_selection::ExactCaptureRequest,
    native_task::{Deployment, Receipt},
};
use flow_store::native_task::{
    CatalogConsumptionEvidence, CatalogConsumptionSelection, SealedJsonOccurrenceEvidence,
    sealed_json_schedule_trigger,
};
use std::fs;
use std::os::unix::fs::PermissionsExt;

#[test]
#[ignore = "requires the stopped native snapshots from the installed sealed JSON journeys"]
fn sealed_json_stopped_inbox_projection() {
    let root = std::path::PathBuf::from(
        std::env::var_os("RUSTFLOW_SEALED_JSON_STOPPED_FIXTURE").expect("installed fixture input"),
    );
    for kind in ["manual", "scheduled"] {
        let path = root.join(kind);
        let pins: Value =
            serde_json::from_slice(&fs::read(path.join("pins.json")).unwrap()).unwrap();
        let db = path.join("workspace/native.sqlite");
        let durable = |suffix| {
            fs::read(path.join(format!("workspace/native.sqlite{suffix}"))).unwrap_or_else(|err| {
                assert_ne!(suffix, "", "{err}");
                assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
                Vec::new()
            })
        };
        let before = ["", "-wal", "-journal"].map(durable);
        let reader = SqliteTaskStore::open_read_only(&db).unwrap();
        let deployment: Deployment = serde_json::from_value(pins["deployment"].clone()).unwrap();
        let exact =
            |name| ExactCaptureRequest::parse_retained(pins[name].as_str().unwrap()).unwrap();
        let original = exact("confirmed_selection");
        let ordered = exact("pending_selection");
        let pending = CaptureSelectionRequest {
            exact_inputs: None,
            ..ordered.as_request()
        };
        let batch: Receipt = serde_json::from_value(pins["batch"]["receipt"].clone()).unwrap();
        let empty: Receipt = serde_json::from_value(pins["empty"]["receipt"].clone()).unwrap();
        let confirmed: Receipt = serde_json::from_value(pins["confirmation"].clone()).unwrap();
        let capture = CatalogCaptureWindowSelection {
            deployment: &deployment,
            original: &original,
            producer_commit: &batch.completion.commit,
            empty: InitialBoundary {
                commit: &empty.completion.commit,
                revision: 2,
            },
            empty_window: pins["empty"]["window"].as_str().unwrap(),
        };
        let request = original.as_request();
        let [input] = request.exact_inputs.unwrap() else {
            panic!("one exact input")
        };
        let scope = |r: &CaptureSelectionRequest<'_>| {
            ConsumptionScope::new(
                &deployment.namespace,
                r.consumer,
                r.target,
                r.target_incarnation,
                r.generation,
            )
            .unwrap()
        };
        let confirm = CatalogConsumptionSelection {
            deployment: deployment.clone(),
            capture: original.clone(),
            producer_commit: batch.completion.commit.clone(),
            consumer_invocation: confirmed.completion.fence.invocation.clone(),
            operation: scope(&request).application_digest(input).unwrap(),
        };
        let commit = &confirmed.completion.commit;
        let (run, point) = reader
            .read_catalog_sealed_json_inbox(&capture, &pending, &confirm, commit)
            .unwrap();
        assert_eq!(point.window.producer_receipt, batch);
        assert_eq!(point.window.empty_receipt, empty);
        let CatalogConsumptionEvidence::Confirmed(retained) = &point.confirmation.evidence else {
            panic!("native confirmation is required");
        };
        assert_eq!(retained.consumer_receipt, confirmed);
        assert_eq!(
            point.window.pending.selection.scope(),
            &scope(&ordered.as_request())
        );
        assert_eq!(
            point.window.pending.selection.batches()[0]
                .batch
                .materializations[0]
                .id,
            *input
        );
        assert_eq!(
            point.window.pending.selection.digest(),
            pins["ordered_pending"]["digest"]
        );
        assert_ne!(scope(&request), scope(&ordered.as_request()));

        let inspect_occurrence = |point: Option<SealedJsonOccurrenceEvidence>,
                                  role,
                                  revision,
                                  receipt: &Receipt| {
            if kind == "manual" {
                assert!(point.is_none() && pins[role].is_null());
                return Value::Null;
            }
            let point = point.expect("accepted schedule occurrence");
            assert_eq!(point.evaluation, pins[role]);
            assert_eq!(
                point.target_cut,
                receipt.completion.fence.invocation.revision
            );
            assert_eq!(
                point.trigger,
                sealed_json_schedule_trigger(request.source, revision).unwrap()
            );
            assert_eq!(
                point.request,
                format!("schedule-tick-v1:{}", (21_000 + revision) * 86_400)
            );
            json!({
                "trigger": point.trigger, "evaluation": point.evaluation, "request": point.request,
                "target_cut": point.target_cut, "schedule_pin": point.schedule_pin, "admission_pin": point.admission_pin,
                "due_utc": point.due_utc.to_string(), "observed_utc": point.observed_utc.to_string(),
            })
        };
        let occurrences = json!({
            "batch": inspect_occurrence(point.batch_occurrence, "batch_evaluation", 0, &batch),
            "empty": inspect_occurrence(point.empty_occurrence, "empty_evaluation", 1, &empty),
        });
        let same_scope = CaptureSelectionRequest {
            exact_inputs: None,
            ..request
        };
        let crossed_empty = CatalogCaptureWindowSelection {
            empty_window: pins["batch"]["window"].as_str().unwrap(),
            ..capture
        };
        assert!(
            reader
                .read_catalog_sealed_json_inbox(&capture, &same_scope, &confirm, commit)
                .is_err()
        );
        assert!(
            reader
                .read_catalog_sealed_json_inbox(&crossed_empty, &pending, &confirm, commit)
                .is_err()
        );
        assert!(
            reader
                .read_catalog_sealed_json_inbox(
                    &capture,
                    &pending,
                    &confirm,
                    &batch.completion.commit
                )
                .is_err()
        );
        let supplied_only = CatalogConsumptionSelection {
            operation: scope(&ordered.as_request())
                .application_digest(input)
                .unwrap(),
            capture: ordered.clone(),
            ..confirm.clone()
        };
        let (_, _, unconfirmed) = reader
            .read_catalog_export_with_consumption(
                &confirm.consumer_invocation.run,
                &[],
                &[],
                &[],
                &supplied_only,
            )
            .unwrap();
        assert_eq!(unconfirmed.evidence, CatalogConsumptionEvidence::Unknown);
        drop(reader);

        assert_eq!(run.deployment, deployment);
        let destination = path.join("published");
        let profile_file = path.join("sealed-json-pins.json");
        fs::create_dir(&destination).unwrap();
        let profile = json!({
            "format": "rustflow.catalog-sealed-json-inbox-pins/1",
            "workspace": deployment.namespace, "incarnation": deployment.incarnation,
            "run": confirm.consumer_invocation.run,
            "confirmation_commit": commit,
            "empty_commit": empty.completion.commit, "empty_window": capture.empty_window,
            "confirmed": {
                "revision": confirm.consumer_invocation.revision, "task": confirm.consumer_invocation.task,
                "operation": confirm.operation, "producer_commit": confirm.producer_commit,
                "recipe": pins["confirmed_selection"],
            },
            "pending": {
                "consumer": pending.consumer, "target": pending.target, "target_incarnation": pending.target_incarnation,
                "generation": pending.generation, "policy_digest": pending.policy, "after": pending.after,
                "limit": pending.limit, "readers": pending.readers.iter().collect::<Vec<_>>(),
                "selection_digest": pins["ordered_pending"]["digest"],
            },
        });
        let export = |file: &Path, profile: &Value| {
            fs::write(file, serde_json::to_vec_pretty(profile).unwrap()).unwrap();
            fs::set_permissions(file, fs::Permissions::from_mode(0o600)).unwrap();
            export_capture(&[
                db.clone().into_os_string(),
                destination.clone().into_os_string(),
                confirm.consumer_invocation.run.clone().into(),
                "--pins".into(),
                file.as_os_str().to_owned(),
            ])
        };
        let result = export(&profile_file, &profile).unwrap();
        let head = destination.join("catalog-v1.json");
        let published = fs::read(&head).unwrap();
        let root: Value = serde_json::from_slice(&published).unwrap();
        assert_eq!(root["generation"], result["generation"]);
        let crossed_file = path.join("refused-sealed-json-pins.json");
        for (pin, value, error) in [
            ("/empty_commit", json!(batch.completion.commit), UNAVAILABLE),
            (
                "/empty_window",
                pins["batch"]["window"].clone(),
                UNAVAILABLE,
            ),
            (
                "/confirmed/recipe",
                pins["pending_selection"].clone(),
                UNAVAILABLE,
            ),
            (
                "/pending/selection_digest",
                json!(blob_digest(b"other pending page")),
                UNAVAILABLE,
            ),
        ] {
            let mut crossed = profile.clone();
            *crossed.pointer_mut(pin).unwrap() = value;
            assert_eq!(export(&crossed_file, &crossed), Err(error));
            assert_eq!(fs::read(&head).unwrap(), published);
        }
        let mut asserted = profile;
        asserted["confirmed"]["occurrence"] = occurrences["batch"].clone();
        assert!(export(&crossed_file, &asserted).is_err());
        assert_eq!(fs::read(&head).unwrap(), published);
        assert_eq!(
            fs::read_dir(destination.join("generations"))
                .unwrap()
                .count(),
            1
        );
        assert_eq!(before, ["", "-wal", "-journal"].map(durable));
        fs::write(
            path.join("expected-occurrences.json"),
            serde_json::to_vec_pretty(&occurrences).unwrap(),
        )
        .unwrap();
    }
}
