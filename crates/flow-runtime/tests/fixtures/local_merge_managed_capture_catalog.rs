//! Enrolled publication of the same checked sensor cut and its native ACK.
use super::*;
use flow_model::native_history::{BatchManifest, ObjectPin};

pub(super) fn publish(engine: &Path, native: &Path, catalog: &Path, pins: &Value) {
    let root = native.parent().unwrap().parent().unwrap();
    let [archive, control] = ["history-archive", "history-control"].map(|name| {
        let path = root.join(name);
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        assign_role(&path, OPERATOR);
        path
    });
    let [profile, request, capture] = [
        "history-owner.json",
        "generation.json",
        "managed-capture.json",
    ]
    .map(|n| root.join(n));
    let configure = |path: &Path, value: &Value| {
        write_config(path, value);
        assign_role(path, OPERATOR);
    };
    let mut owner = json!({
        "version":1, "namespace":pins["workspace"], "incarnation":pins["incarnation"],
        "native_db":native, "archive":archive, "destination":catalog, "control":control,
    });
    configure(&profile, &owner);
    let command = || command_as(engine, root, Some(OPERATOR));
    let enrolled = json_reply(
        command()
            .args(["history", "enroll"])
            .arg(&profile)
            .output()
            .unwrap(),
    );
    assert_eq!(enrolled["status"], "enrolled");
    owner["scope"] = enrolled["scope"].clone();
    configure(&profile, &owner);

    // The outbox is deployment-wide. Export singletons in this multi-run
    // fixture and select the one that actually contains the confirmed run.
    let confirmation = pins["delivery"]["confirmation_commit"].as_str().unwrap();
    let mut confirmed = None;
    let mut other = None;
    for _ in 0..8 {
        let response = json_reply(
            command()
                .args(["history", "export-next"])
                .arg(&profile)
                .args(["--limit", "1"])
                .output()
                .unwrap(),
        );
        if response["status"] == "no_work" {
            break;
        }
        assert_eq!(response["status"], "acknowledged");
        let pin: ObjectPin = serde_json::from_value(response["manifest"].clone()).unwrap();
        let bytes = fs::read(archive.join(&pin.path)).unwrap();
        let manifest = BatchManifest::decode_pinned(&pin, &bytes).unwrap();
        if manifest.member_ids == [confirmation] {
            assert!(confirmed.replace((manifest, pin, bytes)).is_none());
        } else {
            other = Some((manifest, bytes));
        }
        if confirmed.is_some() && other.is_some() {
            break;
        }
    }
    let (batch, manifest, bytes) = confirmed.unwrap();
    let (foreign, foreign_bytes) = other.unwrap();
    let publish = |request_pins: &Value, capture_pins: Option<&Value>| {
        configure(&request, request_pins);
        let mut command = command();
        command
            .arg("__catalog_publish_managed")
            .arg(&profile)
            .arg(&request);
        if let Some(pins) = capture_pins {
            configure(&capture, pins);
            command.arg("--capture-pins").arg(&capture);
        }
        command.output().unwrap()
    };
    let first = json!({
        "generation":"checked-first", "expected":null, "run":pins["run"],
        "assets":[], "batches":[batch.batch_id],
    });
    let published = json_reply(publish(&first, Some(pins)));
    assert_eq!(published["status"], "acknowledged");
    let active = catalog.join("catalog-v1.json");
    let first_seal = fs::read(&active).unwrap();
    assert_eq!(published["root"]["sha256"], blob_digest(&first_seal));
    let point = run_detail(catalog, &first_seal);
    assert_eq!(point["capture_window"]["bound_check"]["verdict"], "FAIL");
    assert_eq!(
        point["consumption_evidence"]["retained_confirmation"]["commit"],
        confirmation
    );
    assert_eq!(
        point["cross_run_delivery"]["held"]["recovery_hold"]["kind"],
        "scoped"
    );

    let mut next = first.clone();
    next["generation"] = json!("checked-successor");
    next["expected"] = published["root"].clone();
    let mut wrong_run = next.clone();
    wrong_run["run"] = pins["delivery"]["producer_run"].clone();
    refused(
        publish(&wrong_run, Some(pins)),
        "INVALID_CATALOG_CAPTURE_WINDOW_PINS",
    );
    for (name, batches) in [
        ("foreign-batch", json!([foreign.batch_id])),
        (
            "missing-batch",
            json!([blob_digest(b"missing archive reservation")]),
        ),
    ] {
        let mut wrong = next.clone();
        wrong["generation"] = json!(name);
        wrong["batches"] = batches;
        refused(publish(&wrong, Some(pins)), "CATALOG_MANAGED_REFUSED");
        assert_eq!(fs::read(&active).unwrap(), first_seal);
    }
    let mut crossed = next.clone();
    crossed["generation"] = json!("crossed-manifest");
    let path = archive.join(&manifest.path);
    fs::write(&path, foreign_bytes).unwrap();
    let refused_crossed = publish(&crossed, Some(pins));
    fs::write(&path, &bytes).unwrap();
    refused(refused_crossed, "CATALOG_MANAGED_REFUSED");
    let mut wrong = pins.clone();
    wrong["delivery"]["held_producer_run"] = wrong["delivery"]["producer_run"].clone();
    let mut requested = next.clone();
    requested["generation"] = json!("crossed-capture");
    refused(publish(&requested, Some(&wrong)), "CATALOG_MANAGED_REFUSED");
    refused(publish(&first, Some(&wrong)), "CATALOG_MANAGED_REFUSED");
    refused(publish(&first, None), "CATALOG_MANAGED_REFUSED");
    let mut wrong_owner = owner.clone();
    wrong_owner["incarnation"] = json!("stale-incarnation");
    configure(&profile, &wrong_owner);
    refused(publish(&next, Some(pins)), "HISTORY_SCOPE_UNAVAILABLE");
    configure(&profile, &owner);
    assert_eq!(fs::read(&active).unwrap(), first_seal);

    let mut ordinary = next.clone();
    ordinary["generation"] = json!("archive-only");
    let ordinary = json_reply(publish(&ordinary, None));
    assert_eq!(ordinary["status"], "acknowledged");
    next["expected"] = ordinary["root"].clone();
    let successor = json_reply(publish(&next, Some(pins)));
    assert_eq!(successor["status"], "acknowledged");
    let seal = fs::read(&active).unwrap();
    assert_eq!(successor["root"]["sha256"], blob_digest(&seal));
    assert_ne!(successor["root"], published["root"]);
    let snapshot = Path::new(pins["source_observation"]["snapshot"].as_str().unwrap());
    let offline = snapshot.with_extension("offline");
    fs::rename(snapshot, &offline).unwrap();
    let replay = json_reply(publish(&first, Some(pins)));
    fs::rename(offline, snapshot).unwrap();
    assert_eq!(replay, published);
    assert_eq!(fs::read(&active).unwrap(), seal);
    let root: Value = serde_json::from_slice(&seal).unwrap();
    let [copy] = root["archives"].as_array().unwrap().as_slice() else {
        panic!("expected exact confirmation batch");
    };
    assert_eq!(
        fs::read(catalog.join(copy["path"].as_str().unwrap())).unwrap(),
        bytes
    );
}
