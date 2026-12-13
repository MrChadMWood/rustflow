//! Enrolled publication of the same checked sensor cut and its native ACK.
use super::*;
use flow_model::native_history::{BatchManifest, ObjectPin};

struct Owner<'a> {
    engine: &'a Path,
    root: &'a Path,
    archive: PathBuf,
    profile: PathBuf,
}

fn configure(path: &Path, value: &Value) {
    write_config(path, value);
    assign_role(path, OPERATOR);
}

fn enroll<'a>(engine: &'a Path, native: &'a Path, catalog: &Path, pins: &Value) -> Owner<'a> {
    let root = native.parent().unwrap().parent().unwrap();
    let [archive, control] = ["history-archive", "history-control"].map(|name| {
        let path = root.join(name);
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        assign_role(&path, OPERATOR);
        path
    });
    let profile = root.join("history-owner.json");
    let mut owner = json!({
        "version":1, "namespace":pins["workspace"], "incarnation":pins["incarnation"],
        "native_db":native, "archive":archive, "destination":catalog, "control":control,
    });
    configure(&profile, &owner);
    let enrolled = json_reply(
        command_as(engine, root, Some(OPERATOR))
            .args(["history", "enroll"])
            .arg(&profile)
            .output()
            .unwrap(),
    );
    assert_eq!(enrolled["status"], "enrolled");
    owner["scope"] = enrolled["scope"].clone();
    configure(&profile, &owner);
    Owner {
        engine,
        root,
        archive,
        profile,
    }
}

impl Owner<'_> {
    fn export_run(&self, run: &str) -> Value {
        json_reply(
            command_as(self.engine, self.root, Some(OPERATOR))
                .args(["history", "export-next"])
                .arg(&self.profile)
                .args(["--limit", "256", "--run", run])
                .output()
                .unwrap(),
        )
    }

    fn publish(&self, request: &Value, pins: Option<&Value>) -> std::process::Output {
        let request_path = self.root.join("generation.json");
        configure(&request_path, request);
        let mut command =
            if let Some(console) = std::env::var_os("RUSTFLOW_TEST_ORDERED_PASS_CONSOLE") {
                let mut command = command_as(
                    Path::new("/daily-venv/bin/python"),
                    self.root,
                    Some(OPERATOR),
                );
                command
                    .args(["-I", "-B"])
                    .arg(console)
                    .args(["catalog", "publish-managed"]);
                command
            } else {
                let mut command = command_as(self.engine, self.root, Some(OPERATOR));
                command.arg("__catalog_publish_managed");
                command
            };
        command.arg(&self.profile).arg(&request_path);
        if let Some(pins) = pins {
            let path = self.root.join("managed-capture.json");
            configure(&path, pins);
            command.arg("--capture-pins").arg(path);
        }
        command.output().unwrap()
    }
}

pub(super) fn publish(engine: &Path, native: &Path, catalog: &Path, pins: &Value) {
    let owner = enroll(engine, native, catalog, pins);
    let owner_config: Value = serde_json::from_slice(&fs::read(&owner.profile).unwrap()).unwrap();
    let archive = &owner.archive;

    let confirmation = pins["delivery"]["confirmation_commit"].as_str().unwrap();
    let export_run = |run: &str| owner.export_run(run);
    let read_manifest = |run: &str| {
        let response = export_run(run);
        assert_eq!(response["status"], "acknowledged");
        assert_eq!(response["run"], run);
        let pin: ObjectPin = serde_json::from_value(response["manifest"].clone()).unwrap();
        let bytes = fs::read(archive.join(&pin.path)).unwrap();
        let manifest = BatchManifest::decode_pinned(&pin, &bytes).unwrap();
        (manifest, pin, bytes)
    };
    let run = pins["run"].as_str().unwrap();
    let (batch, manifest, bytes) = read_manifest(run);
    assert_eq!(batch.member_ids, [confirmation]);
    assert_eq!(export_run(run), json!({"status":"no_work","run":run}));
    let (foreign, _, foreign_bytes) =
        read_manifest(pins["delivery"]["producer_run"].as_str().unwrap());
    assert_eq!(
        foreign.member_ids,
        [pins["producer_commit"].as_str().unwrap()]
    );
    let publish = |request_pins: &Value, capture_pins: Option<&Value>| {
        owner.publish(request_pins, capture_pins)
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
    let mut wrong_owner = owner_config.clone();
    wrong_owner["incarnation"] = json!("stale-incarnation");
    configure(&owner.profile, &wrong_owner);
    refused(publish(&next, Some(pins)), "HISTORY_SCOPE_UNAVAILABLE");
    configure(&owner.profile, &owner_config);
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

pub(super) fn publish_pass(
    engine: &Path,
    native: &Path,
    catalog: &Path,
    pins: &Value,
    crossed_producer: &str,
) {
    let owner = enroll(engine, native, catalog, pins);
    let run = pins["run"].as_str().unwrap();
    let response = owner.export_run(run);
    let pin: ObjectPin = serde_json::from_value(response["manifest"].clone()).unwrap();
    let bytes = fs::read(owner.archive.join(&pin.path)).unwrap();
    let manifest = BatchManifest::decode_pinned(&pin, &bytes).unwrap();
    assert_eq!(
        manifest.member_ids,
        [pins["confirmation_commit"].as_str().unwrap()]
    );
    let request = json!({
        "generation":"ordered-pass", "expected":null, "run":run,
        "assets":[], "batches":[manifest.batch_id],
    });
    let published = json_reply(owner.publish(&request, Some(pins)));
    let active = catalog.join("catalog-v1.json");
    let seal = fs::read(&active).unwrap();
    assert_eq!(published["root"]["sha256"], blob_digest(&seal));
    assert_eq!(json_reply(owner.publish(&request, Some(pins))), published);
    let detail = run_detail(catalog, &seal);
    let gate = &detail["ordered_pass"];
    let check = &gate["check"];
    let point = &detail["consumption_evidence"];
    assert_eq!(
        check["subject_commit"],
        pins["confirmed"]["producer_commit"]
    );
    assert_eq!(
        check["subject"]["materialization_id"],
        point["materialization"]
    );
    assert_eq!(check["evaluation_commit"], pins["evaluation_commit"]);
    assert_eq!(check["verdict"], "PASS");
    assert_eq!(gate["role"], "required_for_admission");
    assert_eq!(gate["admission"]["evaluation"], pins["sensor_evaluation"]);
    assert_eq!(
        point["retained_confirmation"]["commit"],
        pins["confirmation_commit"]
    );
    assert!(detail.get("capture_window").is_none() && detail.get("cross_run_delivery").is_none());

    let head = published["root"].clone();
    let mut successor = request.clone();
    successor["expected"] = head;
    for (field, wrong) in [
        ("evaluation_commit", json!(crossed_producer)),
        ("confirmation_commit", pins["evaluation_commit"].clone()),
        ("sensor_evaluation", json!(manifest.batch_id)),
    ] {
        let mut crossed = pins.clone();
        crossed[field] = wrong;
        refused(
            owner.publish(&request, Some(&crossed)),
            "CATALOG_MANAGED_REFUSED",
        );
        successor["generation"] = json!(format!("crossed-{field}").replace('_', "-"));
        refused(
            owner.publish(&successor, Some(&crossed)),
            "CATALOG_MANAGED_REFUSED",
        );
        assert_eq!(fs::read(&active).unwrap(), seal);
    }
    let mut crossed = pins.clone();
    crossed["confirmed"]["producer_commit"] = json!(crossed_producer);
    successor["generation"] = json!("crossed-producer");
    refused(
        owner.publish(&successor, Some(&crossed)),
        "CATALOG_MANAGED_REFUSED",
    );
    assert_eq!(fs::read(&active).unwrap(), seal);
    assert_eq!(
        fs::read_dir(catalog.join("generations")).unwrap().count(),
        1
    );
}

/// The real archive ACK and the exact pins for a single settled run.
pub(super) struct PassCut {
    pins: Value,
    batch: String,
    manifest: ObjectPin,
}

pub(super) struct PassCatalog<'a> {
    owner: Owner<'a>,
    directory: &'a Path,
    head: Value,
}

impl<'a> PassCatalog<'a> {
    pub(super) fn new(
        engine: &'a Path,
        native: &'a Path,
        directory: &'a Path,
        pins: &Value,
    ) -> Self {
        Self {
            owner: enroll(engine, native, directory, pins),
            directory,
            head: Value::Null,
        }
    }

    pub(super) fn archive(&self, pins: Value) -> PassCut {
        let run = pins["run"].as_str().unwrap();
        let result = self.owner.export_run(run);
        assert_eq!(result["status"], "acknowledged");
        let manifest: ObjectPin = serde_json::from_value(result["manifest"].clone()).unwrap();
        let bytes = fs::read(self.owner.archive.join(&manifest.path)).unwrap();
        let batch = BatchManifest::decode_pinned(&manifest, &bytes).unwrap();
        assert_eq!(
            batch.member_ids,
            [pins["confirmation_commit"].as_str().unwrap()]
        );
        PassCut {
            pins,
            batch: batch.batch_id,
            manifest,
        }
    }

    fn request(&self, generation: &str, cut: &PassCut) -> Value {
        json!({"generation":generation, "expected":self.head, "run":cut.pins["run"],
               "assets":[], "batches":[cut.batch]})
    }

    pub(super) fn publish(&mut self, generation: &str, cut: &PassCut, revision: i64) -> Value {
        let result = json_reply(
            self.owner
                .publish(&self.request(generation, cut), Some(&cut.pins)),
        );
        assert_eq!(result["status"], "acknowledged");
        self.head = result["root"].clone();
        let root = fs::read(self.directory.join("catalog-v1.json")).unwrap();
        assert_eq!(self.head["sha256"], blob_digest(&root));
        let stored_root: Value = serde_json::from_slice(&root).unwrap();
        let detail = run_detail(self.directory, &root);
        let gate = &detail["ordered_pass"];
        let point = &detail["consumption_evidence"];
        let receipt = &point["retained_confirmation"];
        assert_eq!(gate["check"]["verdict"], "PASS");
        assert_eq!(
            gate["check"]["subject_commit"],
            cut.pins["confirmed"]["producer_commit"]
        );
        assert_eq!(
            gate["check"]["subject"]["materialization_id"],
            point["materialization"]
        );
        assert_eq!(
            gate["check"]["evaluation_commit"],
            cut.pins["evaluation_commit"]
        );
        assert_eq!(gate["admission"]["revision"], revision);
        assert_eq!(
            gate["admission"]["evaluation"],
            cut.pins["sensor_evaluation"]
        );
        assert_eq!(receipt["commit"], cut.pins["confirmation_commit"]);
        let native_selection = json!([
            "rustflow.sqlite-accepted-catalog/1",
            {"namespace":cut.pins["workspace"], "incarnation":cut.pins["incarnation"]},
            detail,
            [[cut.pins["confirmed"]["revision"], cut.pins["confirmed"]["task"],
              receipt["commit"], receipt["outcome_digest"], "Succeeded"]],
            [], [[cut.batch, cut.manifest]],
        ]);
        let digest = blob_digest(&serde_json::to_vec(&native_selection).unwrap());
        assert_eq!(
            stored_root["native"]["read_cut"],
            digest.trim_start_matches("sha256:")
        );
        stored_root["native"].clone()
    }

    pub(super) fn refuse_evaluation(&self, generation: &str, cut: &PassCut, evaluation: &str) {
        let mut pins = cut.pins.clone();
        pins["evaluation_commit"] = json!(evaluation);
        self.refuse(generation, cut, &pins);
    }

    pub(super) fn refuse_crossed(&self, generation: &str, cut: &PassCut, other: &PassCut) {
        let mut pins = cut.pins.clone();
        for field in [
            "evaluation_commit",
            "confirmation_commit",
            "sensor_evaluation",
            "confirmed",
        ] {
            if cut.pins[field] == other.pins[field] {
                continue;
            }
            pins[field] = other.pins[field].clone();
            self.refuse(
                &format!("{generation}-{}", field.replace('_', "-")),
                cut,
                &pins,
            );
            pins[field] = cut.pins[field].clone();
        }
    }

    fn refuse(&self, generation: &str, cut: &PassCut, pins: &Value) {
        let active = self.directory.join("catalog-v1.json");
        let seal = fs::read(&active).unwrap();
        refused(
            self.owner
                .publish(&self.request(generation, cut), Some(pins)),
            "CATALOG_MANAGED_REFUSED",
        );
        assert_eq!(fs::read(&active).unwrap(), seal);
        assert!(!self.directory.join("generations").join(generation).exists());
    }
}
