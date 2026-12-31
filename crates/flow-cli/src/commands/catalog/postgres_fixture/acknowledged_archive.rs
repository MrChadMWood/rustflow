//! Installed SELECT-only export of acknowledged batches and invocation evidence.
use super::*;
use flow_model::{
    native_history::{BatchManifest, ObjectPin},
    native_task::Deployment,
};
use flow_store::{native_history::HistoryOutbox, native_task::local_preview::RUN};
use std::os::unix::fs::PermissionsExt;
use std::{thread, time::Instant};

const DB: &str = "catalog_static_archive";
const READER: &str = "catalog_archive_reader";
const LIMITED: &str = "catalog_archive_limited";

#[test]
#[ignore = "requires the installed wheel and dedicated PostgreSQL catalog fixture"]
fn postgres_static_acknowledged_archive() {
    let cli = PathBuf::from(std::env::var_os("CATALOG_PG_FLOW").unwrap());
    let socket = PathBuf::from(std::env::var_os("CATALOG_PG_SOCKET").unwrap());
    let destination = PathBuf::from(std::env::var_os("CATALOG_PG_OUTPUT").unwrap());
    let work = socket.parent().unwrap();
    let archive = work.join("enrolled-archive");
    fs::create_dir(&archive).unwrap();
    fs::set_permissions(&archive, fs::Permissions::from_mode(0o700)).unwrap();
    let mut admin = connect(DB, "postgres");
    let source = work.join("archive-tasks.py");
    // Old-route-only fixture: the PostgreSQL history operator, its archive
    // and the archive-backed catalog read the old route's outbox. A no-op
    // resource on one task keeps this plan there (the `resources` facet); a
    // plain DAG runs on the execution engine, whose outbox `rflow history
    // export-engine` exports. Stage 8 ports these readers to the engine; a
    // move of the resources facet must re-seed this fixture or land that
    // port first.
    fs::write(
        &source,
        "from contextlib import nullcontext\n\
         from rflow.local import resource, task\n\
         @resource\n\
         def fixture():\n    return nullcontext()\n\
         @task(resources={'unused': 'fixture'})\n\
         def first(unused):\n    return False\n\
         @task\n\
         def second():\n    return None\n\
         @task(after=['first', 'second'])\n\
         def third():\n    return 42\n\
         @task(after=['third'])\n\
         def fourth():\n    return 43\n",
    )
    .unwrap();
    let flow = || {
        let mut command = Command::new(&cli);
        command.current_dir(work).env_clear();
        command
    };
    let checked = |command: &mut Command| {
        let output = command.output().unwrap();
        assert!(
            output.status.success() && output.stderr.is_empty(),
            "{output:?}"
        );
        serde_json::from_slice::<Value>(&output.stdout).unwrap()
    };
    checked(
        flow()
            .env(
                "RUSTFLOW_POSTGRES_DSN",
                format!("host='{}' dbname={DB} user=postgres", socket.display()),
            )
            .args(["run", "--postgres"])
            .arg(&source),
    );
    fs::remove_file(source).unwrap();
    let row = admin
        .query_one(
            "SELECT namespace, incarnation FROM flow_native_v1.deployment WHERE active",
            &[],
        )
        .unwrap();
    let deployment = Deployment {
        namespace: row.get(0),
        incarnation: row.get(1),
    };
    let mut native = PostgresTasks::attach(connect(DB, "postgres"), deployment.clone()).unwrap();
    let owner_profile = work.join("history-owner.json");
    let reader_profile = work.join("archive-reader.json");
    let private_json = |path: &Path, body: &Value| {
        OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(path)
            .unwrap()
            .write_all(&serde_json::to_vec(body).unwrap())
            .unwrap();
    };
    let endpoint = json!({
        "version":1, "socket_dir":socket, "socket_owner_uid":fs::metadata(&socket).unwrap().uid(),
        "port":5432, "database":DB, "namespace":deployment.namespace,
    });
    let mut owner = endpoint.clone();
    owner["owner_role"] = json!("postgres");
    owner["incarnation"] = json!(deployment.incarnation);
    owner["archive"] = json!(archive);
    private_json(&owner_profile, &owner);
    let history = |action: &str| {
        let mut command = flow();
        command.args(["history", action]).arg(&owner_profile);
        command
    };
    let export = |limit: &str| {
        let mut command = history("export-next-postgres");
        command.args(["--limit", limit]);
        command
    };
    let selector = |report: Value| {
        let pin: ObjectPin = serde_json::from_value(report["manifest"].clone()).unwrap();
        let id = format!(
            "sha256:{}",
            pin.path
                .strip_prefix("batch-")
                .unwrap()
                .strip_suffix(".json")
                .unwrap()
        );
        json!({"batch_id":id,"manifest":pin})
    };
    checked(&mut history("enroll-postgres"));
    let original = selector(checked(&mut export("1")));
    let second = selector(checked(&mut export("1")));
    let original_id = original["batch_id"].as_str().unwrap();
    let pin: ObjectPin = serde_json::from_value(original["manifest"].clone()).unwrap();
    let second_pin: ObjectPin = serde_json::from_value(second["manifest"].clone()).unwrap();
    let pack_acks = work.join("pack-acks.json");
    let pack_command = |acks: &[&ObjectPin]| {
        private_json(&pack_acks, &json!({"manifests":acks}));
        let mut command = history("pack-postgres");
        command.arg(&pack_acks);
        command
    };
    let pack = checked(&mut pack_command(&[&second_pin, &pin]));
    assert_eq!(pack["status"], "packed");
    let third = selector(checked(&mut export("1")));
    let report = checked(history("read-ack-postgres").arg(original_id));
    assert_eq!(report["manifest"], original["manifest"]);
    let accepted = native.history_batch(original_id).unwrap().unwrap();
    assert_eq!(accepted.events.len(), 1);
    assert!(
        accepted
            .events
            .iter()
            .all(|event| event.invocation.run == RUN)
    );
    let manifest_path = archive.join(&pin.path);
    let bytes = fs::read(&manifest_path).unwrap();
    let manifest = BatchManifest::decode_pinned(&pin, &bytes).unwrap();
    let second_path = archive.join(&second_pin.path);
    let second_bytes = fs::read(&second_path).unwrap();
    let second_manifest = BatchManifest::decode_pinned(&second_pin, &second_bytes).unwrap();
    let third_pin: ObjectPin = serde_json::from_value(third["manifest"].clone()).unwrap();
    let third_bytes = fs::read(archive.join(&third_pin.path)).unwrap();
    let third_manifest = BatchManifest::decode_pinned(&third_pin, &third_bytes).unwrap();
    let point = &accepted.events[0].invocation;

    // Native-only fixture members distinguish a crossed batch from a mixed
    // one which also contains a genuine accepted outcome of the selected run.
    let worker = native.register_worker("archive-fixture").unwrap();
    let accept_other = |native: &mut PostgresTasks, task: &str, commit: &str| {
        let id = InvocationId {
            run: "other-run".into(),
            revision: "rev".into(),
            task: task.into(),
        };
        let digest = identity::blob_digest(b"archive-fixture");
        native
            .submit(&Invocation {
                id: id.clone(),
                definition: digest.clone(),
                inputs: digest.clone(),
                output_contract: digest.clone(),
                loss_policy: LossPolicy::Hold,
            })
            .unwrap();
        let fence = native.claim(&id, &worker, 60_000).unwrap().unwrap().fence;
        native
            .complete(&Completion {
                fence,
                commit: commit.into(),
                status: OutcomeStatus::Succeeded,
                outcome: digest,
            })
            .unwrap();
    };
    accept_other(&mut native, "mixed", "mixed-commit");
    let mixed = selector(checked(&mut export("2")));
    let mixed_batch = native
        .history_batch(mixed["batch_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(
        mixed_batch
            .events
            .iter()
            .filter(|event| event.invocation.run == RUN)
            .count(),
        1
    );
    accept_other(&mut native, "crossed", "crossed-commit");
    let crossed = selector(checked(&mut export("1")));
    accept_other(&mut native, "pending", "pending-commit");
    admin
        .batch_execute(
            "CREATE FUNCTION public.fixture_history_ack() RETURNS trigger LANGUAGE plpgsql
           AS $$ BEGIN RAISE EXCEPTION 'fixture withholds ACK'; END $$;
         CREATE TRIGGER fixture_history_ack BEFORE UPDATE ON flow_native_v1.history_batch
           FOR EACH ROW EXECUTE FUNCTION public.fixture_history_ack();",
        )
        .unwrap();
    assert!(!export("1").output().unwrap().status.success());
    admin
        .batch_execute(
            "DROP TRIGGER fixture_history_ack ON flow_native_v1.history_batch;
         DROP FUNCTION public.fixture_history_ack()",
        )
        .unwrap();
    let pending_id: String = admin
        .query_one(
            "SELECT id FROM flow_native_v1.history_batch WHERE manifest_hash IS NULL",
            &[],
        )
        .unwrap()
        .get(0);
    let pending = native.history_batch(&pending_id).unwrap().unwrap();
    let pending_pin = HistoryArchive::open(&archive)
        .unwrap()
        .read_batch_references(&pending)
        .unwrap()
        .unwrap()
        .manifest;
    let pending = json!({"batch_id":pending_id,"manifest":pending_pin});

    admin.batch_execute(
        "CREATE ROLE catalog_archive_reader LOGIN NOINHERIT;
         CREATE ROLE catalog_archive_limited LOGIN NOINHERIT;
         REVOKE ALL ON DATABASE catalog_static_archive FROM PUBLIC;
         GRANT CONNECT ON DATABASE catalog_static_archive TO catalog_archive_reader, catalog_archive_limited;
         REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA flow_native_v1 FROM PUBLIC;
         GRANT USAGE ON SCHEMA flow_native_v1 TO catalog_archive_reader, catalog_archive_limited;
         GRANT SELECT ON flow_native_v1.deployment, flow_native_v1.attempt, flow_native_v1.worker,
           flow_native_v1.acceptance TO catalog_archive_reader, catalog_archive_limited;
         GRANT SELECT ON flow_native_v1.local_preview_v1, flow_native_v1.history_local_archive,
            flow_native_v1.history_batch, flow_native_v1.outcome_outbox TO catalog_archive_reader;
         GRANT SELECT ON flow_native_v1.invocation, flow_native_v1.write_reservation,
            flow_native_v1.write_exclusion_release, flow_native_v1.dispatch_gate_seal,
            flow_native_v1.non_start_use, flow_native_v1.deliberate_repeat,
            flow_native_v1.deliberate_repeat_use, flow_native_v1.once_recovery_use
            TO catalog_archive_reader;
         GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO catalog_archive_reader;",
    ).unwrap();
    let mut profile = endpoint;
    profile["reader_role"] = json!(READER);
    profile["deployment_incarnation"] = json!(deployment.incarnation);
    profile["run"] = json!(RUN);
    profile["assets"] = json!([]);
    profile["archive"] = json!({"root":archive,"batches":[original, second]});
    profile["invocations"] = json!([point]);
    let publish_to = |profile: &Value, output: &Path| {
        private_json(&reader_profile, profile);
        let mut command = flow();
        command
            .env(
                "RUSTFLOW_POSTGRES_DSN",
                "postgres://ambient.invalid/ignored",
            )
            .args(["catalog", "export-postgres"])
            .arg(&reader_profile)
            .arg(output);
        command
    };
    let catalog = |profile: &Value| publish_to(profile, &destination);
    let head_path = destination.join("catalog-v1.json");
    let first = checked(&mut catalog(&profile));
    let head = fs::read(&head_path).unwrap();
    let first_root: Value = serde_json::from_slice(&head).unwrap();
    let inspect_with = |profile: &Value, include_older: bool| {
        private_json(&reader_profile, profile);
        let mut command = flow();
        command
            .args(["history", "inspect-retention-postgres"])
            .arg(&reader_profile)
            .arg(&destination);
        if include_older {
            command.arg("--include-older");
        }
        command
    };
    let inspect = |profile: &Value| inspect_with(profile, false);
    let refuse_inspection = |profile: &Value, expected_head: &[u8]| {
        let output = inspect(profile).output().unwrap();
        assert!(
            !output.status.success()
                && output.stdout.is_empty()
                && String::from_utf8_lossy(&output.stderr)
                    .contains("HISTORY_POSTGRES_RETENTION_UNAVAILABLE"),
            "{output:?}"
        );
        assert_eq!(fs::read(&head_path).unwrap(), expected_head);
    };
    refuse_inspection(&profile, &head);
    let generations = destination.join("generations");
    let refuse = |profile: &Value| {
        let output = catalog(profile).output().unwrap();
        assert!(
            !output.status.success() && output.stdout.is_empty(),
            "{output:?}"
        );
        assert_eq!(fs::read(&head_path).unwrap(), head);
        assert_eq!(fs::read_dir(&generations).unwrap().count(), 1);
    };
    for selection in [mixed, crossed, pending] {
        let mut invalid = profile.clone();
        invalid["archive"]["batches"] = json!([original, selection]);
        // The pending reservation matches this other run; only ACK is absent.
        if selection["batch_id"] == pending_id {
            invalid["run"] = json!("other-run");
            invalid["invocations"] = json!([]);
            invalid["archive"]["batches"] = json!([selection]);
        }
        refuse(&invalid);
    }
    let mut invalid = profile.clone();
    invalid["archive"]["batches"][1]["manifest"]["sha256"] =
        json!(identity::blob_digest(b"crossed-pin"));
    refuse(&invalid);
    invalid = profile.clone();
    invalid["archive"]["batches"] = json!([original, original]);
    refuse(&invalid);
    invalid["archive"]["batches"] = json!([]);
    refuse(&invalid);
    invalid = profile.clone();
    invalid["invocations"][0]["run"] = json!("other-run");
    refuse(&invalid);
    invalid = profile.clone();
    invalid["reader_role"] = json!(LIMITED);
    refuse(&invalid);
    invalid["reader_role"] = json!("postgres");
    refuse(&invalid);
    let alternate = work.join("alternate-archive");
    fs::rename(&archive, &alternate).unwrap();
    invalid = profile.clone();
    invalid["archive"]["root"] = json!(alternate);
    refuse(&invalid);
    fs::rename(&alternate, &archive).unwrap();
    for path in [&manifest_path, &archive.join(&second_manifest.parquet.path)] {
        let saved = archive.join("fixture-saved");
        fs::rename(path, &saved).unwrap();
        refuse(&profile);
        fs::write(path, b"damaged fixture").unwrap();
        refuse(&profile);
        fs::rename(saved, path).unwrap();
    }
    // The successor retains a different selection. The first batch remains
    // required by the predecessor alone.
    let first_profile = profile.clone();
    profile["archive"]["batches"] = json!([second]);
    let repeat = checked(&mut catalog(&profile));
    assert_ne!(repeat["generation"], first["generation"]);
    assert_eq!(
        native.history_batch(original_id).unwrap().unwrap(),
        accepted
    );
    let new_head = fs::read(&head_path).unwrap();
    let second_root: Value = serde_json::from_slice(&new_head).unwrap();
    for (root, selected) in [
        (
            &first_root,
            vec![(&pin, &bytes), (&second_pin, &second_bytes)],
        ),
        (&second_root, vec![(&second_pin, &second_bytes)]),
    ] {
        let copies = root["archives"].as_array().unwrap();
        assert_eq!(copies.len(), selected.len());
        for (pin, bytes) in selected {
            let copy = copies
                .iter()
                .find(|copy| copy["sha256"].as_str() == pin.sha256.strip_prefix("sha256:"))
                .unwrap();
            assert_eq!(
                fs::read(destination.join(copy["path"].as_str().unwrap())).unwrap(),
                *bytes
            );
            assert_eq!(copy["size"], pin.size);
        }
    }
    let retention = checked(&mut inspect(&profile));
    assert_eq!(
        retention["verification"],
        "selected_acknowledged_archive_objects"
    );
    assert_eq!(
        retention["previous"]["root"],
        second_root["postgres_archive_retention"]["previous"]
    );
    for (side, root, selected) in [
        (
            "previous",
            &first_root,
            vec![(&pin, &manifest), (&second_pin, &second_manifest)],
        ),
        ("head", &second_root, vec![(&second_pin, &second_manifest)]),
    ] {
        let generation = root["generation"].as_str().unwrap();
        let pins = &retention[side];
        assert_eq!(pins["run"], RUN);
        let path = format!("generations/{generation}/root.json");
        let root_bytes = fs::read(destination.join(&path)).unwrap();
        assert_eq!(
            pins["root"],
            json!({
                "path":path,"sha256":identity::blob_digest(&root_bytes),"size":root_bytes.len(),
            })
        );
        let archives = pins["archives"].as_array().unwrap();
        assert_eq!(archives.len(), selected.len());
        for (pin, manifest) in selected {
            let entry = archives
                .iter()
                .find(|a| a["batch_id"] == manifest.batch_id)
                .unwrap();
            assert_eq!(
                entry["archive"],
                json!({"manifest":pin,"parquet":manifest.parquet})
            );
            assert_eq!(
                entry["catalog_copy"],
                json!({
                    "path":format!("generations/{generation}/manifests/{}.json", &pin.sha256[7..]),
                    "sha256":pin.sha256, "size":pin.size,
                })
            );
        }
    }
    refuse_inspection(&first_profile, &new_head);
    for role in [LIMITED, "postgres"] {
        let mut invalid = profile.clone();
        invalid["reader_role"] = json!(role);
        refuse_inspection(&invalid, &new_head);
    }
    let mut wrong_incarnation = profile.clone();
    wrong_incarnation["deployment_incarnation"] = json!("another-incarnation");
    refuse_inspection(&wrong_incarnation, &new_head);
    let previous_root = destination.join(retention["previous"]["root"]["path"].as_str().unwrap());
    let original_copy = retention["previous"]["archives"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["batch_id"] == original_id)
        .unwrap();
    let original_copy = destination.join(original_copy["catalog_copy"]["path"].as_str().unwrap());
    let saved = work.join("retention-saved");
    for (path, damaged) in [
        (previous_root, new_head.as_slice()),
        (original_copy, second_bytes.as_slice()),
        (manifest_path, b"bad archive manifest"),
        (archive.join(&manifest.parquet.path), b"bad Parquet"),
    ] {
        fs::rename(&path, &saved).unwrap();
        refuse_inspection(&profile, &new_head);
        fs::write(&path, damaged).unwrap();
        refuse_inspection(&profile, &new_head);
        fs::rename(&saved, path).unwrap();
    }
    // A valid static pin and matching local objects cannot substitute for
    // a PostgreSQL ACK. Settle the earlier pending fixture before withholding
    // the first batch's ACK to preserve the one-pending-batch constraint.
    checked(&mut export("1"));
    assert_eq!(admin.execute(
        "UPDATE flow_native_v1.history_batch SET manifest_hash=NULL, manifest_size=NULL WHERE id=$1",
        &[&original_id],
    ).unwrap(), 1);
    refuse_inspection(&profile, &new_head);
    assert_eq!(admin.execute(
        "UPDATE flow_native_v1.history_batch SET manifest_hash=$2, manifest_size=$3 WHERE id=$1 AND manifest_hash IS NULL",
        &[&original_id, &pin.sha256, &(pin.size as i64)],
    ).unwrap(), 1);
    assert_eq!(checked(&mut inspect(&profile)), retention);
    assert_eq!(fs::read(&head_path).unwrap(), new_head);
    assert_eq!(fs::read_dir(&generations).unwrap().count(), 2);
    let refused_chain = |profile: &Value, expected_head: &[u8]| {
        assert_refused_retention(inspect_with(profile, true).output().unwrap());
        assert_eq!(fs::read(&head_path).unwrap(), expected_head);
    };
    refused_chain(&profile, &new_head);

    // Publish a third actual generation selecting a real disjoint ACKed
    // batch. Both older roots retain the pins sealed when they were serving.
    profile["archive"]["batches"] = json!([third]);
    checked(&mut catalog(&profile));
    let third_head = fs::read(&head_path).unwrap();
    let third_root: Value = serde_json::from_slice(&third_head).unwrap();
    let unrelated = work.join("unrelated-catalog");
    fs::create_dir(&unrelated).unwrap();
    fs::set_permissions(&unrelated, fs::Permissions::from_mode(0o700)).unwrap();
    checked(&mut publish_to(&profile, &unrelated));
    let unrelated_root = fs::read(unrelated.join("catalog-v1.json")).unwrap();
    let pair = checked(&mut inspect(&profile));
    assert!(pair.get("older").is_none());
    assert_eq!(pair["previous"], retention["head"]);
    let chain = checked(&mut inspect_with(&profile, true));
    assert_eq!(chain["head"], pair["head"]);
    assert_eq!(chain["previous"], pair["previous"]);
    assert_eq!(chain["older"], retention["previous"]);
    assert_eq!(
        chain["older"]["root"],
        second_root["postgres_archive_retention"]["previous"]
    );
    assert_eq!(
        chain["previous"]["root"],
        third_root["postgres_archive_retention"]["previous"]
    );
    assert_eq!(
        chain["head"]["archives"][0]["archive"],
        json!({"manifest":third_pin,"parquet":third_manifest.parquet})
    );
    assert_eq!(chain["removal_authority"], false);
    assert_eq!(
        chain["archive_binding"],
        third_root["postgres_archive_retention"]["binding"]
    );
    assert_required_objects(
        &chain,
        &[
            (&pin, &manifest.parquet, &["older"]),
            (
                &second_pin,
                &second_manifest.parquet,
                &["previous", "older"],
            ),
            (&third_pin, &third_manifest.parquet, &["head"]),
        ],
    );
    assert_required_objects(
        &pair,
        &[
            (&second_pin, &second_manifest.parquet, &["previous"]),
            (&third_pin, &third_manifest.parquet, &["head"]),
        ],
    );
    for only_older in chain["older"]["archives"].as_array().unwrap() {
        assert_ne!(
            only_older["archive"]["parquet"],
            chain["head"]["archives"][0]["archive"]["parquet"]
        );
    }
    let oldest_root = destination.join(chain["older"]["root"]["path"].as_str().unwrap());
    let oldest_copy = chain["older"]["archives"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["batch_id"] == original_id)
        .unwrap()["catalog_copy"]["path"]
        .as_str()
        .unwrap();
    for (path, replacement) in [
        (oldest_root, unrelated_root.as_slice()),
        (destination.join(oldest_copy), third_bytes.as_slice()),
        (archive.join(&manifest.parquet.path), b"unrelated Parquet"),
    ] {
        fs::rename(&path, &saved).unwrap();
        refused_chain(&profile, &third_head);
        assert_eq!(checked(&mut inspect(&profile)), pair);
        fs::write(&path, replacement).unwrap();
        refused_chain(&profile, &third_head);
        assert_eq!(checked(&mut inspect(&profile)), pair);
        fs::rename(&saved, path).unwrap();
    }
    // The second batch is shared by two committed roots. Both original
    // objects are required even though every catalog copy remains intact.
    for (required, other) in [
        (&second_pin, &third_pin),
        (&second_manifest.parquet, &third_manifest.parquet),
    ] {
        let path = archive.join(&required.path);
        fs::rename(&path, &saved).unwrap();
        for status in ["missing", "wrong_version_or_corrupt"] {
            if status == "wrong_version_or_corrupt" {
                fs::copy(archive.join(&other.path), &path).unwrap();
            }
            let stderr = assert_refused_retention(inspect_with(&profile, true).output().unwrap());
            let diagnostic = stderr
                .lines()
                .find_map(|line| line.strip_prefix("HISTORY_POSTGRES_RETENTION_OBJECT "))
                .unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(diagnostic).unwrap(),
                json!({
                    "status":status,"batch_id":second_manifest.batch_id,"expected":required,
                })
            );
            assert_eq!(fs::read(&head_path).unwrap(), third_head);
        }
        fs::rename(&saved, path).unwrap();
        assert_eq!(checked(&mut inspect_with(&profile, true)), chain);
    }
    for role in [LIMITED, "postgres"] {
        let mut invalid = profile.clone();
        invalid["reader_role"] = json!(role);
        refused_chain(&invalid, &third_head);
    }
    admin
        .batch_execute("GRANT UPDATE ON flow_native_v1.history_batch TO catalog_archive_reader")
        .unwrap();
    refused_chain(&profile, &third_head);
    admin
        .batch_execute("REVOKE UPDATE ON flow_native_v1.history_batch FROM catalog_archive_reader")
        .unwrap();

    // The cooperative publisher shares the destination lock. Force an
    // out-of-protocol pointer move while the reader waits on real SQL so the
    // final head recheck is exercised instead of testing lock contention.
    let mut held = admin.transaction().unwrap();
    held.batch_execute("LOCK TABLE flow_native_v1.history_local_archive IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    let child = inspect_with(&profile, true)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut observer = connect(DB, "postgres");
    let deadline = Instant::now() + Duration::from_millis(1500);
    while !observer
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity
         WHERE application_name='rustflow_catalog_retention' AND wait_event_type='Lock')",
            &[],
        )
        .unwrap()
        .get::<_, bool>(0)
    {
        assert!(
            Instant::now() < deadline,
            "retention reader did not reach the SQL barrier"
        );
        thread::sleep(Duration::from_millis(10));
    }
    let moving_pointer = work.join("old-pointing-head");
    fs::hard_link(
        destination.join(chain["previous"]["root"]["path"].as_str().unwrap()),
        &moving_pointer,
    )
    .unwrap();
    fs::rename(moving_pointer, &head_path).unwrap();
    held.commit().unwrap();
    assert_refused_retention(child.wait_with_output().unwrap());
    assert_eq!(fs::read(&head_path).unwrap(), new_head);
    let restored = work.join("restore-head");
    fs::hard_link(
        destination.join(chain["head"]["root"]["path"].as_str().unwrap()),
        &restored,
    )
    .unwrap();
    fs::rename(restored, &head_path).unwrap();
    assert_eq!(checked(&mut inspect_with(&profile, true)), chain);
    assert_eq!(fs::read_dir(&generations).unwrap().count(), 3);
    println!("CATALOG_PG_RETENTION {chain}");

    // A later ACK does not enter the original pack or change its identity.
    assert_eq!(checked(&mut pack_command(&[&pin, &second_pin])), pack);
    let wrong_pin = ObjectPin {
        sha256: third_pin.sha256.clone(),
        ..pin.clone()
    };
    let wrong = pack_command(&[&wrong_pin, &second_pin]).output().unwrap();
    assert!(
        !wrong.status.success()
            && wrong.stdout.is_empty()
            && String::from_utf8_lossy(&wrong.stderr).contains("HISTORY_PACK_UNCONFIRMED")
    );
    let mut packed_profile = profile.clone();
    packed_profile
        .as_object_mut()
        .unwrap()
        .remove("invocations");
    packed_profile["archive"]["batches"] = json!([original, second]);
    packed_profile["archive"]["packed_layout"] = pack["layout"].clone();
    let mut crossed = packed_profile.clone();
    crossed["archive"]["batches"] = json!([original, third]);
    let refuse_pack_view = |request: &Value, expected_head: &[u8]| {
        let output = catalog(request).output().unwrap();
        assert!(
            !output.status.success()
                && output.stdout.is_empty()
                && String::from_utf8_lossy(&output.stderr).contains("CATALOG_ARCHIVE_UNAVAILABLE")
        );
        assert_eq!(fs::read(&head_path).unwrap(), expected_head);
    };
    refuse_pack_view(&crossed, &third_head);
    let compact_data = archive.join(pack["parquet"]["path"].as_str().unwrap());
    let other_data = archive.join(&third_manifest.parquet.path);
    fs::rename(&compact_data, &saved).unwrap();
    refuse_pack_view(&packed_profile, &third_head);
    fs::copy(other_data, &compact_data).unwrap();
    refuse_pack_view(&packed_profile, &third_head);
    fs::rename(&saved, &compact_data).unwrap();

    checked(&mut catalog(&packed_profile));
    let compact_head = fs::read(&head_path).unwrap();
    let compact_root: Value = serde_json::from_slice(&compact_head).unwrap();
    let compact_retention = checked(&mut inspect_with(&packed_profile, true));
    assert_eq!(compact_retention["previous"], chain["head"]);
    assert_eq!(compact_retention["older"], chain["previous"]);
    assert_eq!(
        compact_retention["head"]["pack"],
        json!({"layout":pack["layout"],"parquet":pack["parquet"]})
    );
    assert_eq!(compact_retention["removal_authority"], false);
    for (kind, key) in [("packed_layout", "layout"), ("packed_parquet", "parquet")] {
        assert!(
            compact_retention["required_archive_objects"]
                .as_array()
                .unwrap()
                .contains(&json!({
                    "kind":kind,"pin":pack[key],"required_by":[compact_retention["head"]["root"]],
                }))
        );
    }
    for prior in [&chain["head"], &chain["previous"], &chain["older"]] {
        let root: ObjectPin = serde_json::from_value(prior["root"].clone()).unwrap();
        let raw = fs::read(destination.join(&root.path)).unwrap();
        assert_eq!(raw.len() as u64, root.size);
        assert_eq!(flow_model::identity::blob_digest(&raw), root.sha256);
    }
    refuse_inspection(&profile, &compact_head);
    fs::rename(&compact_data, &saved).unwrap();
    refused_chain(&packed_profile, &compact_head);
    fs::rename(&saved, &compact_data).unwrap();
    assert_eq!(
        checked(&mut inspect_with(&packed_profile, true)),
        compact_retention
    );

    // Detached typed reopen uses only the unchanged external pin evidence
    // plus the compact objects; there are no original objects in this copy.
    let detached_pack = work.join("detached-pack");
    fs::create_dir(&detached_pack).unwrap();
    for key in ["layout", "parquet"] {
        let name = pack[key]["path"].as_str().unwrap();
        fs::copy(archive.join(name), detached_pack.join(name)).unwrap();
    }
    let layout_pin = work.join("layout-pin.json");
    private_json(&layout_pin, &pack["layout"]);
    private_json(&pack_acks, &json!({"manifests":[pin,second_pin]}));
    let detached = checked(
        flow()
            .args(["history", "inspect-pack"])
            .arg(&detached_pack)
            .arg(&layout_pin)
            .arg(&pack_acks)
            .args(["--run", RUN]),
    );
    assert_eq!(detached["status"], "verified");
    assert_eq!(detached["layout"], pack["layout"]);
    println!(
        "CATALOG_PG_COMPACT {}",
        json!({"root":compact_root,
        "retention":compact_retention, "groups":detached["groups"]})
    );
    fs::rename(&archive, work.join("archive-offline")).unwrap();
    println!(
        "CATALOG_PG_ARCHIVE {}",
        json!({
            "run": RUN, "original":first_root,"previous":second_root,"head":third_root,
            "batches":[{"pin":pin,"manifest":manifest},{"pin":second_pin,"manifest":second_manifest},
                       {"pin":third_pin,"manifest":third_manifest}],
            "invocation":point,"commit":accepted.events[0].event_id,
        })
    );
}

fn assert_required_objects(report: &Value, batches: &[(&ObjectPin, &ObjectPin, &[&str])]) {
    let mut expected = Vec::new();
    for (manifest, parquet, sides) in batches {
        let roots: Vec<_> = sides.iter().map(|side| &report[*side]["root"]).collect();
        expected.extend(
            [("manifest", manifest), ("parquet", parquet)].map(|(kind, pin)| {
                (
                    &pin.path,
                    json!({"kind":kind,"pin":pin,"required_by":roots}),
                )
            }),
        );
    }
    expected.sort_by_key(|(path, _)| *path);
    assert_eq!(
        report["required_archive_objects"],
        json!(
            expected
                .into_iter()
                .map(|(_, object)| object)
                .collect::<Vec<_>>()
        )
    );
}

fn assert_refused_retention(output: std::process::Output) -> String {
    let stderr = String::from_utf8(output.stderr.clone()).unwrap();
    assert!(
        !output.status.success()
            && output.stdout.is_empty()
            && stderr.contains("HISTORY_POSTGRES_RETENTION_UNAVAILABLE"),
        "{output:?}",
    );
    stderr
}
