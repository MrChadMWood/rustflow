//! C1 controls use only native positive histories; SQL alters private clones.
use super::*;

fn reseal(path: &Path, p: &OperationalProfile) {
    let mut manifest: Manifest =
        serde_json::from_slice(&fs::read(path.join("backup-manifest.json")).unwrap()).unwrap();
    let bytes = fs::read(path.join("historical.sqlite")).unwrap();
    let metadata = manifest
        .payloads
        .iter_mut()
        .find(|e| e.role == "native_metadata")
        .unwrap();
    metadata.digest = identity::blob_digest(&bytes);
    metadata.byte_count = bytes.len() as u64;
    let raw = canonical(&serde_json::to_value(manifest).unwrap(), p).unwrap();
    fs::write(path.join("backup-manifest.json"), &raw).unwrap();
    let mut header = BACKUP_MAGIC.to_vec();
    header.extend(canonical(&object!({"format":"rustflow-native-backup/2","manifest_digest":identity::blob_digest(&raw)}), p).unwrap());
    fs::write(path.join("format.json"), header).unwrap();
}

fn native_capture(store: &mut Store<'_>, intent: &str, bytes: &[u8], policy: &Value) -> Value {
    let capture = flow_model::source::CapturedSource::capture(
        bytes,
        "python",
        policy["record_id"].as_str().unwrap(),
        store.profile.limits,
        source_capture_budget(store.profile).unwrap(),
    )
    .unwrap();
    let owner = store.stamp();
    let mut prepared = store
        .prepare_source_capture(&owner, intent, capture)
        .unwrap();
    prepared.install().unwrap();
    prepared.commit().unwrap()
}

#[test]
fn independent_registration_rows_cannot_borrow_another_birth_or_receipt() {
    let (base, p) = fixture();
    let source = base.join("source");
    let mut store = Store::open(&source, &p).unwrap();
    let owner = store.stamp();
    let policy = flow_model::capture_policy::record(&p).unwrap();
    let policy_intent = event_id("command").unwrap();
    let policy_receipt = store
        .register_source_capture_policy(&owner, &policy_intent, &policy)
        .unwrap();
    assert_eq!(
        policy_receipt,
        store
            .register_source_capture_policy(&owner, &policy_intent, &policy)
            .unwrap()
    );
    let a_intent = event_id("command").unwrap();
    let b_intent = event_id("command").unwrap();
    let a = native_capture(&mut store, &a_intent, b"unused_A = 1\n", &policy);
    let b = native_capture(&mut store, &b_intent, b"unused_B = 2\n", &policy);
    // Genuine same-intent replay and new-intent repeat registration, including
    // the actual projection interval closure and an event later than B's birth.
    assert_eq!(
        a,
        native_capture(&mut store, &a_intent, b"unused_A = 1\n", &policy)
    );
    let repeated = native_capture(
        &mut store,
        &event_id("command").unwrap(),
        b"unused_A = 1\n",
        &policy,
    );
    assert_eq!(a["record"], repeated["record"]);
    store
        .register_source_capture_policy(&owner, &event_id("command").unwrap(), &policy)
        .unwrap();
    let a_id = a["record"]["record_id"].as_str().unwrap();
    let b_id = b["record"]["record_id"].as_str().unwrap();
    let sa = a["receipt"]["committed_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap();
    let sb = b["receipt"]["committed_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap();
    let later = repeated["receipt"]["committed_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap();
    assert!(sa < sb && sb < later);
    drop(store);
    backup(&source, &base.join("positive-backup"), &p).unwrap();
    super::super::super::restore::restore(
        &base.join("positive-backup"),
        &base.join("positive-restore"),
        &p,
    )
    .unwrap();
    let manifest: Manifest = serde_json::from_slice(
        &fs::read(base.join("positive-backup/backup-manifest.json")).unwrap(),
    )
    .unwrap();
    for (id, expected) in [
        (a_id, b"unused_A = 1\n".as_slice()),
        (b_id, b"unused_B = 2\n".as_slice()),
    ] {
        let entry = manifest.payloads.iter().find(|e| e.subject == id).unwrap();
        assert_eq!(
            fs::read(base.join("positive-restore").join(&entry.locator)).unwrap(),
            expected
        );
    }
    let mut observations = Vec::new();
    for case in [
        "historical-alias",
        "projection-version",
        "projection-body",
        "projection-entity",
        "projection-foreign-entity",
        "projection-tombstone",
        "projection-interval",
        "surplus-source-receipt",
        "source-request",
        "source-operation",
        "source-body",
        "surplus-context-receipt",
        "context-request",
        "context-operation",
        "context-body",
        "context-projection-alias",
    ] {
        for sealed in [false, true] {
            let damaged = base.join(format!("{case}-{sealed}"));
            clone_private(
                &if sealed {
                    base.join("positive-backup")
                } else {
                    source.clone()
                },
                &damaged,
            );
            let db = damaged.join(if sealed {
                "historical.sqlite"
            } else {
                "metadata.sqlite"
            });
            let c = Connection::open(&db).unwrap();
            match case {
                "historical-alias" => {
                    c.execute("INSERT INTO read_projection_versions SELECT projection_name,projection_version,entity_key,?2,?3,tombstone,body,body_digest FROM read_projection_versions WHERE entity_key=?1 AND valid_from=?4", params![a_id,sb,later,sa]).unwrap();
                }
                "projection-version" => {
                    c.execute("INSERT INTO read_projection_versions SELECT projection_name,'2',entity_key,valid_from,valid_to,tombstone,body,body_digest FROM read_projection_versions WHERE entity_key=?1 AND valid_from=?2", params![a_id,sa]).unwrap();
                }
                "projection-body" => {
                    let bytes = canonical(&b["record"], &p).unwrap();
                    c.execute("UPDATE read_projection_versions SET body=?3,body_digest=?4 WHERE entity_key=?1 AND valid_from=?2", params![a_id,sa,bytes,identity::blob_digest(&bytes)]).unwrap();
                }
                "projection-entity" => {
                    c.execute("UPDATE read_projection_versions SET entity_key=?3 WHERE entity_key=?1 AND valid_from=?2", params![a_id,sa,b_id]).unwrap();
                }
                "projection-foreign-entity" => {
                    let policy_id = policy["record_id"].as_str().unwrap();
                    c.execute("INSERT INTO read_projection_versions SELECT projection_name,projection_version,entity_key,?2,?3,tombstone,body,body_digest FROM read_projection_versions WHERE entity_key=?1 AND valid_to IS NULL", params![policy_id,sb,later]).unwrap();
                }
                "projection-tombstone" => {
                    c.execute("UPDATE read_projection_versions SET tombstone=1 WHERE entity_key=?1 AND valid_from=?2", params![a_id,sa]).unwrap();
                }
                "projection-interval" => {
                    c.execute("UPDATE read_projection_versions SET valid_to=?3 WHERE entity_key=?1 AND valid_from=?2", params![a_id,sa,sb]).unwrap();
                }
                "surplus-source-receipt" | "surplus-context-receipt" => {
                    let original = if case == "surplus-source-receipt" {
                        &b_intent
                    } else {
                        &policy_intent
                    };
                    c.execute("INSERT INTO intents SELECT ?2,incarnation,operation,request_digest,receipt_body,receipt_digest,committed_sequence FROM intents WHERE intent_id=?1", params![original,event_id("command").unwrap()]).unwrap();
                }
                "source-request" | "context-request" => {
                    let original = if case == "source-request" {
                        &b_intent
                    } else {
                        &policy_intent
                    };
                    c.execute(
                        "UPDATE intents SET request_digest=?2 WHERE intent_id=?1",
                        params![original, format!("sha256:{}", "0".repeat(64))],
                    )
                    .unwrap();
                }
                "source-operation" | "context-operation" => {
                    let original = if case == "source-operation" {
                        &b_intent
                    } else {
                        &policy_intent
                    };
                    c.execute(
                        "UPDATE intents SET operation='register_definition' WHERE intent_id=?1",
                        [original],
                    )
                    .unwrap();
                }
                "source-body" | "context-body" => {
                    let original = if case == "source-body" {
                        &b_intent
                    } else {
                        &policy_intent
                    };
                    let bytes: Vec<u8> = c
                        .query_row(
                            "SELECT receipt_body FROM intents WHERE intent_id=?1",
                            [original],
                            |r| r.get(0),
                        )
                        .unwrap();
                    let mut body: Value = serde_json::from_slice(&bytes).unwrap();
                    body["record_id"] = a_id.into();
                    let bytes = canonical(&body, &p).unwrap();
                    c.execute(
                        "UPDATE intents SET receipt_body=?2,receipt_digest=?3 WHERE intent_id=?1",
                        params![original, bytes, identity::blob_digest(&bytes)],
                    )
                    .unwrap();
                }
                "context-projection-alias" => {
                    // A native source row at an ordinary policy registration's
                    // birth must not borrow that registration's valid projection.
                    let seq: i64 = c
                        .query_row(
                            "SELECT committed_sequence FROM intents WHERE intent_id=?1",
                            [&policy_intent],
                            |r| r.get(0),
                        )
                        .unwrap();
                    c.execute("INSERT INTO read_projection_versions SELECT projection_name,projection_version,entity_key,?2,?3,tombstone,body,body_digest FROM read_projection_versions WHERE entity_key=?1 AND valid_from=?4", params![a_id,seq,sa,sa]).unwrap();
                }
                _ => unreachable!(),
            }
            c.close().unwrap();
            if sealed {
                reseal(&damaged, &p);
            } else {
                // Establish normal read-only WAL bookkeeping before measuring
                // the backup refusal; no writer/positive SQL initialization.
                drop(Snapshot::open(&damaged, &p).unwrap());
            }
            let before = file_state(&damaged);
            let output = base.join(format!("refused-{case}-{sealed}"));
            let result = if sealed {
                super::super::super::restore::restore(&damaged, &output, &p)
            } else {
                backup(&damaged, &output, &p)
            };
            let error = result.unwrap_err();
            assert!(
                matches!(error.0, "CORRUPT_STORE" | "INTENT_COLLISION"),
                "{case}/{sealed}: {error:?}"
            );
            assert!(!output.exists());
            let after = file_state(&damaged);
            assert_eq!(before, after, "source/container changed: {case}/{sealed}");
            observations.push(object!({"case":case,"sealed":sealed,"input":damaged,"output":output,"error":error.0,"before":before,"after":after}));
            fs::write(
                base.join("registration-controls.json"),
                serde_json::to_vec_pretty(&observations).unwrap(),
            )
            .unwrap();
            println!(
                "registration_row_control {case} sealed={sealed} error={error:?} fixture={}",
                damaged.display()
            );
        }
    }
}
