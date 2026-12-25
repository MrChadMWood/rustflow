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
fn ordinary_context_versions_require_native_registration_births_and_successors() {
    let (base, p) = long_fixture();
    let source = base.join("source");
    let policy = flow_model::capture_policy::record(&p).unwrap();
    let payload = object!({
        "interpreter_identity":identity::content_id("fingerprint", &object!({"fixture":"context births"}), p.limits).unwrap(),
        "interpreter_digest":identity::blob_digest(b"context births interpreter"),"abi":"fixture-abi",
        "platform_profile_id":p.profile_id,"dependency_files":[],"editable_source_ids":[],
        "relevant_context_fields":[],"preparation":{"tag":"map","entries":{}},"closure_status":"OPAQUE_NONCACHEABLE"});
    let environment = object!({"schema_version":1,"record_type":"environment",
        "record_id":identity::content_id("environment", &payload, p.limits).unwrap(),"payload":payload});
    let mut store = Store::open(&source, &p).unwrap();
    let owner = store.stamp();
    let first_policy = store
        .register_source_capture_policy(&owner, &event_id("command").unwrap(), &policy)
        .unwrap();
    let first_environment = store
        .register_environment(&owner, &event_id("command").unwrap(), &environment)
        .unwrap();
    drop(store);
    // Real owner acquisition, not a fabricated positive SQL event.
    let mut store = Store::open(&source, &p).unwrap();
    let owner = store.stamp();
    let intervening: i64 = store
        .connection
        .query_row(
            "SELECT max(sequence) FROM facts WHERE kind='OWNER_ACQUIRED'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let policy_intent = event_id("command").unwrap();
    let second_policy = store
        .register_source_capture_policy(&owner, &policy_intent, &policy)
        .unwrap();
    assert_eq!(
        second_policy,
        store
            .register_source_capture_policy(&owner, &policy_intent, &policy)
            .unwrap()
    );
    let environment_intent = event_id("command").unwrap();
    let second_environment = store
        .register_environment(&owner, &environment_intent, &environment)
        .unwrap();
    assert_eq!(
        second_environment,
        store
            .register_environment(&owner, &environment_intent, &environment)
            .unwrap()
    );
    drop(store);
    // Keep substituted interval endpoints inside the genuine final cut.
    drop(Store::open(&source, &p).unwrap());
    backup(&source, &base.join("positive-backup"), &p).unwrap();
    super::super::super::restore::restore(
        &base.join("positive-backup"),
        &base.join("positive-restore"),
        &p,
    )
    .unwrap();
    let mut observations = Vec::new();
    for (domain, record, first, second) in [
        ("policy", &policy, &first_policy, &second_policy),
        (
            "environment",
            &environment,
            &first_environment,
            &second_environment,
        ),
    ] {
        let id = record["record_id"].as_str().unwrap();
        let s1: i64 = first["committed_sequence"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        let s2: i64 = second["committed_sequence"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        assert!(s1 < intervening && intervening < s2);
        for case in [
            "owner-birth",
            "owner-only",
            "other-registration-birth",
            "owner-version",
            "owner-interval",
            "owner-tombstone",
            "owner-body",
            "successor-only",
        ] {
            for sealed in [false, true] {
                let input = base.join(format!("{domain}-{case}-{sealed}"));
                clone_private(
                    &if sealed {
                        base.join("positive-backup")
                    } else {
                        source.clone()
                    },
                    &input,
                );
                let db = input.join(if sealed {
                    "historical.sqlite"
                } else {
                    "metadata.sqlite"
                });
                let c = Connection::open(&db).unwrap();
                if matches!(case, "owner-birth" | "successor-only") {
                    c.execute("UPDATE read_projection_versions SET valid_to=?3 WHERE entity_key=?1 AND valid_from=?2", params![id,s1,intervening]).unwrap();
                }
                let added_birth = if case == "other-registration-birth" {
                    let other = if domain == "policy" {
                        &first_environment
                    } else {
                        &second_policy
                    };
                    other["committed_sequence"]
                        .as_str()
                        .unwrap()
                        .parse::<i64>()
                        .unwrap()
                } else {
                    intervening
                };
                assert!(s1 < added_birth && added_birth < s2);
                if case != "successor-only" {
                    c.execute("INSERT INTO read_projection_versions SELECT projection_name,projection_version,entity_key,?3,?4,tombstone,body,body_digest FROM read_projection_versions WHERE entity_key=?1 AND valid_from=?2", params![id,s1,added_birth,s2]).unwrap();
                    match case {
                        "owner-version" => {
                            c.execute("UPDATE read_projection_versions SET projection_version='2' WHERE entity_key=?1 AND valid_from=?2", params![id,intervening]).unwrap();
                        }
                        "owner-interval" => {
                            c.execute("UPDATE read_projection_versions SET valid_to=?3 WHERE entity_key=?1 AND valid_from=?2", params![id,intervening,s2+1]).unwrap();
                        }
                        "owner-tombstone" => {
                            c.execute("UPDATE read_projection_versions SET tombstone=1 WHERE entity_key=?1 AND valid_from=?2", params![id,intervening]).unwrap();
                        }
                        "owner-body" => {
                            let bytes =
                                canonical(&object!({"wrong":"native context"}), &p).unwrap();
                            c.execute("UPDATE read_projection_versions SET body=?3,body_digest=?4 WHERE entity_key=?1 AND valid_from=?2", params![id,intervening,bytes,identity::blob_digest(&bytes)]).unwrap();
                        }
                        _ => {}
                    }
                }
                c.close().unwrap();
                if sealed {
                    reseal(&input, &p);
                } else {
                    drop(Snapshot::open(&input, &p).unwrap());
                }
                let before = file_state(&input);
                let output = base.join(format!("refused-{domain}-{case}-{sealed}"));
                let error = if sealed {
                    super::super::super::restore::restore(&input, &output, &p)
                } else {
                    backup(&input, &output, &p)
                }
                .unwrap_err();
                assert_eq!(error.0, "CORRUPT_STORE", "{domain}/{case}/{sealed}");
                assert!(!output.exists());
                let after = file_state(&input);
                assert_eq!(before, after);
                observations.push(object!({"domain":domain,"case":case,"sealed":sealed,"input":input,"output":output,"s1":s1,"owner_birth":intervening,"added_birth":added_birth,"s2":s2,"error":error.0,"before":before,"after":after}));
                fs::write(
                    base.join("context-birth-controls.json"),
                    serde_json::to_vec_pretty(&observations).unwrap(),
                )
                .unwrap();
                println!(
                    "context_birth_control {domain}/{case} sealed={sealed} fixture={}",
                    input.display()
                );
            }
        }
    }
}

#[test]
fn independent_registration_rows_cannot_borrow_another_birth_or_receipt() {
    let (base, p) = long_fixture();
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
