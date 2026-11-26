use super::*;

mod exact_fixture {
    use std::{fs, io::Read};

    pub(super) fn load() -> Vec<u8> {
        const INPUT: &str = "FLOW_ARCHIVE_100K_FIXTURE";
        const LEN: usize = 53_044;
        let path = std::env::var_os(INPUT).expect("missing FLOW_ARCHIVE_100K_FIXTURE");
        let metadata = fs::metadata(&path).expect("stat FLOW_ARCHIVE_100K_FIXTURE");
        assert!(metadata.is_file(), "{INPUT} must name a regular file");
        assert_eq!(metadata.len(), LEN as u64, "{INPUT} length");
        let file = fs::File::open(path).expect("open FLOW_ARCHIVE_100K_FIXTURE");
        let mut bytes = Vec::with_capacity(LEN + 1);
        file.take((LEN + 1) as u64)
            .read_to_end(&mut bytes)
            .expect("read FLOW_ARCHIVE_100K_FIXTURE");
        assert_eq!(bytes.len(), LEN, "{INPUT} length");
        assert_eq!(
            crate::identity::blob_digest(&bytes),
            "sha256:61ea676cc20972d97fd2f340039b6de3e3a3759dc196e722f2a1cfee9f34a6fc",
            "{INPUT} SHA-256"
        );
        bytes
    }
}

fn fixture() -> (Value, OperationalProfile) {
    let bytes = exact_fixture::load();
    let header = u64::from_be_bytes(bytes[8..16].try_into().unwrap()) as usize;
    let offset = 16 + header;
    let count = u64::from_be_bytes(bytes[offset..offset + 8].try_into().unwrap()) as usize;
    let view = serde_json::from_slice(&bytes[offset + 8..offset + 8 + count]).unwrap();
    (view, profile())
}

fn profile() -> OperationalProfile {
    crate::profile::parse(
        include_bytes!("../../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}

#[test]
fn file_inventory_preserves_order_limit_and_refusals() {
    let port = |name| {
        json!({"name":name,"optional":false,"codec":"file",
        "codec_version":"1","schema_id":null,"managed":true})
    };
    let outputs = json!([port("z"), port("a")]);
    let inventory = |outputs: &Value, bytes| {
        crate::task_output::file_names_and_limit(outputs, &json!({"staging_bytes": bytes}))
            .map(|(names, limit)| (names.join(","), limit))
    };
    assert_eq!(inventory(&outputs, "8"), Ok(("a,z".into(), Some(4))));
    assert_eq!(
        inventory(&outputs, "7"),
        Err(Error("INVALID_FILE_SIZE_LIMIT"))
    );
    assert_eq!(inventory(&json!([]), "invalid"), Ok((String::new(), None)));
    assert_eq!(
        inventory(&json!([port("a"), port("a")]), "invalid"),
        Err(Error("DUPLICATE_OUTPUT_PORT"))
    );
}

#[test]
#[ignore = "requires the exact LFAR in FLOW_ARCHIVE_100K_FIXTURE"]
fn constructed_plan_keeps_envelope_and_semantic_gates() {
    let (view, p) = fixture();
    assert_plan_gates(&view["initial"]["records"]["plan"], &p);
}

#[test]
fn synthetic_plan_keeps_envelope_and_semantic_gates() {
    let p = profile();
    let event = |domain| format!("{domain}:r128:{:032x}", 1);
    let content = |domain| format!("{domain}:sha256:{:064x}", 1);
    // A shape-valid passive Plan; no native references are dereferenced here.
    let payload = json!({
        "workspace_id": event("workspace"),
        "incarnation": event("incarnation"),
        "definition_id": content("definition"),
        "source_map_id": content("source_map"),
        "environment_id": content("environment"),
        "baseline_acceptance_event": event("acceptance"),
        "request_id": event("command"),
        "selected_units": [],
        "units": [],
        "observation_ids": [],
        "approval_ids": [],
        "profile_id": p.profile_id,
        "expansion_contract_ids": [],
        "effect_scope_ids": [],
        "expires_policy_id": content("policy"),
    });
    let record = json!({"schema_version": 1, "record_type": "plan",
        "record_id": identity::content_id("plan", &payload, p.limits).unwrap(),
        "payload": payload});
    assert_plan_gates(&record, &p);
}

fn assert_plan_gates(record: &Value, p: &OperationalProfile) {
    let payload = &record["payload"];
    let construct = |payload: &Value, limits| {
        crate::plan::construct_for_archive(payload, limits, &mut |_| Ok(()))
    };
    assert_eq!(construct(payload, p.limits).unwrap(), *record);

    let envelope_too_large = crate::Limits {
        bytes: identity::canonical_size(payload, p.limits).unwrap(),
        ..p.limits
    };
    identity::content_id("plan", payload, envelope_too_large).unwrap();
    assert_eq!(
        construct(payload, envelope_too_large),
        Err(Error("RESOURCE_LIMIT"))
    );

    let mut invalid = payload.clone();
    // A valid event-ID spelling in the wrong domain passes shape, not semantics.
    invalid["workspace_id"] = payload["request_id"].clone();
    assert_eq!(
        construct(&invalid, p.limits),
        Err(Error("INVALID_PLAN_REFERENCE"))
    );
    invalid["unexpected_field"] = json!(true);
    assert_eq!(construct(&invalid, p.limits), Err(Error("INVALID_FIELDS")));

    // Untrusted records must still prove identity before reference semantics.
    let mut forged = record.clone();
    forged["payload"]["workspace_id"] = payload["request_id"].clone();
    assert_eq!(
        crate::plan::validate(&forged, p.limits),
        Err(Error("IDENTITY_MISMATCH"))
    );
}

#[test]
#[ignore = "requires the exact LFAR in FLOW_ARCHIVE_100K_FIXTURE"]
fn portable_scope_never_flattens_blueprint_proof_or_ignores_required_references() {
    let (view, p) = fixture();
    let command = &view["initial"]["command"];
    let original = &view["initial"]["construction"]["definition"];
    crate::archive::validate_scope(command, original, false, false).unwrap();
    for field in [
        "blueprint_provenance",
        "component_lock_ids",
        "construction_observation_ids",
    ] {
        let mut changed = view.clone();
        changed["initial"]["construction"]["definition"]["payload"][field] =
            json!({"retained": "must not disappear"});
        assert_eq!(
            validate(&changed, &p, &mut |_| Ok(())),
            Err(Error("UNSUPPORTED_ARCHIVE_SCOPE")),
            "{field}"
        );
    }
    let mut changed = view;
    changed["initial"]["construction"]["definition"]["payload"]["tasks"][0]["required_validator_ids"] =
        json!(["check:required"]);
    assert_eq!(
        validate(&changed, &p, &mut |_| Ok(())),
        Err(Error("UNSUPPORTED_ARCHIVE_SCOPE"))
    );
}

fn result(index: usize, p: &OperationalProfile) -> Value {
    let value = json!({"tag":"text","value":format!("{index}:{}", "x".repeat(512))});
    let payload = json!({"codec":"json","codec_version":"1","schema_id":null,
        "value":value,"blob_digest":null,"byte_count":identity::canonical_size(&value,p.limits).unwrap().to_string()});
    json!({"schema_version":1,"record_type":"result",
        "record_id":identity::content_id("result",&payload,p.limits).unwrap(),"payload":payload})
}

#[test]
#[ignore = "requires the exact LFAR in FLOW_ARCHIVE_100K_FIXTURE"]
fn individually_valid_small_records_exhaust_one_shared_archive_gate() {
    let (mut view, p) = fixture();
    let batch = individually_admitted_results(&p);
    for record in &batch {
        let id = record["record_id"].as_str().unwrap().to_owned();
        view["records"]
            .as_object_mut()
            .unwrap()
            .insert(id, record.clone());
    }
    assert!(view["records"].as_object().unwrap().len() <= p.query_rows);
    assert_shared_result_batch_refuses(&batch, &p);
    let mut left = p.limit("parser_work").unwrap();
    let mut refused_at_shared_gate = false;
    let error = validate(&view, &p, &mut |n| {
        let Some(next) = left.checked_sub(n) else {
            refused_at_shared_gate = true;
            return Err(Error("RESOURCE_LIMIT"));
        };
        left = next;
        Ok(())
    })
    .unwrap_err();
    assert_eq!(error, Error("RESOURCE_LIMIT"));
    assert!(
        refused_at_shared_gate,
        "must not be an unrelated per-record quota"
    );
}

#[test]
fn individually_admitted_synthetic_results_exhaust_a_shared_meter() {
    let p = profile();
    let batch = individually_admitted_results(&p);
    assert_shared_result_batch_refuses(&batch, &p);
}

fn individually_admitted_results(p: &OperationalProfile) -> Vec<Value> {
    let maximum = p.limit("parser_work").unwrap();
    let mut batch = Vec::new();
    for index in 0..64 {
        let record = result(index, p);
        let mut left = maximum;
        let mut charge = |n| {
            left = left.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        };
        crate::definition::validate_shape_with_meter(&record, "result", p.limits, &mut charge)
            .unwrap();
        assert_eq!(
            identity::content_id_with_meter("result", &record["payload"], p.limits, &mut charge)
                .unwrap(),
            record["record_id"]
        );
        assert!(left > 0);
        batch.push(record);
    }
    batch
}

fn assert_shared_result_batch_refuses(batch: &[Value], p: &OperationalProfile) {
    // Unlike the full retained fixture's separately reported quota obligation,
    // this batch starts empty, admits real members, and fails only on their sum.
    let mut batch_left = p.limit("parser_work").unwrap();
    let mut accepted = 0;
    for record in batch {
        let mut charge = |n| {
            batch_left = batch_left.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        };
        let result =
            crate::definition::validate_shape_with_meter(record, "result", p.limits, &mut charge)
                .and_then(|()| {
                    identity::content_id_with_meter(
                        "result",
                        &record["payload"],
                        p.limits,
                        &mut charge,
                    )
                    .map(|_| ())
                });
        match result {
            Ok(()) => accepted += 1,
            Err(error) => {
                assert_eq!(error, Error("RESOURCE_LIMIT"));
                break;
            }
        }
    }
    assert!(
        accepted > 0 && accepted < batch.len(),
        "shared batch accepted {accepted}"
    );
}

#[test]
fn deadline_expires_inside_nested_compiled_schema_validation() {
    let p = profile();
    let mut record = result(0, &p);
    record["payload"]["value"] = json!({"tag":"list","items":(0..256).map(|_| json!({"tag":"int","decimal":"7"})).collect::<Vec<_>>()});
    let mut full_callbacks = 0;
    crate::definition::validate_shape_with_meter(&record, "result", p.limits, &mut |_| {
        full_callbacks += 1;
        Ok(())
    })
    .unwrap();
    let expire_at = full_callbacks / 2;
    let mut calls = 0;
    let mut deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let error =
        crate::definition::validate_shape_with_meter(&record, "result", p.limits, &mut |_| {
            calls += 1;
            if calls == expire_at {
                deadline = std::time::Instant::now();
            }
            if std::time::Instant::now() >= deadline {
                return Err(Error("ARTIFACT_DEADLINE"));
            }
            Ok(())
        })
        .unwrap_err();
    assert_eq!(error, Error("ARTIFACT_DEADLINE"));
    assert_eq!(calls, expire_at);
    assert!(calls < full_callbacks);
}

#[test]
#[ignore = "requires the exact LFAR in FLOW_ARCHIVE_100K_FIXTURE"]
fn retained_fixture_reports_actual_composed_portable_work() {
    let (view, p) = fixture();
    let mut observed = 0usize;
    validate(&view, &p, &mut |n| {
        observed = observed.checked_add(n).ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(())
    })
    .unwrap();
    // Diagnostic observation only: no admission or profile qualification follows
    // from a counting callback. The bounded reader remains the acceptance gate.
    eprintln!(
        "retained_fixture_portable_work={observed}; original_parser_work={}",
        p.limit("parser_work").unwrap()
    );
}
