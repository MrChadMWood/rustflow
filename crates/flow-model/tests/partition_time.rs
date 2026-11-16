use flow_model::{
    Error, Limits,
    asset::AssetPayload,
    partition::{
        PartitionSelection, PinnedSpace,
        time::{
            InvocationTimePin, InvocationTimePinFields, TimeAxisBinding, TimeAxisFields,
            TimeAxisQuery, ValidatedTimeAxis,
        },
    },
};
use serde_json::{Value, json};

fn limits() -> Limits {
    Limits {
        bytes: 65536,
        nodes: 100000,
        depth: 32,
        integer_digits: 64,
    }
}

#[test]
fn retained_time_axis_fields_preserve_exact_validated_content_without_native_authority() {
    let space = space(&[json!({"tag":"int","decimal":"400"})]);
    let raw = payload(&space);
    let mut record = AssetPayload::parse("partition_time_axis", &raw, limits())
        .unwrap()
        .record(limits())
        .unwrap();
    let typed = ValidatedTimeAxis::from_record(&record, limits()).unwrap();
    let borrowed = TimeAxisFields::parse(&raw, limits(), &mut |_| Ok(())).unwrap();
    let first = borrowed.compile(&space, limits(), &mut |_| Ok(())).unwrap();
    let second = typed
        .fields()
        .compile(&space, limits(), &mut |_| Ok(()))
        .unwrap();
    assert_eq!(first.contract_id(), second.contract_id());
    assert_eq!(first.source_digest(), second.source_digest());
    assert_eq!(first.intervals(), second.intervals());
    assert_eq!(typed.fields().axis(), "hour");
    assert_eq!(typed.fields().space_revision_id(), space.id());
    record["payload"]["tzif_hex"] = json!("not hex");
    assert!(ValidatedTimeAxis::from_record(&record, limits()).is_err());
    record["record_id"] = json!(
        flow_model::identity::content_id("partition_time_axis", &record["payload"], limits())
            .unwrap()
    );
    assert!(ValidatedTimeAxis::from_record(&record, limits()).is_err());
    // A retained immutable value does not follow later mutations of its input.
    assert_eq!(
        typed
            .fields()
            .compile(&space, limits(), &mut |_| Ok(()))
            .unwrap()
            .intervals(),
        first.intervals()
    );
}

#[test]
fn typed_invocation_selection_requires_an_exact_pin_and_keeps_legacy_preimages() {
    let space = space(&[json!({"tag":"int","decimal":"400"})]);
    let raw = payload(&space);
    let record = AssetPayload::parse("partition_time_axis", &raw, limits())
        .unwrap()
        .record(limits())
        .unwrap();
    let label = json!({"space_revision_id":space.id(),"member_index":0});
    let plain = PartitionSelection::parse(&label, limits()).unwrap();
    assert_eq!(serde_json::to_value(&plain).unwrap(), label);
    assert_eq!(plain.unit_key(), format!("{}#0", space.id()));
    let typed_raw = json!({"space_revision_id":space.id(),"member_index":0,"time_axis_binding_id":record["record_id"]});
    let selected = PartitionSelection::parse(&typed_raw, limits()).unwrap();
    assert_ne!(selected.unit_key(), plain.unit_key());
    let pending = selected.resolve(&space).unwrap();
    assert_eq!(
        pending.runtime_key(limits()),
        Err(Error("TIME_AXIS_BINDING_REQUIRED"))
    );
    let fields = TimeAxisFields::parse(&raw, limits(), &mut |_| Ok(())).unwrap();
    let calendar = fields.compile(&space, limits(), &mut |_| Ok(())).unwrap();
    let pin = InvocationTimePin::from_calendar(
        record["record_id"].as_str().unwrap(),
        &space,
        "hour",
        &calendar,
        limits(),
        &mut |_| Ok(()),
    )
    .unwrap();
    let metadata = pin.value(limits(), &mut |_| Ok(())).unwrap();
    let bound = pending.clone().with_time_axis(pin).unwrap();
    let key = bound.runtime_key(limits()).unwrap();
    let shared_pin = std::sync::Arc::new(bound.time_axis().unwrap().clone());
    let shared = pending
        .clone()
        .with_shared_time_axis(std::sync::Arc::clone(&shared_pin))
        .unwrap();
    assert_eq!(std::sync::Arc::strong_count(&shared_pin), 2);
    assert_eq!(shared.runtime_key(limits()).unwrap(), key);
    assert_eq!(shared.clone().runtime_key(limits()).unwrap(), key);
    assert_eq!(std::sync::Arc::strong_count(&shared_pin), 2);
    let mut owned_charges = Vec::new();
    InvocationTimePin::parse(&metadata, limits(), &mut |n| {
        owned_charges.push(n);
        Ok(())
    })
    .unwrap();
    let mut borrowed_charges = Vec::new();
    let borrowed = InvocationTimePinFields::parse(&metadata, limits(), &mut |n| {
        borrowed_charges.push(n);
        Ok(())
    })
    .unwrap();
    assert_eq!(owned_charges[0], 1);
    assert_eq!(borrowed_charges[0], 1);
    assert_eq!(owned_charges.len(), 8);
    for (owned, borrowed) in owned_charges[1..].iter().zip(&borrowed_charges[1..]) {
        assert_eq!(*owned, borrowed + 128);
    }
    selected
        .verify_runtime_key(&space, Some(borrowed), &key, limits())
        .unwrap();
    let mut damaged = Vec::new();
    for field in metadata.as_object().unwrap().keys() {
        let mut missing = metadata.clone();
        missing.as_object_mut().unwrap().remove(field);
        damaged.push(missing);
        let mut null = metadata.clone();
        null[field] = Value::Null;
        damaged.push(null);
    }
    for (field, value) in [
        ("start_utc", json!("0400")),
        ("end_utc", json!("-10000")),
        ("source_digest", json!(format!("sha256:{}", "A".repeat(64)))),
        ("axis_binding_id", json!("wrong")),
    ] {
        let mut invalid = metadata.clone();
        invalid[field] = value;
        damaged.push(invalid);
    }
    for invalid in damaged {
        let original = invalid.clone();
        assert!(InvocationTimePin::parse(&invalid, limits(), &mut |_| Ok(())).is_err());
        assert!(InvocationTimePinFields::parse(&invalid, limits(), &mut |_| Ok(())).is_err());
        assert_eq!(invalid, original);
    }
    for name in metadata.as_object().unwrap().keys() {
        let mut wrong_key = key.clone();
        wrong_key["entries"]["time_axis"]["entries"][name]["value"] = json!("substituted");
        assert!(
            selected
                .verify_runtime_key(&space, Some(borrowed), &wrong_key, limits())
                .is_err()
        );
    }
    let mut excluded = metadata.clone();
    excluded["start_utc"] = json!("401");
    let pin = InvocationTimePinFields::parse(&excluded, limits(), &mut |_| Ok(())).unwrap();
    assert_eq!(
        pin.validate_selection(&selected, &space),
        Err(Error("TIME_AXIS_OUTSIDE_HORIZON"))
    );
    for allowed in [
        borrowed_charges.iter().sum(),
        borrowed_charges.iter().sum::<usize>() - 1,
        0,
    ] {
        let mut remaining = allowed;
        let parsed = InvocationTimePinFields::parse(&metadata, limits(), &mut |n| {
            remaining = remaining.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        });
        assert_eq!(
            parsed.is_ok(),
            allowed == borrowed_charges.iter().sum::<usize>()
        );
    }
    assert_eq!(
        bound.runtime_key(limits()).unwrap()["entries"]["time_axis"]["entries"]["axis_binding_id"]
            ["value"],
        record["record_id"]
    );
    assert!(
        plain
            .resolve(&space)
            .unwrap()
            .runtime_key(limits())
            .unwrap()["entries"]
            .get("time_axis")
            .is_none()
    );
    let mut other = metadata.clone();
    other["axis_binding_id"] = json!(format!("partition_time_axis:sha256:{}", "f".repeat(64)));
    let wrong = InvocationTimePin::parse(&other, limits(), &mut |_| Ok(())).unwrap();
    assert_eq!(
        pending.with_time_axis(wrong).err(),
        Some(Error("TIME_AXIS_SELECTION_MISMATCH"))
    );
    for invalid in [Value::Null, json!(false), json!("wrong-domain"), json!(7)] {
        let mut candidate = typed_raw.clone();
        candidate["time_axis_binding_id"] = invalid;
        let unchanged = candidate.clone();
        assert!(PartitionSelection::parse(&candidate, limits()).is_err());
        assert_eq!(candidate, unchanged);
    }
    assert!(
        InvocationTimePin::parse(&metadata, limits(), &mut |_| Err(Error("RESOURCE_LIMIT")))
            .is_err()
    );
}

fn tzif(offsets: &[i32], times: &[i32], kinds: &[u8]) -> String {
    let mut raw = b"TZif\0".to_vec();
    raw.extend_from_slice(&[0; 15]);
    for n in [
        0,
        0,
        0,
        times.len() as u32,
        offsets.len() as u32,
        2 * offsets.len() as u32,
    ] {
        raw.extend_from_slice(&n.to_be_bytes());
    }
    for time in times {
        raw.extend_from_slice(&time.to_be_bytes());
    }
    raw.extend_from_slice(kinds);
    for (index, offset) in offsets.iter().enumerate() {
        raw.extend_from_slice(&offset.to_be_bytes());
        raw.extend_from_slice(&[0, (index * 2) as u8]);
    }
    for _ in offsets {
        raw.extend_from_slice(b"X\0");
    }
    raw.iter().map(|b| format!("{b:02x}")).collect()
}

fn space(values: &[Value]) -> PinnedSpace {
    let mut members = values.iter().map(|v| json!({"hour":v})).collect::<Vec<_>>();
    members.sort_by_key(|v| flow_model::identity::canonical(v, limits()).unwrap());
    let record = AssetPayload::parse(
        "partition_space",
        &json!({"axes":["hour"], "members":members}),
        limits(),
    )
    .unwrap()
    .record(limits())
    .unwrap();
    PinnedSpace::from_record(&record, limits()).unwrap()
}

fn payload(space: &PinnedSpace) -> Value {
    json!({"space_revision_id":space.id(),"axis":"hour",
        "tzif_hex":tzif(&[0,3600], &[-10000,0,3600,10000], &[0,1,0,1]),
        "start_utc":"-10000","end_utc":"10000"})
}

#[test]
fn explicit_time_binding_distinguishes_calendar_from_sparse_membership() {
    let space = space(&[
        json!({"tag":"int","decimal":"400"}),
        json!({"tag":"int","decimal":"4000"}),
    ]);
    let raw = payload(&space);
    let fields = TimeAxisFields::parse(&raw, limits(), &mut |_| Ok(())).unwrap();
    let calendar = fields.compile(&space, limits(), &mut |_| Ok(())).unwrap();
    assert_eq!(
        calendar.resolve_local(1800, &mut |_| Ok(())).unwrap(),
        Vec::<i64>::new()
    );
    assert_eq!(
        calendar.resolve_local(4000, &mut |_| Ok(())).unwrap(),
        vec![400, 4000]
    );
    assert_eq!(
        calendar.resolve_local(-5000, &mut |_| Ok(())).unwrap(),
        vec![-5000]
    );
    assert_eq!(
        calendar.resolve_local(10000, &mut |_| Ok(())),
        Err(Error("CALENDAR_HORIZON_UNPROVEN"))
    );
    let record = AssetPayload::parse("partition_time_axis", &raw, limits())
        .unwrap()
        .record(limits())
        .unwrap();
    assert_eq!(
        record["record_id"],
        flow_model::identity::content_id("partition_time_axis", &raw, limits()).unwrap()
    );
    // Binding creation leaves the old space representation/preimage unchanged.
    assert!(
        AssetPayload::Partitions(space.space().clone())
            .value()
            .unwrap()
            .get("axis_types")
            .is_none()
    );
}

#[test]
fn ambiguity_keeps_every_candidate_not_an_assumed_two_fold_limit() {
    let space = space(&[
        json!({"tag":"int","decimal":"500"}),
        json!({"tag":"int","decimal":"1500"}),
        json!({"tag":"int","decimal":"2500"}),
    ]);
    let raw = json!({"space_revision_id":space.id(),"axis":"hour",
        "tzif_hex":tzif(&[3000,2000,1000], &[0,1000,2000,3000], &[0,1,2,2]),
        "start_utc":"0","end_utc":"3000"});
    let fields = TimeAxisFields::parse(&raw, limits(), &mut |_| Ok(())).unwrap();
    assert_eq!(
        fields
            .compile(&space, limits(), &mut |_| Ok(()))
            .unwrap()
            .resolve_local(3500, &mut |_| Ok(()))
            .unwrap(),
        vec![500, 1500, 2500]
    );
}

#[test]
fn shape_membership_and_horizon_refusals_do_not_mutate_candidates() {
    let valid_space = space(&[json!({"tag":"int","decimal":"400"})]);
    let raw = payload(&valid_space);
    for (field, value) in [
        ("tzif_hex", json!("ff0")),
        ("tzif_hex", json!("AB")),
        ("axis", Value::Null),
        ("start_utc", json!("-0")),
        ("end_utc", json!("010000")),
        ("end_utc", json!("9223372036854775808")),
    ] {
        let mut bad = raw.clone();
        bad[field] = value;
        let before = bad.clone();
        assert!(TimeAxisFields::parse(&bad, limits(), &mut |_| Ok(())).is_err());
        assert_eq!(bad, before);
    }
    for value in [
        json!({"tag":"null"}),
        json!({"tag":"bool","value":true}),
        json!({"tag":"int","decimal":"10000"}),
        json!({"tag":"int","decimal":"9223372036854775808"}),
    ] {
        let bad_space = space(&[value]);
        let candidate = payload(&bad_space);
        let fields = TimeAxisFields::parse(&candidate, limits(), &mut |_| Ok(())).unwrap();
        assert!(
            fields
                .compile(&bad_space, limits(), &mut |_| Ok(()))
                .is_err()
        );
    }
    let mut absent_axis = raw.clone();
    absent_axis["axis"] = json!("day");
    assert_eq!(
        TimeAxisFields::parse(&absent_axis, limits(), &mut |_| Ok(()))
            .unwrap()
            .compile(&valid_space, limits(), &mut |_| Ok(()))
            .err(),
        Some(Error("TIME_AXIS_NOT_IN_SPACE"))
    );
}

#[test]
fn complete_shape_and_every_compilation_charge_are_bounded() {
    let space = space(&[json!({"tag":"int","decimal":"400"})]);
    let raw = payload(&space);
    let exact = Limits {
        bytes: flow_model::identity::canonical(&raw, limits())
            .unwrap()
            .len(),
        nodes: 6,
        depth: 1,
        ..limits()
    };
    TimeAxisFields::parse(&raw, exact, &mut |_| Ok(())).unwrap();
    let owned: TimeAxisBinding = serde_json::from_value(raw.clone()).unwrap();
    let unchanged = owned.clone();
    owned.validate(exact).unwrap();
    for small in [
        Limits {
            bytes: exact.bytes - 1,
            ..exact
        },
        Limits { nodes: 5, ..exact },
    ] {
        assert_eq!(owned.validate(small), Err(Error("RESOURCE_LIMIT")));
        assert!(matches!(
            TimeAxisFields::parse(&raw, small, &mut |_| Ok(())),
            Err(Error("RESOURCE_LIMIT"))
        ));
    }
    assert_eq!(owned, unchanged);
    let mut costs = Vec::new();
    let fields = TimeAxisFields::parse(&raw, limits(), &mut |n| {
        costs.push(n);
        Ok(())
    })
    .unwrap();
    fields
        .compile(&space, limits(), &mut |n| {
            costs.push(n);
            Ok(())
        })
        .unwrap();
    for denied in 0..costs.len() {
        let mut at = 0;
        let mut charge = |_| {
            let current = at;
            at += 1;
            if current == denied {
                Err(Error("RESOURCE_LIMIT"))
            } else {
                Ok(())
            }
        };
        let result = TimeAxisFields::parse(&raw, limits(), &mut charge)
            .and_then(|fields| fields.compile(&space, limits(), &mut charge));
        assert!(matches!(result, Err(Error("RESOURCE_LIMIT"))));
    }
    let id = format!("partition_time_axis:sha256:{}", "a".repeat(64));
    let query = json!({"axis_binding_id":id,"local_seconds":"4000"});
    let exact = Limits {
        bytes: flow_model::identity::canonical(&query, limits())
            .unwrap()
            .len(),
        nodes: 3,
        depth: 1,
        ..limits()
    };
    TimeAxisQuery::parse(&query, exact, &mut |_| Ok(())).unwrap();
    assert!(matches!(
        TimeAxisQuery::parse(
            &query,
            Limits {
                bytes: exact.bytes - 1,
                ..exact
            },
            &mut |_| Ok(())
        ),
        Err(Error("RESOURCE_LIMIT"))
    ));
    assert!(
        TimeAxisQuery::parse(
            &json!({"axis_binding_id":id,"local_seconds":null}),
            limits(),
            &mut |_| Ok(())
        )
        .is_err()
    );
}
