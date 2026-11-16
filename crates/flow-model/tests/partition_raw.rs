//! Differential acceptance tests: raw encoding error categories are deliberately
//! not equated with the Value encoder's errors; native pre-candidate gates are.
use flow_model::{
    Error, Limits,
    asset::AssetPayload,
    identity,
    partition::{PartitionSelection, PinnedSpace, time::InvocationTimePin},
};
use serde_json::{Value, json};

fn limits() -> Limits {
    Limits {
        bytes: 65536,
        nodes: 10000,
        depth: 32,
        integer_digits: 64,
    }
}
fn id(domain: &str) -> String {
    format!("{domain}:sha256:{}", "a".repeat(64))
}
fn space(value: Value) -> PinnedSpace {
    let record = AssetPayload::parse(
        "partition_space",
        &json!({"axes":["axis"],"members":[{"axis":value}]}),
        limits(),
    )
    .unwrap()
    .record(limits())
    .unwrap();
    PinnedSpace::from_record(&record, limits()).unwrap()
}
fn selection(space: &PinnedSpace, timed: bool) -> PartitionSelection {
    let mut value = json!({"space_revision_id":space.id(),"member_index":0});
    if timed {
        value["time_axis_binding_id"] = id("partition_time_axis").into();
    }
    PartitionSelection::parse(&value, limits()).unwrap()
}
fn pin(space: &PinnedSpace) -> InvocationTimePin {
    InvocationTimePin::parse(
        &json!({
            "axis_binding_id":id("partition_time_axis"),"space_revision_id":space.id(),
            "axis":"axis","calendar_contract_id":id("contract"),
            "source_digest":format!("sha256:{}", "b".repeat(64)),"start_utc":"0","end_utc":"100"
        }),
        limits(),
        &mut |_| Ok(()),
    )
    .unwrap()
}
fn parse_parity(value: &Value, bound: Limits) {
    let raw = identity::canonical(value, limits()).unwrap();
    let old = PartitionSelection::parse(value, bound);
    let new = PartitionSelection::parse_canonical(&raw, bound);
    assert_eq!(new.is_ok(), old.is_ok(), "{value} {bound:?}");
    if let (Ok(old), Ok(new)) = (old, new) {
        assert_eq!(old, new);
    }
}
fn key_parity(
    selected: &PartitionSelection,
    space: &PinnedSpace,
    pin: Option<&InvocationTimePin>,
    value: &Value,
    bound: Limits,
) {
    let raw = identity::canonical(value, limits()).unwrap();
    assert_eq!(
        selected
            .verify_runtime_key_canonical(space, pin.map(InvocationTimePin::fields), &raw, bound)
            .is_ok(),
        selected
            .verify_runtime_key(space, pin.map(InvocationTimePin::fields), value, bound)
            .is_ok(),
        "{value} {bound:?}"
    );
}

#[test]
fn selection_closed_shape_presence_and_scalar_parity() {
    let base = json!({"space_revision_id":id("partition_space"),"member_index":0});
    let mut timed = base.clone();
    timed["time_axis_binding_id"] = id("partition_time_axis").into();
    let mutations = [
        Value::Null,
        json!(false),
        json!(-1),
        json!(""),
        json!([]),
        json!({}),
        json!(7),
    ];
    for original in [base, timed] {
        parse_parity(&original, limits());
        for name in ["space_revision_id", "member_index", "time_axis_binding_id"] {
            let mut missing = original.clone();
            missing.as_object_mut().unwrap().remove(name);
            parse_parity(&missing, limits());
            for value in &mutations {
                let mut changed = original.clone();
                changed[name] = value.clone();
                parse_parity(&changed, limits());
            }
        }
        let mut extra = original.clone();
        extra["extra"] = Value::Null;
        parse_parity(&extra, limits());
    }
    for member in [0, 1, (1u64 << 53) - 1] {
        parse_parity(
            &json!({"space_revision_id":id("partition_space"),"member_index":member}),
            limits(),
        );
    }
    for raw in [
        b"null".as_slice(),
        b"{} ",
        b"{\"member_index\":0,\"member_index\":0}",
        b"{\"member_index\":9007199254740992}",
        b"{\"member_index\":1.0}",
    ] {
        assert!(PartitionSelection::parse_canonical(raw, limits()).is_err());
    }
}

#[test]
fn coordinate_all_supported_native_tags_and_closed_wrapper_parity() {
    for coordinate in [
        json!({"tag":"null"}),
        json!({"tag":"bool","value":true}),
        json!({"tag":"int","decimal":"123456"}),
        json!({"tag":"text","value":"é\n😀"}),
    ] {
        let space = space(coordinate);
        let selected = selection(&space, false);
        let key = selected
            .resolve(&space)
            .unwrap()
            .runtime_key(limits())
            .unwrap();
        key_parity(&selected, &space, None, &key, limits());
        for pointer in [
            "",
            "/entries",
            "/entries/space_revision_id",
            "/entries/values",
            "/entries/values/entries",
            "/entries/values/entries/axis",
        ] {
            for replacement in [
                Value::Null,
                json!({}),
                json!([]),
                json!({"tag":"text","value":"wrong"}),
                json!({"tag":"f64","bits":"3ff0000000000000"}),
                json!({"tag":"bytes","base64url":"AA"}),
                json!({"tag":"list","items":[{"tag":"null"}]}),
                json!({"tag":"map","entries":{"nested":{"tag":"null"}}}),
            ] {
                let mut changed = key.clone();
                *changed.pointer_mut(pointer).unwrap() = replacement;
                key_parity(&selected, &space, None, &changed, limits());
            }
            if let Some(map) = key.pointer(pointer).unwrap().as_object() {
                for name in map.keys() {
                    let mut changed = key.clone();
                    changed
                        .pointer_mut(pointer)
                        .unwrap()
                        .as_object_mut()
                        .unwrap()
                        .remove(name);
                    key_parity(&selected, &space, None, &changed, limits());
                }
                let mut changed = key.clone();
                changed
                    .pointer_mut(pointer)
                    .unwrap()
                    .as_object_mut()
                    .unwrap()
                    .insert("extra".into(), Value::Null);
                key_parity(&selected, &space, None, &changed, limits());
            }
        }
    }
}

#[test]
fn time_wrappers_and_native_error_priority() {
    let space = space(json!({"tag":"int","decimal":"50"}));
    let selected = selection(&space, true);
    let native_pin = pin(&space);
    let key = selected
        .resolve(&space)
        .unwrap()
        .with_time_axis(native_pin.clone())
        .unwrap()
        .runtime_key(limits())
        .unwrap();
    key_parity(&selected, &space, Some(&native_pin), &key, limits());
    for name in key["entries"]["time_axis"]["entries"]
        .as_object()
        .unwrap()
        .keys()
    {
        for replacement in [
            Value::Null,
            json!({}),
            json!({"tag":"text","value":"wrong"}),
            json!({"tag":"text","value":null}),
        ] {
            let mut changed = key.clone();
            changed["entries"]["time_axis"]["entries"][name] = replacement;
            key_parity(&selected, &space, Some(&native_pin), &changed, limits());
        }
        let mut missing = key.clone();
        missing["entries"]["time_axis"]["entries"]
            .as_object_mut()
            .unwrap()
            .remove(name);
        key_parity(&selected, &space, Some(&native_pin), &missing, limits());
    }
    let other = self::space(json!({"tag":"int","decimal":"51"}));
    let other_pin = pin(&other);
    for (given_space, given_pin, expected) in [
        (&other, None, Error("PARTITION_SPACE_REVISION_MISMATCH")),
        (&space, None, Error("TIME_AXIS_BINDING_REQUIRED")),
        (
            &space,
            Some(other_pin.fields()),
            Error("TIME_AXIS_SELECTION_MISMATCH"),
        ),
    ] {
        assert_eq!(
            selected.verify_runtime_key(given_space, given_pin, &Value::Null, limits()),
            Err(expected)
        );
        assert_eq!(
            selected.verify_runtime_key_canonical(given_space, given_pin, b"bad raw", limits()),
            Err(expected)
        );
    }
    let absent = PartitionSelection::parse(
        &json!({"space_revision_id":space.id(),"member_index":1}),
        limits(),
    )
    .unwrap();
    assert_eq!(
        absent.verify_runtime_key_canonical(&space, None, b"bad raw", limits()),
        Err(Error("PARTITION_NOT_IN_SPACE"))
    );
}

#[test]
fn exact_and_short_candidate_limits_match_legacy_acceptance() {
    let space = space(json!({"tag":"int","decimal":"123456"}));
    let selected = selection(&space, false);
    let key = selected
        .resolve(&space)
        .unwrap()
        .runtime_key(limits())
        .unwrap();
    let selection = serde_json::to_value(&selected).unwrap();
    for value in [&selection, &key] {
        let bytes = identity::canonical(value, limits()).unwrap().len();
        for bound in [
            Limits { bytes, ..limits() },
            Limits {
                bytes: bytes - 1,
                ..limits()
            },
        ] {
            if value == &selection {
                parse_parity(value, bound);
            } else {
                key_parity(&selected, &space, None, value, bound);
            }
        }
        // Include the exact boundary and its predecessor for every dimension,
        // without coupling the test to an implementation's node-count formula.
        for dimension in 0..3 {
            let mut first = None;
            for n in 1..=64 {
                let mut bound = limits();
                match dimension {
                    0 => bound.nodes = n,
                    1 => bound.depth = n,
                    _ => bound.integer_digits = n,
                }
                let accepted = if value == &selection {
                    parse_parity(value, bound);
                    PartitionSelection::parse(value, bound).is_ok()
                } else {
                    key_parity(&selected, &space, None, value, bound);
                    selected
                        .verify_runtime_key(&space, None, value, bound)
                        .is_ok()
                };
                if accepted {
                    first = Some(n);
                    break;
                }
            }
            assert!(first.is_some());
        }
    }
}

#[test]
fn native_expected_size_does_not_introduce_an_encoder_refusal() {
    let space = space(json!({"tag":"text","value":"x".repeat(16000)}));
    let selected = selection(&space, false);
    let mut candidate = selected
        .resolve(&space)
        .unwrap()
        .runtime_key(limits())
        .unwrap();
    candidate["entries"]["values"]["entries"]["axis"]["value"] = json!("short");
    let raw = identity::canonical(&candidate, limits()).unwrap();
    let bound = Limits {
        bytes: raw.len(),
        ..limits()
    };
    assert_eq!(
        selected.verify_runtime_key(&space, None, &candidate, bound),
        Err(Error("PARTITION_BINDING_MISMATCH"))
    );
    assert_eq!(
        selected.verify_runtime_key_canonical(&space, None, &raw, bound),
        Err(Error("PARTITION_BINDING_MISMATCH"))
    );
}

#[test]
fn native_pin_axis_and_horizon_errors_win_before_invalid_encoding() {
    let space = space(json!({"tag":"int","decimal":"50"}));
    let selected = selection(&space, true);
    let native_pin = pin(&space);
    let metadata = native_pin.value(limits(), &mut |_| Ok(())).unwrap();
    for (field, value, expected) in [
        ("axis", "absent", Error("TIME_AXIS_NOT_IN_SPACE")),
        ("start_utc", "51", Error("TIME_AXIS_OUTSIDE_HORIZON")),
    ] {
        let mut changed = metadata.clone();
        changed[field] = value.into();
        let pin = InvocationTimePin::parse(&changed, limits(), &mut |_| Ok(())).unwrap();
        assert_eq!(
            selected.verify_runtime_key(&space, Some(pin.fields()), &Value::Null, limits()),
            Err(expected)
        );
        assert_eq!(
            selected.verify_runtime_key_canonical(
                &space,
                Some(pin.fields()),
                b"not JSON",
                limits()
            ),
            Err(expected)
        );
    }
}
