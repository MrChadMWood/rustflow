//! Portable task-record adapter parity, not native admission or resource proof.
use flow_model::{
    Error, Limits, identity,
    partition::PartitionSelection,
    profile::{self, OperationalProfile},
    runtime_admission::{task_records, task_records_from_canonical_partition},
    worker::Binding,
};
use serde_json::{Value, json};

fn profile() -> OperationalProfile {
    profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux-dx008.json"),
        true,
    )
    .unwrap()
}

fn event(domain: &str) -> String {
    format!("{domain}:r128:{}", "1".repeat(32))
}

fn content(domain: &str) -> String {
    format!("{domain}:sha256:{}", "2".repeat(64))
}

fn binding() -> Binding {
    Binding {
        channel_id: event("channel"),
        incarnation: event("incarnation"),
        owner_generation: 7,
        run_id: event("run"),
        attempt_id: event("attempt"),
        segment_id: event("segment"),
        task_path: "task".into(),
    }
}

fn selection() -> Value {
    json!({"space_revision_id":content("partition_space"),"member_index":0})
}

fn command(partition: Option<&Value>) -> Value {
    let mut result = json!({"arguments":{}});
    if let Some(partition) = partition {
        result["arguments"]["partition"] = partition.clone();
    }
    result
}

fn parity(partition: Option<&Value>, p: &OperationalProfile) {
    // Encode fixtures at source limits; both adapters retain current limits.
    let raw = partition.map(|value| identity::canonical(value, profile().limits).unwrap());
    let binding = binding();
    let old = task_records(&command(partition), &binding, p);
    let new = task_records_from_canonical_partition(raw.as_deref(), &binding, p);
    assert_eq!(new.is_ok(), old.is_ok(), "{partition:?} {:?}", p.limits);
    if let (Ok(old), Ok(new)) = (old, new) {
        assert_eq!(new, old);
    }
}

#[test]
fn task_local_records_keep_original_wire_golden() {
    let p = profile();
    let binding = binding();
    for partition in [
        None,
        Some(selection()),
        Some(json!({
            "space_revision_id":content("partition_space"), "member_index":0,
            "time_axis_binding_id":content("partition_time_axis")
        })),
    ] {
        let key = partition.as_ref().map(|value| {
            if value.get("time_axis_binding_id").is_some() {
                format!(
                    "{}#0@{}",
                    content("partition_space"),
                    content("partition_time_axis")
                )
            } else {
                format!("{}#0", content("partition_space"))
            }
        });
        let expected = [
            json!({"schema_version":1,"record_type":"attempt","record_id":event("attempt"),
                "payload":{"run_id":event("run"),"task_path":"task","mapped_key":null,
                    "partition_key":key,"retry_index":"0","previous_attempt_id":null,
                    "computation_fingerprint":null}}),
            json!({"schema_version":1,"record_type":"segment","record_id":event("segment"),
                "payload":{"attempt_id":event("attempt"),"segment_index":"0",
                    "continuation_id":null,"process_registration_id":null,"owner_generation":"7"}}),
        ];
        let raw = partition
            .as_ref()
            .map(|value| identity::canonical(value, p.limits).unwrap());
        assert_eq!(
            task_records(&command(partition.as_ref()), &binding, &p),
            Ok(expected.clone())
        );
        assert_eq!(
            task_records_from_canonical_partition(raw.as_deref(), &binding, &p),
            Ok(expected)
        );
    }
}

#[test]
fn canonical_selection_corpus_matches_legacy_acceptance_and_records() {
    let p = profile();
    parity(None, &p);
    for base in [
        selection(),
        json!({
            "space_revision_id":content("partition_space"),"member_index":0,
            "time_axis_binding_id":content("partition_time_axis")
        }),
    ] {
        parity(Some(&base), &p);
        for field in ["space_revision_id", "member_index", "time_axis_binding_id"] {
            let mut missing = base.clone();
            missing.as_object_mut().unwrap().remove(field);
            parity(Some(&missing), &p);
            for value in [Value::Null, json!(false), json!("0"), json!([]), json!({})] {
                let mut changed = base.clone();
                changed[field] = value;
                parity(Some(&changed), &p);
            }
        }
        let mut extra = base.clone();
        extra["extra"] = Value::Null;
        parity(Some(&extra), &p);
    }
    for value in [
        Value::Null,
        json!({}),
        json!("partition"),
        json!([]),
        json!(false),
    ] {
        parity(Some(&value), &p);
        assert!(task_records(&command(Some(&value)), &binding(), &p).is_err());
    }
    for (field, domain) in [
        ("space_revision_id", "partition_time_axis"),
        ("time_axis_binding_id", "partition_space"),
    ] {
        let mut changed = selection();
        changed[field] = content(domain).into();
        parity(Some(&changed), &p);
        assert!(task_records(&command(Some(&changed)), &binding(), &p).is_err());
    }
    assert!(task_records_from_canonical_partition(None, &binding(), &p).is_ok());
    assert!(task_records_from_canonical_partition(Some(b"null"), &binding(), &p).is_err());
}

#[test]
fn indices_and_noncanonical_raw_inputs_are_not_admitted() {
    let p = profile();
    for member in [0, 1, (1u64 << 53) - 1] {
        let mut value = selection();
        value["member_index"] = member.into();
        parity(Some(&value), &p);
        assert!(task_records(&command(Some(&value)), &binding(), &p).is_ok());
    }
    for member in [json!(-1), json!(1u64 << 53), json!(u64::MAX)] {
        let mut value = selection();
        value["member_index"] = member;
        let raw = serde_json::to_vec(&value).unwrap();
        assert!(task_records(&command(Some(&value)), &binding(), &p).is_err());
        assert!(task_records_from_canonical_partition(Some(&raw), &binding(), &p).is_err());
    }
    let raw = identity::canonical(&selection(), p.limits).unwrap();
    let mut trailing_space = raw.clone();
    trailing_space.push(b' ');
    for raw in [
        b"not JSON".as_slice(),
        b"{} ",
        b"{\"member_index\":0,\"member_index\":0}",
        &trailing_space,
    ] {
        assert!(task_records_from_canonical_partition(Some(raw), &binding(), &p).is_err());
    }
}

fn with_limit(mut limits: Limits, dimension: usize, n: usize) -> Limits {
    match dimension {
        0 => limits.bytes = n,
        1 => limits.nodes = n,
        2 => limits.depth = n,
        _ => limits.integer_digits = n,
    }
    limits
}

#[test]
fn original_source_limits_do_not_replace_current_partition_limits() {
    let mut value = selection();
    value["member_index"] = json!(12345);
    let original = profile();
    let raw = identity::canonical(&value, original.limits).unwrap();
    assert!(task_records_from_canonical_partition(Some(&raw), &binding(), &original).is_ok());
    for dimension in 0..4 {
        let ceiling = if dimension == 0 { raw.len() } else { 64 };
        let exact = (1..=ceiling)
            .find(|&n| {
                PartitionSelection::parse(&value, with_limit(original.limits, dimension, n)).is_ok()
            })
            .unwrap();
        for n in [exact, exact - 1] {
            let mut current = profile();
            current.limits = with_limit(original.limits, dimension, n);
            let parsed = PartitionSelection::parse_canonical(&raw, current.limits);
            assert_eq!(
                parsed.is_ok(),
                n == exact,
                "dimension {dimension}, limit {n}"
            );
            parity(Some(&value), &current);
            parity(None, &current);
            if n != exact && binding().validate(current.limits).is_ok() {
                assert_eq!(
                    task_records_from_canonical_partition(Some(&raw), &binding(), &current),
                    Err(parsed.unwrap_err())
                );
            }
        }
    }
}

#[test]
fn binding_error_wins_before_invalid_raw_partition_at_current_limits() {
    let mut invalid = binding();
    invalid.channel_id = event("run");
    let valid = binding();
    let mut expanding = binding();
    expanding.task_path = "\u{0344}".into();
    for (binding, bytes) in [
        (&invalid, profile().limits.bytes),
        (&invalid, 1),
        (&valid, 1),
        (&expanding, 2),
    ] {
        let mut p = profile();
        p.limits.bytes = bytes;
        let expected = binding.validate(p.limits).unwrap_err();
        let old = task_records(&command(Some(&Value::Null)), binding, &p);
        assert_eq!(old, Err(expected));
        for partition in [None, Some(b"not JSON".as_slice()), Some(b"null".as_slice())] {
            assert_eq!(
                task_records_from_canonical_partition(partition, binding, &p),
                old
            );
        }
    }
    assert_eq!(
        invalid.validate(profile().limits),
        Err(Error("INVALID_CHANNEL_BINDING"))
    );
    let mut tiny = profile();
    tiny.limits.bytes = 2;
    assert_eq!(
        expanding.validate(tiny.limits),
        Err(Error("RESOURCE_LIMIT"))
    );
}
