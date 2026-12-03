use flow_model::{
    Limits,
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_task::OutcomeStatus,
    ordinary_object::{CodecId, ObjectCodec, ObjectPlan},
    result_bundle::{
        NamedReturnBundle, NamedReturnContract, ProposedOutcome, ResultBundle, ReturnValue,
    },
    workflow::partitions::ports::{Direction, PortKind, TaskOwner, TaskPort},
};
use serde_json::{Value, json};

const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
const OTHER_WS: &str = "workspace:r128:1123456789abcdef0123456789abcdef";
const TASK: &str = "group/producer";
const LIMITS: Limits = Limits {
    bytes: 1024,
    depth: 16,
    nodes: 128,
    integer_digits: 20,
};

fn task(revision: &str, path: &str) -> TaskOwner {
    TaskOwner::new(
        &format!("definition:{}", blob_digest(revision.as_bytes())),
        path,
        LIMITS,
    )
    .unwrap()
}

fn named(task: &TaskOwner, name: &str) -> TaskPort {
    TaskPort::named_output(task, name, LIMITS).unwrap()
}

fn declarations() -> Vec<(String, ObjectCodec)> {
    vec![
        (
            "record".into(),
            ObjectCodec {
                id: CodecId::Json,
                version: 1,
                max_bytes: 32,
                module: None,
            },
        ),
        (
            "frame".into(),
            ObjectCodec {
                id: CodecId::Custom,
                version: 19,
                max_bytes: 8,
                module: Some("project.codec".into()),
            },
        ),
    ]
}

fn contract() -> NamedReturnContract {
    NamedReturnContract::new(task("revision-a", TASK), declarations()).unwrap()
}

fn local(workspace: &str, bytes: u64) -> ArtifactRef {
    ArtifactRef::local(workspace, &blob_digest(b"record"), bytes).unwrap()
}

fn s3(bucket: &str, version: &str, bytes: u64) -> ArtifactRef {
    ArtifactRef::s3(WS, &blob_digest(b"frame"), bytes, bucket, version).unwrap()
}

fn references() -> Vec<(String, ArtifactRef)> {
    vec![
        ("frame".into(), s3("frames", "opaque-version-a", 8)),
        ("record".into(), local(WS, 32)),
    ]
}

#[test]
fn retain_independent_codec_pins_and_exact_task_identity() {
    let contract = contract();
    let retained = NamedReturnContract::parse(contract.canonical_bytes()).unwrap();
    assert_eq!(retained, contract);
    assert_eq!(retained.task().task_path(), TASK);
    assert_eq!(retained.slots()["record"].id, CodecId::Json);
    assert_eq!(
        retained.slots()["frame"].module.as_deref(),
        Some("project.codec")
    );
    assert_eq!(retained.slots()["frame"].version, 19);
    let mut reordered = declarations();
    reordered.reverse();
    assert_eq!(
        NamedReturnContract::new(retained.task().clone(), reordered).unwrap(),
        retained
    );

    let bundle = NamedReturnBundle::new_named(WS, &retained, references()).unwrap();
    for different_owner in [
        task("revision-b", TASK),
        task("revision-a", "other/producer"),
    ] {
        let other = NamedReturnContract::new(different_owner, declarations()).unwrap();
        assert_ne!(other.digest(), retained.digest());
        assert!(NamedReturnBundle::parse_named(bundle.canonical_bytes(), &other).is_err());
    }
    // Existing references still fit, but changing any single pin is not replay.
    for mutate in [
        |codec: &mut ObjectCodec| codec.max_bytes += 1,
        |codec: &mut ObjectCodec| codec.version += 1,
        |codec: &mut ObjectCodec| codec.module = Some("project.other_codec".into()),
        |codec: &mut ObjectCodec| {
            *codec = ObjectCodec {
                id: CodecId::Pickle,
                version: 1,
                max_bytes: 8,
                module: None,
            }
        },
    ] {
        let mut slots = declarations();
        mutate(&mut slots[1].1);
        let other = NamedReturnContract::new(retained.task().clone(), slots).unwrap();
        assert_ne!(other.digest(), retained.digest());
        assert!(other.validate_bundle(&bundle).is_err());
    }
}

#[test]
fn one_canonical_bundle_matches_all_full_refs_or_refuses() {
    let contract = contract();
    let mut refs = references();
    let bundle = NamedReturnBundle::new_named(WS, &contract, refs.clone()).unwrap();
    refs.reverse();
    assert_eq!(
        NamedReturnBundle::new_named(WS, &contract, refs.clone()).unwrap(),
        bundle
    );
    let parsed = NamedReturnBundle::parse_named(bundle.canonical_bytes(), &contract).unwrap();
    assert_eq!(parsed, bundle);
    assert_eq!(parsed.status(), OutcomeStatus::Succeeded);
    assert_eq!(parsed.workspace(), WS);
    assert_eq!(parsed.proposal().task(), contract.task());
    assert_eq!(parsed.artifacts().count(), 2);
    let record = &refs[0].1;
    let frame = &refs[1].1;
    let record_port = &named(contract.task(), "record");
    let frame_port = &named(contract.task(), "frame");
    let reserved = &TaskPort::result(contract.task());
    let unknown = &named(contract.task(), "extra");
    contract
        .match_verified(&parsed, &[(record_port, record), (frame_port, frame)])
        .unwrap();

    for verified in [
        vec![],
        vec![(record_port, record)],
        vec![(record_port, record), (record_port, record)],
        vec![(record_port, frame), (frame_port, record)],
        vec![(record_port, record), (reserved, frame)],
        vec![(record_port, record), (frame_port, frame), (unknown, frame)],
        vec![
            (record_port, record),
            (frame_port, &s3("frames", "opaque-version-b", 8)),
        ],
        vec![
            (record_port, record),
            (frame_port, &s3("other-bucket", "opaque-version-a", 8)),
        ],
        vec![
            (record_port, record),
            (frame_port, &s3("frames", "opaque-version-a", 7)),
        ],
        vec![
            (record_port, record),
            (
                frame_port,
                &ArtifactRef::local(WS, frame.blob_digest(), 8).unwrap(),
            ),
        ],
        vec![(record_port, &local(OTHER_WS, 32)), (frame_port, frame)],
    ] {
        assert!(contract.match_verified(&parsed, &verified).is_err());
    }
    refs[1].1 = s3("frames", "opaque-version-b", 8);
    let different = NamedReturnBundle::new_named(WS, &contract, refs).unwrap();
    assert_ne!(different.outcome_digest(), bundle.outcome_digest());
}

#[test]
fn refuses_bad_declarations_and_partial_or_misbound_proposals() {
    let task = task("revision-a", TASK);
    assert!(TaskOwner::new(task.definition_id(), "group//producer", LIMITS).is_err());
    assert!(TaskOwner::new(task.definition_id(), "group/../producer", LIMITS).is_err());
    let wide = TaskOwner::new(task.definition_id(), &"a".repeat(65), LIMITS).unwrap();
    assert!(NamedReturnContract::new(wide, declarations()).is_err());
    for bad in ["result", "frame", "", "not/a/slot", "e\u{301}"] {
        let mut slots = declarations();
        slots[0].0 = bad.into();
        assert!(
            NamedReturnContract::new(task.clone(), slots).is_err(),
            "{bad:?}"
        );
    }
    let mut invalid = declarations();
    invalid[1].1.module = None;
    assert!(NamedReturnContract::new(task.clone(), invalid).is_err());
    let too_many = (0..65)
        .map(|i| (format!("out{i}"), declarations()[0].1.clone()))
        .collect();
    assert!(NamedReturnContract::new(task.clone(), too_many).is_err());
    assert!(NamedReturnContract::new(task, vec![]).is_err());

    let contract = contract();
    let frame = references().remove(0);
    let record = references().remove(1);
    for refs in [
        vec![],
        vec![frame.clone()],
        vec![frame.clone(), frame.clone()],
        vec![frame.clone(), ("extra".into(), record.1.clone())],
        vec![frame.clone(), ("result".into(), record.1.clone())],
        vec![record.clone(), ("frame".into(), s3("frames", "ver", 9))],
        vec![frame.clone(), ("record".into(), local(OTHER_WS, 30))],
    ] {
        assert!(NamedReturnBundle::new_named(WS, &contract, refs).is_err());
    }
}

#[test]
fn full_slot_budget_retains_distinct_names_even_when_refs_are_equal() {
    let names: Vec<_> = (0..64).map(|i| format!("output{i:02}")).collect();
    let codec = declarations().remove(1).1;
    let contract = NamedReturnContract::new(
        task("revision-a", TASK),
        names
            .iter()
            .map(|name| (name.clone(), codec.clone()))
            .collect(),
    )
    .unwrap();
    let reference = s3("frames", &"a".repeat(1024), 8);
    let bundle = NamedReturnBundle::new_named(
        WS,
        &contract,
        names
            .iter()
            .map(|name| (name.clone(), reference.clone()))
            .collect(),
    )
    .unwrap();
    let parsed = NamedReturnBundle::parse_named(bundle.canonical_bytes(), &contract).unwrap();
    let ports: Vec<_> = names
        .iter()
        .map(|name| named(contract.task(), name))
        .collect();
    let mut verified: Vec<_> = ports.iter().map(|port| (port, &reference)).collect();
    contract.match_verified(&parsed, &verified).unwrap();
    verified[0] = verified[1];
    assert!(contract.match_verified(&parsed, &verified).is_err());
}

#[test]
fn downstream_resolution_needs_exact_definition_path_name_and_kind() {
    let contract = contract();
    let owner = contract.task();
    let returned = NamedReturnBundle::new_named(WS, &contract, references()).unwrap();
    let frame = named(owner, "frame");
    let record = named(owner, "record");
    let asset = TaskPort::asset_output(owner, "frame", LIMITS).unwrap();
    let result = TaskPort::result(owner);
    assert_eq!(frame.owner(), asset.owner());
    assert_eq!(frame.name(), asset.name());
    assert_eq!(frame.direction(), Direction::Output);
    assert_eq!(frame.kind(), PortKind::NamedOutput);
    assert_eq!(asset.kind(), PortKind::AssetOutput);
    assert_eq!(result.kind(), PortKind::Result);
    assert_ne!(frame, asset);
    assert_ne!(
        serde_json::to_value(&frame).unwrap(),
        serde_json::to_value(&asset).unwrap()
    );
    assert!(TaskPort::named_output(owner, result.name(), LIMITS).is_err());

    let (frame_codec, frame_ref) = contract.resolve_port(&returned, &frame).unwrap();
    let (record_codec, record_ref) = contract.resolve_port(&returned, &record).unwrap();
    assert_eq!(frame_codec.id, CodecId::Custom);
    assert_eq!(record_codec.id, CodecId::Json);
    assert_eq!(*frame_ref, s3("frames", "opaque-version-a", 8));
    assert_eq!(*record_ref, local(WS, 32));
    for other in [
        named(&task("revision-b", TASK), "frame"),
        named(&task("revision-a", "other/producer"), "frame"),
        named(owner, "frames"),
        TaskPort::input(owner, "frame", LIMITS).unwrap(),
        asset,
        result,
    ] {
        assert!(contract.resolve_port(&returned, &other).is_err());
        assert!(
            contract
                .match_verified(&returned, &[(&record, record_ref), (&other, frame_ref)])
                .is_err()
        );
    }
}

#[test]
fn strict_named_wire_cannot_downgrade_or_carry_asset_evidence() {
    let contract = contract();
    let named = NamedReturnBundle::new_named(WS, &contract, references()).unwrap();
    assert!(ResultBundle::parse(named.canonical_bytes()).is_err());
    let raw: Value = serde_json::from_slice(named.canonical_bytes()).unwrap();
    for modify in [
        |wire: &mut Value| wire["outputs"] = json!([{"kind": "completed_empty"}]),
        |wire: &mut Value| wire["checks"] = json!([{}]),
        |wire: &mut Value| wire["status"] = json!("FAILED"),
        |wire: &mut Value| wire["returned"]["task"]["task_path"] = json!("other/producer"),
        |wire: &mut Value| wire["returned"]["slots"]["frame"] = Value::Null,
        |wire: &mut Value| {
            wire["returned"]["slots"]
                .as_object_mut()
                .unwrap()
                .remove("frame");
        },
        |wire: &mut Value| wire["returned"]["result"] = json!({"kind": "null"}),
    ] {
        let mut wrong = raw.clone();
        modify(&mut wrong);
        assert!(
            NamedReturnBundle::parse_named(&serde_json::to_vec(&wrong).unwrap(), &contract)
                .is_err()
        );
    }
    let duplicate = |bytes: &[u8]| {
        String::from_utf8_lossy(bytes).replacen("\"frame\":", "\"frame\":null,\"frame\":", 1)
    };
    assert!(
        NamedReturnBundle::parse_named(duplicate(named.canonical_bytes()).as_bytes(), &contract)
            .is_err()
    );
    assert!(NamedReturnContract::parse(duplicate(contract.canonical_bytes()).as_bytes()).is_err());

    let old_plan: ObjectPlan =
        serde_json::from_value(json!({"outputs":{"producer": declarations()[0].1}})).unwrap();
    assert!(old_plan.is_valid());
    assert!(serde_json::from_slice::<ObjectPlan>(contract.canonical_bytes()).is_err());
    for value in [
        ReturnValue::Null,
        ReturnValue::Bool(false),
        ReturnValue::Integer(-1),
        ReturnValue::Artifact(local(WS, 4)),
    ] {
        let existing = ResultBundle::new(
            WS,
            ProposedOutcome::Succeeded {
                returned: Some(value),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap();
        assert_eq!(
            ResultBundle::parse(existing.canonical_bytes()).unwrap(),
            existing
        );
        assert!(NamedReturnBundle::parse_named(existing.canonical_bytes(), &contract).is_err());
    }
}
