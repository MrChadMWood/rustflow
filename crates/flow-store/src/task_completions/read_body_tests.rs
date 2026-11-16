//! Prefix parity against the original owned parse/closure/canonical/header gate.
//! These are syntax/error-order fixtures, not native completion authority.
use super::*;

fn profile() -> OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/builder-linux-dx008.json"),
        true,
    )
    .unwrap()
}

fn fixture(p: &OperationalProfile) -> Value {
    let mut body = Value::Object(
        FIELDS
            .iter()
            .map(|name| ((*name).to_owned(), Value::Null))
            .collect(),
    );
    for (name, value) in [
        (
            "command_id",
            Value::from("command:r128:11111111111111111111111111111111"),
        ),
        ("profile_id", Value::from(p.profile_id.clone())),
        ("committed_sequence", Value::from("17")),
        ("completion_committed", Value::Bool(true)),
        ("resources_released", Value::Bool(true)),
        ("release_scope", Value::from("LOCAL_RUNTIME_RESERVATION")),
        ("shutdown", Value::from("QUIESCENT")),
        ("checks", Value::from("NOT_RUN")),
        ("publication", Value::from("NOT_PUBLISHED")),
        ("external_effects", Value::from("NOT_RECONCILED")),
    ] {
        body[name] = value;
    }
    body
}

fn original(raw: &[u8], p: &OperationalProfile, id: &str, sequence: i64) -> Result<(), Error> {
    let body = json::parse(raw, p.limits).map_err(|_| CORRUPT)?;
    let mut fields = FIELDS.to_vec();
    if body.get("recovery").is_some() {
        fields.extend(["producer_owner_generation", "recovery"]);
    }
    exact_fields(body.as_object().ok_or(CORRUPT)?, &fields).map_err(|_| CORRUPT)?;
    let sequence_text = sequence.to_string();
    if canonical(&body, p)? != raw
        || body["command_id"] != id
        || body["profile_id"] != p.profile_id
        || body["committed_sequence"].as_str() != Some(sequence_text.as_str())
        || body["completion_committed"] != true
        || body["resources_released"] != true
        || body["release_scope"] != "LOCAL_RUNTIME_RESERVATION"
        || body["shutdown"] != "QUIESCENT"
        || body["checks"] != "NOT_RUN"
        || body["publication"] != "NOT_PUBLISHED"
        || body["external_effects"] != "NOT_RECONCILED"
    {
        return Err(CORRUPT);
    }
    Ok(())
}

fn compare(raw: &[u8], p: &OperationalProfile, id: &str, sequence: i64) -> Result<(), Error> {
    let expected = original(raw, p, id, sequence);
    let actual = StructuralRoot::inspect(raw, p.limits)
        .and_then(StructuralRoot::close)
        .and_then(ClosedRoot::canonical)
        .and_then(|candidate| candidate.verify_header(p, id, sequence));
    assert_eq!(actual, expected);
    expected
}

#[test]
fn full_prefix_preserves_original_parse_closure_canonical_and_header_results() {
    let p = profile();
    let base = fixture(&p);
    let id = base["command_id"].as_str().unwrap();
    let mut candidates = vec![base.clone(), Value::Null, object!([]), object!({})];
    for name in FIELDS {
        let mut missing = base.clone();
        missing.as_object_mut().unwrap().remove(*name);
        candidates.push(missing);
        let mut wrong = base.clone();
        wrong[*name] = object!([{"late":[{},null]}]);
        candidates.push(wrong);
    }
    for recovery in [Value::Null, object!({}), object!([{}, {}])] {
        let mut body = base.clone();
        body["recovery"] = recovery;
        candidates.push(body.clone());
        body["producer_owner_generation"] = "1".into();
        candidates.push(body);
    }
    let mut extra = base.clone();
    extra["unknown"] = object!([{}, {}]);
    candidates.push(extra);
    let mut producer_only = base.clone();
    producer_only["producer_owner_generation"] = "1".into();
    candidates.push(producer_only);
    for candidate in candidates {
        let raw = canonical(&candidate, &p).unwrap();
        for dimension in 0..5 {
            let mut current = p.clone();
            match dimension {
                1 => current.limits.bytes = raw.len().saturating_sub(1),
                2 => current.limits.nodes = 1,
                3 => current.limits.depth = 0,
                4 => current.limits.integer_digits = 0,
                _ => {}
            }
            let _ = compare(&raw, &current, id, 17);
        }
    }
    let canonical = canonical(&base, &p).unwrap();
    assert_eq!(compare(&canonical, &p, id, 17), Ok(()));
    for raw in [
        [b" ".as_slice(), &canonical].concat(),
        [&canonical[..canonical.len() - 1], b",\"command_id\":null}"].concat(),
        [&canonical[..canonical.len() - 1], b",\"command_id\":1.5}"].concat(),
        [
            &canonical[..canonical.len() - 1],
            b",\"command_id\":9007199254740992}",
        ]
        .concat(),
        [&canonical, b" trailing".as_slice()].concat(),
        canonical[..canonical.len() - 1].to_vec(),
    ] {
        assert_eq!(compare(&raw, &p, id, 17), Err(CORRUPT));
    }
}

#[test]
fn prefix_phases_and_borrowed_process_members_do_not_hide_hydration() {
    let p = profile();
    let mut body = fixture(&p);
    let id = body["command_id"].as_str().unwrap().to_owned();
    body["process_receipt"] = object!({"launch_id":"escaped\nλ","committed_sequence":"16"});
    let raw = canonical(&body, &p).unwrap();
    let candidate = StructuralRoot::inspect(&raw, p.limits)
        .unwrap()
        .close()
        .unwrap()
        .canonical()
        .unwrap();
    candidate.verify_header(&p, &id, 17).unwrap();
    assert_eq!(candidate.launch_id().unwrap(), "escaped\nλ");
    assert!(candidate.process_field("missing").unwrap().is_none());
    assert_eq!(
        candidate
            .process_field("committed_sequence")
            .unwrap()
            .unwrap()
            .text(CORRUPT)
            .unwrap(),
        "16"
    );
    assert!(
        StructuralRoot::inspect(b"[{},{}]", p.limits)
            .unwrap()
            .close()
            .is_err()
    );
    let spaced = [b" ".as_slice(), &raw].concat();
    assert!(
        StructuralRoot::inspect(&spaced, p.limits)
            .unwrap()
            .close()
            .unwrap()
            .canonical()
            .is_err()
    );
    assert!(StructuralRoot::inspect(b"{\"x\":0,\"x\":1}", p.limits).is_err());
    // Late native proposal data is deliberately NOT validated at this prefix.
    // An earlier native admission error must still precede its later refusal.
    body["completion_proposal"] = object!([{"late":[{},{}]}]);
    assert_eq!(compare(&canonical(&body, &p).unwrap(), &p, &id, 17), Ok(()));
}

#[test]
fn selected_portable_members_keep_complete_source_admission_and_absence() {
    let p = profile();
    let mut body = fixture(&p);
    body["process_receipt"] = object!({"launch_id":"escaped\nλ", "committed_sequence":"16"});
    body["completion_proposal"] = object!({"unselected":[{"late":"\u{0001}λ"},null]});
    for recovery in [false, true] {
        let mut candidate = body.clone();
        if recovery {
            candidate["recovery"] = Value::Null;
            candidate["producer_owner_generation"] = object!("1");
        }
        let raw = canonical(&candidate, &p).unwrap();
        let root = StructuralRoot::inspect(&raw, p.limits)
            .unwrap()
            .close()
            .unwrap()
            .canonical()
            .unwrap();
        for name in names().into_iter().chain(["absent"]) {
            let selected = root.portable_field(name).unwrap();
            assert_eq!(selected.is_some(), candidate.get(name).is_some(), "{name}");
            assert_eq!(root.field(name).is_some(), selected.is_some());
            if let Some(selected) = selected {
                assert!(selected.equals_value(&candidate[name]).unwrap());
                assert!(
                    root.field(name)
                        .unwrap()
                        .equals_value(&candidate[name])
                        .unwrap()
                );
                if let json::FieldRead::Canonical(slice) = selected {
                    assert!(slice.bytes().as_ptr() >= raw.as_ptr());
                    assert!(slice.bytes().as_ptr_range().end <= raw.as_ptr_range().end);
                } else {
                    panic!("selected source must stay borrowed canonical data");
                }
            }
        }
        assert!(root.portable_field("recovery").unwrap().is_some() == recovery);
        assert_eq!(root.launch_id().unwrap(), "escaped\nλ");
        // Full source admission cannot become lazy selection: late unselected
        // malformed data and SOURCE byte/node/depth limits still refuse first.
        let mut late = raw.clone();
        late.pop();
        late.extend_from_slice(b",\"unknown\":[1.5]}");
        assert!(StructuralRoot::inspect(&late, p.limits).is_err());
        for limits in [
            flow_model::Limits {
                bytes: raw.len() - 1,
                ..p.limits
            },
            flow_model::Limits {
                nodes: 1,
                ..p.limits
            },
            flow_model::Limits {
                depth: 0,
                ..p.limits
            },
        ] {
            assert!(StructuralRoot::inspect(&raw, limits).is_err());
        }
        // Escaped spelling of a required root key passes structural closure,
        // but must fail the same canonical gate, not escape as a selected field.
        let escaped = String::from_utf8(raw.clone()).unwrap().replacen(
            "\"command_id\"",
            "\"command_\\u0069d\"",
            1,
        );
        let closed = StructuralRoot::inspect(escaped.as_bytes(), p.limits)
            .unwrap()
            .close()
            .unwrap();
        assert!(closed.canonical().is_err());
    }
}
