//! Expected DATA encoding parity, not invented native recovery authority.
use super::*;

fn profile() -> OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}

fn inputs(p: &OperationalProfile) -> (Value, Value, Value, String) {
    let event = |kind| format!("{kind}:r128:{}", "a".repeat(32));
    let start = object!({"owner_generation":"1","incarnation":event("incarnation"),
        "committed_sequence":"2","command":{"command_id":event("command")},
        "invocation_budget":{"policy":{"version":2}}});
    let child = object!({"schema_version":1,"command_id":event("command"),
        "workspace":event("workspace"),"operation":"run_workflow",
        "arguments":{"construction_id":event("command"),
        "construction_request_digest":format!("sha256:{}", "a".repeat(64))},
        "profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":event("incarnation")});
    (
        start,
        child,
        object!({"work":event("command")}),
        event("run"),
    )
}

// Original pre-FixedBirth constructor, independent of its field inventory.
// These are DATA-only inputs; this function never publishes/approves a fixture.
fn original(
    p: &OperationalProfile,
    start: &Value,
    child: &Value,
    identities: (&str, &Value),
    baseline: &Value,
    cut: i64,
) -> Result<SourceBirthAuthority, Error> {
    let (run, commands) = identities;
    let producer = number(&start["owner_generation"])?;
    let generation = producer.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
    let sequence = cut.checked_add(2).ok_or(Error("RESOURCE_LIMIT"))?;
    let intended = sequence.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
    let publisher = OwnerStamp {
        incarnation: start["incarnation"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?
            .to_owned(),
        generation,
    };
    let body = object!({"kind":KIND,"mode":"INTENTION_ONLY:1",
        "source_command_id":start["command"]["command_id"],"source_intended_sequence":start["committed_sequence"],
        "source_intended_digest":identity::blob_digest(&canonical(start,p)?),
        "workflow_id":child["command_id"],"workflow_request_digest":identity::blob_digest(&canonical(child,p)?),
        "construction_id":child["arguments"]["construction_id"],
        "construction_request_digest":child["arguments"]["construction_request_digest"],
        "budget_digest":identity::blob_digest(&canonical(&start["invocation_budget"],p)?),
        "run_id":run,"task_commands_digest":identity::blob_digest(&canonical(commands,p)?),"baseline":baseline,
        "producer_owner_generation":producer.to_string(),"previous_owner_generation":producer.to_string(),
        "owner_generation":generation.to_string(),"incarnation":publisher.incarnation,"profile_id":p.profile_id,
        "evidence_cut":cut.to_string(),"committed_sequence":sequence.to_string(),"workflow_intended_sequence":intended.to_string()});
    let reference = object!({"kind":"SOURCE_WORKFLOW_INTENTION_RECOVERY:1",
        "committed_sequence":sequence.to_string(),"digest":identity::blob_digest(&canonical(&body,p)?)});
    Ok(SourceBirthAuthority {
        body,
        reference,
        publisher,
    })
}

#[test]
fn fixed_fields_and_raw_baseline_keep_original_body_reference_and_publisher() {
    let p = profile();
    let (start, child, commands, run) = inputs(&p);
    for baseline in [
        Value::Null,
        object!("baseline"),
        object!("x".repeat(8192)),
        object!({"\u{e000}":[0,"escaped\n\t\"\\"],"😀":{"nested":[{},null]}}),
        object!({"unselected":vec![object!({"":{}}); 1000]}),
    ] {
        let old = original(&p, &start, &child, (&run, &commands), &baseline, 5).unwrap();
        assert_eq!(old.body.as_object().unwrap().len(), 21);
        let writer =
            SourceBirthAuthority::derive(&p, &start, &child, (&run, &commands), &baseline, 5)
                .unwrap();
        assert_eq!(writer.body, old.body);
        assert_eq!(writer.reference, old.reference);
        assert_eq!(writer.publisher, old.publisher);
        let raw = canonical(&baseline, &p).unwrap();
        let commands_raw = canonical(&commands, &p).unwrap();
        let fixed = FixedBirth::derive(
            &p,
            &start,
            &child,
            &run,
            json::FieldRead::canonical(&commands_raw, p.limits).unwrap(),
            5,
        )
        .unwrap();
        assert!(
            fixed
                .fields
                .keys()
                .all(|name| name.is_ascii() && name.as_str() > "baseline")
        );
        let encoded = fixed
            .canonical_body(json::FieldRead::canonical(&raw, p.limits).unwrap(), &p)
            .unwrap();
        assert_eq!(encoded, canonical(&old.body, &p).unwrap());
        assert_eq!(old.reference["digest"], identity::blob_digest(&encoded));
        assert_eq!(fixed.publisher, old.publisher);
    }
}

#[test]
fn whole_expected_body_gate_keeps_byte_node_and_insertion_depth_refusals() {
    let p = profile();
    let (start, child, commands, run) = inputs(&p);
    for mode in ["bytes", "nodes", "depth"] {
        let baseline = if mode == "depth" {
            object!({"a":{"b":{"c":0}}})
        } else {
            object!("baseline")
        };
        let raw = canonical(&baseline, &p).unwrap();
        let read = json::FieldRead::canonical(&raw, p.limits).unwrap();
        let old = original(&p, &start, &child, (&run, &commands), &baseline, 5).unwrap();
        let mut current = p.clone();
        match mode {
            "bytes" => current.limits.bytes = canonical(&old.body, &p).unwrap().len() - 1,
            "nodes" => current.limits.nodes = 21,
            "depth" => current.limits.depth = 3,
            _ => unreachable!(),
        }
        // Named pure gate: every earlier derive digest AND baseline alone fit.
        // These CURRENT-limit controls are not a native approved-profile claim.
        for value in [&start, &child, &start["invocation_budget"], &commands] {
            canonical(value, &current).unwrap();
        }
        read.canonical_bytes(current.limits).unwrap();
        assert_eq!(
            original(&current, &start, &child, (&run, &commands), &baseline, 5).err(),
            Some(Error("RESOURCE_LIMIT"))
        );
        let fixed = FixedBirth::derive(
            &current,
            &start,
            &child,
            &run,
            json::FieldRead::Value(&commands),
            5,
        )
        .unwrap();
        assert_eq!(
            fixed.canonical_body(read, &current),
            Err(Error("RESOURCE_LIMIT")),
            "{mode}"
        );
    }
}

#[test]
fn writer_retains_original_nonstructural_value_errors() {
    let p = profile();
    let (start, child, commands, run) = inputs(&p);
    for baseline in [
        object!(1.5),
        object!(9007199254740992_u64),
        object!({"a":[1.5]}),
    ] {
        let old = original(&p, &start, &child, (&run, &commands), &baseline, 5).err();
        assert!(old.is_some());
        assert_eq!(
            SourceBirthAuthority::derive(&p, &start, &child, (&run, &commands), &baseline, 5).err(),
            old
        );
    }
}
