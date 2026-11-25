//! Actual native public-writer fixture; no positive SQL or permission factory.
use super::*;

#[test]
fn raw_membership_work_matches_decoded_text_proxy_and_latches_shared_limits() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    // This controls representation/accounting, not native producer authority.
    for raw in [
        br#"{"child":{"a":"\u0000\n"}}"#.as_slice(),
        "{\"child\":{\"😀\":\"λ\\n\",\"\":[{},0]}}".as_bytes(),
    ] {
        let stats = json::inspect_with_object_member(raw, p.limits, "child").unwrap();
        let value = json::parse_with_object_member(raw, p.limits, "child").unwrap();
        let c = Connection::open_in_memory().unwrap();
        let op = read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
        let before = read_operation::remaining_work(&c);
        candidate_copy_bytes(&c, &p, &value, 1).unwrap();
        assert_eq!(
            before - read_operation::remaining_work(&c),
            stats.work_units().unwrap()
        );
        op.finish(&c, Ok(())).unwrap();
        for allowance in [
            stats.work_units().unwrap(),
            stats.work_units().unwrap() - 1,
            0,
        ] {
            let op = read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
            read_operation::step(&c, read_operation::remaining_work(&c) - allowance).unwrap();
            let result = charge_raw_membership(&c, &p, stats);
            if allowance == stats.work_units().unwrap() {
                assert_eq!(result, Ok(()));
                assert_eq!(read_operation::remaining_work(&c), 0);
            } else {
                assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
                assert_eq!(read_operation::step(&c, 0), Err(Error("RESOURCE_LIMIT")));
            }
            assert_eq!(op.finish(&c, result), result);
        }
        let op = read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
        // Existing failure-latch hook; this is not a real-clock timing claim.
        read_operation::latch_artifact_deadline_for_test(&c);
        assert_eq!(
            charge_raw_membership(&c, &p, stats),
            Err(Error("ARTIFACT_DEADLINE"))
        );
        assert_eq!(read_operation::step(&c, 0), Err(Error("ARTIFACT_DEADLINE")));
        assert_eq!(op.finish(&c, Ok(())), Err(Error("ARTIFACT_DEADLINE")));
    }
    let raw = format!(
        "{}0{}",
        "[".repeat(p.limits.depth),
        "]".repeat(p.limits.depth)
    );
    let stats = json::inspect(raw.as_bytes(), p.limits).unwrap();
    let value = json::parse(raw.as_bytes(), p.limits).unwrap();
    assert_eq!(stats.max_depth(), p.limits.depth);
    let c = Connection::open_in_memory().unwrap();
    for allowance in [
        stats.work_units().unwrap() + 1,
        stats.work_units().unwrap() - 1,
    ] {
        for raw_path in [true, false] {
            let op = read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
            read_operation::step(&c, read_operation::remaining_work(&c) - allowance).unwrap();
            let result = if raw_path {
                charge_raw_membership(&c, &p, stats)
            } else {
                candidate_copy_bytes(&c, &p, &value, 1).map(|_| ())
            };
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
            assert_eq!(read_operation::step(&c, 0), Err(Error("RESOURCE_LIMIT")));
            assert_eq!(
                read_operation::Operation::begin(&c, &p, std::time::Instant::now()).err(),
                Some(Error("RESOURCE_LIMIT"))
            );
            assert_eq!(op.finish(&c, Ok(())), Err(Error("RESOURCE_LIMIT")));
        }
    }
    // The retained old index/vector allowances cover the smaller hybrid cells,
    // including the legacy Box header without changing an early admission gate.
    assert!(std::mem::size_of::<Membership>() <= std::mem::size_of::<read_operation::ReadValue>());
    assert!(
        16 * (std::mem::size_of::<read_operation::ReadValue>() - std::mem::size_of::<Membership>())
            >= std::mem::size_of::<read_operation::ReadValue>() + std::mem::size_of::<Membership>()
    );
}

#[test]
#[ignore = "requires a fresh owned INDEPENDENT_NATIVE2_FIXTURE copy"]
fn cohort_memo_bypass_keeps_complete_audit_and_inherited_work() {
    let path = std::path::PathBuf::from(std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap());
    let p = flow_model::profile::parse(
        &std::fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let root = Root::open(&path, false).unwrap();
    let c = Connection::open(root.sqlite_path().unwrap()).unwrap();
    let workflow: String = c
        .query_row("SELECT command_id FROM workflows", [], |r| r.get(0))
        .unwrap();
    let writes = c.total_changes();
    let mut required = None;
    // Separate invocations reauthenticate their native owners. No stopped
    // operation is reset, and no carrier from a prior invocation is reused.
    for boundary in ["measure", "exact", "short", "zero"] {
        let op = read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now())
            .unwrap();
        let initial = workflows::initial(&c, &p, &workflow).unwrap().unwrap();
        let guard = enter_initial_dependency(&c, &p, &initial).unwrap();
        let held = context(&c, &p, &workflow).unwrap().unwrap();
        let members = held.memberships.as_ref().unwrap();
        assert!(!members.is_empty());
        let mut retained = std::collections::BTreeMap::new();
        for (index, member) in members.iter().enumerate() {
            assert!(member.allocation_slot_encoding().is_some());
            let key = format!("slot-view-control:{index}");
            let loads = std::cell::Cell::new(0);
            let load = || {
                loads.set(loads.get() + 1);
                Ok(Some(
                    contextual_membership(&c, &p, &member.command()?)?.unwrap(),
                ))
            };
            read_operation::memo_prepared(&c, &key, load)
                .unwrap()
                .unwrap();
            let warm = read_operation::memo_prepared(&c, &key, load)
                .unwrap()
                .unwrap();
            assert_eq!(
                loads.get(),
                2,
                "cohort scope must bypass ordinary memo reconstruction"
            );
            assert!(warm.allocation_slot_encoding().is_some());
            assert!(std::ptr::eq(
                member.allocation_encoding().unwrap(),
                warm.allocation_encoding().unwrap()
            ));
            let child = &warm["child"];
            retained.insert(
                (
                    child["seal_id"].as_str().unwrap().to_owned(),
                    child["template_path"].as_str().unwrap().to_owned(),
                    flow_model::worker::unsigned(child["ordinal"].as_str().unwrap()).unwrap(),
                ),
                Membership::Legacy(Box::new(member.owned_data(&c, &p).unwrap())),
            );
        }
        let allowance = match boundary {
            "measure" => None,
            "exact" => required,
            "short" => Some(required.unwrap() - 1),
            "zero" => Some(0),
            _ => unreachable!(),
        };
        if let Some(allowance) = allowance {
            let available = read_operation::remaining_work(&c);
            read_operation::step(&c, available - allowance).unwrap();
        }
        let before = read_operation::remaining_work(&c);
        let result = audit_allocation_namespace(&c, &p, &initial, &retained);
        if boundary == "measure" {
            required = Some(before - read_operation::remaining_work(&c));
            eprintln!(
                "COHORT_MEMO_BYPASS_AUDIT members={} work={}",
                members.len(),
                required.unwrap()
            );
        } else if boundary == "exact" {
            assert_eq!(read_operation::remaining_work(&c), 0);
        }
        if matches!(boundary, "short" | "zero") {
            assert!(result.is_err());
            assert_eq!(read_operation::step(&c, 0), Err(Error("RESOURCE_LIMIT")));
        } else {
            assert_eq!(result, Ok(()));
        }
        drop(guard);
        let result = op.finish(&c, result);
        assert_eq!(
            result,
            if matches!(boundary, "short" | "zero") {
                Err(Error("RESOURCE_LIMIT"))
            } else {
                Ok(())
            }
        );
        assert_eq!(c.total_changes(), writes);
    }
}

#[test]
#[ignore = "requires a fresh owned INDEPENDENT_NATIVE2_FIXTURE copy"]
fn complete_membership_is_not_candidate_or_cross_interval_authority() {
    let path = std::path::PathBuf::from(std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap());
    let p = flow_model::profile::parse(
        &std::fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let root = Root::open(&path, false).unwrap();
    let c = Connection::open(root.sqlite_path().unwrap()).unwrap();
    let workflow: String = c
        .query_row("SELECT command_id FROM workflows", [], |r| r.get(0))
        .unwrap();
    let op =
        read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now()).unwrap();
    let initial = workflows::initial(&c, &p, &workflow).unwrap().unwrap();
    let guard = enter_initial_dependency(&c, &p, &initial).unwrap();
    let held = context(&c, &p, &workflow).unwrap().unwrap();
    assert!(3 * std::mem::size_of::<Value>() >= 2 * std::mem::size_of::<usize>());
    eprintln!(
        "OWNER_SCOPE_LAYOUT value={} read_value={} context={} binding={} candidate={}",
        std::mem::size_of::<Value>(),
        std::mem::size_of::<read_operation::ReadValue>(),
        std::mem::size_of::<CohortContext>(),
        std::mem::size_of::<BindingMetadata>(),
        std::mem::size_of::<NativeCandidate>(),
    );
    // Historical compatibility has one explicitly prepared owner. Membership,
    // checked children and candidates share it; lookups never reparse raw data.
    let membership = held
        .memberships
        .as_ref()
        .unwrap()
        .iter()
        .map(|member| member.owned_data(&c, &p).unwrap())
        .collect::<Vec<_>>();
    assert!(!membership.is_empty());
    let owner = membership[0].shared_value();
    let weak_owner = std::sync::Arc::downgrade(&owner);
    for member in membership.iter() {
        let checked = held
            .children
            .iter()
            .find(|checked| checked["child"]["command_id"] == member["child"]["command_id"])
            .unwrap();
        assert!(std::sync::Arc::ptr_eq(
            &member.shared_value(),
            &checked.shared_value()
        ));
        assert!(std::ptr::eq(
            member.allocation_encoding().unwrap(),
            checked.allocation_encoding().unwrap()
        ));
        assert!(std::ptr::eq(
            member.allocation_slot_encoding().unwrap(),
            checked.allocation_slot_encoding().unwrap()
        ));
        assert!(
            held.candidates
                .iter()
                .any(|candidate| match &candidate.contents {
                    CandidateContents::Allocated(allocation) =>
                        std::sync::Arc::ptr_eq(&allocation.shared_value(), &checked.shared_value()),
                    CandidateContents::Unallocated { .. } => false,
                })
        );
    }
    let before = std::sync::Arc::strong_count(&owner);
    let error: Result<(), Error> = {
        let first = membership[0].clone();
        let second = first.clone();
        assert_eq!(std::sync::Arc::strong_count(&owner), before + 2);
        assert!(std::ptr::eq(
            first.allocation_encoding().unwrap(),
            second.allocation_encoding().unwrap()
        ));
        Err(Error("CONTROLLED_MEMBER_DROP"))
    };
    assert_eq!(error, Err(Error("CONTROLLED_MEMBER_DROP")));
    assert_eq!(std::sync::Arc::strong_count(&owner), before);
    drop(owner);
    let members = with_memberships(&c, &p, &initial, |members| {
        assert!(!members.is_empty());
        let mut ids = Vec::new();
        for member in members {
            let id = member["child"]["command_id"].as_str().unwrap();
            let checked = contextual_allocation(&c, &p, id)?.unwrap();
            assert_eq!(contextual_membership(&c, &p, id)?.unwrap(), checked);
            ids.push(id.to_owned());
        }
        Ok(ids)
    })
    .unwrap()
    .unwrap();
    assert_eq!(
        members,
        expansion_children::member_commands_with_initial(&c, &p, &initial).unwrap()
    );
    // Historical scope has complete current membership, but no checked children
    // or candidates. Membership alone must not manufacture static task proof.
    let historical = make_context_with_history(
        &c,
        &p,
        &root,
        &initial,
        ContextEvidence {
            operation_cut: held.operation_cut,
            evidence_cut: held.operation_cut - 1,
            bindings: BindingPrefix::new(Vec::new()),
            children: &[],
            candidates: &[],
        },
        ContextHistory {
            memberships: held.memberships.as_ref(),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(std::sync::Arc::ptr_eq(
        held.memberships.as_ref().unwrap(),
        historical.memberships.as_ref().unwrap()
    ));
    read_operation::with_cohort_context(&c, historical, || {
        let member = contextual_membership(&c, &p, &members[0])?.unwrap();
        assert!(contextual_allocation(&c, &p, &members[0])?.is_none());
        assert!(
            checked_allocation_static(
                &c,
                &p,
                &workflow,
                &initial["construction"]["definition"],
                &member
            )?
            .is_none()
        );
        Ok(())
    })
    .unwrap();
    let mut wrong = p.clone();
    wrong.query_rows += 1;
    assert_eq!(
        with_memberships(&c, &wrong, &initial, |_| Ok(()))
            .err()
            .map(|e| e.0),
        Some("PROFILE_CONFLICT")
    );
    c.execute_batch("BEGIN; UPDATE workspace_header SET last_sequence=last_sequence WHERE singleton=1; ROLLBACK;").unwrap();
    assert!(
        with_memberships(&c, &p, &initial, |_| Ok(()))
            .unwrap()
            .is_none()
    );
    assert_eq!(
        held.enter_verified(&c, &p, &root).err().map(|e| e.0),
        Some("CORRUPT_STORE")
    );
    drop(guard);
    op.finish(&c, Ok(())).unwrap();
    let next =
        read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now()).unwrap();
    assert_eq!(
        held.enter_verified(&c, &p, &root).err().map(|e| e.0),
        Some("INVALID_READ_OPERATION")
    );
    next.finish(&c, Ok(())).unwrap();
    drop(membership);
    drop(held);
    drop(initial);
    assert!(
        weak_owner.upgrade().is_none(),
        "no member body survives ordinary scope/operation drop"
    );
}

#[test]
#[ignore = "requires a fresh owned INDEPENDENT_NATIVE2_FIXTURE copy"]
fn repeated_historical_membership_shares_one_graph_and_latches_work() {
    let path = std::path::PathBuf::from(std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap());
    let p = flow_model::profile::parse(
        &std::fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let root = Root::open(&path, false).unwrap();
    let c = Connection::open(root.sqlite_path().unwrap()).unwrap();
    let workflow: String = c
        .query_row("SELECT command_id FROM workflows", [], |row| row.get(0))
        .unwrap();
    let writes = c.total_changes();
    let op =
        read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now()).unwrap();
    let initial = workflows::initial(&c, &p, &workflow).unwrap().unwrap();
    let guard = enter_initial_dependency(&c, &p, &initial).unwrap();
    let held = context(&c, &p, &workflow).unwrap().unwrap();
    let membership = held
        .memberships
        .as_ref()
        .unwrap()
        .iter()
        .map(|member| member.owned_data(&c, &p).unwrap())
        .collect::<Vec<_>>();
    let id = membership[0]["child"]["command_id"].as_str().unwrap();
    let owner = membership[0].shared_value();
    let historical = make_context_with_history(
        &c,
        &p,
        &root,
        &initial,
        ContextEvidence {
            operation_cut: held.operation_cut,
            evidence_cut: held.operation_cut - 1,
            bindings: BindingPrefix::new(Vec::new()),
            children: &[],
            candidates: &[],
        },
        ContextHistory {
            memberships: held.memberships.as_ref(),
            ..Default::default()
        },
    )
    .unwrap();
    let mut reads = 0;
    let result = read_operation::with_cohort_context(&c, historical, || {
        loop {
            let before = read_operation::remaining_work(&c);
            match contextual_membership(&c, &p, id) {
                Ok(Some(member)) => {
                    assert!(
                        std::sync::Arc::ptr_eq(&owner, &member.shared_value()),
                        "a lookup must not reparse the receipt"
                    );
                    assert!(
                        read_operation::remaining_work(&c) < before,
                        "every successful lookup debits the same finite operation"
                    );
                    reads += 1;
                }
                Ok(None) => panic!("complete native membership cannot disappear"),
                Err(error) => return Err::<(), _>(error),
            }
        }
    });
    assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
    assert!(reads >= 2, "must exercise repeated historical reads");
    assert_eq!(read_operation::step(&c, 0), Err(Error("RESOURCE_LIMIT")));
    assert_eq!(
        read_operation::Operation::begin(&c, &p, std::time::Instant::now()).err(),
        Some(Error("RESOURCE_LIMIT"))
    );
    drop(guard);
    assert_eq!(op.finish(&c, result), Err(Error("RESOURCE_LIMIT")));
    assert_eq!(c.total_changes(), writes);
    eprintln!("SHARED_HISTORICAL_MEMBERSHIP reads={reads} one_graph=true work_latched=true");
}
