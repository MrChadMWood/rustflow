//! Authenticated allocation DATA stays raw across the real history inventory API.
use super::*;

#[test]
#[ignore = "requires a fresh owned cut107 INDEPENDENT_NATIVE2_FIXTURE copy"]
fn raw_history_inventory_hydrates_only_owned_consumers() {
    let p = flow_model::profile::parse(
        &std::fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let root = Root::open(
        std::path::Path::new(&std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap()),
        false,
    )
    .unwrap();
    let c = Connection::open(root.sqlite_path().unwrap()).unwrap();
    let workflow: String = c
        .query_row(
            "SELECT command_id FROM workflows ORDER BY intended_sequence LIMIT 1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let writes = c.total_changes();
    let op =
        read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now()).unwrap();
    let initial = workflows::initial(&c, &p, &workflow).unwrap().unwrap();
    let mut raw = Vec::new();
    expansion_children::visit_raw_members_with_initial(&c, &p, &initial, &mut |receipt| {
        raw.push(Membership::Raw(
            std::sync::Arc::new(receipt),
            std::sync::Arc::new(std::sync::OnceLock::new()),
        ));
        Ok(())
    })
    .unwrap();
    assert!(raw.len() >= 2, "exercise an unrequested neighbor");
    let raw = std::sync::Arc::new(raw);
    let cut = publication::cut(&c).unwrap();
    let context = make_context_with_history(
        &c,
        &p,
        &root,
        &initial,
        ContextEvidence {
            operation_cut: cut,
            evidence_cut: cut - 1,
            bindings: BindingPrefix::new(Vec::new()),
            children: &[],
            candidates: &[],
        },
        ContextHistory {
            memberships: Some(&raw),
            ..Default::default()
        },
    )
    .unwrap();
    let hydrated = || {
        raw.iter()
            .filter(|member| matches!(member, Membership::Raw(_, data) if data.get().is_some()))
            .count()
    };
    read_operation::with_cohort_context(&c, context.clone(), || {
        let ids = expansion_children::member_commands_with_initial(&c, &p, &initial)?;
        assert_eq!(ids.len(), raw.len());
        assert_eq!(hydrated(), 0, "inventory must not hydrate any allocation");
        let mut wrong = p.clone();
        wrong.query_rows += 1;
        assert_eq!(
            contextual_membership(&c, &wrong, &ids[0]).unwrap_err().0,
            "PROFILE_CONFLICT"
        );
        assert_eq!(hydrated(), 0);
        assert!(contextual_membership(&c, &p, "absent")?.is_none());
        assert_eq!(hydrated(), 0);
        let first = contextual_membership(&c, &p, &ids[0])?.unwrap();
        let again = contextual_membership(&c, &p, &ids[0])?.unwrap();
        assert!(std::sync::Arc::ptr_eq(
            &first.shared_value(),
            &again.shared_value()
        ));
        assert_eq!(hydrated(), 1);
        assert!(contextual_allocation(&c, &p, &ids[0])?.is_none());
        assert!(
            checked_allocation_static(
                &c,
                &p,
                &workflow,
                &initial["construction"]["definition"],
                &first
            )?
            .is_none()
        );
        assert_eq!(
            expansion_children::member_commands_with_initial(&c, &p, &initial)?,
            ids
        );
        assert_eq!(hydrated(), 1);
        Ok(())
    })
    .unwrap();
    op.finish(&c, Ok(())).unwrap();
    let later =
        read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now()).unwrap();
    assert_eq!(
        context.enter_verified(&c, &p, &root).err().unwrap().0,
        "INVALID_READ_OPERATION"
    );
    later.finish(&c, Ok(())).unwrap();
    assert_eq!(c.total_changes(), writes);
}
