//! Empty carriers test scope restoration only, never candidate authority.
use super::*;
use crate::workspace::dependency_tests::routing_controls_fixture::{profile, recovered};

#[test]
fn empty_v1_context_restores_on_normal_error_unwind_and_refuses_same_cut_reinstall() {
    let p = profile();
    let (_scratch, path, command) = recovered(&p);
    let store = Store::open(&path, &p).unwrap();
    let c = &store.connection;
    let id = command["command_id"].as_str().unwrap();
    let op =
        read_operation::Operation::begin_at_root(c, &p, &store.root, std::time::Instant::now())
            .unwrap();
    let initial = workflows::initial(c, &p, id).unwrap().unwrap();
    let cut = publication::cut(c).unwrap();
    let current = make_context(
        c,
        &p,
        &store.root,
        &initial,
        ContextEvidence {
            operation_cut: cut,
            evidence_cut: cut,
            bindings: BindingPrefix::new(Vec::new()),
            children: &[],
            candidates: &[],
        },
    )
    .unwrap();
    let historical = make_context(
        c,
        &p,
        &store.root,
        &initial,
        ContextEvidence {
            operation_cut: cut,
            evidence_cut: cut - 1,
            bindings: BindingPrefix::new(Vec::new()),
            children: &[],
            candidates: &[],
        },
    )
    .unwrap();
    assert!(read_operation::cohort_context(c).unwrap().is_none());
    let guard = read_operation::enter_cohort_context(c, std::sync::Arc::clone(&current)).unwrap();
    for exit in ["normal", "error", "unwind"] {
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            read_operation::with_cohort_context(c, std::sync::Arc::clone(&historical), || {
                let installed = read_operation::cohort_context(c)?.unwrap();
                assert!(std::sync::Arc::ptr_eq(&installed, &historical));
                assert!(!std::sync::Arc::ptr_eq(&installed, &current));
                match exit {
                    "normal" => Ok(()),
                    "error" => Err(Error("INDEPENDENT_SCOPE_ERROR")),
                    _ => panic!("independent scoped unwind"),
                }
            })
        }));
        match exit {
            "normal" => assert_eq!(result.unwrap(), Ok(())),
            "error" => assert_eq!(result.unwrap(), Err(Error("INDEPENDENT_SCOPE_ERROR"))),
            _ => assert!(result.is_err()),
        }
        assert!(std::sync::Arc::ptr_eq(
            &read_operation::cohort_context(c).unwrap().unwrap(),
            &current
        ));
    }
    c.execute_batch("SAVEPOINT independent_scope").unwrap();
    c.execute(
        "UPDATE workspace_header SET last_sequence=last_sequence WHERE singleton=1",
        [],
    )
    .unwrap();
    assert_eq!(publication::cut(c).unwrap(), cut);
    assert!(read_operation::cohort_context(c).unwrap().is_none());
    c.execute_batch("ROLLBACK TO independent_scope; RELEASE independent_scope")
        .unwrap();
    assert_eq!(
        read_operation::enter_cohort_context(c, std::sync::Arc::clone(&current)).err(),
        Some(Error("CORRUPT_STORE"))
    );
    drop(guard);
    assert!(read_operation::cohort_context(c).unwrap().is_none());
    op.finish(c, Ok(())).unwrap();
    let next =
        read_operation::Operation::begin_at_root(c, &p, &store.root, std::time::Instant::now())
            .unwrap();
    assert_eq!(
        read_operation::enter_cohort_context(c, current).err(),
        Some(Error("INVALID_READ_OPERATION"))
    );
    next.finish(c, Ok(())).unwrap();
}
