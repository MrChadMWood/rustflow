//! Independent inspection of the existing operation cache; no new cache/permit.
use super::*;

fn profile() -> OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}

fn workspace(p: &OperationalProfile) -> std::path::PathBuf {
    let parent =
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../evidence/fixtures");
    std::fs::create_dir_all(&parent).unwrap();
    let path = parent
        .canonicalize()
        .unwrap()
        .join(event_id("command").unwrap());
    initialize(&path, &event_id("command").unwrap(), p).unwrap();
    path
}

#[test]
fn memo_loader_transition_must_not_admit_after_origin_binding() {
    let p = profile();
    let path = workspace(&p);
    let store = Store::open(&path, &p).unwrap();
    let c = &store.connection;
    let op = Operation::begin_at_root(c, &p, &store.root, Instant::now()).unwrap();
    let state = active(c).unwrap();
    let value = object!({"independent":"correct loader result"});
    assert!(!state.cohort_bound.load(Ordering::Relaxed));
    let loaded = memo(c, "independent-transition", || {
        let origin = CohortOrigin::capture(c, &p, &store.root)?;
        origin.check(c)?;
        Ok(Some(value.clone()))
    })
    .unwrap()
    .unwrap();
    assert_eq!(loaded, value);
    assert!(state.cohort_bound.load(Ordering::Relaxed));
    let admitted = state
        .cache
        .lock()
        .unwrap()
        .values
        .contains_key("independent-transition");
    let calls = std::cell::Cell::new(0);
    memo(c, "independent-transition", || {
        calls.set(calls.get() + 1);
        Ok(Some(value.clone()))
    })
    .unwrap();
    assert_eq!(
        calls.get(),
        1,
        "subsequent bound lookups really bypass cache"
    );
    eprintln!(
        "MEMO_TRANSITION value_correct=true admitted={admitted} later_loads={}",
        calls.get()
    );
    op.finish(c, Ok(())).unwrap();
    assert!(
        !admitted,
        "first load bound origin but retained an entry after binding"
    );
}

#[test]
fn memo_normal_hit_binding_bypass_error_and_unwind_cleanup() {
    let p = profile();
    let path = workspace(&p);
    let store = Store::open(&path, &p).unwrap();
    let c = &store.connection;
    let op = Operation::begin_at_root(c, &p, &store.root, Instant::now()).unwrap();
    let value = object!({"independent":17});
    let calls = std::cell::Cell::new(0);
    for _ in 0..2 {
        assert_eq!(
            memo(c, "independent-normal", || {
                calls.set(calls.get() + 1);
                Ok(Some(value.clone()))
            })
            .unwrap()
            .unwrap(),
            value
        );
    }
    assert_eq!(calls.get(), 1);
    let state = active(c).unwrap();
    assert!(
        state
            .cache
            .lock()
            .unwrap()
            .values
            .contains_key("independent-normal")
    );
    assert_eq!(
        memo(c, "independent-error", || Err(Error("INDEPENDENT_ERROR"))).err(),
        Some(Error("INDEPENDENT_ERROR"))
    );
    let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = memo(
            c,
            "independent-unwind",
            || -> Result<Option<Value>, Error> { panic!("independent unwind") },
        );
    }));
    assert!(unwind.is_err());
    assert!(state.proofs.lock().unwrap().is_empty());
    assert!(
        !state
            .cache
            .lock()
            .unwrap()
            .values
            .contains_key("independent-error")
    );
    memo(c, "independent-unwind", || Ok(Some(value.clone()))).unwrap();
    let origin = CohortOrigin::capture(c, &p, &store.root).unwrap();
    assert!(state.cache.lock().unwrap().values.is_empty());
    for _ in 0..2 {
        memo(c, "independent-bound", || {
            calls.set(calls.get() + 1);
            Ok(Some(value.clone()))
        })
        .unwrap();
    }
    assert_eq!(calls.get(), 3);
    assert!(state.cache.lock().unwrap().values.is_empty());
    origin.check(c).unwrap();
    Operation::begin(c, &p, Instant::now())
        .unwrap()
        .finish(c, Ok(()))
        .unwrap();
    op.finish(c, Ok(())).unwrap();
}

#[test]
fn origin_complete_profile_identity_and_same_cut_savepoint_invalidation() {
    let p = profile();
    let path = workspace(&p);
    let other_path = workspace(&p);
    let store = Store::open(&path, &p).unwrap();
    let other = Store::open(&other_path, &p).unwrap();
    let c = &store.connection;
    let mut variants = Vec::new();
    for index in 0..10 {
        let mut q = p.clone();
        match index {
            0 => q.limits.bytes -= 1,
            1 => q.limits.depth -= 1,
            2 => q.limits.nodes -= 1,
            3 => q.limits.integer_digits -= 1,
            4 => q.query_rows -= 1,
            5 => q.query_bytes -= 1,
            6 => q.profile_id.push_str("-independent"),
            7 => q.selected_store.push_str("-independent"),
            8 => q.target_identity.push_str("-independent"),
            _ => q.payload["independent"] = object!(true),
        }
        variants.push(q);
    }
    for (index, q) in variants.iter().enumerate() {
        let op = Operation::begin_at_root(c, &p, &store.root, Instant::now()).unwrap();
        let origin = CohortOrigin::capture(c, &p, &store.root).unwrap();
        assert_eq!(
            origin.check_profile(c, q),
            Err(Error("PROFILE_CONFLICT")),
            "profile field {index}"
        );
        assert_eq!(
            Operation::begin(c, q, Instant::now()).err().map(|e| e.0),
            Some("PROFILE_CONFLICT")
        );
        origin.check_profile(c, &p).unwrap();
        op.finish(c, Ok(())).unwrap();
    }
    let op = Operation::begin_at_root(c, &p, &store.root, Instant::now()).unwrap();
    let origin = CohortOrigin::capture(c, &p, &store.root).unwrap();
    assert_eq!(
        origin.check_root(c, &p, &other.root),
        Err(Error("CORRUPT_STORE"))
    );
    assert_eq!(
        origin.check(&other.connection),
        Err(Error("INVALID_READ_OPERATION"))
    );
    let cut = publication::cut(c).unwrap();
    c.execute_batch("SAVEPOINT independent_origin").unwrap();
    c.execute(
        "UPDATE workspace_header SET last_sequence=last_sequence WHERE singleton=1",
        [],
    )
    .unwrap();
    assert_eq!(publication::cut(c).unwrap(), cut);
    assert_eq!(origin.check(c), Err(Error("CORRUPT_STORE")));
    c.execute_batch("ROLLBACK TO independent_origin; RELEASE independent_origin")
        .unwrap();
    assert_eq!(publication::cut(c).unwrap(), cut);
    assert_eq!(
        origin.check(c),
        Err(Error("CORRUPT_STORE")),
        "rollback cannot restore origin authority"
    );
    let fresh = CohortOrigin::capture(c, &p, &store.root).unwrap();
    fresh.check(c).unwrap();
    op.finish(c, Ok(())).unwrap();
    let next = Operation::begin_at_root(c, &p, &store.root, Instant::now()).unwrap();
    assert_eq!(fresh.check(c), Err(Error("INVALID_READ_OPERATION")));
    next.finish(c, Ok(())).unwrap();
}
