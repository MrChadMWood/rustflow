//! AUTHOR-owned scope controls over genuine initialized V1 stores. No cohort
//! authority constructor, fabricated positive native2 history or fence bypass.
use super::*;

fn profile() -> OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}

fn workspace(p: &OperationalProfile) -> std::path::PathBuf {
    let fixtures =
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../ownlogs/scope-fixtures");
    std::fs::create_dir_all(&fixtures).unwrap();
    let path = fixtures
        .canonicalize()
        .unwrap()
        .join(event_id("command").unwrap());
    initialize(&path, &event_id("command").unwrap(), p).unwrap();
    path
}

#[test]
fn author_nested_operation_binds_every_effective_profile_field() {
    let p = profile();
    let path = workspace(&p);
    let store = Store::open(&path, &p).unwrap();
    let c = &store.connection;
    let outer = Operation::begin(c, &p, Instant::now()).unwrap();
    let _origin = CohortOrigin::capture(c, &p, &store.root).unwrap();
    let mut variants = Vec::new();
    macro_rules! variant {
        ($field:ident, $value:expr) => {{
            let mut q = p.clone();
            q.$field = $value;
            variants.push(q);
        }};
    }
    variant!(query_rows, p.query_rows + 1);
    variant!(query_bytes, p.query_bytes + 1);
    variant!(profile_id, format!("{}x", p.profile_id));
    variant!(selected_store, format!("{}x", p.selected_store));
    variant!(target_identity, format!("{}x", p.target_identity));
    for field in 0..4 {
        let mut q = p.clone();
        match field {
            0 => q.limits.bytes += 1,
            1 => q.limits.depth -= 1,
            2 => q.limits.nodes += 1,
            _ => q.limits.integer_digits += 1,
        }
        variants.push(q);
    }
    let mut q = p.clone();
    q.payload["author_scope_mutation"] = object!(true);
    variants.push(q);
    for changed in variants {
        assert!(matches!(
            Operation::begin(c, &changed, Instant::now()),
            Err(Error("PROFILE_CONFLICT"))
        ));
        assert!(same_profile(&active(c).unwrap().profile, &p));
    }
    Operation::begin(c, &p, Instant::now())
        .unwrap()
        .finish(c, Ok(()))
        .unwrap();
    outer.finish(c, Ok(())).unwrap();
}

#[test]
fn author_origin_is_bound_to_operation_connection_root_and_full_profile() {
    let p = profile();
    let path = workspace(&p);
    let other_path = workspace(&p);
    let store = Store::open(&path, &p).unwrap();
    let other = Store::open(&other_path, &p).unwrap();
    let c = &store.connection;
    let op = Operation::begin(c, &p, Instant::now()).unwrap();
    bind_root(c, &p, &store.root).unwrap();
    let origin = CohortOrigin::capture(c, &p, &store.root).unwrap();
    origin.check_root(c, &p, &store.root).unwrap();
    assert!(matches!(
        origin.check_root(c, &p, &other.root),
        Err(Error("CORRUPT_STORE"))
    ));
    assert!(matches!(
        CohortOrigin::capture(c, &p, &other.root),
        Err(Error("CORRUPT_STORE"))
    ));
    assert!(matches!(
        origin.check(&other.connection),
        Err(Error("INVALID_READ_OPERATION"))
    ));
    let mut changed = p.clone();
    changed.query_bytes += 1;
    assert!(matches!(
        origin.check_profile(c, &changed),
        Err(Error("PROFILE_CONFLICT"))
    ));
    op.finish(c, Ok(())).unwrap();
    let next = Operation::begin(c, &p, Instant::now()).unwrap();
    assert!(matches!(
        origin.check(c),
        Err(Error("INVALID_READ_OPERATION"))
    ));
    next.finish(c, Ok(())).unwrap();
}

#[test]
fn author_origin_refuses_same_cut_mutation_and_memo_hit_reloads() {
    let p = profile();
    let path = workspace(&p);
    let store = Store::open(&path, &p).unwrap();
    let c = &store.connection;
    let op = Operation::begin(c, &p, Instant::now()).unwrap();
    let value = object!({"author":true});
    memo(c, "author-mutable-dependency", || Ok(Some(value.clone()))).unwrap();
    memo(c, "author-mutable-dependency", || {
        panic!("expected genuine memo hit")
    })
    .unwrap();
    let origin = CohortOrigin::capture(c, &p, &store.root).unwrap();
    let before = publication::cut(c).unwrap();
    c.execute(
        "UPDATE workspace_header SET last_sequence=last_sequence WHERE singleton=1",
        [],
    )
    .unwrap();
    assert_eq!(publication::cut(c).unwrap(), before);
    assert!(matches!(origin.check(c), Err(Error("CORRUPT_STORE"))));
    assert_eq!(
        memo(c, "author-mutable-dependency", || Err(Error(
            "CORRUPT_STORE"
        )))
        .unwrap_err(),
        Error("CORRUPT_STORE")
    );
    op.finish(c, Ok(())).unwrap();
}

#[test]
fn author_origin_refuses_another_threads_operation_and_survives_no_authority() {
    let p = profile();
    let path = workspace(&p);
    let store = Store::open(&path, &p).unwrap();
    let op = Operation::begin(&store.connection, &p, Instant::now()).unwrap();
    let origin = CohortOrigin::capture(&store.connection, &p, &store.root).unwrap();
    std::thread::scope(|scope| {
        scope
            .spawn(move || {
                let c = Connection::open_in_memory().unwrap();
                let p = profile();
                let nested = Operation::begin(&c, &p, Instant::now()).unwrap();
                assert!(matches!(
                    origin.check(&c),
                    Err(Error("INVALID_READ_OPERATION"))
                ));
                nested.finish(&c, Ok(())).unwrap();
            })
            .join()
            .unwrap();
    });
    op.finish(&store.connection, Ok(())).unwrap();
}
