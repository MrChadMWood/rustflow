use flow_model::Error;
use flow_store::sqlite;

#[test]
fn current_linked_source_is_verified_independently_of_wrapper() {
    let actual = sqlite::preflight().unwrap();
    assert_eq!(
        actual.source_id,
        "2026-06-03 19:12:13 d6e03d8c777cfa2d35e3b60d8ec3e0187f3e9f99d8e2ee9cac695fd6fcdf1a24"
    );
    assert_eq!(actual.version, "3.53.2");
    assert!(actual.compile_options.contains(&"THREADSAFE=1".to_owned()));
}

#[test]
fn wrapper_only_or_altered_build_never_enables_wal() {
    let mut observed = sqlite::preflight().unwrap();
    observed.source_id = "rusqlite-0.40.2".into();
    assert_eq!(
        sqlite::verify_build(&observed),
        Err(Error("UNVERIFIED_SQLITE_BUILD"))
    );
    let mut observed = sqlite::preflight().unwrap();
    observed
        .compile_options
        .retain(|option| option != "THREADSAFE=1");
    assert_eq!(
        sqlite::verify_build(&observed),
        Err(Error("UNVERIFIED_SQLITE_BUILD"))
    );
}
