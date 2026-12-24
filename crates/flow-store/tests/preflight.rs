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

fn with_options(edit: impl FnOnce(&mut Vec<String>)) -> Result<(), Error> {
    let mut observed = sqlite::preflight().unwrap();
    edit(&mut observed.compile_options);
    sqlite::verify_build(&observed)
}

#[test]
fn the_c_compiler_is_provenance_and_any_toolchain_building_the_pin_is_admitted() {
    let actual = sqlite::preflight().unwrap();
    let compilers: Vec<_> = actual
        .compile_options
        .iter()
        .filter(|option| option.starts_with("COMPILER="))
        .collect();
    assert_eq!(compilers.len(), 1, "{:?}", actual.compile_options);
    let reported = actual.as_json();
    assert_eq!(
        reported["sqlite_provenance_options"],
        serde_json::json!(compilers)
    );
    assert!(
        !reported["sqlite_compile_options"]
            .as_array()
            .unwrap()
            .iter()
            .any(|option| option.as_str().unwrap().starts_with("COMPILER="))
    );
    // The developer build (host gcc) and the wheel build (zig's clang) report
    // different compilers for the same pinned source and functional options.
    for compiler in [
        "COMPILER=gcc-15.3.0",
        "COMPILER=clang-22.1.8",
        "COMPILER=gcc-12.2.0",
    ] {
        assert_eq!(
            with_options(|options| {
                for option in options
                    .iter_mut()
                    .filter(|option| option.starts_with("COMPILER="))
                {
                    *option = compiler.to_owned();
                }
            }),
            Ok(())
        );
    }
}

#[test]
fn a_missing_duplicated_or_empty_compiler_record_is_refused() {
    let refused = Err(Error("UNVERIFIED_SQLITE_BUILD"));
    assert_eq!(
        with_options(|options| options.retain(|option| !option.starts_with("COMPILER="))),
        refused
    );
    assert_eq!(
        with_options(|options| options.push("COMPILER=clang-22.1.8".into())),
        refused
    );
    for empty in ["COMPILER=", "COMPILER"] {
        assert_eq!(
            with_options(|options| {
                for option in options
                    .iter_mut()
                    .filter(|option| option.starts_with("COMPILER="))
                {
                    *option = empty.to_owned();
                }
            }),
            refused
        );
    }
}

#[test]
fn any_other_version_source_or_functional_option_difference_is_refused() {
    let refused = Err(Error("UNVERIFIED_SQLITE_BUILD"));
    let mut observed = sqlite::preflight().unwrap();
    observed.version = "3.53.3".into();
    assert_eq!(sqlite::verify_build(&observed), refused);
    // A changed value, an added option, a dropped option and a reordering.
    assert_eq!(
        with_options(|options| {
            for option in options
                .iter_mut()
                .filter(|option| *option == "THREADSAFE=1")
            {
                *option = "THREADSAFE=2".into();
            }
        }),
        refused
    );
    assert_eq!(
        with_options(|options| options.push("ENABLE_JSON1".into())),
        refused
    );
    assert_eq!(
        with_options(|options| options.retain(|option| option != "ENABLE_STAT4")),
        refused
    );
    assert_eq!(
        with_options(|options| options.reverse()),
        Err(Error("UNVERIFIED_SQLITE_BUILD"))
    );
}
