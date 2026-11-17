//! Atomic observer ownership over a real lost-reply retained task fixture.
use super::*;

#[test]
#[ignore = "requires tests/fake_service/test_observer_atomicity.py native fixture"]
fn scoped_observer_acquisition_atomicity() {
    scoped_observer_atomicity("UNCERTAIN");
}

#[test]
#[ignore = "requires fresh native already-UNKNOWN observation fixture"]
fn scoped_observer_acquisition_atomicity_after_unknown() {
    scoped_observer_atomicity("UNKNOWN");
}

fn scoped_observer_atomicity(expected_certainty: &str) {
    let path = std::path::PathBuf::from(std::env::var_os("RUSTFLOW_EFFECT_FIXTURE").unwrap());
    let p = flow_model::profile::parse(
        &std::fs::read(std::env::var_os("RUSTFLOW_EFFECT_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let command = std::env::var("RUSTFLOW_EFFECT_COMMAND").unwrap();
    let root = Root::open(&path, false).unwrap();
    let owner = Owner::acquire(&root, false).unwrap();
    let _guard = ContentGuard::shared(&root, false).unwrap();
    let mut c = sqlite::connect(&root.sqlite_path().unwrap(), &p, true, false).unwrap();
    sqlite::validate_schema(&c).unwrap();
    let before = task_proposals::controls::image(&c);
    let prior = stamp(&c).unwrap();
    let cut = publication::cut(&c).unwrap();
    assert_eq!(
        read(&c, &p, &command, cut).unwrap().unwrap()["certainty"],
        expected_certainty
    );
    let call = |c: &mut Connection| {
        let op = read_operation::Operation::begin_at_root(c, &p, &root, std::time::Instant::now())
            .unwrap();
        let view = read(c, &p, &command, publication::cut(c).unwrap())
            .unwrap()
            .unwrap();
        let result = acquire_observer(&root, &owner, c, &p, &view);
        op.finish(c, result)
    };
    if let Ok(stage) = std::env::var("RUSTFLOW_OBSERVER_CRASH") {
        let marker = path
            .parent()
            .unwrap()
            .join(format!("observer-crash-{stage}"));
        c.update_hook(Some(
            move |action: rusqlite::hooks::Action, _db: &str, table: &str, row: i64| {
                let reached = action == rusqlite::hooks::Action::SQLITE_INSERT
                    && match stage.as_str() {
                        "owner" => table == "facts" && row == cut + 1,
                        "role" => table == "facts" && row == cut + 2,
                        "projection" => table == "read_projection_versions",
                        _ => false,
                    };
                if reached {
                    std::fs::write(&marker, stage.as_bytes()).unwrap();
                    std::process::exit(87);
                }
            },
        ))
        .unwrap();
        let result = call(&mut c);
        panic!("observer crash gate not reached: {result:?}");
    }
    for (stage, sql) in [
        (
            "owner",
            "CREATE TEMP TRIGGER observer_fault AFTER INSERT ON main.facts WHEN NEW.kind='OWNER_ACQUIRED' BEGIN SELECT RAISE(ABORT,'owner reached'); END;",
        ),
        (
            "role",
            "CREATE TEMP TRIGGER observer_fault AFTER INSERT ON main.facts WHEN NEW.kind='EXTERNAL_EFFECT_RECONCILIATION_OWNER_V1' BEGIN SELECT RAISE(ABORT,'role reached'); END;",
        ),
        (
            "projection",
            "CREATE TEMP TRIGGER observer_fault AFTER INSERT ON main.read_projection_versions WHEN NEW.entity_key='workspace' BEGIN SELECT RAISE(ABORT,'projection reached'); END;",
        ),
        (
            "commit",
            "CREATE TEMP TABLE observer_parent(id INTEGER PRIMARY KEY); CREATE TEMP TABLE observer_child(id INTEGER REFERENCES observer_parent(id) DEFERRABLE INITIALLY DEFERRED); CREATE TEMP TRIGGER observer_fault AFTER UPDATE ON main.workspace_header BEGIN INSERT INTO observer_child VALUES(1); END;",
        ),
    ] {
        c.execute_batch(sql).unwrap();
        assert_eq!(call(&mut c), Err(Error("STORAGE_IO")), "{stage}");
        assert!(c.is_autocommit());
        assert_eq!(task_proposals::controls::image(&c), before, "{stage}");
        c.execute_batch("DROP TRIGGER observer_fault").unwrap();
        if stage == "commit" {
            c.execute_batch("DROP TABLE observer_child; DROP TABLE observer_parent")
                .unwrap();
        }
        println!("observer {stage}: reached STORAGE_IO; all main tables equal");
    }
    let acquired = call(&mut c).unwrap();
    assert_eq!(acquired.generation, prior.generation + 1);
    assert_eq!(publication::cut(&c).unwrap(), cut + 2);
    assert_eq!(
        file_outputs::read_fact(&c, &p, cut + 2, OWNER_KIND, &command).unwrap()["owner_generation"],
        acquired.generation.to_string()
    );
    let op =
        read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now()).unwrap();
    let view = read(&c, &p, &command, cut + 2).unwrap().unwrap();
    assert_eq!(view["certainty"], expected_certainty);
    op.finish(&c, Ok(())).unwrap();
}
