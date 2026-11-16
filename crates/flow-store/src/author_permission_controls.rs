//! Generic-route finish/rollback controls. Not the missing mapped live matrix.
use super::*;
use std::cell::RefCell;
use std::time::Instant;

#[path = "authority_bounds_controls.rs"]
pub(super) mod authority_bounds_controls;

#[derive(Clone, Copy)]
enum Fault {
    Work,
    Deadline,
    Observe,
}
thread_local! {
    static ARMED: RefCell<Option<(String, i64, Fault)>> = const { RefCell::new(None) };
    static REACHED: RefCell<bool> = const { RefCell::new(false) };
    static ORIGIN: RefCell<Option<read_operation::CohortOrigin>> = const { RefCell::new(None) };
}

// Called only from the neutral cfg(test) Root-bound Operation entry, not a
// permission constructor. It cannot create admission/worker/permission history.
pub(super) fn at_root_begin(c: &Connection, p: &OperationalProfile, root: &Root) {
    let armed = ARMED.with(|slot| slot.borrow().clone());
    let Some((launch, previous, fault)) = armed else {
        return;
    };
    let state: Option<String> = c
        .query_row(
            "SELECT state FROM launches WHERE launch_id=?1",
            [&launch],
            |row| row.get(0),
        )
        .optional()
        .unwrap();
    if state.as_deref() != Some("PERMITTED") {
        return;
    }
    let cut: i64 = c
        .query_row(
            "SELECT last_sequence FROM workspace_header WHERE singleton=1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        cut,
        previous + 1,
        "must reach the actual provisional transition cut"
    );
    ARMED.with(|slot| slot.borrow_mut().take());
    REACHED.with(|slot| *slot.borrow_mut() = true);
    authority_bounds_controls::mapped_transition(c, &launch, cut);
    println!(
        "AUTHOR_PERMISSION_POST_TRANSITION cut={cut} fault={}",
        match fault {
            Fault::Work => "WORK_LATCH",
            Fault::Deadline => "DEADLINE_LATCH",
            Fault::Observe => "ORIGIN",
        }
    );
    match fault {
        Fault::Work => {
            let remaining = read_operation::remaining_work(c);
            read_operation::step(c, remaining).unwrap();
            assert_eq!(read_operation::step(c, 1).unwrap_err().0, "RESOURCE_LIMIT");
            // on_permission's generic route returns Ok; finish must not hide
            // the already latched refusal with that nominal successful result.
        }
        Fault::Deadline => read_operation::latch_artifact_deadline_for_test(c),
        Fault::Observe => {
            let origin = read_operation::CohortOrigin::capture(c, p, root).unwrap();
            origin.check(c).unwrap();
            ORIGIN.with(|slot| *slot.borrow_mut() = Some(origin));
        }
    }
}

fn logical(c: &Connection) -> Vec<(String, Vec<String>)> {
    let names: Vec<String> = c
        .prepare("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    names
        .into_iter()
        .map(|name| {
            let mut statement = c
                .prepare(&format!(
                    "SELECT * FROM \"{}\" ORDER BY rowid",
                    name.replace('"', "\"\"")
                ))
                .unwrap();
            let n = statement.column_count();
            let rows = statement
                .query_map([], |row| {
                    Ok((0..n)
                        .map(|i| format!("{:?}", row.get_ref(i).unwrap()))
                        .collect::<Vec<_>>()
                        .join("|"))
                })
                .unwrap()
                .map(Result::unwrap)
                .collect();
            (name, rows)
        })
        .collect()
}

fn check(fault: Fault, label: &str) {
    let profile = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/storage-linux.json"),
        true,
    )
    .unwrap();
    let parent = std::path::PathBuf::from(std::env::var("AUTHOR_PERMISSION_FIXTURES").unwrap());
    let path = parent.join(label);
    initialize(
        &path,
        "command:r128:00000000000000000000000000000011",
        &profile,
    )
    .unwrap();
    let mut store = Store::open(&path, &profile).unwrap();
    let launch = store
        .begin_launch(
            "command:r128:00000000000000000000000000000012",
            &object!({"argv":["/bin/true"]}),
        )
        .unwrap();
    // Trusted controller registration via public native writer, no SQL-positive
    // history. This generic descriptor is NOT a spawned mapped Python worker.
    store.register_launch(&launch, &object!({"pid":"123","start_ticks":"456","boot_id":"fixture-boot","containment":"fixture-namespace","channel_id":"fixture-channel"})).unwrap();
    let before = logical(&store.connection);
    let cut = publication::cut(&store.connection).unwrap();
    REACHED.with(|slot| *slot.borrow_mut() = false);
    ARMED.with(|slot| *slot.borrow_mut() = Some((launch.id().to_owned(), cut, fault)));
    let result = store.permit_launch(&launch);
    assert!(
        REACHED.with(|slot| *slot.borrow()),
        "provisional writes gate not reached"
    );
    match fault {
        Fault::Work | Fault::Deadline => {
            let expected = if matches!(fault, Fault::Work) {
                "RESOURCE_LIMIT"
            } else {
                "ARTIFACT_DEADLINE"
            };
            assert_eq!(result.err().unwrap().0, expected);
            assert_eq!(
                logical(&store.connection),
                before,
                "EVERY logical table must roll back"
            );
            assert_eq!(publication::cut(&store.connection).unwrap(), cut);
            // Independent fresh operation/transaction positive; not a reset of
            // the failed meter or revival of any retained task proof.
            let committed = store.permit_launch(&launch).unwrap();
            assert_eq!(committed.launch_id(), launch.id());
        }
        Fault::Observe => {
            assert_eq!(result.unwrap().launch_id(), launch.id());
            let origin = ORIGIN.with(|slot| slot.borrow_mut().take()).unwrap();
            assert!(origin.profile_owner(&store.connection).is_err());
            let later = read_operation::Operation::begin_at_root(
                &store.connection,
                &profile,
                &store.root,
                Instant::now(),
            )
            .unwrap();
            assert!(origin.profile_owner(&store.connection).is_err());
            later.finish(&store.connection, Ok(())).unwrap();
        }
    }
    assert_eq!(
        store
            .connection
            .query_row("SELECT count(*) FROM runtime_workers", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .connection
            .query_row(
                "SELECT count(*) FROM facts WHERE kind='TASK_EXECUTION_PERMITTED'",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
        0
    );
    println!("AUTHOR_PERMISSION_GENERIC_NO_SPAWN_OR_RELEASE label={label}");
}

#[test]
#[ignore = "requires owned AUTHOR_PERMISSION_FIXTURES"]
fn generic_permission_zero_after_provisional_transition_rolls_back_all_tables() {
    check(Fault::Work, "zero");
}
#[test]
#[ignore = "requires owned AUTHOR_PERMISSION_FIXTURES; injected deadline latch, not real clock expiry"]
fn generic_permission_deadline_after_provisional_transition_rolls_back_all_tables() {
    check(Fault::Deadline, "deadline");
}
#[test]
#[ignore = "requires owned AUTHOR_PERMISSION_FIXTURES"]
fn generic_permission_post_transition_origin_finishes_before_commit() {
    check(Fault::Observe, "origin");
}
