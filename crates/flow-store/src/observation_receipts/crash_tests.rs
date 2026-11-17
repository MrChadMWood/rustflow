//! Test-binary-only native writer controls. No environment seam is compiled into
//! the CLI or library used by production consumers.
use super::*;
use std::cell::RefCell;
use std::collections::BTreeMap;

type Tables = BTreeMap<String, Vec<Vec<rusqlite::types::Value>>>;

#[test]
fn source_and_sql_use_the_same_nonrenewing_operation() {
    let profile = flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/builder-linux-dx008.json"),
        true,
    )
    .unwrap();
    let connection = Connection::open_in_memory().unwrap();
    let operation =
        read_operation::Operation::begin(&connection, &profile, std::time::Instant::now()).unwrap();
    let mut source = Budget::with_shared_work(
        &profile,
        read_operation::scratch_meter(&connection).unwrap(),
    )
    .unwrap();
    let before = read_operation::remaining_work(&connection);
    source.bytes(65, 1).unwrap();
    assert_eq!(before - read_operation::remaining_work(&connection), 128);
    connection.query_row("SELECT 1", [], |_| Ok(())).unwrap();
    assert!(read_operation::remaining_work(&connection) < before - 128);
    let remaining = read_operation::remaining_work(&connection);
    read_operation::step(&connection, remaining - 63).unwrap();
    let nested =
        read_operation::Operation::begin(&connection, &profile, std::time::Instant::now()).unwrap();
    assert_eq!(source.work(1).unwrap_err().0, "RESOURCE_LIMIT");
    assert_eq!(
        nested.finish(&connection, Ok(())).unwrap_err().0,
        "RESOURCE_LIMIT"
    );
    assert_eq!(
        operation.finish(&connection, Ok(())).unwrap_err().0,
        "RESOURCE_LIMIT"
    );
}

struct Control {
    phase: String,
    marker: std::path::PathBuf,
    before: Option<Tables>,
}

thread_local! {
    static CONTROL: RefCell<Option<Control>> = const { RefCell::new(None) };
}

fn tables(connection: &Connection) -> Tables {
    let mut names = connection
        .prepare("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")
        .unwrap();
    let names: Vec<String> = names
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    names
        .into_iter()
        .map(|name| {
            let quoted = name.replace('"', "\"\"");
            let mut query = connection
                .prepare(&format!("SELECT * FROM \"{quoted}\" ORDER BY rowid"))
                .unwrap();
            let columns = query.column_count();
            let rows = query
                .query_map([], |row| (0..columns).map(|index| row.get(index)).collect())
                .unwrap()
                .map(Result::unwrap)
                .collect();
            (name, rows)
        })
        .collect()
}

pub(super) fn before_receipt(connection: &Connection) {
    CONTROL.with_borrow_mut(|control| {
        if let Some(control) = control.as_mut() {
            if control.phase == "rollback" {
                control.before = Some(tables(connection));
            }
        }
    });
}

pub(super) fn boundary(phase: &str) -> Result<(), Error> {
    CONTROL.with_borrow(|control| {
        let Some(control) = control else {
            return Ok(());
        };
        if control.phase == "rollback" && phase == "precommit" {
            return Err(Error("OBSERVATION_TEST_ROLLBACK"));
        }
        if control.phase == phase {
            let file = std::fs::File::create(&control.marker).unwrap();
            file.sync_all().unwrap();
            // The acceptance controller waits for this exact boundary and sends
            // SIGKILL. This process cannot acknowledge or advance past the seam.
            loop {
                std::thread::sleep(std::time::Duration::from_secs(60));
            }
        }
        Ok(())
    })
}

#[test]
#[ignore = "invoked only by the owned native observation crash acceptance controller"]
fn observation_crash_child() {
    let input = std::env::var("OBSERVATION_CHILD_INPUT").unwrap();
    let input: Value = serde_json::from_slice(&std::fs::read(input).unwrap()).unwrap();
    let profile = flow_model::profile::parse(
        &std::fs::read(input["profile"].as_str().unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let mut store = Store::open(Path::new(input["workspace"].as_str().unwrap()), &profile).unwrap();
    CONTROL.with_borrow_mut(|control| {
        *control = Some(Control {
            phase: input["phase"].as_str().unwrap().to_owned(),
            marker: input["marker"].as_str().unwrap().into(),
            before: None,
        })
    });
    let result = store.observation_invocation(|store, budget| {
        let registration = Registration::parse(&input["registration"], profile.limits)?;
        let list_bytes = canonical(&input["data"]["list"], &profile)?;
        let list = model::CompletedList::parse(&list_bytes, &registration, budget)?;
        let raw = std::fs::read(input["raw"].as_str().unwrap()).unwrap();
        store.observation_ingest(
            input["intent"].as_str().unwrap(),
            input["data"].clone(),
            &raw,
            &list,
            budget,
            || Ok(()),
        )
    });
    if input["phase"] == "rollback" {
        assert_eq!(result.unwrap_err().0, "OBSERVATION_TEST_ROLLBACK");
        let expected =
            CONTROL.with_borrow_mut(|control| control.as_mut().unwrap().before.take().unwrap());
        assert_eq!(
            tables(&store.connection),
            expected,
            "every table must roll back, including projections and sequence counters"
        );
    } else {
        result.unwrap();
    }
    if input["phase"] == "retention" {
        let path = Path::new(input["workspace"].as_str().unwrap());
        let digest = input["data"]["blob_digest"].as_str().unwrap();
        let snapshot = Snapshot::open(path, &profile).unwrap();
        let preview = snapshot.deletion_preview(digest).unwrap();
        assert!(
            preview
                .protected_by
                .iter()
                .any(|reason| reason == "RETAINED_OBSERVATION")
        );
        drop(snapshot);
        // Inject an authenticated pending-deletion recovery state through the
        // existing fenced native fact writer, not SQL tampering. Ordinary deletion
        // of the protected root is not authorized by this test-only setup.
        let mut blob = retention_state::blob(
            &store.connection,
            &profile,
            digest,
            publication::cut(&store.connection).unwrap(),
        )
        .unwrap()
        .unwrap();
        blob.availability = retention_state::BlobAvailability::Deleting;
        blob.deletion = Some(identity::blob_digest(b"observation-test-pending-deletion"));
        retention_state::append(
            &store.connection,
            &store.root,
            &profile,
            &store.stamp,
            retention_state::BLOB,
            digest,
            &serde_json::to_value(blob).unwrap(),
        )
        .unwrap();
        drop(store);
        let snapshot = Snapshot::open(path, &profile).unwrap();
        let inspected = snapshot.observation_inspect(None).unwrap();
        assert_eq!(inspected["receipts"][0]["replay_capability"], "UNAVAILABLE");
        assert!(inspected["receipts"][0]["raw_event_utf8"].is_null());
        assert!(path.join(artifacts::object_name(digest).unwrap()).exists());
    }
}
