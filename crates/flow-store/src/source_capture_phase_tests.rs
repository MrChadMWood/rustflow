//! Shared context-registration rollback after retained source installation.
use super::*;

#[test]
fn source_registration_late_sql_failure_preserves_installed_bytes_and_intent() {
    let profile = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .canonicalize()
        .unwrap()
        .join(format!("source-phase-{}", event_id("command").unwrap()));
    initialize(
        &path,
        "command:r128:00000000000000000000000000000001",
        &profile,
    )
    .unwrap();
    {
        let mut store = Store::open(&path, &profile).unwrap();
        let owner = store.stamp();
        let policy = flow_model::capture_policy::record(&profile).unwrap();
        store
            .register_source_capture_policy(
                &owner,
                "command:r128:00000000000000000000000000000002",
                &policy,
            )
            .unwrap();
        let original = b"raise RuntimeError('source capture never executes code')\n";
        let make_capture = || {
            flow_model::source::CapturedSource::capture(
                original,
                "python",
                policy["record_id"].as_str().unwrap(),
                profile.limits,
                source_capture_budget(&profile).unwrap(),
            )
            .unwrap()
        };
        let capture = make_capture();
        let file = path.join(filename(capture.record()).unwrap());
        let intent = "command:r128:00000000000000000000000000000003";
        let snapshot = |c: &Connection| {
            [
                "records",
                "facts",
                "intents",
                "read_projection_versions",
                "workspace_header",
                "source_capture_intents",
            ]
            .map(|table| {
                let mut statement = c
                    .prepare(&format!("SELECT * FROM {table} ORDER BY rowid"))
                    .unwrap();
                let columns = statement.column_count();
                statement
                    .query_map([], |row| {
                        (0..columns)
                            .map(|index| row.get::<_, rusqlite::types::Value>(index))
                            .collect::<Result<Vec<_>, _>>()
                    })
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap()
            })
        };
        let reached = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let signal = reached.clone();
        store
            .connection
            .update_hook(Some(
                move |action: rusqlite::hooks::Action, _: &str, table: &str, _: i64| {
                    if action == rusqlite::hooks::Action::SQLITE_INSERT && table == "intents" {
                        signal.store(true, std::sync::atomic::Ordering::SeqCst);
                    }
                },
            ))
            .unwrap();
        store.connection.execute_batch("CREATE TEMP TRIGGER source_registration_abort BEFORE UPDATE ON workspace_header WHEN NEW.record_count>OLD.record_count AND EXISTS(SELECT 1 FROM records WHERE domain='source_snapshot') BEGIN SELECT RAISE(ABORT,'injected source registration after record fact receipt writes'); END;").unwrap();
        let mut prepared = store
            .prepare_source_capture(&owner, intent, capture)
            .unwrap();
        prepared.install().unwrap();
        assert_eq!(std::fs::read(&file).unwrap(), original);
        let before = snapshot(&prepared.store.connection);
        assert_eq!(prepared.commit().unwrap_err(), Error("STORAGE_IO"));
        assert!(reached.load(std::sync::atomic::Ordering::SeqCst));
        assert_eq!(snapshot(&store.connection), before);
        store
            .connection
            .update_hook(None::<fn(rusqlite::hooks::Action, &str, &str, i64)>)
            .unwrap();
        assert_eq!(std::fs::read(&file).unwrap(), original);
        assert_eq!(
            store
                .connection
                .query_row(
                    "SELECT count(*) FROM records WHERE domain='source_snapshot'",
                    [],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
            0
        );
        assert_eq!(
            store
                .connection
                .query_row(
                    "SELECT count(*) FROM intents WHERE operation='register_source_snapshot'",
                    [],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
            0
        );
        assert_eq!(
            store
                .connection
                .query_row(
                    "SELECT count(*) FROM facts WHERE kind='SOURCE_SNAPSHOT_REGISTERED'",
                    [],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
            0
        );
        assert_eq!(
            store
                .connection
                .query_row("SELECT count(*) FROM source_capture_intents", [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            1
        );
        let (head,intended):(i64,i64)=store.connection.query_row("SELECT w.last_sequence,s.committed_sequence FROM workspace_header w,source_capture_intents s",[],|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
        assert_eq!(head, intended);
        store
            .connection
            .execute_batch("DROP TRIGGER source_registration_abort;")
            .unwrap();
        let mut recovered = store
            .prepare_source_capture(&owner, intent, make_capture())
            .unwrap();
        recovered.install().unwrap();
        let receipt = recovered.commit().unwrap();
        assert_eq!(
            receipt["record"]["payload"]["original_digest"],
            identity::blob_digest(original)
        );
        assert_eq!(
            store
                .connection
                .query_row(
                    "SELECT count(*) FROM facts WHERE kind='SOURCE_CAPTURE_INTENDED'",
                    [],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
            1
        );
        assert_eq!(
            store
                .connection
                .query_row(
                    "SELECT count(*) FROM facts WHERE kind='SOURCE_SNAPSHOT_REGISTERED'",
                    [],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
            1
        );
    }
    std::fs::remove_dir_all(path).unwrap();
}
