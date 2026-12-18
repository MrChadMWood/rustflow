use super::*;
use crate::test_scratch::Scratch;
use flow_model::{identity::blob_digest, preview_submission::PreviewSubmission};

const REPORT: &str = r#"{"version":1,"python":{"implementation":"CPython","version":"3.13.1"},"platform":{"system":"Linux","machine":"x86_64"},"distribution":{"name":"rustflow-local-preview","version":"0.1.0"}}"#;

fn task() -> Invocation {
    let revision = blob_digest(b"environment test graph");
    Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.clone(),
            task: "task".into(),
        },
        definition: revision,
        inputs: blob_digest(b"environment test inputs"),
        output_contract: output_contract(),
        loss_policy: LossPolicy::Hold,
    }
}

fn plan(invocation: &Invocation) -> [PreviewSubmission<'_>; 1] {
    [PreviewSubmission {
        invocation,
        predecessors: &[],
        retry: Some(RetryPolicy::fixed(100)),
    }]
}

#[test]
fn parses_exact_objects_and_bounded_tokens() {
    let parsed = PreviewEnvironment::parse(REPORT).unwrap();
    assert_eq!(serde_json::to_string(&parsed).unwrap(), REPORT);
    for version in [
        "unknown",
        "1!0.1.0rc1.post2.dev3+local.4",
        "1a0.dev1",
        &"1".repeat(128),
    ] {
        PreviewEnvironment::parse(&REPORT.replace("0.1.0", version)).unwrap();
    }
    PreviewEnvironment::parse(&REPORT.replace("3.13.1", "3.15.0a1+")).unwrap();
    assert!(PreviewEnvironment::parse(r#"[1,{"implementation":"CPython","version":"3.13.1"},{"system":"Linux","machine":"x86_64"},{"name":"rustflow-local-preview","version":"0.1.0"}]"#).is_err());
    for (original, invalid) in [
        (r#""version":1"#, r#""version":2"#),
        (r#""version":1"#, r#""version":1,"version":1"#),
        (r#""version":1"#, r#""version":1,"extra":1"#),
        (
            r#"{"implementation":"CPython","version":"3.13.1"}"#,
            r#"["CPython","3.13.1"]"#,
        ),
        (r#""system":"Linux","#, ""),
        ("CPython", r#"CPython","implementation":"CPython"#),
        ("CPython", "/opt/python"),
        ("Linux", r#"Line\nBreak"#),
        ("Linux", r#"C:\\Python"#),
        ("x86_64", "x86 64"),
        ("x86_64", ".."),
        ("x86_64", "α"),
        ("x86_64", ""),
        ("x86_64", &"a".repeat(129)),
        ("3.13.1", &"2".repeat(129)),
        ("0.1.0", &"1".repeat(129)),
        ("0.1.0", "1.0+Some"),
        ("0.1.0", "1.0rc"),
        ("rustflow-local-preview", "third-party"),
    ] {
        assert!(
            original != invalid && REPORT.contains(original),
            "{original}"
        );
        assert!(
            matches!(
                PreviewEnvironment::parse(&REPORT.replace(original, invalid)),
                Err(CommandError::Rejected(Rejection::Invalid))
            ),
            "{invalid}"
        );
    }
}

#[test]
fn report_insert_failure_rolls_back_plan_and_exact_resume_keeps_original() {
    let scratch = Scratch::new("preview-env-transaction");
    let path = scratch.path().join("store.db");
    let mut writer = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    let one = PreviewEnvironment::parse(REPORT).unwrap();
    let two = PreviewEnvironment::parse(&REPORT.replace("0.1.0", "0.2.0")).unwrap();
    let invocation = task();
    let tasks = plan(&invocation);
    writer
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER abort_report AFTER INSERT ON main.preview_environment
         WHEN EXISTS (SELECT 1 FROM invocation)
         BEGIN SELECT RAISE(ABORT, 'report insert deliberately aborted'); END;",
        )
        .unwrap();
    assert!(matches!(
        writer.submit_local_preview_plan_with_environment(&tasks, &one),
        Err(CommandError::Sqlite(rusqlite::Error::SqliteFailure(_, Some(message))))
            if message == "report insert deliberately aborted"
    ));
    assert_eq!(reader.ready(None, READY_PAGE).unwrap().scanned, 0);
    assert_eq!(reader.local_preview_environment().unwrap(), None);
    writer
        .conn
        .execute_batch("DROP TRIGGER abort_report")
        .unwrap();
    writer
        .submit_local_preview_plan_with_environment(&tasks, &one)
        .unwrap();
    assert_eq!(
        reader.ready(None, READY_PAGE).unwrap().ready,
        std::slice::from_ref(&invocation.id)
    );
    let worker = writer.register_worker("first").unwrap();
    let first = writer
        .claim(&invocation.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert!(writer.record_preview_retry(&first.fence).unwrap());
    let resumed = SqliteTaskStore::open_read_only(&path).unwrap();
    resumed.verify_local_preview_plan(&tasks).unwrap();
    assert!(matches!(
        writer.submit_local_preview_plan_with_environment(&tasks, &two),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(resumed.local_preview_environment().unwrap(), Some(one));
}

#[test]
fn inactive_copy_and_activation_keep_original_report() {
    let scratch = Scratch::new("preview-env-restore");
    let source = scratch.path().join("source.db");
    let copy = scratch.path().join("copy.db");
    let report = PreviewEnvironment::parse(REPORT).unwrap();
    let mut writer = SqliteTaskStore::initialize(&source, NAMESPACE).unwrap();
    let invocation = task();
    writer
        .submit_local_preview_plan_with_environment(&plan(&invocation), &report)
        .unwrap();
    let old = writer.deployment().incarnation.clone();
    writer.deactivate_local_preview(&old).unwrap();
    SqliteTaskStore::copy_local_preview(&source, &copy, &old, None).unwrap();
    let mut restored = SqliteTaskStore::open(&copy).unwrap();
    assert_eq!(
        restored.local_preview_environment().unwrap().as_ref(),
        Some(&report)
    );
    assert_ne!(
        restored
            .activate_local_preview_restore(&old, None)
            .unwrap()
            .incarnation,
        old
    );
    let reopened = SqliteTaskStore::open_read_only(&copy).unwrap();
    reopened
        .verify_local_preview_plan(&plan(&invocation))
        .unwrap();
    assert_eq!(reopened.local_preview_environment().unwrap(), Some(report));
}

#[test]
fn refuses_malformed_or_out_of_route_reports_without_affecting_resume_pins() {
    let scratch = Scratch::new("preview-env-corruption");
    for (i, corruption) in [
        "UPDATE preview_environment SET report = json_set(report, '$.version', 2)",
        "UPDATE preview_environment SET task_count = 2",
        "UPDATE deployment SET preview_rerun_digest = '00000000000000000000000000000000000000000000000000000000000000000000000'",
        "INSERT INTO preview_rerun_link VALUES (1, X'00')",
        "INSERT INTO placement_policy VALUES (1, X'00')",
        "PRAGMA ignore_check_constraints = ON;
         UPDATE invocation SET retry_safe = 1;
         PRAGMA ignore_check_constraints = OFF",
    ].into_iter().enumerate() {
        let source = scratch.path().join(format!("source-{i}.db"));
        let copy = scratch.path().join(format!("copy-{i}.db"));
        let mut store = SqliteTaskStore::initialize(&source, NAMESPACE).unwrap();
        let invocation = task();
        let tasks = plan(&invocation);
        store.submit_local_preview_plan(&tasks).unwrap();
        assert_eq!(store.local_preview_environment().unwrap(), None);
        store.conn.execute(
            "INSERT INTO preview_environment VALUES (1, ?1, 1, ?2)",
            params![invocation.id.revision, REPORT],
        ).unwrap();
        store.conn.execute_batch(corruption).unwrap();
        assert!(matches!(store.local_preview_environment(), Err(CommandError::Format)), "{corruption}");
        if i == 0 {
            store.verify_local_preview_plan(&tasks).unwrap();
        }
        store.deactivate().unwrap();
        assert!(SqliteTaskStore::restore_inactive(&source, &copy).is_err());
        assert!(!copy.exists());
    }
}
