use super::*;

#[test]
#[ignore = "requires a fresh private-mode cut107 INDEPENDENT_NATIVE2_FIXTURE copy"]
fn raw_complete_producer_hint_prepares_rows_and_rejects_wrong_identity_and_stale_origin() {
    let p = flow_model::profile::parse(
        &std::fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let root = Root::open(
        std::path::Path::new(&std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap()),
        false,
    )
    .unwrap();
    let c = Connection::open(root.sqlite_path().unwrap()).unwrap();
    let bytes: Vec<u8> = c.query_row(
        "SELECT canonical_body FROM records WHERE domain='discovery' ORDER BY created_sequence LIMIT 1",
        [], |row| row.get(0),
    ).unwrap();
    let discovery = json::parse(&bytes, p.limits).unwrap();
    let producer = &discovery["producer"];
    let id = producer["command_id"].as_str().unwrap();
    let output = producer["output_name"].as_str().unwrap();
    let names = discovery["input_names"]
        .as_array()
        .unwrap()
        .iter()
        .map(|name| name.as_str().unwrap().to_owned())
        .collect::<Vec<_>>();
    let (workflow, sequence): (String, i64) = c.query_row(
        "SELECT json_extract(CAST(body AS TEXT),'$.command.arguments.workflow_id'),committed_sequence FROM task_completions WHERE command_id=?1",
        [id], |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap();
    let cut = publication::cut(&c).unwrap();
    let operation =
        read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now()).unwrap();
    let (profile, origin) = read_operation::generation_source(&c, &p).unwrap();
    let origin = std::sync::Arc::new(origin);
    let data = read_data_for_history(&c, &profile, id, &workflow, cut, sequence)
        .unwrap()
        .unwrap();
    let complete_bytes: Vec<u8> = c
        .query_row(
            "SELECT body FROM task_completions WHERE command_id=?1",
            [id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        data.field_read()
            .unwrap()
            .canonical_bytes(p.limits)
            .unwrap()
            .as_ref(),
        complete_bytes
    );
    let context = expansion_discovery::DiscoveryContext {
        connection: &c,
        profile: &profile,
        root: &root,
    };
    let prepare = |command, origin| {
        context.prepare_from_receipt(
            command,
            output,
            &names,
            origin,
            workflows::TaskReceipt::Physical(data.clone()),
        )
    };
    let prepared = prepare(id, origin.clone()).unwrap();
    assert_eq!(prepared.producer(), producer);
    assert!(!data.is_hydrated());
    assert_eq!(
        prepare("wrong-command", origin.clone()).err(),
        Some(Error("CORRUPT_STORE"))
    );
    c.execute_batch("SAVEPOINT stale_raw_hint; UPDATE workspace_header SET last_sequence=last_sequence WHERE singleton=1").unwrap();
    assert_eq!(prepare(id, origin).err(), Some(Error("CORRUPT_STORE")));
    c.execute_batch("ROLLBACK TO stale_raw_hint; RELEASE stale_raw_hint")
        .unwrap();
    assert!(!data.is_hydrated());
    operation.finish(&c, Ok(())).unwrap();
}

#[test]
fn raw_completion_data_requires_the_actual_validated_immutable_backing() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/builder-linux-dx008.json"),
        true,
    )
    .unwrap();
    let c = Connection::open_in_memory().unwrap();
    let operation = read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
    // DATA constructor control only, not a fabricated native completion proof.
    let mut body = serde_json::Map::new();
    for field in FIELDS {
        body.insert((*field).to_owned(), Value::Null);
    }
    body.insert("committed_sequence".to_owned(), object!("7"));
    let body = Value::Object(body);
    let bytes = std::sync::Arc::new(canonical(&body, &p).unwrap());
    let data = {
        let candidate = StructuralRoot::inspect(&bytes, p.limits)
            .unwrap()
            .close()
            .unwrap()
            .canonical()
            .unwrap();
        assert_eq!(
            candidate
                .retain_backing(&c, std::sync::Arc::new((**bytes).to_vec()))
                .unwrap_err()
                .0,
            "CORRUPT_STORE"
        );
        candidate.retain_backing(&c, bytes.clone()).unwrap()
    };
    assert!(!data.is_hydrated());
    assert_eq!(data.sequence(), 7);
    assert!(data.view().equals_value(&body).unwrap());
    assert!(data.retained_bytes().unwrap() > bytes.capacity());
    drop(bytes);
    let first = data.shared_read_value(&c).unwrap();
    let second = data.clone().shared_read_value(&c).unwrap();
    assert_eq!(*first, body);
    assert!(std::sync::Arc::ptr_eq(
        &first.shared_value(),
        &second.shared_value()
    ));
    assert!(data.is_hydrated());
    operation.finish(&c, Ok(())).unwrap();
}

#[test]
#[ignore = "requires a fresh private-mode cut107 INDEPENDENT_NATIVE2_FIXTURE copy"]
fn raw_history_completion_keeps_fresh_native_reads_after_retention() {
    let p = flow_model::profile::parse(
        &std::fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let root = Root::open(
        std::path::Path::new(&std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap()),
        false,
    )
    .unwrap();
    let c = Connection::open(root.sqlite_path().unwrap()).unwrap();
    let (id, sequence): (String, i64) = c.query_row(
        "SELECT command_id,committed_sequence FROM task_completions ORDER BY committed_sequence LIMIT 1",
        [], |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap();
    let workflow: String = c
        .query_row(
            "SELECT command_id FROM workflows ORDER BY intended_sequence LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let cut = publication::cut(&c).unwrap();
    let operation =
        read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now()).unwrap();
    let (profile, _) = read_operation::generation_source(&c, &p).unwrap();
    let data = read_data_for_history(&c, &profile, &id, &workflow, cut, sequence)
        .unwrap()
        .unwrap();
    assert!(
        !data.is_hydrated(),
        "native validation must return raw backing"
    );
    assert_eq!(data.sequence(), sequence);
    let bytes: Vec<u8> = c
        .query_row(
            "SELECT body FROM task_completions WHERE command_id=?1",
            [&id],
            |row| row.get(0),
        )
        .unwrap();
    assert!(
        data.view()
            .equals_value(&json::parse(&bytes, p.limits).unwrap())
            .unwrap()
    );
    let shared = data.clone();
    assert_eq!(shared.backing_identity(), data.backing_identity());
    c.execute_batch("SAVEPOINT raw_history_control").unwrap();
    c.execute(
        "UPDATE task_completions SET body_digest=?1 WHERE command_id=?2",
        params![format!("sha256:{}", "0".repeat(64)), &id],
    )
    .unwrap();
    assert_eq!(
        read_data_for_history(&c, &profile, &id, &workflow, cut, sequence)
            .unwrap_err()
            .0,
        "CORRUPT_STORE"
    );
    assert!(
        !data.is_hydrated(),
        "a new proof must not consume retained data as authority"
    );
    c.execute_batch("ROLLBACK TO raw_history_control; RELEASE raw_history_control")
        .unwrap();
    let fresh = read_data_for_history(&c, &profile, &id, &workflow, cut, sequence)
        .unwrap()
        .unwrap();
    assert!(!fresh.is_hydrated());
    assert_ne!(fresh.backing_identity(), data.backing_identity());
    assert_eq!(fresh.value(&c).unwrap(), data.value(&c).unwrap());
    operation.finish(&c, Ok(())).unwrap();
}
