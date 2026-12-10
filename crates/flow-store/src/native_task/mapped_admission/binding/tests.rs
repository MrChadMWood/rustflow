use super::*;
use crate::test_scratch::Scratch;
use serde_json::json;
use std::{path::PathBuf, sync::Barrier};

const RESOURCE: &str = "fixture-business-sink";

pub(super) fn origin() -> Vec<u8> {
    let path = PathBuf::from(std::env::var_os("RF_MAPPED_ORIGIN_CHECKED_INPUT").unwrap());
    std::fs::read(path).unwrap()
}

pub(super) fn key(s: &str) -> StableKey {
    StableKey::new(s).unwrap()
}

fn conflict<T: std::fmt::Debug>(result: Result<T>) {
    assert!(
        matches!(result, Err(CommandError::Rejected(Rejection::Conflict))),
        "{result:?}"
    );
}

pub(super) fn fixture(name: &str) -> (Scratch, PathBuf, SqliteTaskStore) {
    let scratch = Scratch::new(name);
    let path = scratch.path().join("native.sqlite");
    let store = SqliteTaskStore::initialize(&path, local_preview::NAMESPACE).unwrap();
    (scratch, path, store)
}

pub(super) fn scoped_writer(store: &mut SqliteTaskStore, resource: &str) -> Invocation {
    let invocation = Invocation {
        id: InvocationId {
            run: resource.into(),
            revision: "v1".into(),
            task: "writer".into(),
        },
        definition: blob_digest(b"ordinary writer"),
        inputs: blob_digest(b"ordinary input"),
        output_contract: blob_digest(b"ordinary output"),
        loss_policy: LossPolicy::Hold,
    };
    let writes = WriteSet::new(
        key(local_preview::NAMESPACE),
        &[WriteScope::Resource(key(resource))],
    )
    .unwrap();
    store.submit_scoped(&invocation, &writes).unwrap();
    invocation
}

fn assert_rolled_back(store: &SqliteTaskStore, id: &InvocationId, operation: &StableKey) {
    assert!(read_invocation(&store.conn, id).unwrap().is_none());
    assert!(write_scope::matches_declaration(&store.conn, id, None).unwrap());
    assert!(
        !store
            .conn
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM mapped_admission WHERE operation = ?1 OR run = ?2)",
                params![operation.as_str(), id.run],
                |r| r.get::<_, bool>(0),
            )
            .unwrap()
    );
}

#[test]
fn mapped_format_requires_exact_version_and_schema() {
    let (_scratch, path, store) = fixture("mapped-format");
    let version = || {
        store
            .conn
            .pragma_query_value(None, "user_version", |r| r.get::<_, i32>(0))
            .unwrap()
    };
    assert_eq!(version(), FORMAT_VERSION);
    for other in [70, 72, 73, 74, 75, 78]
        .into_iter()
        .filter(|v| *v != FORMAT_VERSION)
    {
        store
            .conn
            .pragma_update(None, "user_version", other)
            .unwrap();
        assert!(matches!(
            SqliteTaskStore::open(&path),
            Err(CommandError::Format)
        ));
        assert!(matches!(
            SqliteTaskStore::open_read_only(&path),
            Err(CommandError::Format)
        ));
        assert_eq!(version(), other);
    }
    store
        .conn
        .pragma_update(None, "user_version", FORMAT_VERSION)
        .unwrap();
    assert!(SqliteTaskStore::open_read_only(&path).is_ok());
    let trigger = if cfg!(feature = "sqlite-mapped-claim-candidate") {
        "mapped_attempt_first"
    } else {
        "mapped_attempt_refused"
    };
    store
        .conn
        .execute_batch(&format!("DROP TRIGGER {trigger}"))
        .unwrap();
    assert!(matches!(
        SqliteTaskStore::open(&path),
        Err(CommandError::Format)
    ));
}

#[test]
#[ignore = "requires the exact checked sparse producer and native loader fixture"]
fn mapped_exact_replay_is_guarded_across_reopen_and_existing_overlap() {
    let input = origin();
    assert!((8193..LIMITS.bytes).contains(&input.len()));
    let checked = CheckedMappedInput::from_authenticated(&input).unwrap();
    let (_scratch, path, mut store) = fixture("mapped-exact");
    let (_foreign, _, foreign) = fixture("mapped-foreign");
    let deployment = store.deployment().clone();
    let op = key("checked-tick");
    conflict(store.admit_checked_mapped(foreign.deployment(), &op, &checked));
    let mut wrong_namespace = deployment.clone();
    wrong_namespace.namespace = "elsewhere".into();
    conflict(store.admit_checked_mapped(&wrong_namespace, &op, &checked));
    let rebound = checked.invocation(&deployment, &op);
    let id = &rebound.id;
    let mut peer = SqliteTaskStore::open(&path).unwrap();
    assert_rolled_back(&peer, id, &op);
    assert!(matches!(
        peer.submit_scoped(&rebound, &checked.writes),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert_eq!(
        &store
            .admit_checked_mapped(&deployment, &op, &checked)
            .unwrap(),
        id
    );
    assert!(matches!(
        peer.local_preview_has_work(),
        Err(CommandError::Format)
    ));
    assert!(peer.ready(None, 10).unwrap().ready.is_empty());
    assert!(
        peer.local_named_ready(&id.revision, 10)
            .unwrap()
            .ready
            .is_empty()
    );
    assert!(peer.ready_gated_once(None, 10).unwrap().ready.is_empty());
    assert!(peer.ready_planned_gated(None, 10).unwrap().ready.is_empty());
    let worker = peer.register_worker("ordinary").unwrap();
    assert!(peer.claim(id, &worker, 60_000).unwrap().is_none());
    assert!(peer.claim_once(id, &worker, 60_000).unwrap().is_none());
    assert!(
        peer.reserve_gated_once(id, &worker, 60_000)
            .unwrap()
            .is_none()
    );
    conflict(peer.cancel(id));
    assert!(matches!(
        peer.submit(&rebound),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert_eq!(peer.recover_expired(id).unwrap(), Recovery::NotExpired);
    // Format 73 refuses even the first insert. The successor's SQL checks
    // structure only; at the common claim seam the exact typed proof is required.
    let refused_epoch = if cfg!(feature = "sqlite-mapped-claim-candidate") {
        2
    } else {
        1
    };
    let attempt = peer.conn.execute(
        "INSERT INTO attempt (id, run, revision, task, epoch, deployment, worker, deadline, state)
         VALUES ('forbidden', ?1, ?2, ?3, ?7, ?4, ?5, ?6, 'dispatch')",
        params![
            id.run,
            id.revision,
            id.task,
            deployment.incarnation,
            worker,
            now(&peer.conn).unwrap() + 60_000,
            refused_epoch
        ],
    );
    assert_eq!(
        attempt.unwrap_err().sqlite_error().unwrap().extended_code,
        rusqlite::ffi::SQLITE_CONSTRAINT_TRIGGER,
    );

    // Even an active overlapping ordinary writer appearing after admission
    // cannot prevent exact replay. It does prevent a new mapped operation.
    let writer = scoped_writer(&mut peer, RESOURCE);
    assert!(peer.claim(&writer.id, &worker, 60_000).unwrap().is_some());
    assert_eq!(
        &peer
            .admit_checked_mapped(&deployment, &op, &checked)
            .unwrap(),
        id
    );
    conflict(peer.admit_checked_mapped(&deployment, &key("next"), &checked));

    // Different canonical bytes but the same native invocation digests: not
    // a replay. No new grant can be obtained by substituting a destination.
    let mut altered: Value = serde_json::from_slice(&input).unwrap();
    altered["destination"]["resource"] = json!("other-business-sink");
    let altered = canonical(&altered, LIMITS).unwrap();
    let altered = CheckedMappedInput::from_authenticated(&altered).unwrap();
    assert_eq!(altered.invocation(&deployment, &op), rebound);
    conflict(peer.admit_checked_mapped(&deployment, &op, &altered));

    // A changed loader that derives a different revision still addresses
    // the same stable request and must not bind another invocation.
    let mut altered: Value = serde_json::from_slice(&input).unwrap();
    altered["loader"]["probe"] = json!(blob_digest(b"replacement loader"));
    let revision = domain_digest("rustflow/private-mapped-loader/v1", &altered["loader"]).unwrap();
    altered["invocation"]["definition"] = json!(revision);
    altered["invocation"]["id"]["revision"] = json!(revision);
    let altered = canonical(&altered, LIMITS).unwrap();
    let altered = CheckedMappedInput::from_authenticated(&altered).unwrap();
    let revised = altered.invocation(&deployment, &op);
    assert_eq!(revised.id.run, id.run);
    assert_ne!(revised.id.revision, id.revision);
    conflict(peer.admit_checked_mapped(&deployment, &op, &altered));
    assert!(read_invocation(&peer.conn, &revised.id).unwrap().is_none());

    for sql in [
        "UPDATE mapped_admission SET checked_input = checked_input",
        "DELETE FROM mapped_admission",
        "INSERT OR REPLACE INTO mapped_admission SELECT * FROM mapped_admission",
    ] {
        assert_eq!(
            peer.conn
                .execute(sql, [])
                .unwrap_err()
                .sqlite_error()
                .unwrap()
                .extended_code,
            rusqlite::ffi::SQLITE_CONSTRAINT_TRIGGER,
        );
    }
    drop((store, peer));
    let mut reopened = SqliteTaskStore::open(&path).unwrap();
    assert_eq!(
        &reopened
            .admit_checked_mapped(&deployment, &op, &checked)
            .unwrap(),
        id
    );
    let retained = reopened.conn.query_row(
        "SELECT m.namespace, m.incarnation, m.checked_input, i.epoch, i.origin_required, i.executable_origin,
           (SELECT count(*) FROM attempt a WHERE a.run = m.run)
         FROM mapped_admission m JOIN invocation i USING (run,revision,task) WHERE operation = ?1",
        [op.as_str()],
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, Vec<u8>>(2)?,
            r.get::<_, i64>(3)?, r.get::<_, bool>(4)?, r.get::<_, Option<Vec<u8>>>(5)?, r.get::<_, i64>(6)?)),
    ).unwrap();
    assert_eq!(
        retained,
        (
            deployment.namespace.clone(),
            deployment.incarnation.clone(),
            input.clone(),
            0,
            true,
            None,
            0
        )
    );
    assert!(write_scope::matches_declaration(&reopened.conn, id, Some(&checked.writes)).unwrap());
    assert_eq!(
        reopened
            .conn
            .query_row("SELECT count(*) FROM mapped_admission", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
    reopened.deactivate().unwrap();
    assert!(matches!(
        reopened.admit_checked_mapped(&deployment, &op, &checked),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &path.with_extension("copy")),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    conflict(reopened.activate_restored());
}

#[test]
#[ignore = "requires the exact checked sparse producer and native loader fixture"]
fn mapped_checks_queued_active_held_and_rollback_before_disjoint_success() {
    let input = origin();
    let checked = CheckedMappedInput::from_authenticated(&input).unwrap();
    let (_scratch, path, mut store) = fixture("mapped-overlap");
    let mut peer = SqliteTaskStore::open(&path).unwrap();
    let deployment = store.deployment().clone();
    let op = key("overlap");
    let id = checked.invocation(&deployment, &op).id;
    let blocker = scoped_writer(&mut peer, RESOURCE);
    let worker = peer.register_worker("blocking-worker").unwrap();
    for phase in ["queued", "active", "held"] {
        match phase {
            "active" => assert!(peer.claim(&blocker.id, &worker, 60_000).unwrap().is_some()),
            "held" => {
                assert_eq!(
                    peer.cancel(&blocker.id).unwrap(),
                    Cancellation::HeldForRecovery
                );
                assert!(peer.inspect_hold(&blocker.id).unwrap().is_some());
            }
            _ => (),
        }
        conflict(store.admit_checked_mapped(&deployment, &op, &checked));
        assert_rolled_back(&peer, &id, &op);
        assert_rolled_back(&SqliteTaskStore::open(&path).unwrap(), &id, &op);
    }

    let (_other, path, mut store) = fixture("mapped-disjoint");
    let mut peer = SqliteTaskStore::open(&path).unwrap();
    let deployment = store.deployment().clone();
    let writer = scoped_writer(&mut peer, "other");
    let worker = peer.register_worker("disjoint-worker").unwrap();
    assert!(peer.claim(&writer.id, &worker, 60_000).unwrap().is_some());
    let id = checked.invocation(&deployment, &op).id;
    // Failure at the final binding insert, after the real scoped submit and
    // overlap checks succeeded, must also roll back invocation and declaration.
    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER force_binding_rollback
        BEFORE INSERT ON main.mapped_admission BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
        )
        .unwrap();
    assert!(matches!(
        store.admit_checked_mapped(&deployment, &op, &checked),
        Err(CommandError::Sqlite(error))
            if error.sqlite_error().unwrap().extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_TRIGGER
    ));
    assert_rolled_back(&peer, &id, &op);
    assert_rolled_back(&SqliteTaskStore::open(&path).unwrap(), &id, &op);
    store
        .conn
        .execute_batch("DROP TRIGGER force_binding_rollback")
        .unwrap();
    assert_eq!(
        store
            .admit_checked_mapped(&deployment, &op, &checked)
            .unwrap(),
        id
    );
}

#[test]
#[ignore = "requires the exact checked sparse producer and native loader fixture"]
fn mapped_two_writer_race_has_one_overlapping_winner() {
    let input = origin();
    let checked = CheckedMappedInput::from_authenticated(&input).unwrap();
    let (_scratch, path, mut store) = fixture("mapped-race");
    let authority = store.deployment().clone();
    let gate = Barrier::new(2);
    let first = key("tick-a");
    let second = key("tick-b");
    let (a, b) = std::thread::scope(|scope| {
        let rival = scope.spawn(|| {
            let mut peer = SqliteTaskStore::open(&path).unwrap();
            gate.wait();
            peer.admit_checked_mapped(&authority, &second, &checked)
        });
        gate.wait();
        let a = store.admit_checked_mapped(&authority, &first, &checked);
        (a, rival.join().unwrap())
    });
    let (winner, winning_key, loser) = match (a, b) {
        (Ok(id), Err(CommandError::Rejected(Rejection::Conflict))) => (id, first, second),
        (Err(CommandError::Rejected(Rejection::Conflict)), Ok(id)) => (id, second, first),
        other => panic!("expected one winner and one overlap refusal: {other:?}"),
    };
    drop(store);
    let mut reopened = SqliteTaskStore::open(&path).unwrap();
    assert_rolled_back(
        &reopened,
        &checked.invocation(&authority, &loser).id,
        &loser,
    );
    assert_eq!(
        reopened
            .admit_checked_mapped(&authority, &winning_key, &checked)
            .unwrap(),
        winner
    );
    assert!(reopened.ready(None, 10).unwrap().ready.is_empty());
}

#[test]
#[ignore = "requires the exact checked sparse producer and native loader fixture"]
fn mapped_checked_input_requires_exact_canonical_bytes_and_finite_cap() {
    let input = origin();
    let mut changed: Value = serde_json::from_slice(&input).unwrap();
    changed["binding"]["pins_digest"] = json!(blob_digest(b"wrong"));
    assert!(CheckedMappedInput::from_authenticated(&canonical(&changed, LIMITS).unwrap()).is_err());
    let mut uncanonical = input.clone();
    uncanonical.push(b'\n');
    assert!(CheckedMappedInput::from_authenticated(&uncanonical).is_err());

    // A storage-only boundary control, not a second authenticated loader.
    let mut padded: Value = serde_json::from_slice(&input).unwrap();
    let limits = Limits {
        bytes: LIMITS.bytes + 1,
        ..LIMITS
    };
    let pad = |value: &mut Value, count: usize| {
        value["loader"]["reviewed"]["test_padding"] = json!("x".repeat(count));
        let mut preimage = b"rustflow/private-mapped-loader/v1\0".to_vec();
        preimage.extend(canonical(&value["loader"], limits).unwrap());
        let revision = blob_digest(&preimage);
        value["invocation"]["definition"] = json!(revision);
        value["invocation"]["id"]["revision"] = json!(revision);
        canonical(value, limits).unwrap()
    };
    let overhead = pad(&mut padded, 0).len();
    let at_cap = pad(&mut padded, LIMITS.bytes - overhead);
    assert_eq!(at_cap.len(), LIMITS.bytes);
    let exact_cap = CheckedMappedInput::from_authenticated(&at_cap).unwrap();
    let over_cap = pad(&mut padded, limits.bytes - overhead);
    assert_eq!(over_cap.len(), LIMITS.bytes + 1);
    assert!(CheckedMappedInput::from_authenticated(&over_cap).is_err());
    let (_scratch, path, mut store) = fixture("mapped-cap");
    let deployment = store.deployment().clone();
    let op = key("cap-test");
    let id = exact_cap.invocation(&deployment, &op).id;
    // Verify the SQL storage constraint independently of the typed parser.
    let oversized = CheckedMappedInput {
        exact: &over_cap,
        ..CheckedMappedInput::from_authenticated(&at_cap).unwrap()
    };
    assert!(matches!(
        store.admit_checked_mapped(&deployment, &op, &oversized),
        Err(CommandError::Sqlite(error))
            if error.sqlite_error().unwrap().extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_CHECK
    ));
    assert_rolled_back(&SqliteTaskStore::open(&path).unwrap(), &id, &op);
    assert_eq!(
        store
            .admit_checked_mapped(&deployment, &op, &exact_cap)
            .unwrap(),
        id
    );
}
