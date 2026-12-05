//! Trusted test harness only. No non-test proof mint or worker launch.
use super::{
    tests::{key, origin, scoped_writer},
    *,
};

const OPERATION: &str = "first-tick";

#[cfg(feature = "sqlite-mapped-claim-candidate")]
#[path = "persistent_fixture.rs"]
mod persistent_fixture;
#[cfg(feature = "sqlite-mapped-result-candidate")]
pub(in crate::native_task) use persistent_fixture::PreparedMappedResult;

fn native_path() -> std::path::PathBuf {
    std::env::var_os("RF_MAPPED_ORIGIN_CLAIM_DATABASE")
        .unwrap()
        .into()
}

#[test]
#[cfg(feature = "sqlite-mapped-admission-candidate")]
#[ignore = "persists a disposable format-73 admission before the independent loader recheck"]
fn mapped_claim_persist_format_73() {
    let exact = origin();
    let checked = CheckedMappedInput::from_authenticated(&exact).unwrap();
    let mut store = SqliteTaskStore::initialize(&native_path(), local_preview::NAMESPACE).unwrap();
    let deployment = store.deployment().clone();
    let id = store
        .admit_checked_mapped(&deployment, &key(OPERATION), &checked)
        .unwrap();
    empty_attempt(&store, &id);
}

// In this fixture the operator, not the request, provisions the independent
// loader readback and chooses the destination and worker. The file is a
// trusted test handoff, not a production credential or an arbitrary byte API.
struct FixtureVerifier<'a> {
    fresh: CheckedMappedInput<'a>,
    configured_writes: WriteSet,
}

pub(in crate::native_task) struct VerifiedMappedBinding<'a> {
    operation: &'a StableKey,
    deployment: &'a Deployment,
    worker: &'a str,
    invocation: Invocation,
    verifier: &'a FixtureVerifier<'a>,
}

impl<'a> FixtureVerifier<'a> {
    fn verify(
        &'a self,
        store: &SqliteTaskStore,
        deployment: &'a Deployment,
        operation: &'a StableKey,
        worker: &'a str,
    ) -> Result<VerifiedMappedBinding<'a>> {
        executable_origin::require_deployment(store.deployment(), deployment)?;
        let binding = VerifiedMappedBinding {
            operation,
            deployment,
            worker,
            invocation: self.fresh.invocation(deployment, operation),
            verifier: self,
        };
        let tx = store.conn.unchecked_transaction()?;
        require_active(&tx, deployment)?;
        #[cfg(feature = "sqlite-mapped-claim-candidate")]
        placement::registered_slot(&tx, deployment, worker)?;
        binding.check_first_claim(&tx, deployment, &binding.invocation.id, worker)?;
        tx.commit()?;
        Ok(binding)
    }
}

impl VerifiedMappedBinding<'_> {
    fn check_exact_binding(
        &self,
        conn: &Connection,
        deployment: &Deployment,
        id: &InvocationId,
        worker: &str,
    ) -> Result<()> {
        executable_origin::require_deployment(deployment, self.deployment)?;
        let writes = &self.verifier.configured_writes;
        if id != &self.invocation.id
            || self.worker != worker
            || self.verifier.fresh.writes != *writes
            || writes.namespace().as_str() != deployment.namespace
        {
            return Err(Rejection::Conflict.into());
        }
        let exact: Option<Vec<u8>> = conn
            .query_row(
                "SELECT m.checked_input
                 FROM mapped_admission m
                 WHERE m.operation = ?1 AND (m.namespace,m.incarnation) = (?2,?3)
                    AND (m.run,m.revision,m.task) = (?4,?5,?6)",
                params![
                    self.operation.as_str(),
                    deployment.namespace,
                    deployment.incarnation,
                    id.run,
                    id.revision,
                    id.task
                ],
                |r| r.get(0),
            )
            .optional()?;
        if exact.as_deref() != Some(self.verifier.fresh.exact)
            || !write_scope::matches_declaration(conn, id, Some(writes))?
        {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
    }

    /// Rejoin the external verification to the exact durable row at the
    /// native attempt insert, after common active/eligibility/overlap checks.
    pub(in crate::native_task) fn check_first_claim(
        &self,
        conn: &Connection,
        deployment: &Deployment,
        id: &InvocationId,
        worker: &str,
    ) -> Result<()> {
        self.check_exact_binding(conn, deployment, id, worker)?;
        #[cfg(feature = "sqlite-mapped-claim-candidate")]
        if persistent::validate_join(
            conn,
            deployment,
            &self.invocation,
            &self.verifier.configured_writes,
        )?
        .is_some()
        {
            return Err(Rejection::Conflict.into());
        }
        #[cfg(not(feature = "sqlite-mapped-claim-candidate"))]
        {
            let ready: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM invocation i WHERE (i.run,i.revision,i.task) = (?1,?2,?3)
                    AND i.epoch = 0 AND i.state = 'ready'
                    AND i.origin_required = 1 AND i.executable_origin IS NULL
                    AND i.scope_count = 1 AND i.required_outputs IS NULL
                    AND i.capture_contract IS NULL AND i.consumption_contract IS NULL
                    AND i.protected_binding IS NULL AND i.protected_consumption IS NULL
                    AND NOT i.gated_dispatch AND i.gated_recipe IS NULL AND NOT i.once_only
                    AND i.combined_plan IS NULL AND NOT i.named_only AND i.named_returns IS NULL
                    AND NOT EXISTS (
                        SELECT 1 FROM attempt a WHERE (a.run,a.revision,a.task) = (?1,?2,?3)
                    ))",
                params![id.run, id.revision, id.task],
                |r| r.get(0),
            )?;
            if !ready {
                return Err(Rejection::Conflict.into());
            }
            let stored = read_invocation(conn, id)?.ok_or(CommandError::Format)?;
            if stored.invocation != self.invocation
                || stored.predecessors != "[]"
                || stored.retry.is_some()
                || stored.placement.is_some()
                || stored.deadline_at_ms.is_some()
                || stored.all_done
            {
                return Err(Rejection::Conflict.into());
            }
        }
        Ok(())
    }

    #[cfg(feature = "sqlite-mapped-admission-candidate")]
    fn claim(&self, store: &mut SqliteTaskStore) -> Result<Option<Admission>> {
        store.claim_inner(
            &self.invocation.id,
            self.worker,
            60_000,
            None,
            None,
            protected::ClaimRoute::MappedFixture(self),
        )
    }
}

#[cfg(feature = "sqlite-mapped-admission-candidate")]
fn laboratory(path: &Path) -> SqliteTaskStore {
    // Model the precise lifecycle delta in a disposable, unversioned database.
    // Import the committed rows unchanged; never re-submit from an input document.
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch("PRAGMA foreign_keys = ON").unwrap();
    let old = "AND epoch = 0 AND state = 'ready' AND scope_count > 0";
    let schema = super::super::schema().unwrap();
    assert_eq!(schema.matches(old).count(), 1);
    conn.execute_batch(&schema.replace(
        old,
        "AND scope_count = 1 AND ((epoch = 0 AND state = 'ready')
            OR (epoch = 1 AND state IN ('claimed', 'held')))",
    ))
    .unwrap();
    conn.execute(
        "ATTACH DATABASE ?1 AS source73",
        [format!("file:{}?mode=ro", path.display())],
    )
    .unwrap();
    conn.execute_batch(
        "BEGIN;
         INSERT INTO deployment_history SELECT * FROM source73.deployment_history;
         INSERT INTO deployment SELECT * FROM source73.deployment;
         INSERT INTO invocation SELECT * FROM source73.invocation;
         INSERT INTO declared_write SELECT * FROM source73.declared_write;
         INSERT INTO mapped_admission SELECT * FROM source73.mapped_admission;
         COMMIT;
         DETACH DATABASE source73;
         DROP TRIGGER mapped_attempt_refused;
         DROP TRIGGER mapped_invocation_no_update;
         CREATE TRIGGER mapped_attempt_first BEFORE INSERT ON attempt
         WHEN NEW.run GLOB 'mapped-run-v1:*' AND NOT EXISTS (
             SELECT 1 FROM mapped_admission m JOIN invocation i USING (run,revision,task)
             JOIN deployment d ON d.singleton = 1 AND d.active = 1
                 AND (m.namespace,m.incarnation) = (d.namespace,d.incarnation)
             JOIN worker w ON w.incarnation = NEW.worker AND w.deployment = m.incarnation
             WHERE (m.run,m.revision,m.task,m.incarnation) =
                   (NEW.run,NEW.revision,NEW.task,NEW.deployment)
                 AND i.epoch = 0 AND i.state = 'ready' AND NEW.epoch = 1
                 AND NEW.state = 'dispatch' AND NEW.dispatch_gate IS NULL
                 AND NEW.placement_revision IS NULL AND NEW.named_input IS NULL
                 AND NOT EXISTS (SELECT 1 FROM attempt a WHERE a.run = m.run)
         )
         BEGIN SELECT RAISE(ABORT, 'invalid mapped attempt'); END;",
    )
    .unwrap();

    // Preserve every invocation field other than lifecycle. Exact attachment
    // would use a static, reviewed trigger, not generate one at runtime.
    let pins = conn
        .prepare(
            "SELECT name FROM pragma_table_info('invocation') WHERE name NOT IN ('epoch','state')",
        )
        .unwrap()
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .map(|pin| {
            let pin = pin.unwrap();
            format!("NEW.{pin} IS OLD.{pin}")
        })
        .collect::<Vec<_>>()
        .join(" AND ");
    conn.execute_batch(&format!(
        "CREATE TRIGGER mapped_invocation_lifecycle BEFORE UPDATE ON invocation
         WHEN (OLD.run GLOB 'mapped-run-v1:*' OR NEW.run GLOB 'mapped-run-v1:*')
         AND NOT ({pins} AND EXISTS (
             SELECT 1 FROM attempt a
             WHERE (a.run,a.revision,a.task,a.epoch) = (OLD.run,OLD.revision,OLD.task,1)
             AND ((OLD.epoch = 0 AND OLD.state = 'ready' AND NEW.epoch = 1
                   AND NEW.state = 'claimed' AND a.state = 'dispatch')
               OR (OLD.epoch = 1 AND OLD.state = 'claimed' AND NEW.epoch = 1
                   AND NEW.state = 'held' AND a.state = 'held'))
         ))
         BEGIN SELECT RAISE(ABORT, 'invalid mapped lifecycle'); END;"
    ))
    .unwrap();
    SqliteTaskStore::load(conn, NativeSchema::Configured).unwrap()
}

fn empty_attempt(store: &SqliteTaskStore, id: &InvocationId) {
    let state = store
        .conn
        .query_row(
            "SELECT epoch, state,
                 (SELECT count(*) FROM attempt a WHERE a.run = i.run),
                 (SELECT count(*) FROM write_reservation r WHERE r.run = i.run),
                 (SELECT count(*) FROM accepted a WHERE a.run = i.run)
             FROM invocation i WHERE (run,revision,task) = (?1,?2,?3)",
            params![id.run, id.revision, id.task],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get::<_, String>(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(state, (0i64, "ready".into(), 0i64, 0i64, 0i64));
}

#[test]
#[cfg(feature = "sqlite-mapped-admission-candidate")]
#[ignore = "requires admission and independent checked loader handoffs"]
fn mapped_admission_to_native_fenced_claim_fixture() {
    let exact = origin();
    let fresh_path = std::env::var_os("RF_MAPPED_ORIGIN_REVALIDATED_INPUT").unwrap();
    assert_ne!(
        Some(fresh_path.clone()),
        std::env::var_os("RF_MAPPED_ORIGIN_CHECKED_INPUT")
    );
    let fresh = std::fs::read(fresh_path).unwrap();
    let checked = CheckedMappedInput::from_authenticated(&exact).unwrap();
    let writes = |resource| {
        WriteSet::new(
            key(local_preview::NAMESPACE),
            &[WriteScope::Resource(key(resource))],
        )
        .unwrap()
    };
    let verifier = FixtureVerifier {
        fresh: CheckedMappedInput::from_authenticated(&fresh).unwrap(),
        configured_writes: writes("fixture-business-sink"),
    };
    let path = native_path();
    let mut real = SqliteTaskStore::open(&path).unwrap();
    let deployment = real.deployment().clone();
    let operation = key(OPERATION);
    let id = checked.invocation(&deployment, &operation).id;
    let worker = real.register_worker("real-73").unwrap();
    let binding = verifier
        .verify(&real, &deployment, &operation, &worker)
        .unwrap();
    assert!(
        matches!(binding.claim(&mut real), Err(CommandError::Sqlite(e))
        if e.sqlite_error().unwrap().extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_TRIGGER)
    );
    empty_attempt(&real, &id);

    let mut lab = laboratory(&path);
    let worker = lab.register_worker("checked-launcher").unwrap();
    let unrelated = lab.register_worker("other-launcher").unwrap();
    let binding = verifier
        .verify(&lab, &deployment, &operation, &worker)
        .unwrap();
    assert!(lab.ready(None, 10).unwrap().ready.is_empty());
    assert!(lab.claim(&id, &worker, 60_000).unwrap().is_none());
    assert!(lab.claim_once(&id, &worker, 60_000).unwrap().is_none());
    assert!(
        lab.reserve_gated_once(&id, &worker, 60_000)
            .unwrap()
            .is_none()
    );
    // Direct common-seam entry (used by replacement paths) is also guarded.
    assert!(matches!(
        lab.write(|tx, deployment| {
            protected::begin_attempt(tx, deployment, &id, 1, &worker, 60_000, None, None)
        }),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        lab.claim_inner(
            &id,
            &unrelated,
            60_000,
            None,
            None,
            protected::ClaimRoute::MappedFixture(&binding)
        ),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let unknown = key("unknown-tick");
    assert!(
        verifier
            .verify(&lab, &deployment, &unknown, &worker)
            .is_err()
    );
    let mut stale = deployment.clone();
    stale.incarnation = "different-deployment".into();
    assert!(verifier.verify(&lab, &stale, &operation, &worker).is_err());
    let missing = verifier
        .verify(&lab, &deployment, &operation, "unknown-worker")
        .unwrap();
    assert!(matches!(
        missing.claim(&mut lab),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let wrong_config = FixtureVerifier {
        fresh: CheckedMappedInput::from_authenticated(&fresh).unwrap(),
        configured_writes: writes("different-sink"),
    };
    assert!(
        wrong_config
            .verify(&lab, &deployment, &operation, &worker)
            .is_err()
    );
    empty_attempt(&lab, &id);

    let mut changed: Value = serde_json::from_slice(&exact).unwrap();
    changed["destination"]["resource"] = serde_json::json!("different-sink");
    let changed = canonical(&changed, LIMITS).unwrap();
    let reconstructed = CheckedMappedInput::from_authenticated(&changed).unwrap();
    // Storage parsing accepts self-consistent bytes. They are not a second
    // authenticated origin, even where the native invocation digests match.
    assert_eq!(
        reconstructed.invocation(&deployment, &operation),
        binding.invocation
    );
    let altered_op = key("changed-tick");
    let altered_id = real
        .admit_checked_mapped(&deployment, &altered_op, &reconstructed)
        .unwrap();
    assert!(
        verifier
            .verify(&real, &deployment, &altered_op, &worker)
            .is_err()
    );
    empty_attempt(&real, &altered_id);

    let mut denied = laboratory(&path);
    let worker_denied = denied.register_worker("ineligible").unwrap();
    let prechange = verifier
        .verify(&denied, &deployment, &operation, &worker_denied)
        .unwrap();
    denied
        .activate_placement(None, &PolicySnapshot::default())
        .unwrap();
    assert!(matches!(
        prechange.claim(&mut denied),
        Err(CommandError::PlacementDenied(_))
    ));
    empty_attempt(&denied, &id);
    denied.deactivate().unwrap();
    assert!(matches!(
        prechange.claim(&mut denied),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));

    let mut blocked = laboratory(&path);
    let blocked_worker = blocked.register_worker("blocked-launcher").unwrap();
    let pre_overlap = verifier
        .verify(&blocked, &deployment, &operation, &blocked_worker)
        .unwrap();
    let overlap = scoped_writer(&mut blocked, "fixture-business-sink");
    let writer = blocked.register_worker("writer").unwrap();
    assert!(
        blocked
            .claim(&overlap.id, &writer, 60_000)
            .unwrap()
            .is_some()
    );
    assert!(pre_overlap.claim(&mut blocked).unwrap().is_none());
    assert_eq!(
        blocked.cancel(&overlap.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    assert!(pre_overlap.claim(&mut blocked).unwrap().is_none());
    empty_attempt(&blocked, &id);

    let disjoint = scoped_writer(&mut lab, "disjoint-sink");
    assert!(
        lab.claim(&disjoint.id, &unrelated, 60_000)
            .unwrap()
            .is_some()
    );
    lab.conn
        .execute_batch(
            "CREATE TEMP TRIGGER fail_reservation BEFORE INSERT ON main.write_reservation
         BEGIN SELECT RAISE(ABORT, 'test rollback after attempt'); END;",
        )
        .unwrap();
    assert!(matches!(
        binding.claim(&mut lab),
        Err(CommandError::Sqlite(e))
            if e.sqlite_error().unwrap().extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_TRIGGER
    ));
    empty_attempt(&lab, &id);
    write_scope::validate_history(&lab.conn).unwrap();
    lab.conn
        .execute_batch("DROP TRIGGER fail_reservation")
        .unwrap();
    let admission = binding.claim(&mut lab).unwrap().unwrap();
    let fence = admission.fence;
    assert_eq!(fence.invocation, id);
    assert_eq!(fence.deployment, deployment);
    assert_eq!(fence.worker_incarnation, worker);
    assert_eq!(fence.epoch, 1);
    assert!(active_deadline(&lab.conn, &deployment, &fence, now(&lab.conn).unwrap()).is_ok());
    write_scope::validate_history(&lab.conn).unwrap();
    let provenance: (String, i64, i64, bool) = lab
        .conn
        .query_row(
            "SELECT a.id,a.epoch,r.generation,r.released FROM mapped_admission m
             JOIN attempt a USING (run,revision,task)
             JOIN write_reservation r USING (run,revision,task,epoch)
             WHERE m.operation = ?1 AND m.incarnation = a.deployment",
            [operation.as_str()],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap();
    assert_eq!(provenance, (fence.attempt.clone(), 1, 2, false));
    assert!(binding.claim(&mut lab).unwrap().is_none());
    let completion = Completion {
        commit: "not-authorized".into(),
        fence: fence.clone(),
        status: OutcomeStatus::Failed,
        outcome: blob_digest(b"not an authorized mapped completion"),
    };
    assert!(matches!(
        lab.complete(&completion),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(lab.lookup(&completion.commit).unwrap().is_none());
    let contender = scoped_writer(&mut lab, "fixture-business-sink");
    assert!(
        lab.claim(&contender.id, &unrelated, 60_000)
            .unwrap()
            .is_none()
    );
    lab.conn
        .execute(
            "UPDATE attempt SET deadline = 0 WHERE id = ?1",
            [&fence.attempt],
        )
        .unwrap();
    assert_eq!(lab.recover_expired(&id).unwrap(), Recovery::Held);
    assert!(lab.inspect_hold(&id).unwrap().is_some());
    assert!(
        lab.claim(&contender.id, &unrelated, 60_000)
            .unwrap()
            .is_none()
    );
    assert!(binding.claim(&mut lab).unwrap().is_none());
    assert!(matches!(
        lab.renew(&fence, 60_000),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    write_scope::validate_history(&lab.conn).unwrap();
    empty_attempt(&real, &id);
}
