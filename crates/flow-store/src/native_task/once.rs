//! Durable write-once identities; independent of releasable exclusion.
use super::*;
use flow_model::{once_admission::OnceAdmission, protected_admission::WriteSet};

impl SqliteTaskStore {
    /// Declare one indivisible write-once invocation. The trusted submitter must
    /// resolve stable coordinates and declare all writes before submission.
    pub fn submit_once(&mut self, invocation: &Invocation, writes: &WriteSet) -> Result<()> {
        self.submit_once_route(invocation, &[], writes, false)
    }

    /// Pin a write-once invocation whose reservation does not authorize dispatch.
    pub fn submit_gated_once(&mut self, invocation: &Invocation, writes: &WriteSet) -> Result<()> {
        self.submit_planned_gated_once(invocation, &[], writes)
    }

    /// Persist a trusted planner's exact input and output contract digests,
    /// required-success edges, and complete writes on the gated once route.
    /// The submitter resolves immutable input identities before calling this;
    /// the store does not resolve an input digest into artifact bytes.
    pub fn submit_planned_gated_once(
        &mut self,
        invocation: &Invocation,
        predecessors: &[String],
        writes: &WriteSet,
    ) -> Result<()> {
        self.submit_once_route(invocation, predecessors, writes, true)
    }

    /// Match trusted planner pins by exact ID in one active snapshot. A miss
    /// or different route returns false; changed pins on a gated once route
    /// conflict. This is not readiness, permission to claim, or a gate grant.
    pub fn recover_planned_gated_once(
        &self,
        invocation: &Invocation,
        predecessors: &[String],
        writes: &WriteSet,
    ) -> Result<bool> {
        let id = &invocation.id;
        require(
            invocation.is_valid()
                && invocation.loss_policy == LossPolicy::Hold
                && !id
                    .run
                    .starts_with(flow_model::native_task::TRIGGER_RUN_PREFIX)
                && writes.namespace().as_str() == self.deployment.namespace,
        )?;
        OnceAdmission::for_writes(writes).map_err(|_| Rejection::Invalid)?;
        let predecessors = canonical_predecessors(id, predecessors).ok_or(Rejection::Invalid)?;
        let keys = serde_json::to_string(&predecessors).map_err(|_| Rejection::Invalid)?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let Some(stored) = read_invocation(&tx, id)? else {
            return Ok(false);
        };
        if !route(&tx, id)? || !protected::gated_route(&tx, id)? {
            return Ok(false);
        }
        if &stored.invocation != invocation
            || stored.predecessors != keys
            || stored.placement.is_some()
            || !write_scope::matches_declaration(&tx, id, Some(writes))?
        {
            return Err(Rejection::Conflict.into());
        }
        tx.commit()?;
        Ok(true)
    }

    fn submit_once_route(
        &mut self,
        invocation: &Invocation,
        predecessors: &[String],
        writes: &WriteSet,
        gated: bool,
    ) -> Result<()> {
        OnceAdmission::for_writes(writes).map_err(|_| Rejection::Invalid)?;
        self.submit_bound(
            invocation,
            None,
            predecessors,
            Some(writes),
            None,
            Some(placement::CompletionPin::Once { gated }),
        )
    }

    /// Claim and retain all write-once identities atomically with exclusion.
    /// No recovery replacement or public worker discovery is provided here.
    pub fn claim_once(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<Admission>> {
        self.claim_inner(
            id,
            worker,
            lease_ms,
            None,
            None,
            protected::ClaimRoute::Once,
        )
    }

    /// Retain write-once guards with a reserved gate. Only a separately
    /// acknowledged fresh `authorize_gated_dispatch` may permit dispatch.
    pub fn reserve_gated_once(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<Fence>> {
        self.claim_inner(
            id,
            worker,
            lease_ms,
            None,
            None,
            protected::ClaimRoute::GatedOnce,
        )
        .map(|admission| admission.map(|a| a.fence))
    }
}

impl flow_model::once_admission::GatedOnceCommands for SqliteTaskStore {
    fn reserve_gated_once(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<Fence>> {
        SqliteTaskStore::reserve_gated_once(self, id, worker, lease_ms)
    }

    fn authorize_gated_dispatch(&mut self, fence: &Fence) -> Result<bool> {
        SqliteTaskStore::authorize_gated_dispatch(self, fence)
    }
}

impl flow_model::once_admission::GatedOncePlanning for SqliteTaskStore {
    fn submit_planned_gated_once(
        &mut self,
        invocation: &Invocation,
        predecessors: &[String],
        writes: &WriteSet,
    ) -> Result<()> {
        SqliteTaskStore::submit_planned_gated_once(self, invocation, predecessors, writes)
    }

    fn recover_planned_gated_once(
        &self,
        invocation: &Invocation,
        predecessors: &[String],
        writes: &WriteSet,
    ) -> Result<bool> {
        SqliteTaskStore::recover_planned_gated_once(self, invocation, predecessors, writes)
    }
}

pub(super) fn route(conn: &Connection, id: &InvocationId) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT once_only FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
        params![id.run, id.revision, id.task],
        |r| r.get(0),
    )?)
}

pub(super) fn blocks_claim(conn: &Connection, id: &InvocationId) -> Result<bool> {
    Ok(conn.query_row("SELECT EXISTS(SELECT 1 FROM declared_write d
        JOIN once_guard g ON g.asset = d.name AND (g.slice = d.slice OR g.slice = '' OR d.slice = '')
        WHERE (d.run,d.revision,d.task) = (?1,?2,?3) AND d.kind = 'asset')",
        params![id.run, id.revision, id.task], |r| r.get(0))?)
}

fn admission(conn: &Connection, id: &InvocationId, namespace: &str) -> Result<OnceAdmission> {
    let count = conn.query_row(
        "SELECT scope_count FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
        params![id.run, id.revision, id.task],
        |r| r.get(0),
    )?;
    let writes = hold::read_writes(conn, id, namespace, count)?;
    OnceAdmission::for_writes(&writes).map_err(|_| CommandError::Format)
}

pub(super) fn retain(
    conn: &Connection,
    id: &InvocationId,
    namespace: &str,
    attempt: &str,
) -> Result<()> {
    let admission = admission(conn, id, namespace)?;
    let mut insert = conn.prepare("INSERT INTO once_guard VALUES (?1,?2,?3)")?;
    for target in admission.targets() {
        insert.execute(params![
            target.asset().as_str(),
            target.partition().map_or("", |p| p.as_str()),
            attempt
        ])?;
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub(super) fn validate_history(conn: &Connection, namespace: &str) -> Result<()> {
    let invalid: bool = conn.query_row("SELECT EXISTS(
        SELECT 1 FROM once_guard g JOIN attempt a ON a.id = g.attempt
        JOIN invocation i USING (run,revision,task)
        WHERE i.once_only = 0 OR a.epoch != 1 OR NOT EXISTS (
            SELECT 1 FROM declared_write d WHERE (d.run,d.revision,d.task) = (i.run,i.revision,i.task)
              AND d.kind = 'asset' AND d.name = g.asset AND d.slice = g.slice)
        UNION ALL SELECT 1 FROM once_guard whole JOIN once_guard slice USING (asset)
            WHERE whole.slice = '' AND slice.slice != ''
        UNION ALL SELECT 1 FROM invocation i WHERE i.once_only = 1 AND (i.epoch > 1 OR (i.epoch = 1 AND NOT EXISTS (
            SELECT 1 FROM once_recovery_use u JOIN attempt a ON a.id = u.replacement_attempt
            WHERE (a.run,a.revision,a.task,a.epoch) = (i.run,i.revision,i.task,1)) AND EXISTS (
            SELECT 1 FROM declared_write d WHERE (d.run,d.revision,d.task) = (i.run,i.revision,i.task)
              AND d.kind = 'asset' AND NOT EXISTS (
                SELECT 1 FROM once_guard g JOIN attempt a ON a.id = g.attempt
                WHERE g.asset = d.name AND g.slice = d.slice
                  AND (a.run,a.revision,a.task,a.epoch) = (i.run,i.revision,i.task,1)))))
        )", [], |r| r.get(0))?;
    if invalid {
        return Err(CommandError::Format);
    }
    let mut query =
        conn.prepare("SELECT run, revision, task FROM invocation WHERE once_only = 1")?;
    let mut rows = query.query([])?;
    while let Some(row) = rows.next()? {
        let id = read_id(row)?;
        if !id.is_valid() {
            return Err(CommandError::Format);
        }
        admission(conn, &id, namespace)?;
    }
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use crate::test_scratch::Scratch;
    use flow_model::{
        identity::blob_digest,
        protected_admission::{StableKey, WriteScope},
    };

    #[test]
    fn planned_pins_survive_restore_without_activating_an_old_handle() {
        let scratch = Scratch::new("once-plan-restore");
        let source = scratch.path().join("source");
        let copy = scratch.path().join("copy");
        let mut store = SqliteTaskStore::initialize(&source, "space").unwrap();
        let writes = WriteSet::new(
            StableKey::new("space").unwrap(),
            &[WriteScope::Asset {
                asset: StableKey::new("orders").unwrap(),
                partition: None,
            }],
        )
        .unwrap();
        let upstream = Invocation {
            id: InvocationId {
                run: "run".into(),
                revision: "v1".into(),
                task: "upstream".into(),
            },
            definition: blob_digest(b"definition"),
            inputs: blob_digest(b"source"),
            output_contract: blob_digest(b"ordinary"),
            loss_policy: LossPolicy::Hold,
        };
        store.submit(&upstream).unwrap();
        let mut planned = upstream.clone();
        planned.id.task = "planned".into();
        planned.inputs = blob_digest(b"immutable-selection");
        let predecessors = [upstream.id.task];
        store
            .submit_planned_gated_once(&planned, &predecessors, &writes)
            .unwrap();
        store.deactivate().unwrap();
        let mut inactive = SqliteTaskStore::restore_inactive(&source, &copy).unwrap();
        for activate in [false, true] {
            if activate {
                let previous = inactive.deployment().clone();
                assert_ne!(inactive.activate_restored().unwrap(), previous);
            }
            assert!(matches!(
                inactive.recover_planned_gated_once(&planned, &predecessors, &writes),
                Err(CommandError::Rejected(Rejection::Inactive))
            ));
        }
        let mut fresh = SqliteTaskStore::open(&copy).unwrap();
        assert!(
            fresh
                .recover_planned_gated_once(&planned, &predecessors, &writes)
                .unwrap()
        );
        let worker = fresh.register_worker("worker").unwrap();
        assert!(
            fresh
                .reserve_gated_once(&planned.id, &worker, 60_000)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn partial_guard_insert_rolls_back_and_missing_guard_refuses_restore() {
        let scratch = Scratch::new("once-rollback");
        let source = scratch.path().join("source");
        let mut store = SqliteTaskStore::initialize(&source, "space").unwrap();
        let worker = store.register_worker("worker").unwrap();
        let key = |s| StableKey::new(s).unwrap();
        let writes = WriteSet::new(
            key("space"),
            &["a", "b"].map(|name| WriteScope::Asset {
                asset: key(name),
                partition: None,
            }),
        )
        .unwrap();
        let invocation = Invocation {
            id: InvocationId {
                run: "r".into(),
                revision: "v".into(),
                task: "t".into(),
            },
            definition: blob_digest(b"definition"),
            inputs: blob_digest(b"inputs"),
            output_contract: blob_digest(b"ordinary"),
            loss_policy: LossPolicy::Hold,
        };
        store.submit_gated_once(&invocation, &writes).unwrap();
        store
            .conn
            .execute_batch(
                "CREATE TEMP TRIGGER fail_second BEFORE INSERT ON once_guard
            WHEN NEW.asset = 'b' BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
            )
            .unwrap();
        assert!(matches!(
            store.reserve_gated_once(&invocation.id, &worker, 60_000),
            Err(CommandError::Sqlite(_))
        ));
        let counts: (i64, i64, i64, i64) = store
            .conn
            .query_row(
                "SELECT (SELECT count(*) FROM attempt),
            (SELECT count(*) FROM write_reservation), (SELECT count(*) FROM once_guard),
            (SELECT highwater FROM write_generation)",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!(counts, (0, 0, 0, 0));
        store
            .conn
            .execute_batch("DROP TRIGGER fail_second")
            .unwrap();
        let fence = store
            .reserve_gated_once(&invocation.id, &worker, 60_000)
            .unwrap()
            .unwrap();
        assert_eq!(fence.epoch, 1);
        assert_eq!(
            super::super::dispatch_gate::gate(&store.conn, &fence.attempt).unwrap(),
            Some(flow_model::native_dispatch_gate::DispatchGate::Reserved)
        );
        use flow_model::native_dispatch_gate::{DispatchGateSealing, SealDispatchGate};
        store.cancel(&invocation.id).unwrap();
        let hold = store.inspect_hold(&invocation.id).unwrap().unwrap();
        let seal = SealDispatchGate {
            authority: store.deployment().clone(),
            hold,
            actor: key("operator"),
            reason: key("checked"),
        };
        assert!(
            DispatchGateSealing::inspect_hold_for_seal(&store, &invocation.id)
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            DispatchGateSealing::seal_dispatch_without_authorization(&mut store, &seal),
            Ok(flow_model::native_dispatch_gate::SealDecision::Refused(
                flow_model::native_dispatch_gate::SealRefusal::NotSealable
            ))
        ));
        assert!(
            store
                .lookup_dispatch_gate_seal(&invocation.id)
                .unwrap()
                .is_none()
        );
        store.deactivate().unwrap();
        SqliteTaskStore::restore_inactive(&source, &scratch.path().join("valid")).unwrap();
        store
            .conn
            .execute("DELETE FROM once_guard WHERE asset = 'b'", [])
            .unwrap();
        let bad = scratch.path().join("bad");
        assert!(matches!(
            SqliteTaskStore::restore_inactive(&source, &bad),
            Err(CommandError::Format)
        ));
        assert!(!bad.exists());
    }
}
