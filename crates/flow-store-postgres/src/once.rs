//! Durable write-once guards, ordered by the common write-anchor protocol.
use super::*;
use flow_model::{
    once_admission::OnceAdmission,
    protected_admission::{StableKey, WriteScope, WriteSet},
};

impl PostgresTasks {
    /// Pin the write-once route and the complete trusted write declaration.
    pub fn submit_once(&mut self, invocation: &Invocation, writes: &WriteSet) -> Result<(), Error> {
        self.submit_once_route(invocation, &[], writes, false)
    }

    /// Pin a write-once invocation whose reservation cannot authorize dispatch.
    pub fn submit_gated_once(
        &mut self,
        invocation: &Invocation,
        writes: &WriteSet,
    ) -> Result<(), Error> {
        self.submit_planned_gated_once(invocation, &[], writes)
    }

    /// Bind exact trusted invocation pins, required-success predecessors and
    /// the complete write set atomically on the gated once route.
    pub fn submit_planned_gated_once(
        &mut self,
        invocation: &Invocation,
        predecessors: &[String],
        writes: &WriteSet,
    ) -> Result<(), Error> {
        self.submit_once_route(invocation, predecessors, writes, true)
    }

    /// Pin the write-once route with trusted task placement. Claims and gated
    /// reservations validate the active placement revision in the claim
    /// transaction; the write-once guards and holds are unchanged.
    pub fn submit_once_placed(
        &mut self,
        invocation: &Invocation,
        writes: &WriteSet,
        placement: &TaskPlacement,
    ) -> Result<(), Error> {
        let bytes = placement.encode_for_submit()?;
        self.submit_once_route_at(invocation, &[], writes, false, Some(&bytes))
    }

    /// Placed form of [`Self::submit_planned_gated_once`].
    pub fn submit_planned_gated_once_placed(
        &mut self,
        invocation: &Invocation,
        predecessors: &[String],
        writes: &WriteSet,
        placement: &TaskPlacement,
    ) -> Result<(), Error> {
        let bytes = placement.encode_for_submit()?;
        self.submit_once_route_at(invocation, predecessors, writes, true, Some(&bytes))
    }

    /// Match expected planner pins in one active, read-only snapshot. This
    /// neither checks readiness nor grants reservation or dispatch authority.
    pub fn recover_planned_gated_once(
        &self,
        invocation: &Invocation,
        predecessors: &[String],
        writes: &WriteSet,
    ) -> Result<bool, Error> {
        let id = &invocation.id;
        validate(
            invocation.is_valid()
                && invocation.loss_policy == LossPolicy::Hold
                && !id
                    .run
                    .starts_with(flow_model::native_task::TRIGGER_RUN_PREFIX)
                && writes.namespace().as_str() == self.deployment.namespace,
        )?;
        OnceAdmission::for_writes(writes).map_err(|_| Rejection::Invalid)?;
        let predecessors = canonical_predecessors(id, predecessors).ok_or(Rejection::Invalid)?;
        self.inspect(|tx| {
            require_active_snapshot(tx)?;
            let Some(stored) = read_invocation(tx, id, false)? else {
                return Ok(false);
            };
            if !stored.once_only || !stored.gated_dispatch {
                return Ok(false);
            }
            if !stored.invocation.is_valid() {
                return Err(Error::Invariant);
            }
            if &stored.invocation != invocation
                || stored.predecessors != predecessors
                || stored.placement.is_some()
                || !write_scope::matches_declaration(tx, id, Some(writes))?
            {
                return Err(Rejection::Conflict.into());
            }
            Ok(true)
        })
    }

    /// Scan one bounded page on the active deployment. Continue on `next`
    /// even when all candidates were filtered. This is a hint, not authority.
    pub fn ready_gated_once(
        &self,
        after: Option<&InvocationId>,
        limit: u32,
    ) -> Result<ReadyPage, Error> {
        self.scan_ready(include_str!("ready_gated_once.sql"), after, limit, true)
    }

    fn submit_once_route(
        &mut self,
        invocation: &Invocation,
        predecessors: &[String],
        writes: &WriteSet,
        gated: bool,
    ) -> Result<(), Error> {
        self.submit_once_route_at(invocation, predecessors, writes, gated, None)
    }

    fn submit_once_route_at(
        &mut self,
        invocation: &Invocation,
        predecessors: &[String],
        writes: &WriteSet,
        gated: bool,
        placement: Option<&[u8]>,
    ) -> Result<(), Error> {
        OnceAdmission::for_writes(writes).map_err(|_| Rejection::Invalid)?;
        self.submit_bound(
            invocation,
            placement,
            predecessors,
            Some(writes),
            None,
            Some(placement::CompletionPin::Once { gated }),
        )
    }

    /// Claim the pinned route and retain all guards with the attempt and reservation.
    pub fn claim_once(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<Admission>, Error> {
        self.claim_inner(
            id,
            worker,
            lease_ms,
            protected::ClaimRoute::Once { gated: false },
        )
    }

    /// Commit guards with a Reserved gate. Only a fresh acknowledged
    /// authorization from the separate gate command allows dispatch.
    pub fn reserve_gated_once(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<Fence>, Error> {
        self.claim_inner(
            id,
            worker,
            lease_ms,
            protected::ClaimRoute::Once { gated: true },
        )
        .map(|admission| admission.map(|a| a.fence))
    }
}

impl flow_model::once_admission::GatedOnceCommands for PostgresTasks {
    fn reserve_gated_once(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<Fence>, Error> {
        PostgresTasks::reserve_gated_once(self, id, worker, lease_ms)
    }

    fn authorize_gated_dispatch(&mut self, fence: &Fence) -> Result<bool, Error> {
        PostgresTasks::authorize_gated_dispatch(self, fence)
    }
}

impl flow_model::once_admission::GatedOncePlanning for PostgresTasks {
    fn submit_planned_gated_once(
        &mut self,
        invocation: &Invocation,
        predecessors: &[String],
        writes: &WriteSet,
    ) -> Result<(), Error> {
        PostgresTasks::submit_planned_gated_once(self, invocation, predecessors, writes)
    }

    fn recover_planned_gated_once(
        &self,
        invocation: &Invocation,
        predecessors: &[String],
        writes: &WriteSet,
    ) -> Result<bool, Error> {
        PostgresTasks::recover_planned_gated_once(self, invocation, predecessors, writes)
    }
}

pub(super) fn blocks_claim(tx: &mut impl TransactionSql, id: &InvocationId) -> Result<bool, Error> {
    Ok(tx.query_one("SELECT EXISTS(SELECT 1 FROM flow_native_v1.declared_write d
        JOIN flow_native_v1.once_guard g ON g.asset = d.name AND (g.slice = d.slice OR g.slice = '' OR d.slice = '')
        WHERE (d.run,d.revision,d.task) = ($1,$2,$3) AND d.kind = 'asset')", &params(id))?.try_get(0)?)
}

fn admission(
    tx: &mut impl TransactionSql,
    id: &InvocationId,
    namespace: &str,
) -> Result<OnceAdmission, Error> {
    let key = |s: &str| StableKey::new(s).map_err(|_| Error::Invariant);
    let mut scopes = Vec::new();
    for row in write_scope::declaration(tx, id)? {
        let (kind, name, slice): (&str, &str, &str) =
            (row.try_get(0)?, row.try_get(1)?, row.try_get(2)?);
        scopes.push(match (kind, slice) {
            ("asset", slice) => WriteScope::Asset {
                asset: key(name)?,
                partition: (!slice.is_empty()).then(|| key(slice)).transpose()?,
            },
            ("resource", "") => WriteScope::Resource(key(name)?),
            _ => return Err(Error::Invariant),
        });
    }
    let writes = WriteSet::new(key(namespace)?, &scopes).map_err(|_| Error::Invariant)?;
    OnceAdmission::for_writes(&writes).map_err(|_| Error::Invariant)
}

pub(super) fn retain(
    tx: &mut impl TransactionSql,
    id: &InvocationId,
    namespace: &str,
    attempt: &str,
) -> Result<(), Error> {
    let admission = admission(tx, id, namespace)?;
    let insert = tx.prepare("INSERT INTO flow_native_v1.once_guard VALUES ($1,$2,$3)")?;
    for target in admission.targets() {
        tx.execute_prepared(
            &insert,
            &[
                &target.asset().as_str(),
                &target.partition().map_or("", StableKey::as_str),
                &attempt,
            ],
        )?;
    }
    Ok(())
}

pub(super) fn validate_history(tx: &mut Transaction<'_>, namespace: &str) -> Result<(), Error> {
    let invalid: bool = tx.query_one("SELECT EXISTS(
        SELECT 1 FROM flow_native_v1.once_guard g JOIN flow_native_v1.attempt a ON a.id = g.attempt
        JOIN flow_native_v1.invocation i USING (run,revision,task)
        WHERE NOT i.once_only OR a.epoch != 1 OR NOT EXISTS (
            SELECT 1 FROM flow_native_v1.declared_write d WHERE (d.run,d.revision,d.task) = (i.run,i.revision,i.task)
              AND d.kind = 'asset' AND d.name = g.asset AND d.slice = g.slice)
        UNION ALL SELECT 1 FROM flow_native_v1.once_guard whole JOIN flow_native_v1.once_guard slice USING (asset)
            WHERE whole.slice = '' AND slice.slice != ''
        UNION ALL SELECT 1 FROM flow_native_v1.invocation i WHERE i.once_only AND (i.epoch > 1 OR (i.epoch = 1 AND NOT EXISTS (
            SELECT 1 FROM flow_native_v1.once_recovery_use u JOIN flow_native_v1.attempt a ON a.id = u.replacement_attempt
            WHERE (a.run,a.revision,a.task,a.epoch) = (i.run,i.revision,i.task,1)) AND EXISTS (
            SELECT 1 FROM flow_native_v1.declared_write d WHERE (d.run,d.revision,d.task) = (i.run,i.revision,i.task)
              AND d.kind = 'asset' AND NOT EXISTS (
                SELECT 1 FROM flow_native_v1.once_guard g JOIN flow_native_v1.attempt a ON a.id = g.attempt
                WHERE g.asset = d.name AND g.slice = d.slice
                  AND (a.run,a.revision,a.task,a.epoch) = (i.run,i.revision,i.task,1)))))
        )", &[])?.try_get(0)?;
    if invalid {
        return Err(Error::Invariant);
    }
    for row in tx.query(
        "SELECT run, revision, task FROM flow_native_v1.invocation WHERE once_only",
        &[],
    )? {
        let id = invocation_id(&row);
        if !id.is_valid() {
            return Err(Error::Invariant);
        }
        admission(tx, &id, namespace)?;
    }
    Ok(())
}
