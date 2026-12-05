//! Test-only recheck of the native witnesses for a reviewed daily repair.
//! The workspace controller supplies historical membership and repair authority.
use super::*;
use flow_model::{
    protected_admission::WriteSet,
    result_bundle::{MaterializedOutputContract, NativeMaterialization},
};

pub(crate) struct ProducerPoint {
    pub(crate) invocation: Invocation,
    pub(crate) outputs: MaterializedOutputContract,
    pub(crate) receipt: Receipt,
}

impl PartialEq for ProducerPoint {
    fn eq(&self, other: &Self) -> bool {
        self.invocation == other.invocation
            && self.receipt == other.receipt
            && self.outputs.canonical_json() == other.outputs.canonical_json()
    }
}

/// Handoff from the trusted workspace fixture controller, not a request API.
/// Consumer inputs pin the checked condition, original and repaired cuts.
#[derive(PartialEq)]
pub(crate) struct Reservation {
    pub(crate) deployment: Deployment,
    pub(crate) consumer: Invocation,
    pub(crate) writes: WriteSet,
    pub(crate) failed: ProducerPoint,
    pub(crate) repair: ProducerPoint,
    pub(crate) materialization: String,
}

impl Reservation {
    fn check_witnesses(
        &self,
        tx: &Connection,
        deployment: &Deployment,
        id: &InvocationId,
    ) -> Result<()> {
        if &self.deployment != deployment
            || &self.consumer.id != id
            || self.writes.namespace().as_str() != deployment.namespace
            || self.failed.invocation.id.run == self.repair.invocation.id.run
            || self.failed.invocation.definition != self.repair.invocation.definition
            || self.failed.invocation.id.revision != id.revision
            || self.repair.invocation.id.revision != id.revision
            || self.failed.invocation.id.task != self.repair.invocation.id.task
            || [&self.failed, &self.repair]
                .iter()
                .any(|point| point.invocation.id.run == id.run)
            || self.failed.outputs.digest() != self.repair.outputs.digest()
        {
            return Err(Rejection::Conflict.into());
        }
        let read = |point: &ProducerPoint| {
            read_point(
                tx,
                deployment,
                &point.invocation,
                &point.outputs,
                Some(&point.receipt),
            )?
            .ok_or(CommandError::Rejected(Rejection::Conflict))
        };
        let (failed, absent) = read(&self.failed)?;
        let (repaired, output) = read(&self.repair)?;
        if failed.completion.status != OutcomeStatus::Failed
            || absent.is_some()
            || repaired.completion.status != OutcomeStatus::Succeeded
            || output.as_ref().map(|out| &out.id) != Some(&self.materialization)
        {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
    }

    fn stage(&self, tx: &Connection, deployment: &Deployment, id: &InvocationId) -> Result<()> {
        self.check_witnesses(tx, deployment, id)?;
        SqliteTaskStore::prepare_bound_submission(
            &self.consumer,
            None,
            &[],
            Some(&self.writes),
            None,
            None,
        )?(tx, deployment)
    }
}

pub(in crate::native_task) struct ClaimWriter<'a> {
    pub(in crate::native_task) store: &'a mut SqliteTaskStore,
    pub(in crate::native_task) id: &'a InvocationId,
    pub(in crate::native_task) binding: Option<&'a Reservation>,
}

impl ClaimWriter<'_> {
    pub(in crate::native_task) fn write(
        self,
        reserve: impl FnOnce(&Connection, &Deployment) -> Result<Option<Admission>>,
    ) -> Result<Option<Admission>> {
        let Some(binding) = self.binding else {
            return self.store.write(reserve);
        };
        self.store.write(|tx, deployment| {
            if read_invocation(tx, self.id)?.is_some() {
                return Ok(None);
            }
            binding.stage(tx, deployment, self.id)?;
            // Never commit a ready fixture invocation. Even a normal
            // no-claim (e.g. an overlapping scope) must undo staging.
            let admission = reserve(tx, deployment)?.ok_or(Rejection::Conflict)?;
            Ok(Some(admission))
        })
    }
}

/// Passive observations, never an admission or an attempt credential. A
/// matching durable row does not identify which launcher request won.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum LostReservationReply {
    NotObserved,
    Unconfirmed,
    HeldWithoutReplayAuthority,
}

impl SqliteTaskStore {
    pub(crate) fn reserve_daily_predecessor_fixture(
        &mut self,
        binding: &Reservation,
        worker: &str,
    ) -> Result<Option<Admission>> {
        self.claim_inner(
            &binding.consumer.id,
            worker,
            60_000,
            None,
            None,
            protected::ClaimRoute::DailyFixture(binding),
        )
    }

    pub(crate) fn read_daily_predecessor_fixture(
        &self,
        deployment: &Deployment,
        expected: &Invocation,
        outputs: &MaterializedOutputContract,
        pinned: Option<&Receipt>,
    ) -> Result<Option<(Receipt, Option<NativeMaterialization>)>> {
        require(self.conn.is_readonly(rusqlite::MAIN_DB)? && deployment == &self.deployment)?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, deployment)?;
        let result = read_point(&tx, deployment, expected, outputs, pinned)?;
        tx.commit()?;
        Ok(result)
    }

    pub(crate) fn inspect_daily_reservation_after_loss(
        &self,
        binding: &Reservation,
    ) -> Result<LostReservationReply> {
        use LostReservationReply::*;
        require(self.conn.is_readonly(rusqlite::MAIN_DB)?)?;
        let tx = self.conn.unchecked_transaction()?;
        let deployment = &self.deployment;
        require_active(&tx, deployment)?;
        let id = &binding.consumer.id;
        binding.check_witnesses(&tx, deployment, id)?;
        let observation = match read_invocation(&tx, id)? {
            None => NotObserved,
            Some(row) => {
                if row.invocation != binding.consumer
                    || row.epoch != 1
                    || !write_scope::matches_declaration(&tx, id, Some(&binding.writes))?
                {
                    return Err(Rejection::Conflict.into());
                }
                // Use the native current-attempt/reservation join; don't mint
                // a Fence from its internal attempt label or from row presence.
                let point = Self::read_catalog_invocation_on(&tx, &deployment.namespace, id, 0)?
                    .ok_or(CommandError::Format)?;
                match (row.state.as_str(), point.recovery_hold) {
                    ("claimed", None) => Unconfirmed,
                    ("held", Some(CatalogRecoveryHold::Scoped(hold)))
                        if hold.writes == binding.writes
                            && hold.summary.reason == HoldReason::PriorDispatchUnresolved =>
                    {
                        HeldWithoutReplayAuthority
                    }
                    _ => return Err(Rejection::Stale.into()),
                }
            }
        };
        tx.commit()?;
        Ok(observation)
    }
}

fn read_point(
    tx: &Connection,
    deployment: &Deployment,
    expected: &Invocation,
    outputs: &MaterializedOutputContract,
    pinned: Option<&Receipt>,
) -> Result<Option<(Receipt, Option<NativeMaterialization>)>> {
    require(
        expected.is_valid()
            && expected.id.run != preview_materialization::RUN
            && expected.output_contract == outputs.digest(),
    )?;
    let stored = read_invocation(tx, &expected.id)?;
    if stored
        .as_ref()
        .is_some_and(|row| &row.invocation != expected)
    {
        return Err(Rejection::Conflict.into());
    }
    let settled =
        SqliteTaskStore::read_catalog_invocation_on(tx, &deployment.namespace, &expected.id, 0)?
            .filter(|point| point.recovery_hold.is_none())
            .and_then(|point| point.accepted);
    if pinned.is_some_and(|receipt| settled.as_ref() != Some(receipt)) {
        return Err(Rejection::Conflict.into());
    }
    let Some(receipt) = settled else {
        return Ok(None);
    };
    let completion = &receipt.completion;
    if &completion.fence.deployment != deployment || stored.is_none() {
        return Err(CommandError::Format);
    }
    let output = if completion.status == OutcomeStatus::Succeeded {
        // materializations(commit) alone conflates missing bundle with
        // a complete empty output view. Never take that shortcut here.
        let bundle =
            SqliteTaskStore::read_bundle_at(tx, &deployment.namespace, &completion.commit)?
                .ok_or(CommandError::Format)?;
        if bundle.status() != completion.status
            || bundle.outcome_digest() != completion.outcome
            || !outputs.matches(&bundle)
        {
            return Err(CommandError::Format);
        }
        let [output] = NativeMaterialization::from_accepted_bundle(&completion.commit, &bundle)
            .try_into()
            .map_err(|_| CommandError::Format)?;
        Some(output)
    } else {
        None
    };
    Ok(Some((receipt, output)))
}
