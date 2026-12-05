//! Test-only read join for a reviewed daily producer. No selector proves
//! historical membership, absence, or repair authority.
use super::*;
use flow_model::result_bundle::{MaterializedOutputContract, NativeMaterialization};

impl SqliteTaskStore {
    pub(crate) fn read_daily_predecessor_fixture(
        &self,
        deployment: &Deployment,
        expected: &Invocation,
        outputs: &MaterializedOutputContract,
        pinned: Option<&Receipt>,
    ) -> Result<Option<(Receipt, Option<NativeMaterialization>)>> {
        require(
            self.conn.is_readonly(rusqlite::MAIN_DB)?
                && deployment == &self.deployment
                && expected.is_valid()
                && expected.id.run != preview_materialization::RUN
                && expected.output_contract == outputs.digest(),
        )?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, deployment)?;
        let stored = read_invocation(&tx, &expected.id)?;
        if stored
            .as_ref()
            .is_some_and(|row| &row.invocation != expected)
        {
            return Err(Rejection::Conflict.into());
        }
        let settled = self
            .read_catalog_invocation_at(&tx, &expected.id, 0)?
            .filter(|point| point.recovery_hold.is_none())
            .and_then(|point| point.accepted);
        if pinned.is_some_and(|receipt| settled.as_ref() != Some(receipt)) {
            return Err(Rejection::Conflict.into());
        }
        let result = if let Some(receipt) = settled {
            let completion = &receipt.completion;
            if &completion.fence.deployment != deployment || stored.is_none() {
                return Err(CommandError::Format);
            }
            let output = if completion.status == OutcomeStatus::Succeeded {
                // materializations(commit) alone conflates missing bundle with
                // a complete empty output view. Never take that shortcut here.
                let bundle = self
                    .read_bundle(&tx, &completion.commit)?
                    .ok_or(CommandError::Format)?;
                if bundle.status() != completion.status
                    || bundle.outcome_digest() != completion.outcome
                    || !outputs.matches(&bundle)
                {
                    return Err(CommandError::Format);
                }
                let [output] =
                    NativeMaterialization::from_accepted_bundle(&completion.commit, &bundle)
                        .try_into()
                        .map_err(|_| CommandError::Format)?;
                Some(output)
            } else {
                None
            };
            Some((receipt, output))
        } else {
            None
        };
        tx.commit()?;
        Ok(result)
    }
}
