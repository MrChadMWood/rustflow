//! Producer-side attribution for combined output recovery, not acceptance.
use super::*;
use flow_model::{
    identity::blob_digest, native_dispatch_gate::DispatchGate, native_hold::HoldDetails,
    result_bundle::ResultBundle,
};

impl SqliteTaskStore {
    /// Record the complete original bundle from the trusted producer under its
    /// live authorized fence. Exact replay returns false while that fence is
    /// live. This does not verify artifact durability, accept outputs, or
    /// attest to destination finality. Do not call it from operator recovery.
    pub fn record_combined_output_provenance(
        &mut self,
        fence: &Fence,
        bundle: &ResultBundle,
    ) -> Result<bool> {
        require(valid_fence(fence) && bundle.canonical_bytes().len() <= 65536)?;
        self.write(|tx, deployment| {
            active_deadline(tx, deployment, fence, now(tx)?)?;
            let id = &fence.invocation;
            let raw = consumption::read_combined_plan(tx, id)?.ok_or(Rejection::Conflict)?;
            let contract = consumption::checked_combined_plan(tx, &deployment.namespace, id, &raw)?;
            if dispatch_gate::gate(tx, &fence.attempt)? != Some(DispatchGate::Authorized)
                || bundle.workspace() != deployment.namespace
                || !contract.outputs().matches(bundle)
                || materialization::local_outputs(bundle).is_none()
            {
                return Err(Rejection::Conflict.into());
            }
            let digest = contract.digest();
            if let Some((prior, bytes)) = read(tx, &fence.attempt)? {
                return if prior == digest && bytes == bundle.canonical_bytes() {
                    Ok(false)
                } else {
                    Err(Rejection::Conflict.into())
                };
            }
            tx.execute(
                "INSERT INTO combined_output_provenance VALUES (?1,?2,?3,?4)",
                params![
                    fence.attempt,
                    digest,
                    bundle.canonical_bytes(),
                    binding(&fence.attempt, &digest, bundle.canonical_bytes())
                ],
            )?;
            Ok(true)
        })
    }

    /// Read producer evidence for the exact unresolved hold. A different hold
    /// or contract is a miss; malformed retained provenance is an error.
    pub fn lookup_combined_output_provenance(
        &self,
        hold: &HoldDetails,
        contract_digest: &str,
    ) -> Result<Option<String>> {
        require(hold.summary.invocation.is_valid() && valid_digest(contract_digest))?;
        let tx = self.conn.unchecked_transaction()?;
        consumption::require_consumption_snapshot(&tx, &self.deployment)?;
        let Some(live) = consumption::read_combined_hold(
            &tx,
            &hold.summary.invocation,
            &self.deployment.namespace,
        )?
        else {
            return Ok(None);
        };
        if &live.hold != hold || live.contract.digest() != contract_digest {
            return Ok(None);
        }
        let Some((digest, bytes)) = read(&tx, &hold.summary.attempt)? else {
            return Ok(None);
        };
        if live.dispatch_gate != DispatchGate::Authorized || digest != contract_digest {
            return Err(CommandError::Format);
        }
        check_bundle(&live.contract, &bytes)?;
        tx.commit()?;
        Ok(Some(blob_digest(&bytes)))
    }
}

fn binding(attempt: &str, contract: &str, bytes: &[u8]) -> String {
    blob_digest(
        format!(
            "rustflow/combined-output-provenance/v1\0{attempt}\0{contract}\0{}",
            blob_digest(bytes)
        )
        .as_bytes(),
    )
}

fn read(conn: &Connection, attempt: &str) -> Result<Option<(String, Vec<u8>)>> {
    let stored = conn
        .query_row(
            "SELECT contract_digest,bundle,binding_digest FROM combined_output_provenance WHERE attempt = ?1",
            [attempt],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, Vec<u8>>(1)?, r.get::<_, String>(2)?)),
        )
        .optional()?;
    stored
        .map(|(contract, bytes, digest)| {
            if !valid_digest(&contract) || digest != binding(attempt, &contract, &bytes) {
                return Err(CommandError::Format);
            }
            Ok((contract, bytes))
        })
        .transpose()
}

pub(super) fn matches_if_recorded(
    conn: &Connection,
    attempt: &str,
    contract_digest: &str,
    bundle: &ResultBundle,
) -> Result<bool> {
    Ok(read(conn, attempt)?.is_none_or(|(digest, bytes)| {
        digest == contract_digest && bytes == bundle.canonical_bytes()
    }))
}

fn check_bundle(
    contract: &flow_model::native_consumption::CombinedConsumptionContract,
    bytes: &[u8],
) -> Result<()> {
    let bundle = ResultBundle::parse(bytes).map_err(|_| CommandError::Format)?;
    if bundle.canonical_bytes() != bytes
        || bundle.workspace() != contract.writes().namespace().as_str()
        || !contract.outputs().matches(&bundle)
        || materialization::local_outputs(&bundle).is_none()
    {
        return Err(CommandError::Format);
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub(super) fn validate_history(conn: &Connection, namespace: &str) -> Result<()> {
    let mut stmt = conn.prepare(
        "SELECT a.run,a.revision,a.task,a.id,a.dispatch_gate,a.state,c.succeeded,c.bundle
        FROM combined_output_provenance p JOIN attempt a ON a.id = p.attempt
        LEFT JOIN accepted c USING (run,revision,task,epoch)",
    )?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let id = read_id(row)?;
        let raw = consumption::read_combined_plan(conn, &id)?.ok_or(CommandError::Format)?;
        let contract = consumption::checked_combined_plan(conn, namespace, &id, &raw)?;
        let (digest, bytes) = read(conn, &row.get::<_, String>(3)?)?.ok_or(CommandError::Format)?;
        if digest != contract.digest()
            || row.get::<_, Option<String>>(4)?.as_deref() != Some(DispatchGate::Authorized.label())
            || !matches!(
                row.get::<_, String>(5)?.as_str(),
                "dispatch" | "held" | "accepted"
            )
            || (row.get::<_, Option<bool>>(6)? == Some(true)
                && row.get::<_, Option<Vec<u8>>>(7)?.as_deref() != Some(bytes.as_slice()))
        {
            return Err(CommandError::Format);
        }
        check_bundle(&contract, &bytes)?;
    }
    Ok(())
}
