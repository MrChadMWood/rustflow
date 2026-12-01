//! Required completed-empty output evidence, distinct from materialization.
use super::*;
#[cfg(target_os = "linux")]
use flow_model::result_bundle::MixedOutputContract;
use flow_model::result_bundle::{EmptyOutputContract, MaterializedOutputContract, ResultBundle};

enum RequiredOutputs {
    Empty(EmptyOutputContract),
    Materialized(MaterializedOutputContract),
    #[cfg(target_os = "linux")]
    Mixed(MixedOutputContract),
}

impl RequiredOutputs {
    fn matches(&self, bundle: &ResultBundle) -> bool {
        match self {
            Self::Empty(contract) => contract.matches(bundle),
            Self::Materialized(contract) => {
                contract.matches(bundle) && super::materialization::local_outputs(bundle).is_some()
            }
            #[cfg(target_os = "linux")]
            Self::Mixed(contract) => {
                contract.matches(bundle)
                    && super::preview_materialization::valid_mixed_bundle(bundle)
            }
        }
    }
}

impl SqliteTaskStore {
    /// Submit a prebound root with a pinned empty-output contract and the
    /// whole-asset reservations derived from the trusted planner's slots.
    pub fn submit_empty_outputs(
        &mut self,
        invocation: &Invocation,
        contract: &EmptyOutputContract,
    ) -> Result<()> {
        require(invocation.output_contract == contract.digest())?;
        let writes = contract
            .writes(&self.deployment.namespace)
            .map_err(|_| Rejection::Invalid)?;
        self.submit_bound(
            invocation,
            None,
            &[],
            Some(&writes),
            Some(&contract.canonical_json()),
            None,
        )
    }

    /// Accept exactly the invocation's required completed-empty outputs.
    pub fn complete_empty_outputs(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
    ) -> Result<Receipt> {
        require(
            bundle.empty_outputs().is_some()
                && bundle.workspace() == self.deployment.namespace
                && completion.status == bundle.status()
                && completion.outcome == bundle.outcome_digest(),
        )?;
        self.complete_prepared(completion, Some(bundle), None)
    }
}

pub(super) fn read_contract(conn: &Connection, id: &InvocationId) -> Result<Option<String>> {
    Ok(conn.query_row(
        "SELECT required_outputs FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
        params![id.run, id.revision, id.task],
        |r| r.get(0),
    )?)
}

fn check_pin(
    conn: &Connection,
    id: &InvocationId,
    digest: &str,
    namespace: &str,
    raw: &str,
) -> Result<RequiredOutputs> {
    #[cfg(target_os = "linux")]
    if raw.starts_with('{') {
        use super::preview_materialization::{self as preview, dag};

        // The mixed pin is not a new generic, protected or capture route.
        if id.run != preview::RUN
            || namespace != super::local_preview::NAMESPACE
            || dag::role(conn, id)? != dag::Role::MixedProducer
        {
            return Err(CommandError::Format);
        }
        let contract = MixedOutputContract::parse(raw).map_err(|_| CommandError::Format)?;
        if contract.digest() != digest {
            return Err(CommandError::Format);
        }
        return Ok(RequiredOutputs::Mixed(contract));
    }
    let contract = EmptyOutputContract::parse(raw).map_err(|_| CommandError::Format)?;
    let writes = contract
        .writes(namespace)
        .map_err(|_| CommandError::Format)?;
    if !write_scope::matches_declaration(conn, id, Some(&writes))? {
        return Err(CommandError::Format);
    }
    if contract.digest() == digest {
        return Ok(RequiredOutputs::Empty(contract));
    }
    let materialized = MaterializedOutputContract::parse(raw).map_err(|_| CommandError::Format)?;
    if materialized.digest() != digest {
        return Err(CommandError::Format);
    }
    Ok(RequiredOutputs::Materialized(materialized))
}

pub(super) fn validate_pin(
    conn: &Connection,
    invocation: &Invocation,
    namespace: &str,
) -> Result<()> {
    if let Some(raw) = read_contract(conn, &invocation.id)? {
        check_pin(
            conn,
            &invocation.id,
            &invocation.output_contract,
            namespace,
            &raw,
        )?;
    }
    Ok(())
}

pub(super) fn validate_completion(
    conn: &Connection,
    completion: &Completion,
    bundle: Option<&ResultBundle>,
    namespace: &str,
) -> Result<()> {
    let id = &completion.fence.invocation;
    let Some(raw) = read_contract(conn, id)? else {
        return if !bundle.is_some_and(has_semantic_outputs) {
            Ok(())
        } else {
            Err(Rejection::Conflict.into())
        };
    };
    // A terminal failure may be recorded, but cannot publish or release scope.
    if completion.status == OutcomeStatus::Failed && bundle.is_none() {
        return Ok(());
    }
    let digest = read_digest(conn, id)?;
    let contract = check_pin(conn, id, &digest, namespace, &raw)?;
    if !bundle.is_some_and(|bundle| contract.matches(bundle)) {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub(super) fn matches_mixed(
    conn: &Connection,
    id: &InvocationId,
    namespace: &str,
    bundle: &ResultBundle,
) -> Result<bool> {
    let Some(raw) = read_contract(conn, id)? else {
        return Ok(false);
    };
    let digest = read_digest(conn, id)?;
    match check_pin(conn, id, &digest, namespace, &raw)? {
        pin @ RequiredOutputs::Mixed(_) => Ok(pin.matches(bundle)),
        _ => Ok(false),
    }
}

fn read_digest(conn: &Connection, id: &InvocationId) -> Result<String> {
    Ok(conn.query_row(
        "SELECT output_contract FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
        params![id.run, id.revision, id.task],
        |r| r.get(0),
    )?)
}

fn has_semantic_outputs(bundle: &ResultBundle) -> bool {
    bundle.empty_outputs().is_some()
        || bundle.materialized_outputs().is_some()
        || bundle.mixed_outputs().is_some()
}

#[cfg(target_os = "linux")]
pub(super) fn validate_history(conn: &Connection, namespace: &str) -> Result<()> {
    let mut stmt = conn.prepare(
        "SELECT i.run,i.revision,i.task,i.output_contract,i.required_outputs,
        a.succeeded,a.bundle FROM invocation i LEFT JOIN accepted a USING (run,revision,task)
        WHERE i.combined_plan IS NULL AND (i.required_outputs IS NOT NULL OR a.bundle IS NOT NULL)",
    )?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let raw: Option<String> = row.get(4)?;
        let succeeded: Option<bool> = row.get(5)?;
        let bytes: Option<Vec<u8>> = row.get(6)?;
        let bundle = bytes
            .as_deref()
            .map(ResultBundle::parse)
            .transpose()
            .map_err(|_| CommandError::Format)?;
        if let Some(raw) = raw {
            let id = InvocationId {
                run: row.get(0)?,
                revision: row.get(1)?,
                task: row.get(2)?,
            };
            let digest: String = row.get(3)?;
            let contract = check_pin(conn, &id, &digest, namespace, &raw)?;
            if (succeeded == Some(true) && !bundle.as_ref().is_some_and(|b| contract.matches(b)))
                || (succeeded != Some(true) && bundle.is_some())
            {
                return Err(CommandError::Format);
            }
        } else if bundle.as_ref().is_some_and(has_semantic_outputs) {
            return Err(CommandError::Format);
        }
    }
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
