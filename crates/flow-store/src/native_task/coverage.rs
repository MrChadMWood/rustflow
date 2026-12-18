//! Required output pins and acceptance-time evidence validation.
use super::*;
#[cfg(target_os = "linux")]
use flow_model::result_bundle::MixedOutputContract;
use flow_model::result_bundle::{
    AssetOutputContract, CheckedOutputContract, EmptyOutputContract, MaterializedOutputContract,
    NativeMaterialization, ResultBundle,
};

enum RequiredOutputs {
    /// An ordinary asset task's declared outputs; matching needs the commit.
    Asset(AssetOutputContract),
    Empty(EmptyOutputContract),
    Materialized(MaterializedOutputContract),
    Checked(CheckedOutputContract),
    #[cfg(target_os = "linux")]
    Mixed(MixedOutputContract),
}

impl RequiredOutputs {
    fn matches_commit(&self, bundle: &ResultBundle, commit: &str) -> bool {
        match self {
            Self::Asset(contract) => {
                contract.matches(bundle, commit)
                    && (super::materialization::local_outputs(bundle).is_some()
                        || super::materialization::checked_local_outputs(bundle).is_some())
            }
            _ => self.matches(bundle),
        }
    }

    fn matches(&self, bundle: &ResultBundle) -> bool {
        match self {
            Self::Asset(_) => false,
            Self::Empty(contract) => contract.matches(bundle),
            Self::Materialized(contract) => {
                contract.matches(bundle) && super::materialization::local_outputs(bundle).is_some()
            }
            Self::Checked(contract) => {
                contract.matches(bundle)
                    && super::materialization::checked_local_outputs(bundle).is_some()
            }
            #[cfg(target_os = "linux")]
            Self::Mixed(contract) => {
                contract.matches(bundle)
                    && super::preview_materialization::valid_mixed_bundle(bundle)
            }
        }
    }
}

/// Resolve only the named commits; neither a latest-materialization lookup nor
/// an artifact read is authoritative for an exact retained subject.
/// A retained subject's reservation must precede the checked claim: claim
/// validates against accepted rows before allocating its own generation.
pub(super) fn checked_subjects_match(
    conn: &Connection,
    id: &InvocationId,
    namespace: &str,
    contract: &CheckedOutputContract,
) -> Result<bool> {
    let mut subject = conn.prepare(
        "SELECT a.run,a.revision,a.task,a.bundle,coalesce(c.batch_digest,a.digest)
         FROM accepted a JOIN invocation i USING (run,revision,task)
         JOIN write_reservation r ON (r.run,r.revision,r.task,r.epoch) = (a.run,a.revision,a.task,a.epoch)
         LEFT JOIN source_capture c USING (commit_id)
         WHERE a.commit_id = ?1 AND a.succeeded = 1 AND a.bundle IS NOT NULL
            AND i.combined_plan IS NULL AND a.consumption IS NULL AND r.released = 1
            AND NOT EXISTS (SELECT 1 FROM write_reservation w
                WHERE (w.run,w.revision,w.task) = (?2,?3,?4) AND w.generation <= r.generation)",
    )?;
    for slot in contract.check_slots() {
        let mut rows = subject.query(params![slot.subject_commit, id.run, id.revision, id.task])?;
        let Some(row) = rows.next()? else {
            return Ok(false);
        };
        if read_id(row)? == *id {
            return Ok(false);
        }
        let bytes = row
            .get_ref(3)?
            .as_blob()
            .map_err(|_| CommandError::Format)?;
        let digest = row.get_ref(4)?.as_str().map_err(|_| CommandError::Format)?;
        let bundle = super::bundle::decode_retained_bundle(bytes, true, digest, namespace)?;
        if (super::materialization::local_outputs(&bundle).is_none()
            && bundle.mixed_outputs().is_none())
            || !NativeMaterialization::from_accepted_bundle(&slot.subject_commit, &bundle)
                .iter()
                .any(|materialization| materialization.check_subject() == slot.subject)
        {
            return Ok(false);
        }
    }
    Ok(true)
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
    if id.run == super::preview_materialization::monthly::RUN {
        let contract = super::preview_materialization::monthly::output_contract(conn, id, raw)?;
        let writes = contract
            .writes(namespace)
            .map_err(|_| CommandError::Format)?;
        if contract.digest() != digest
            || !standalone_output_route(conn, id)?
            || !write_scope::matches_declaration(conn, id, Some(&writes))?
        {
            return Err(CommandError::Format);
        }
        return Ok(RequiredOutputs::Materialized(contract));
    }
    if AssetOutputContract::is_pin(raw) {
        let contract = AssetOutputContract::parse(raw).map_err(|_| CommandError::Format)?;
        let writes = contract
            .writes(namespace)
            .map_err(|_| CommandError::Format)?;
        #[cfg(target_os = "linux")]
        let ordinary = super::ordinary_assets::route(conn, id)?;
        #[cfg(not(target_os = "linux"))]
        let ordinary = false;
        if contract.digest() != digest
            || !ordinary
            || !write_scope::matches_declaration(conn, id, Some(&writes))?
        {
            return Err(CommandError::Format);
        }
        return Ok(RequiredOutputs::Asset(contract));
    }
    if raw.starts_with('{')
        && let Ok(contract) = CheckedOutputContract::parse(raw)
    {
        #[cfg(target_os = "linux")]
        if matches!(
            id.run.as_str(),
            super::local_preview::RUN | super::preview_materialization::RUN
        ) {
            return Err(CommandError::Format);
        }
        let standalone: bool = conn.query_row(
            "SELECT retry_safe = 0 AND retry_delay_ms IS NULL AND predecessors = '[]'
                AND placement IS NULL AND capture_contract IS NULL AND protected_binding IS NULL
                AND consumption_contract IS NULL AND once_only = 0 AND gated_dispatch = 0
             FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
            params![id.run, id.revision, id.task],
            |r| r.get(0),
        )?;
        let writes = contract
            .writes(namespace)
            .map_err(|_| CommandError::Format)?;
        if !standalone
            || contract.digest() != digest
            || !write_scope::matches_declaration(conn, id, Some(&writes))?
            || !checked_subjects_match(conn, id, namespace, &contract)?
        {
            return Err(CommandError::Format);
        }
        return Ok(RequiredOutputs::Checked(contract));
    }
    if let Ok(contract) = MaterializedOutputContract::parse(raw)
        && contract.digest() == digest
    {
        let writes = contract
            .writes(namespace)
            .map_err(|_| CommandError::Format)?;
        if !write_scope::matches_declaration(conn, id, Some(&writes))? {
            return Err(CommandError::Format);
        }
        if contract.is_sliced() && !standalone_output_route(conn, id)? {
            #[cfg(all(test, target_os = "linux"))]
            if matches!(
                writes.scopes(),
                [flow_model::protected_admission::WriteScope::Asset {
                    partition: Some(_),
                    ..
                }]
            ) && sliced_root_route(conn, id, true)?
            {
                return Ok(RequiredOutputs::Materialized(contract));
            }
            return Err(CommandError::Format);
        }
        return Ok(RequiredOutputs::Materialized(contract));
    }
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
    if contract.digest() != digest {
        return Err(CommandError::Format);
    }
    Ok(RequiredOutputs::Empty(contract))
}

/// The native standalone routes are not partition authoring, capture,
/// preview, protected dispatch, or a combined destination operation.
pub(super) fn standalone_output_id(id: &InvocationId) -> bool {
    #[cfg(target_os = "linux")]
    if matches!(
        id.run.as_str(),
        super::local_preview::RUN | super::preview_materialization::RUN
    ) {
        return false;
    }
    !id.run
        .starts_with(flow_model::native_task::TRIGGER_RUN_PREFIX)
}

pub(super) fn standalone_output_route(conn: &Connection, id: &InvocationId) -> Result<bool> {
    sliced_root_route(conn, id, false)
}

fn sliced_root_route(conn: &Connection, id: &InvocationId, protected: bool) -> Result<bool> {
    Ok(standalone_output_id(id)
        && conn.query_row(
            "SELECT retry_safe = 0 AND retry_delay_ms IS NULL AND predecessors = '[]'
                AND placement IS NULL AND capture_contract IS NULL
                AND (protected_binding IS NOT NULL) = ?4
                AND consumption_contract IS NULL AND protected_consumption IS NULL
                AND once_only = 0 AND gated_dispatch = 0 AND gated_recipe IS NULL
                AND combined_plan IS NULL AND preview_materialization_assets IS NULL
             FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
            params![id.run, id.revision, id.task, protected],
            |r| r.get::<_, bool>(0),
        )?)
}

pub(super) fn validate_pin(
    conn: &Connection,
    invocation: &Invocation,
    namespace: &str,
) -> Result<()> {
    if super::late_report::is_pin(&invocation.output_contract)
        && !super::late_report::valid_route(conn, &invocation.id)?
    {
        return Err(CommandError::Format);
    }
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
    let (digest, raw): (String, Option<String>) = conn.query_row(
        "SELECT output_contract,required_outputs FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
        params![id.run, id.revision, id.task],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    if super::late_report::is_pin(&digest) {
        if !super::late_report::valid_route(conn, id)? {
            return Err(CommandError::Format);
        }
        return if (completion.status == OutcomeStatus::Failed && bundle.is_none())
            || bundle.is_some_and(|b| super::late_report::local_report(b).is_some())
        {
            Ok(())
        } else {
            Err(Rejection::Conflict.into())
        };
    }
    let Some(raw) = raw else {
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
    let contract = check_pin(conn, id, &digest, namespace, &raw)?;
    if !bundle.is_some_and(|bundle| contract.matches_commit(bundle, &completion.commit)) {
        return Err(Rejection::Conflict.into());
    }
    #[cfg(all(test, target_os = "linux"))]
    if matches!(contract, RequiredOutputs::Materialized(c) if c.is_sliced())
        && let Some(binding) = protected::read_binding(conn, id)?
    {
        protected::validate_attempt_keys(conn, &completion.fence.attempt, &binding, namespace)?;
    }
    Ok(())
}

pub(super) fn validate_retained_checked(
    conn: &Connection,
    id: &InvocationId,
    namespace: &str,
    bundle: &ResultBundle,
) -> Result<()> {
    #[cfg(target_os = "linux")]
    if id.run == super::materialization::local_text_check::PREVIEW_CHECK_RUN {
        let binding = retained_preview_check(conn, namespace, id)?;
        if !matches!(binding.state, super::PreviewTextCheckState::Accepted { .. }) {
            return Err(CommandError::Format);
        }
        binding.report_evidence(bundle)?;
        return Ok(());
    }
    let raw = read_contract(conn, id)?.ok_or(CommandError::Format)?;
    let digest = read_digest(conn, id)?;
    let pin = check_pin(conn, id, &digest, namespace, &raw)?;
    if !matches!(pin, RequiredOutputs::Checked(_)) || !pin.matches(bundle) {
        return Err(CommandError::Format);
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub(super) fn retained_preview_check(
    conn: &Connection,
    namespace: &str,
    id: &InvocationId,
) -> Result<super::PreviewLocalTextCheckBinding> {
    let deployment = super::Deployment {
        namespace: namespace.into(),
        incarnation: conn.query_row(
            "SELECT incarnation FROM deployment WHERE namespace = ?1",
            [namespace],
            |row| row.get(0),
        )?,
    };
    let binding = if namespace == super::local_preview::NAMESPACE {
        super::preview_materialization::read_bound_preview_check(conn, &deployment)?
    } else {
        super::materialization::local_text_check::capture::read_exact_check(
            conn,
            &deployment,
            &id.task,
        )?
    }
    .ok_or(CommandError::Format)?;
    if binding.evaluation.id != *id {
        return Err(CommandError::Format);
    }
    Ok(binding)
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

pub(super) fn read_digest(conn: &Connection, id: &InvocationId) -> Result<String> {
    Ok(conn.query_row(
        "SELECT output_contract FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
        params![id.run, id.revision, id.task],
        |r| r.get(0),
    )?)
}

fn has_semantic_outputs(bundle: &ResultBundle) -> bool {
    bundle.empty_outputs().is_some()
        || bundle.materialized_outputs().is_some()
        || bundle.checked_materialized_outputs().is_some()
        || bundle.mixed_outputs().is_some()
        || bundle.late_reported_materializations().is_some()
}

#[cfg(target_os = "linux")]
pub(super) fn validate_history(
    conn: &Connection,
    namespace: &str,
    #[cfg_attr(not(target_os = "linux"), allow(unused_variables))] validated_campaign: bool,
) -> Result<()> {
    let mut stmt = conn.prepare(
        "SELECT i.run,i.revision,i.task,i.output_contract,i.required_outputs,
        a.succeeded,a.bundle,a.digest,coalesce(a.captured,0) = 0 AND a.consumption IS NULL AND coalesce(a.reconciled,0) = 0
        FROM invocation i LEFT JOIN accepted a USING (run,revision,task)
        WHERE i.named_only = 0 AND coalesce(a.named_bundle, 0) = 0
          AND (i.output_contract = ?1 OR (i.combined_plan IS NULL AND (i.required_outputs IS NOT NULL OR a.bundle IS NOT NULL)))",
    )?;
    let late_pin = flow_model::result_bundle::late_reported_output_contract();
    let mut rows = stmt.query([&late_pin])?;
    while let Some(row) = rows.next()? {
        let id = read_id(row)?;
        // The passive campaign projection checked this stage's exact slot,
        // bundle and receipt in the same snapshot.
        #[cfg(target_os = "linux")]
        if validated_campaign && super::backfill_campaign::history::has_stage_binding(conn, &id)? {
            continue;
        }
        if id.run == super::materialization::local_text_check::PREVIEW_CHECK_RUN {
            retained_preview_check(conn, namespace, &id)?;
            continue;
        }
        let digest: String = row.get(3)?;
        let raw: Option<String> = row.get(4)?;
        let succeeded: Option<bool> = row.get(5)?;
        let bytes: Option<Vec<u8>> = row.get(6)?;
        if digest == late_pin {
            if !row.get::<_, bool>(8)? || !super::late_report::valid_route(conn, &id)? {
                return Err(CommandError::Format);
            }
            match (succeeded, bytes.as_deref()) {
                (Some(true), Some(bytes)) => {
                    super::late_report::decode_retained(
                        bytes,
                        &row.get::<_, String>(7)?,
                        namespace,
                    )?;
                }
                (Some(false) | None, None) => (),
                _ => return Err(CommandError::Format),
            }
            continue;
        }
        let bundle = bytes
            .as_deref()
            .map(ResultBundle::parse)
            .transpose()
            .map_err(|_| CommandError::Format)?;
        if let Some(raw) = raw {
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
