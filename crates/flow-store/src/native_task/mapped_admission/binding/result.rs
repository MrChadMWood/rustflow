//! Exact, passive native receipt reconstruction for the fixed scalar fixture.
use super::*;
use flow_model::result_bundle::{ProposedOutcome, ResultBundle, ReturnValue};

pub(super) fn projected_value(digest: &str) -> Option<i64> {
    valid_digest(digest)
        .then(|| i64::from_str_radix(&digest[7..19], 16).ok())
        .flatten()
}

pub(super) fn selected_value(exact: &[u8], value: &[u8]) -> Result<i64> {
    flow_model::json::validate_canonical(value, LIMITS).map_err(|_| Rejection::Invalid)?;
    let decoded: Value = serde_json::from_slice(value).map_err(|_| Rejection::Invalid)?;
    require(decoded["tag"] == "text" && decoded["value"].is_string())?;
    let digest = blob_digest(value);
    let origin: Value = serde_json::from_slice(exact).map_err(|_| Rejection::Invalid)?;
    require(origin["binding"]["accepted_input"]["value_digest"].as_str() == Some(&digest))?;
    projected_value(&digest).ok_or_else(|| Rejection::Invalid.into())
}

pub(super) fn bundle(namespace: &str, value: i64) -> Result<ResultBundle> {
    ResultBundle::new(
        namespace,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Integer(value)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .map_err(|_| CommandError::Format)
}

pub(super) fn command(
    fence: Fence,
    generation: i64,
    exact: &[u8],
    value: &ResultBundle,
) -> Result<Completion> {
    // The deterministic key names this full fence, reservation and checked
    // loader, not a caller-selected operation or a digest-only replay.
    let commit = domain_digest(
        "rustflow/private-mapped-completion/v1",
        &serde_json::json!([fence, generation, blob_digest(exact)]),
    )?;
    Ok(Completion {
        commit,
        fence,
        status: OutcomeStatus::Succeeded,
        outcome: value.outcome_digest(),
    })
}

pub(super) fn terminal(
    conn: &Connection,
    deployment: &Deployment,
    id: &InvocationId,
    history: &persistent::ClaimHistory,
) -> Result<Option<(Receipt, ResultBundle)>> {
    let accepted = conn
        .query_row(
            "SELECT b.commit_id,b.bundle,m.checked_input,
                    (b.epoch = 1 AND b.succeeded = 1 AND b.bundled = 1
                     AND b.captured = 0 AND b.named_bundle = 0 AND b.named_input IS NULL
                     AND b.consumption IS NULL AND b.reconciled = 0 AND b.cutoff_accepted_at_ms IS NULL
                     AND EXISTS (SELECT 1 FROM outcome_outbox o WHERE o.commit_id = b.commit_id)
                     AND NOT EXISTS (SELECT 1 FROM source_capture c WHERE c.commit_id = b.commit_id)
                     AND NOT EXISTS (SELECT 1 FROM consumed_input c WHERE c.commit_id = b.commit_id)) IS TRUE
             FROM accepted b JOIN mapped_admission m USING (run,revision,task)
             WHERE (b.run,b.revision,b.task) = (?1,?2,?3)",
            params![id.run, id.revision, id.task],
            |r| Ok((r.get::<_, String>(0)?,r.get::<_, Option<Vec<u8>>>(1)?,r.get::<_, Vec<u8>>(2)?,r.get::<_, bool>(3)?)),
        )
        .optional()?;
    match (history.accepted, accepted) {
        (false, None) => Ok(None),
        (true, Some((key, Some(stored), exact, true))) => {
            let origin: Value = serde_json::from_slice(&exact).map_err(|_| CommandError::Format)?;
            let value = origin["binding"]["accepted_input"]["value_digest"]
                .as_str()
                .and_then(projected_value)
                .ok_or(CommandError::Format)?;
            let bundle = bundle(&deployment.namespace, value)?;
            let fence = Fence {
                deployment: deployment.clone(),
                invocation: id.clone(),
                worker_incarnation: history.worker.clone(),
                attempt: history.attempt.clone(),
                epoch: 1,
            };
            let expected = command(fence, history.generation, &exact, &bundle)?;
            let receipt = lookup(conn, &deployment.namespace, &key)?.ok_or(CommandError::Format)?;
            if receipt.completion != expected || stored != bundle.canonical_bytes() {
                return Err(CommandError::Format);
            }
            Ok(Some((receipt, bundle)))
        }
        _ => Err(CommandError::Format),
    }
}
