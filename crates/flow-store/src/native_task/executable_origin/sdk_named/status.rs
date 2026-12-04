use super::super::super::{local_named_input, named_returns, ordinary_object};
use super::*;
use flow_model::result_bundle::ResultBundle;

const PIN_LIMITS: Limits = Limits {
    bytes: MAX_PIN_BYTES,
    depth: 32,
    nodes: MAX_PIN_BYTES,
    integer_digits: 20,
};

/// Confirmed acceptance metadata only. A missing receipt is unresolved; it
/// is not a claimability check, a proof of non-start, or a retry permission.
#[doc(hidden)]
pub struct SdkNamedStatus {
    pub producer: Option<(Receipt, NamedReturnBundle)>,
    pub consumer: Option<(Receipt, ResultBundle)>,
    pub input: LocalNamedInput,
    pub consumer_codec: ObjectCodec,
}

impl SqliteTaskStore {
    /// Inspect the original pair in one SQLite snapshot, without reopening
    /// source or CAS. The trusted caller supplies both original invocation
    /// IDs and the deployment from its retained execution binding, not from
    /// an untrusted request or a search for matching tasks in this database.
    /// A conflicting binding or receipt refuses; it is not an empty result.
    /// Confirmation does not attest present artifact availability.
    #[doc(hidden)]
    pub fn read_sdk_named_status(
        &self,
        expected: &Deployment,
        producer: &InvocationId,
        consumer: &InvocationId,
    ) -> Result<SdkNamedStatus> {
        require_deployment(&self.deployment, expected)?;
        require(
            producer.is_valid()
                && consumer.is_valid()
                && producer.run == RUN
                && consumer.run == RUN
                && producer.revision == consumer.revision
                && producer.task != consumer.task,
        )?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, expected)?;
        let origin = read_origin(&tx, producer, consumer)?;
        let up = read_invocation(&tx, producer)?.ok_or(Rejection::Conflict)?;
        let down = read_invocation(&tx, consumer)?.ok_or(Rejection::Conflict)?;
        if !matches_named_in_state(
            &tx,
            &origin.producer,
            &origin.contract,
            &origin.consumer,
            &origin.input,
            &origin.canonical,
            phase(&up)?,
            Some(phase(&down)?),
        )? {
            return Err(Rejection::Conflict.into());
        }
        let producer = original_receipt(&tx, expected, &up)?
            .map(|receipt| -> Result<_> {
                let (retained, bundle) = named_returns::read_accepted(
                    &tx,
                    &receipt.completion.commit,
                    &expected.namespace,
                )?
                .ok_or(Rejection::Conflict)?;
                if retained != receipt {
                    return Err(Rejection::Conflict.into());
                }
                Ok((receipt, bundle))
            })
            .transpose()?;
        let consumer = original_receipt(&tx, expected, &down)?
            .map(|receipt| -> Result<_> {
                let (producer, _) = producer.as_ref().ok_or(Rejection::Conflict)?;
                let resolved = origin.input.resolve(
                    &tx,
                    &[PredecessorEvidence {
                        task: up.invocation.id.task.clone(),
                        commit: producer.completion.commit.clone(),
                        outcome: producer.completion.outcome.clone(),
                    }],
                )?;
                if &resolved.receipt != producer {
                    return Err(Rejection::Conflict.into());
                }
                let complete = &receipt.completion;
                origin
                    .input
                    .verify_admission_link(&tx, &complete.fence, &resolved)?;
                local_named_input::verify_link(
                    &tx,
                    &complete.commit,
                    &origin.input.canonical_link(complete, &resolved)?,
                )?;
                let bundle = self
                    .read_bundle(&tx, &complete.commit)?
                    .ok_or(Rejection::Conflict)?;
                require(
                    ordinary_object::matches_success(&bundle, Some(&origin.consumer_codec))
                        && bundle.outcome_digest() == complete.outcome,
                )?;
                Ok((receipt, bundle))
            })
            .transpose()?;
        tx.commit()?;
        Ok(SdkNamedStatus {
            producer,
            consumer,
            input: origin.input,
            consumer_codec: origin.consumer_codec,
        })
    }
}

fn read_origin(
    tx: &Connection,
    producer: &InvocationId,
    consumer: &InvocationId,
) -> Result<SdkNamedOrigin> {
    let pin: Option<Vec<u8>> = tx
        .query_row(
            "SELECT executable_origin FROM invocation WHERE (run,revision,task) = (?1,?2,?3)
             AND origin_required = 1 AND length(executable_origin) BETWEEN 1 AND ?4",
            params![
                producer.run,
                producer.revision,
                producer.task,
                MAX_PIN_BYTES as u32
            ],
            |row| row.get(0),
        )
        .optional()?;
    let pin = pin.ok_or(Rejection::Conflict)?;
    if blob_digest(&pin) != producer.revision {
        return Err(Rejection::Conflict.into());
    }
    let wire: serde_json::Value = serde_json::from_slice(&pin).map_err(|_| CommandError::Format)?;
    let Some([format, evidence]) = wire.as_array().map(Vec::as_slice) else {
        return Err(CommandError::Format);
    };
    if format.as_str() != Some(FORMAT)
        || !identity::canonical_matches(&wire, &pin, PIN_LIMITS)
            .map_err(|_| CommandError::Format)?
    {
        return Err(CommandError::Format);
    }
    let origin = SdkNamedOrigin::from_evidence(pin, evidence, PIN_LIMITS)?;
    if &origin.producer.id != producer || &origin.consumer.id != consumer {
        return Err(Rejection::Conflict.into());
    }
    Ok(origin)
}

fn phase(stored: &StoredInvocation) -> Result<(i64, &str)> {
    match (stored.epoch, stored.state.as_str()) {
        phase @ ((0, "ready" | "cancelled")
        | (1, "claimed" | "held" | "cancel_held" | "accepted")) => Ok(phase),
        _ => Err(Rejection::Conflict.into()),
    }
}

fn original_receipt(
    tx: &Connection,
    expected: &Deployment,
    stored: &StoredInvocation,
) -> Result<Option<Receipt>> {
    let id = &stored.invocation.id;
    // This is a unique invocation lookup, not a latest-result or successful
    // result search. Check for conflicting evidence even before acceptance.
    let commit: Option<String> = tx
        .query_row(
            "SELECT commit_id FROM accepted WHERE (run,revision,task) = (?1,?2,?3)",
            params![id.run, id.revision, id.task],
            |row| row.get(0),
        )
        .optional()?;
    if stored.state != "accepted" && commit.is_none() {
        return Ok(None);
    }
    let commit = commit
        .filter(|key| valid_key(key))
        .ok_or(Rejection::Conflict)?;
    let receipt = lookup(tx, &expected.namespace, &commit)?.ok_or(Rejection::Conflict)?;
    let complete = &receipt.completion;
    if stored.state != "accepted"
        || complete.status != OutcomeStatus::Succeeded
        || &complete.fence.invocation != id
        || &complete.fence.deployment != expected
        || complete.fence.epoch != 1
        || commit != format!("local:{}", complete.fence.attempt)
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(Some(receipt))
}

#[cfg(test)]
mod tests;
