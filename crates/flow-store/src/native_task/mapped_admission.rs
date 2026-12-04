//! Private storage for the checked sparse fixture. No mapped dispatch authority.

use super::*;

pub(super) const RUN_PREFIX: &str = "mapped-run-v1:";

#[cfg(feature = "sqlite-mapped-claim-candidate")]
const CLAIM_ROW: &str = "origin_required = 1 AND executable_origin IS NULL
    AND scope_count = 1 AND retry_safe = 0 AND predecessors = '[]'
    AND placement IS NULL AND deadline_at_ms IS NULL
    AND retry_delay_ms IS NULL AND retry_max IS NULL AND retry_exponential IS NULL
    AND required_outputs IS NULL AND preview_materialization_assets IS NULL
    AND capture_contract IS NULL AND consumption_contract IS NULL
    AND protected_binding IS NULL AND protected_consumption IS NULL
    AND NOT gated_dispatch AND gated_recipe IS NULL AND NOT once_only
    AND combined_plan IS NULL AND NOT named_only AND named_returns IS NULL
    AND ((epoch = 0 AND state = 'ready') OR (epoch = 1 AND state IN ('claimed','held')))";

#[cfg(feature = "sqlite-mapped-claim-candidate")]
fn claim_row() -> std::borrow::Cow<'static, str> {
    if cfg!(feature = "sqlite-mapped-result-candidate") {
        CLAIM_ROW
            .replace("'claimed','held'", "'claimed','held','accepted'")
            .into()
    } else {
        CLAIM_ROW.into()
    }
}

#[cfg(all(test, feature = "sqlite-mapped-result-candidate"))]
pub(super) use binding::claim_fixture::PreparedMappedResult;
#[cfg(test)]
pub(super) use binding::claim_fixture::VerifiedMappedBinding;
#[cfg(feature = "sqlite-mapped-claim-candidate")]
pub(super) use binding::validate_attachment;

pub(super) fn schema() -> Result<String> {
    // Keep format 70's schema unchanged. Use the existing origin guard bit
    // without interpreting format 73's separate binding as a preview pin.
    const OLD: &str = "CHECK (origin_required = (executable_origin IS NOT NULL) AND
        (origin_required = 0 OR (length(executable_origin) BETWEEN 1 AND 8192
        AND run = 'local-preview-v1' AND definition = revision AND epoch <= 1)))";
    if SCHEMA.matches(OLD).count() != 1 {
        return Err(CommandError::Format);
    }
    let original = &OLD["CHECK (".len()..OLD.len() - 1];
    #[cfg(not(feature = "sqlite-mapped-claim-candidate"))]
    let mapped = "origin_required = 1 AND executable_origin IS NULL
        AND epoch = 0 AND state = 'ready' AND scope_count > 0";
    #[cfg(feature = "sqlite-mapped-claim-candidate")]
    let mapped = claim_row();
    let check = format!(
        "CHECK (CASE WHEN run GLOB '{RUN_PREFIX}*' THEN
        {mapped}
        ELSE {original} END)"
    );
    let mut schema = SCHEMA.replacen(OLD, &check, 1);
    schema.push_str(include_str!("mapped_admission.sql"));
    #[cfg(feature = "sqlite-mapped-claim-candidate")]
    schema.push_str(include_str!("mapped_claim.sql"));
    #[cfg(feature = "sqlite-mapped-result-candidate")]
    {
        for (before, after) in [
            ("AND NEW.state = 'held' AND a.state = 'held'))",
             "AND ((NEW.state = 'held' AND a.state = 'held') OR
                   (NEW.state = 'accepted' AND a.state = 'accepted'))))"),
            ("(NEW.state = 'held' AND NEW.deadline IS OLD.deadline))",
             "(NEW.state = 'held' AND NEW.deadline IS OLD.deadline) OR
              (NEW.state = 'accepted' AND NEW.deadline IS OLD.deadline AND EXISTS (
                  SELECT 1 FROM accepted b JOIN write_reservation r USING (run,revision,task,epoch)
                  WHERE (b.run,b.revision,b.task,b.epoch) = (OLD.run,OLD.revision,OLD.task,OLD.epoch)
                  AND b.succeeded = 1 AND r.released = 1)))"),
        ] {
            if schema.matches(before).count() != 1 {
                return Err(CommandError::Format);
            }
            schema = schema.replacen(before, after, 1);
        }
        schema.push_str(include_str!("mapped_result.sql"));
    }
    Ok(schema)
}

// No other crate can mint the private handoff or call the writer. The
// candidate has no non-test caller until separately reviewed authentication
// can hand it the checked input in process.
#[allow(
    dead_code,
    reason = "private candidate exercised by the checked fixture only"
)]
mod binding {
    use super::*;
    use flow_model::{
        Limits,
        identity::{blob_digest, canonical},
        protected_admission::{StableKey, WriteScope, WriteSet},
    };
    use serde::Deserialize;
    use serde_json::Value;

    #[cfg(feature = "sqlite-mapped-claim-candidate")]
    mod persistent;
    #[cfg(feature = "sqlite-mapped-claim-candidate")]
    pub(in crate::native_task) use persistent::validate_attachment;
    #[cfg(feature = "sqlite-mapped-result-candidate")]
    mod result;

    pub(super) const LIMITS: Limits = Limits {
        bytes: 16_384,
        depth: 48,
        nodes: 4096,
        integer_digits: 20,
    };
    const FORMAT: &str = "rustflow/private-mapped-admission-input/v1";

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Destination {
        namespace: String,
        resource: String,
    }

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Origin {
        format: String,
        invocation: Invocation,
        loader: Value,
        binding: Value,
        pins: Value,
        destination: Destination,
    }

    /// Construct only from the authenticated fixture loader's exact readback.
    /// These storage checks do not authenticate an untrusted JSON document.
    pub(crate) struct CheckedMappedInput<'a> {
        exact: &'a [u8],
        invocation: Invocation,
        writes: WriteSet,
    }

    fn domain_digest(domain: &str, value: &Value) -> Result<String> {
        let mut preimage = domain.as_bytes().to_vec();
        preimage.push(0);
        preimage.extend(canonical(value, LIMITS).map_err(|_| Rejection::Invalid)?);
        Ok(blob_digest(&preimage))
    }

    impl<'a> CheckedMappedInput<'a> {
        pub(crate) fn from_authenticated(exact: &'a [u8]) -> Result<Self> {
            flow_model::json::validate_canonical(exact, LIMITS).map_err(|_| Rejection::Invalid)?;
            let Origin {
                format,
                invocation,
                loader,
                binding,
                pins,
                destination,
            } = serde_json::from_slice(exact).map_err(|_| Rejection::Invalid)?;
            require(
                format == FORMAT
                    && invocation.is_valid()
                    && invocation.id.run == local_preview::RUN
                    && invocation.id.task == "down"
                    && invocation.definition == invocation.id.revision
                    && invocation.loss_policy == LossPolicy::Hold
                    && invocation.output_contract == local_preview::output_contract()
                    && invocation.id.revision
                        == domain_digest("rustflow/private-mapped-loader/v1", &loader)?
                    && invocation.inputs
                        == domain_digest("rustflow/private-mapped-inputs/v1", &binding)?
                    && binding["pins_digest"]
                        == blob_digest(&canonical(&pins, LIMITS).map_err(|_| Rejection::Invalid)?),
            )?;
            let key = |value| StableKey::new(value).map_err(|_| Rejection::Invalid);
            let writes = WriteSet::new(
                key(&destination.namespace)?,
                &[WriteScope::Resource(key(&destination.resource)?)],
            )
            .map_err(|_| Rejection::Invalid)?;
            Ok(Self {
                exact,
                invocation,
                writes,
            })
        }

        pub(super) fn invocation(
            &self,
            deployment: &Deployment,
            operation: &StableKey,
        ) -> Invocation {
            let mut invocation = self.invocation.clone();
            // Stable run, independent of caller-controlled origin/loader pins.
            // Each field is a bounded ASCII key without NUL.
            let identity = format!(
                "rustflow/private-mapped-run/v1\0{}\0{}\0{}",
                deployment.namespace,
                deployment.incarnation,
                operation.as_str(),
            );
            invocation.id.run = format!("{RUN_PREFIX}{}", blob_digest(identity.as_bytes()));
            invocation
        }
    }

    impl SqliteTaskStore {
        /// Record one guarded binding, never an attempt or a reservation.
        pub(crate) fn admit_checked_mapped(
            &mut self,
            expected: &Deployment,
            operation: &StableKey,
            checked: &CheckedMappedInput<'_>,
        ) -> Result<InvocationId> {
            self.write(|tx, deployment| {
                executable_origin::require_deployment(deployment, expected)?;
                require(checked.writes.namespace().as_str() == deployment.namespace)?;
                let invocation = checked.invocation(deployment, operation);
                let id = &invocation.id;
                let bound = tx
                    .query_row(
                        "SELECT namespace, incarnation, run, revision, task, checked_input
                         FROM mapped_admission WHERE operation = ?1",
                        [operation.as_str()],
                        |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?,
                            InvocationId { run: r.get(2)?, revision: r.get(3)?, task: r.get(4)? },
                            r.get::<_, Vec<u8>>(5)?)),
                    )
                    .optional()?;
                if let Some((namespace, incarnation, bound_id, exact)) = bound {
                    if namespace != expected.namespace || incarnation != expected.incarnation
                        || &bound_id != id || exact != checked.exact
                    {
                        return Err(Rejection::Conflict.into());
                    }
                    #[cfg(feature = "sqlite-mapped-claim-candidate")]
                    persistent::validate_join(tx, deployment, &invocation, &checked.writes)?;
                    #[cfg(not(feature = "sqlite-mapped-claim-candidate"))]
                    {
                    let stored = read_invocation(tx, id)?.ok_or(CommandError::Format)?;
                    if stored.invocation != invocation || stored.epoch != 0 || stored.state != "ready"
                        || !executable_origin::guarded(tx, id)?
                        || !write_scope::matches_declaration(tx, id, Some(&checked.writes))?
                    {
                        return Err(CommandError::Format);
                    }
                    }
                    return Ok(bound_id);
                }

                Self::prepare_bound_submission(
                    &invocation, None, &[], Some(&checked.writes), None,
                    Some(placement::CompletionPin::MappedAdmission),
                )?(tx, deployment)?;
                // The common declaration is already present, but invisible
                // outside this transaction. Any refusal rolls it back with
                // the invocation. The peer check excludes that exact new row.
                if write_scope::check_claim(tx, id)? != Some(true)
                    || write_scope::has_queued_overlap(tx, id)?
                {
                    return Err(Rejection::Conflict.into());
                }
                if tx.execute(
                    "INSERT INTO mapped_admission (operation,namespace,incarnation,run,revision,task,checked_input)
                     VALUES (?1,?2,?3,?4,?5,?6,?7)",
                    params![operation.as_str(), deployment.namespace, deployment.incarnation,
                        id.run, id.revision, id.task, checked.exact],
                )? != 1 {
                    return Err(CommandError::Format);
                }
                Ok(id.clone())
            })
        }
    }

    #[cfg(test)]
    pub(in crate::native_task) mod claim_fixture;
    #[cfg(test)]
    mod tests;
}
