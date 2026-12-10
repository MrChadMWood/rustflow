//! Owner-authorized exact mapped admission and fixed scalar projection.

use super::*;

pub(super) const RUN_PREFIX: &str = "mapped-run-v1:";

const CLAIM_ROW: &str = "origin_required = 1 AND executable_origin IS NULL
    AND scope_count = 1 AND retry_safe = 0 AND predecessors = '[]'
    AND placement IS NULL AND deadline_at_ms IS NULL
    AND retry_delay_ms IS NULL AND retry_max IS NULL AND retry_exponential IS NULL
    AND required_outputs IS NULL AND preview_materialization_assets IS NULL
    AND capture_contract IS NULL AND consumption_contract IS NULL
    AND protected_binding IS NULL AND protected_consumption IS NULL
    AND NOT gated_dispatch AND gated_recipe IS NULL AND NOT once_only
    AND combined_plan IS NULL AND NOT named_only AND named_returns IS NULL
    AND ((epoch = 0 AND state = 'ready') OR (epoch = 1 AND state IN ('claimed','held','accepted')))";

pub use binding::authority::{MappedState, OwnerMappedInput};
pub(super) use binding::authority::{PreparedMappedResult, VerifiedMappedBinding};
pub(super) use binding::validate_attachment;

pub(super) fn schema(mut schema: String) -> Result<String> {
    // Extend the shared DDL without treating a mapped binding as a preview pin.
    const OLD: &str = "CHECK (origin_required = (executable_origin IS NOT NULL) AND
        (origin_required = 0 OR (length(executable_origin) BETWEEN 1 AND 8192
        AND run = 'local-preview-v1' AND definition = revision AND epoch <= 1)))";
    if schema.matches(OLD).count() != 1 {
        return Err(CommandError::Format);
    }
    let original = &OLD["CHECK (".len()..OLD.len() - 1];
    let check = format!(
        "CHECK (CASE WHEN run GLOB '{RUN_PREFIX}*' THEN
        {CLAIM_ROW}
        ELSE {original} END)"
    );
    schema = schema.replacen(OLD, &check, 1);
    schema.push_str(include_str!("mapped_admission.sql"));
    schema.push_str(include_str!("mapped_claim.sql"));
    schema.push_str(include_str!("mapped_result.sql"));
    Ok(schema)
}

mod binding {
    use super::*;
    use flow_model::{
        Limits,
        identity::{blob_digest, canonical},
        protected_admission::{StableKey, WriteScope, WriteSet},
    };
    use serde::Deserialize;
    use serde_json::Value;

    pub(super) mod authority;
    mod persistent;
    pub(in crate::native_task) use persistent::validate_attachment;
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

    /// Construct only from the independently approved loader's exact readback.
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
                    && binding["accepted_input"]["value_digest"]
                        .as_str()
                        .is_some_and(valid_digest)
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
                    persistent::validate_join(tx, deployment, &invocation, &checked.writes)?;
                    return Ok(bound_id);
                }
                // The local preview API owns a single ordinary DAG database.
                // Preserve its whole-graph verification rather than hiding foreign invocations.
                if tx.query_row(
                    "SELECT EXISTS (SELECT 1 FROM invocation WHERE run = ?1)",
                    [local_preview::RUN],
                    |r| r.get::<_, bool>(0),
                )? {
                    return Err(Rejection::Conflict.into());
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
