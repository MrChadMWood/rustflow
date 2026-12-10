//! The checked mapped binding rejoins owner authority to one native attempt.
use super::*;
use crate::native_task::local_named_attempt::Authority;
use flow_model::result_bundle::ResultBundle;

/// The passive state of an admitted owner-pinned operation. It does not grant
/// a lease, a replacement, or authority to submit another result.
#[derive(Debug, PartialEq, Eq)]
pub enum MappedState {
    Ready,
    Dispatched,
    Held { attempt: String, generation: i64 },
    Accepted(Receipt),
}

/// One checked sparse input approved by the trusted deployment owner. The
/// owner must obtain the digest from independent loader verification, never
/// derive it from the offered bytes. This in-process operation does not take
/// caller authority from a document, a worker registration, or an invocation ID.
pub struct OwnerMappedInput<'a> {
    verifier: MappedVerifier<'a>,
    deployment: &'a Deployment,
    operation: &'a StableKey,
}

impl<'a> OwnerMappedInput<'a> {
    /// Bind the exact offered loader readback to independently approved pins.
    pub fn new(
        deployment: &'a Deployment,
        operation: &'a StableKey,
        configured_writes: WriteSet,
        approved_digest: &str,
        exact: &'a [u8],
    ) -> Result<Self> {
        require(exact.len() <= LIMITS.bytes)?;
        if blob_digest(exact) != approved_digest {
            return Err(Rejection::Conflict.into());
        }
        let fresh = CheckedMappedInput::from_authenticated(exact)?;
        if fresh.writes != configured_writes
            || configured_writes.namespace().as_str() != deployment.namespace
        {
            return Err(Rejection::Conflict.into());
        }
        Ok(Self {
            verifier: MappedVerifier {
                fresh,
                configured_writes,
            },
            deployment,
            operation,
        })
    }

    /// Durably retain the exact plan without claiming an attempt.
    pub fn admit(&self, store: &mut SqliteTaskStore) -> Result<InvocationId> {
        require_stock(store)?;
        store.admit_checked_mapped(self.deployment, self.operation, &self.verifier.fresh)
    }

    /// Read the original operation with the independently approved input.
    pub fn inspect(&self, store: &SqliteTaskStore) -> Result<MappedState> {
        require_stock(store)?;
        let tx = store.conn.unchecked_transaction()?;
        executable_origin::require_deployment(store.deployment(), self.deployment)?;
        let state = self
            .verifier
            .inspect_exact(&tx, self.deployment, self.operation)?;
        tx.commit()?;
        Ok(state)
    }

    /// Run the fixed scalar projection of the checked canonical text. This
    /// does not load user code or contact a destination. A prior dispatch or
    /// hold returns only its history; neither can claim again.
    pub fn project(&self, store: &mut SqliteTaskStore, selected: &[u8]) -> Result<MappedState> {
        let value = result::selected_value(self.verifier.fresh.exact, selected)?;
        let state = self.inspect(store)?;
        if state != MappedState::Ready {
            return Ok(state);
        }
        let worker = store.register_worker("owner-mapped-projection")?;
        let binding = self
            .verifier
            .binding(self.deployment, self.operation, &worker);
        let Some(admission) = binding.claim_native(store, 60_000)? else {
            return self.inspect(store);
        };
        let history = persistent::validate_join(
            &store.conn,
            self.deployment,
            &binding.invocation,
            &self.verifier.configured_writes,
        )?
        .ok_or(CommandError::Format)?;
        let result =
            PreparedMappedResult::new(binding, admission.fence, history.generation, value)?;
        result.accept(store).map(MappedState::Accepted)
    }
}

impl SqliteTaskStore {
    /// Passive inspection for a trusted owner reference to the original deployment
    /// and operation. Retained bytes are only provenance; this returns no claim
    /// or projection authority and does not require the original loader to run.
    pub fn inspect_owner_mapped(
        &self,
        deployment: &Deployment,
        operation: &StableKey,
    ) -> Result<Option<MappedState>> {
        require_stock(self)?;
        executable_origin::require_deployment(self.deployment(), deployment)?;
        let tx = self.conn.unchecked_transaction()?;
        let retained = tx
            .query_row(
                "SELECT run,revision,task,checked_input FROM mapped_admission
                 WHERE operation = ?1 AND namespace = ?2 AND incarnation = ?3",
                params![
                    operation.as_str(),
                    deployment.namespace,
                    deployment.incarnation
                ],
                |row| Ok((read_id(row)?, row.get::<_, Vec<u8>>(3)?)),
            )
            .optional()?;
        let state = retained
            .as_ref()
            .map(|(id, exact)| {
                let fresh = CheckedMappedInput::from_authenticated(exact)
                    .map_err(|_| CommandError::Format)?;
                let invocation = fresh.invocation(deployment, operation);
                if &invocation.id != id {
                    return Err(CommandError::Format);
                }
                inspect_history(&tx, deployment, &invocation, &fresh.writes)
            })
            .transpose()?;
        tx.commit()?;
        Ok(state)
    }
}

fn inspect_history(
    tx: &Connection,
    deployment: &Deployment,
    invocation: &Invocation,
    writes: &WriteSet,
) -> Result<MappedState> {
    let history = persistent::validate_join(tx, deployment, invocation, writes)?;
    Ok(match history {
        None => MappedState::Ready,
        Some(h) if h.held => MappedState::Held {
            attempt: h.attempt,
            generation: h.generation,
        },
        Some(h) if h.accepted => {
            let (receipt, _) = result::terminal(tx, deployment, &invocation.id, &h)?
                .ok_or(CommandError::Format)?;
            MappedState::Accepted(receipt)
        }
        Some(_) => MappedState::Dispatched,
    })
}

fn require_stock(_store: &SqliteTaskStore) -> Result<()> {
    #[cfg(test)]
    if !matches!(_store.schema, NativeSchema::Configured) {
        return Err(CommandError::Format);
    }
    Ok(())
}

pub(super) struct MappedVerifier<'a> {
    pub(super) fresh: CheckedMappedInput<'a>,
    pub(super) configured_writes: WriteSet,
}

pub(in crate::native_task) struct VerifiedMappedBinding<'a> {
    pub(super) deployment: &'a Deployment,
    pub(super) worker: &'a str,
    pub(super) invocation: Invocation,
    pub(super) verifier: &'a MappedVerifier<'a>,
    operation: &'a StableKey,
}

impl MappedVerifier<'_> {
    fn inspect_exact(
        &self,
        tx: &Connection,
        deployment: &Deployment,
        operation: &StableKey,
    ) -> Result<MappedState> {
        let invocation = self.fresh.invocation(deployment, operation);
        self.check_exact_binding(tx, deployment, operation, &invocation.id)?;
        inspect_history(tx, deployment, &invocation, &self.configured_writes)
    }

    fn binding<'a>(
        &'a self,
        deployment: &'a Deployment,
        operation: &'a StableKey,
        worker: &'a str,
    ) -> VerifiedMappedBinding<'a> {
        VerifiedMappedBinding {
            operation,
            deployment,
            worker,
            invocation: self.fresh.invocation(deployment, operation),
            verifier: self,
        }
    }

    #[cfg(test)]
    pub(super) fn verify<'a>(
        &'a self,
        store: &SqliteTaskStore,
        deployment: &'a Deployment,
        operation: &'a StableKey,
        worker: &'a str,
    ) -> Result<VerifiedMappedBinding<'a>> {
        executable_origin::require_deployment(store.deployment(), deployment)?;
        let binding = self.binding(deployment, operation, worker);
        let tx = store.conn.unchecked_transaction()?;
        require_active(&tx, deployment)?;
        placement::registered_slot(&tx, deployment, worker)?;
        binding.check_first_claim(&tx, deployment, &binding.invocation.id, worker)?;
        tx.commit()?;
        Ok(binding)
    }

    fn check_exact_binding(
        &self,
        conn: &Connection,
        deployment: &Deployment,
        operation: &StableKey,
        id: &InvocationId,
    ) -> Result<()> {
        let exact: Option<Vec<u8>> = conn
            .query_row(
                "SELECT checked_input FROM mapped_admission
             WHERE operation = ?1 AND (namespace,incarnation) = (?2,?3)
                AND (run,revision,task) = (?4,?5,?6)",
                params![
                    operation.as_str(),
                    deployment.namespace,
                    deployment.incarnation,
                    id.run,
                    id.revision,
                    id.task
                ],
                |r| r.get(0),
            )
            .optional()?;
        if exact.as_deref() != Some(self.fresh.exact)
            || self.fresh.writes != self.configured_writes
            || self.configured_writes.namespace().as_str() != deployment.namespace
            || !write_scope::matches_declaration(conn, id, Some(&self.configured_writes))?
        {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
    }
}

impl VerifiedMappedBinding<'_> {
    pub(super) fn check_exact_binding(
        &self,
        conn: &Connection,
        deployment: &Deployment,
        id: &InvocationId,
        worker: &str,
    ) -> Result<()> {
        executable_origin::require_deployment(deployment, self.deployment)?;
        if id != &self.invocation.id || self.worker != worker {
            return Err(Rejection::Conflict.into());
        }
        self.verifier
            .check_exact_binding(conn, deployment, self.operation, id)
    }

    pub(in crate::native_task) fn check_first_claim(
        &self,
        conn: &Connection,
        deployment: &Deployment,
        id: &InvocationId,
        worker: &str,
    ) -> Result<()> {
        self.check_exact_binding(conn, deployment, id, worker)?;
        if persistent::validate_join(
            conn,
            deployment,
            &self.invocation,
            &self.verifier.configured_writes,
        )?
        .is_some()
        {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
    }

    pub(super) fn claim_native(
        &self,
        store: &mut SqliteTaskStore,
        lease_ms: u32,
    ) -> Result<Option<Admission>> {
        store.claim_inner(
            &self.invocation.id,
            self.worker,
            lease_ms,
            None,
            None,
            protected::ClaimRoute::Mapped(self),
        )
    }
}

pub(in crate::native_task) struct PreparedMappedResult<'a> {
    binding: VerifiedMappedBinding<'a>,
    pub(super) generation: i64,
    pub(super) command: Completion,
    pub(super) bundle: ResultBundle,
}

impl<'a> PreparedMappedResult<'a> {
    pub(super) fn new(
        binding: VerifiedMappedBinding<'a>,
        fence: Fence,
        generation: i64,
        value: i64,
    ) -> Result<Self> {
        let bundle = result::bundle(&binding.deployment.namespace, value)?;
        let command = result::command(fence, generation, binding.verifier.fresh.exact, &bundle)?;
        Ok(Self {
            binding,
            generation,
            command,
            bundle,
        })
    }

    pub(in crate::native_task) fn check(
        &self,
        tx: &Connection,
        command: &Completion,
        bundle: Option<&ResultBundle>,
    ) -> Result<()> {
        if command != &self.command || bundle != Some(&self.bundle) {
            return Err(Rejection::Conflict.into());
        }
        let fence = &command.fence;
        let deployment = &fence.deployment;
        let binding = &self.binding;
        binding.check_exact_binding(
            tx,
            deployment,
            &fence.invocation,
            &fence.worker_incarnation,
        )?;
        let history = persistent::validate_join(
            tx,
            deployment,
            &binding.invocation,
            &binding.verifier.configured_writes,
        )?
        .ok_or(Rejection::Stale)?;
        if history.attempt != fence.attempt
            || history.worker != fence.worker_incarnation
            || history.generation != self.generation
        {
            return Err(Rejection::Conflict.into());
        }
        if history.held || history.accepted {
            return Err(Rejection::Stale.into());
        }
        let slot = placement::registered_slot(tx, deployment, binding.worker)?;
        placement::check_claim(tx, &binding.invocation, None, binding.worker, &slot)?;
        Ok(())
    }

    pub(super) fn accept(self, store: &mut SqliteTaskStore) -> Result<Receipt> {
        store.complete_with(
            &self.command,
            Some(&self.bundle),
            None,
            None,
            false,
            None,
            Some(Authority::MappedResult(&self)),
        )
    }
}
