//! Private enabling contract for a single native sensor admission owner.
//! This is not an authenticator or a durable authority store.

use super::*;

/// The native owner serializes issue, revoke and completion for this scope.
/// It must exclusively mediate writes for this sensor, including denying
/// detached acceptance and raw access to the format-77 writer.
pub(in crate::native_task::trigger) struct Authority<'a> {
    deployment: &'a Deployment,
    trigger: &'a str,
    last_generation: u64,
    current: Option<EvaluatorSelection<'a>>,
}

impl<'a> Authority<'a> {
    /// Starts from a trusted vacant head (including its retained high-water
    /// mark), not from a missing or unauthenticated authority record.
    pub fn vacant(deployment: &'a Deployment, trigger: &'a str, last_generation: u64) -> Self {
        Self {
            deployment,
            trigger,
            last_generation,
            current: None,
        }
    }

    /// Fixture transition. A deployed owner must durably retain the complete
    /// historical input and publish the new head before serving this grant.
    pub fn issue(&mut self, input: SelectionInput<'a>) -> Result<(u64, Invocation)> {
        if self.current.is_some()
            || input.deployment != self.deployment
            || input.trigger != self.trigger
        {
            return Err(Rejection::Conflict.into());
        }
        let generation = self
            .last_generation
            .checked_add(1)
            .ok_or(Rejection::Invalid)?;
        let selection = EvaluatorSelection::check_with_generation(input, Some(generation))?;
        let invocation = selection.invocation().clone();
        self.current = Some(selection);
        self.last_generation = generation;
        Ok((generation, invocation))
    }

    /// Compare and revoke the exact head, so a delayed revoke cannot revoke
    /// its replacement. Revocation does not grant a retry or cancel a lease.
    pub fn revoke(&mut self, expected: &Invocation) -> Result<()> {
        if self.current.as_ref().map(EvaluatorSelection::invocation) != Some(expected) {
            return Err(Rejection::Stale.into());
        }
        self.current = None;
        Ok(())
    }

    /// The worker supplies only its invocation and fenced result, never the
    /// policy. The exclusive owner keeps this head stable through SQL COMMIT.
    pub fn complete(
        &mut self,
        store: &mut SqliteTaskStore,
        offered: &Invocation,
        completion: &Completion,
        bundle: &ResultBundle,
        cas: &LocalArtifacts,
        deadline: Instant,
    ) -> Result<Receipt> {
        let selection = self.current.as_ref().ok_or(Rejection::Stale)?;
        if selection.invocation() != offered {
            return Err(Rejection::Stale.into());
        }
        selection.complete(store, offered, completion, bundle, cas, deadline)
    }
}

/// Recover from the exact historical issue inputs. No live head, CAS, or
/// authority to complete a previously unaccepted command.
pub(in crate::native_task::trigger) fn replay(
    store: &mut SqliteTaskStore,
    generation: u64,
    original: SelectionInput<'_>,
    completion: &Completion,
    bundle: &ResultBundle,
) -> Result<Receipt> {
    EvaluatorSelection::check_with_generation(original, Some(generation))?
        .replay(store, completion, bundle)
}
