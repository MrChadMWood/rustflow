use super::super::{
    super::local_named_input::{ResolvedInput, verify_origin_input},
    NamedConsumerOrigin,
};
use super::*;
use flow_model::{
    artifact_ref::ArtifactRef,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use std::io::Seek;

pub struct SdkConsumerAttempt<'a> {
    origin: &'a SdkNamedOrigin,
    admission: Admission,
    resolved: ResolvedInput,
}

pub struct SdkConsumerStages<'a> {
    attempt: SdkConsumerAttempt<'a>,
    output: File,
}

pub struct SdkConsumerResult<'a> {
    attempt: SdkConsumerAttempt<'a>,
    bundle: ResultBundle,
}

impl<'a> SdkConsumerAttempt<'a> {
    pub fn argument(&self) -> (&Receipt, &ObjectCodec, &ArtifactRef) {
        (
            &self.resolved.receipt,
            &self.resolved.codec,
            &self.resolved.reference,
        )
    }

    /// Read back the exact original claim and selected input, with no writer
    /// extent or permission granted. Callers must recheck at release.
    #[cfg(feature = "named-decoder-fixture")]
    #[doc(hidden)]
    pub fn verify_against(
        &self,
        native: &SqliteTaskStore,
        prepared: &SdkNamedOrigin,
    ) -> Result<SdkNamedProducerEvidence<'_>> {
        self.verify_prepared(native, prepared)
    }

    fn verify_prepared(
        &self,
        native: &SqliteTaskStore,
        prepared: &SdkNamedOrigin,
    ) -> Result<SdkNamedProducerEvidence<'_>> {
        require(self.origin.canonical == prepared.canonical)?;
        self.verify(native)
    }

    fn verify(&self, native: &SqliteTaskStore) -> Result<SdkNamedProducerEvidence<'_>> {
        let tx = native.conn.unchecked_transaction()?;
        require_active(&tx, &native.deployment)?;
        let fence = &self.admission.fence;
        let lease = active_deadline(&tx, &native.deployment, fence, now(&tx)?)?;
        submission::registered_slot(&tx, &fence.deployment, &fence.worker_incarnation)?;
        if !self.origin.matches_consumer_phase(&tx, (1, "claimed"))? {
            return Err(Rejection::Conflict.into());
        }
        verify_origin_input(&tx, &self.origin.input, &self.admission, &self.resolved)?;
        tx.commit()?;
        Ok(SdkNamedProducerEvidence {
            fence,
            lease_until_ms: lease.expires_at_ms,
            origin_pin: &self.origin.canonical,
        })
    }

    pub fn lend(
        self,
        native: &SqliteTaskStore,
        prepared: &SdkNamedOrigin,
    ) -> Result<(SdkConsumerStages<'a>, File)> {
        use rustix::fs::{self, MemfdFlags};
        self.verify_prepared(native, prepared)?;
        let failure = || CommandError::Artifact(Error("NAMED_STAGE_CREATE"));
        let output = File::from(
            fs::memfd_create(
                "rustflow-named-result",
                MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING,
            )
            .map_err(|_| failure())?,
        );
        crate::ordinary_output_stage::prepare(&output, self.origin.consumer_codec.max_bytes)
            .map_err(|_| failure())?;
        let writer = output.try_clone().map_err(CommandError::Io)?;
        self.verify(native)?;
        Ok((
            SdkConsumerStages {
                attempt: self,
                output,
            },
            writer,
        ))
    }
}

impl<'a> SdkConsumerStages<'a> {
    pub fn verify(&self, native: &SqliteTaskStore) -> Result<SdkNamedProducerEvidence<'_>> {
        self.attempt.verify(native)
    }

    pub fn argument(&self) -> (&Receipt, &ObjectCodec, &ArtifactRef) {
        self.attempt.argument()
    }

    pub fn install(
        mut self,
        native: &SqliteTaskStore,
        size: u64,
        cas: &LocalArtifacts,
        deadline: Instant,
    ) -> Result<SdkConsumerResult<'a>> {
        self.verify(native)?;
        let limit = self.attempt.origin.consumer_codec.max_bytes;
        require(
            size > 0
                && size <= limit
                && self.output.stream_position().map_err(CommandError::Io)? == size,
        )?;
        let reference =
            crate::ordinary_output_stage::install(self.output, cas, limit, size, deadline)
                .map_err(|_| CommandError::Artifact(Error("NAMED_STAGE_INSTALL")))?;
        let bundle = ResultBundle::new(
            local_preview::NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: Some(ReturnValue::Artifact(reference)),
                outputs: vec![],
                checks: vec![],
            },
        )
        .map_err(CommandError::Artifact)?;
        Ok(SdkConsumerResult {
            attempt: self.attempt,
            bundle,
        })
    }
}

impl SdkConsumerResult<'_> {
    pub(in crate::native_task) fn check(
        &self,
        tx: &Connection,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        replay: bool,
    ) -> Result<Vec<u8>> {
        let attempt = &self.attempt;
        if completion.fence != attempt.admission.fence
            || completion.status != OutcomeStatus::Succeeded
            || completion.outcome != self.bundle.outcome_digest()
            || bundle != Some(&self.bundle)
            || !super::super::super::ordinary_object::matches_success(
                &self.bundle,
                Some(&attempt.origin.consumer_codec),
            )
        {
            return Err(Rejection::Conflict.into());
        }
        let state = if replay {
            "accepted"
        } else {
            submission::registered_slot(
                tx,
                &completion.fence.deployment,
                &completion.fence.worker_incarnation,
            )?;
            "claimed"
        };
        if !attempt.origin.matches_consumer_phase(tx, (1, state))? {
            return Err(Rejection::Conflict.into());
        }
        verify_origin_input(
            tx,
            &attempt.origin.input,
            &attempt.admission,
            &attempt.resolved,
        )?;
        attempt
            .origin
            .input
            .canonical_link(completion, &attempt.resolved)
    }
}

impl SqliteTaskStore {
    /// Reopen the exact accepted managed result from metadata alone.
    #[doc(hidden)]
    pub fn lookup_sdk_named_consumer(
        &self,
        expected: &Deployment,
        origin: &SdkNamedOrigin,
        commit: &str,
    ) -> Result<Option<(Receipt, ResultBundle)>> {
        require_deployment(&self.deployment, expected)?;
        require(valid_key(commit))?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, expected)?;
        let Some(receipt) = lookup(&tx, &expected.namespace, commit)? else {
            return Ok(None);
        };
        let fence = &receipt.completion.fence;
        if fence.invocation != origin.consumer.id
            || &fence.deployment != expected
            || fence.epoch != 1
            || commit != format!("local:{}", fence.attempt)
            || !origin.matches_consumer_phase(&tx, (1, "accepted"))?
        {
            return Err(Rejection::Conflict.into());
        }
        origin.input.verify_accepted(&tx, &origin.consumer.id)?;
        let bundle = self.read_bundle(&tx, commit)?.ok_or(Rejection::Conflict)?;
        require(super::super::super::ordinary_object::matches_success(
            &bundle,
            Some(&origin.consumer_codec),
        ))?;
        tx.commit()?;
        Ok(Some((receipt, bundle)))
    }

    #[doc(hidden)]
    pub fn claim_sdk_named_consumer<'a>(
        &mut self,
        expected: &Deployment,
        origin: &'a SdkNamedOrigin,
        producer: &Receipt,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<SdkConsumerAttempt<'a>>> {
        require_deployment(&self.deployment, expected)?;
        let complete = &producer.completion;
        require(
            complete.status == OutcomeStatus::Succeeded
                && valid_fence(&complete.fence)
                && &complete.fence.deployment == expected
                && complete.fence.invocation == origin.producer.id
                && complete.fence.epoch == 1
                && complete.commit == format!("local:{}", complete.fence.attempt)
                && valid_digest(&complete.outcome),
        )?;
        let mut resolved = None;
        let admission = self.claim_inner(
            &origin.consumer.id,
            worker,
            lease_ms,
            None,
            None,
            protected::ClaimRoute::NamedOriginConsumer {
                origin: NamedConsumerOrigin::Sdk(origin),
                producer,
                resolved: &mut resolved,
            },
        )?;
        match (admission, resolved) {
            (Some(admission), Some(resolved)) => Ok(Some(SdkConsumerAttempt {
                origin,
                admission,
                resolved,
            })),
            (None, None) => Ok(None),
            _ => Err(CommandError::Format),
        }
    }

    #[doc(hidden)]
    pub fn complete_sdk_named_consumer(
        &mut self,
        result: &SdkConsumerResult<'_>,
        cas: &LocalArtifacts,
        deadline: Instant,
    ) -> Result<Receipt> {
        let reference = super::super::super::bundle::artifact_return(&result.bundle)
            .ok_or(Rejection::Invalid)?;
        cas.verify_durable(
            reference,
            result.attempt.origin.consumer_codec.max_bytes,
            deadline,
        )
        .map_err(CommandError::Artifact)?;
        self.finish_sdk_consumer(result, false)
    }

    #[doc(hidden)]
    pub fn replay_sdk_named_consumer(&mut self, result: &SdkConsumerResult<'_>) -> Result<Receipt> {
        self.finish_sdk_consumer(result, true)
    }

    fn finish_sdk_consumer(
        &mut self,
        result: &SdkConsumerResult<'_>,
        replay_only: bool,
    ) -> Result<Receipt> {
        let completion = local_named_attempt::completion(
            &result.attempt.admission,
            OutcomeStatus::Succeeded,
            result.bundle.outcome_digest(),
        );
        self.complete_with(
            &completion,
            Some(&result.bundle),
            None,
            None,
            true,
            None,
            Some(Authority::SdkConsumer {
                result,
                replay_only,
            }),
        )
    }
}
