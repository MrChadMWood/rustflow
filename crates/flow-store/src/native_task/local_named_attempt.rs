//! Private runner authority: an exact native admission owns the output stages.
use super::executable_origin::{
    CheckedNamedOrigin, NamedOriginSubmission, NamedProducerOrigin, require_deployment,
};
use super::named_return_evidence::Evidence;
use super::*;
use crate::{
    artifact_verification::named_returns::NamedReturnStorage, native_artifacts::LocalArtifacts,
    ordinary_output_stage,
};
use flow_model::{
    ordinary_object::{AttemptFailure, MAX_OBJECT_BYTES, ObjectFailure},
    result_bundle::{NamedReturnBundle, NamedReturnContract},
};
use std::{collections::BTreeMap, fs::File, io::Seek, os::fd::OwnedFd, time::Instant};

/// A checked first attempt with optional one-shot fixture stages. This is
/// deliberately not the existing unbound named completion authority.
#[doc(hidden)]
pub struct LocalNamedOriginAttempt<'a> {
    admission: Admission,
    origin: CheckedNamedOrigin<'a>,
    stages: Option<BTreeMap<String, File>>,
    installed: Option<NamedReturnBundle>,
}

/// Trusted local fixture projection. Descriptors are in contract slot order.
#[doc(hidden)]
pub struct LocalNamedOriginWriters<'a> {
    pub source: &'a str,
    pub contract: &'a NamedReturnContract,
    pub worker: ExecutableWorkerPin,
    pub writers: Vec<OwnedFd>,
}

impl LocalNamedOriginAttempt<'_> {
    pub fn admission(&self) -> &Admission {
        &self.admission
    }

    /// Bounded inspection of the unaccepted fixture extent. No sealing,
    /// installation, or assertion that the child returned this prefix.
    pub fn read_stage_prefix(&self, slot: &str, bytes: &mut [u8]) -> std::io::Result<()> {
        use std::os::unix::fs::FileExt;
        self.stages
            .as_ref()
            .and_then(|stages| stages.get(slot))
            .ok_or(std::io::ErrorKind::NotFound)?
            .read_exact_at(bytes, 0)
    }
}

pub(super) fn prepare_stages(contract: &NamedReturnContract) -> Result<BTreeMap<String, File>> {
    let mut stages = BTreeMap::new();
    for (name, codec) in contract.slots() {
        use rustix::fs::{self, MemfdFlags, Mode};
        let failed = || CommandError::Artifact(flow_model::Error("NAMED_STAGE_CREATE"));
        let file = File::from(
            fs::memfd_create(
                "rustflow-ordinary-object",
                MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING,
            )
            .map_err(|_| failed())?,
        );
        fs::fchmod(&file, Mode::from_raw_mode(0o600)).map_err(|_| failed())?;
        ordinary_output_stage::prepare(&file, codec.max_bytes).map_err(|_| failed())?;
        stages.insert(name.clone(), file);
    }
    Ok(stages)
}

pub(super) fn stage_writers(
    stages: &BTreeMap<String, File>,
) -> std::result::Result<Vec<OwnedFd>, ObjectFailure> {
    stages
        .values()
        .map(|file| {
            rustix::io::fcntl_dupfd_cloexec(file, 0).map_err(|_| ObjectFailure::OutputWrite)
        })
        .collect()
}

/// In-memory runner binding, not a sandbox or a serializable dispatch token.
#[doc(hidden)]
pub struct LocalNamedAttempt {
    admission: Admission,
    contract: NamedReturnContract,
    stages: BTreeMap<String, File>,
    installed: Option<NamedReturnBundle>,
}

impl LocalNamedAttempt {
    /// Allocate the same anonymous stages used by the stock SQLite runner,
    /// before another native backend takes its claim.
    #[doc(hidden)]
    pub fn prepare_stock(
        contract: &NamedReturnContract,
    ) -> Result<impl FnOnce(Admission) -> Self + use<>> {
        require(NamedReturnContract::is_builtin_pair(contract.slots()))?;
        let stages = prepare_stages(contract)?;
        let contract = contract.clone();
        Ok(move |admission| Self {
            admission,
            contract,
            stages,
            installed: None,
        })
    }

    #[doc(hidden)]
    pub fn installed_bundle(&self) -> Option<&NamedReturnBundle> {
        self.installed.as_ref()
    }

    pub fn admission(&self) -> &Admission {
        &self.admission
    }

    pub fn writers(&self) -> std::result::Result<Vec<OwnedFd>, ObjectFailure> {
        if self.stages.len() != self.contract.slots().len() {
            return Err(ObjectFailure::OutputWrite);
        }
        stage_writers(&self.stages)
    }

    pub fn expected_completion(
        &self,
        succeeded: bool,
        failure: Option<AttemptFailure>,
    ) -> Result<Completion> {
        let (status, outcome) = if succeeded {
            let bundle = self.installed.as_ref().ok_or(Rejection::Conflict)?;
            (bundle.status(), bundle.outcome_digest())
        } else {
            (
                OutcomeStatus::Failed,
                failure.map_or_else(local_preview::failed_outcome, AttemptFailure::digest),
            )
        };
        Ok(completion(&self.admission, status, outcome))
    }

    /// Consume the actual attempt-owned stages, not caller-supplied references.
    pub fn install(
        &mut self,
        sizes: &BTreeMap<String, u64>,
        cas: &LocalArtifacts,
        deadline: Instant,
    ) -> std::result::Result<(), ObjectFailure> {
        if self.installed.is_some()
            || !self.stages.keys().eq(self.contract.slots().keys())
            || !sizes.keys().eq(self.stages.keys())
        {
            return Err(ObjectFailure::OutputWrite);
        }
        if sizes
            .iter()
            .any(|(name, size)| *size > self.contract.slots()[name].max_bytes)
        {
            return Err(ObjectFailure::SizeLimit);
        }
        let mut refs = Vec::with_capacity(self.stages.len());
        for (name, file) in std::mem::take(&mut self.stages) {
            let reference = ordinary_output_stage::install(
                file,
                cas,
                self.contract.slots()[&name].max_bytes,
                sizes[&name],
                deadline,
            )?;
            refs.push((name, reference));
        }
        self.installed = Some(
            NamedReturnBundle::new_named(local_preview::NAMESPACE, &self.contract, refs)
                .map_err(|_| ObjectFailure::OutputWrite)?,
        );
        Ok(())
    }
}

/// The writer accepts private evidence only from the matching attempt route.
pub(super) enum Authority<'a> {
    Producer(&'a LocalNamedAttempt),
    OriginProducer(&'a LocalNamedOriginAttempt<'a>),
    SdkProducer(&'a super::executable_origin::SdkProducerResult<'a>),
    SdkConsumer {
        result: &'a super::executable_origin::SdkConsumerResult<'a>,
        replay_only: bool,
    },
    OriginConsumer {
        attempt: &'a LocalNamedOriginConsumer<'a>,
        replay_only: bool,
    },
    Consumer(&'a LocalNamedConsumer),
    ExecutableOrigin(&'a LocalExecutableAttempt<'a>),
    MappedResult(&'a super::mapped_admission::PreparedMappedResult<'a>),
}
impl Authority<'_> {
    pub(super) fn check(
        &self,
        tx: &Connection,
        completion: &Completion,
        contract: Option<&NamedReturnContract>,
        named: Option<&NamedReturnBundle>,
        ordinary: Option<&flow_model::result_bundle::ResultBundle>,
        replay: bool,
    ) -> Result<Option<Vec<u8>>> {
        match self {
            Self::MappedResult(result) => {
                if contract.is_some() || named.is_some() || replay {
                    return Err(Rejection::Conflict.into());
                }
                result.check(tx, completion, ordinary)?;
                Ok(None)
            }
            Self::Producer(attempt) => {
                if attempt.admission.fence != completion.fence
                    || Some(&attempt.contract) != contract
                    || ordinary.is_some()
                    || (completion.status == OutcomeStatus::Succeeded
                        && (named.is_none() || attempt.installed.as_ref() != named))
                {
                    return Err(Rejection::Conflict.into());
                }
                let stored = read_invocation(tx, &attempt.admission.invocation.id)?
                    .ok_or(Rejection::Stale)?;
                if stored.placement.is_some()
                    && !ordinary_inputs::read_named(tx)?
                        .is_some_and(|plan| plan.is_producer(&stored.invocation.id))
                {
                    return Err(Rejection::Conflict.into());
                }
                super::preview_retry::verify_pins(
                    tx,
                    &attempt.admission.invocation,
                    &[],
                    None,
                    stored.placement.as_deref(),
                )?;
                Ok(None)
            }
            Self::OriginProducer(attempt) => {
                if attempt.admission.fence != completion.fence
                    || completion.status != OutcomeStatus::Succeeded
                    || Some(attempt.origin.contract()) != contract
                    || ordinary.is_some()
                    || named.is_none()
                    || attempt.installed.as_ref() != named
                    || !(if replay {
                        attempt.origin.matches_accepted_producer(tx)?
                    } else {
                        placement::registered_slot(
                            tx,
                            &completion.fence.deployment,
                            &completion.fence.worker_incarnation,
                        )?;
                        attempt.origin.matches_live_producer(tx)?
                    })
                {
                    return Err(Rejection::Conflict.into());
                }
                Ok(None)
            }
            Self::Consumer(attempt) if contract.is_none() && named.is_none() => {
                attempt.check(tx, completion, ordinary).map(Some)
            }
            Self::OriginConsumer {
                attempt,
                replay_only,
            } if contract.is_none() && named.is_none() && (!replay_only || replay) => attempt
                .check_completion(tx, completion, ordinary, replay)
                .map(Some),
            Self::SdkProducer(result) if ordinary.is_none() => {
                result.check(tx, completion, contract, named, replay)?;
                Ok(None)
            }
            Self::SdkConsumer {
                result,
                replay_only,
            } if contract.is_none() && named.is_none() && (!replay_only || replay) => {
                result.check(tx, completion, ordinary, replay).map(Some)
            }
            Self::ExecutableOrigin(attempt) if contract.is_none() && named.is_none() => {
                attempt.check(tx, &completion.fence)?;
                Ok(None)
            }
            _ => Err(Rejection::Conflict.into()),
        }
    }
}

impl SqliteTaskStore {
    /// Claim the exact origin-bound producer, using native first-attempt and
    /// registered worker authority. There is no stage allocation or dispatch.
    #[doc(hidden)]
    pub fn claim_local_named_origin<'a>(
        &mut self,
        expected: &Deployment,
        submission: NamedOriginSubmission<'a>,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<LocalNamedOriginAttempt<'a>>> {
        require_deployment(&self.deployment, expected)?;
        let origin = CheckedNamedOrigin::new(submission)?;
        let admission = self.claim_inner(
            &origin.producer().id,
            worker,
            lease_ms,
            None,
            None,
            protected::ClaimRoute::LocalNamedOrigin(NamedProducerOrigin::ImportFree(&origin)),
        )?;
        Ok(admission.map(|admission| LocalNamedOriginAttempt {
            admission,
            origin,
            stages: None,
            installed: None,
        }))
    }

    /// Check the original graph and current exact producer fence under one
    /// read snapshot. Does not renew the lease or attest the actual runtime.
    #[doc(hidden)]
    pub fn verify_local_named_origin_attempt(
        &self,
        attempt: &LocalNamedOriginAttempt<'_>,
    ) -> Result<()> {
        self.verify_named_producer_fence(
            &attempt.admission.fence,
            NamedProducerOrigin::ImportFree(&attempt.origin),
        )
        .map(|_| ())
    }

    /// Lend all exact slots once, only after the joined live fence and retained
    /// graph have been rechecked. The fixture also checks liveness at exchange.
    #[doc(hidden)]
    pub fn lend_local_named_origin_stages<'a>(
        &self,
        attempt: &mut LocalNamedOriginAttempt<'a>,
    ) -> Result<LocalNamedOriginWriters<'a>> {
        if attempt.stages.is_some() {
            return Err(Rejection::Conflict.into());
        }
        let (source, contract, worker) = attempt.origin.producer_selection();
        self.verify_local_named_origin_attempt(attempt)?;
        let stages = prepare_stages(contract)?;
        let writers = stage_writers(&stages)
            .map_err(|_| CommandError::Artifact(flow_model::Error("NAMED_STAGE_DUP")))?;
        self.verify_local_named_origin_attempt(attempt)?;
        attempt.stages = Some(stages);
        Ok(LocalNamedOriginWriters {
            source,
            contract,
            worker,
            writers,
        })
    }

    /// Consume the exact successful exchange once, using only the original
    /// descriptor set. The trusted runner must not call this with an unknown
    /// exchange. Any failed call leaves no authority for a second install.
    #[doc(hidden)]
    pub fn complete_local_named_origin_staged(
        &mut self,
        attempt: &mut LocalNamedOriginAttempt<'_>,
        reply: &[u8],
        cas: &LocalArtifacts,
        deadline: Instant,
    ) -> Result<Receipt> {
        self.install_local_named_origin_reply(attempt, reply, cas, deadline)?;
        self.complete_installed_local_named_origin(attempt, cas, deadline)
    }

    pub(super) fn install_local_named_origin_reply(
        &self,
        attempt: &mut LocalNamedOriginAttempt<'_>,
        reply: &[u8],
        cas: &LocalArtifacts,
        deadline: Instant,
    ) -> Result<()> {
        require(attempt.installed.is_none())?;
        // Leave Some(empty) even on refusal: this attempt never lends again.
        let stages = std::mem::take(attempt.stages.as_mut().ok_or(Rejection::Conflict)?);
        self.verify_local_named_origin_attempt(attempt)?;
        let contract = attempt.origin.contract();
        let sizes = origin_reply_sizes(reply)?;
        attempt.installed = Some(install_origin_stages(
            stages, contract, &sizes, cas, deadline,
        )?);
        Ok(())
    }

    pub(super) fn complete_installed_local_named_origin(
        &mut self,
        attempt: &LocalNamedOriginAttempt<'_>,
        cas: &LocalArtifacts,
        deadline: Instant,
    ) -> Result<Receipt> {
        let bundle = attempt.installed.as_ref().ok_or(Rejection::Conflict)?;
        let storage = NamedReturnStorage::default().with_local(cas);
        let verified = storage
            .verify(
                &self.deployment.namespace,
                attempt.origin.contract(),
                bundle,
                MAX_OBJECT_BYTES,
                deadline,
            )
            .map_err(CommandError::Artifact)?;
        self.complete_origin_with(attempt, Evidence::Verified(verified))
    }

    /// Compare the prepared outcome with the original accepted receipt. This
    /// cannot publish an absent receipt and does not require source or CAS.
    #[doc(hidden)]
    pub fn replay_local_named_origin(
        &mut self,
        attempt: &LocalNamedOriginAttempt<'_>,
    ) -> Result<Receipt> {
        let bundle = attempt.installed.as_ref().ok_or(Rejection::Conflict)?;
        self.complete_origin_with(attempt, Evidence::Replay(bundle))
    }

    fn complete_origin_with(
        &mut self,
        attempt: &LocalNamedOriginAttempt<'_>,
        evidence: Evidence<'_>,
    ) -> Result<Receipt> {
        let bundle = evidence.bundle();
        let completion = completion(&attempt.admission, bundle.status(), bundle.outcome_digest());
        self.complete_with(
            &completion,
            None,
            None,
            None,
            false,
            Some(evidence),
            Some(Authority::OriginProducer(attempt)),
        )
    }

    /// Claim through the ordinary native fence transition, with exact private plan pins.
    #[doc(hidden)]
    pub fn claim_local_named_plan(
        &mut self,
        invocation: &Invocation,
        contract: &NamedReturnContract,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<LocalNamedAttempt>> {
        self.claim_named_plan(invocation, contract, worker, lease_ms, false)
    }

    #[doc(hidden)]
    pub fn claim_stock_named_producer(
        &mut self,
        invocation: &Invocation,
        contract: &NamedReturnContract,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<LocalNamedAttempt>> {
        self.claim_named_plan(invocation, contract, worker, lease_ms, true)
    }

    fn claim_named_plan(
        &mut self,
        invocation: &Invocation,
        contract: &NamedReturnContract,
        worker: &str,
        lease_ms: u32,
        stock: bool,
    ) -> Result<Option<LocalNamedAttempt>> {
        let supported = if stock {
            NamedReturnContract::is_builtin_pair(contract.slots())
        } else {
            super::named_returns::local_shape(contract)
        };
        require(
            supported
                && super::named_return_evidence::matches_invocation(contract, invocation)
                && invocation.id.run == local_preview::RUN,
        )?;
        // Prepare anonymous stages before attempting the mutation. An allocation
        // refusal cannot strand an acknowledged claim or create an attempt.
        let stages = prepare_stages(contract)?;
        self.claim_inner(
            &invocation.id,
            worker,
            lease_ms,
            None,
            None,
            protected::ClaimRoute::LocalNamed {
                invocation,
                contract,
                stock,
            },
        )
        .map(|admission| {
            admission.map(|admission| LocalNamedAttempt {
                admission,
                contract: contract.clone(),
                stages,
                installed: None,
            })
        })
    }

    /// Fresh success is derived from the admitted attempt's installed stages.
    #[doc(hidden)]
    pub fn complete_local_named_staged(
        &mut self,
        attempt: &LocalNamedAttempt,
        cas: &LocalArtifacts,
        deadline: Instant,
    ) -> Result<Receipt> {
        let bundle = attempt.installed.as_ref().ok_or(Rejection::Conflict)?;
        let completion = attempt.expected_completion(true, None)?;
        // Exact replay is metadata-only. A commit-ID collision is compared
        // by the existing writer and cannot acquire new publication authority.
        if lookup(&self.conn, &self.deployment.namespace, &completion.commit)?.is_some() {
            return self.complete_with(
                &completion,
                None,
                None,
                None,
                false,
                Some(super::named_return_evidence::Evidence::Replay(bundle)),
                Some(Authority::Producer(attempt)),
            );
        }
        let storage = NamedReturnStorage::default().with_local(cas);
        let verified = storage
            .verify(
                &self.deployment.namespace,
                &attempt.contract,
                bundle,
                MAX_OBJECT_BYTES,
                deadline,
            )
            .map_err(CommandError::Artifact)?;
        self.complete_with(
            &completion,
            None,
            None,
            None,
            false,
            Some(super::named_return_evidence::Evidence::Verified(verified)),
            Some(Authority::Producer(attempt)),
        )
    }

    /// Definitive failure from the admitted runner; unknown exchanges do not call this.
    #[doc(hidden)]
    pub fn fail_local_named_attempt(
        &mut self,
        attempt: &LocalNamedAttempt,
        failure: Option<AttemptFailure>,
    ) -> Result<Receipt> {
        let completion = attempt.expected_completion(false, failure)?;
        self.complete_with(
            &completion,
            None,
            None,
            None,
            false,
            None,
            Some(Authority::Producer(attempt)),
        )
    }

    /// Read back only the exact terminal result of this typed attempt.
    #[doc(hidden)]
    pub fn retains_local_named_attempt(
        &self,
        attempt: &LocalNamedAttempt,
        expected: &Completion,
    ) -> Result<bool> {
        if expected.fence != attempt.admission.fence {
            return Ok(false);
        }
        if expected.status == OutcomeStatus::Succeeded {
            let bundle = attempt.installed.as_ref().ok_or(Rejection::Conflict)?;
            return Ok(self.lookup_named_bundle(&expected.commit)?.is_some_and(
                |(receipt, retained)| receipt.completion == *expected && retained == *bundle,
            ));
        }
        Ok(self
            .lookup(&expected.commit)?
            .is_some_and(|receipt| receipt.completion == *expected))
    }
}

pub(super) fn install_origin_stages(
    mut stages: BTreeMap<String, File>,
    contract: &NamedReturnContract,
    sizes: &BTreeMap<String, u64>,
    cas: &LocalArtifacts,
    deadline: Instant,
) -> Result<NamedReturnBundle> {
    require(stages.keys().eq(contract.slots().keys()) && sizes.keys().eq(stages.keys()))?;
    // SCM_RIGHTS preserves the shared sequential writer position.
    for (name, file) in &mut stages {
        let size = sizes[name];
        require(size > 0 && size <= contract.slots()[name].max_bytes)?;
        if file.stream_position().map_err(CommandError::Io)? != size {
            return Err(Rejection::Conflict.into());
        }
    }
    let mut refs = Vec::with_capacity(stages.len());
    for (name, file) in stages {
        let reference = ordinary_output_stage::install(
            file,
            cas,
            contract.slots()[&name].max_bytes,
            sizes[&name],
            deadline,
        )
        .map_err(|_| CommandError::Artifact(flow_model::Error("NAMED_STAGE_INSTALL")))?;
        refs.push((name, reference));
    }
    NamedReturnBundle::new_named(local_preview::NAMESPACE, contract, refs)
        .map_err(CommandError::Artifact)
}

pub(super) fn completion(
    admission: &Admission,
    status: OutcomeStatus,
    outcome: String,
) -> Completion {
    let fence = admission.fence.clone();
    let commit = format!("local:{}", fence.attempt);
    Completion {
        fence,
        commit,
        status,
        outcome,
    }
}

fn origin_reply_sizes(reply: &[u8]) -> Result<BTreeMap<String, u64>> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Reply {
        version: u8,
        status: String,
        size: BTreeMap<String, u64>,
    }
    let wire = flow_model::json::parse(
        reply,
        flow_model::Limits {
            bytes: 1024,
            depth: 4,
            nodes: 32,
            integer_digits: 20,
        },
    )
    .map_err(|_| Rejection::Invalid)?;
    let reply: Reply = serde_json::from_value(wire).map_err(|_| Rejection::Invalid)?;
    require(reply.version == 1 && reply.status == "object")?;
    Ok(reply.size)
}
