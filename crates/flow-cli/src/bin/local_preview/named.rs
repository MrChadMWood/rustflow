//! The stock named-output adapter to the ordinary worker's claim/lease loop.
use super::{Entry, Error, Mode, Plan, Preparation, PreviewStore, Result, child, object_io, wire};
use flow_model::{
    Limits,
    native_task::Admission,
    ordinary_object::{AttemptFailure, ObjectFailure},
    result_bundle::{NamedReturnContract, ProposedOutcome, ResultBundle},
    workflow::partitions::ports::TaskOwner,
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{
        LocalNamedAttempt, LocalNamedConsumer, LocalNamedInput, SqliteTaskStore,
        local_preview::{NAMESPACE, PreviewLinkedNamedInput, PreviewRerun, TaskState},
    },
};
use std::{collections::BTreeMap, io, os::fd::OwnedFd, path::Path, time::Instant};
use wire::{AttemptReply, ObjectFile, ObjectIo, Request, WireValue};

pub(super) struct Graph {
    producer: usize,
    consumers: BTreeMap<usize, LocalNamedInput>,
    contract: NamedReturnContract,
    codec_origins: Vec<(String, String)>,
}

impl Graph {
    fn dependencies<'a>(
        &'a self,
        graph: &'a super::Graph<'_>,
    ) -> Vec<(&'a super::Invocation, &'a LocalNamedInput)> {
        self.consumers
            .iter()
            .map(|(&index, input)| (&graph.entries[index].invocation, input))
            .collect()
    }

    pub(super) fn prepare_postgres_rerun(
        &self,
        source: &super::PostgresTasks,
        graph: &super::Graph<'_>,
        selected: &str,
    ) -> Result<PreviewRerun> {
        Ok(source.prepare_stock_named_rerun_source(
            &graph.entries[self.producer].invocation,
            &self.contract,
            &self.dependencies(graph),
            selected,
        )?)
    }

    pub(super) fn prepare_rerun(
        &self,
        source: &SqliteTaskStore,
        graph: &super::Graph<'_>,
        selected: &str,
    ) -> Result<PreviewRerun> {
        source
            .prepare_stock_named_rerun_source(
                &graph.entries[self.producer].invocation,
                &self.contract,
                &self.dependencies(graph),
                selected,
            )?
            .into_link()
            .map_err(Into::into)
    }

    pub(super) fn matches_link(&self, consumer: usize, pin: &PreviewLinkedNamedInput) -> bool {
        pin.matches_contract(&self.contract)
            && self.consumers.get(&consumer).is_some_and(|input| {
                input.parameter() == pin.parameter() && input.slot() == pin.slot()
            })
    }

    pub(super) fn build(
        plan: &Plan,
        entries: &mut [Entry<'_>],
        by_name: &BTreeMap<&str, usize>,
    ) -> Result<Self> {
        let (root, sinks) = plan.named_graph()?;
        let producer = by_name[root.name.as_str()];
        let id = &entries[producer].invocation.id;
        let owner = TaskOwner::new(
            &format!("definition:{}", id.revision),
            &id.task,
            Limits {
                bytes: 128,
                depth: 4,
                nodes: 32,
                integer_digits: 20,
            },
        )
        .map_err(|_| Error::Contract)?;
        let contract =
            NamedReturnContract::new(owner, root.named_outputs.clone().into_iter().collect())
                .map_err(|_| Error::Contract)?;
        entries[producer].invocation.output_contract = contract.digest();
        let mut consumers = BTreeMap::new();
        for sink in sinks {
            let consumer = by_name[sink.name.as_str()];
            let (parameter, slot) = sink.input_slots.first_key_value().ok_or(Error::Contract)?;
            let input = LocalNamedInput::new_stock(
                parameter,
                &entries[producer].invocation.id,
                &contract,
                slot,
            )?;
            entries[consumer].invocation.inputs = input.digest();
            entries[consumer].invocation.output_contract = super::output_contract();
            consumers.insert(consumer, input);
        }
        Ok(Self {
            producer,
            consumers,
            contract,
            codec_origins: plan.codec_origins.clone(),
        })
    }

    pub(super) fn bind(
        &self,
        store: &mut impl PreviewStore,
        mode: Mode,
        graph: &super::Graph<'_>,
        cas: &LocalArtifacts,
    ) -> Result<()> {
        let producer = &graph.entries[self.producer].invocation;
        let dependencies = self.dependencies(graph);
        match mode {
            Mode::Run => {
                store.submit_stock_named_dependencies(producer, &self.contract, &dependencies)?
            }
            Mode::Resume => {
                let cut = store
                    .verify_stock_named_dependencies(producer, &self.contract, &dependencies)
                    .map_err(|_| Error::ResumeMismatch)?;
                // Keep the original pair's pre-dispatch refusal. With two
                // consumers, stage and settle each exact input under its
                // own claim so a bad slot cannot block the sibling.
                if let [(consumer, input)] = dependencies.as_slice()
                    && cut.iter().any(|row| {
                        row.name == consumer.id.task && matches!(row.state, TaskState::Queued)
                    })
                    && let Some(bundle) = cut.iter().find_map(|row| match &row.state {
                        TaskState::StockNamedSucceeded { bundle, .. }
                            if row.name == producer.id.task =>
                        {
                            Some(bundle)
                        }
                        _ => None,
                    })
                {
                    let slot = input.slot();
                    let reference = bundle.proposal().slots().get(slot).ok_or(Error::Native)?;
                    cas.copy_verified(
                        reference,
                        io::sink(),
                        self.contract.slots()[slot].max_bytes,
                        Instant::now() + super::lease::STAGING_LIMIT,
                    )
                    .map_err(|_| Error::Artifact)?;
                }
            }
            Mode::LinkedResume => return Err(Error::Contract),
        }
        Ok(())
    }

    pub(super) fn configure(
        &self,
        store: &mut impl PreviewStore,
        graph: &super::Graph<'_>,
        tasks: &[flow_model::preview_submission::PreviewSubmission<'_>],
        placement: &super::placement::Prepared,
    ) -> Result<(i64, BTreeMap<String, String>)> {
        store.configure_local_named_placement(
            tasks,
            &placement.bindings,
            placement.expected,
            &placement.snapshot,
            (
                &graph.entries[self.producer].invocation,
                &self.contract,
                &self.dependencies(graph),
            ),
        )
    }

    pub(super) fn claim(
        &self,
        store: &mut impl PreviewStore,
        index: usize,
        entry: &Entry<'_>,
        worker: &str,
    ) -> Result<Option<Attempt>> {
        if index == self.producer {
            Ok(store
                .claim_stock_named_producer(
                    &entry.invocation,
                    &self.contract,
                    worker,
                    child::LEASE_MS,
                )?
                .map(|attempt| Attempt::Producer(Box::new(attempt))))
        } else {
            Ok(store
                .claim_stock_named_consumer(
                    &entry.invocation,
                    self.consumers.get(&index).ok_or(Error::Native)?,
                    worker,
                    child::LEASE_MS,
                )?
                .map(|attempt| Attempt::Consumer(Box::new(attempt))))
        }
    }

    pub(super) fn execute<S: PreviewStore + Send>(
        &self,
        mut attempt: Attempt,
        store: &mut S,
        (control, mut owned): (
            Option<&mut S>,
            Option<&mut super::scalar_postgres::NamedAcceptance>,
        ),
        entry: &Entry<'_>,
        (python, cas): (&Path, &LocalArtifacts),
        started: Instant,
    ) -> Result<()> {
        let claim = attempt.admission().clone();
        super::check_claim(entry, &claim)?;
        let prepare = |timing: Preparation<'_>| {
            let outcome = match &mut attempt {
                Attempt::Producer(attempt) => {
                    let Ok(stages) = attempt.writers() else {
                        return Ok((
                            Outcome::Failed(Some(ObjectFailure::OutputWrite.into())),
                            false,
                        ));
                    };
                    let outputs = self
                        .contract
                        .slots()
                        .iter()
                        .enumerate()
                        .map(|(slot, (name, codec))| {
                            (
                                name.as_str(),
                                ObjectFile {
                                    slot,
                                    size: None,
                                    codec,
                                },
                            )
                        })
                        .collect();
                    let io = ObjectIo {
                        inputs: BTreeMap::new(),
                        output: None,
                        outputs,
                        codec_origins: &self.codec_origins,
                    };
                    match exchange(&claim, entry, python, started, timing, io, stages)? {
                        AttemptReply::NamedObjects(sizes) => {
                            match attempt.install(&sizes, cas, timing.staging_deadline()) {
                                Ok(()) => Outcome::Named,
                                Err(stage) => Outcome::Failed(Some(stage.into())),
                            }
                        }
                        reply => failure(reply, entry)?,
                    }
                }
                Attempt::Consumer(attempt) => {
                    let (codec, reference) = attempt.argument();
                    let Ok(fd) = object_io::StagedObject::input(
                        object_io::InputResolver::Local(cas),
                        reference,
                        codec.max_bytes,
                        timing.staging_deadline(),
                    )
                    .and_then(|stage| stage.reader().map_err(|_| flow_model::Error("ARTIFACT_IO"))) else {
                        return Ok((
                            Outcome::Failed(Some(ObjectFailure::InputRead.into())),
                            false,
                        ));
                    };
                    let inputs = BTreeMap::from([(
                        attempt.parameter(),
                        ObjectFile {
                            slot: 0,
                            size: Some(reference.byte_count()),
                            codec,
                        },
                    )]);
                    let io = ObjectIo {
                        inputs,
                        output: None,
                        outputs: BTreeMap::new(),
                        codec_origins: &self.codec_origins,
                    };
                    match exchange(&claim, entry, python, started, timing, io, vec![fd])? {
                        AttemptReply::Succeeded(WireValue::Scalar(value)) => Outcome::Scalar(value),
                        reply => failure(reply, entry)?,
                    }
                }
            };
            let artifact = matches!(outcome, Outcome::Named);
            Ok((outcome, artifact))
        };
        let (outcome, timing) = if let Some(owned) = owned.as_deref_mut() {
            owned.prepare(&claim, started, prepare)?
        } else {
            super::prepare_attempt(control, &claim, started, None, prepare)?
        };
        timing.check()?;
        match (attempt, outcome) {
            (Attempt::Producer(attempt), outcome) => {
                let (mut success, mut stage) = match outcome {
                    Outcome::Named => (true, None),
                    Outcome::Failed(stage) => (false, stage),
                    Outcome::Scalar(_) => return Err(Error::Child),
                };
                let response = if success {
                    let response = if let Some(owned) = owned.as_deref_mut() {
                        let bundle = attempt.installed_bundle().ok_or(Error::Native)?;
                        let expected = attempt.expected_completion(true, None)?;
                        owned.complete(&expected, None, Some((bundle, cas)), timing)
                    } else {
                        store.complete_local_named_staged(
                            &attempt,
                            cas,
                            timing.verification_deadline(),
                        )
                    };
                    match response {
                        Err(Error::Artifact) => {
                            timing.check()?;
                            success = false;
                            stage = Some(ObjectFailure::OutputWrite.into());
                            match owned.as_deref_mut() {
                                Some(owned) => owned.complete(
                                    &attempt.expected_completion(false, stage)?,
                                    None,
                                    None,
                                    timing,
                                ),
                                None => store.fail_local_named_attempt(&attempt, stage),
                            }
                        }
                        response => response,
                    }
                } else {
                    match owned.as_deref_mut() {
                        Some(owned) => owned.complete(
                            &attempt.expected_completion(false, stage)?,
                            None,
                            None,
                            timing,
                        ),
                        None => store.fail_local_named_attempt(&attempt, stage),
                    }
                };
                let expected = attempt.expected_completion(success, stage)?;
                timing.confirm_exact(&expected, response, || match owned {
                    Some(owned) => owned.retains_exact(
                        &expected,
                        None,
                        attempt.installed_bundle().filter(|_| success),
                    ),
                    None => store.retains_local_named_attempt(&attempt, &expected),
                })
            }
            (Attempt::Consumer(attempt), outcome) => {
                let (bundle, stage) = match outcome {
                    Outcome::Scalar(value) => (
                        Some(
                            ResultBundle::new(
                                NAMESPACE,
                                ProposedOutcome::Succeeded {
                                    returned: Some(value.into_return()),
                                    outputs: vec![],
                                    checks: vec![],
                                },
                            )
                            .map_err(|_| Error::Native)?,
                        ),
                        None,
                    ),
                    Outcome::Failed(stage) => (None, stage),
                    Outcome::Named => return Err(Error::Child),
                };
                let expected = attempt.expected_completion(bundle.as_ref(), stage);
                let response = match owned.as_deref_mut() {
                    Some(owned) => owned.complete(&expected, bundle.as_ref(), None, timing),
                    None => store.complete_local_named_consumer(&attempt, bundle.as_ref(), stage),
                };
                timing.confirm_exact(&expected, response, || match owned {
                    Some(owned) => owned.retains_exact(&expected, bundle.as_ref(), None),
                    None => store.retains_local_named_consumer(&attempt, bundle.as_ref(), stage),
                })
            }
        }
    }
}

pub(super) enum Attempt {
    Producer(Box<LocalNamedAttempt>),
    Consumer(Box<LocalNamedConsumer>),
}

impl Attempt {
    fn admission(&self) -> &Admission {
        match self {
            Self::Producer(attempt) => attempt.admission(),
            Self::Consumer(attempt) => attempt.admission(),
        }
    }
}

enum Outcome {
    Named,
    Scalar(wire::Scalar),
    Failed(Option<AttemptFailure>),
}

fn failure(reply: AttemptReply, entry: &Entry<'_>) -> Result<Outcome> {
    match reply {
        AttemptReply::Failed => Ok(Outcome::Failed(None)),
        AttemptReply::ObjectFailed(stage) => Ok(Outcome::Failed(Some(stage.into()))),
        AttemptReply::ResourceFailed(stage) if !entry.task.resources.is_empty() => {
            Ok(Outcome::Failed(Some(AttemptFailure::Resource(stage))))
        }
        _ => Err(Error::Child),
    }
}

fn exchange<'a>(
    claim: &Admission,
    entry: &'a Entry<'a>,
    python: &Path,
    started: Instant,
    timing: Preparation<'_>,
    io: ObjectIo<'a>,
    stages: Vec<OwnedFd>,
) -> Result<AttemptReply> {
    timing.check()?;
    let request = Request {
        version: 1,
        source: entry.source,
        task: &entry.task.name,
        inputs: BTreeMap::new(),
        object_io: Some(io),
        artifacts: false,
        materialization_assets: &[],
        materialization_slots: None,
        requested_asset: None,
        requested_assets: None,
        completed_empty: false,
        empty_asset: None,
        recorded_assets: None,
    };
    let launch = child::Launch::Direct(python);
    let reply = match timing {
        Preparation::Legacy(_) => {
            child::run_launched(launch, &request, stages, started, claim.lease_until_ms)
        }
        Preparation::Renewing(watch) => child::run_renewed(launch, &request, stages, watch),
    }?;
    timing.check()?;
    Ok(reply)
}
