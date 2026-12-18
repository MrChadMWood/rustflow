//! Exact origin for the admitted scalar entry and the private named graph.
use super::{
    local_preview::{NAMESPACE, RUN, output_contract},
    *,
};
use crate::RegisteredPortOrigin;
use flow_model::{Error, identity::blob_digest};
use serde::Serialize;
#[cfg(target_os = "linux")]
use {
    crate::ConstructedNamedConsumer,
    flow_model::{
        Limits, ordinary_object::ObjectCodec, result_bundle::NamedReturnContract,
        workflow::partitions::ports::TaskOwner,
    },
    serde::Deserialize,
    std::collections::BTreeMap,
};

const FORMAT: &str = "rustflow/native-executable-origin/v1";
const MAX_PIN_BYTES: usize = 8192;
const MAX_SOURCE_BYTES: usize = 64 * 1024;

#[cfg(target_os = "linux")]
mod sdk_named;
#[cfg(target_os = "linux")]
pub use sdk_named::{
    BoundSdkNamedProducer, SdkConsumerAttempt, SdkConsumerResult, SdkConsumerStages,
    SdkNamedOrigin, SdkNamedProducerAttempt, SdkNamedProducerEvidence, SdkNamedStatus,
    SdkProducerResult, SdkProducerStages,
};
#[cfg(target_os = "linux")]
#[derive(Clone, Copy)]
pub(super) enum NamedConsumerOrigin<'a> {
    ImportFree(&'a CheckedNamedOrigin<'a>),
    Sdk(&'a SdkNamedOrigin),
}

#[cfg(target_os = "linux")]
impl<'a> NamedConsumerOrigin<'a> {
    pub(super) fn consumer(self) -> &'a Invocation {
        match self {
            Self::ImportFree(origin) => origin.consumer(),
            Self::Sdk(origin) => origin.consumer().0,
        }
    }

    pub(super) fn input(self) -> &'a LocalNamedInput {
        match self {
            Self::ImportFree(origin) => origin.input(),
            Self::Sdk(origin) => origin.consumer().1,
        }
    }

    pub(super) fn matches(self, conn: &Connection, phase: (i64, &str)) -> Result<bool> {
        match self {
            Self::ImportFree(origin) => origin.matches(conn, (1, "accepted"), Some(phase)),
            Self::Sdk(origin) => origin.matches_consumer_phase(conn, phase),
        }
    }
}

/// An opaque, checked submission/read expectation, not a worker token. It
/// can only be built from a store-verified registered port origin and the
/// exact preimage of a supported builder invocation.
#[derive(Debug, PartialEq, Eq)]
pub struct ExecutableOriginPin {
    invocation: Invocation,
    canonical: Vec<u8>,
    #[cfg(target_os = "linux")]
    worker: ExecutableWorkerPin,
}

/// The execution-relevant projection of the exact canonical origin. This is
/// metadata for the trusted parent/child exchange, not a dispatch token.
#[cfg(target_os = "linux")]
#[derive(Debug, PartialEq, Eq, Serialize)]
#[doc(hidden)]
pub struct ExecutableWorkerPin {
    source_digest: String,
    module: String,
    qualname: String,
    python: (u8, u8),
}

/// Private in-memory binding to the normal SQLite attempt. Not a public
/// dispatch token and not evidence that the worker checked its executable.
#[cfg(target_os = "linux")]
#[doc(hidden)]
pub struct LocalExecutableAttempt<'a> {
    pin: &'a ExecutableOriginPin,
    admission: Admission,
}

#[cfg(target_os = "linux")]
impl LocalExecutableAttempt<'_> {
    pub fn admission(&self) -> &Admission {
        &self.admission
    }

    pub(super) fn check(&self, conn: &Connection, fence: &Fence) -> Result<()> {
        if fence != &self.admission.fence || !matches_pin(conn, self.pin)? {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
    }
}

#[derive(Serialize)]
struct Evidence<'a> {
    namespace: &'a str,
    invocation: &'a Invocation,
    workspace: &'a str,
    registry_sequence: i64,
    admission: &'a str,
    plan: &'a str,
    definition: &'a str,
    port_name: &'a str,
    binding: &'a str,
    coordinate: &'a str,
    asset: &'a str,
    source: &'a str,
    callable: (&'a str, &'a str),
    environment: &'a str,
    portable_python: (u8, u8),
}

fn evidence<'a>(
    origin: &'a RegisteredPortOrigin,
    invocation: &'a Invocation,
    portable_python: (u8, u8),
) -> Evidence<'a> {
    let slot = origin.slot();
    Evidence {
        namespace: NAMESPACE,
        invocation,
        workspace: origin.workspace(),
        registry_sequence: origin.registry_sequence(),
        admission: origin.admission_digest(),
        plan: origin.admitted_plan_id(),
        definition: origin.port().owner().definition_id(),
        port_name: origin.port().name(),
        binding: &slot.binding,
        coordinate: &slot.coordinate,
        asset: &slot.asset,
        source: origin.source_digest(),
        callable: origin.callable(),
        environment: origin.environment_id(),
        portable_python,
    }
}

fn valid_entry_name(name: &str) -> bool {
    name.len() <= 64
        && name
            .bytes()
            .next()
            .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

impl ExecutableOriginPin {
    /// `invocation` is the actual builder entry, not an independently chosen
    /// ID or digest. V1 supports only a one-task scalar plan with no inputs,
    /// control edges, artifacts, or execution overrides.
    pub fn validate_local_scalar(
        origin: &RegisteredPortOrigin,
        source: &str,
        invocation: &Invocation,
    ) -> std::result::Result<Self, Error> {
        let task = origin.port().owner().task_path();
        if source.is_empty()
            || source.len() > MAX_SOURCE_BYTES
            || source.contains('\0')
            || !valid_entry_name(task)
        {
            return Err(Error("PORT_EXECUTABLE_PLAN_UNSUPPORTED"));
        }
        origin.verify_source_and_callable(source.as_bytes(), "rustflow_captured", task)?;
        let portable_python = origin
            .portable_python()
            .ok_or(Error("PORT_EXECUTABLE_ENVIRONMENT_UNSUPPORTED"))?;
        if &singleton_invocation(origin, source)? != invocation {
            return Err(Error("PORT_EXECUTABLE_ENTRY_MISMATCH"));
        }
        let canonical =
            serde_json::to_vec(&(FORMAT, evidence(origin, invocation, portable_python)))
                .map_err(|_| Error("PORT_EXECUTABLE_PLAN_INVALID"))?;
        if canonical.len() > MAX_PIN_BYTES {
            return Err(Error("RESOURCE_LIMIT"));
        }
        #[cfg(target_os = "linux")]
        let worker = {
            let (module, qualname) = origin.callable();
            ExecutableWorkerPin {
                source_digest: origin.source_digest().into(),
                module: module.into(),
                qualname: qualname.into(),
                python: portable_python,
            }
        };
        Ok(Self {
            invocation: invocation.clone(),
            canonical,
            #[cfg(target_os = "linux")]
            worker,
        })
    }

    pub fn invocation(&self) -> &Invocation {
        &self.invocation
    }
    pub fn canonical_bytes(&self) -> &[u8] {
        &self.canonical
    }
}

// Exact serialization order of the singleton subset of the builder's v1
// Plan/Task serializers. No parser for other plan shapes and no opaque plan
// digest supplied by the caller. Builder changes must preserve this preimage
// or introduce a new contract.
#[derive(Serialize)]
struct PlanTask<'a> {
    name: &'a str,
    inputs: std::collections::BTreeMap<&'a str, &'a str>,
}

fn ordinary_digest(source: &str, tasks: &[PlanTask<'_>]) -> std::result::Result<String, Error> {
    #[derive(Serialize)]
    struct Plan<'a> {
        version: u8,
        source: &'a str,
        tasks: &'a [PlanTask<'a>],
    }
    let mut bytes = b"rustflow/local-preview/plan/v1\0".to_vec();
    serde_json::to_writer(
        &mut bytes,
        &Plan {
            version: 1,
            source,
            tasks,
        },
    )
    .map_err(|_| Error("PORT_EXECUTABLE_PLAN_INVALID"))?;
    Ok(blob_digest(&bytes))
}

fn singleton_invocation(
    origin: &RegisteredPortOrigin,
    source: &str,
) -> std::result::Result<Invocation, Error> {
    let task = origin.port().owner().task_path();
    let ordinary = ordinary_digest(
        source,
        &[PlanTask {
            name: task,
            inputs: Default::default(),
        }],
    )?;
    let revision = blob_digest(
        format!(
            "rustflow/admitted-local-scalar/v1\0{ordinary}\0{}\0{}",
            origin.workspace(),
            origin.admission_digest()
        )
        .as_bytes(),
    );
    Ok(local_invocation(task, &revision, output_contract()))
}

fn local_invocation(task: &str, revision: &str, output_contract: String) -> Invocation {
    Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.into(),
            task: task.into(),
        },
        definition: revision.into(),
        inputs: blob_digest(b"rustflow/local-preview/bindings/v1\0{}"),
        output_contract,
        loss_policy: LossPolicy::Hold,
    }
}

#[cfg(target_os = "linux")]
pub type NamedOriginSubmission<'a> = (
    &'a RegisteredPortOrigin,
    &'a str,
    &'a Invocation,
    &'a NamedReturnContract,
    &'a Invocation,
    &'a LocalNamedInput,
    &'a ConstructedNamedConsumer,
);

#[cfg(target_os = "linux")]
pub(super) struct CheckedNamedOrigin<'a> {
    submission: NamedOriginSubmission<'a>,
    canonical: Vec<u8>,
    consumer_worker: ExecutableWorkerPin,
}

#[cfg(target_os = "linux")]
impl<'a> CheckedNamedOrigin<'a> {
    pub(super) fn contract(&self) -> &'a NamedReturnContract {
        self.submission.3
    }

    pub(super) fn producer_selection(
        &self,
    ) -> (&'a str, &'a NamedReturnContract, ExecutableWorkerPin) {
        let (origin, source, _, contract, _, _, _) = self.submission;
        let (module, qualname) = origin.callable();
        (
            source,
            contract,
            ExecutableWorkerPin {
                source_digest: origin.source_digest().into(),
                module: module.into(),
                qualname: qualname.into(),
                python: origin.portable_python().expect("checked named origin"),
            },
        )
    }

    pub(super) fn consumer_selection(&self) -> (&'a str, &ExecutableWorkerPin) {
        (self.submission.1, &self.consumer_worker)
    }

    pub(super) fn new(submission: NamedOriginSubmission<'a>) -> Result<Self> {
        let canonical = named_pin(submission)?;
        let (source_digest, (module, qualname), python) = submission.6.executable();
        Ok(Self {
            canonical,
            submission,
            consumer_worker: ExecutableWorkerPin {
                source_digest: source_digest.into(),
                module: module.into(),
                qualname: qualname.into(),
                python,
            },
        })
    }

    pub(super) fn producer(&self) -> &Invocation {
        self.submission.2
    }

    pub(super) fn consumer(&self) -> &Invocation {
        self.submission.4
    }

    pub(super) fn input(&self) -> &LocalNamedInput {
        self.submission.5
    }

    pub(super) fn matches_live_producer(&self, conn: &Connection) -> Result<bool> {
        self.matches(conn, (1, "claimed"), Some((0, "ready")))
    }

    pub(super) fn matches_accepted_producer(&self, conn: &Connection) -> Result<bool> {
        // Exact producer replay compares immutable graph identity, not the
        // current dependent lifecycle after the producer has accepted.
        self.matches(conn, (1, "accepted"), None)
    }

    pub(super) fn matches_consumer(&self, conn: &Connection, live: bool) -> Result<bool> {
        self.matches(
            conn,
            (1, "accepted"),
            Some(if live { (1, "claimed") } else { (0, "ready") }),
        )
    }

    pub(super) fn matches_accepted_consumer(&self, conn: &Connection) -> Result<bool> {
        self.matches(conn, (1, "accepted"), Some((1, "accepted")))
    }

    fn matches(
        &self,
        conn: &Connection,
        producer_state: (i64, &str),
        consumer_state: Option<(i64, &str)>,
    ) -> Result<bool> {
        let (_, _, producer, contract, consumer, input, _) = self.submission;
        matches_named_in_state(
            conn,
            producer,
            contract,
            consumer,
            input,
            &self.canonical,
            producer_state,
            consumer_state,
        )
    }
}

/// Producer provenance only. The SDK alternative cannot enter the legacy
/// stage, completion, or consumer APIs.
#[cfg(target_os = "linux")]
#[derive(Clone, Copy)]
pub(super) enum NamedProducerOrigin<'a> {
    ImportFree(&'a CheckedNamedOrigin<'a>),
    Sdk(&'a SdkNamedOrigin),
}

#[cfg(target_os = "linux")]
impl<'a> NamedProducerOrigin<'a> {
    pub(super) fn producer(self) -> &'a Invocation {
        match self {
            Self::ImportFree(origin) => origin.producer(),
            Self::Sdk(origin) => origin.producer().0,
        }
    }

    fn matches(self, conn: &Connection, phase: (i64, &str)) -> Result<bool> {
        match self {
            Self::ImportFree(origin) => origin.matches(conn, phase, Some((0, "ready"))),
            Self::Sdk(origin) => origin.matches_producer(conn, phase),
        }
    }

    /// Checked at the shared attempt insert in the same writer transaction.
    pub(super) fn check_first_claim(self, conn: &Connection, id: &InvocationId) -> Result<()> {
        if &self.producer().id != id || !self.matches(conn, (0, "ready"))? {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
    }
}

#[cfg(target_os = "linux")]
impl SqliteTaskStore {
    pub(super) fn verify_named_producer_fence(
        &self,
        fence: &Fence,
        origin: NamedProducerOrigin<'_>,
    ) -> Result<i64> {
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let lease = active_deadline(&tx, &self.deployment, fence, now(&tx)?)?;
        placement::registered_slot(&tx, &self.deployment, &fence.worker_incarnation)?;
        if fence.invocation != origin.producer().id
            || fence.epoch != 1
            || !origin.matches(&tx, (1, "claimed"))?
        {
            return Err(Rejection::Conflict.into());
        }
        tx.commit()?;
        Ok(lease.expires_at_ms)
    }
}

#[cfg(target_os = "linux")]
const NAMED_LIMITS: Limits = Limits {
    bytes: 1024,
    depth: 8,
    nodes: 64,
    integer_digits: 20,
};

#[cfg(target_os = "linux")]
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct NamedDeclaration {
    producer: String,
    slots: BTreeMap<String, ObjectCodec>,
}

#[cfg(target_os = "linux")]
#[derive(Serialize)]
pub struct NamedEdge<'a> {
    pub producer: &'a str,
    pub slot: &'a str,
    pub consumer: &'a str,
    pub parameter: &'a str,
}

#[cfg(target_os = "linux")]
pub fn named_origin_revision(
    origin: &RegisteredPortOrigin,
    source: &str,
    selection: &ConstructedNamedConsumer,
    edge: &NamedEdge<'_>,
) -> std::result::Result<String, Error> {
    named_identity(origin, source, selection, edge).map(|(revision, _, _)| revision)
}

/// Rebuild the supported Plan/Task preimage from the checked source and exact
/// planned edge, not from a caller-supplied revision or output digest.
#[cfg(target_os = "linux")]
fn named_identity(
    origin: &RegisteredPortOrigin,
    source: &str,
    selection: &ConstructedNamedConsumer,
    edge: &NamedEdge<'_>,
) -> std::result::Result<(String, NamedDeclaration, (u8, u8)), Error> {
    let unsupported = Error("PORT_NAMED_PLAN_UNSUPPORTED");
    if source.len() > MAX_SOURCE_BYTES
        || source.contains('\0')
        || edge.producer != origin.port().owner().task_path()
        || edge.producer == edge.consumer
        || ![edge.producer, edge.consumer, edge.parameter]
            .into_iter()
            .all(valid_entry_name)
    {
        return Err(unsupported);
    }
    origin.verify_source_and_callable(source.as_bytes(), "rustflow_captured", edge.producer)?;
    let python = origin
        .portable_python()
        .ok_or(Error("PORT_EXECUTABLE_ENVIRONMENT_UNSUPPORTED"))?;
    let line = source
        .lines()
        .next()
        .and_then(|line| line.strip_prefix("# rustflow-private-named-v1: "))
        .ok_or(unsupported)?;
    let declaration: NamedDeclaration =
        serde_json::from_value(flow_model::json::parse(line.as_bytes(), NAMED_LIMITS)?)
            .map_err(|_| unsupported)?;
    if declaration.producer != edge.producer || !declaration.slots.contains_key(edge.slot) {
        return Err(unsupported);
    }
    selection.verify_producer(origin)?;
    let (selected_output, selected_input) = selection.ports();
    if selected_output.name() != edge.slot
        || selected_input.owner().task_path() != edge.consumer
        || selected_input.name() != edge.parameter
    {
        return Err(Error("PORT_CONSUMER_EDGE_MISMATCH"));
    }
    let (_, _, consumer_python) = selection.executable();
    selection.verify_selection(
        source.as_bytes(),
        ("rustflow_captured", edge.consumer),
        consumer_python,
    )?;
    let mut tasks = [
        PlanTask {
            name: edge.producer,
            inputs: Default::default(),
        },
        PlanTask {
            name: edge.consumer,
            inputs: BTreeMap::from([(edge.parameter, edge.producer)]),
        },
    ];
    tasks.sort_unstable_by_key(|task| task.name);
    let ordinary = ordinary_digest(source, &tasks)?;
    let mut preimage = b"rustflow/admitted-local-named/v2\0".to_vec();
    serde_json::to_writer(
        &mut preimage,
        &(
            origin.workspace(),
            origin.admission_digest(),
            selection,
            ordinary,
            &declaration,
            edge,
        ),
    )
    .map_err(|_| unsupported)?;
    Ok((blob_digest(&preimage), declaration, python))
}

#[cfg(target_os = "linux")]
pub(super) fn named_pin(submission: NamedOriginSubmission<'_>) -> Result<Vec<u8>> {
    let (origin, source, producer, contract, consumer, input, selection) = submission;
    let edge = NamedEdge {
        producer: &producer.id.task,
        consumer: &consumer.id.task,
        parameter: input.parameter(),
        slot: input.slot(),
    };
    let (revision, declaration, python) =
        named_identity(origin, source, selection, &edge).map_err(|_| Rejection::Invalid)?;
    let owner = TaskOwner::new(
        &format!("definition:{revision}"),
        edge.producer,
        NAMED_LIMITS,
    )
    .map_err(|_| Rejection::Invalid)?;
    let expected = NamedReturnContract::new(owner, declaration.slots.clone().into_iter().collect())
        .map_err(|_| Rejection::Invalid)?;
    require(
        super::named_returns::local_shape(&expected)
            && &expected == contract
            && &local_invocation(edge.producer, &revision, expected.digest()) == producer,
    )?;
    let checked_input = LocalNamedInput::new(edge.parameter, &producer.id, &expected, edge.slot)?;
    let mut checked_consumer = local_invocation(edge.consumer, &revision, output_contract());
    checked_consumer.inputs = checked_input.digest();
    require(input == &checked_input && consumer == &checked_consumer)?;
    let canonical = serde_json::to_vec(&(
        "rustflow/native-named-executable-origin/v2",
        evidence(origin, producer, python),
        selection,
        consumer,
        declaration,
        edge,
    ))
    .map_err(|_| Rejection::Invalid)?;
    require(canonical.len() <= MAX_PIN_BYTES)?;
    Ok(canonical)
}

/// The same graph pin on both existing invocation rows keeps both claims
/// fail-closed under the established origin guard. No new table or format.
pub(super) fn retain(conn: &Connection, id: &InvocationId, canonical: &[u8]) -> Result<()> {
    if conn.execute(
        "UPDATE invocation SET origin_required = 1, executable_origin = ?4
         WHERE (run,revision,task) = (?1,?2,?3) AND epoch = 0 AND state = 'ready'
             AND origin_required = 0 AND executable_origin IS NULL",
        params![id.run, id.revision, id.task, canonical],
    )? != 1
    {
        return Err(CommandError::Format);
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub(super) fn matches_named(
    conn: &Connection,
    producer: &Invocation,
    contract: &NamedReturnContract,
    consumer: &Invocation,
    input: &LocalNamedInput,
    canonical: &[u8],
) -> Result<bool> {
    matches_named_in_state(
        conn,
        producer,
        contract,
        consumer,
        input,
        canonical,
        (0, "ready"),
        Some((0, "ready")),
    )
}

#[cfg(target_os = "linux")]
#[allow(
    clippy::too_many_arguments,
    reason = "compare exact pair, edge and both lifecycle phases"
)]
fn matches_named_in_state(
    conn: &Connection,
    producer: &Invocation,
    contract: &NamedReturnContract,
    consumer: &Invocation,
    input: &LocalNamedInput,
    canonical: &[u8],
    producer_state: (i64, &str),
    consumer_state: Option<(i64, &str)>,
) -> Result<bool> {
    match (
        read_invocation(conn, &producer.id)?,
        read_invocation(conn, &consumer.id)?,
    ) {
        (None, None) => return Ok(false),
        (Some(_), Some(_)) => (),
        _ => return Err(Rejection::Conflict.into()),
    }
    for invocation in [producer, consumer] {
        let id = &invocation.id;
        let phase = if id == &producer.id {
            Some(producer_state)
        } else {
            consumer_state
        };
        let (epoch, state) = phase.unwrap_or((-1, ""));
        let attempt_state = match state {
            "claimed" => "dispatch",
            "cancel_held" => "held",
            other => other,
        };
        let exact = conn.query_row(
            "SELECT origin_required = 1 AND executable_origin IS ?4
               AND (?5 = -1 OR (epoch = ?5 AND state = ?6
               AND NOT EXISTS (SELECT 1 FROM attempt a WHERE (run,revision,task) = (?1,?2,?3)
                   AND (?5 = 0 OR a.epoch <> ?5 OR a.state <> ?7
                         OR a.placement_revision IS NOT NULL OR a.dispatch_gate IS NOT NULL
                         OR (?8 AND a.named_input IS NOT NULL)))))
             FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
            params![
                id.run,
                id.revision,
                id.task,
                canonical,
                epoch,
                state,
                attempt_state,
                id == &producer.id,
            ],
            |row| row.get::<_, bool>(0),
        )?;
        if !exact || !write_scope::matches_declaration(conn, id, None)? {
            return Err(Rejection::Conflict.into());
        }
    }
    if super::named_returns::read_contract(conn, &producer.id)?.as_ref() != Some(contract)
        || super::named_returns::read_raw(conn, &consumer.id)?.is_some()
        || conn.query_row(
            "SELECT count(*) FROM (SELECT 1 FROM invocation LIMIT 3)",
            [],
            |row| row.get::<_, i64>(0),
        )? != 2
    {
        return Err(Rejection::Conflict.into());
    }
    super::preview_retry::verify_pins(conn, producer, &[], None, None)?;
    input.verify_edge_pins(conn, consumer, None)?;
    Ok(true)
}

pub(super) fn guarded(conn: &Connection, id: &InvocationId) -> Result<bool> {
    #[cfg(target_os = "linux")]
    if id.run == super::preview_materialization::monthly::RUN {
        return Ok(true);
    }
    Ok(conn
        .query_row(
            // A named task checks every peer; any other task only the named
            // peers, through their index, so the check stays bounded at scale.
            "SELECT i.origin_required OR i.executable_origin IS NOT NULL
                OR (i.run = 'local-preview-v1' AND CASE
                    WHEN i.named_only OR i.named_returns IS NOT NULL THEN EXISTS (
                        SELECT 1 FROM invocation peer
                        WHERE (peer.run,peer.revision) = (i.run,i.revision)
                            AND peer.task <> i.task
                            AND (peer.origin_required OR peer.executable_origin IS NOT NULL))
                    ELSE EXISTS (
                        SELECT 1 FROM invocation peer INDEXED BY invocation_named
                        WHERE (peer.run,peer.revision) = (i.run,i.revision)
                            AND peer.task <> i.task
                            AND (peer.named_only OR peer.named_returns IS NOT NULL)
                            AND (peer.origin_required OR peer.executable_origin IS NOT NULL))
                    END)
             FROM invocation i WHERE (i.run,i.revision,i.task) = (?1,?2,?3)",
            params![id.run, id.revision, id.task],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(false))
}

pub(super) fn present(conn: &Connection) -> Result<bool> {
    #[cfg(target_os = "linux")]
    if super::preview_materialization::monthly::exists(conn)? {
        return Ok(true);
    }
    Ok(conn.query_row("SELECT EXISTS (SELECT 1 FROM invocation WHERE origin_required OR executable_origin IS NOT NULL)", [], |r| r.get(0))?)
}

#[cfg(all(target_os = "linux", feature = "named-decoder-fixture"))]
pub(super) fn has_sdk_named_pin(conn: &Connection, id: &InvocationId) -> Result<bool> {
    let pin: Option<Vec<u8>> = conn.query_row(
        "SELECT CASE WHEN origin_required AND length(executable_origin) BETWEEN 1 AND ?4
           THEN executable_origin END FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
        params![id.run, id.revision, id.task, MAX_PIN_BYTES as i64],
        |row| row.get(0),
    )?;
    let prefix = format!("[\"{}\",", sdk_named::FORMAT);
    Ok(pin
        .is_some_and(|pin| pin.starts_with(prefix.as_bytes()) && blob_digest(&pin) == id.revision))
}

impl SqliteTaskStore {
    /// Submit a single native plan and its pin atomically. An
    /// existing unpinned invocation cannot be upgraded, even with equal fields.
    pub fn submit_local_executable_origin(
        &mut self,
        expected: &Deployment,
        pin: &ExecutableOriginPin,
    ) -> Result<()> {
        let invocation = pin.invocation();
        let submit = Self::prepare_bound_submission(invocation, None, &[], None, None, None)?;
        self.write(|tx, current| {
            require_deployment(current, expected)?;
            if matches_pin(tx, pin)? {
                return Ok(());
            }
            submit(tx, current)?;
            retain(tx, &invocation.id, pin.canonical_bytes())
        })
    }

    /// One native read snapshot, comparing trusted expectation with both the
    /// declaration and exact canonical provenance. False means no invocation.
    /// An existing row without the pin, or with different pins, is an error.
    pub fn verify_local_executable_origin(
        &self,
        expected: &Deployment,
        pin: &ExecutableOriginPin,
    ) -> Result<bool> {
        require_deployment(&self.deployment, expected)?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, expected)?;
        let matched = matches_pin(&tx, pin)?;
        tx.commit()?;
        Ok(matched)
    }

    /// Join the exact pin to the normal first attempt under the SQLite writer
    /// transaction. This route is not part of ordinary discovery or dispatch.
    #[cfg(target_os = "linux")]
    #[doc(hidden)]
    pub fn claim_local_executable_origin<'a>(
        &mut self,
        expected: &Deployment,
        pin: &'a ExecutableOriginPin,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<LocalExecutableAttempt<'a>>> {
        require_deployment(&self.deployment, expected)?;
        self.claim_inner(
            &pin.invocation.id,
            worker,
            lease_ms,
            None,
            None,
            protected::ClaimRoute::LocalExecutable(pin),
        )
        .map(|admission| admission.map(|admission| LocalExecutableAttempt { pin, admission }))
    }

    /// Recheck the pin and the current native fence in one read snapshot, then
    /// return its exact worker projection. No source is retained or loaded.
    /// The snapshot ends before worker execution; this does not renew the lease
    /// or replace the child's checks of its bytes, callable and interpreter.
    #[cfg(target_os = "linux")]
    #[doc(hidden)]
    pub fn verify_local_executable_attempt<'pin>(
        &self,
        attempt: &LocalExecutableAttempt<'pin>,
    ) -> Result<&'pin ExecutableWorkerPin> {
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let fence = &attempt.admission.fence;
        active_deadline(&tx, &self.deployment, fence, now(&tx)?)?;
        attempt.check(&tx, fence)?;
        tx.commit()?;
        Ok(&attempt.pin.worker)
    }

    /// Retain only a normal inline scalar receipt or a definitive task failure.
    /// Exact replay is metadata-only and uses the original attempt, not a claim.
    #[cfg(target_os = "linux")]
    #[doc(hidden)]
    pub fn complete_local_executable_attempt(
        &mut self,
        attempt: &LocalExecutableAttempt<'_>,
        bundle: Option<&flow_model::result_bundle::ResultBundle>,
    ) -> Result<Receipt> {
        if let Some(bundle) = bundle {
            require(bundle.is_inline_ordinary() && bundle.workspace() == NAMESPACE)?;
        }
        let fence = attempt.admission.fence.clone();
        let completion = Completion {
            commit: format!("local:{}", fence.attempt),
            fence,
            status: bundle.map_or(OutcomeStatus::Failed, |bundle| bundle.status()),
            outcome: bundle.map_or_else(local_preview::failed_outcome, |bundle| {
                bundle.outcome_digest()
            }),
        };
        self.complete_with(
            &completion,
            bundle,
            None,
            None,
            false,
            None,
            Some(super::local_named_attempt::Authority::ExecutableOrigin(
                attempt,
            )),
        )
    }
}

pub(super) fn require_deployment(actual: &Deployment, expected: &Deployment) -> Result<()> {
    if actual != expected || actual.namespace != NAMESPACE {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

pub(super) fn matches_pin(conn: &Connection, pin: &ExecutableOriginPin) -> Result<bool> {
    let id = &pin.invocation.id;
    let Some(stored) = read_invocation(conn, id)? else {
        return Ok(false);
    };
    let valid = conn.query_row("SELECT origin_required = 1 AND executable_origin IS ?4
        AND scope_count = 0 AND required_outputs IS NULL AND capture_contract IS NULL
        AND consumption_contract IS NULL AND protected_binding IS NULL AND protected_consumption IS NULL
        AND NOT gated_dispatch AND gated_recipe IS NULL AND NOT once_only AND combined_plan IS NULL
        AND NOT named_only AND named_returns IS NULL
        FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
        params![id.run,id.revision,id.task,pin.canonical_bytes()], |r| r.get::<_, bool>(0))?;
    if !valid
        || stored.invocation != pin.invocation
        || stored.placement.is_some()
        || stored.predecessors != "[]"
        || stored.retry.is_some()
        || stored.deadline_at_ms.is_some()
        || stored.all_done
        || !write_scope::matches_declaration(conn, id, None)?
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(true)
}

pub(super) fn check_first_claim(conn: &Connection, pin: &ExecutableOriginPin) -> Result<()> {
    let id = &pin.invocation.id;
    if !matches_pin(conn, pin)?
        || conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM attempt WHERE (run,revision,task) = (?1,?2,?3))
                OR EXISTS (SELECT 1 FROM invocation WHERE (run,revision) = (?1,?2) AND task <> ?3)",
            params![id.run, id.revision, id.task],
            |row| row.get::<_, bool>(0),
        )?
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
mod named_submission_tests;
