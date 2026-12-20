//! Native pins for dedicated ordinary object previews.

use super::*;
use flow_model::{
    identity::blob_digest,
    ordinary_object::{CodecId, ObjectCodec, ObjectFailure, ObjectPlan},
    preview_submission::{
        PreviewSubmission, TerminalRules, validate_checkpoint_preview_plan, validate_preview_plan,
    },
    result_bundle::ResultBundle,
};
use flow_store::native_task::local_preview::OrdinaryInputBindings;
use flow_store::native_task::local_preview::{NAMESPACE, RUN, TaskSnapshot};
use std::collections::BTreeMap;

const MAX_PLAN_BYTES: usize = 65_536;
// A separate, explicitly admitted PostgreSQL route. The original shared S3
// encoding is the unprefixed canonical ObjectPlan and remains unchanged.
const LOCAL_PLAN_TAG: &[u8] = b"rustflow/pg-local-json/v1\0";
// The same runner-managed routes (placement, retry, codecs, input pins) with
// accepted bytes in a deployment-configured versioned S3 bucket. Each accepted
// reference pins the exact provider version.
const CONFIGURED_S3_PLAN_TAG: &[u8] = b"rustflow/pg-configured-s3/v1\0";
static NO_DEADLINES: BTreeMap<String, i64> = BTreeMap::new();
// A version ID can itself be 1024 bytes. This is a metadata bound, not an
// artifact payload limit, and does not widen the local preview's other routes.
pub(super) const MAX_BUNDLE_BYTES: i32 = 2048;

pub(super) struct RetainedPlan {
    pub revision: String,
    pub digest: String,
    pub objects: ObjectPlan,
    storage: Storage,
    bytes: Vec<u8>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Storage {
    SharedS3,
    LocalCas,
    ConfiguredS3,
}

/// Where the trusted installed runner keeps accepted managed-object bytes.
/// The choice is pinned in the retained plan and its output contract; a
/// resume, placement replacement or acceptance with the other storage is
/// refused rather than reinterpreted.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub enum ManagedObjectStorage {
    /// A private local CAS directory on the runner host.
    #[default]
    LocalCas,
    /// A deployment-configured versioned S3-compatible bucket.
    VersionedS3,
}

impl From<ManagedObjectStorage> for Storage {
    fn from(value: ManagedObjectStorage) -> Self {
        match value {
            ManagedObjectStorage::LocalCas => Self::LocalCas,
            ManagedObjectStorage::VersionedS3 => Self::ConfiguredS3,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PlanRoute {
    Ordinary,
    Placed,
    Linked,
}

impl PostgresTasks {
    /// Output contract for a PostgreSQL local-CAS graph. The provider tag
    /// participates in this pin, not in the portable codec descriptor.
    pub fn local_json_output_contract(objects: &ObjectPlan) -> String {
        Self::managed_output_contract(objects, ManagedObjectStorage::LocalCas)
    }

    /// Output contract of a runner-managed object graph for one storage choice.
    pub fn managed_output_contract(objects: &ObjectPlan, storage: ManagedObjectStorage) -> String {
        let storage = storage.into();
        let bytes = encode(objects, storage).expect("ordinary object plan JSON");
        plan_digest(objects, storage, &bytes)
    }

    /// Select where this handle's runner-managed object graphs keep accepted
    /// bytes. Only submission and exact verification use it; acceptance and
    /// reads follow the retained plan.
    pub fn set_managed_object_storage(&mut self, storage: ManagedObjectStorage) {
        self.object_storage = storage;
    }

    pub fn managed_object_storage(&self) -> ManagedObjectStorage {
        self.object_storage
    }

    /// Install a fresh ordinary strict JSON v1 graph in a dedicated local
    /// preview. Managed outputs require the trusted runner's local CAS; other
    /// tasks use inline scalars. This grants no shared provider authority.
    pub fn submit_local_json_plan(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        objects: &ObjectPlan,
    ) -> Result<(), Error> {
        self.submit_local_json_plan_with_inputs(tasks, objects, None)
    }

    pub fn submit_local_json_plan_with_inputs(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        objects: &ObjectPlan,
        inputs: Option<&OrdinaryInputBindings>,
    ) -> Result<(), Error> {
        self.submit_local_object_schedule(tasks, objects, inputs, &NO_RULES, &NO_DEADLINES)
    }

    /// Install a fresh unconfigured runner-managed object graph with optional
    /// immutable absolute Unix-ms cutoffs. A cutoff bounds admission, the
    /// claim lease and acceptance, including managed staging; it does not
    /// prove a dispatched body stopped. Graphs with control-only `all_done`
    /// joins are installed by `initialize_local_object_schedule`.
    #[doc(hidden)]
    pub fn submit_local_object_schedule(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        objects: &ObjectPlan,
        inputs: Option<&OrdinaryInputBindings>,
        rules: &TerminalRules,
        deadlines: &BTreeMap<String, i64>,
    ) -> Result<(), Error> {
        // Terminal rules are pinned only with the original incarnation: a
        // join graph must use `initialize_local_object_schedule`.
        validate(rules.is_empty())?;
        let plan = ObjectPlanPins::scheduled(
            &self.deployment,
            tasks,
            objects,
            self.object_storage,
            rules,
            deadlines,
        )?;
        self.command(|tx| submit_local_json_in(tx, plan, inputs))
    }

    /// Initialize a fresh dedicated preview and install a scheduled
    /// runner-managed object graph in the same transaction. Terminal rules
    /// can only be pinned while the original incarnation is created, so a
    /// graph with `all_done` joins must use this bootstrap. A join receives
    /// no result data and settles on each parent's accepted object or scalar
    /// success or definitive scalar or object stage failure.
    #[cfg(feature = "unix-control")]
    #[doc(hidden)]
    pub fn initialize_local_object_schedule(
        mut client: Client,
        storage: ManagedObjectStorage,
        tasks: &[PreviewSubmission<'_>],
        objects: &ObjectPlan,
        inputs: Option<&OrdinaryInputBindings>,
        rules: &TerminalRules,
        deadlines: &BTreeMap<String, i64>,
    ) -> Result<Self, Error> {
        let mut tx = transaction(&mut client)?;
        let deployment = local_preview::initialize_preview(&mut tx, None)?;
        let plan =
            ObjectPlanPins::scheduled(&deployment, tasks, objects, storage, rules, deadlines)?;
        submit_local_json_in(&mut tx, plan, inputs)?;
        tx.commit()?;
        Ok(Self {
            client: RefCell::new(client),
            deployment,
            object_storage: storage,
            report: Default::default(),
        })
    }

    /// Verify the exact scheduled graph, with its retained rules and cutoffs,
    /// and return the same read-only cut for input preflight.
    #[doc(hidden)]
    pub fn verify_local_object_schedule(
        &self,
        tasks: &[PreviewSubmission<'_>],
        objects: &ObjectPlan,
        inputs: Option<&OrdinaryInputBindings>,
        rules: &TerminalRules,
        deadlines: &BTreeMap<String, i64>,
    ) -> Result<Vec<TaskSnapshot>, Error> {
        let pins = ObjectPlanPins::scheduled(
            &self.deployment,
            tasks,
            objects,
            self.object_storage,
            rules,
            deadlines,
        )?;
        self.inspect_preview(|tx| pins.verify_retained_with_inputs(tx, inputs))
    }

    /// Verify the exact tagged local JSON graph on an active deployment and
    /// return the same read-only cut for input preflight. This does not grant
    /// a fence or read the CAS; a later claim must bind its own predecessors.
    pub fn verify_local_json_plan(
        &self,
        tasks: &[PreviewSubmission<'_>],
        objects: &ObjectPlan,
    ) -> Result<Vec<TaskSnapshot>, Error> {
        self.verify_local_json_plan_with_inputs(tasks, objects, None)
    }

    pub fn verify_local_json_plan_with_inputs(
        &self,
        tasks: &[PreviewSubmission<'_>],
        objects: &ObjectPlan,
        inputs: Option<&OrdinaryInputBindings>,
    ) -> Result<Vec<TaskSnapshot>, Error> {
        let pins =
            ObjectPlanPins::local_json(&self.deployment, tasks, objects, self.object_storage)?;
        self.inspect_preview(|tx| pins.verify_retained_with_inputs(tx, inputs))
    }

    /// Install a fresh ordinary graph with immutable output codec pins. Tasks
    /// absent from the map must return inline scalars; the others require an
    /// exact versioned S3 return through `complete_s3_bundle`. No placement,
    /// retry, restore, private CAS, or linked revisions on this route.
    pub fn submit_shared_object_plan(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        objects: &ObjectPlan,
    ) -> Result<(), Error> {
        self.submit_shared_object_plan_with_deadlines(tasks, objects, &BTreeMap::new())
    }

    /// Install a fresh shared object/scalar graph with optional immutable,
    /// per-task absolute Unix-ms cutoffs. Missing keys retain unbounded task
    /// authority (still subject to renewable leases). Past cutoffs are valid
    /// pins but do not authorize new dispatches.
    pub fn submit_shared_object_plan_with_deadlines(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        objects: &ObjectPlan,
        deadlines: &BTreeMap<String, i64>,
    ) -> Result<(), Error> {
        let plan = ObjectPlanPins::validate(&self.deployment, tasks, objects, deadlines)?;
        self.command(|tx| plan.install(tx))
    }

    /// Verify exact retained graph and codec pins in one active snapshot.
    /// This does not register a worker, grant a fence, or read artifact bytes.
    pub fn verify_shared_object_plan(
        &self,
        tasks: &[PreviewSubmission<'_>],
        objects: &ObjectPlan,
    ) -> Result<(), Error> {
        self.verify_shared_object_plan_with_deadlines(tasks, objects, &BTreeMap::new())
    }

    /// Compare the retained graph, codecs, and exact cutoff presence and values.
    /// Time passing does not change the outcome of this metadata verification.
    pub fn verify_shared_object_plan_with_deadlines(
        &self,
        tasks: &[PreviewSubmission<'_>],
        objects: &ObjectPlan,
        deadlines: &BTreeMap<String, i64>,
    ) -> Result<(), Error> {
        self.verify_object_plan(tasks, objects, deadlines, Storage::SharedS3)
            .map(drop)
    }

    fn verify_object_plan(
        &self,
        tasks: &[PreviewSubmission<'_>],
        objects: &ObjectPlan,
        deadlines: &BTreeMap<String, i64>,
        storage: Storage,
    ) -> Result<Vec<TaskSnapshot>, Error> {
        let pins = ObjectPlanPins::validate_for(
            &self.deployment,
            tasks,
            objects,
            deadlines,
            storage,
            PlanRoute::Ordinary,
        )?;
        self.inspect_preview(|tx| pins.verify_retained(tx))
    }
}

pub(super) fn submit_local_json_in(
    tx: &mut impl TransactionSql,
    plan: ObjectPlanPins<'_, '_>,
    inputs: Option<&OrdinaryInputBindings>,
) -> Result<(), Error> {
    let deployment = plan.deployment;
    let revision = &plan.tasks[0].invocation.id.revision;
    plan.install(tx)?;
    local_preview::ordinary_inputs::pin(tx, deployment, revision, inputs)
}

/// Exact graph and codec pins shared by fresh submission and retained verification.
pub(super) struct ObjectPlanPins<'a, 'plan> {
    deployment: &'a Deployment,
    tasks: &'a [PreviewSubmission<'plan>],
    deadlines: &'a BTreeMap<String, i64>,
    rules: &'a TerminalRules,
    digest: String,
    bytes: Vec<u8>,
    storage: Storage,
    /// The placed object-input checkpoint consumer, if the graph has one.
    checkpoint: Option<&'a InvocationId>,
}

static NO_RULES: TerminalRules = TerminalRules::new();

impl<'a, 'plan> ObjectPlanPins<'a, 'plan> {
    /// A fresh unconfigured runner-managed graph with optional joins, cutoffs
    /// and classified retries.
    pub(super) fn scheduled(
        deployment: &'a Deployment,
        tasks: &'a [PreviewSubmission<'plan>],
        objects: &ObjectPlan,
        storage: ManagedObjectStorage,
        rules: &'a TerminalRules,
        deadlines: &'a BTreeMap<String, i64>,
    ) -> Result<Self, Error> {
        let mut pins = Self::validate_for(
            deployment,
            tasks,
            objects,
            deadlines,
            storage.into(),
            PlanRoute::Ordinary,
        )?;
        // As on the scalar route, a cutoff task does not also retry; joins,
        // cutoffs and retries on other tasks share one plan.
        validate(tasks.iter().all(|task| {
            task.retry.is_none() || !deadlines.contains_key(&task.invocation.id.task)
        }))?;
        if !rules.is_empty() {
            #[cfg(all(unix, feature = "unix-control"))]
            {
                local_preview::validate_control_plan(tasks, rules)?;
                validate(rules.values().all(|rule| !rule.is_hook()))?;
            }
            #[cfg(not(all(unix, feature = "unix-control")))]
            return Err(Rejection::Invalid.into());
        }
        pins.rules = rules;
        Ok(pins)
    }

    pub(super) fn local_json(
        deployment: &'a Deployment,
        tasks: &'a [PreviewSubmission<'plan>],
        objects: &ObjectPlan,
        storage: ManagedObjectStorage,
    ) -> Result<Self, Error> {
        Self::validate_for(
            deployment,
            tasks,
            objects,
            &NO_DEADLINES,
            storage.into(),
            PlanRoute::Ordinary,
        )
    }

    pub(super) fn placed_local_json(
        deployment: &'a Deployment,
        tasks: &'a [PreviewSubmission<'plan>],
        objects: &ObjectPlan,
        storage: ManagedObjectStorage,
    ) -> Result<Self, Error> {
        Self::validate_for(
            deployment,
            tasks,
            objects,
            &NO_DEADLINES,
            storage.into(),
            PlanRoute::Placed,
        )
    }

    /// A placed local-CAS graph whose scalar-output consumer of managed
    /// objects is the authored checkpoint root. Its `RetrySafe` declaration
    /// authorizes only re-entry from the committed checkpoint.
    pub(super) fn placed_local_checkpoint(
        deployment: &'a Deployment,
        tasks: &'a [PreviewSubmission<'plan>],
        objects: &ObjectPlan,
        storage: ManagedObjectStorage,
        root: &'a InvocationId,
    ) -> Result<Self, Error> {
        validate(storage == ManagedObjectStorage::LocalCas)?;
        let (digest, bytes) = validate_request(
            deployment,
            tasks,
            objects,
            &NO_DEADLINES,
            Storage::LocalCas,
            PlanRoute::Placed,
            Some(root),
        )?;
        Ok(Self {
            deployment,
            tasks,
            deadlines: &NO_DEADLINES,
            rules: &NO_RULES,
            digest,
            bytes,
            storage: Storage::LocalCas,
            checkpoint: Some(root),
        })
    }

    pub(super) fn checkpoint_root(&self) -> Option<&'a InvocationId> {
        self.checkpoint
    }

    /// Validate a placed local graph before a dedicated database exists.
    pub(super) fn validate_placed_local(
        tasks: &[PreviewSubmission<'_>],
        objects: &ObjectPlan,
    ) -> Result<(), Error> {
        let deployment = Deployment {
            namespace: NAMESPACE.into(),
            incarnation: String::new(),
        };
        validate_request(
            &deployment,
            tasks,
            objects,
            &NO_DEADLINES,
            Storage::LocalCas,
            PlanRoute::Placed,
            None,
        )
        .map(drop)
    }

    /// The manifest retains the full source codec plan, even for omitted
    /// invocations. The caller must have verified the exact link first.
    pub(super) fn linked_local_json(
        deployment: &'a Deployment,
        tasks: &'a [PreviewSubmission<'plan>],
        objects: &ObjectPlan,
    ) -> Result<Self, Error> {
        Self::validate_for(
            deployment,
            tasks,
            objects,
            &NO_DEADLINES,
            Storage::LocalCas,
            PlanRoute::Linked,
        )
    }

    pub(super) fn validate(
        deployment: &'a Deployment,
        tasks: &'a [PreviewSubmission<'plan>],
        objects: &ObjectPlan,
        deadlines: &'a BTreeMap<String, i64>,
    ) -> Result<Self, Error> {
        Self::validate_for(
            deployment,
            tasks,
            objects,
            deadlines,
            Storage::SharedS3,
            PlanRoute::Ordinary,
        )
    }

    fn validate_for(
        deployment: &'a Deployment,
        tasks: &'a [PreviewSubmission<'plan>],
        objects: &ObjectPlan,
        deadlines: &'a BTreeMap<String, i64>,
        storage: Storage,
        route: PlanRoute,
    ) -> Result<Self, Error> {
        let (digest, bytes) =
            validate_request(deployment, tasks, objects, deadlines, storage, route, None)?;
        Ok(Self {
            deployment,
            tasks,
            deadlines,
            rules: &NO_RULES,
            digest,
            bytes,
            storage,
            checkpoint: None,
        })
    }

    pub(super) fn read_retained(
        &self,
        tx: &mut impl TransactionSql,
    ) -> Result<RetainedPlan, Error> {
        let plan = read(tx, self.deployment)?.ok_or(Rejection::Conflict)?;
        if plan.storage != self.storage
            || plan.revision != self.tasks[0].invocation.id.revision
            || plan.digest != self.digest
            || plan.bytes != self.bytes
        {
            return Err(Rejection::Conflict.into());
        }
        Ok(plan)
    }

    pub(super) fn verify_retained(
        &self,
        tx: &mut impl TransactionSql,
    ) -> Result<Vec<TaskSnapshot>, Error> {
        self.verify_retained_with_inputs(tx, None)
    }

    pub(super) fn verify_retained_with_inputs(
        &self,
        tx: &mut impl TransactionSql,
        inputs: Option<&OrdinaryInputBindings>,
    ) -> Result<Vec<TaskSnapshot>, Error> {
        if placement::read_head(tx)?.is_some() {
            return Err(Rejection::Conflict.into());
        }
        let plan = self.read_retained(tx)?;
        if plan.runner_managed() {
            local_preview::ordinary_inputs::verify(tx, self.deployment, Some(&plan), inputs)?;
        }
        let snapshot =
            local_preview::read_tasks_with_objects(tx, self.deployment, None, Some(&plan))?;
        if snapshot.len() != self.tasks.len()
            || !snapshot
                .iter()
                .filter_map(|task| task.terminal_rule.map(|rule| (&task.name, rule)))
                .eq(self.rules.iter().map(|(name, &rule)| (name, rule)))
        {
            return Err(Rejection::Conflict.into());
        }
        for task in self.tasks {
            ordinary_retry::verify_preview_pins_with_cutoff(
                tx,
                task.invocation,
                task.predecessors,
                task.retry,
                None,
                self.deadlines.get(&task.invocation.id.task).copied(),
            )?;
        }
        Ok(snapshot)
    }

    pub(super) fn install(self, tx: &mut impl TransactionSql) -> Result<(), Error> {
        local_preview::prepare_fresh_plan(tx, self.deployment)?;
        if placement::lock_head(tx, false)?.is_some() || local_preview::has_link(tx)? || exists(tx)?
        {
            return Err(Rejection::Conflict.into());
        }
        self.insert(tx, &BTreeMap::new())?;
        local_preview::insert_terminal_rules(tx, &self.tasks[0].invocation.id.revision, self.rules)
    }

    pub(super) fn insert(
        &self,
        tx: &mut impl TransactionSql,
        bindings: &BTreeMap<String, Vec<u8>>,
    ) -> Result<(), Error> {
        local_preview::insert_plan_with(tx, self.tasks, bindings, |task| match task.retry {
            _ if self.checkpoint == Some(&task.invocation.id) => {
                placement::CompletionPin::PreviewDeferral(None)
            }
            Some(retry) => placement::CompletionPin::PreviewRetry(Some(retry)),
            None => placement::CompletionPin::PreviewCutoff(
                self.deadlines.get(&task.invocation.id.task).copied(),
            ),
        })?;
        tx.execute(
            "INSERT INTO flow_native_v1.preview_object_plan VALUES (true, $1, $2, $3)",
            &[
                &self.tasks[0].invocation.id.revision,
                &self.digest,
                &self.bytes,
            ],
        )?;
        Ok(())
    }
}

fn validate_request(
    deployment: &Deployment,
    tasks: &[PreviewSubmission<'_>],
    objects: &ObjectPlan,
    deadlines: &BTreeMap<String, i64>,
    storage: Storage,
    route: PlanRoute,
    checkpoint: Option<&InvocationId>,
) -> Result<(String, Vec<u8>), Error> {
    match checkpoint {
        None => validate_preview_plan(tasks)?,
        Some(root) => {
            validate_checkpoint_preview_plan(tasks, root)?;
            // The placed local-CAS consumer of managed objects: a scalar
            // output, no classified retry or cutoff, and at least one
            // predecessor that hands it a managed object.
            validate(
                storage == Storage::LocalCas
                    && route == PlanRoute::Placed
                    && deadlines.is_empty()
                    && !objects.outputs.contains_key(&root.task)
                    && tasks.iter().any(|task| {
                        task.invocation.id == *root
                            && task.retry.is_none()
                            && task
                                .predecessors
                                .iter()
                                .any(|name| objects.outputs.contains_key(name))
                    }),
            )?;
        }
    }
    validate(deployment.namespace == NAMESPACE && objects.is_valid())?;
    // Linked local routes keep built-in JSON. A fresh local graph, configured
    // (shared or owned) or not, also accepts trusted pickle and packaged
    // custom codecs: the exact codec pins and the trusted runner's origin
    // pins are verified with the same local CAS acceptance on either route.
    // Runner-managed cutoffs belong to the fresh unconfigured route only.
    validate(
        storage == Storage::SharedS3
            || ((deadlines.is_empty() || route == PlanRoute::Ordinary)
                && (route != PlanRoute::Linked || local_codecs(objects))),
    )?;
    // Linked revisions read the original local CAS; configured S3 graphs
    // support fresh run, exact resume and placement, not linked execution.
    validate(!(storage == Storage::ConfiguredS3 && route == PlanRoute::Linked))?;
    let bytes = encode(objects, storage).map_err(|_| Rejection::Invalid)?;
    validate(bytes.len() <= MAX_PLAN_BYTES)?;
    let digest = plan_digest(objects, storage, &bytes);
    validate(tasks.iter().all(|task| {
        task.invocation.id.run == RUN
            && task.invocation.output_contract == digest
            && task.retry.is_none_or(|policy| match route {
                // The unconfigured runner-managed route (local CAS or a
                // configured versioned bucket) pins the bounded budget and
                // backoff, as the unconfigured scalar route does.
                PlanRoute::Ordinary => storage.runner_managed(),
                PlanRoute::Placed => storage.runner_managed() && !policy.is_extended(),
                // A linked revision keeps its source's exact policy on the
                // unconfigured local CAS route.
                PlanRoute::Linked => storage == Storage::LocalCas,
            })
    }))?;
    validate(
        route == PlanRoute::Linked
            || objects
                .outputs
                .keys()
                .all(|name| tasks.iter().any(|task| task.invocation.id.task == *name)),
    )?;
    validate(
        deadlines.len() <= tasks.len()
            && deadlines.iter().all(|(key, cutoff)| {
                *cutoff > 0 && tasks.iter().any(|task| task.invocation.id.task == *key)
            }),
    )?;
    Ok((digest, bytes))
}

/// Descriptor pins of a fresh local-CAS object graph that also carries
/// ordinary asset tasks (which pin their own contracts).
pub(super) fn local_cas_pins(objects: &ObjectPlan) -> Result<(String, Vec<u8>), Error> {
    validate(objects.is_valid())?;
    let bytes = encode(objects, Storage::LocalCas).map_err(|_| Rejection::Invalid)?;
    validate(bytes.len() <= MAX_PLAN_BYTES)?;
    Ok((plan_digest(objects, Storage::LocalCas, &bytes), bytes))
}

pub(super) fn insert_plan_row(
    tx: &mut impl TransactionSql,
    revision: &str,
    digest: &str,
    bytes: &[u8],
) -> Result<(), Error> {
    tx.execute(
        "INSERT INTO flow_native_v1.preview_object_plan VALUES (true, $1, $2, $3)",
        &[&revision, &digest, &bytes],
    )?;
    Ok(())
}

fn plan_digest(objects: &ObjectPlan, storage: Storage, canonical: &[u8]) -> String {
    match storage {
        Storage::SharedS3 => objects.digest(),
        Storage::LocalCas | Storage::ConfiguredS3 => blob_digest(canonical),
    }
}

impl Storage {
    /// Routes owned by the trusted installed runner (placement, one retry,
    /// trusted codecs, ordinary input pins), whatever holds the bytes.
    fn runner_managed(self) -> bool {
        matches!(self, Self::LocalCas | Self::ConfiguredS3)
    }
}

fn local_codecs(objects: &ObjectPlan) -> bool {
    objects
        .outputs
        .values()
        .all(|codec| codec.id == CodecId::Json)
}

fn encode(objects: &ObjectPlan, storage: Storage) -> Result<Vec<u8>, serde_json::Error> {
    let mut bytes = match storage {
        Storage::SharedS3 => Vec::new(),
        Storage::LocalCas => LOCAL_PLAN_TAG.to_vec(),
        Storage::ConfiguredS3 => CONFIGURED_S3_PLAN_TAG.to_vec(),
    };
    serde_json::to_writer(&mut bytes, objects)?;
    Ok(bytes)
}

/// A retained graph whose accepted bytes live in a configured versioned
/// bucket. Passive copy and restore routes have no exercised S3 path.
pub(super) fn has_configured_s3(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
) -> Result<bool, Error> {
    Ok(read(tx, deployment)?.is_some_and(|plan| plan.configured_s3()))
}

pub(super) fn exists(tx: &mut impl TransactionSql) -> Result<bool, Error> {
    Ok(tx
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM flow_native_v1.preview_object_plan)",
            &[],
        )?
        .try_get(0)?)
}

// Both restore routes deliberately exclude managed objects. Do not treat a
// partial cut missing its object plan as a restorable unbounded scalar graph.
pub(super) fn blocks_restore(tx: &mut Transaction<'_>) -> Result<bool, Error> {
    Ok(exists(tx)? || local_preview::has_cutoff_evidence(tx)?)
}

pub(super) fn read(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
) -> Result<Option<RetainedPlan>, Error> {
    read_for_namespace(tx, &deployment.namespace)
}

pub(super) fn read_for_namespace(
    tx: &mut impl TransactionSql,
    namespace: &str,
) -> Result<Option<RetainedPlan>, Error> {
    if namespace != NAMESPACE {
        return Ok(None);
    }
    let row = tx.query_opt(
        "SELECT revision, digest, CASE WHEN octet_length(plan) <= 65536 THEN plan END
         FROM flow_native_v1.preview_object_plan WHERE singleton",
        &[],
    )?;
    let Some(row) = row else { return Ok(None) };
    let revision: String = row.try_get(0)?;
    let digest: String = row.try_get(1)?;
    let bytes: Vec<u8> = row.try_get::<_, Option<_>>(2)?.ok_or(Error::Invariant)?;
    let (storage, descriptor) = if let Some(descriptor) = bytes.strip_prefix(LOCAL_PLAN_TAG) {
        (Storage::LocalCas, descriptor)
    } else if let Some(descriptor) = bytes.strip_prefix(CONFIGURED_S3_PLAN_TAG) {
        (Storage::ConfiguredS3, descriptor)
    } else {
        (Storage::SharedS3, bytes.as_slice())
    };
    let objects: ObjectPlan = serde_json::from_slice(descriptor).map_err(|_| Error::Invariant)?;
    if !valid_digest(&revision)
        || !objects.is_valid()
        // A linked revision never pins trusted pickle or custom local codecs.
        || (storage.runner_managed()
            && !local_codecs(&objects)
            && local_preview::has_link(tx)?)
        || encode(&objects, storage).map_err(|_| Error::Invariant)? != bytes
        || plan_digest(&objects, storage, &bytes) != digest
    {
        return Err(Error::Invariant);
    }
    Ok(Some(RetainedPlan {
        revision,
        digest,
        objects,
        storage,
        bytes,
    }))
}

#[cfg(all(target_os = "linux", feature = "unix-control"))]
pub(super) fn preview_json(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    placed: bool,
) -> Result<RetainedPlan, Error> {
    local_preview::require_preview(tx, deployment)?;
    let plan = read(tx, deployment)?.ok_or(Rejection::Conflict)?;
    validate(
        plan.runner_managed()
            && placement::read_head_state(tx)?
                .preview_revision()?
                .is_some()
                == placed,
    )?;
    Ok(plan)
}

pub(super) fn matches_failure(digest: &str) -> bool {
    flow_store::native_task::local_preview::matches_scalar_failure(digest)
        || ObjectFailure::from_digest(digest).is_some()
}

impl RetainedPlan {
    /// Accepted bytes are in the runner host's private local CAS. Linked,
    /// restore and passive-copy routes require this.
    pub(super) fn local_cas(&self) -> bool {
        self.storage == Storage::LocalCas
    }

    /// The exact local-CAS pins of a fresh graph with ordinary asset tasks.
    pub(super) fn matches_local_pins(&self, revision: &str, digest: &str, bytes: &[u8]) -> bool {
        self.storage == Storage::LocalCas
            && self.revision == revision
            && self.digest == digest
            && self.bytes == bytes
    }

    /// See [`Storage::runner_managed`].
    pub(super) fn runner_managed(&self) -> bool {
        self.storage.runner_managed()
    }

    pub(super) fn configured_s3(&self) -> bool {
        self.storage == Storage::ConfiguredS3
    }

    /// Placed runner-managed graphs pin one fixed retry; an unconfigured
    /// runner-managed graph (local CAS or configured versioned S3) pins the
    /// bounded budget of the unconfigured route. The operator shared-S3
    /// route takes none.
    pub(super) fn allows_retry(&self) -> bool {
        self.runner_managed()
    }

    /// `checkpoint` is the loss policy of the placed object-input checkpoint
    /// root: its first segment, continuation and (under `RetrySafe`) two
    /// re-entries from the same committed checkpoint.
    pub(super) fn valid_attempt_history(
        &self,
        placed: bool,
        retry: Option<RetryPolicy>,
        epoch: i64,
        checkpoint: Option<LossPolicy>,
    ) -> bool {
        if let Some(policy) = checkpoint {
            return self.local_cas()
                && placed
                && retry.is_none()
                && epoch
                    <= if policy == LossPolicy::RetrySafe {
                        4
                    } else {
                        2
                    };
        }
        match retry {
            Some(policy) => {
                self.allows_retry()
                    && (!placed || !policy.is_extended())
                    && epoch <= i64::from(policy.max_retries) + 1
            }
            None => epoch <= 1,
        }
    }

    fn matches_success(&self, bundle: &ResultBundle, codec: Option<&ObjectCodec>) -> bool {
        bundle.workspace() == NAMESPACE
            && bundle.canonical_bytes().len() <= MAX_BUNDLE_BYTES as usize
            && match codec {
                None => bundle.is_inline_ordinary(),
                Some(codec) => {
                    let reference = match self.storage {
                        Storage::SharedS3 | Storage::ConfiguredS3 => bundle::s3_return(bundle),
                        Storage::LocalCas => bundle::local_return(bundle),
                    };
                    reference.is_some_and(|reference| {
                        reference.workspace_id() == NAMESPACE
                            && reference.byte_count() <= codec.max_bytes
                    })
                }
            }
    }

    pub(super) fn decode_success(
        &self,
        bytes: &[u8],
        digest: &str,
        codec: Option<&ObjectCodec>,
    ) -> Result<ResultBundle, Error> {
        let bundle = ResultBundle::parse(bytes).map_err(|_| Error::Invariant)?;
        if !self.matches_success(&bundle, codec)
            || bundle.canonical_bytes() != bytes
            || bundle.outcome_digest() != digest
        {
            return Err(Error::Invariant);
        }
        Ok(bundle)
    }

    pub(super) fn return_limit(
        &self,
        tx: &mut impl TransactionSql,
        deployment: &Deployment,
        completion: &Completion,
        bundle: &ResultBundle,
        requested_limit: u64,
    ) -> Result<u64, Error> {
        require_active_snapshot(tx)?;
        if &completion.fence.deployment != deployment {
            return Err(Rejection::Stale.into());
        }
        let invocation =
            read_invocation(tx, &completion.fence.invocation, false)?.ok_or(Rejection::Stale)?;
        let codec = self.codec(tx, &invocation)?.ok_or(Rejection::Conflict)?;
        if !self.matches_success(bundle, Some(codec)) {
            return Err(Rejection::Conflict.into());
        }
        Ok(requested_limit.min(codec.max_bytes))
    }

    pub(super) fn codec<'a>(
        &'a self,
        tx: &mut impl TransactionSql,
        locked: &LockedInvocation,
    ) -> Result<Option<&'a ObjectCodec>, Error> {
        let pins = &locked.invocation;
        if pins.id.run != RUN
            || pins.id.revision != self.revision
            || pins.definition != self.revision
            || pins.output_contract != self.digest
            || !locked.ordinary
            || locked.placement.is_some()
                != (self.runner_managed()
                    && placement::read_head_state(tx)?
                        .preview_revision()?
                        .is_some())
            || !self.valid_attempt_history(
                locked.placement.is_some(),
                locked.retry,
                locked.epoch,
                locked
                    .checkpoint_v1
                    .then_some(locked.invocation.loss_policy),
            )
            || (locked.invocation.loss_policy == LossPolicy::RetrySafe && !locked.checkpoint_v1)
            || (self.runner_managed()
                && locked.deadline_at_ms.is_some()
                && locked.placement.is_some())
            || locked.deadline_at_ms.is_some_and(|cutoff| cutoff <= 0)
            || !write_scope::matches_declaration(tx, &pins.id, None)?
        {
            return Err(Error::Invariant);
        }
        Ok(self.objects.outputs.get(&pins.id.task))
    }

    fn validate_result(
        &self,
        tx: &mut impl TransactionSql,
        invocation: &LockedInvocation,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        ordinary: bool,
    ) -> Result<(), Error> {
        let codec = self.codec(tx, invocation)?;
        if !ordinary
            || !match completion.status {
                OutcomeStatus::Succeeded => bundle.is_some_and(|bundle| {
                    self.matches_success(bundle, codec)
                        && bundle.outcome_digest() == completion.outcome
                }),
                OutcomeStatus::Failed => bundle.is_none() && matches_failure(&completion.outcome),
            }
        {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
    }
}

pub(super) fn check_cutoff_route(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    invocation: &LockedInvocation,
) -> Result<(), Error> {
    if invocation.deadline_at_ms.is_some() {
        if let Some(plan) = read(tx, deployment)? {
            plan.codec(tx, invocation)?;
        } else {
            local_preview::require_scalar_cutoff(tx, deployment, invocation)?;
        }
    }
    Ok(())
}

pub(super) fn validate_completion(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    invocation: &LockedInvocation,
    completion: &Completion,
    bundle: Option<&ResultBundle>,
    ordinary: bool,
) -> Result<bool, Error> {
    if let Some(plan) = read(tx, deployment)? {
        plan.validate_result(tx, invocation, completion, bundle, ordinary)?;
        return Ok(true);
    } else if invocation.deadline_at_ms.is_some() || invocation.checkpoint_v1 {
        local_preview::validate_scalar_cutoff_result(
            tx, deployment, invocation, completion, bundle, ordinary,
        )?;
    }
    Ok(false)
}

pub(super) fn validate_replay(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    completion: &Completion,
    bundle: Option<&ResultBundle>,
    ordinary: bool,
) -> Result<(), Error> {
    if deployment.namespace == NAMESPACE
        && let Some(contract) = ordinary_assets::read(tx, &completion.fence.invocation)?
    {
        // An accepted asset result replays against its own retained pin.
        validate(ordinary).map_err(|_| Error::Invariant)?;
        return ordinary_assets::validate_completion(
            tx,
            deployment,
            &contract,
            completion,
            bundle,
            completion.status == OutcomeStatus::Succeeded,
        )
        .map_err(|error| match error {
            Error::Rejected(_) => Error::Invariant,
            other => other,
        });
    }
    if let Some(plan) = read(tx, deployment)? {
        let invocation =
            read_invocation(tx, &completion.fence.invocation, false)?.ok_or(Error::Invariant)?;
        plan.validate_result(tx, &invocation, completion, bundle, ordinary)
            .map_err(|error| match error {
                Error::Rejected(_) => Error::Invariant,
                other => other,
            })?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_choice_is_part_of_the_pinned_output_contract() {
        let objects = ObjectPlan {
            outputs: BTreeMap::from([(
                "producer".into(),
                ObjectCodec {
                    id: CodecId::Json,
                    version: 1,
                    max_bytes: 64,
                    module: None,
                },
            )]),
        };
        let local =
            PostgresTasks::managed_output_contract(&objects, ManagedObjectStorage::LocalCas);
        let s3 =
            PostgresTasks::managed_output_contract(&objects, ManagedObjectStorage::VersionedS3);
        // A run cannot be resumed against the other storage, nor adopted by
        // the untagged operator S3 plan.
        assert_ne!(local, s3);
        assert_ne!(s3, objects.digest());
        assert_eq!(local, PostgresTasks::local_json_output_contract(&objects));
        let bytes = encode(&objects, Storage::ConfiguredS3).unwrap();
        assert!(bytes.starts_with(CONFIGURED_S3_PLAN_TAG));
        assert_eq!(plan_digest(&objects, Storage::ConfiguredS3, &bytes), s3);
        assert!(Storage::ConfiguredS3.runner_managed() && !Storage::SharedS3.runner_managed());
    }

    #[test]
    fn shared_deadline_pins_allow_mixed_and_past_cutoffs_but_not_retry() {
        let deployment = Deployment {
            namespace: NAMESPACE.into(),
            incarnation: "fixture".into(),
        };
        let objects = ObjectPlan {
            outputs: BTreeMap::from([(
                "producer".into(),
                ObjectCodec {
                    id: flow_model::ordinary_object::CodecId::Json,
                    version: 1,
                    max_bytes: 64,
                    module: None,
                },
            )]),
        };
        let revision = blob_digest(b"deadline graph");
        let invocations = ["producer", "scalar"].map(|name| Invocation {
            id: InvocationId {
                run: RUN.into(),
                revision: revision.clone(),
                task: name.into(),
            },
            definition: revision.clone(),
            inputs: blob_digest(name.as_bytes()),
            output_contract: objects.digest(),
            loss_policy: LossPolicy::Hold,
        });
        let mut tasks = invocations.each_ref().map(|invocation| PreviewSubmission {
            invocation,
            predecessors: &[],
            retry: None,
        });
        let exact = BTreeMap::from([("producer".into(), i64::MAX), ("scalar".into(), 1)]);
        assert!(
            validate_request(
                &deployment,
                &tasks,
                &objects,
                &exact,
                Storage::SharedS3,
                PlanRoute::Ordinary,
                None
            )
            .is_ok()
        );
        let local_invocations = invocations.clone().map(|mut invocation| {
            invocation.output_contract = PostgresTasks::local_json_output_contract(&objects);
            invocation
        });
        let local_tasks = local_invocations
            .each_ref()
            .map(|invocation| PreviewSubmission {
                invocation,
                predecessors: &[],
                retry: None,
            });
        assert!(
            validate_request(
                &deployment,
                &local_tasks,
                &objects,
                &BTreeMap::new(),
                Storage::LocalCas,
                PlanRoute::Ordinary,
                None
            )
            .is_ok()
        );
        // A fresh unconfigured local CAS plan may pin cutoffs; a placed
        // local route may not (runner-managed cutoffs are fresh-route only).
        assert!(
            validate_request(
                &deployment,
                &local_tasks,
                &objects,
                &exact,
                Storage::LocalCas,
                PlanRoute::Ordinary,
                None
            )
            .is_ok()
        );
        assert!(
            validate_request(
                &deployment,
                &local_tasks,
                &objects,
                &exact,
                Storage::LocalCas,
                PlanRoute::Placed,
                None
            )
            .is_err()
        );
        for invalid in [
            BTreeMap::from([("unknown".into(), 1)]),
            BTreeMap::from([("scalar".into(), 0)]),
        ] {
            assert!(matches!(
                validate_request(
                    &deployment,
                    &tasks,
                    &objects,
                    &invalid,
                    Storage::SharedS3,
                    PlanRoute::Ordinary,
                    None
                ),
                Err(Error::Rejected(Rejection::Invalid))
            ));
        }
        tasks[0].retry = Some(RetryPolicy::fixed(1));
        assert!(matches!(
            validate_request(
                &deployment,
                &tasks,
                &objects,
                &exact,
                Storage::SharedS3,
                PlanRoute::Ordinary,
                None
            ),
            Err(Error::Rejected(Rejection::Invalid))
        ));
        // Configured S3 storage has exactly the local route's retry rules
        // (one fixed retry when placed, the bounded budget when not), and
        // each storage accepts only its own pinned output contract. Linked
        // revisions keep the source policy on local CAS.
        for (storage, other) in [
            (
                ManagedObjectStorage::LocalCas,
                ManagedObjectStorage::VersionedS3,
            ),
            (
                ManagedObjectStorage::VersionedS3,
                ManagedObjectStorage::LocalCas,
            ),
        ] {
            let pinned = invocations.clone().map(|mut invocation| {
                invocation.output_contract =
                    PostgresTasks::managed_output_contract(&objects, storage);
                invocation
            });
            let mut tasks = pinned.each_ref().map(|invocation| PreviewSubmission {
                invocation,
                predecessors: &[],
                retry: Some(RetryPolicy::fixed(1)),
            });
            tasks[1].retry = None;
            assert!(
                ObjectPlanPins::placed_local_json(&deployment, &tasks, &objects, storage).is_ok()
            );
            assert!(
                ObjectPlanPins::placed_local_json(&deployment, &tasks, &objects, other).is_err()
            );
            assert!(ObjectPlanPins::local_json(&deployment, &tasks, &objects, storage).is_ok());
            assert!(ObjectPlanPins::local_json(&deployment, &tasks, &objects, other).is_err());
            tasks[0].retry.as_mut().unwrap().max_retries = 2;
            assert!(
                ObjectPlanPins::placed_local_json(&deployment, &tasks, &objects, storage).is_err()
            );
            assert!(ObjectPlanPins::local_json(&deployment, &tasks, &objects, storage).is_ok());
            // A linked revision keeps its source's exact policy, on local CAS only.
            assert_eq!(
                ObjectPlanPins::linked_local_json(&deployment, &tasks, &objects).is_ok(),
                storage == ManagedObjectStorage::LocalCas
            );
        }
    }
}
