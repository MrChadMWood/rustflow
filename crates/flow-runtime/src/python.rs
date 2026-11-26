//! Finite native builtin-output DAG invocation. Python never chooses ready work.
#[path = "python_inputs.rs"]
mod inputs;
use crate::{
    python_builder, python_worker,
    supervisor::GatedChild,
    task_worker::{ObservedTask, TaskExecutionFailure, TaskSession},
};
use flow_model::{
    Error, environment::Selection, profile::OperationalProfile, worker::Binding, workflow,
};
use flow_store::{AdmissionSpec, AdmittedTask, ArtifactStage, LaunchIntent, Store};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::File,
    io::Read,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

pub(crate) fn event(domain: &str) -> Result<String, Error> {
    let mut bytes = [0; 16];
    File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut bytes))
        .map_err(|_| Error("ENTROPY_FAILED"))?;
    Ok(format!(
        "{domain}:r128:{}",
        flow_model::identity::hex(&bytes)
    ))
}
pub struct PythonWorkflow<'a, 'p> {
    store: &'a mut Store<'p>,
    profile: &'p OperationalProfile,
    command: Value,
    interpreter: PathBuf,
    executable: PathBuf,
    replay: Option<Value>,
    reused_group: bool,
    expansion_scheduling: bool,
    declared_activation_pending: bool,
    branches_declared: bool,
    grants: crate::secrets::EnvironmentGrants,
    in_flight: BTreeMap<String, Flight>,
    // One bounded, invocation-local priority; never a durable reservation.
    drain_target: Option<String>,
    stop: Arc<AtomicBool>,
    deadline: Instant,
}

struct PendingTask {
    admitted: AdmittedTask,
    launch: LaunchIntent,
    stages: BTreeMap<String, ArtifactStage>,
    private_files: bool,
    resources: flow_model::task_context::ResourceUsage,
}
#[path = "effects.rs"]
mod effects;

struct Flight {
    task: PendingTask,
    worker: JoinHandle<Result<ObservedTask, TaskExecutionFailure>>,
}
impl<'a, 'p> PythonWorkflow<'a, 'p> {
    pub fn prepare(
        store: &'a mut Store<'p>,
        profile: &'p OperationalProfile,
        command: &Value,
        interpreter: &Path,
        executable: &Path,
    ) -> Result<Self, Error> {
        Self::prepare_with_grants(
            store,
            profile,
            command,
            interpreter,
            executable,
            crate::secrets::EnvironmentGrants::default(),
        )
    }
    pub fn prepare_with_grants(
        store: &'a mut Store<'p>,
        profile: &'p OperationalProfile,
        command: &Value,
        interpreter: &Path,
        executable: &Path,
        grants: crate::secrets::EnvironmentGrants,
    ) -> Result<Self, Error> {
        let replay = store.workflow_outcome(command)?;
        let resumed = replay.is_none() && store.workflow_execution_resumed(command)?;
        let mut reused_group = false;
        let mut declared_activation_pending = false;
        let mut branches_declared = false;
        if replay.is_none() {
            let observed = python_builder::environment_record(interpreter, profile)?;
            let construction = store.review_workflow(command)?;
            declared_activation_pending = construction["definition"]["payload"]
                .get("keyed_expansions")
                .is_some();
            store.resolve_environment(
                construction["bindings"]["environment_id"]
                    .as_str()
                    .ok_or(Error("INVALID_RECORD"))?,
                observed["payload"]["interpreter_identity"]
                    .as_str()
                    .ok_or(Error("INVALID_RECORD"))?,
                observed["payload"]["interpreter_digest"]
                    .as_str()
                    .ok_or(Error("INVALID_RECORD"))?,
                observed["payload"]["abi"]
                    .as_str()
                    .ok_or(Error("INVALID_RECORD"))?,
            )?;
            let selected = workflow::selected_paths(command, &construction["definition"], profile)?;
            let mut commands = serde_json::Map::new();
            for task in construction["definition"]["payload"]["tasks"]
                .as_array()
                .ok_or(Error("INVALID_RECORD"))?
            {
                if !selected.contains(task["path"].as_str().ok_or(Error("INVALID_RECORD"))?) {
                    continue;
                }
                branches_declared |= flow_model::workflow_branches::selector(task)?;
                let references = flow_model::binding::secret_references(task, profile.limits)?;
                grants.check(&references)?;
                if !resumed {
                    commands.insert(
                        task["path"]
                            .as_str()
                            .ok_or(Error("INVALID_RECORD"))?
                            .to_owned(),
                        Value::String(event("command")?),
                    );
                }
            }
            if !resumed {
                let began =
                    store.begin_workflow(command, &event("run")?, &Value::Object(commands))?;
                reused_group = began["reuse"]["action"] == "REUSE";
            }
        }
        // This immutable capability hint only avoids probing ordinary workflows.
        // Native selection/allocation/permission still recheck their authority.
        let expansion_scheduling = replay.is_none() && store.expansion_scheduling_enabled()?;
        let deadline = Instant::now()
            .checked_add(Duration::from_millis(
                profile.limit("invocation_deadline_ms")? as u64,
            ))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(Self {
            store,
            profile,
            command: command.clone(),
            interpreter: interpreter.to_owned(),
            executable: executable.to_owned(),
            replay,
            reused_group,
            expansion_scheduling,
            declared_activation_pending,
            branches_declared,
            grants,
            in_flight: BTreeMap::new(),
            drain_target: None,
            stop: Arc::new(AtomicBool::new(false)),
            deadline,
        })
    }
    pub fn step(&mut self) -> Result<Option<Value>, Error> {
        if self.replay.is_some() || self.reused_group {
            return Ok(None);
        }
        match self.step_inner() {
            Ok(value) => Ok(value),
            Err(error) => {
                eprintln!("{}", json!({"workflow_error":error.0}));
                Err(self.abort_remaining(error))
            }
        }
    }

    pub(crate) fn retain_completed_task_logs(
        &mut self,
        source: &str,
        report: flow_store::ControllerAttestedCompletedTaskLogs<'_>,
    ) -> Result<&'static str, Error> {
        self.store.retain_completed_task_logs(source, report)
    }

    /// Retain a finite discovery from an already committed producer. This uses
    /// the same native writer and grants no child execution permission.
    pub fn publish_keyed_discovery(
        &mut self,
        intent: &str,
        producer_command: &str,
        output: &str,
        inputs: &[String],
    ) -> Result<Value, Error> {
        if self.replay.is_some() || self.reused_group {
            return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
        }
        let prepared = self
            .store
            .prepare_keyed_discovery(producer_command, output, inputs)?;
        self.store
            .publish_keyed_discovery(&self.store.stamp(), intent, prepared)
    }

    /// Seal pending templates of this invocation, never a caller-selected run.
    /// Active child admission remains a separate native boundary.
    pub fn seal_keyed_expansions(
        &mut self,
        intent: &str,
        requests: &[flow_store::KeyedExpansionRequest<'_>],
    ) -> Result<Value, Error> {
        if self.replay.is_some() || self.reused_group {
            return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
        }
        let workflow = self.command["command_id"]
            .as_str()
            .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?;
        let prepared = self
            .store
            .prepare_workflow_keyed_expansions(workflow, requests)?;
        self.store
            .seal_workflow_keyed_expansions(&self.store.stamp(), intent, prepared)
    }

    /// Retain a native family outcome only after all expected child receipts
    /// prove terminal, quiescent production. This is not a worker receipt.
    pub fn finish_keyed_family(&mut self, path: &str) -> Result<Value, Error> {
        if self.replay.is_some() || self.reused_group || !self.in_flight.is_empty() {
            return Err(Error("WORKFLOW_INCOMPLETE"));
        }
        self.store.finish_workflow_expansion_family(
            &self.store.stamp(),
            self.command["command_id"]
                .as_str()
                .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?,
            path,
        )
    }

    /// Execute one sealed instance through the ordinary native worker
    /// lifecycle. This deliberately permits no local overlap; Store admission
    /// independently reconstructs all reservations, including generated work.
    pub fn run_keyed_child(
        &mut self,
        seal_intent: &str,
        template_path: &str,
        ordinal: u64,
    ) -> Result<Value, Error> {
        // Standalone callers have no step-local data view. Keep availability/id
        // refusal before the original fresh native progress read.
        if self.replay.is_some() || self.reused_group || !self.in_flight.is_empty() {
            return Err(Error("RESOURCE_BUSY"));
        }
        let workflow = self.command["command_id"]
            .as_str()
            .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?;
        let progress = self.store.workflow_progress_view(workflow)?;
        self.run_keyed_child_selected(seal_intent, template_path, ordinal, None, &progress)
    }

    fn run_keyed_child_selected(
        &mut self,
        seal_intent: &str,
        template_path: &str,
        ordinal: u64,
        command_id: Option<&str>,
        progress: &flow_store::WorkflowProgressView,
    ) -> Result<Value, Error> {
        if self.replay.is_some() || self.reused_group || !self.in_flight.is_empty() {
            return Err(Error("RESOURCE_BUSY"));
        }
        let workflow = self.command["command_id"]
            .as_str()
            .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?;
        // This private synchronous borrow supplies command-reference DATA only.
        // The selector and allocator/review/admission/permission pipeline still
        // authenticate fresh native authority; the view is never lent as proof.
        // The authoritative allocator checks every outgoing edge before writing
        // any child identity. Runtime-local checks cannot replace that gate.
        let command_id = match command_id {
            Some(id) => id.to_owned(),
            None => event("command")?,
        };
        let child = self.store.allocate_workflow_expansion_child(
            &self.store.stamp(),
            flow_store::ExpansionChildRequest {
                workflow_id: workflow,
                seal_intent,
                template_path,
                ordinal,
                command_id: &command_id,
            },
        )?;
        let initial = progress.initial();
        let template = initial["construction"]["definition"]["payload"]["tasks"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
            .iter()
            .find(|task| task["path"] == template_path)
            .ok_or(Error("CORRUPT_STORE"))?;
        let references = inputs::DispatchReferences::parse_with_lookup(
            template,
            inputs::InvocationReferences {
                commands: &initial["task_commands"],
                run_id: &initial["records"]["run"]["record_id"],
            },
            template_path,
            self.profile,
            self.profile.limit("parser_work")?,
            progress.tasks().len(),
            |path| progress.completed_task(path),
        )?;
        let path = child["child"]["task"]["path"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?
            .to_owned();
        let mut command = json!({"schema_version":1,"command_id":child["child"]["command_id"],
            "workspace":self.command["workspace"],"operation":"run","arguments":{
                "construction_id":self.command["arguments"]["construction_id"],
                "construction_request_digest":self.command["arguments"]["construction_request_digest"],
                "task_path":path,"workflow_id":workflow,"input_results":references.input_results()},
            "profile_id":self.profile.profile_id,"trust_grants":[],"expected_incarnation":self.command["expected_incarnation"]});
        if let Some(partition) = progress.task_partition(template_path)? {
            command["arguments"]["partition"] = partition.clone();
        }
        let collections = references.input_collections();
        if collections.as_object().is_some_and(|map| !map.is_empty()) {
            command["arguments"]["input_collections"] = collections;
        }
        let run = references.run_id.to_owned();
        let flight = self.dispatch_command(command, &path, &run)?;
        self.in_flight.insert(path.clone(), flight);
        self.collect(&path)
    }

    /// Decline one never-admitted task in this invocation. This does not stop a
    /// running worker or cancel any external SDK job; the store rechecks scope.
    pub fn cancel_unstarted_task(&mut self, path: &str) -> Result<Value, Error> {
        if self.replay.is_some() || self.reused_group {
            return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
        }
        let owner = self.store.stamp();
        self.store.cancel_unstarted_workflow_task(
            &owner,
            self.command["command_id"]
                .as_str()
                .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?,
            path,
        )
    }

    /// Commit completed ordinary selector decisions without dispatching work.
    /// Useful at a finite controller checkpoint; the Store retains all authority.
    pub fn resolve_branches(&mut self) -> Result<(), Error> {
        // Immutable definition hint only; native decisions still authenticate
        // fresh completion/provenance and ownership. Ordinary workflows incur
        // no extra Store operation or history reconstruction.
        if !self.branches_declared {
            return Ok(());
        }
        self.store.resolve_workflow_branches(
            self.command["command_id"]
                .as_str()
                .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?,
        )
    }

    fn step_inner(&mut self) -> Result<Option<Value>, Error> {
        let mut dispatched = false;
        loop {
            if let Some(path) = self
                .in_flight
                .iter()
                .find(|(_, flight)| flight.worker.is_finished())
                .map(|(path, _)| path.clone())
            {
                return self.collect(&path).map(Some);
            }
            if !dispatched && !self.stop.load(Ordering::Acquire) {
                dispatched = true;
                let id = self.command["command_id"]
                    .as_str()
                    .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?
                    .to_owned();
                if self.declared_activation_pending
                    && self.store.activate_declared_keyed_expansions(&id)?
                {
                    self.declared_activation_pending = false;
                }
                self.resolve_branches()?;
                let progress = self.store.workflow_progress_view(&id)?;
                if progress.has_unresolved_tasks() {
                    return Err(Error("WORKFLOW_TASK_UNCERTAIN"));
                }
                let definition = &progress.initial()["construction"]["definition"];
                let classifications: Vec<_> = progress.classifications().collect();
                let frontier = if definition["payload"]["keyed_expansions"]["format_version"] == 2 {
                    let mut remaining = self.profile.limit("parser_work")?;
                    let mut charge = |n| {
                        remaining = remaining.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                        Ok(())
                    };
                    let selected: Vec<_> = progress.initial()["task_commands"]
                        .as_object()
                        .ok_or(Error("CORRUPT_STORE"))?
                        .keys()
                        .map(String::as_str)
                        .collect();
                    let plan = flow_model::keyed_expansions::GenerationPlan::new_with_meter(
                        definition,
                        self.profile,
                        &selected,
                        &mut charge,
                    )?;
                    workflow::frontier_summary_for_generation_plan_with_meter(
                        &plan,
                        progress.tasks(),
                        &classifications,
                        &mut charge,
                    )?
                } else {
                    workflow::frontier_summary_for_classified_with_meter(
                        &self.command,
                        definition,
                        progress.tasks(),
                        &classifications,
                        self.profile,
                        &mut |_| Ok(()),
                    )?
                };
                let mut used = flow_model::task_context::ResourceUsage::default();
                for flight in self.in_flight.values() {
                    used = used.checked_add(&flight.task.resources)?;
                }
                let mut eligible = false;
                if self.drain_target.as_ref().is_some_and(|target| {
                    !frontier.ready().contains(target) || self.in_flight.contains_key(target)
                }) {
                    self.drain_target = None;
                }
                let target = self.drain_target.clone();
                let ready = target.iter().chain(
                    frontier
                        .ready()
                        .iter()
                        .filter(|path| Some(*path) != target.as_ref()),
                );
                for path in ready {
                    if self.in_flight.contains_key(path) {
                        continue;
                    }
                    eligible = true;
                    if self.expansion_scheduling
                        && let Some(step) = self.store.workflow_expansion_step(&id, path)?
                    {
                        // Initial dynamic dispatch remains sequential and
                        // shares the same ordinary worker pipeline. Never
                        // treat an active family as its reserved template.
                        if !self.in_flight.is_empty() {
                            self.drain_target = Some(path.clone());
                            break;
                        }
                        self.drain_target = None;
                        return match step {
                            flow_store::ExpansionFamilyStep::Run {
                                seal_intent,
                                ordinal,
                                command_id,
                            } => self
                                .run_keyed_child_selected(
                                    &seal_intent,
                                    path,
                                    ordinal,
                                    command_id.as_deref(),
                                    &progress,
                                )
                                .map(Some),
                            flow_store::ExpansionFamilyStep::Finish => {
                                self.finish_keyed_family(path).map(Some)
                            }
                        };
                    }
                    if self.in_flight.len() >= self.profile.limit("worker_count")? {
                        self.drain_target = Some(path.clone());
                        break;
                    }
                    let task = definition["payload"]["tasks"]
                        .as_array()
                        .ok_or(Error("CORRUPT_STORE"))?
                        .iter()
                        .find(|task| task["path"] == path.as_str())
                        .ok_or(Error("CORRUPT_STORE"))?;
                    let requested = flow_model::task_context::ResourceUsage::from_task(
                        &task["resources"],
                        self.profile,
                    )?;
                    let Ok(total) = used.checked_add(&requested) else {
                        self.drain_target = Some(path.clone());
                        break;
                    };
                    if !total.within(self.profile)? {
                        // Drain running work rather than allowing younger ready
                        // tasks to repeatedly consume this task's capacity.
                        self.drain_target = Some(path.clone());
                        break;
                    }
                    match self.dispatch(&progress, path, task) {
                        Ok(flight) => {
                            if self.drain_target.as_ref() == Some(path) {
                                self.drain_target = None;
                            }
                            self.in_flight.insert(path.clone(), flight);
                            used = total;
                        }
                        Err(Error("RESOURCE_BUSY")) if !self.in_flight.is_empty() => {
                            self.drain_target = Some(path.clone());
                            break;
                        }
                        Err(error) => return Err(error),
                    }
                    if self.stop.load(Ordering::Acquire) {
                        break;
                    }
                }
                if self.in_flight.is_empty() {
                    return if eligible {
                        Err(Error("RESOURCE_BUSY"))
                    } else {
                        Ok(None)
                    };
                }
            }
            if self.in_flight.is_empty() {
                return Err(Error("LOCAL_TASK_STOP_REQUESTED"));
            }
            let remaining = self.deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(Error("TASK_DEADLINE"));
            }
            thread::sleep(remaining.min(Duration::from_millis(2)));
        }
    }

    fn dispatch(
        &mut self,
        progress: &flow_store::WorkflowProgressView,
        path: &str,
        task: &Value,
    ) -> Result<Flight, Error> {
        if self.stop.load(Ordering::Acquire) {
            return Err(Error("LOCAL_TASK_STOP_REQUESTED"));
        }
        let (command, run_id) = self.selected_task_command(progress, path, task)?;
        self.dispatch_command(command, path, &run_id)
    }

    fn selected_task_command(
        &self,
        progress: &flow_store::WorkflowProgressView,
        path: &str,
        task: &Value,
    ) -> Result<(Value, String), Error> {
        let id = self.command["command_id"]
            .as_str()
            .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?;
        let initial = progress.initial();
        let references = inputs::DispatchReferences::parse_with_lookup(
            task,
            inputs::InvocationReferences {
                commands: &initial["task_commands"],
                run_id: &initial["records"]["run"]["record_id"],
            },
            path,
            self.profile,
            self.profile.limit("parser_work")?,
            progress.tasks().len(),
            |path| progress.completed_task(path),
        )?;
        let mut command = json!({"schema_version":1,"command_id":references.command_id,"workspace":self.command["workspace"],"operation":"run",
            "arguments":{"construction_id":self.command["arguments"]["construction_id"],"construction_request_digest":self.command["arguments"]["construction_request_digest"],
                  "task_path":path,"workflow_id":id,"input_results":references.input_results()},"profile_id":self.profile.profile_id,"trust_grants":[],"expected_incarnation":self.command["expected_incarnation"]});
        let collections = references.input_collections();
        if collections.as_object().is_some_and(|map| !map.is_empty()) {
            command["arguments"]["input_collections"] = collections;
        }
        if let Some(partition) = progress.task_partition(path)? {
            command["arguments"]["partition"] = partition.clone();
        }
        Ok((command, references.run_id.to_owned()))
    }

    fn dispatch_command(
        &mut self,
        command: Value,
        path: &str,
        run_id: &str,
    ) -> Result<Flight, Error> {
        TaskDispatcher {
            store: self.store,
            profile: self.profile,
            interpreter: &self.interpreter,
            executable: &self.executable,
            grants: &self.grants,
            stop: &self.stop,
            deadline: &mut self.deadline,
        }
        .dispatch(command, path, run_id)
    }

    fn collect(&mut self, path: &str) -> Result<Value, Error> {
        let flight = self
            .in_flight
            .remove(path)
            .ok_or(Error("UNKNOWN_TASK_COMPLETION"))?;
        collect_flight(self.store, path, flight)
    }
}

/// Shared ordinary task lifecycle. Both workflow dispatch and an explicit
/// standalone invocation use this same admission/permission/worker path.
struct TaskDispatcher<'a, 'p> {
    store: &'a mut Store<'p>,
    profile: &'p OperationalProfile,
    interpreter: &'a Path,
    executable: &'a Path,
    grants: &'a crate::secrets::EnvironmentGrants,
    stop: &'a Arc<AtomicBool>,
    deadline: &'a mut Instant,
}

/// Execute an explicit standalone task through the same lifecycle as workflow
/// work. The command identity is retained: committed completion replays, while
/// an admitted/uncertain command is not reclassified or given another attempt.
/// The existing Store/permission deadline remains an upper bound; this helper
/// grants no continuation policy or renewal of a persisted execution allowance.
pub fn run_standalone_task<'p>(
    store: &mut Store<'p>,
    profile: &'p OperationalProfile,
    command: &Value,
    interpreter: &Path,
    executable: &Path,
    grants: &crate::secrets::EnvironmentGrants,
) -> Result<Value, Error> {
    if command["arguments"].get("workflow_id").is_some() {
        return Err(Error("INVALID_STANDALONE_TASK"));
    }
    if let Some(receipt) = store.task_completion(command)? {
        return Ok(
            json!({"status":"TASK_COMPLETION_REPLAY","execution_observed":receipt["execution"],
            "required_outputs":receipt["required_outputs"],"output_commit":receipt["output_commit"],
            "receipt":receipt,"replayed":true}),
        );
    }
    let path = command["arguments"]["task_path"]
        .as_str()
        .ok_or(Error("INVALID_TASK_PATH"))?;
    let stop = Arc::new(AtomicBool::new(false));
    let mut deadline = Instant::now()
        .checked_add(Duration::from_millis(
            u64::try_from(profile.limit("invocation_deadline_ms")?)
                .map_err(|_| Error("RESOURCE_LIMIT"))?,
        ))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let flight = TaskDispatcher {
        store,
        profile,
        interpreter,
        executable,
        grants,
        stop: &stop,
        deadline: &mut deadline,
    }
    .dispatch(command.clone(), path, &event("run")?)?;
    collect_flight(store, path, flight)
}

impl TaskDispatcher<'_, '_> {
    fn dispatch(&mut self, command: Value, path: &str, run_id: &str) -> Result<Flight, Error> {
        if self.stop.load(Ordering::Acquire) {
            return Err(Error("LOCAL_TASK_STOP_REQUESTED"));
        }
        let image = python_worker::ObservedInterpreter::capture(self.interpreter)?;
        let observed = python_builder::environment_from_observation(&image, self.profile)?;
        let p = &observed["payload"];
        let selection = Selection {
            interpreter_identity: p["interpreter_identity"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?,
            interpreter_digest: p["interpreter_digest"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?,
            abi: p["abi"].as_str().ok_or(Error("INVALID_RECORD"))?,
            profile_id: &self.profile.profile_id,
        };
        let owner = self.store.stamp();
        let context = self.store.review_construction_task(
            &owner,
            &command,
            selection.interpreter_identity,
            selection.interpreter_digest,
            selection.abi,
        )?;
        self.grants.check(&context["secret_bindings"])?;
        let binding = Binding {
            channel_id: event("channel")?,
            incarnation: owner.incarnation.clone(),
            owner_generation: owner.generation as u64,
            run_id: run_id.to_owned(),
            attempt_id: event("attempt")?,
            segment_id: event("segment")?,
            task_path: path.to_owned(),
        };
        let spawn = python_worker::task_request_from_observation(
            image,
            Path::new(
                context["execution_cwd"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
            ),
            &binding,
            self.profile,
        )?;
        let spawn = self.store.file_task_spawn_request(&context, spawn)?;
        let admitted = self.store.admit_construction_task(
            &owner,
            AdmissionSpec {
                command: &command,
                selection,
                binding: &binding,
                launch_intent_id: &event("command")?,
                spawn_request: &spawn,
            },
        )?;
        let launch = self.store.admitted_task_launch(&admitted, &spawn)?;
        self.store.arm_external_effect(&admitted)?;
        let stages = self.store.prepare_task_file_stages(&admitted, &launch)?;
        let mut gate =
            GatedChild::spawn_with_stop(self.executable, &launch, &spawn, self.profile, self.stop)?;
        let setup = (|| {
            if self.stop.load(Ordering::Acquire) {
                return Err(Error("LOCAL_TASK_STOP_REQUESTED"));
            }
            gate.restrict_log_capture(
                usize::try_from(flow_model::worker::unsigned(
                    context["resources"]["log_bytes"]
                        .as_str()
                        .ok_or(Error("CORRUPT_STORE"))?,
                )?)
                .map_err(|_| Error("RESOURCE_LIMIT"))?,
            )?;
            self.store
                .register_admitted_process(&admitted, &launch, gate.process())?;
            if self.stop.load(Ordering::Acquire) {
                return Err(Error("LOCAL_TASK_STOP_REQUESTED"));
            }
            gate.release_with_stop(self.store.permit_launch(&launch)?, self.stop)
        })();
        if let Err(error) = setup {
            let cleanup = gate.stop();
            eprintln!(
                "{}",
                json!({"task_path":path,"startup_cleanup":cleanup.as_json()})
            );
            return Err(if cleanup.quiescent() {
                error
            } else {
                Error("SHUTDOWN_INCOMPLETE")
            });
        }
        let permit = self
            .store
            .task_execution_permit(&admitted)
            .map_err(|error| gate.abort_error(error))?;
        *self.deadline =
            (*self.deadline).min(permit.deadline().map_err(|error| gate.abort_error(error))?);
        let session =
            TaskSession::connect_with_stop(gate, &permit, self.profile, Arc::clone(self.stop))?;
        let running = match session.start_with_grants(permit, self.grants) {
            Ok(running) => running,
            Err(failure) => {
                let private_files = context["result_reporting"] == "TRUSTED_PYTHON_V1"
                    && context["secret_bindings"]
                        .as_object()
                        .is_some_and(|values| !values.is_empty());
                if private_files && failure.shutdown().quiescent() {
                    let mut cleanup_failed = false;
                    for stage in stages.values() {
                        cleanup_failed |= self
                            .store
                            .clear_private_task_stage_after_stop(stage, &launch)
                            .is_err();
                    }
                    if cleanup_failed {
                        return Err(Error("SENSITIVE_STAGE_CLEANUP_FAILED"));
                    }
                }
                return Err(failure.error());
            }
        };
        let private_files = context["result_reporting"] == "TRUSTED_PYTHON_V1"
            && context["secret_bindings"]
                .as_object()
                .is_some_and(|values| !values.is_empty());
        let resources = flow_model::task_context::ResourceUsage::from_task(
            &context["resources"],
            self.profile,
        )?;
        let stop = Arc::clone(self.stop);
        let task = PendingTask {
            admitted,
            launch,
            stages,
            private_files,
            resources,
        };
        let worker = running
            .spawn_wait_with_stop(stop, thread::Builder::new())
            .map_err(|failure| task_failure(self.store, path, &task, &failure))?;
        Ok(Flight { task, worker })
    }
}

fn collect_flight(store: &mut Store<'_>, path: &str, flight: Flight) -> Result<Value, Error> {
    let Flight { task, worker } = flight;
    match worker.join().map_err(|_| Error("SHUTDOWN_INCOMPLETE"))? {
        Ok(observed) => {
            let local = observed.observe_local_exit(store, &task.launch)?;
            store.observe_external_effect_completion(
                &task.admitted,
                local.proposal(),
                local.process_receipt(),
            )?;
            local.commit_outputs(store, &task.admitted, &task.launch, task.stages)
        }
        Err(failure) => Err(task_failure(store, path, &task, &failure)),
    }
}

fn task_failure(
    store: &mut Store<'_>,
    path: &str,
    task: &PendingTask,
    failure: &TaskExecutionFailure,
) -> Error {
    eprintln!(
        "{}",
        json!({"task_path":path,"task_error":failure.reason().0,"cleanup":failure.shutdown().as_json()})
    );
    let mut cleanup_failed = false;
    if task.private_files && failure.shutdown().quiescent() {
        for stage in task.stages.values() {
            cleanup_failed |= store
                .clear_private_task_stage_after_stop(stage, &task.launch)
                .is_err();
        }
    }
    if cleanup_failed {
        Error("SENSITIVE_STAGE_CLEANUP_FAILED")
    } else {
        failure.error()
    }
}

impl PythonWorkflow<'_, '_> {
    fn abort_remaining(&mut self, mut cause: Error) -> Error {
        self.stop.store(true, Ordering::Release);
        // All IO owners receive the same stop concurrently. Joining in key order
        // does not restart their individual cleanup deadlines or free capacity.
        let paths: Vec<_> = self.in_flight.keys().cloned().collect();
        for path in paths {
            if let Err(error) = self.collect(&path) {
                cause = cleanup_precedence(cause, error);
            }
        }
        cause
    }

    pub fn finish(mut self) -> Result<Value, Error> {
        if let Some(value) = self.replay.take() {
            return Ok(value);
        }
        if !self.in_flight.is_empty() {
            return Err(Error("WORKFLOW_INCOMPLETE"));
        }
        self.store.finish_workflow(
            self.command["command_id"]
                .as_str()
                .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?,
        )
    }
}

fn cleanup_precedence(cause: Error, other: Error) -> Error {
    let unresolved =
        |error: Error| matches!(error.0, "SHUTDOWN_UNRESOLVED" | "SHUTDOWN_INCOMPLETE");
    if unresolved(cause) {
        cause
    } else if unresolved(other)
        || other.0 == "SENSITIVE_STAGE_CLEANUP_FAILED"
        || cause.0 == "LOCAL_TASK_STOP_REQUESTED"
    {
        other
    } else {
        cause
    }
}

impl Drop for PythonWorkflow<'_, '_> {
    fn drop(&mut self) {
        if !self.in_flight.is_empty() {
            let _ = self.abort_remaining(Error("LOCAL_TASK_STOP_REQUESTED"));
        }
    }
}

#[cfg(test)]
mod cleanup_tests {
    use super::*;
    #[test]
    fn peer_cleanup_uncertainty_cannot_be_masked_by_initiating_protocol_failure() {
        assert_eq!(
            cleanup_precedence(Error("IPC_TRUNCATED"), Error("SHUTDOWN_UNRESOLVED")),
            Error("SHUTDOWN_UNRESOLVED")
        );
        assert_eq!(
            cleanup_precedence(
                Error("SHUTDOWN_UNRESOLVED"),
                Error("SENSITIVE_STAGE_CLEANUP_FAILED")
            ),
            Error("SHUTDOWN_UNRESOLVED")
        );
        assert_eq!(
            cleanup_precedence(Error("LOCAL_TASK_STOP_REQUESTED"), Error("IPC_TRUNCATED")),
            Error("IPC_TRUNCATED")
        );
        assert_eq!(
            cleanup_precedence(Error("IPC_TRUNCATED"), Error("LOCAL_TASK_STOP_REQUESTED")),
            Error("IPC_TRUNCATED")
        );
    }
}
