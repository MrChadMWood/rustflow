//! Invocation-bound fixed DATA proof. No runtime-context/credential grants,
//! reservation, durable expansion seal or child admission is issued here.
use super::*;
use flow_model::dispatch::{DispatchReferences, InvocationReferences};

/// Read-only native preparation, not a serialized execution capability.
/// ```compile_fail
/// let _: flow_store::PreparedWorkflowKeyedExpansion = serde_json::from_str("{}").unwrap();
/// ```
pub struct PreparedWorkflowKeyedExpansion {
    expansion: PreparedKeyedExpansion,
    workflow_scope: Value,
    template_command: Value,
    fixed_bindings: Value,
    provenance: Value,
    file_inputs: Value,
    pending: Value,
    known_inputs_digest: String,
    cut: i64,
}

/// A complete invocation-bound inspection batch, not a seal or reservation.
/// ```compile_fail
/// let _: flow_store::PreparedWorkflowKeyedExpansions = serde_json::from_str("{}").unwrap();
/// ```
pub struct PreparedWorkflowKeyedExpansions {
    workflow_id: String,
    expansions: Vec<PreparedWorkflowKeyedExpansion>,
    graph: flow_model::expansion_template::GraphEnvelope,
    safety: flow_model::expansion_safety::ExpansionSafety,
    seal_contract: flow_model::expansion_seal::WorkflowExpansionContract,
}
impl PreparedWorkflowKeyedExpansions {
    /// Proposed immutable binding only; it is not persisted or launchable.
    pub fn seal_contract(&self) -> &flow_model::expansion_seal::WorkflowExpansionContract {
        &self.seal_contract
    }
    pub fn dispatch_constraints(&self) -> &flow_model::expansion_safety::ExpansionSafety {
        &self.safety
    }
    pub fn workflow_id(&self) -> &str {
        &self.workflow_id
    }
    pub fn expansions(&self) -> &[PreparedWorkflowKeyedExpansion] {
        &self.expansions
    }
    pub fn graph_envelope(&self) -> flow_model::expansion_template::GraphEnvelope {
        self.graph
    }
}
impl PreparedWorkflowKeyedExpansion {
    pub fn expansion(&self) -> &PreparedKeyedExpansion {
        &self.expansion
    }
    pub fn workflow_scope(&self) -> &Value {
        &self.workflow_scope
    }
    pub fn template_command(&self) -> &Value {
        &self.template_command
    }
    pub fn fixed_bindings(&self) -> &Value {
        &self.fixed_bindings
    }
    pub fn input_provenance(&self) -> &Value {
        &self.provenance
    }
    pub fn file_inputs(&self) -> &Value {
        &self.file_inputs
    }
    pub fn pending_runtime_bindings(&self) -> &Value {
        &self.pending
    }
    pub fn known_inputs_digest(&self) -> &str {
        &self.known_inputs_digest
    }
    pub fn read_cut(&self) -> i64 {
        self.cut
    }
}

impl Store<'_> {
    pub fn prepare_workflow_keyed_expansions(
        &self,
        workflow: &str,
        requests: &[KeyedExpansionRequest<'_>],
    ) -> Result<PreparedWorkflowKeyedExpansions, Error> {
        #[cfg(test)]
        {
            WORKFLOW_BATCH_COUNT.set(0);
            WORKFLOW_COMPOSED.set(false);
        }
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = (|| {
            self.artifact_owner()?;
            self._guard.verify(&self.root)?;
            if requests.len() > self.profile.limit("graph_nodes")? {
                return Err(Error("RESOURCE_LIMIT"));
            }
            let mut paths = std::collections::BTreeSet::new();
            for request in requests {
                read_operation::step(
                    &self.connection,
                    request
                        .template_path
                        .len()
                        .checked_add(1)
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
                if !paths.insert(request.template_path) {
                    return Err(Error("DUPLICATE_EXPANSION_TEMPLATE"));
                }
            }
            let initial = workflows::initial(&self.connection, self.profile, workflow)?
                .ok_or(Error("WORKFLOW_NOT_FOUND"))?;
            let cohort = if initial["construction"]["definition"]["payload"]["keyed_expansions"]["format_version"]
                == 2
            {
                Some(expansion_publication::CohortInputs::prepare(
                    &self.connection,
                    self.profile,
                    &self.root,
                    &initial,
                    requests,
                )?)
            } else {
                declared_expansions::verify_requests(&self.connection, &initial, requests)?;
                None
            };
            let prepare = || {
                let mut expansions = Vec::new();
                for request in requests {
                    read_operation::step(&self.connection, 1)?;
                    expansions.push(self.prepare_workflow_keyed_expansion(
                        workflow,
                        request.template_path,
                        request.discovery_intent,
                    )?);
                    #[cfg(test)]
                    {
                        WORKFLOW_BATCH_COUNT.set(expansions.len());
                        if expansions.len() == 1 {
                            AFTER_WORKFLOW_FIRST.with(|slot| {
                                if let Some(hook) = slot.borrow_mut().take() {
                                    hook();
                                }
                            });
                        }
                    }
                }
                read_operation::step(&self.connection, expansions.len())?;
                let templates = expansions
                    .iter()
                    .map(|entry| {
                        Ok((
                            entry.expansion().template(),
                            u64::try_from(entry.expansion().candidate_count())
                                .map_err(|_| Error("RESOURCE_LIMIT"))?,
                        ))
                    })
                    .collect::<Result<Vec<_>, Error>>()?;
                #[cfg(test)]
                WORKFLOW_COMPOSED.set(true);
                let cohort_totals = cohort
                    .as_ref()
                    .map(|cohort| {
                        cohort.totals(&self.connection, self.profile, &initial, &expansions)
                    })
                    .transpose()?;
                let graph = if let Some((_, graph)) = &cohort_totals {
                    *graph
                } else {
                    flow_model::expansion_template::GraphEnvelope::composed(
                        &initial["construction"]["definition"],
                        &templates,
                        self.profile,
                        &mut |n| read_operation::step(&self.connection, n),
                    )?
                };
                let safety = flow_model::expansion_safety::ExpansionSafety::new(
                    &initial["construction"]["definition"],
                    self.profile,
                    &mut |n| read_operation::step(&self.connection, n),
                )?;
                let seal_contract = self.workflow_expansion_contract(
                    &initial,
                    &expansions,
                    graph,
                    cohort
                        .as_ref()
                        .zip(cohort_totals.as_ref())
                        .map(|(cohort, (aggregate, _))| (cohort.generation(), aggregate)),
                )?;
                read_operation::step(&self.connection, workflow.len())?;
                self.artifact_owner()?;
                self._guard.verify(&self.root)?;
                Ok(PreparedWorkflowKeyedExpansions {
                    workflow_id: workflow.to_owned(),
                    expansions,
                    graph,
                    safety,
                    seal_contract,
                })
            };
            if let Some(cohort) = &cohort {
                cohort.with_context(&self.connection, prepare)
            } else {
                prepare()
            }
        })();
        operation.finish(&self.connection, result)
    }

    fn workflow_expansion_contract(
        &self,
        initial: &WorkflowInitialView,
        expansions: &[PreparedWorkflowKeyedExpansion],
        graph: flow_model::expansion_template::GraphEnvelope,
        cohort: Option<(&Value, &Value)>,
    ) -> Result<flow_model::expansion_seal::WorkflowExpansionContract, Error> {
        use flow_model::expansion_seal;
        let digest = |value: &Value| -> Result<String, Error> {
            let encoded = canonical(value, self.profile)?;
            read_operation::step(&self.connection, encoded.len())?;
            Ok(identity::blob_digest(&encoded))
        };
        let mut templates = Vec::new();
        for member in expansions {
            read_operation::step(&self.connection, 1)?;
            let expansion = member.expansion();
            let discovery = expansion.discovery();
            templates.push(object!({
                "task_path":member.template_command()["arguments"]["task_path"],
                "command_id":member.template_command()["command_id"],
                "template_contract_id":expansion.template().contract_id(),
                "binding_contract_id":expansion.binding_contract_id(),
                "discovery_intent":discovery["receipt"]["intent_id"],
                "discovery_id":discovery["record"]["record_id"],
                "discovery_sequence":discovery["receipt"]["committed_sequence"],
                "candidate_count":expansion.candidate_count().to_string(),
                "candidates_digest":expansion.candidates_digest(),
                "known_inputs_digest":member.known_inputs_digest(),
                "fixed_bindings_digest":digest(member.fixed_bindings())?,
                "input_provenance_digest":digest(member.input_provenance())?,
                "deferred_bindings_digest":digest(member.pending_runtime_bindings())?
            }));
        }
        templates.sort_by(|a, b| a["task_path"].as_str().cmp(&b["task_path"].as_str()));
        let construction = &initial["construction"];
        let mut payload = object!({"format_version":1,"kind":"WORKFLOW_KEYED_EXPANSION",
            "workflow":{"workflow_id":initial["command"]["command_id"],"run_id":initial["records"]["run"]["record_id"],"plan_id":initial["records"]["plan"]["record_id"],
                "committed_sequence":initial["committed_sequence"],"workspace_id":initial["command"]["workspace"],"incarnation":initial["incarnation"],"owner_generation":initial["owner_generation"],"profile_id":self.profile.profile_id},
            "construction":{"intent_id":construction["intent_id"],"request_digest":construction["request_digest"],"committed_sequence":construction["committed_sequence"],"definition_id":construction["definition"]["record_id"],"source_map_id":construction["source_map"]["record_id"]},
            "environment_id":initial["records"]["run"]["payload"]["environment_id"],"templates":templates,
            "graph_envelope":{"nodes":graph.nodes.to_string(),"edges":graph.edges.to_string()},
            "candidate_policy":expansion_seal::CANDIDATE_POLICY,"graph_policy":expansion_seal::GRAPH_POLICY,"dispatch_policy":expansion_seal::DISPATCH_POLICY,
            "resource_policy":expansion_seal::RESOURCE_POLICY,"binding_policy":expansion_seal::BINDING_POLICY});
        if let Some((generation, aggregate)) = cohort {
            payload["format_version"] = object!(2);
            payload["kind"] = object!(expansion_seal::COHORT_KIND);
            payload["graph_policy"] = object!(expansion_seal::CUMULATIVE_GRAPH_POLICY);
            payload["generation"] = generation.clone();
            payload["aggregate"] = aggregate.clone();
        }
        read_operation::step(&self.connection, canonical(&payload, self.profile)?.len())?;
        flow_model::expansion_seal::WorkflowExpansionContract::parse(&payload, self.profile.limits)
    }

    pub fn prepare_workflow_keyed_expansion(
        &self,
        workflow: &str,
        path: &str,
        discovery: &str,
    ) -> Result<PreparedWorkflowKeyedExpansion, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = (|| {
            self.artifact_owner()?;
            self._guard.verify(&self.root)?;
            {
                let initial = workflows::initial(&self.connection, self.profile, workflow)?
                    .ok_or(Error("WORKFLOW_NOT_FOUND"))?;
                let command_id = initial["task_commands"]
                    .get(path)
                    .and_then(Value::as_str)
                    .ok_or(Error("WORKFLOW_SCOPE_MISMATCH"))?;
                workflow_cancellations::reject(&self.connection, command_id)?;
                if runtime_admissions::load(&self.connection, self.profile, command_id)?.is_some() {
                    return Err(Error("EXPANSION_TEMPLATE_ALREADY_ADMITTED"));
                }
            }
            let progress = self.workflow_progress_view(workflow)?;
            let initial = progress.initial();
            workflows::require_task_ready(
                &self.connection,
                self.profile,
                initial,
                path,
                progress.tasks(),
            )?;
            let definition = &initial["construction"]["definition"];
            let task =
                flow_model::task_context::select_task(definition, path, self.profile.limits)?;
            let references = DispatchReferences::parse_with_meter(
                task,
                InvocationReferences {
                    commands: &initial["task_commands"],
                    run_id: &initial["records"]["run"]["record_id"],
                },
                path,
                self.profile,
                progress.tasks().len(),
                |source| progress.completed_task(source),
                &mut |n| read_operation::step(&self.connection, n),
            )?;
            let mut command = object!({"schema_version":1,"command_id":references.command_id,"workspace":initial["command"]["workspace"],"operation":"run",
                "arguments":{"construction_id":initial["command"]["arguments"]["construction_id"],"construction_request_digest":initial["command"]["arguments"]["construction_request_digest"],
                    "task_path":path,"workflow_id":workflow,"input_results":references.input_results()},
                "profile_id":self.profile.profile_id,"trust_grants":[],"expected_incarnation":initial["command"]["expected_incarnation"]});
            if let Some(partition) = progress.task_partition(path)? {
                command["arguments"]["partition"] = partition.clone();
            }
            flow_model::task_context::validate_run_intent(&command, self.profile.limits)?;
            let scope = workflows::scope_for_task(
                &self.connection,
                self.profile,
                &self.stamp,
                &command,
                None,
            )?;
            let cut: i64 = self
                .connection
                .query_row(
                    "SELECT last_sequence FROM workspace_header WHERE singleton=1",
                    [],
                    |r| r.get(0),
                )
                .map_err(db_error)?;
            // Cover fixed literal/parameter copies as well as the output-value
            // work metered by the existing DATA materializer.
            let reserve = canonical(&task["bindings"], self.profile)?
                .len()
                .checked_add(canonical(&definition["payload"]["parameters"], self.profile)?.len())
                .ok_or(Error("RESOURCE_LIMIT"))?;
            read_operation::step(&self.connection, reserve)?;
            let data = data_inputs::materialize(
                &self.connection,
                self.profile,
                &command,
                definition,
                task,
                cut,
                None,
            )?;
            let file_inputs = self.prepare_file_inputs(&data.provenance)?;
            let mut pending = serde_json::Map::new();
            for (name, binding) in task["bindings"].as_object().ok_or(Error("CORRUPT_STORE"))? {
                if matches!(binding["kind"].as_str(), Some("context" | "secret")) {
                    pending.insert(name.clone(), binding.clone());
                }
            }
            let limits = flow_model::Limits {
                bytes: self
                    .profile
                    .limits
                    .bytes
                    .min(self.profile.limit("inline_value_bytes")?),
                ..self.profile.limits
            };
            // Diagnostic ceiling applies only after genuine fixed DATA proof;
            // it is not a new admitted profile or a changed persisted identity.
            #[cfg(test)]
            let limits = KNOWN_LIMITS.with(|slot| slot.take()).unwrap_or(limits);
            let mut known =
                KnownInputs::new(&self.connection, self.profile, &data.bindings, limits)?;
            let construction = initial["command"]["arguments"]["construction_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            let expansion = self.prepare_keyed_expansion_validated(
                construction,
                path,
                discovery,
                &mut |candidate, row| known.validate(candidate, row),
            )?;
            let observed = &expansion.discovery()["record"]["payload"]["producer"];
            let producer = task_completions::read(
                &self.connection,
                self.profile,
                observed["command_id"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
            )?
            .ok_or(Error("CORRUPT_STORE"))?;
            let source_path = producer["command"]["arguments"]["task_path"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            if initial["task_commands"].get(source_path) != Some(&observed["command_id"])
                || producer["command"]["arguments"]["workflow_id"] != workflow
                || producer["run_id"] != initial["records"]["run"]["record_id"]
                || progress.completed_task(source_path).is_none_or(|receipt| {
                    receipt["committed_sequence"] != observed["completion_sequence"]
                })
            {
                return Err(Error("EXPANSION_DISCOVERY_SCOPE_MISMATCH"));
            }
            let known_inputs_digest = known.finish(
                u64::try_from(expansion.candidate_count()).map_err(|_| Error("RESOURCE_LIMIT"))?,
            )?;
            let mut fixed_bindings = data.bindings;
            for name in expansion.template_contract()["input_names"]
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?
            {
                fixed_bindings["entries"]
                    .as_object_mut()
                    .ok_or(Error("CORRUPT_STORE"))?
                    .remove(name.as_str().ok_or(Error("CORRUPT_STORE"))?);
            }
            self.artifact_owner()?;
            self._guard.verify(&self.root)?;
            Ok(PreparedWorkflowKeyedExpansion {
                expansion,
                workflow_scope: scope,
                template_command: command,
                fixed_bindings,
                provenance: data.provenance,
                file_inputs,
                pending: Value::Object(pending),
                known_inputs_digest,
                cut,
            })
        })();
        operation.finish(&self.connection, result)
    }
}

pub(super) struct KnownInputs<'a> {
    connection: &'a Connection,
    profile: &'a OperationalProfile,
    bindings: &'a Value,
    limits: flow_model::Limits,
    base_bytes: usize,
    hash: identity::BlobHasher,
    rows: u64,
}
impl<'a> KnownInputs<'a> {
    pub(super) fn new(
        connection: &'a Connection,
        profile: &'a OperationalProfile,
        bindings: &'a Value,
        limits: flow_model::Limits,
    ) -> Result<Self, Error> {
        let base_bytes = canonical(bindings, profile)?.len();
        let mut hash = identity::BlobHasher::default();
        hash.update(b"rustflow-keyed-known-inputs-v1\0")?;
        Ok(Self {
            connection,
            profile,
            bindings,
            limits,
            base_bytes,
            hash,
            rows: 0,
        })
    }
    pub(super) fn validate(
        &mut self,
        candidate: &flow_model::expansion_template::ValidatedTaskCandidate,
        row: &Value,
    ) -> Result<(), Error> {
        self.validate_key(candidate.canonical_key(), row)
    }
    pub(super) fn validate_key(&mut self, key: &[u8], row: &Value) -> Result<(), Error> {
        #[cfg(test)]
        KNOWN_ROWS.set(KNOWN_ROWS.get() + 1);
        let inputs = row["inputs"].as_object().ok_or(Error("CORRUPT_STORE"))?;
        let mut bytes = self.base_bytes;
        for (name, value) in inputs {
            let previous = self.bindings["entries"]
                .get(name)
                .ok_or(Error("CORRUPT_STORE"))?;
            let old = canonical(previous, self.profile)?.len();
            let new = canonical(value, self.profile)?.len();
            bytes = bytes
                .checked_sub(old)
                .and_then(|n| n.checked_add(new))
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
        if bytes > self.limits.bytes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        read_operation::step(self.connection, bytes)?;
        let mut values = self.bindings.clone();
        for (name, value) in inputs {
            values["entries"][name] = value.clone();
        }
        let encoded = flow_model::value::canonical_bytes(&values, self.limits)?;
        for bytes in [key, encoded.as_slice()] {
            read_operation::step(
                self.connection,
                bytes.len().checked_add(8).ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            self.hash.update(
                &u64::try_from(bytes.len())
                    .map_err(|_| Error("RESOURCE_LIMIT"))?
                    .to_be_bytes(),
            )?;
            self.hash.update(bytes)?;
        }
        self.rows = self.rows.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(())
    }
    pub(super) fn finish(mut self, expected: u64) -> Result<String, Error> {
        if self.rows != expected {
            return Err(Error("CORRUPT_STORE"));
        }
        self.hash.update(&self.rows.to_be_bytes())?;
        Ok(self.hash.finish().0)
    }
}

#[cfg(test)]
thread_local! {
    static KNOWN_LIMITS: std::cell::Cell<Option<flow_model::Limits>> = const { std::cell::Cell::new(None) };
    static KNOWN_ROWS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static WORKFLOW_BATCH_COUNT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static WORKFLOW_COMPOSED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static AFTER_WORKFLOW_FIRST: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(super) fn workflow_batch_progress() -> (bool, usize) {
    (WORKFLOW_COMPOSED.get(), WORKFLOW_BATCH_COUNT.get())
}

#[cfg(test)]
pub(super) fn arm_after_workflow_first(hook: impl FnOnce() + 'static) {
    AFTER_WORKFLOW_FIRST.with(|slot| {
        assert!(slot.borrow().is_none());
        *slot.borrow_mut() = Some(Box::new(hook));
    });
}

#[cfg(test)]
pub(super) fn arm_known_limits(limits: flow_model::Limits) {
    KNOWN_LIMITS.with(|slot| {
        assert!(slot.get().is_none());
        slot.set(Some(limits));
    });
    KNOWN_ROWS.set(0);
}

#[cfg(test)]
pub(super) fn known_rows() -> usize {
    KNOWN_ROWS.get()
}
