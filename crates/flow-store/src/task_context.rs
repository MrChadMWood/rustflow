//! Construction-backed task prerequisites. No execution permit is issued here.
use super::*;
use flow_model::{
    environment::{self, Selection},
    task_context,
};
use std::time::{Duration, Instant};

pub(super) const CONTEXT_REQUIRED_FIELDS: [&str; 44] = [
    "status",
    "admission_status",
    "execution_authorized",
    "command_id",
    "command_digest",
    "construction_id",
    "construction_sequence",
    "read_cut",
    "workspace_id",
    "incarnation",
    "owner_generation",
    "profile_id",
    "definition_id",
    "source_map_id",
    "environment_id",
    "environment_closure_status",
    "source_id",
    "source_digest",
    "implementation_identity",
    "implementation_descriptor",
    "task_path",
    "callable",
    "workflow_scope",
    "sdk_bundle_digest",
    "input_bindings",
    "input_provenance",
    "file_input_bindings",
    "configuration",
    "pending_context_bindings",
    "runtime_context",
    "execution_cwd",
    "declared_outputs",
    "effect_contract",
    "resources",
    "retained_bytes_verified",
    "resource_request_fits",
    "resource_reservation_committed",
    "live_owner_rechecked",
    "callable_resolution",
    "policy_checks",
    "blockers",
    "secret_bindings",
    "driver_authorization",
    "result_reporting",
];

pub(super) fn validate_context_fields(context: &Value) -> Result<(), Error> {
    let mut extended = CONTEXT_REQUIRED_FIELDS.to_vec();
    for field in [
        "expansion_membership",
        "cleanup_scope",
        "blueprint_validation",
    ] {
        if context.get(field).is_some() {
            extended.push(field);
        }
    }
    exact_fields(
        context.as_object().ok_or(Error("CORRUPT_STORE"))?,
        &extended,
    )
    .map_err(|_| Error("CORRUPT_STORE"))
}

impl Store<'_> {
    fn task_context_owner(&self, expected: &OwnerStamp) -> Result<(), Error> {
        read_operation::bind_root(&self.connection, self.profile, &self.root)?;
        self._owner.verify(&self.root)?;
        if expected != &self.stamp || stamp(&self.connection)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let budget = self.profile.limit("invocation_deadline_ms")?;
        if budget == 0 {
            return Err(Error("UNSUPPORTED_PROFILE"));
        }
        let deadline = self
            .owner_started
            .checked_add(Duration::from_millis(
                u64::try_from(budget).map_err(|_| Error("RESOURCE_LIMIT"))?,
            ))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if Instant::now() >= deadline {
            return Err(Error("INVOCATION_DEADLINE"));
        }
        Ok(())
    }

    /// Recheck a declared runtime request against immutable grouped construction,
    /// exact source bytes and caller-observed interpreter selection. This reports
    /// unresolved runtime authority instead of promoting compile trust to launch.
    pub fn review_construction_task(
        &self,
        expected: &OwnerStamp,
        command: &Value,
        interpreter_identity: &str,
        interpreter_digest: &str,
        abi: &str,
    ) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin_at_root(
            &self.connection,
            self.profile,
            &self.root,
            Instant::now(),
        )?;
        let result = self.review_construction_task_inner(
            expected,
            command,
            interpreter_identity,
            interpreter_digest,
            abi,
            None,
        );
        operation.finish(&self.connection, result)
    }

    pub(super) fn review_construction_task_inner(
        &self,
        expected: &OwnerStamp,
        command: &Value,
        interpreter_identity: &str,
        interpreter_digest: &str,
        abi: &str,
        runtime_binding: Option<&Value>,
    ) -> Result<Value, Error> {
        self.review_construction_task_with_profile(
            expected,
            command,
            interpreter_identity,
            interpreter_digest,
            abi,
            runtime_binding,
            self.profile,
        )
    }

    pub(super) fn review_construction_task_with_profile(
        &self,
        expected: &OwnerStamp,
        command: &Value,
        interpreter_identity: &str,
        interpreter_digest: &str,
        abi: &str,
        runtime_binding: Option<&Value>,
        profile: &OperationalProfile,
    ) -> Result<Value, Error> {
        self.review_construction_task_with_history(
            expected,
            command,
            interpreter_identity,
            interpreter_digest,
            abi,
            runtime_binding,
            profile,
        )
        .map(|(report, _)| report)
    }

    pub(super) fn review_construction_task_with_history(
        &self,
        expected: &OwnerStamp,
        command: &Value,
        interpreter_identity: &str,
        interpreter_digest: &str,
        abi: &str,
        runtime_binding: Option<&Value>,
        profile: &OperationalProfile,
    ) -> Result<(Value, Option<workflows::ValidatedHistory>), Error> {
        self.task_context_owner(expected)?;
        task_context::validate_run_intent(command, profile.limits)?;
        let cleanup_scope = cleanup::review_task(&self.connection, profile, command)?;
        workflows::check_task_namespace(
            &self.connection,
            profile,
            command["command_id"]
                .as_str()
                .ok_or(Error("INVALID_COMMAND_INTENT"))?,
            command["arguments"]["workflow_id"].as_str(),
            cleanup_scope.is_some(),
        )?;
        let command_digest = identity::blob_digest(&canonical(command, profile)?);
        if lookup(
            &self.connection,
            command["command_id"]
                .as_str()
                .ok_or(Error("INVALID_COMMAND_INTENT"))?,
            &command_digest,
            profile,
        )?
        .is_some()
        {
            return Err(Error("RUN_ALREADY_RECORDED"));
        }
        let current = state(&self.connection)?;
        if command["workspace"] != current["workspace_id"]
            || command["expected_incarnation"] != self.stamp.incarnation
            || command["profile_id"] != self.profile.profile_id
        {
            return Err(Error("TASK_CONTEXT_MISMATCH"));
        }
        let args = &command["arguments"];
        let id = args["construction_id"]
            .as_str()
            .ok_or(Error("INVALID_COMMAND_INTENT"))?;
        let _cohort = if expansion_families::capability(
            &self.connection,
            profile,
            crate::storage_format::DECLARED_EXPANSION_GENERATIONS,
        )? {
            args["workflow_id"]
                .as_str()
                .map(|workflow| {
                    if let Some(initial) = expansion_publication::contextual_initial(
                        &self.connection,
                        profile,
                        workflow,
                    )? {
                        expansion_publication::enter_initial_dependency(
                            &self.connection,
                            profile,
                            &initial,
                        )
                    } else {
                        expansion_publication::load_workflow_context(
                            &self.connection,
                            profile,
                            &self.root,
                            workflow,
                        )
                        .map(|(_, guard)| guard)
                    }
                })
                .transpose()?
        } else {
            None
        };
        let profile_owner = read_operation::cohort_context(&self.connection)?
            .map(|context| context.profile_owner(&self.connection))
            .transpose()?;
        let profile = profile_owner.as_deref().unwrap_or(profile);
        let historical = constructions::read(&self.connection, profile, id)?
            .ok_or(Error("CONSTRUCTION_NOT_FOUND"))?;
        if historical["request_digest"] != args["construction_request_digest"] {
            return Err(Error("CONSTRUCTION_BINDING_MISMATCH"));
        }
        let outcome = self
            .construction_outcome_shared(id, &historical["command"], profile)?
            .ok_or(Error("CONSTRUCTION_NOT_FOUND"))?;
        let path = args["task_path"]
            .as_str()
            .ok_or(Error("INVALID_TASK_PATH"))?;
        let contextual_task = if profile_owner.is_some() {
            Some(expansion_children::task_view_for_command(
                &self.connection,
                profile,
                command,
                &outcome["definition"],
            )?)
        } else {
            None
        };
        let resolved = if contextual_task.is_none() {
            Some(expansion_children::fresh_task_for_command(
                &self.connection,
                profile,
                &self.root,
                command,
                &outcome["definition"],
            )?)
        } else {
            None
        };
        let task = if let Some(task) = &contextual_task {
            task.as_ref()
        } else {
            resolved.as_ref().ok_or(Error("CORRUPT_STORE"))?.as_ref()
        };
        if task["control_rule"] != "all_success" && command["arguments"]["workflow_id"].is_null() {
            return Err(Error("UNSUPPORTED_WORKFLOW_CONTRACT"));
        }
        let history = if outcome["definition"]["payload"]["keyed_expansions"]["format_version"] == 2
        {
            let initial = workflows::initial(
                &self.connection,
                profile,
                args["workflow_id"]
                    .as_str()
                    .ok_or(Error("WORKFLOW_SCOPE_MISMATCH"))?,
            )?
            .ok_or(Error("WORKFLOW_NOT_FOUND"))?;
            Some(workflows::ValidatedHistory::load(
                &self.connection,
                profile,
                &initial,
            )?)
        } else {
            None
        };
        let workflow_scope = workflows::scope_for_task_with_history(
            &self.connection,
            profile,
            &self.stamp,
            command,
            cleanup_scope.as_ref(),
            history.as_ref(),
        )?;
        let callable = task_context::callable(task)?;
        let driver_authorization = credential_reports::for_task(task, &outcome, profile)?;
        let secret_bindings = flow_model::binding::secret_references(task, profile.limits)?;
        let result_reporting = flow_model::result_reporting::ResultReporting::parse(
            outcome["command"]["arguments"].get("result_reporting"),
        )?;
        if driver_authorization.is_null()
            && secret_bindings.as_object().is_some_and(|m| !m.is_empty())
        {
            if !callable["qualname"]
                .as_str()
                .is_some_and(|name| name.ends_with(".__wrapped__"))
            {
                return Err(Error("UNSUPPORTED_SECRET_WORKER"));
            }
            if result_reporting == flow_model::result_reporting::ResultReporting::Restrictive {
                flow_model::scalar_output::validate_contract(&task["outputs"])
                    .map_err(|_| Error("UNSUPPORTED_SECRET_OUTPUT"))?;
            }
        }
        if flow_model::task_context::uses_sdk(&callable) {
            flow_model::task_output::validate_runtime_contract(&task["outputs"])?;
        }
        let cut: i64 = current["last_sequence"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        let materialized = data_inputs::materialize_with_history(
            &self.connection,
            profile,
            command,
            &outcome["definition"],
            task,
            cut,
            runtime_binding,
            history.as_ref(),
        )?;
        if materialized.runtime_context.is_some() != runtime_binding.is_some() {
            return Err(Error("CORRUPT_STORE"));
        }
        let runtime_context = materialized.runtime_context.unwrap_or(Value::Null);
        let input_bindings = materialized.bindings;
        let input_provenance = materialized.provenance;
        let file_input_bindings = self.prepare_file_inputs(&input_provenance)?;
        let pending_context_bindings = flow_model::runtime_context::pending(task, profile.limits)?;
        task_context::check_resources(&task["resources"], profile)?;
        let bindings = &outcome["bindings"];
        if (task["implementation"]["kind"] != "provider_operation"
            && task["implementation"]["source_identity"] != outcome["implementation_identity"])
            || task["implementation"]["environment_id"] != bindings["environment_id"]
            || task["dependency_contract"]["environment_id"] != bindings["environment_id"]
            || !matches!(
                task["dependency_contract"]["mode"].as_str(),
                Some("OPAQUE_NONCACHEABLE" | "DECLARED_TRUSTED")
            )
        {
            return Err(Error("TASK_CONTEXT_MISMATCH"));
        }
        flow_model::workflow_branches::selector(task)?;
        for field in [
            "mapping_id",
            "partition_policy_id",
            "continuation_contract_id",
        ] {
            if !task[field].is_null() {
                return Err(Error("UNSUPPORTED_TASK_CONTEXT"));
            }
        }
        if outcome["definition"]["payload"]
            .get("blueprint_provenance")
            .is_none()
            && !task["required_validator_ids"]
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?
                .is_empty()
        {
            return Err(Error("UNSUPPORTED_TASK_CONTEXT"));
        }
        blueprints::require_current_at(&self.connection, &outcome, &self.stamp, profile)?;
        let environment = context_records::read(
            &self.connection,
            profile,
            &self.stamp,
            cut,
            bindings["environment_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
            context_records::Kind::Environment,
        )?;
        environment::match_selection(
            &environment,
            &Selection {
                interpreter_identity,
                interpreter_digest,
                abi,
                profile_id: &profile.profile_id,
            },
            profile.limits,
        )?;
        let source_record = context_records::read(
            &self.connection,
            profile,
            &self.stamp,
            cut,
            bindings["source_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
            context_records::Kind::SourceSnapshot,
        )?;
        let captured = source_capture::read_bytes(
            &self.root,
            source_record.into_owned(&self.connection)?,
            profile,
            source_capture_budget(profile)?,
        )?;
        let prepared = flow_model::prepared_project::is_prepared(
            std::str::from_utf8(captured.bytes()).map_err(|_| Error("INVALID_SOURCE_ENCODING"))?,
        );
        let sdk_digest = if flow_model::task_context::uses_sdk(&callable) || prepared {
            let entries = environment["payload"]["dependency_files"]
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?;
            let mut selected = entries
                .iter()
                .filter(|entry| entry["path"] == "builtin:flow_sdk/bundle-v1");
            let digest = selected.next().ok_or(Error("SDK_BINDING_MISMATCH"))?["digest"].clone();
            if selected.next().is_some() {
                return Err(Error("SDK_BINDING_MISMATCH"));
            }
            digest
        } else {
            Value::Null
        };
        if captured.record()["payload"]["language"] != "python"
            || outcome["implementation_descriptor"]["interpreter_identity"]
                != environment["payload"]["interpreter_identity"]
        {
            return Err(Error("TASK_CONTEXT_MISMATCH"));
        }
        let genesis_policy: String=self.connection.query_row("SELECT c.policy_id FROM accepted_events a JOIN candidates c ON a.candidate_id=c.candidate_id WHERE a.reason='GENESIS' AND a.committed_sequence<=?1",[cut],|r|r.get(0)).map_err(db_error)?;
        let policy_checks = vec![
            policies::inspect(
                &self.connection,
                profile,
                cut,
                task["execution_policy_id"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
                "TASK_EXECUTION",
                &Value::String(genesis_policy.clone()),
            )?,
            policies::inspect(
                &self.connection,
                profile,
                cut,
                captured.record()["payload"]["capture_policy_id"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
                "SOURCE_CAPTURE",
                &Value::String(genesis_policy),
            )?,
        ];
        let mut blockers = vec![
            "RUNTIME_PLAN_AND_PERMISSION_NOT_COMMITTED",
            "RESOURCE_RESERVATION_NOT_COMMITTED",
            "IMPORTED_CALLABLE_AND_AST_RECHECK_REQUIRED",
            "COMPLETION_AND_OUTPUT_SLOT_LIFECYCLE_NOT_IMPLEMENTED",
        ];
        if policy_checks[0]["status"] != "POLICY_PREREQUISITES_MATCHED" {
            blockers.push("EXECUTION_POLICY_NOT_AUTHORIZED");
        }
        if policy_checks[1]["status"] != "POLICY_PREREQUISITES_MATCHED" {
            blockers.push("CAPTURE_POLICY_NOT_AUTHORIZED");
        }
        let mut report = object!({"status":"CONSTRUCTION_TASK_CONTEXT_CHECKED","admission_status":"BLOCKED","execution_authorized":false,
            "command_id":command["command_id"],"command_digest":command_digest,
            "construction_id":id,"construction_sequence":outcome["committed_sequence"],"read_cut":cut.to_string(),
            "workspace_id":current["workspace_id"],"incarnation":self.stamp.incarnation,"owner_generation":self.stamp.generation.to_string(),
            "profile_id":self.profile.profile_id,"definition_id":outcome["definition"]["record_id"],"source_map_id":outcome["source_map"]["record_id"],
            "environment_id":environment["record_id"],"environment_closure_status":environment["payload"]["closure_status"],
            "source_id":captured.record()["record_id"],"source_digest":captured.record()["payload"]["original_digest"],
            "implementation_identity":outcome["implementation_identity"],"implementation_descriptor":outcome["implementation_descriptor"],
            "task_path":path,"callable":callable,"workflow_scope":workflow_scope,"sdk_bundle_digest":sdk_digest,"input_bindings":input_bindings,"input_provenance":input_provenance,"file_input_bindings":file_input_bindings,"configuration":task["configuration"],
            "pending_context_bindings":pending_context_bindings,"runtime_context":runtime_context,
            "execution_cwd":outcome["command"]["arguments"]["cwd"],
            "declared_outputs":task["outputs"],"effect_contract":task["effect_contract"],"resources":task["resources"],
            "retained_bytes_verified":true,"resource_request_fits":true,"resource_reservation_committed":false,
            "live_owner_rechecked":true,"callable_resolution":"DEFERRED_UNTIL_PERMISSION","policy_checks":policy_checks,
            "blockers":blockers});
        report["secret_bindings"] = secret_bindings;
        report["driver_authorization"] = driver_authorization;
        report["result_reporting"] = result_reporting.name().into();
        if let Some(scope) = cleanup_scope {
            report["cleanup_scope"] = scope;
        }
        if !task["required_validator_ids"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
            .is_empty()
        {
            report["blueprint_validation"] = object!({"format_version":1,"required_validator_ids":task["required_validator_ids"]});
        }
        if (matches!(&resolved, Some(std::borrow::Cow::Owned(_)))
            || (contextual_task.is_some()
                && expansion_children::command_reserved(
                    &self.connection,
                    command["command_id"]
                        .as_str()
                        .ok_or(Error("INVALID_COMMAND_INTENT"))?,
                )?))
            && expansion_families::enabled(&self.connection, profile)?
        {
            report["expansion_membership"] =
                expansion_children::allocation_reference(&self.connection, profile, command)?;
        }
        validate_context_fields(&report)?;
        identity::canonical(
            &report,
            flow_model::Limits {
                bytes: self.profile.query_bytes.min(self.profile.limits.bytes),
                ..self.profile.limits
            },
        )?;
        self.task_context_owner(expected)?;
        let final_cut: i64 = self
            .connection
            .query_row(
                "SELECT last_sequence FROM workspace_header WHERE singleton=1",
                [],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        if final_cut != cut {
            return Err(Error("STALE_TASK_CONTEXT"));
        }
        Ok((report, history))
    }
}
