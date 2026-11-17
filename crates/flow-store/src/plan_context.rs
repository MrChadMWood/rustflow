//! Cut-bound passive plan inspection. A report is never an admission/permit.
use super::*;
use flow_model::{
    environment::{self, Selection},
    plan, plan_request,
};

impl Snapshot<'_> {
    pub fn inspect_plan_context(
        &self,
        record: &Value,
        interpreter_identity: &str,
        interpreter_digest: &str,
        abi: &str,
    ) -> Result<Value, Error> {
        plan::validate(record, self.profile.limits)?;
        let operation = self.read_operation()?;
        let result = self.context_inspection().inspect_plan_context_inner(
            record,
            interpreter_identity,
            interpreter_digest,
            abi,
        );
        operation.finish(&self.connection, result)
    }
}

impl ContextInspection<'_> {
    fn inspect_plan_context_inner(
        &self,
        record: &Value,
        interpreter_identity: &str,
        interpreter_digest: &str,
        abi: &str,
    ) -> Result<Value, Error> {
        let summary = self.summary_fields()?;
        let payload = &record["payload"];
        for field in ["workspace_id", "incarnation", "profile_id"] {
            if payload[field] != summary[field] {
                return Err(Error("PLAN_CONTEXT_MISMATCH"));
            }
        }
        if payload["baseline_acceptance_event"] != summary["head_acceptance"] {
            return Err(Error("STALE_PLAN"));
        }
        let owner = OwnerStamp {
            incarnation: summary["incarnation"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?
                .to_owned(),
            generation: summary["generation"]
                .as_str()
                .and_then(|n| n.parse().ok())
                .ok_or(Error("CORRUPT_STORE"))?,
        };
        let definition = context_records::read(
            self.connection,
            self.profile,
            &owner,
            self.cut,
            payload["definition_id"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?,
            context_records::Kind::Definition,
        )?;
        let environment = context_records::read(
            self.connection,
            self.profile,
            &owner,
            self.cut,
            payload["environment_id"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?,
            context_records::Kind::Environment,
        )?;
        environment::match_selection(
            &environment,
            &Selection {
                interpreter_identity,
                interpreter_digest,
                abi,
                profile_id: &self.profile.profile_id,
            },
            self.profile.limits,
        )?;
        plan::match_definition(record, &definition, self.profile.limits)?;
        let source_view = self.inspect_source_map(
            payload["source_map_id"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?,
            payload["definition_id"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?,
        )?;
        let request_id = payload["request_id"]
            .as_str()
            .ok_or(Error("INVALID_RECORD"))?;
        let bound_request =
            plan_requests::read(self.connection, self.profile, &owner, self.cut, request_id)?;
        let request_binding = if let Some(bound) = &bound_request {
            plan_request::match_plan(&bound.body, record, self.profile.limits)?;
            object!({"status":"MATCHED","command_id":request_id,"binding_digest":bound.digest,"committed_sequence":bound.sequence.to_string()})
        } else {
            object!({"status":"NOT_REGISTERED_AT_CUT","command_id":request_id})
        };
        let mut policy_checks = vec![policies::inspect(
            self.connection,
            self.profile,
            self.cut,
            payload["expires_policy_id"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?,
            "PLAN_EXPIRY",
            &summary["genesis_policy_id"],
        )?];
        for snapshot in source_view["source_snapshots"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
        {
            policy_checks.push(policies::inspect(
                self.connection,
                self.profile,
                self.cut,
                snapshot["payload"]["capture_policy_id"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
                "SOURCE_CAPTURE",
                &summary["genesis_policy_id"],
            )?);
        }
        let mut report = object!({"status":"PARTIAL_CONTEXT_INSPECTION","execution_authorized":false,
            "plan_id":record["record_id"],"read_cut":self.cut.to_string(),"workspace_id":summary["workspace_id"],
            "incarnation":summary["incarnation"],"profile_id":summary["profile_id"],
            "owner_generation_at_cut":summary["generation"],"baseline_acceptance_event":summary["head_acceptance"],
            "definition_id":definition["record_id"],"environment_id":environment["record_id"],
            "environment_closure_status":environment["payload"]["closure_status"],"source_provenance":source_view,
            "request_binding":request_binding,"policy_checks":policy_checks,"unresolved_bindings":[],
            "unverified_premises":["EXECUTION_COMMAND_AUTHORIZATION","POLICY_APPROVAL_AND_EXPIRY","TASK_SOURCE_AND_DEPENDENCY_CAPTURE",
                "TASK_IMPLEMENTATION_ENVIRONMENT","DEFINITION_DEPENDENCY_CLOSURE","CONSUMED_INPUTS",
                "MAPPING_PARTITION_AND_EFFECT_SCOPE","REUSE_ELIGIBILITY_AND_VALIDATION","RESOURCE_ADMISSION","LIVE_OWNER_RECHECK"]});
        let response_limits = flow_model::Limits {
            bytes: self.profile.query_bytes.min(self.profile.limits.bytes),
            ..self.profile.limits
        };
        let mut remaining = response_limits
            .bytes
            .checked_sub(identity::canonical(&report, response_limits)?.len())
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let mut unresolved = Vec::new();
        let mut push = |field: &str, id: &Value| -> Result<(), Error> {
            let entry = object!({"field":field,"record_id":id,"status":"AUTHORITY_NOT_RESOLVED"});
            let charge = identity::canonical(&entry, response_limits)?
                .len()
                .checked_add(usize::from(!unresolved.is_empty()))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            remaining = remaining
                .checked_sub(charge)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            unresolved.push(entry);
            Ok(())
        };
        for field in ["source_map_id", "expires_policy_id"] {
            push(field, &payload[field])?;
        }
        if bound_request.is_none() {
            push("request_id", &payload["request_id"])?;
        }
        for (index, snapshot) in source_view["source_snapshots"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
            .iter()
            .enumerate()
        {
            push(
                &format!("source_snapshots[{index}].capture_policy_id"),
                &snapshot["payload"]["capture_policy_id"],
            )?;
        }
        for field in [
            "observation_ids",
            "approval_ids",
            "expansion_contract_ids",
            "effect_scope_ids",
        ] {
            for id in payload[field].as_array().ok_or(Error("INVALID_RECORD"))? {
                push(field, id)?;
            }
        }
        for (index, unit) in payload["units"]
            .as_array()
            .ok_or(Error("INVALID_RECORD"))?
            .iter()
            .enumerate()
        {
            if !unit["expected_result_id"].is_null() {
                push(
                    &format!("units[{index}].expected_result_id"),
                    &unit["expected_result_id"],
                )?;
            }
        }
        report["unresolved_bindings"] = unresolved.into();
        // Bound diagnostics too; a large unresolved-reference set cannot bypass
        // the selected inspection response budget.
        identity::canonical(&report, response_limits)?;
        Ok(report)
    }
}

impl Store<'_> {
    /// Review fresh context under the writer fence. This returns diagnostics,
    /// never CommittedPermit; no execution policy/admission handler is enabled.
    pub fn review_plan_admission(
        &self,
        expected: &OwnerStamp,
        record: &Value,
        interpreter_identity: &str,
        interpreter_digest: &str,
        abi: &str,
    ) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.review_plan_admission_inner(
            expected,
            record,
            interpreter_identity,
            interpreter_digest,
            abi,
        );
        operation.finish(&self.connection, result)
    }

    fn review_plan_admission_inner(
        &self,
        expected: &OwnerStamp,
        record: &Value,
        interpreter_identity: &str,
        interpreter_digest: &str,
        abi: &str,
    ) -> Result<Value, Error> {
        self._owner.verify(&self.root)?;
        if expected != &self.stamp || stamp(&self.connection)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        // Keep fresh opening proofs without a second connection or independent
        // read allowance. The Store already holds its content/owner guards and
        // defensive connection; all inspection work inherits this operation.
        self.root.filesystem(0)?;
        let header = header(&self.root, self.profile)?.ok_or(Error("INCOMPLETE_WORKSPACE"))?;
        if header["profile_id"] != self.profile.profile_id {
            return Err(Error("PROFILE_CONFLICT"));
        }
        self._guard.verify(&self.root)?;
        self.root.validate_database_files()?;
        // Reopen directory components and compare the held root identity just
        // as Snapshot opening does, without opening a second SQLite connection.
        self.root.sqlite_path()?;
        sqlite::preflight_connection(&self.connection)?;
        sqlite::validate_schema(&self.connection)?;
        check_header(&self.connection, &header, self.profile)?;
        let cut: i64 = self
            .connection
            .query_row(
                "SELECT last_sequence FROM workspace_header WHERE singleton=1",
                [],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        plan::validate(record, self.profile.limits)?;
        let inspection = ContextInspection {
            connection: &self.connection,
            _root: &self.root,
            profile: self.profile,
            cut,
            header: &header,
        };
        let mut report = inspection.inspect_plan_context_inner(
            record,
            interpreter_identity,
            interpreter_digest,
            abi,
        )?;
        self._owner.verify(&self.root)?;
        if stamp(&self.connection)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let current_cut: i64 = self
            .connection
            .query_row(
                "SELECT last_sequence FROM workspace_header WHERE singleton=1",
                [],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        if current_cut != cut {
            return Err(Error("STALE_PLAN"));
        }
        report["admission_status"] = "BLOCKED".into();
        report["live_owner_rechecked"] = true.into();
        report["owner_generation"] = self.stamp.generation.to_string().into();
        identity::canonical(
            &report,
            flow_model::Limits {
                bytes: self.profile.query_bytes.min(self.profile.limits.bytes),
                ..self.profile.limits
            },
        )?;
        Ok(report)
    }
}
