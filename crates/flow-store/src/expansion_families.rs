//! Native family outcomes over real child receipts, never synthetic workers.
use super::*;

#[cfg(test)]
#[path = "family_encoding_controls.rs"]
pub(super) mod encoding_controls;

#[cfg(test)]
#[path = "family_finish_diagnostic.rs"]
mod finish_diagnostic;
use std::collections::BTreeMap;

pub(super) const KIND: &str = "WORKFLOW_EXPANSION_FAMILY_COMPLETED";
pub(super) const PROJECTION: &str = "workflow-expansion-family";

/// Canonical encoding metadata paired with a fully native-validated family.
/// Representation reuse only; this does not establish a caller's scope or cut.
#[derive(Debug)]
pub(super) struct FamilyEncoding {
    digest: String,
}

impl FamilyEncoding {
    pub(super) fn digest(&self) -> &str {
        &self.digest
    }

    pub(super) fn retained_bytes(&self) -> Result<usize, Error> {
        std::mem::size_of::<Self>()
            .checked_add(self.digest.capacity())
            .and_then(|n| n.checked_add(2 * std::mem::size_of::<usize>()))
            .ok_or(Error("RESOURCE_LIMIT"))
    }
}

pub(super) fn enabled(c: &Connection, p: &OperationalProfile) -> Result<bool, Error> {
    capability(c, p, crate::storage_format::EXPANSION_FAMILIES)
}

pub(super) fn capability(
    c: &Connection,
    p: &OperationalProfile,
    name: &str,
) -> Result<bool, Error> {
    let workspace: String = c
        .query_row(
            "SELECT workspace_id FROM workspace_header WHERE singleton=1",
            [],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    let genesis = file_outputs::read_fact(c, p, 1, "WORKSPACE_INITIALIZED", &workspace)?;
    Ok(genesis["record_contracts"]["required_contracts"].get(name) == Some(&object!(1)))
}

fn require(c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
    if !enabled(c, p)? {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

fn derive(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    binding: &expansion_publication::TemplateBinding,
    sequence: i64,
) -> Result<Value, Error> {
    derive_for_publication(c, p, initial, binding, sequence, None)
}

pub(super) fn derive_for_publication(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    binding: &expansion_publication::TemplateBinding,
    sequence: i64,
    authority: Option<&workflow_recovery::PublicationAuthority>,
) -> Result<Value, Error> {
    derive_with_history(c, p, initial, binding, sequence, authority, None)
}

pub(super) fn derive_with_history(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    binding: &expansion_publication::TemplateBinding,
    sequence: i64,
    authority: Option<&workflow_recovery::PublicationAuthority>,
    history: Option<&workflows::ValidatedHistory>,
) -> Result<Value, Error> {
    let payload = &binding.record["payload"];
    let member = binding.member()?;
    let workflow = initial["command"]["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let path = member["task_path"].as_str().ok_or(Error("CORRUPT_STORE"))?;
    let definition = &initial["construction"]["definition"];
    if binding.sequence >= sequence
        || authority.is_some_and(|authority| binding.sequence > authority.evidence_cut())
        || payload["workflow"]["workflow_id"] != workflow
        || payload["workflow"]["run_id"] != initial["records"]["run"]["record_id"]
        || payload["construction"]["definition_id"] != definition["record_id"]
        || initial["task_commands"][path] != member["command_id"]
    {
        return Err(Error("CORRUPT_STORE"));
    }
    expansion_joins::preflight(c, p, initial, path)?;
    let task = flow_model::task_context::select_task(definition, path, p.limits)?;
    let expected = flow_model::worker::unsigned(
        member["candidate_count"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )?;
    let mut children = BTreeMap::new();
    let loaded;
    let members = if let Some(history) = history {
        history.member_commands(c, p, workflow)?
    } else {
        loaded = expansion_children::member_commands_with_initial(c, p, initial)?;
        &loaded
    };
    for id in members {
        let child = expansion_children::read_child(c, p, &id)?.ok_or(Error("CORRUPT_STORE"))?;
        let identity = &child["child"];
        if identity["seal_id"] != binding.record["record_id"] {
            if payload["format_version"] == 2 {
                expansion_publication::validate_foreign_family_child(c, p, workflow, &child)?;
                continue;
            }
            return Err(Error("CORRUPT_STORE"));
        }
        if identity["template_path"] != path {
            continue;
        }
        let ordinal = flow_model::worker::unsigned(
            identity["ordinal"].as_str().ok_or(Error("CORRUPT_STORE"))?,
        )?;
        read_operation::step(c, id.len())?;
        if ordinal >= expected || children.insert(ordinal, (id.clone(), child)).is_some() {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    if u64::try_from(children.len()).map_err(|_| Error("RESOURCE_LIMIT"))? != expected {
        return Err(Error("WORKFLOW_INCOMPLETE"));
    }
    let mut references = Vec::new();
    let mut outputs = serde_json::Map::new();
    for output in task["outputs"].as_array().ok_or(Error("CORRUPT_STORE"))? {
        let name = output["name"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        outputs.insert(
            name.to_owned(),
            object!({"presence":"PRESENT","collection":[]}),
        );
    }
    let mut succeeded = true;
    let mut complete = true;
    for (ordinal, (id, child)) in children {
        let loaded;
        let receipt = if let Some(history) = history {
            history
                .completion_data(c, p, &id)?
                .map(|data| data.field_read())
                .transpose()?
        } else {
            loaded = task_completions::read(c, p, &id)?;
            loaded.as_deref().map(json::FieldRead::Value)
        }
        .ok_or(Error("WORKFLOW_INCOMPLETE"))?;
        // The completion reader authenticates its exact admission, including
        // mandatory mapped allocation membership. Loading that admission again
        // adds no predicate and recursively repeats its immutable dependencies.
        let field = |names: &[&str]| receipt.path(names)?.ok_or(Error("CORRUPT_STORE"));
        let matches = |names: &[&str], expected: &Value| {
            json::indexed_matches(receipt.path(names)?, expected)
        };
        let completion = field(&["committed_sequence"])?
            .text(Error("CORRUPT_STORE"))?
            .parse::<i64>()
            .map_err(|_| Error("CORRUPT_STORE"))?;
        let allocation = child["committed_sequence"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        if allocation
            .checked_add(1)
            .is_none_or(|slot| slot >= completion)
            || completion >= sequence
            || authority.is_some_and(|authority| completion > authority.evidence_cut())
            || !matches(&["run_id"], &initial["records"]["run"]["record_id"])?
            || !matches(&["incarnation"], &initial["incarnation"])?
            || !matches(&["command", "arguments", "workflow_id"], &object!(workflow))?
            || !matches(
                &["command", "arguments", "task_path"],
                &child["child"]["task"]["path"],
            )?
            || !matches(&["resources_released"], &Value::Bool(true))?
            || !matches(&["shutdown"], &object!("QUIESCENT"))?
        {
            return Err(Error("CORRUPT_STORE"));
        }
        succeeded &= matches(&["execution"], &object!("SUCCEEDED"))?;
        complete &= matches(&["required_outputs"], &object!("COMPLETE"))?;
        references.push(object!({"ordinal":ordinal.to_string(),"key":child["child"]["row"]["key"],
            "command_id":id,"request_digest":field(&["request_digest"])?.text(Error("CORRUPT_STORE"))?,"committed_sequence":field(&["committed_sequence"])?.text(Error("CORRUPT_STORE"))?}));
        for (name, output) in &mut outputs {
            let slot = receipt.path(&["outputs", name])?;
            let presence = match slot {
                Some(slot) => match slot
                    .member("presence")?
                    .ok_or(Error("CORRUPT_STORE"))?
                    .text(Error("CORRUPT_STORE"))?
                    .as_ref()
                {
                    "PRESENT" => "PRESENT",
                    "ABSENT" => "ABSENT",
                    _ => return Err(Error("CORRUPT_STORE")),
                },
                // Failed worker proposals intentionally contain no output
                // items. Preserve that non-production, not optional ABSENT or
                // an explicit null/malformed slot in a successful proposal.
                None if matches(&["execution"], &object!("FAILED"))? => "NOT_PRODUCED",
                None => return Err(Error("CORRUPT_STORE")),
            };
            let result = if presence == "PRESENT" {
                let id = slot
                    .ok_or(Error("CORRUPT_STORE"))?
                    .path(&["result", "record_id"])?
                    .ok_or(Error("CORRUPT_STORE"))?
                    .text(Error("CORRUPT_STORE"))?;
                flow_model::asset::content_ref(&id, "result")
                    .map_err(|_| Error("CORRUPT_STORE"))?;
                Value::String(id.into_owned())
            } else {
                Value::Null
            };
            output["collection"]
                .as_array_mut()
                .ok_or(Error("CORRUPT_STORE"))?
                .push(object!({
                "ordinal":ordinal.to_string(),"key":child["child"]["row"]["key"],
                "command_id":id,"presence":presence,"result_id":result}));
        }
        // Refuse before growing another retained family member, not after a
        // whole unbounded logical response has been assembled.
        read_operation::step(
            c,
            canonical(&object!({"children":&references,"outputs":&outputs}), p)?.len(),
        )?;
    }
    let request =
        object!({"seal_id":binding.record["record_id"],"task_path":path,"workflow_id":workflow});
    let digest = identity::blob_digest(&canonical(&request, p)?);
    let mut body = object!({"kind":KIND,"workflow_id":workflow,"command_id":member["command_id"],"task_path":path,
        "seal_id":binding.record["record_id"],"request_digest":digest,"candidate_count":expected.to_string(),
        "children":references,"execution":if succeeded{"SUCCEEDED"}else{"FAILED"},
        "required_outputs":if complete{"COMPLETE"}else{"MISSING"},"outputs":outputs,
        "resources_released":true,"shutdown":"QUIESCENT","incarnation":initial["incarnation"],
            "owner_generation":initial["owner_generation"],"committed_sequence":sequence.to_string()});
    if let Some(authority) = authority {
        authority.decorate(&mut body);
    } else {
        mapped_invocation_authority::decorate(c, p, initial, &mut body, sequence)?;
    }
    Ok(body)
}

pub(super) fn into_terminal_output(
    c: &Connection,
    receipt: read_operation::ReadValue,
) -> Result<Value, Error> {
    let id = receipt["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    valid_intent(id)?;
    read_operation::step(c, id.len().checked_add(17).ok_or(Error("RESOURCE_LIMIT"))?)?;
    let key = format!("expansion-family:{id}");
    receipt.into_owned_releasing(c, &key)
}

pub(super) fn read(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    path: &str,
) -> Result<Option<read_operation::ReadValue>, Error> {
    read_with_history(c, p, initial, path, None)
}

pub(super) fn read_with_history(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    path: &str,
    history: Option<&workflows::ValidatedHistory>,
) -> Result<Option<read_operation::ReadValue>, Error> {
    if let Some(history) = history {
        history.check(
            c,
            p,
            initial["command"]["command_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
        )?;
    }
    let _cohort = expansion_publication::enter_initial_dependency(c, p, initial)?;
    let command = initial["task_commands"][path]
        .as_str()
        .ok_or(Error("WORKFLOW_SCOPE_MISMATCH"))?;
    read_operation::memo_prepared(c, &format!("expansion-family:{command}"), || {
        let mut statement = c.prepare("SELECT sequence FROM facts WHERE entity_id=?1 AND kind=?2 ORDER BY sequence LIMIT 2").map_err(db_error)?;
        let facts = statement
            .query_map(params![command, KIND], |row| row.get::<_, i64>(0))
            .map_err(db_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(db_error)?;
        let mut statement = c.prepare("SELECT valid_from,valid_to,tombstone,length(body),length(CAST(body_digest AS BLOB)) FROM read_projection_versions WHERE projection_name=?1 AND projection_version='1' AND entity_key=?2 ORDER BY valid_from LIMIT 2").map_err(db_error)?;
        let projections = statement
            .query_map(params![PROJECTION, command], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, Option<i64>>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(4)?,
                ))
            })
            .map_err(db_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(db_error)?;
        if facts.is_empty() && projections.is_empty() {
            return Ok(None);
        }
        require(c, p)?;
        if facts.len() != 1 || projections.len() != 1 {
            return Err(Error("CORRUPT_STORE"));
        }
        let sequence = facts[0];
        let (from, to, tombstone, length, digest_length) = projections[0];
        let last: i64 = c
            .query_row(
                "SELECT last_sequence FROM workspace_header WHERE singleton=1",
                [],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        if sequence > last
            || from != sequence
            || to.is_some()
            || tombstone != 0
            || length < 0
            || length as u64 > p.limits.bytes as u64
            || digest_length != 71
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let body = file_outputs::read_fact(c, p, sequence, KIND, command)?;
        let (bytes,digest):(Vec<u8>,String) = c.query_row("SELECT body,body_digest FROM read_projection_versions WHERE projection_name=?1 AND projection_version='1' AND entity_key=?2 AND valid_from=?3",params![PROJECTION,command,sequence],|row|Ok((row.get(0)?,row.get(1)?))).map_err(db_error)?;
        if identity::blob_digest(&bytes) != digest || canonical(&body, p)? != bytes {
            return Err(Error("CORRUPT_STORE"));
        }
        let binding = expansion_publication::template_binding(
            c,
            p,
            initial["command"]["command_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
            path,
        )?;
        let authority =
            workflow_recovery::PublicationAuthority::read(c, p, initial, &body, command, sequence)?;
        let expected = derive_with_history(
            c,
            p,
            initial,
            &binding,
            sequence,
            authority.as_ref(),
            history,
        )
        .map_err(|error| {
            if error == Error("WORKFLOW_INCOMPLETE") {
                Error("CORRUPT_STORE")
            } else {
                error
            }
        })?;
        if body != expected {
            return Err(Error("CORRUPT_STORE"));
        }
        // The SQL digest allocation is moved, not copied. Admit only the new
        // metadata/Arc allocation; all canonical validation above remains real.
        read_operation::step(
            c,
            std::mem::size_of::<FamilyEncoding>()
                .checked_add(2 * std::mem::size_of::<usize>())
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        let encoding = FamilyEncoding { digest };
        Ok(Some(read_operation::ReadValue::with_family_encoding(
            body,
            bytes.len(),
            encoding,
        )?))
    })
}

impl Store<'_> {
    pub fn expansion_control_joins_enabled(&self) -> Result<bool, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = (|| {
            self.artifact_owner()?;
            capability(
                &self.connection,
                self.profile,
                crate::storage_format::EXPANSION_CONTROL_JOIN,
            )
        })();
        operation.finish(&self.connection, result)
    }

    pub fn finish_workflow_expansion_family(
        &mut self,
        expected: &OwnerStamp,
        workflow: &str,
        path: &str,
    ) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.finish_workflow_expansion_family_inner(expected, workflow, path);
        operation.finish(&self.connection, result)
    }
    fn finish_workflow_expansion_family_inner(
        &mut self,
        expected: &OwnerStamp,
        workflow: &str,
        path: &str,
    ) -> Result<Value, Error> {
        self.artifact_owner()?;
        self._guard.verify(&self.root)?;
        if expected != &self.stamp || stamp(&self.connection)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        require(&self.connection, self.profile)?;
        let initial = workflows::initial(&self.connection, self.profile, workflow)?
            .ok_or(Error("WORKFLOW_NOT_FOUND"))?;
        let _cohort = expansion_publication::enter_cohort_workflow(
            &self.connection,
            self.profile,
            &self.root,
            &initial,
        )?;
        let profile_owner = read_operation::cohort_context(&self.connection)?
            .map(|context| context.profile_owner(&self.connection))
            .transpose()?;
        let profile = profile_owner.as_deref().unwrap_or(self.profile);
        if let Some(prior) = read(&self.connection, profile, &initial, path)? {
            return prior.into_owned(&self.connection);
        }
        mapped_invocation_authority::current(&self.connection, profile, &initial, &self.stamp)?;
        if workflows::outcome(&self.connection, profile, workflow)?.is_some() {
            return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
        }
        let binding =
            expansion_publication::template_binding(&self.connection, profile, workflow, path)?;
        let last: i64 = self
            .connection
            .query_row(
                "SELECT last_sequence FROM workspace_header WHERE singleton=1",
                [],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        let next = last.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        let body = derive(&self.connection, profile, &initial, &binding, next)?;
        read_operation::response(self.profile, &body)?;
        let bytes = write_canonical(&body, self.profile)?;
        // This standalone transaction is externally visible at the family cut.
        // Prepare its workspace view just like the other final-cut writers; a
        // later task/terminal publication must not be needed to make it readable.
        let mut workspace = state(&self.connection)?;
        workspace["last_sequence"] = next.to_string().into();
        read_operation::copy_value(&self.connection, self.profile, &workspace, 0)?;
        let workspace = identity::CanonicalValue::new(&workspace, write_limits(self.profile)?)?;
        read_operation::step(&self.connection, workspace.as_bytes().len())?;
        if bytes
            .len()
            .checked_mul(2)
            .and_then(|n| n.checked_add(workspace.as_bytes().len()))
            .ok_or(Error("RESOURCE_LIMIT"))?
            > self.profile.limit("transaction_batch_bytes")?
            || self.profile.limit("transaction_batch_events")? < 1
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let command = binding.member()?["command_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        admit_write(&self.root, &self.connection, self.profile)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if stamp(&tx)? != self.stamp
            || state(&tx)?["last_sequence"].as_str() != Some(last.to_string().as_str())
        {
            return Err(Error("STALE_OWNER"));
        }
        read_operation::commit_handoff(&tx)?;
        fact(&tx, next, &self.stamp, command, KIND, &body, self.profile)?;
        tx.execute(
            "INSERT INTO read_projection_versions VALUES(?1,'1',?2,?3,NULL,0,?4,?5)",
            params![
                PROJECTION,
                command,
                next,
                &bytes,
                identity::blob_digest(&bytes)
            ],
        )
        .map_err(db_error)?;
        tx.execute(
            "UPDATE workspace_header SET last_sequence=?1 WHERE singleton=1",
            [next],
        )
        .map_err(db_error)?;
        projection_prepared(&tx, "workspace", next, &workspace)?;
        tx.commit().map_err(db_error)?;
        Ok(body)
    }
}
