//! Immutable workflow-plan bindings. These are review records, never permits.
use super::*;

const KIND: &str = "WORKFLOW_PLAN_SAVED";
pub(super) const FIELDS: &[&str] = &[
    "intent_id",
    "request_digest",
    "command",
    "plan",
    "readiness_policy",
    "incarnation",
    "profile_id",
    "owner_generation",
    "committed_sequence",
];

pub(super) fn require(c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
    if !expansion_families::capability(c, p, crate::storage_format::SAVED_WORKFLOW_PLANS)? {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

pub(super) fn command_reserved(c: &Connection, id: &str) -> Result<bool, Error> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM facts WHERE kind='WORKFLOW_PLAN_SAVED' AND entity_id=?1)",
        [id],
        |r| r.get(0),
    )
    .map_err(db_error)
}

pub(super) fn read(
    c: &Connection,
    p: &OperationalProfile,
    workflow: &str,
    cut: i64,
) -> Result<Option<Value>, Error> {
    valid_intent(workflow)?;
    let mut query = c.prepare(
        "SELECT sequence FROM facts WHERE kind='WORKFLOW_PLAN_SAVED' AND entity_id=?1 AND sequence<=?2 ORDER BY sequence LIMIT 2",
    ).map_err(db_error)?;
    let mut rows = query.query(params![workflow, cut]).map_err(db_error)?;
    let Some(row) = rows.next().map_err(db_error)? else {
        return Ok(None);
    };
    let sequence: i64 = row.get(0).map_err(db_error)?;
    if rows.next().map_err(db_error)?.is_some() {
        return Err(Error("CORRUPT_STORE"));
    }
    let body = file_outputs::read_fact(c, p, sequence, KIND, workflow)?;
    require(c, p)?;
    exact_fields(body.as_object().ok_or(Error("CORRUPT_STORE"))?, FIELDS)?;
    flow_model::workflow::validate_request(&body["command"], p)?;
    flow_model::plan::validate(&body["plan"], p.limits)?;
    if body["command"]["arguments"]["saved_plan"] != "EXPLICIT_APPLY_V1"
        || body["readiness_policy"]["record_id"] != body["plan"]["payload"]["expires_policy_id"]
        || body["readiness_policy"]["record_id"]
            != identity::content_id("policy", &body["readiness_policy"]["payload"], p.limits)?
    {
        return Err(Error("CORRUPT_STORE"));
    }
    if body["command"]["command_id"] != workflow
        || body["plan"]["payload"]["request_id"] != workflow
        || body["plan"]["payload"]["workspace_id"] != body["command"]["workspace"]
        || body["plan"]["payload"]["incarnation"] != body["command"]["expected_incarnation"]
        || body["incarnation"] != body["command"]["expected_incarnation"]
        || body["profile_id"] != p.profile_id
        || body["committed_sequence"] != sequence.to_string()
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let save = body["intent_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
    valid_intent(save)?;
    let digest = identity::blob_digest(&canonical(&body["command"], p)?);
    let receipt = lookup(c, save, &digest, p)?.ok_or(Error("CORRUPT_STORE"))?;
    let matches: bool = c.query_row(
        "SELECT operation='save_workflow_plan' AND committed_sequence=?2 FROM intents WHERE intent_id=?1",
        params![save, sequence], |r| r.get(0),
    ).map_err(db_error)?;
    if !matches || receipt != body || body["request_digest"] != digest {
        return Err(Error("CORRUPT_STORE"));
    }
    let bytes = canonical(&body, p)?;
    let projection_matches: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM read_projection_versions WHERE projection_name='metadata' AND projection_version='1' AND entity_key=?1 AND valid_from=?2 AND body=?3 AND body_digest=?4 AND tombstone=0)",
        params![save, sequence, bytes, identity::blob_digest(&bytes)], |r| r.get(0),
    ).map_err(db_error)?;
    if !projection_matches {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(Some(body))
}

/// Called inside ordinary intention preparation, before any workflow writes.
/// Re-derivation is validation: a mismatch is refused, never substituted.
pub(super) fn match_prepared(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    plan: &Value,
    cut: i64,
) -> Result<(), Error> {
    let id = command["command_id"]
        .as_str()
        .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?;
    if let Some(saved) = read(c, p, id, cut)? {
        if saved["command"] != *command {
            return Err(Error("INTENT_COLLISION"));
        }
        if saved["plan"] != *plan {
            return Err(Error("STALE_PLAN"));
        }
    } else if command["arguments"].get("saved_plan").is_some() {
        return Err(Error("SAVED_PLAN_REQUIRED"));
    }
    Ok(())
}

impl Store<'_> {
    /// Return authenticated saved bytes without executing project code.
    pub fn saved_workflow_plan(&self, workflow: &str) -> Result<Option<Value>, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = read(
            &self.connection,
            self.profile,
            workflow,
            publication::cut(&self.connection)?,
        );
        operation.finish(&self.connection, result)
    }

    pub(super) fn commit_saved_workflow_plan(
        &mut self,
        save: &str,
        command: &Value,
        records: &Value,
        before: &Value,
    ) -> Result<Value, Error> {
        self.artifact_owner()?;
        require(&self.connection, self.profile)?;
        valid_intent(save)?;
        let id = command["command_id"]
            .as_str()
            .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?;
        if save == id {
            return Err(Error("INTENT_COLLISION"));
        }
        let digest = identity::blob_digest(&canonical(command, self.profile)?);
        let prior = before["last_sequence"]
            .as_str()
            .and_then(|n| n.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        if let Some(existing) = read(&self.connection, self.profile, id, prior)? {
            if existing["intent_id"] != save || existing["command"] != *command {
                return Err(Error("INTENT_COLLISION"));
            }
            return Ok(existing);
        }
        if lookup(&self.connection, save, &digest, self.profile)?.is_some() {
            return Err(Error("INTENT_COLLISION"));
        }
        workflows::check_namespace(&self.connection, save, None)?;
        workflows::check_namespace(&self.connection, id, None)?;
        let next = prior.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        let body = object!({"intent_id":save,"request_digest":digest,"command":command,"plan":records["plan"],"readiness_policy":records["readiness_policy"],
            "incarnation":self.stamp.incarnation,"profile_id":self.profile.profile_id,
            "owner_generation":self.stamp.generation.to_string(),"committed_sequence":next.to_string()});
        let mut after = before.clone();
        after["last_sequence"] = next.to_string().into();
        let batch = write_canonical(&body, self.profile)?
            .len()
            .checked_mul(3)
            .and_then(|n| n.checked_add(canonical(&after, self.profile).ok()?.len()))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if batch > self.profile.limit("transaction_batch_bytes")? {
            return Err(Error("RESOURCE_LIMIT"));
        }
        admit_write(&self.root, &self.connection, self.profile)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if stamp(&tx)? != self.stamp || state(&tx)? != *before {
            return Err(Error("STALE_PLAN"));
        }
        read_operation::commit_handoff(&tx)?;
        fact(&tx, next, &self.stamp, id, KIND, &body, self.profile)?;
        receipt(
            &tx,
            Intent {
                id: save,
                operation: "save_workflow_plan",
                request_digest: &digest,
            },
            &self.stamp.incarnation,
            next,
            &body,
            self.profile,
        )?;
        projection(&tx, save, next, &body, self.profile)?;
        projection(&tx, "workspace", next, &after, self.profile)?;
        tx.execute(
            "UPDATE workspace_header SET last_sequence=?1 WHERE singleton=1",
            [next],
        )
        .map_err(db_error)?;
        tx.commit().map_err(db_error)?;
        Ok(body)
    }
}

impl Snapshot<'_> {
    pub fn saved_workflow_plan(&self, workflow: &str) -> Result<Option<Value>, Error> {
        let operation = self.read_operation()?;
        let result = read(&self.connection, self.profile, workflow, self.cut);
        operation.finish(&self.connection, result)
    }
}

/// Owning typed visitor: retained plans hold their accepted baseline and any
/// whole-group reuse origin. No TTL or second mutable pin registry is involved.
pub(super) fn visit_roots(
    c: &Connection,
    p: &OperationalProfile,
    cut: i64,
    visit: &mut impl FnMut(retention::RetentionRoot) -> Result<(), Error>,
) -> Result<(), Error> {
    retention::visit_ids(
        c,
        p,
        "SELECT DISTINCT entity_id FROM facts WHERE kind='WORKFLOW_PLAN_SAVED' AND entity_id>=?1 AND sequence<=?2 ORDER BY entity_id LIMIT ?3",
        cut,
        |id| {
            let saved = read(c, p, id, cut)?.ok_or(Error("CORRUPT_STORE"))?;
            visit_plan_roots(c, &saved["plan"], visit)
        },
    )
}

pub(super) fn visit_plan_roots(
    c: &Connection,
    plan: &Value,
    visit: &mut impl FnMut(retention::RetentionRoot) -> Result<(), Error>,
) -> Result<(), Error> {
    let payload = &plan["payload"];
    let baseline = payload["baseline_acceptance_event"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    read_operation::step(c, baseline.len())?;
    visit(retention::RetentionRoot::Acceptance(baseline.to_owned()))?;
    for unit in payload["units"].as_array().ok_or(Error("CORRUPT_STORE"))? {
        read_operation::step(c, 1)?;
        if unit["action"] == "REUSE" {
            let origin = unit["reason_arguments"]["entries"]["origin_workflow_id"]["value"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            read_operation::step(c, origin.len())?;
            visit(retention::RetentionRoot::Workflow(origin.to_owned()))?;
        }
    }
    Ok(())
}
