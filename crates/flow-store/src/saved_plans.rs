//! Immutable workflow-plan bindings. These are review records, never permits.
use super::*;

const KIND: &str = "WORKFLOW_PLAN_SAVED";
#[cfg(test)]
#[path = "saved_namespace_tests.rs"]
mod namespace_tests;
#[cfg(test)]
#[path = "saved_plan_integrity_tests.rs"]
mod tests;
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

// Each lane is independently discoverable. CASE bounds SQLite JSON inspection
// before parsing; malformed/oversized save receipts or metadata produce an
// invalid witness, never an empty inventory. Every extraction is guarded even
// if SQLite pushes a consumer's workflow predicate into a UNION lane.
// No new operation or allowance is started here.
fn witnesses(p: &OperationalProfile, at_cut: bool) -> String {
    let fact_cut = if at_cut { " AND sequence<=?2" } else { "" };
    let receipt_cut = if at_cut {
        " AND committed_sequence<=?2"
    } else {
        ""
    };
    let projection_cut = if at_cut { "valid_from<=?2 AND " } else { "" };
    format!(
        "SELECT 0 AS lane,entity_id AS key,entity_id AS workflow,sequence FROM facts \
         WHERE kind='WORKFLOW_PLAN_SAVED'{fact_cut} \
         UNION ALL SELECT 1,intent_id,CASE WHEN length(receipt_body)<={limit} \
         THEN CASE WHEN json_valid(CAST(receipt_body AS TEXT)) THEN \
         coalesce(json_extract(CAST(receipt_body AS TEXT),'$.command.command_id'),'!') ELSE '!' END ELSE '!' END,committed_sequence \
         FROM intents WHERE operation='save_workflow_plan'{receipt_cut} \
         UNION ALL SELECT 2,entity_key,CASE WHEN length(body)<={limit} THEN \
         CASE WHEN json_valid(CAST(body AS TEXT)) THEN coalesce(json_extract(CAST(body AS TEXT),'$.command.command_id'),'!') ELSE '!' END ELSE '!' END,valid_from \
         FROM read_projection_versions WHERE {projection_cut}CASE \
         WHEN length(body)<={limit} THEN CASE WHEN json_valid(CAST(body AS TEXT)) THEN \
         json_extract(CAST(body AS TEXT),'$.readiness_policy.payload.kind')='SAVED_WORKFLOW_READINESS_V1' \
         ELSE projection_name='metadata' END ELSE projection_name='metadata' END",
        limit = p.limits.bytes,
    )
}

/// Opening coherence, not reservation or execution authority. Default stores
/// cannot legitimately contain any physical saved witness, even beyond the
/// header's cut. All three lanes share the caller's one metered operation.
pub(super) fn require_default_absence(
    c: &Connection,
    p: &OperationalProfile,
    contracts: &Value,
) -> Result<(), Error> {
    if contracts["required_contracts"].get(crate::storage_format::SAVED_WORKFLOW_PLANS)
        == Some(&object!(1))
    {
        return Ok(());
    }
    let present: bool = c
        .query_row(
            &format!("SELECT EXISTS(SELECT 1 FROM ({}))", witnesses(p, false)),
            [],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    if present {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

pub(super) fn command_reserved(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
) -> Result<bool, Error> {
    valid_intent(id)?;
    // Initialization reserves its first receipt before the singleton exists.
    // That genuinely empty cut has no saved-plan authority to consume.
    let cut = c
        .query_row(
            "SELECT coalesce((SELECT last_sequence FROM workspace_header WHERE singleton=1),0)",
            [],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    if cut == 0 {
        return Ok(false);
    }
    // Every native connection admission authenticates the header/genesis AND
    // physical default-witness absence before exposing a writer or acquiring a
    // generation. The held native owner excludes other writers; public append
    // APIs have closed native grammars and saving requires the capability. Thus
    // ordinary writes preserve that absence, without an authority cache/token.
    // Raw test connections or fault injection after admission are not this
    // precondition. Explicit lookup and root inventory never skip witnesses.
    if !expansion_families::capability(c, p, crate::storage_format::SAVED_WORKFLOW_PLANS)? {
        return Ok(false);
    }
    Ok(read(c, p, id, cut)?.is_some())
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
        let present: bool = c
            .query_row(
                &format!(
                    "SELECT EXISTS(SELECT 1 FROM ({}) WHERE workflow=?1 OR workflow='!')",
                    witnesses(p, true)
                ),
                params![workflow, cut],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        if present {
            return Err(Error("CORRUPT_STORE"));
        }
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
        || !exact_sequence(body.get("committed_sequence"), sequence)
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let save = body["intent_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
    valid_intent(save)?;
    let digest = identity::blob_digest(&canonical(&body["command"], p)?);
    if body["request_digest"] != digest {
        return Err(Error("CORRUPT_STORE"));
    }
    let readiness = object!({"kind":"SAVED_WORKFLOW_READINESS_V1",
        "request_digest":digest,"workspace_id":body["command"]["workspace"],
        "incarnation":body["incarnation"],"profile_id":p.profile_id,
        "baseline_acceptance_event":body["plan"]["payload"]["baseline_acceptance_event"],
        "execution_authority":"FRESH_NATIVE_ADMISSION_REQUIRED"});
    let expected = object!({"schema_version":1,"record_type":"policy",
        "record_id":identity::content_id("policy", &readiness, p.limits)?,"payload":readiness});
    if body["readiness_policy"] != expected {
        return Err(Error("CORRUPT_STORE"));
    }
    let bytes = canonical(&body, p)?;
    // Equality with the authenticated canonical fact proves the complete receipt
    // body without allocating a second owned Definition/Plan. Row identity and
    // incarnation are independent obligations, not inferred from that equality.
    read_operation::step(
        c,
        bytes.len().checked_mul(2).ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    let receipt_matches: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM intents WHERE intent_id=?1 AND operation='save_workflow_plan' AND committed_sequence=?2 AND incarnation=?3 AND request_digest=?4 AND receipt_body=?5 AND receipt_digest=?6)",
        params![save, sequence, body["incarnation"].as_str(), digest, bytes, identity::blob_digest(&bytes)], |r| r.get(0),
    ).map_err(db_error)?;
    let projection_matches: bool = c.query_row(
        "SELECT count(*)=1 AND coalesce(sum(projection_name='metadata' AND projection_version='1' AND valid_from=?2 AND valid_to IS NULL AND body=?3 AND body_digest=?4 AND tombstone=0),0)=1 FROM read_projection_versions WHERE entity_key=?1",
        params![save, sequence, bytes, identity::blob_digest(&bytes)], |r| r.get(0),
    ).map_err(db_error)?;
    if !receipt_matches || !projection_matches {
        return Err(Error("CORRUPT_STORE"));
    }
    let mut query = c
        .prepare(&format!(
            "SELECT lane,key,sequence FROM ({}) WHERE workflow=?1 OR workflow='!' LIMIT 4",
            witnesses(p, true)
        ))
        .map_err(db_error)?;
    let mut rows = query.query(params![workflow, cut]).map_err(db_error)?;
    let mut lanes = [false; 3];
    while let Some(row) = rows.next().map_err(db_error)? {
        read_operation::step(c, 1)?;
        let lane = usize::try_from(row.get::<_, i64>(0).map_err(db_error)?)
            .map_err(|_| Error("CORRUPT_STORE"))?;
        let key = row.get_ref(1).map_err(db_error)?;
        let key = key.as_str().map_err(|_| Error("CORRUPT_STORE"))?;
        if lane >= lanes.len()
            || lanes[lane]
            || key.len() > 256
            || key != if lane == 0 { workflow } else { save }
            || row.get::<_, i64>(2).map_err(db_error)? != sequence
        {
            return Err(Error("CORRUPT_STORE"));
        }
        lanes[lane] = true;
    }
    if lanes != [true; 3] {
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
        workflows::check_namespace(&self.connection, self.profile, save, None)?;
        workflows::check_namespace(&self.connection, self.profile, id, None)?;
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

/// Historical authentication only. No owner acquisition, validator execution or
/// readiness renewal occurs when copying or opening an inactive saved plan.
pub(super) fn verify_backup(
    s: &Snapshot<'_>,
    operation: &read_operation::Operation,
) -> Result<(), Error> {
    let c = &s.connection;
    let p = s.profile;
    retention::visit_ids(
        c,
        p,
        &format!(
            "SELECT DISTINCT workflow FROM ({}) WHERE workflow>=?1 ORDER BY workflow LIMIT ?3",
            witnesses(p, true)
        ),
        s.cut,
        |id| {
            valid_intent(id).map_err(|_| Error("CORRUPT_STORE"))?;
            let saved = read(c, p, id, s.cut)?.ok_or(Error("CORRUPT_STORE"))?;
            let cid = saved["command"]["arguments"]["construction_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            let original = constructions::read(c, p, cid)?.ok_or(Error("CORRUPT_STORE"))?;
            let birth = saved["committed_sequence"]
                .as_str()
                .and_then(|s| s.parse::<i64>().ok())
                .ok_or(Error("CORRUPT_STORE"))?;
            let construction_birth = original["committed_sequence"]
                .as_str()
                .and_then(|s| s.parse::<i64>().ok())
                .ok_or(Error("CORRUPT_STORE"))?;
            if original["state"] != "COMMITTED"
                || construction_birth >= birth
                || original["request_digest"]
                    != saved["command"]["arguments"]["construction_request_digest"]
                || original["incarnation"] != saved["incarnation"]
            {
                return Err(Error("CORRUPT_STORE"));
            }
            // Reconstruct with the existing planner at the ORIGINAL save cut,
            // not today's head/reuse origin or an inactive container identity.
            // Backup's closed scope already excludes partition/family records.
            let prior = birth.checked_sub(1).ok_or(Error("CORRUPT_STORE"))?;
            // The collector has authenticated the accepted history. Select its
            // original-cut event, not a newer equal-content head supplied by a
            // coherently altered saved body. Event identity must survive ABA.
            let baseline: String = c.query_row(
                "SELECT event_id FROM accepted_events WHERE committed_sequence<=?1 ORDER BY committed_sequence DESC LIMIT 1",
                [prior], |row| row.get(0),
            ).map_err(db_error)?;
            if saved["plan"]["payload"]["baseline_acceptance_event"] != baseline {
                return Err(Error("CORRUPT_STORE"));
            }
            let decision = workflow_reuse::decide(c, p, &saved["command"], &original, prior)?;
            let origin_id = decision
                .as_ref()
                .filter(|value| value["action"] == "REUSE")
                .map(|value| {
                    value["origin_workflow_id"]
                        .as_str()
                        .ok_or(Error("CORRUPT_STORE"))
                })
                .transpose()?;
            let origin = origin_id
                .map(|id| workflow_reuse::origin_proof(c, p, id, prior))
                .transpose()?;
            let records = flow_model::workflow::records_with_resolution(
                &saved["command"],
                &original,
                saved["plan"]["payload"]["baseline_acceptance_event"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
                "run:r128:00000000000000000000000000000000",
                saved["owner_generation"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
                p,
                &mut |amount| read_operation::step(c, amount),
                &mut |unit, charge| {
                    if let Some(origin) = &origin {
                        return flow_core::reuse::resolve_planned_unit(
                            unit,
                            origin_id.ok_or(Error("CORRUPT_STORE"))?,
                            origin,
                            charge,
                        );
                    }
                    Ok(flow_model::workflow::UnitResolution::execute())
                },
            )?;
            if records["plan"] != saved["plan"]
                || records["readiness_policy"] != saved["readiness_policy"]
            {
                return Err(Error("CORRUPT_STORE"));
            }
            retention::validate_saved_plan_roots(operation, c, p, s.cut, &saved["plan"])
        },
    )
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
        &format!(
            "SELECT DISTINCT workflow FROM ({}) WHERE workflow>=?1 ORDER BY workflow LIMIT ?3",
            witnesses(p, true)
        ),
        cut,
        |id| {
            valid_intent(id).map_err(|_| Error("CORRUPT_STORE"))?;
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
    // The existing byte visit covers this one raw String copy; admit its owned
    // envelope separately, without charging a second JSON-presentation copy.
    read_operation::native_owned_memory(c, baseline.len() * 4 + 256)?;
    visit(retention::RetentionRoot::Acceptance(baseline.to_owned()))?;
    for unit in payload["units"].as_array().ok_or(Error("CORRUPT_STORE"))? {
        read_operation::step(c, 1)?;
        if unit["action"] == "REUSE" {
            let origin = unit["reason_arguments"]["entries"]["origin_workflow_id"]["value"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            read_operation::step(c, origin.len())?;
            read_operation::native_owned_memory(c, origin.len() * 4 + 256)?;
            visit(retention::RetentionRoot::Workflow(origin.to_owned()))?;
        }
    }
    Ok(())
}
