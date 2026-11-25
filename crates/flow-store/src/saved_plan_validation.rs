//! Fresh native blueprint validation for an exact saved construction subject.
//! Recompilation is evidence, never a replacement for the reviewed Plan.
use super::*;

const KIND: &str = "SAVED_PLAN_VALIDATED";
#[cfg(test)]
#[path = "saved_plan_validation_tests.rs"]
mod tests;
pub(super) const FIELDS: &[&str] = &[
    "intent_id",
    "workflow_id",
    "construction_id",
    "validation_construction_id",
    "request_digest",
    "incarnation",
    "profile_id",
    "owner_generation",
    "committed_sequence",
];

fn same_subject(
    c: &Connection,
    p: &OperationalProfile,
    original: &Value,
    fresh: &Value,
) -> Result<(), Error> {
    let original_payload = &original["definition"]["payload"];
    let fresh_payload = &fresh["definition"]["payload"];
    // Both callers independently read native constructions first. Those readers
    // prove the complete captured blueprint subject, PASS, and the derived lock,
    // observation and required-validator references. Compare borrowed subjects;
    // do not copy a whole public Definition merely to rewrite its evidence IDs.
    equal(
        c,
        p,
        &original["bindings"]["policy_id"],
        &fresh["bindings"]["policy_id"],
        0,
    )?;
    equal(c, p, &original["command"], &fresh["command"], 0)?;
    equal_fields(
        c,
        p,
        &original_payload["blueprint_provenance"],
        &fresh_payload["blueprint_provenance"],
        &["approval_id"],
        0,
    )?;
    equal_fields(
        c,
        p,
        original_payload,
        fresh_payload,
        &[
            "blueprint_provenance",
            "construction_observation_ids",
            "tasks",
        ],
        0,
    )?;
    let old = original_payload["tasks"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?;
    let new = fresh_payload["tasks"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?;
    if old.len() != new.len() {
        return Err(Error("STALE_PLAN"));
    }
    for (old, new) in old.iter().zip(new) {
        // IDs here derive from the independently verified approval-dependent
        // observation. All code IDs, source IDs, configuration and inputs compare.
        equal_fields(c, p, old, new, &["required_validator_ids"], 0)?;
    }
    Ok(())
}

fn equal_fields(
    c: &Connection,
    p: &OperationalProfile,
    a: &Value,
    b: &Value,
    ignored: &[&str],
    depth: usize,
) -> Result<(), Error> {
    let a = a.as_object().ok_or(Error("CORRUPT_STORE"))?;
    let b = b.as_object().ok_or(Error("CORRUPT_STORE"))?;
    read_operation::step(c, 1)?;
    if depth > p.limits.depth {
        return Err(Error("RESOURCE_LIMIT"));
    }
    if a.len() != b.len() {
        return Err(Error("STALE_PLAN"));
    }
    for ((key, left), (other, right)) in a.iter().zip(b) {
        read_operation::step(
            c,
            key.len()
                .checked_add(other.len())
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        if key != other {
            return Err(Error("STALE_PLAN"));
        }
        if !ignored.contains(&key.as_str()) {
            equal(c, p, left, right, depth + 1)?;
        }
    }
    Ok(())
}

fn equal(
    c: &Connection,
    p: &OperationalProfile,
    a: &Value,
    b: &Value,
    depth: usize,
) -> Result<(), Error> {
    read_operation::step(c, 1)?;
    if depth > p.limits.depth {
        return Err(Error("RESOURCE_LIMIT"));
    }
    match (a, b) {
        (Value::Object(_), Value::Object(_)) => equal_fields(c, p, a, b, &[], depth),
        (Value::Array(a), Value::Array(b)) => {
            if a.len() != b.len() {
                return Err(Error("STALE_PLAN"));
            }
            for (a, b) in a.iter().zip(b) {
                equal(c, p, a, b, depth + 1)?;
            }
            Ok(())
        }
        (Value::String(a), Value::String(b)) => {
            read_operation::step(
                c,
                a.len()
                    .checked_add(b.len())
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            if a == b {
                Ok(())
            } else {
                Err(Error("STALE_PLAN"))
            }
        }
        _ if a == b => Ok(()),
        _ => Err(Error("STALE_PLAN")),
    }
}

pub(super) fn require_current(
    c: &Connection,
    p: &OperationalProfile,
    original: &Value,
    owner: &OwnerStamp,
) -> Result<(), Error> {
    let construction = original["intent_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let sequence: Option<i64> = c.query_row(
        "SELECT max(sequence) FROM facts WHERE kind='SAVED_PLAN_VALIDATED' AND entity_id=?1 AND incarnation=?2 AND owner_generation=?3",
        params![construction, owner.incarnation, owner.generation], |r| r.get(0),
    ).map_err(db_error)?;
    let sequence = sequence.ok_or(Error("STALE_BLUEPRINT_VALIDATION_AUTHORIZATION"))?;
    validate_at(c, p, original, owner, sequence)
}

fn validate_at(
    c: &Connection,
    p: &OperationalProfile,
    original: &Value,
    owner: &OwnerStamp,
    sequence: i64,
) -> Result<(), Error> {
    let construction = original["intent_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    saved_plans::require(c, p)?;
    let body = file_outputs::read_fact(c, p, sequence, KIND, construction)?;
    exact_fields(body.as_object().ok_or(Error("CORRUPT_STORE"))?, FIELDS)?;
    let workflow = body["workflow_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
    let saved = saved_plans::read(c, p, workflow, sequence)?.ok_or(Error("CORRUPT_STORE"))?;
    if saved["command"]["arguments"]["construction_id"] != construction
        || body["construction_id"] != construction
        || body["profile_id"] != p.profile_id
        || !exact_sequence(body.get("committed_sequence"), sequence)
        || body["incarnation"] != owner.incarnation
        || !exact_sequence(body.get("owner_generation"), owner.generation)
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let fresh_id = body["validation_construction_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let fresh = constructions::read(c, p, fresh_id)?.ok_or(Error("CORRUPT_STORE"))?;
    if fresh["committed_sequence"]
        .as_str()
        .and_then(|n| n.parse::<i64>().ok())
        .is_none_or(|n| n >= sequence)
    {
        return Err(Error("CORRUPT_STORE"));
    }
    blueprints::require_current(&fresh, owner, p)?;
    same_subject(c, p, original, &fresh)?;
    let request = object!({"workflow_id":workflow,"validation_construction_id":fresh_id});
    let digest = identity::blob_digest(&canonical(&request, p)?);
    let id = body["intent_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
    if body["request_digest"] != digest || lookup(c, id, &digest, p)? != Some(body.clone()) {
        return Err(Error("CORRUPT_STORE"));
    }
    let receipt_matches: bool = c.query_row(
        "SELECT operation='validate_saved_plan' AND committed_sequence=?2 AND incarnation=?3 FROM intents WHERE intent_id=?1",
        params![id, sequence, owner.incarnation], |r| r.get(0),
    ).map_err(db_error)?;
    if !receipt_matches {
        return Err(Error("CORRUPT_STORE"));
    }
    let bytes = canonical(&body, p)?;
    let matched: bool = c.query_row(
        "SELECT count(*)=1 AND coalesce(sum(projection_name='metadata' AND projection_version='1' AND valid_from=?2 AND valid_to IS NULL AND body=?3 AND body_digest=?4 AND tombstone=0),0)=1 FROM read_projection_versions WHERE entity_key=?1",
        params![id, sequence, bytes, identity::blob_digest(&bytes)], |r| r.get(0),
    ).map_err(db_error)?;
    if !matched {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

/// Authenticate every historical validation witness independently. Its original
/// owner is testimony, not a current authorization for an inactive restore.
pub(super) fn verify_backup(c: &Connection, p: &OperationalProfile, cut: i64) -> Result<(), Error> {
    let sql = format!(
        "SELECT sequence FROM facts WHERE kind='SAVED_PLAN_VALIDATED' \
        UNION SELECT committed_sequence FROM intents WHERE operation='validate_saved_plan' \
        UNION SELECT valid_from FROM read_projection_versions WHERE CASE WHEN length(body)<={limit} \
        THEN CASE WHEN json_valid(CAST(body AS TEXT)) THEN \
        json_type(CAST(body AS TEXT),'$.validation_construction_id') IS NOT NULL \
        ELSE projection_name='metadata' END ELSE projection_name='metadata' END ORDER BY 1",
        limit = p.limits.bytes
    );
    let mut query = c.prepare(&sql).map_err(db_error)?;
    let mut rows = query.query([]).map_err(db_error)?;
    let mut count = 0usize;
    let current = stamp(c)?;
    while let Some(row) = rows.next().map_err(db_error)? {
        read_operation::step(c, 1)?;
        count = count.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        if count > p.query_rows {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let sequence: i64 = row.get(0).map_err(db_error)?;
        if !(1..=cut).contains(&sequence) {
            return Err(Error("CORRUPT_STORE"));
        }
        let entity: String = c
            .query_row(
                "SELECT entity_id FROM facts WHERE sequence=?1 AND kind='SAVED_PLAN_VALIDATED'",
                [sequence],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        if entity.len() > 256 {
            return Err(Error("CORRUPT_STORE"));
        }
        let body = file_outputs::read_fact(c, p, sequence, KIND, &entity)?;
        let generation = body["owner_generation"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .filter(|n| *n > 0 && *n <= current.generation)
            .ok_or(Error("CORRUPT_STORE"))?;
        let owner = OwnerStamp {
            incarnation: current.incarnation.clone(),
            generation,
        };
        let original = constructions::read(c, p, &entity)?.ok_or(Error("CORRUPT_STORE"))?;
        validate_at(c, p, &original, &owner, sequence).map_err(|error| match error {
            // This is persisted native history, not a caller resubmitting a
            // different request. A stored receipt/request disagreement is
            // corruption; keep the public writer's collision meaning unchanged.
            Error(
                "INTENT_COLLISION" | "STALE_PLAN" | "STALE_BLUEPRINT_VALIDATION_AUTHORIZATION",
            ) => Error("CORRUPT_STORE"),
            other => other,
        })?;
        // Every physical receipt/projection in this lane must belong to this
        // exact fact, not borrow a neighbor's validated sequence.
        let extra: bool = c.query_row(&format!("SELECT EXISTS(SELECT 1 FROM intents WHERE operation='validate_saved_plan' AND committed_sequence=?1 AND intent_id!=?2) OR EXISTS(SELECT 1 FROM read_projection_versions WHERE valid_from=?1 AND CASE WHEN length(body)<={limit} THEN CASE WHEN json_valid(CAST(body AS TEXT)) THEN json_type(CAST(body AS TEXT),'$.validation_construction_id') IS NOT NULL ELSE projection_name='metadata' END ELSE projection_name='metadata' END AND entity_key!=?2)", limit=p.limits.bytes),
            params![sequence, body["intent_id"].as_str()], |r| r.get(0)).map_err(db_error)?;
        if extra {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    Ok(())
}

impl Store<'_> {
    /// Exact retained input for a new explicitly trusted compile invocation.
    /// The ordinary SOURCE writer will independently capture/register/authorize it.
    pub fn saved_plan_validation_source(
        &self,
        workflow: &str,
        source_intent: &str,
    ) -> Result<(Value, flow_model::source::CapturedSource), Error> {
        let operation = read_operation::Operation::begin_at_root(
            &self.connection,
            self.profile,
            &self.root,
            self.owner_started,
        )?;
        let result = (|| {
            self.artifact_owner()?;
            valid_intent(source_intent)?;
            let cut = publication::cut(&self.connection)?;
            let saved = saved_plans::read(&self.connection, self.profile, workflow, cut)?
                .ok_or(Error("SAVED_PLAN_NOT_FOUND"))?;
            if saved["plan"]["payload"]["baseline_acceptance_event"]
                != state(&self.connection)?["head_acceptance"]
            {
                return Err(Error("STALE_PLAN"));
            }
            retention::validate_saved_plan_roots(
                &operation,
                &self.connection,
                self.profile,
                cut,
                &saved["plan"],
            )?;
            let cid = saved["command"]["arguments"]["construction_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            let original = constructions::read(&self.connection, self.profile, cid)?
                .ok_or(Error("CORRUPT_STORE"))?;
            let source = context_records::read(
                &self.connection,
                self.profile,
                &self.stamp,
                cut,
                original["bindings"]["source_id"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
                context_records::Kind::SourceSnapshot,
            )?;
            let captured = source_capture::read_bytes(
                &self.root,
                source.into_owned(&self.connection)?,
                self.profile,
                source_capture_budget(self.profile)?,
            )?;
            let command = object!({"schema_version":1,"command_id":source_intent,
                "workspace":saved["command"]["workspace"],"operation":"compile_source",
                "arguments":original["command"]["arguments"],"profile_id":self.profile.profile_id,
                "trust_grants":[],"expected_incarnation":self.stamp.incarnation});
            canonical(&command, self.profile)?;
            Ok((command, captured))
        })();
        operation.finish(&self.connection, result)
    }

    /// Record only a real current-owner construction, independently verified
    /// against the entire original captured subject. Caller JSON is not proof.
    pub fn validate_saved_plan_with_construction(
        &mut self,
        intent: &str,
        workflow: &str,
        fresh_id: &str,
    ) -> Result<Value, Error> {
        let operation =
            read_operation::Operation::begin(&self.connection, self.profile, self.owner_started)?;
        let result = (|| {
            self.artifact_owner()?;
            saved_plans::require(&self.connection, self.profile)?;
            valid_intent(intent)?;
            valid_intent(fresh_id)?;
            let before = state(&self.connection)?;
            let cut = publication::cut(&self.connection)?;
            let saved = saved_plans::read(&self.connection, self.profile, workflow, cut)?
                .ok_or(Error("SAVED_PLAN_NOT_FOUND"))?;
            if saved["plan"]["payload"]["baseline_acceptance_event"] != before["head_acceptance"] {
                return Err(Error("STALE_PLAN"));
            }
            let cid = saved["command"]["arguments"]["construction_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            let original = constructions::read(&self.connection, self.profile, cid)?
                .ok_or(Error("CORRUPT_STORE"))?;
            let fresh = constructions::read(&self.connection, self.profile, fresh_id)?
                .ok_or(Error("CONSTRUCTION_NOT_FOUND"))?;
            blueprints::require_current(&fresh, &self.stamp, self.profile)?;
            same_subject(&self.connection, self.profile, &original, &fresh)?;
            let request = object!({"workflow_id":workflow,"validation_construction_id":fresh_id});
            let digest = identity::blob_digest(&canonical(&request, self.profile)?);
            if let Some(prior) = lookup(&self.connection, intent, &digest, self.profile)? {
                return Ok(prior);
            }
            let next = cut.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
            let body = object!({"intent_id":intent,"workflow_id":workflow,"construction_id":cid,
                "validation_construction_id":fresh_id,"request_digest":digest,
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
            if stamp(&tx)? != self.stamp || state(&tx)? != before {
                return Err(Error("STALE_PLAN"));
            }
            read_operation::commit_handoff(&tx)?;
            fact(&tx, next, &self.stamp, cid, KIND, &body, self.profile)?;
            receipt(
                &tx,
                Intent {
                    id: intent,
                    operation: "validate_saved_plan",
                    request_digest: &digest,
                },
                &self.stamp.incarnation,
                next,
                &body,
                self.profile,
            )?;
            projection(&tx, intent, next, &body, self.profile)?;
            projection(&tx, "workspace", next, &after, self.profile)?;
            tx.execute(
                "UPDATE workspace_header SET last_sequence=?1 WHERE singleton=1",
                [next],
            )
            .map_err(db_error)?;
            tx.commit().map_err(db_error)?;
            Ok(body)
        })();
        operation.finish(&self.connection, result)
    }
}
