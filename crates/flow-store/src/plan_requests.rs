//! Immutable operator planning scope; never task execution authority.
use super::*;
use flow_model::plan_request;

#[cfg(test)]
thread_local! {
    static OWNED_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(super) struct BoundRequest {
    pub body: Value,
    pub digest: String,
    pub sequence: i64,
}

#[cfg(test)]
pub(super) fn observation_memory_control(store: &mut Store<'_>) {
    let p = store.profile;
    let owner = store.stamp();
    let id = event_id("command").unwrap();
    // A native planning request only names context; it grants no existence,
    // execution or acceptance authority for the named content identifiers.
    let reference = |domain| identity::content_id(domain, &object!({}), p.limits).unwrap();
    let request = object!({"schema_version":1,"command_id":id,
        "workspace":state(&store.connection).unwrap()["workspace_id"],
        "operation":"plan","arguments":{"definition_id":reference("definition"),
        "source_map_id":reference("source_map"),"environment_id":reference("environment"),
        "selected_units":[]},"profile_id":p.profile_id,"trust_grants":[],
        "expected_incarnation":owner.incarnation});
    store.register_plan_request(&owner, &request).unwrap();
    let before = task_proposals::controls::image(&store.connection);
    let operation =
        read_operation::Operation::begin(&store.connection, p, std::time::Instant::now()).unwrap();
    let mut budget = read_operation::observation_budget(&store.connection, p).unwrap();
    budget
        .memory(read_operation::observation_memory_remaining(
            &store.connection,
        ))
        .unwrap();
    OWNED_READS.set(0);
    let result = read(
        &store.connection,
        p,
        &owner,
        publication::cut(&store.connection).unwrap(),
        &id,
    );
    assert_eq!(result.err().unwrap().0, "RESOURCE_LIMIT");
    assert_eq!(
        OWNED_READS.get(),
        0,
        "request bytes grew before memory admission"
    );
    assert_eq!(
        operation.finish(&store.connection, Ok(())).unwrap_err().0,
        "RESOURCE_LIMIT"
    );
    assert_eq!(task_proposals::controls::image(&store.connection), before);
    let operation =
        read_operation::Operation::begin(&store.connection, p, std::time::Instant::now()).unwrap();
    let _budget = read_operation::observation_budget(&store.connection, p).unwrap();
    let original = read(
        &store.connection,
        p,
        &owner,
        publication::cut(&store.connection).unwrap(),
        &id,
    )
    .unwrap()
    .unwrap();
    assert_eq!(original.body, request);
    operation.finish(&store.connection, Ok(())).unwrap();
}

pub(super) fn read(
    connection: &Connection,
    profile: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    id: &str,
) -> Result<Option<BoundRequest>, Error> {
    valid_intent(id)?;
    let fact_at_cut: Option<i64> = connection.query_row("SELECT sequence FROM facts WHERE entity_id=?1 AND kind='PLAN_REQUEST_BOUND' AND sequence<=?2 ORDER BY sequence DESC LIMIT 1",params![id,cut],|r|r.get(0)).optional().map_err(db_error)?;
    let sizes: Option<(i64,i64,i64)> = connection.query_row("SELECT length(body),length(CAST(body_digest AS BLOB)),committed_sequence FROM plan_requests WHERE command_id=?1",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional().map_err(db_error)?;
    let Some((length, digest_length, sequence)) = sizes else {
        if fact_at_cut.is_some() {
            return Err(Error("CORRUPT_STORE"));
        }
        return Ok(None);
    };
    if sequence > cut {
        if fact_at_cut.is_some() {
            return Err(Error("CORRUPT_STORE"));
        }
        return Ok(None);
    }
    if fact_at_cut != Some(sequence) {
        return Err(Error("CORRUPT_STORE"));
    }
    let cap = profile.limits.bytes;
    if length < 0 || length as u64 > cap as u64 || !(1..=256).contains(&digest_length) {
        return Err(Error("RESOURCE_LIMIT"));
    }
    read_operation::native_owned_memory(
        connection,
        (length as usize)
            .checked_mul(128)
            .and_then(|n| n.checked_add(4096))
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    #[cfg(test)]
    OWNED_READS.set(OWNED_READS.get() + 1);
    let (bytes, digest): (Vec<u8>, String) = connection
        .query_row(
            "SELECT body,body_digest FROM plan_requests WHERE command_id=?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(db_error)?;
    if identity::blob_digest(&bytes) != digest {
        return Err(Error("CORRUPT_STORE"));
    }
    let body = json::parse(&bytes, profile.limits).map_err(|_| Error("CORRUPT_STORE"))?;
    plan_request::validate(&body, profile.limits).map_err(|_| Error("CORRUPT_STORE"))?;
    if canonical(&body, profile)? != bytes
        || body["command_id"] != id
        || body["expected_incarnation"] != owner.incarnation
        || body["profile_id"] != profile.profile_id
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let (fact_length,scalar_length): (i64,i64) = connection.query_row("SELECT length(canonical_body),max(length(CAST(body_digest AS BLOB)),length(CAST(incarnation AS BLOB))) FROM facts WHERE sequence=?1",[sequence],|r|Ok((r.get(0)?,r.get(1)?))).map_err(db_error)?;
    if fact_length < 0 || fact_length as u64 > cap as u64 || scalar_length > 256 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    read_operation::native_owned_memory(
        connection,
        (fact_length as usize)
            .checked_mul(128)
            .and_then(|n| n.checked_add(4096))
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    let (fact_bytes,fact_digest): (Vec<u8>,String) = connection.query_row("SELECT canonical_body,body_digest FROM facts WHERE sequence=?1 AND entity_id=?2 AND kind='PLAN_REQUEST_BOUND' AND incarnation=?3 AND owner_generation BETWEEN 1 AND ?4",
        params![sequence,id,owner.incarnation,owner.generation],|r|Ok((r.get(0)?,r.get(1)?))).map_err(db_error)?;
    if identity::blob_digest(&fact_bytes) != fact_digest {
        return Err(Error("CORRUPT_STORE"));
    }
    let matches: bool = connection.query_row("SELECT operation='register_plan_request' AND committed_sequence=?2 FROM intents WHERE intent_id=?1",params![id,sequence],|r|r.get(0)).map_err(db_error)?;
    if !matches {
        return Err(Error("CORRUPT_STORE"));
    }
    let receipt = lookup(connection, id, &digest, profile)?.ok_or(Error("CORRUPT_STORE"))?;
    if canonical(&receipt, profile)? != fact_bytes
        || receipt["request_id"] != id
        || receipt["request_digest"] != digest
    {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(Some(BoundRequest {
        body,
        digest,
        sequence,
    }))
}

impl Store<'_> {
    pub fn register_plan_request(
        &mut self,
        expected: &OwnerStamp,
        request: &Value,
    ) -> Result<Value, Error> {
        self._owner.verify(&self.root)?;
        if expected != &self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        plan_request::validate(request, self.profile.limits)?;
        let id = request["command_id"]
            .as_str()
            .ok_or(Error("INVALID_COMMAND_INTENT"))?;
        let bytes = canonical(request, self.profile)?;
        let digest = identity::blob_digest(&bytes);
        admit_write(&self.root, &self.connection, self.profile)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if stamp(&tx)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let mut current = state(&tx)?;
        if request["workspace"] != current["workspace_id"]
            || request["expected_incarnation"] != current["incarnation"]
            || request["profile_id"] != current["profile_id"]
        {
            return Err(Error("PLAN_REQUEST_CONTEXT_MISMATCH"));
        }
        let prior = current["last_sequence"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        let existing = read(&tx, self.profile, &self.stamp, prior, id)?;
        if existing
            .as_ref()
            .is_some_and(|existing| existing.body != *request)
        {
            return Err(Error("INTENT_COLLISION"));
        }
        if let Some(receipt) = lookup(&tx, id, &digest, self.profile)? {
            if existing.is_none() || receipt["request_id"] != id {
                return Err(Error("CORRUPT_STORE"));
            }
            return Ok(receipt);
        }
        if existing.is_some() {
            return Err(Error("CORRUPT_STORE"));
        }
        let bytes = write_canonical(request, self.profile)?;
        let next = prior.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        let result = object!({"intent_id":id,"request_id":id,"request_digest":digest,"incarnation":self.stamp.incarnation,
            "owner_generation":self.stamp.generation.to_string(),"committed_sequence":next.to_string()});
        current["last_sequence"] = next.to_string().into();
        let budget = bytes
            .len()
            .checked_mul(2)
            .and_then(|n| {
                n.checked_add(
                    canonical(&result, self.profile)
                        .ok()?
                        .len()
                        .checked_mul(2)?,
                )
            })
            .and_then(|n| n.checked_add(canonical(&current, self.profile).ok()?.len()))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if budget > self.profile.limit("transaction_batch_bytes")? {
            return Err(Error("RESOURCE_LIMIT"));
        }
        fact(
            &tx,
            next,
            &self.stamp,
            id,
            "PLAN_REQUEST_BOUND",
            &result,
            self.profile,
        )?;
        receipt(
            &tx,
            Intent {
                id,
                operation: "register_plan_request",
                request_digest: &digest,
            },
            &self.stamp.incarnation,
            next,
            &result,
            self.profile,
        )?;
        tx.execute(
            "INSERT INTO plan_requests VALUES(?1,?2,?3,?4)",
            params![id, bytes, digest, next],
        )
        .map_err(db_error)?;
        tx.execute(
            "UPDATE workspace_header SET last_sequence=?1 WHERE singleton=1",
            [next],
        )
        .map_err(db_error)?;
        projection(&tx, id, next, request, self.profile)?;
        projection(&tx, "workspace", next, &current, self.profile)?;
        tx.commit().map_err(db_error)?;
        self.root.validate_database_files()?;
        Ok(result)
    }
}
