//! Explicit native admission; no external dispatch or recovery resolution.
use super::*;
use flow_model::{
    identity::blob_digest,
    protected_admission::{
        ApplicationBinding, InputVersionKind, MAX_APPLICATIONS, ProtectedAdmission,
    },
};

// Keep identical to the shared ApplicationBinding::digest added at integration.
fn application_digest(binding: &ApplicationBinding) -> String {
    let kind = match binding.input.kind() {
        InputVersionKind::AcceptedBatch => "batch",
        InputVersionKind::Materialization => "materialization",
    };
    blob_digest(
        format!(
            "rustflow/protected-application/v1\0{}\0{}\0{}\0{kind}\0{}",
            binding.namespace.as_str(),
            binding.consumer.as_str(),
            binding.processing_generation,
            binding.input.id().as_str()
        )
        .as_bytes(),
    )
}

fn binding(admission: &ProtectedAdmission) -> Result<String, Error> {
    let mut applications: Vec<_> = admission
        .applications()
        .iter()
        .map(application_digest)
        .collect();
    applications.sort_unstable();
    serde_json::to_string(&(admission.operation().operation.as_str(), applications))
        .map_err(|_| Error::Invariant)
}

fn keys(raw: &str) -> Result<(String, Vec<String>), Error> {
    let (operation, applications): (String, Vec<String>) =
        serde_json::from_str(raw).map_err(|_| Error::Invariant)?;
    if !valid_key(&operation)
        || applications.len() > MAX_APPLICATIONS
        || !applications.iter().all(|key| valid_digest(key))
        || applications.windows(2).any(|p| p[0] >= p[1])
    {
        return Err(Error::Invariant);
    }
    Ok((operation, applications))
}

pub(super) fn read_binding(
    tx: &mut Transaction<'_>,
    id: &InvocationId,
) -> Result<Option<String>, Error> {
    Ok(tx.query_one(
        "SELECT protected_binding FROM flow_native_v1.invocation WHERE (run,revision,task) = ($1,$2,$3)",
        &params(id),
    )?.try_get(0)?)
}

fn reserve_keys(
    tx: &mut Transaction<'_>,
    id: &InvocationId,
    epoch: i64,
    operation: &str,
    applications: &[String],
) -> Result<bool, Error> {
    let [run, rev, task] = params(id);
    // Claims on disjoint writes can still overlap application keys. Use the
    // unique index to arbitrate, taking keys in one fixed order across claims.
    // If any key already exists, discard every new key before returning None.
    let mut keys = tx.savepoint("protected_keys")?;
    let inserted = keys.execute(
        "INSERT INTO flow_native_v1.protected_key (kind,key,run,revision,task,epoch)
         SELECT kind,key,$1,$2,$3,$4 FROM (
             SELECT 'operation' AS kind, $5::text AS key
             UNION ALL SELECT 'application', unnest($6::text[])
         ) k ORDER BY kind COLLATE \"C\", key COLLATE \"C\"
         ON CONFLICT (kind,key) DO NOTHING",
        &[run, rev, task, &epoch, &operation, &applications],
    )?;
    if inserted != 1 + applications.len() as u64 {
        keys.rollback()?;
        return Ok(false);
    }
    keys.commit()?;
    Ok(true)
}

impl PostgresTasks {
    /// Pin the canonical operation and exact-input applications for a root
    /// invocation with hold-on-loss and a complete declared write set. The
    /// trusted planner validates input references and their processing generation.
    pub fn submit_protected(
        &mut self,
        invocation: &Invocation,
        admission: &ProtectedAdmission,
    ) -> Result<(), Error> {
        self.submit_bound(
            invocation,
            None,
            &[],
            Some(admission.writes()),
            None,
            Some(placement::CompletionPin::Protected(&binding(admission)?)),
        )
    }

    /// Reserve native admission explicitly. Ordinary workers cannot discover
    /// or claim this task. This command does not dispatch an external operation.
    pub fn claim_protected(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
        admission: &ProtectedAdmission,
    ) -> Result<Option<Admission>, Error> {
        self.claim_inner(id, worker, lease_ms, Some(admission))
    }

    pub(super) fn claim_inner(
        &mut self,
        id: &InvocationId,
        worker_incarnation: &str,
        lease_ms: u32,
        protected: Option<&ProtectedAdmission>,
    ) -> Result<Option<Admission>, Error> {
        validate(
            id.is_valid()
                && valid_key(worker_incarnation)
                && (1..=MAX_LEASE_MS).contains(&lease_ms),
        )?;
        self.command(|tx| {
            let policy = placement::lock_head(tx, false)?;
            let slot = placement::registered_slot(tx, &self.deployment, worker_incarnation)?;
            let Some(invocation) = lock_invocation(tx, id)?.filter(|inv| inv.state == "ready") else {
                return Ok(None);
            };
            if !invocation.invocation.is_valid() {
                return Err(Error::Invariant);
            }
            let retained = match (invocation.protected, protected) {
                (false, None) => None,
                (true, Some(admission)) => {
                    let raw = read_binding(tx, id)?.ok_or(Error::Invariant)?;
                    if admission.writes().namespace().as_str() != self.deployment.namespace
                        || raw != binding(admission)?
                        || !write_scope::matches_declaration(tx, id, Some(admission.writes()))? {
                        return Err(Rejection::Conflict.into());
                    }
                    Some(keys(&raw)?)
                }
                _ => return Ok(None),
            };
            let Some(predecessors) = predecessors::successful(tx, id, &invocation.predecessors)? else {
                return Ok(None);
            };
            if let Some(revision) = policy {
                placement::check_claim(tx, revision, &invocation, worker_incarnation, &slot)?;
            }
            let Some(scoped) = write_scope::check_claim(tx, id)? else { return Ok(None); };
            coverage::validate_pin(tx, &invocation.invocation, &self.deployment.namespace)?;
            let [run, rev, task] = params(id);
            let epoch = invocation.epoch.checked_add(1).ok_or(Error::Invariant)?;
            if let Some((operation, applications)) = retained
                && !reserve_keys(tx, id, epoch, &operation, &applications)? {
                return Ok(None);
            }
            let lease_until_ms = clock_ms(tx)? + i64::from(lease_ms);
            let attempt = tx.query_one("INSERT INTO flow_native_v1.attempt (run, revision, task, epoch, worker, deadline_ms, placement_revision)
                 VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING id",
                &[run, rev, task, &epoch, &worker_incarnation, &lease_until_ms, &policy])?.get(0);
            if scoped {
                write_scope::reserve(tx, id, epoch)?;
            }
            tx.execute("UPDATE flow_native_v1.invocation SET state = 'active', epoch = $4 WHERE (run, revision, task) = ($1, $2, $3)",
                &[run, rev, task, &epoch])?;
            Ok(Some(Admission {
                fence: Fence { deployment: self.deployment.clone(), invocation: id.clone(),
                    worker_incarnation: worker_incarnation.to_owned(), attempt, epoch },
                invocation: invocation.invocation,
                lease_until_ms,
                predecessors,
            }))
        })
    }
}

pub(super) fn validate_history(tx: &mut Transaction<'_>) -> Result<(), Error> {
    let unexpected: bool = tx
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM flow_native_v1.protected_key k
         JOIN flow_native_v1.invocation i USING (run,revision,task)
         WHERE i.protected_binding IS NULL OR i.epoch <> k.epoch)",
            &[],
        )?
        .try_get(0)?;
    if unexpected {
        return Err(Error::Invariant);
    }
    tx.batch_execute(
        "DECLARE restored_protected NO SCROLL CURSOR FOR
        SELECT run,revision,task,epoch,protected_binding FROM flow_native_v1.invocation
        WHERE protected_binding IS NOT NULL",
    )?;
    loop {
        let rows = tx.query("FETCH FORWARD 64 FROM restored_protected", &[])?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            let epoch: i64 = row.try_get(3)?;
            let (operation, applications) = keys(row.try_get(4)?)?;
            if epoch == 0 {
                continue;
            }
            let id = invocation_id(&row);
            let recorded = tx.query(
                "SELECT kind,key FROM flow_native_v1.protected_key
                 WHERE (run,revision,task,epoch) = ($1,$2,$3,$4) ORDER BY kind DESC,key LIMIT 258",
                &[&id.run, &id.revision, &id.task, &epoch],
            )?;
            if recorded.len() != 1 + applications.len() {
                return Err(Error::Invariant);
            }
            let expected = std::iter::once(("operation", operation))
                .chain(applications.into_iter().map(|key| ("application", key)));
            for (row, (kind, key)) in recorded.iter().zip(expected) {
                if (row.try_get(0)?, row.try_get(1)?) != (kind, key.as_str()) {
                    return Err(Error::Invariant);
                }
            }
        }
    }
    tx.batch_execute("CLOSE restored_protected")?;
    Ok(())
}
