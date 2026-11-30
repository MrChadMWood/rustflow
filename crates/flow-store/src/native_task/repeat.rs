//! Audit an explicit repeat decision without changing execution or exclusion.
use super::*;
use flow_model::{
    native_hold::{HoldDetails, HoldReason, HoldSummary},
    native_non_start::GatedConsumptionPins,
    native_repeat::{
        DeliberateRepeatRequest, HeldRepeatOriginal, RepeatRisk, validate_deliberate_repeat,
    },
    protected_admission::{StableKey, WriteScope},
};

const RISK: &str = "possible_overlap_and_duplicate_effects";

impl flow_model::native_repeat::RepeatRecording for SqliteTaskStore {
    fn inspect_hold_for_repeat(&self, id: &InvocationId) -> Result<Option<HoldDetails>> {
        self.inspect_hold(id)
    }

    fn record_deliberate_repeat(&mut self, request: &DeliberateRepeatRequest) -> Result<bool> {
        SqliteTaskStore::record_deliberate_repeat(self, request)
    }
}

impl SqliteTaskStore {
    /// Trusted operator command. `false` acknowledges retained audit only.
    pub fn record_deliberate_repeat(&mut self, request: &DeliberateRepeatRequest) -> Result<bool> {
        let id = &request.original.summary.invocation;
        require(id.is_valid() && request.replacement.is_valid())?;
        self.write(|tx, authority| {
            if authority != &request.authority {
                return Err(Rejection::Stale.into());
            }
            if let Some(prior) = read_decision(tx, &authority.namespace, id)? {
                return if &prior == request {
                    Ok(false)
                } else {
                    Err(Rejection::Conflict.into())
                };
            }
            if hold::read_details(tx, id, &authority.namespace, false)?.as_ref()
                != Some(&request.original)
            {
                return Err(Rejection::Stale.into());
            }
            let replacement = &request.replacement;
            if is_selected_replacement(tx, replacement)?
                || is_selected_replacement(tx, id)?
                || non_start::is_selected_replacement(tx, replacement)?
            {
                return Err(Rejection::Conflict.into());
            }
            let (candidate, digest) = check_pins(tx, request)?;
            if candidate.epoch != 0 || candidate.state != "ready" {
                return Err(Rejection::Conflict.into());
            }
            let hold = &request.original.summary;
            let (reason, commit) = hold_reason(&hold.reason);
            if tx.execute(
                "INSERT INTO deliberate_repeat VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
                params![
                    hold.attempt,
                    hold.generation,
                    authority.incarnation,
                    request.actor.as_str(),
                    request.reason.as_str(),
                    reason,
                    commit,
                    risk(request.risk),
                    replacement.run,
                    replacement.revision,
                    replacement.task,
                    digest
                ],
            )? != 1
            {
                return Err(CommandError::Format);
            }
            Ok(true)
        })
    }

    /// Passive historical audit, even if the original later reconciles.
    pub fn lookup_deliberate_repeat(
        &self,
        id: &InvocationId,
    ) -> Result<Option<DeliberateRepeatRequest>> {
        require(id.is_valid())?;
        let tx = self.conn.unchecked_transaction()?;
        let matching: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM deployment WHERE singleton = 1 AND namespace = ?1 AND incarnation = ?2)",
            params![self.deployment.namespace,self.deployment.incarnation], |r| r.get(0))?;
        if !matching {
            return Err(Rejection::Inactive.into());
        }
        let record = read_decision(&tx, &self.deployment.namespace, id)?;
        tx.commit()?;
        Ok(record)
    }
}

fn hold_reason(reason: &HoldReason) -> (&'static str, Option<&str>) {
    match reason {
        HoldReason::PriorDispatchUnresolved => ("unresolved", None),
        HoldReason::CancelledAfterAdmission => ("cancelled", None),
        HoldReason::AcceptedFailure { commit } => ("failed", Some(commit)),
    }
}

fn risk(risk: RepeatRisk) -> &'static str {
    match risk {
        RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects => RISK,
    }
}

pub(super) fn is_selected_replacement(conn: &Connection, id: &InvocationId) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM deliberate_repeat WHERE (run,revision,task) = (?1,?2,?3))",
        params![id.run, id.revision, id.task],
        |r| r.get(0),
    )?)
}

fn check_pins(
    conn: &Connection,
    request: &DeliberateRepeatRequest,
) -> Result<(StoredInvocation, String)> {
    let hold = &request.original.summary;
    let id = &hold.invocation;
    let namespace = &request.authority.namespace;
    let replacement = &request.replacement;
    let original = read_invocation(conn, id)?.ok_or(Rejection::Stale)?;
    let candidate = read_invocation(conn, replacement)?.ok_or(Rejection::Stale)?;
    let deployment: String = conn
        .query_row(
            "SELECT a.deployment FROM attempt a
        JOIN write_reservation r USING (run,revision,task,epoch)
        WHERE a.id = ?1 AND (a.run,a.revision,a.task,a.epoch,r.generation) = (?2,?3,?4,?5,?6)",
            params![
                hold.attempt,
                id.run,
                id.revision,
                id.task,
                hold.epoch,
                hold.generation
            ],
            |r| r.get(0),
        )
        .optional()?
        .ok_or(Rejection::Stale)?;
    if original.epoch != hold.epoch
        || !protected::gated_route(conn, id)?
        || !protected::gated_route(conn, replacement)?
        || non_start::is_replacement(conn, &hold.attempt)?
        || !write_scope::matches_declaration(conn, replacement, Some(&request.original.writes))?
    {
        return Err(Rejection::Conflict.into());
    }
    let (intent, binding) =
        consumption::read_intent_pins(conn, id, namespace)?.ok_or(CommandError::Format)?;
    let (new_intent, new_binding) =
        consumption::read_intent_pins(conn, replacement, namespace)?.ok_or(CommandError::Format)?;
    protected::validate_attempt_keys(conn, &hold.attempt, &binding, namespace)?;
    validate_deliberate_repeat(
        request,
        &HeldRepeatOriginal {
            authority: &Deployment {
                namespace: namespace.clone(),
                incarnation: deployment,
            },
            hold: &request.original,
            gate: dispatch_gate::gate(conn, &hold.attempt)?,
            pins: GatedConsumptionPins {
                invocation: &original.invocation,
                intent: &intent,
                writes: &request.original.writes,
                protected_binding: &binding,
            },
        },
        &GatedConsumptionPins {
            invocation: &candidate.invocation,
            intent: &new_intent,
            writes: &request.original.writes,
            protected_binding: &new_binding,
        },
    )
    .map_err(|_| Rejection::Conflict)?;
    let scopes: Vec<_> = request
        .original
        .writes
        .scopes()
        .iter()
        .map(|scope| match scope {
            WriteScope::Resource(name) => ("resource", name.as_str(), None),
            WriteScope::Asset { asset, partition } => (
                "asset",
                asset.as_str(),
                partition.as_ref().map(StableKey::as_str),
            ),
        })
        .collect();
    let bytes = serde_json::to_vec(&(
        "rustflow/deliberate-repeat/v1",
        &request.authority,
        id,
        &hold.attempt,
        hold.epoch,
        hold.generation,
        hold_reason(&hold.reason),
        scopes,
        replacement,
        request.actor.as_str(),
        request.reason.as_str(),
        risk(request.risk),
        &original.invocation.definition,
        intent.canonical_json(),
        binding,
    ))
    .map_err(|_| CommandError::Format)?;
    Ok((candidate, flow_model::identity::blob_digest(&bytes)))
}

fn read_decision(
    conn: &Connection,
    namespace: &str,
    id: &InvocationId,
) -> Result<Option<DeliberateRepeatRequest>> {
    let mut stmt = conn.prepare("SELECT d.attempt,d.hold_generation,d.authority,d.actor,d.reason,d.hold_reason,d.failure_commit,
        d.risk,d.run,d.revision,d.task,d.binding_digest,a.epoch,i.scope_count
        FROM deliberate_repeat d JOIN attempt a ON a.id = d.attempt JOIN invocation i ON
        (i.run,i.revision,i.task) = (a.run,a.revision,a.task)
        WHERE (a.run,a.revision,a.task) = (?1,?2,?3) LIMIT 2")?;
    let mut rows = stmt.query(params![id.run, id.revision, id.task])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let reason = match (
        row.get_ref(5)?.as_str().map_err(|_| CommandError::Format)?,
        row.get::<_, Option<String>>(6)?,
    ) {
        ("unresolved", None) => HoldReason::PriorDispatchUnresolved,
        ("cancelled", None) => HoldReason::CancelledAfterAdmission,
        ("failed", Some(commit)) => HoldReason::AcceptedFailure { commit },
        _ => return Err(CommandError::Format),
    };
    if row.get::<_, String>(7)? != RISK {
        return Err(CommandError::Format);
    }
    let key =
        |column| StableKey::new(&row.get::<_, String>(column)?).map_err(|_| CommandError::Format);
    let request = DeliberateRepeatRequest {
        authority: Deployment {
            namespace: namespace.into(),
            incarnation: row.get(2)?,
        },
        original: HoldDetails {
            summary: HoldSummary {
                invocation: id.clone(),
                attempt: row.get(0)?,
                epoch: row.get(12)?,
                generation: row.get(1)?,
                reason,
            },
            writes: hold::read_writes(conn, id, namespace, row.get(13)?)?,
        },
        actor: key(3)?,
        reason: key(4)?,
        risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
        replacement: InvocationId {
            run: row.get(8)?,
            revision: row.get(9)?,
            task: row.get(10)?,
        },
    };
    let digest: String = row.get(11)?;
    if rows.next()?.is_some() {
        return Err(CommandError::Format);
    }
    let (_, verified) = check_pins(conn, &request).map_err(|_| CommandError::Format)?;
    if verified != digest {
        return Err(CommandError::Format);
    }
    Ok(Some(request))
}

#[cfg(target_os = "linux")]
pub(super) fn validate_history(conn: &Connection, namespace: &str) -> Result<()> {
    let mut stmt = conn.prepare("SELECT a.run,a.revision,a.task FROM deliberate_repeat d JOIN attempt a ON a.id = d.attempt")?;
    for id in stmt.query_map([], read_id)? {
        read_decision(conn, namespace, &id?)?.ok_or(CommandError::Format)?;
    }
    Ok(())
}
