//! Exact operator audits that leave write exclusion intact.
use super::*;
use flow_model::{
    native_hold::{
        HeldResolutionAction, HeldResolutionDecision, HeldResolutionRequest, HeldResolutionState,
        HoldDetails, HoldReason, HoldSummary, decide_held_resolution,
    },
    protected_admission::{StableKey, WriteScope},
};

type Audit = (HeldResolutionRequest, i64);

impl flow_model::native_hold::HeldResolutionRecording for SqliteTaskStore {
    fn record_held_resolution(&mut self, request: &HeldResolutionRequest) -> Result<i64> {
        SqliteTaskStore::record_held_resolution(self, request)
    }
}

impl SqliteTaskStore {
    /// Trusted operator command. Returns the same audit generation on replay.
    /// The generation orders decisions; it is not a new reservation or fence.
    pub fn record_held_resolution(&mut self, request: &HeldResolutionRequest) -> Result<i64> {
        require(request.is_valid())?;
        self.write(|tx, authority| {
            use HeldResolutionDecision::*;
            if authority != &request.authority {
                return Err(Rejection::Stale.into());
            }
            let id = &request.hold.summary.invocation;
            #[cfg(target_os = "linux")]
            if preview_materialization::standalone_coverage_route(tx, id)? {
                return Err(Rejection::Conflict.into());
            }
            let audits = read_audits(tx, &authority.namespace, id)?;
            let find = |action| audits.iter().find(|(r, _)| r.action == action);
            let live = hold::read_details(tx, id, &authority.namespace, false)?;
            match decide_held_resolution(
                request,
                &HeldResolutionState {
                    active_authority: Some(authority),
                    live_hold: live.as_ref(),
                    kept: find(HeldResolutionAction::KeepHeld).map(|(r, _)| r),
                    abandoned: find(HeldResolutionAction::Abandon).map(|(r, _)| r),
                },
            ) {
                Retained => {
                    return find(request.action)
                        .map(|(_, g)| *g)
                        .ok_or(CommandError::Format);
                }
                Stale => return Err(Rejection::Stale.into()),
                Conflict => return Err(Rejection::Conflict.into()),
                Invalid => return Err(Rejection::Invalid.into()),
                Record => (),
            }
            let generation = write_scope::next_generation(tx)?;
            let (reason, failure) = hold_reason(&request.hold.summary.reason);
            if tx.execute(
                "INSERT INTO held_resolution VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                params![
                    request.hold.summary.generation,
                    action_label(request.action),
                    generation,
                    authority.incarnation,
                    request.actor.as_str(),
                    request.reason.as_str(),
                    reason,
                    failure,
                    digest(request, generation)?
                ],
            )? != 1
            {
                return Err(CommandError::Format);
            }
            Ok(generation)
        })
    }

    /// Passive history, including for resolved holds and inactive restores.
    pub fn lookup_held_resolutions(&self, id: &InvocationId) -> Result<Vec<Audit>> {
        require(id.is_valid())?;
        let tx = self.conn.unchecked_transaction()?;
        let matching: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM deployment WHERE singleton = 1 AND namespace = ?1 AND incarnation = ?2)",
            params![self.deployment.namespace,self.deployment.incarnation], |r| r.get(0))?;
        if !matching {
            return Err(Rejection::Inactive.into());
        }
        let audits = read_audits(&tx, &self.deployment.namespace, id)?;
        tx.commit()?;
        Ok(audits)
    }
}

fn action_label(action: HeldResolutionAction) -> &'static str {
    match action {
        HeldResolutionAction::KeepHeld => "keep_held",
        HeldResolutionAction::Abandon => "abandon",
    }
}

fn hold_reason(reason: &HoldReason) -> (&'static str, Option<&str>) {
    match reason {
        HoldReason::PriorDispatchUnresolved => ("unresolved", None),
        HoldReason::CancelledAfterAdmission => ("cancelled", None),
        HoldReason::AcceptedFailure { commit } => ("failed", Some(commit)),
    }
}

fn digest(request: &HeldResolutionRequest, generation: i64) -> Result<String> {
    let hold = &request.hold.summary;
    let writes: Vec<_> = request
        .hold
        .writes
        .scopes()
        .iter()
        .map(|scope| match scope {
            WriteScope::Resource(key) => ("resource", key.as_str(), None),
            WriteScope::Asset { asset, partition } => (
                "asset",
                asset.as_str(),
                partition.as_ref().map(StableKey::as_str),
            ),
        })
        .collect();
    let bytes = serde_json::to_vec(&(
        "rustflow/held-resolution/v1",
        &request.authority,
        &hold.invocation,
        &hold.attempt,
        hold.epoch,
        hold.generation,
        hold_reason(&hold.reason),
        writes,
        generation,
        action_label(request.action),
        request.actor.as_str(),
        request.reason.as_str(),
    ))
    .map_err(|_| CommandError::Format)?;
    Ok(flow_model::identity::blob_digest(&bytes))
}

pub(super) fn abandoned(
    conn: &Connection,
    namespace: &str,
    id: &InvocationId,
    generation: i64,
) -> Result<bool> {
    Ok(read_audits(conn, namespace, id)?.iter().any(|(audit, _)| {
        audit.action == HeldResolutionAction::Abandon && audit.hold.summary.generation == generation
    }))
}

fn read_audits(conn: &Connection, namespace: &str, id: &InvocationId) -> Result<Vec<Audit>> {
    let mut stmt = conn.prepare("SELECT h.action,h.audit_generation,h.authority,h.actor,h.reason,h.hold_reason,h.failure_commit,h.digest,
        r.generation,r.epoch,a.id,i.scope_count,
        EXISTS(SELECT 1 FROM deployment_history d LEFT JOIN deployment_history next ON next.sequence = d.sequence + 1
            WHERE d.incarnation = h.authority AND h.audit_generation > d.generation_floor
              AND (next.sequence IS NULL OR h.audit_generation <= next.generation_floor)),
        EXISTS(SELECT 1 FROM write_generation g WHERE g.highwater >= h.audit_generation)
          AND NOT EXISTS(SELECT 1 FROM write_reservation w WHERE w.generation = h.audit_generation)
          AND NOT EXISTS(SELECT 1 FROM hold_release x WHERE x.release_generation = h.audit_generation)
          AND NOT EXISTS(SELECT 1 FROM consumption_reconciliation q WHERE q.resolution_generation = h.audit_generation),
        EXISTS(SELECT 1 FROM non_start_use u WHERE u.attempt = a.id)
          OR EXISTS(SELECT 1 FROM deliberate_repeat_use u WHERE u.attempt = a.id)
          OR EXISTS(SELECT 1 FROM once_recovery_use u WHERE u.hold_generation = r.generation)
        FROM write_reservation r JOIN held_resolution h ON h.hold_generation = r.generation
        JOIN attempt a USING (run,revision,task,epoch) JOIN invocation i USING (run,revision,task)
        WHERE (r.run,r.revision,r.task) = (?1,?2,?3) ORDER BY h.audit_generation LIMIT 3")?;
    let mut rows = stmt.query(params![id.run, id.revision, id.task])?;
    let mut audits = Vec::new();
    while let Some(row) = rows.next()? {
        let action = match row.get_ref(0)?.as_str().map_err(|_| CommandError::Format)? {
            "keep_held" => HeldResolutionAction::KeepHeld,
            "abandon" => HeldResolutionAction::Abandon,
            _ => return Err(CommandError::Format),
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
        let key = |i| StableKey::new(&row.get::<_, String>(i)?).map_err(|_| CommandError::Format);
        let generation = row.get::<_, i64>(1)?;
        let request = HeldResolutionRequest {
            authority: Deployment {
                namespace: namespace.into(),
                incarnation: row.get(2)?,
            },
            hold: HoldDetails {
                summary: HoldSummary {
                    invocation: id.clone(),
                    attempt: row.get(10)?,
                    epoch: row.get(9)?,
                    generation: row.get(8)?,
                    reason,
                },
                writes: hold::read_writes(conn, id, namespace, row.get(11)?)?,
            },
            action,
            actor: key(3)?,
            reason: key(4)?,
        };
        if !request.is_valid()
            || generation <= request.hold.summary.generation
            || !row.get::<_, bool>(12)?
            || !row.get::<_, bool>(13)?
            || (action == HeldResolutionAction::Abandon && row.get::<_, bool>(14)?)
            || (!audits.is_empty()
                && (audits.len() != 1 || action != HeldResolutionAction::Abandon))
            || row.get::<_, String>(7)? != digest(&request, generation)?
        {
            return Err(CommandError::Format);
        }
        audits.push((request, generation));
    }
    Ok(audits)
}

#[cfg(target_os = "linux")]
pub(super) fn validate_history(conn: &Connection, namespace: &str) -> Result<()> {
    let mut stmt = conn.prepare(
        "SELECT DISTINCT r.run,r.revision,r.task FROM held_resolution h
        JOIN write_reservation r ON h.hold_generation = r.generation",
    )?;
    for id in stmt.query_map([], read_id)? {
        if read_audits(conn, namespace, &id?)?.is_empty() {
            return Err(CommandError::Format);
        }
    }
    Ok(())
}
