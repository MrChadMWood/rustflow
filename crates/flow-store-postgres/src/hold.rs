//! Inspection and trusted release of unresolved declared write reservations.
use super::*;
use flow_model::{
    identity::blob_digest,
    native_hold::{
        ExclusionReleaseRecord, ExclusionReleaseSelection, HoldDetails, HoldPage, HoldReason,
        HoldReleaseReceipt, HoldReleaseRecord, HoldSummary, StoppedAndAssessed,
    },
    protected_admission::{MAX_WRITE_SCOPES, StableKey, WriteScope, WriteSet},
};

impl PostgresTasks {
    /// Scan at most `limit` unreleased reservations after the generation cursor.
    /// Continue on `next` even if no holds matched; restart with `None` for a fresh sweep.
    pub fn list_holds(&self, after: Option<i64>, limit: u32) -> Result<HoldPage, Error> {
        validate((1..=MAX_DISCOVERY_PAGE).contains(&limit) && after.is_none_or(|n| n > 0))?;
        self.inspect(|tx| {
            let rows = tx.query(
                include_str!("list_holds.sql"),
                &[&after.unwrap_or(0), &i64::from(limit)],
            )?;
            let scanned = u32::try_from(rows.len()).map_err(|_| Error::Invariant)?;
            let next = if scanned == limit {
                Some(rows.last().ok_or(Error::Invariant)?.try_get("generation")?)
            } else {
                None
            };
            let mut holds = Vec::new();
            for row in &rows {
                if let Some(summary) = summary(row)? {
                    holds.push(summary);
                }
            }
            Ok(HoldPage {
                holds,
                scanned,
                next,
            })
        })
    }

    /// Read one hold and its complete canonical write set without resolving it.
    pub fn inspect_hold(&self, id: &InvocationId) -> Result<Option<HoldDetails>, Error> {
        validate(id.is_valid())?;
        self.inspect(|tx| details(tx, &self.deployment.namespace, id, false))
    }

    /// Read the exact invocation's retained assessed release, if any. An
    /// attached identity can read while staged inactive; after activation,
    /// attach to the new identity to read the original authority's decision.
    /// This neither resolves a hold nor authorizes another attempt. An
    /// exclusion-only release is not an assessment; see `lookup_exclusion_release`.
    pub fn lookup_hold_release(
        &self,
        id: &InvocationId,
    ) -> Result<Option<HoldReleaseRecord>, Error> {
        validate(id.is_valid())?;
        let release = self.inspect(|tx| read_release(tx, &self.deployment.namespace, id))?;
        Ok(release.and_then(|(record, evidence)| {
            Some(HoldReleaseRecord {
                authority: record.authority,
                hold: record.hold,
                receipt: record.receipt,
                actor: record.actor,
                reason: record.reason,
                evidence: evidence?,
            })
        }))
    }

    /// Read the exact invocation's retained exclusion-only release, if any,
    /// with the same inactive-copy rules as `lookup_hold_release`. The record
    /// is history, not repeat permission or proof that the original stopped.
    pub fn lookup_exclusion_release(
        &self,
        id: &InvocationId,
    ) -> Result<Option<ExclusionReleaseRecord>, Error> {
        validate(id.is_valid())?;
        let release = self.inspect(|tx| read_release(tx, &self.deployment.namespace, id))?;
        Ok(release.and_then(|(record, evidence)| evidence.is_none().then_some(record)))
    }

    /// Trusted local operator only. Atomically remove exclusion for the exact
    /// held attempt without an assessment and without granting a repeat. The
    /// original attempt, any failed result, its once guards or protected keys
    /// remain, so queued repeats and reruns of the scope still cannot start.
    /// Refused with `Conflict` unless retained admission keys cover the
    /// original possible dispatch (see `once_recovery::can_release_without_repeat`).
    /// The original authority can replay the exact committed decision.
    pub fn release_without_repeat(
        &mut self,
        request: &ExclusionReleaseSelection,
    ) -> Result<ExclusionReleaseRecord, Error> {
        let id = &request.invocation;
        validate(id.is_valid() && request.hold_generation > 0)?;
        if request.authority != self.deployment {
            return Err(Rejection::Stale.into());
        }
        if id.run == preview_materialization::RUN {
            return Err(Rejection::Conflict.into());
        }
        self.command(|tx| {
            let namespace = &self.deployment.namespace;
            lock_invocation(tx, id)?.ok_or(Rejection::Stale)?;
            let exact = |hold: &HoldDetails| {
                hold.summary.attempt == request.attempt.as_str()
                    && hold.summary.generation == request.hold_generation
            };
            if let Some((prior, evidence)) = read_release(tx, namespace, id)? {
                return if evidence.is_none()
                    && prior.authority == request.authority
                    && exact(&prior.hold)
                    && prior.actor == request.actor
                    && prior.reason == request.reason
                {
                    Ok(prior)
                } else {
                    Err(Rejection::Conflict.into())
                };
            }
            let hold = details(tx, namespace, id, false)?
                .filter(exact)
                .ok_or(Rejection::Stale)?;
            if !once_recovery::can_release_without_repeat(tx, &hold)? {
                return Err(Rejection::Conflict.into());
            }
            let release_generation: i64 = tx
                .query_one(
                    "SELECT nextval('flow_native_v1.write_reservation_generation_seq'::regclass)",
                    &[],
                )?
                .try_get(0)?;
            let record = ExclusionReleaseRecord {
                authority: self.deployment.clone(),
                receipt: HoldReleaseReceipt {
                    hold_generation: hold.summary.generation,
                    release_generation,
                },
                hold,
                actor: request.actor.clone(),
                reason: request.reason.clone(),
            };
            append_release(tx, &record, None)?;
            Ok(record)
        })
    }

    /// Release the exact hold only after the trusted adapter verifies stop and
    /// assessment. Authorization runs outside SQL; it is not repeat permission.
    /// The original authority can replay the exact committed envelope while active.
    pub fn release_stopped_and_assessed(
        &mut self,
        request: &StoppedAndAssessed,
        authorize: impl FnOnce(&StoppedAndAssessed) -> bool,
    ) -> Result<HoldReleaseReceipt, Error> {
        validate(request.is_valid())?;
        if request.hold.summary.invocation.run == preview_materialization::RUN {
            return Err(Rejection::Conflict.into());
        }
        if request.deployment != self.deployment {
            return Err(Rejection::Stale.into());
        }
        if let Some(receipt) = self.command(|tx| match_release(tx, request))? {
            return Ok(receipt);
        }

        let authorized = authorize(request);
        self.command(|tx| {
            // Even a denied call can have become an exact replay while the
            // adapter ran. Recheck every predicate under the invocation lock.
            if let Some(receipt) = match_release(tx, request)? {
                return Ok(receipt);
            }
            validate(authorized)?;
            let release_generation: i64 = tx
                .query_one(
                    "SELECT nextval('flow_native_v1.write_reservation_generation_seq'::regclass)",
                    &[],
                )?
                .try_get(0)?;
            let receipt = HoldReleaseReceipt {
                hold_generation: request.hold.summary.generation,
                release_generation,
            };
            append_release(
                tx,
                &assessed_record(request, receipt),
                Some(&request.evidence),
            )?;
            Ok(receipt)
        })
    }
}

fn assessed_record(
    request: &StoppedAndAssessed,
    receipt: HoldReleaseReceipt,
) -> ExclusionReleaseRecord {
    ExclusionReleaseRecord {
        authority: request.deployment.clone(),
        hold: request.hold.clone(),
        receipt,
        actor: request.actor.clone(),
        reason: request.reason.clone(),
    }
}

fn append_release(
    tx: &mut Transaction<'_>,
    record: &ExclusionReleaseRecord,
    evidence: Option<&str>,
) -> Result<(), Error> {
    let hold = &record.hold.summary;
    tx.execute(
        "INSERT INTO flow_native_v1.write_exclusion_release
         (hold_generation, release_generation, attempt, authority, actor, reason, evidence, fingerprint)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
        &[
            &hold.generation,
            &record.receipt.release_generation,
            &hold.attempt,
            &record.authority.incarnation,
            &record.actor.as_str(),
            &record.reason.as_str(),
            &evidence,
            &fingerprint(record, evidence),
        ],
    )?;
    if tx.execute(
        "UPDATE flow_native_v1.write_reservation SET released = true
         WHERE generation = $1 AND NOT released",
        &[&hold.generation],
    )? != 1
    {
        return Err(Error::Invariant);
    }
    Ok(())
}

fn read_release(
    tx: &mut Transaction<'_>,
    namespace: &str,
    id: &InvocationId,
) -> Result<Option<(ExclusionReleaseRecord, Option<String>)>, Error> {
    let row = tx.query_opt(
        concat!(
            include_str!("hold_release_history.sql"),
            "WHERE (r.run, r.revision, r.task) = ($1, $2, $3)"
        ),
        &params(id),
    )?;
    match row {
        Some(row) => decode_release(tx, namespace, &row),
        None => Ok(None),
    }
}

fn match_release(
    tx: &mut Transaction<'_>,
    request: &StoppedAndAssessed,
) -> Result<Option<HoldReleaseReceipt>, Error> {
    let id = &request.hold.summary.invocation;
    let invocation = lock_invocation(tx, id)?.ok_or(Rejection::Stale)?;
    if details(tx, &request.deployment.namespace, id, true)?.as_ref() != Some(&request.hold) {
        return Err(Rejection::Stale.into());
    }
    if tx
        .query_opt(
            "SELECT 1 FROM flow_native_v1.once_recovery_use WHERE hold_generation = $1",
            &[&request.hold.summary.generation],
        )?
        .is_some()
    {
        return Err(Rejection::Stale.into());
    }
    if invocation.gated_dispatch {
        return Err(Rejection::Conflict.into());
    }
    let hold_generation = request.hold.summary.generation;
    let row = tx.query_one(
        "SELECT r.released, x.release_generation, x.fingerprint,
                (x.attempt, x.authority, x.actor, x.reason, x.evidence)
                  IS NOT DISTINCT FROM ($2, $3, $4, $5, $6)
         FROM flow_native_v1.write_reservation r
         LEFT JOIN flow_native_v1.write_exclusion_release x ON x.hold_generation = r.generation
         WHERE r.generation = $1",
        &[
            &hold_generation,
            &request.hold.summary.attempt,
            &request.deployment.incarnation,
            &request.actor.as_str(),
            &request.reason.as_str(),
            &request.evidence,
        ],
    )?;
    let release_generation: Option<i64> = row.try_get(1)?;
    if row.try_get::<_, bool>(0)? != release_generation.is_some() {
        return Err(Error::Invariant);
    }
    let Some(release_generation) = release_generation else {
        return Ok(None);
    };
    if !row.try_get::<_, bool>(3)? {
        return Err(Rejection::Conflict.into());
    }
    let receipt = HoldReleaseReceipt {
        hold_generation,
        release_generation,
    };
    if row.try_get::<_, &str>(2)?
        != fingerprint(&assessed_record(request, receipt), Some(&request.evidence))
    {
        return Err(Error::Invariant);
    }
    Ok(Some(receipt))
}

pub(super) fn exclusion_released(
    tx: &mut impl TransactionSql,
    id: &InvocationId,
) -> Result<bool, Error> {
    Ok(tx
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM flow_native_v1.write_reservation r
         LEFT JOIN flow_native_v1.write_exclusion_release x ON x.hold_generation = r.generation
         LEFT JOIN flow_native_v1.dispatch_gate_seal s ON s.hold_generation = r.generation
         LEFT JOIN flow_native_v1.non_start_use u ON u.original_attempt = s.attempt
         LEFT JOIN flow_native_v1.deliberate_repeat d0 ON d0.hold_generation = r.generation
         LEFT JOIN flow_native_v1.deliberate_repeat_use du ON du.attempt = d0.attempt
         LEFT JOIN flow_native_v1.once_recovery_use ou ON ou.hold_generation = r.generation
         WHERE (r.run, r.revision, r.task) = ($1, $2, $3) AND r.released
           AND (x.hold_generation IS NOT NULL OR u.original_attempt IS NOT NULL OR du.attempt IS NOT NULL OR ou.hold_generation IS NOT NULL))",
            &params(id),
        )?
        .try_get(0)?)
}

pub(super) fn details(
    tx: &mut Transaction<'_>,
    namespace: &str,
    id: &InvocationId,
    historical: bool,
) -> Result<Option<HoldDetails>, Error> {
    let [run, revision, task] = params(id);
    // Read the hold and scopes together, with room to detect an excessive declaration.
    // The current form references no history-only relation, so a reader
    // granted only the hold relations can inspect it.
    let sql = if historical {
        include_str!("inspect_hold_history.sql")
    } else {
        include_str!("inspect_hold.sql")
    };
    let rows = tx.query(
        sql,
        &[run, revision, task, &((MAX_WRITE_SCOPES + 1) as i64)],
    )?;
    let Some(first) = rows.first() else {
        return Ok(None);
    };
    let summary = summary(first)?.ok_or(Error::Invariant)?;
    let count: i32 = first.try_get("scope_count")?;
    if !(1..=MAX_WRITE_SCOPES).contains(&rows.len()) || rows.len() as i32 != count {
        return Err(Error::Invariant);
    }
    let scopes = rows.iter().map(scope).collect::<Result<Vec<_>, _>>()?;
    let writes = WriteSet::new(scope_key(namespace)?, &scopes).map_err(|_| Error::Invariant)?;
    Ok(Some(HoldDetails { summary, writes }))
}

fn fingerprint(record: &ExclusionReleaseRecord, evidence: Option<&str>) -> String {
    // Versioned, unambiguous encoding: all keys/digests are ASCII without NUL;
    // scope tuples and the reason variant have fixed arity. The domain names
    // the release kind; only an assessed release has an evidence field.
    let hold = &record.hold.summary;
    let mut bytes = match evidence {
        Some(_) => b"rustflow/postgres/stopped-and-assessed/v1\0".to_vec(),
        None => b"rustflow/postgres/release-without-repeat/v1\0".to_vec(),
    };
    let mut field = |value: &str| {
        bytes.extend_from_slice(value.as_bytes());
        bytes.push(0);
    };
    for value in [
        record.authority.namespace.as_str(),
        &record.authority.incarnation,
        &hold.invocation.run,
        &hold.invocation.revision,
        &hold.invocation.task,
        &hold.attempt,
        &hold.epoch.to_string(),
        &hold.generation.to_string(),
        &record.receipt.release_generation.to_string(),
        record.actor.as_str(),
        record.reason.as_str(),
    ] {
        field(value);
    }
    if let Some(evidence) = evidence {
        field(evidence);
    }
    match &hold.reason {
        HoldReason::PriorDispatchUnresolved => field("held"),
        HoldReason::CancelledAfterAdmission => field("cancel_held"),
        HoldReason::AcceptedFailure { commit } => {
            field("failed");
            field(commit);
        }
    }
    for scope in record.hold.writes.scopes() {
        match scope {
            WriteScope::Asset { asset, partition } => {
                field("asset");
                field(asset.as_str());
                field(partition.as_ref().map_or("", StableKey::as_str));
            }
            WriteScope::Resource(resource) => {
                field("resource");
                field(resource.as_str());
                field("");
            }
        }
    }
    blob_digest(&bytes)
}

pub(super) fn validate_release_history(
    tx: &mut Transaction<'_>,
    namespace: &str,
) -> Result<(), Error> {
    tx.batch_execute(concat!(
        "DECLARE restored_releases NO SCROLL CURSOR FOR ",
        include_str!("hold_release_history.sql"),
        "WHERE x.hold_generation IS NOT NULL"
    ))?;
    loop {
        let rows = tx.query("FETCH FORWARD 64 FROM restored_releases", &[])?;
        if rows.is_empty() {
            break;
        }
        for row in &rows {
            decode_release(tx, namespace, row)?.ok_or(Error::Invariant)?;
        }
    }
    tx.batch_execute("CLOSE restored_releases")?;
    Ok(())
}

fn decode_release(
    tx: &mut Transaction<'_>,
    namespace: &str,
    row: &Row,
) -> Result<Option<(ExclusionReleaseRecord, Option<String>)>, Error> {
    let released: bool = row.try_get("released")?;
    let succeeded: bool = row.try_get("succeeded")?;
    let transferred: bool = row.try_get("transferred")?;
    // An ordinary once original that adopted its deliberate replacement's
    // result is both transferred and accepted, but not released.
    let adopted: bool = row.try_get("adopted")?;
    let Some(release_generation) = row.try_get::<_, Option<i64>>("release_generation")? else {
        // Fenced success and exact non-start transfer are not releases.
        return if released == (succeeded || transferred)
            && (succeeded && transferred) == (adopted && succeeded)
        {
            Ok(None)
        } else {
            Err(Error::Invariant)
        };
    };
    let hold_generation: i64 = row.try_get("hold_generation")?;
    if !released
        || succeeded
        || transferred
        || !row.try_get::<_, bool>("authority_retained")?
        || !row.try_get::<_, bool>("generation_valid")?
    {
        return Err(Error::Invariant);
    }
    let id = invocation_id(row);
    let hold = details(tx, namespace, &id, true)?.ok_or(Error::Invariant)?;
    if hold.summary.attempt != row.try_get::<_, &str>("attempt")?
        || hold.summary.generation != hold_generation
    {
        return Err(Error::Invariant);
    }
    let record = ExclusionReleaseRecord {
        authority: Deployment {
            namespace: namespace.into(),
            incarnation: row.try_get("authority")?,
        },
        hold,
        receipt: HoldReleaseReceipt {
            hold_generation,
            release_generation,
        },
        actor: scope_key(row.try_get("actor")?)?,
        reason: scope_key(row.try_get("reason")?)?,
    };
    let evidence: Option<String> = row.try_get("evidence")?;
    let admissible = match &evidence {
        // An assessed release never covers a gated original.
        Some(evidence) => {
            StoppedAndAssessed {
                deployment: record.authority.clone(),
                hold: record.hold.clone(),
                actor: record.actor.clone(),
                reason: record.reason.clone(),
                evidence: evidence.clone(),
            }
            .is_valid()
                && !read_invocation(tx, &id, false)?
                    .ok_or(Error::Invariant)?
                    .gated_dispatch
        }
        None => {
            valid_key(&record.authority.incarnation)
                && once_recovery::can_release_without_repeat(tx, &record.hold)?
        }
    };
    if !admissible
        || fingerprint(&record, evidence.as_deref()) != row.try_get::<_, &str>("fingerprint")?
    {
        return Err(Error::Invariant);
    }
    Ok(Some((record, evidence)))
}

fn summary(row: &Row) -> Result<Option<HoldSummary>, Error> {
    let reason = match row.try_get::<_, Option<&str>>("state")? {
        Some("held") => HoldReason::PriorDispatchUnresolved,
        Some("cancel_held") => HoldReason::CancelledAfterAdmission,
        Some("complete") => match (
            row.try_get::<_, Option<String>>("failed_commit")?,
            row.try_get::<_, Option<&str>>("adopted_reason")?,
        ) {
            (Some(commit), None) if valid_key(&commit) => HoldReason::AcceptedFailure { commit },
            // The historical hold of an adopted ordinary once original.
            (None, Some("unresolved")) => HoldReason::PriorDispatchUnresolved,
            (None, Some("cancelled")) => HoldReason::CancelledAfterAdmission,
            _ => return Err(Error::Invariant),
        },
        Some("active") => return Ok(None),
        _ => return Err(Error::Invariant),
    };
    let invocation = invocation_id(row);
    let attempt: String = row.try_get("attempt")?;
    let epoch = row.try_get("epoch")?;
    let generation = row.try_get("generation")?;
    if !invocation.is_valid() || !valid_key(&attempt) || epoch != 1 || generation <= 0 {
        return Err(Error::Invariant);
    }
    Ok(Some(HoldSummary {
        invocation,
        attempt,
        epoch,
        generation,
        reason,
    }))
}

fn scope_key(value: &str) -> Result<StableKey, Error> {
    StableKey::new(value).map_err(|_| Error::Invariant)
}

pub(super) fn scope(row: &Row) -> Result<WriteScope, Error> {
    let kind: Option<&str> = row.try_get("kind")?;
    let name: Option<&str> = row.try_get("name")?;
    let slice: Option<&str> = row.try_get("slice")?;
    match (kind, name, slice) {
        (Some("asset"), Some(name), Some(slice)) => Ok(WriteScope::Asset {
            asset: scope_key(name)?,
            partition: (!slice.is_empty()).then(|| scope_key(slice)).transpose()?,
        }),
        (Some("resource"), Some(name), Some("")) => Ok(WriteScope::Resource(scope_key(name)?)),
        _ => Err(Error::Invariant),
    }
}
