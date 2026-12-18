//! Predeclared write exclusion with transaction-scoped lock anchors.
use super::*;
use flow_model::protected_admission::{WriteScope, WriteSet};

impl PostgresTasks {
    /// Pin a nonempty write set for a prebound root invocation with hold-on-loss.
    pub fn submit_scoped(
        &mut self,
        invocation: &Invocation,
        writes: &WriteSet,
    ) -> Result<(), Error> {
        self.submit_bound(invocation, None, &[], Some(writes), None, None)
    }

    /// Pin ordinary task placement and the complete write set atomically.
    /// Placement governs eligibility, independently of write exclusion.
    /// The same namespace, hold-on-loss and exact replay rules as
    /// [`Self::submit_scoped`] apply.
    pub fn submit_scoped_placed(
        &mut self,
        invocation: &Invocation,
        writes: &WriteSet,
        placement: &TaskPlacement,
    ) -> Result<(), Error> {
        let bytes = placement.encode_for_submit()?;
        self.submit_bound(invocation, Some(&bytes), &[], Some(writes), None, None)
    }
}

fn keys(writes: &WriteSet) -> Vec<(&str, &str, &str)> {
    let mut keys: Vec<_> = writes
        .scopes()
        .iter()
        .map(|scope| match scope {
            WriteScope::Asset { asset, partition } => (
                "asset",
                asset.as_str(),
                partition.as_ref().map_or("", |p| p.as_str()),
            ),
            WriteScope::Resource(resource) => ("resource", resource.as_str(), ""),
        })
        .collect();
    keys.sort_unstable();
    keys
}

pub(super) fn declaration(
    tx: &mut impl TransactionSql,
    id: &InvocationId,
) -> Result<Vec<Row>, Error> {
    let rows = tx.query(
        "SELECT kind,name,slice FROM flow_native_v1.declared_write
        WHERE (run,revision,task) = ($1,$2,$3) ORDER BY kind,name,slice LIMIT 257",
        &params(id),
    )?;
    let count: i32 = tx
        .query_one(
            "SELECT scope_count FROM flow_native_v1.invocation
        WHERE (run,revision,task) = ($1,$2,$3)",
            &params(id),
        )?
        .try_get(0)?;
    if !((0..=256).contains(&count) && rows.len() == count as usize) {
        return Err(Error::Invariant);
    }
    Ok(rows)
}

pub(super) fn matches_declaration(
    tx: &mut impl TransactionSql,
    id: &InvocationId,
    writes: Option<&WriteSet>,
) -> Result<bool, Error> {
    let rows = declaration(tx, id)?;
    let keys = writes.map_or_else(Vec::new, keys);
    if rows.len() != keys.len() {
        return Ok(false);
    }
    for (row, key) in rows.iter().zip(keys) {
        if (row.try_get(0)?, row.try_get(1)?, row.try_get(2)?) != key {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(super) fn declare(
    tx: &mut impl TransactionSql,
    id: &InvocationId,
    writes: &WriteSet,
) -> Result<(), Error> {
    let [run, rev, task] = params(id);
    let insert =
        tx.prepare("INSERT INTO flow_native_v1.declared_write VALUES ($1,$2,$3,$4,$5,$6)")?;
    for (kind, name, slice) in keys(writes) {
        tx.execute_prepared(&insert, &[run, rev, task, &kind, &name, &slice])?;
    }
    Ok(())
}

pub(super) fn check_claim(
    tx: &mut impl TransactionSql,
    id: &InvocationId,
    transfer: Option<i64>,
) -> Result<Option<bool>, Error> {
    if !lock_anchors(tx, id)? {
        return Ok(Some(false));
    }
    if once::blocks_claim(tx, id)? {
        return Ok(None);
    }
    Ok((!reservations_block(tx, id, transfer)?).then_some(true))
}

pub(super) fn lock_anchors(tx: &mut impl TransactionSql, id: &InvocationId) -> Result<bool, Error> {
    let rows = declaration(tx, id)?;
    if rows.is_empty() {
        return Ok(false);
    }
    let mut previous = None;
    for row in &rows {
        let key: (&str, &str) = (row.try_get(0)?, row.try_get(1)?);
        if previous == Some(key) {
            continue;
        }
        previous = Some(key);
        tx.execute(
            "INSERT INTO flow_native_v1.write_anchor VALUES ($1,$2) ON CONFLICT DO NOTHING",
            &[&key.0, &key.1],
        )?;
        tx.query_one(
            "SELECT 1 FROM flow_native_v1.write_anchor WHERE (kind,name) = ($1,$2) FOR UPDATE",
            &[&key.0, &key.1],
        )?;
    }
    Ok(true)
}

/// Use a fresh READ COMMITTED statement after locking anchors. Skipping a
/// reservation never skips guard validation, which each caller does separately.
pub(super) fn reservations_block(
    tx: &mut impl TransactionSql,
    id: &InvocationId,
    transfer: Option<i64>,
) -> Result<bool, Error> {
    Ok(tx.query_one("SELECT EXISTS(SELECT 1 FROM flow_native_v1.declared_write d
        JOIN flow_native_v1.declared_write p ON p.kind = d.kind AND p.name = d.name
            AND (p.slice = d.slice OR p.slice = '' OR d.slice = '')
        JOIN flow_native_v1.write_reservation r ON (r.run,r.revision,r.task) = (p.run,p.revision,p.task) AND NOT r.released
        WHERE (d.run,d.revision,d.task) = ($1,$2,$3) AND r.generation IS DISTINCT FROM $4)",
        &[&id.run,&id.revision,&id.task,&transfer])?.try_get(0)?)
}

pub(super) fn reserve(
    tx: &mut impl TransactionSql,
    id: &InvocationId,
    epoch: i64,
) -> Result<i64, Error> {
    let [run, rev, task] = params(id);
    Ok(tx.query_one("INSERT INTO flow_native_v1.write_reservation (run,revision,task,epoch) VALUES ($1,$2,$3,$4) RETURNING generation", &[run,rev,task,&epoch])?.try_get(0)?)
}

pub(super) fn finish(tx: &mut impl TransactionSql, completion: &Completion) -> Result<(), Error> {
    let fence = &completion.fence;
    if declaration(tx, &fence.invocation)?.is_empty() {
        return Ok(());
    }
    let [run, rev, task] = params(&fence.invocation);
    let retained = if fence.invocation.run == preview_materialization::RUN && fence.epoch > 1 {
        let invocation = read_invocation(tx, &fence.invocation, false)?.ok_or(Error::Invariant)?;
        preview_materialization::retained_generation(tx, &invocation, fence.epoch)?
    } else {
        None
    };
    let generation: i64 = match retained {
        Some(generation) => generation,
        None => tx
            .query_opt(
                "SELECT generation FROM flow_native_v1.write_reservation
        WHERE (run,revision,task,epoch) = ($1,$2,$3,$4) AND NOT released",
                &[run, rev, task, &fence.epoch],
            )?
            .ok_or(Error::Invariant)?
            .try_get(0)?,
    };
    // The invocation lock protects its reservation. Release only removes a
    // blocker; a concurrent claim may conservatively see the old exclusion.
    if completion.status == OutcomeStatus::Succeeded {
        tx.execute(
            "UPDATE flow_native_v1.write_reservation SET released = true WHERE generation = $1",
            &[&generation],
        )?;
    }
    Ok(())
}

pub(super) fn validate_history(tx: &mut Transaction<'_>) -> Result<(), Error> {
    let invalid: bool = tx.query_one("SELECT EXISTS (
        SELECT 1 FROM flow_native_v1.invocation i
        LEFT JOIN flow_native_v1.write_reservation r USING (run,revision,task)
        LEFT JOIN flow_native_v1.acceptance a USING (run,revision,task)
        LEFT JOIN flow_native_v1.write_exclusion_release x ON x.hold_generation = r.generation
        LEFT JOIN flow_native_v1.dispatch_gate_seal s ON s.hold_generation = r.generation
        LEFT JOIN flow_native_v1.non_start_use u ON u.original_attempt = s.attempt
        LEFT JOIN flow_native_v1.deliberate_repeat d0 ON d0.hold_generation = r.generation
        LEFT JOIN flow_native_v1.deliberate_repeat_use du ON du.attempt = d0.attempt
        LEFT JOIN flow_native_v1.once_recovery_use ou ON ou.hold_generation = r.generation
        WHERE i.scope_count != (SELECT count(*) FROM flow_native_v1.declared_write d
            WHERE (d.run,d.revision,d.task) = (i.run,i.revision,i.task))
           OR (r.generation IS NOT NULL) != (i.scope_count > 0 AND i.epoch > 0)
           OR (r.generation IS NOT NULL AND (i.epoch != r.epoch OR i.state IN ('ready','cancelled')
               -- An ordinary once original that adopted its deliberate
               -- replacement's result counts once, through the transfer.
               OR num_nonnulls(CASE WHEN a.succeeded AND ou.hold_generation IS NULL THEN true END, x.hold_generation, u.original_attempt, du.attempt, ou.hold_generation) > 1
               OR r.released != (coalesce(a.succeeded, false) OR x.hold_generation IS NOT NULL OR u.original_attempt IS NOT NULL OR du.attempt IS NOT NULL OR ou.hold_generation IS NOT NULL)))
        UNION ALL SELECT 1 FROM flow_native_v1.write_reservation r
        JOIN flow_native_v1.declared_write d USING (run,revision,task)
        LEFT JOIN flow_native_v1.write_anchor k USING (kind,name)
        WHERE k.kind IS NULL
        UNION ALL SELECT 1 FROM flow_native_v1.write_reservation r
        JOIN flow_native_v1.declared_write d USING (run,revision,task)
        JOIN flow_native_v1.declared_write p ON p.kind = d.kind AND p.name = d.name
            AND (p.slice = d.slice OR p.slice = '' OR d.slice = '')
        JOIN flow_native_v1.write_reservation s ON (s.run,s.revision,s.task) = (p.run,p.revision,p.task)
        WHERE NOT r.released AND NOT s.released AND r.generation < s.generation
        UNION ALL SELECT 1 FROM flow_native_v1.write_exclusion_release x
        JOIN flow_native_v1.write_reservation r ON r.generation = x.release_generation
        UNION ALL SELECT 1 FROM flow_native_v1.consumption_reconciliation x
        LEFT JOIN flow_native_v1.write_reservation r ON r.generation = x.resolution_generation
        LEFT JOIN flow_native_v1.write_exclusion_release a ON a.release_generation = x.resolution_generation
        WHERE r.generation IS NOT NULL OR a.release_generation IS NOT NULL
        UNION ALL SELECT 1 FROM (
            SELECT generation FROM flow_native_v1.write_reservation
            UNION ALL SELECT release_generation FROM flow_native_v1.write_exclusion_release
            UNION ALL SELECT resolution_generation FROM flow_native_v1.consumption_reconciliation
            UNION ALL SELECT audit_generation FROM flow_native_v1.held_resolution
            UNION ALL SELECT resolution_generation FROM flow_native_v1.once_reconciliation
        ) generations
        WHERE generation > (SELECT CASE WHEN is_called THEN last_value ELSE last_value - 1 END
            FROM flow_native_v1.write_reservation_generation_seq)
    )", &[])?.try_get(0)?;
    if invalid {
        return Err(Error::Invariant);
    }
    Ok(())
}
