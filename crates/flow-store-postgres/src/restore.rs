//! Operator-only restore of a quarantined, dedicated database.

use super::*;
use flow_model::native_task::trigger_run_id;
use flow_store::native_task::local_preview::{NAMESPACE, artifact_output_contract};

impl PostgresTasks {
    /// After a successful pg_restore, disable commands on the isolated copy.
    /// Never call on the source; quarantine is required before loading the dump.
    /// Retrying with the same identity while staged is harmless.
    pub fn stage_restore(client: &mut Client, copied: &Deployment) -> Result<(), Error> {
        Self::stage_restore_inner(client, copied, false)
    }

    /// Operator variant: validate the copied history under the staging lock
    /// before changing any state. On error the copy must remain quarantined
    /// externally, even if the dump's active flag has not been changed.
    pub fn stage_restore_verified(client: &mut Client, copied: &Deployment) -> Result<(), Error> {
        Self::stage_restore_inner(client, copied, true)
    }

    fn stage_restore_inner(
        client: &mut Client,
        copied: &Deployment,
        verify: bool,
    ) -> Result<(), Error> {
        let mut tx = transaction(client)?;
        // Clear the copied flag even when the physical binding already makes
        // this copy inactive, so activation is the only way to restore authority.
        let active = lock_deployment_flag(&mut tx, copied)?;
        require_supported_restore(&mut tx, copied)?;
        if verify {
            validate_history(&mut tx, copied)?;
        }
        if active {
            tx.execute("UPDATE flow_native_v1.deployment SET active = false", &[])?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Read back the active flag for exactly the expected identity, including
    /// after an ambiguous activation response. This is not history verification.
    pub fn restore_status(client: &mut Client, expected: &Deployment) -> Result<bool, Error> {
        validate(valid_deployment(expected))?;
        let mut tx = read_transaction(client)?;
        check_format(&mut tx)?;
        let active = tx
            .query_opt(
                concat!(
                    "SELECT active AND physical_binding = ",
                    physical_binding!(),
                    " FROM flow_native_v1.deployment
                     WHERE singleton AND namespace = $1 AND incarnation = $2"
                ),
                &[&expected.namespace, &expected.incarnation],
            )?
            .ok_or(Rejection::Inactive)?
            .try_get(0)?;
        tx.commit()?;
        Ok(active)
    }

    /// Verify the retained native metadata while inactive. No external data
    /// or effects are inspected. Keep the copy isolated if this fails.
    pub fn validate_restore(client: &mut Client, copied: &Deployment) -> Result<(), Error> {
        let mut tx = transaction(client)?;
        require_staged(&mut tx, copied)?;
        validate_history(&mut tx, copied)?;
        tx.commit()?;
        Ok(())
    }

    /// Revalidate and activate the staged copy in one transaction. The caller
    /// must supply a globally fresh incarnation (allocate a random UUID) in
    /// the same namespace and ensure the old source cannot continue dispatch.
    /// A database error can mean an ambiguous commit; check the expected new
    /// identity before retrying or exposing the destination.
    pub fn activate_restore(
        client: &mut Client,
        copied: &Deployment,
        fresh: &Deployment,
    ) -> Result<(), Error> {
        validate(
            valid_deployment(fresh)
                && fresh.namespace == copied.namespace
                && fresh.incarnation != copied.incarnation,
        )?;
        let mut tx = transaction(client)?;
        require_staged(&mut tx, copied)?;
        validate_history(&mut tx, copied)?;
        if tx.execute(
            "INSERT INTO flow_native_v1.deployment_incarnation (id) VALUES ($1)
             ON CONFLICT DO NOTHING",
            &[&fresh.incarnation],
        )? == 0
        {
            return Err(Rejection::Conflict.into());
        }
        // End current dispatch authority, but retain the attempt ID, epoch,
        // worker, lease and policy revision. Already expired attempts stay so.
        tx.batch_execute(
            "UPDATE flow_native_v1.attempt SET state = 'held' WHERE state = 'active';
             UPDATE flow_native_v1.invocation SET state = 'held'
             WHERE state IN ('active', 'retry_waiting') OR (state = 'ready' AND epoch > 0);",
        )?;
        tx.execute(
            concat!(
                "UPDATE flow_native_v1.deployment
                    SET incarnation = $1, active = true, physical_binding = ",
                physical_binding!()
            ),
            &[&fresh.incarnation],
        )?;
        tx.commit()?;
        Ok(())
    }
}

/// Lock the expected deployment and return its effective authority: the
/// active flag on the physical database that installed it.
pub(super) fn lock_deployment(
    tx: &mut Transaction<'_>,
    copied: &Deployment,
) -> Result<bool, Error> {
    let (active, bound) = lock_deployment_state(tx, copied)?;
    Ok(active && bound)
}

/// Lock the expected deployment and return its stored active flag. A
/// restored copy can carry `true` while physically unbound; recovery must
/// clear (fence) that flag before validation or activation.
pub(super) fn lock_deployment_flag(
    tx: &mut Transaction<'_>,
    copied: &Deployment,
) -> Result<bool, Error> {
    Ok(lock_deployment_state(tx, copied)?.0)
}

fn lock_deployment_state(
    tx: &mut Transaction<'_>,
    copied: &Deployment,
) -> Result<(bool, bool), Error> {
    validate(valid_deployment(copied))?;
    check_format(tx)?;
    // Exclusive against every ordinary writer, not passive snapshot reads.
    let row = tx
        .query_opt(
            concat!(
                "SELECT active, physical_binding = ",
                physical_binding!(),
                " FROM flow_native_v1.deployment
                 WHERE singleton AND namespace = $1 AND incarnation = $2 FOR UPDATE"
            ),
            &[&copied.namespace, &copied.incarnation],
        )?
        .ok_or(Rejection::Inactive)?;
    Ok((row.try_get(0)?, row.try_get(1)?))
}

fn require_staged(tx: &mut Transaction<'_>, copied: &Deployment) -> Result<(), Error> {
    let active = lock_deployment_flag(tx, copied)?;
    require_supported_restore(tx, copied)?;
    if active {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

fn require_supported_restore(tx: &mut Transaction<'_>, copied: &Deployment) -> Result<(), Error> {
    if placement::read_head_state(tx)?.owned_domains
        || ordinary_deferral::has_evidence(tx)?
        || outbox::local_history_bound(tx)?
        || ordered_consumption::present(tx)?
        || preview_materialization::has_route(tx)?
        || ordinary_object::blocks_restore(tx)?
        || local_preview::stock_named::present(tx)?
        || ordinary_assets::present(tx)?
    {
        return Err(Error::UnsupportedFormat);
    }
    PostgresTasks::require_unlinked_preview_restore(tx)?;
    // Generic SQL restore has no coordinated recovery protocol for the local
    // CAS. The pinned route, not the presence of accepted bytes, is decisive.
    if (copied.namespace == NAMESPACE || local_preview::has_marker(tx)?)
        && tx
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM flow_native_v1.invocation
                                WHERE output_contract = $1 OR (run = $2 AND named_only))",
                &[
                    &artifact_output_contract(),
                    &flow_store::native_task::local_preview::RUN,
                ],
            )?
            .try_get::<_, bool>(0)?
    {
        return Err(Error::UnsupportedFormat);
    }
    Ok(())
}

pub(super) fn validate_task_history(
    tx: &mut Transaction<'_>,
    copied: &Deployment,
) -> Result<(), Error> {
    validate_task_history_in(tx, copied, false)
}

pub(super) fn validate_checkpoint_preview_history(
    tx: &mut Transaction<'_>,
    copied: &Deployment,
) -> Result<(), Error> {
    validate_task_history_in(tx, copied, true)
}

fn validate_task_history_in(
    tx: &mut Transaction<'_>,
    copied: &Deployment,
    checkpoint_preview: bool,
) -> Result<(), Error> {
    if !tx
        .query_one(
            include_str!("restore.sql"),
            &[&copied.incarnation, &checkpoint_preview],
        )?
        .try_get::<_, bool>(0)?
    {
        return Err(Error::Invariant);
    }
    worker_checkpoint::validate_history(tx, copied)?;
    lifecycle::validate_history(tx)?;
    Ok(())
}

fn validate_history(tx: &mut Transaction<'_>, copied: &Deployment) -> Result<(), Error> {
    validate_task_history(tx, copied)?;
    catalog_task::validate_schedule_history(tx, &copied.namespace)?;

    // Check native trigger identities and typed references using the same
    // decoders as live commands. Cursor pages bound client memory.
    tx.batch_execute(
        "DECLARE restored_intents NO SCROLL CURSOR FOR
           SELECT i.trigger_key, i.request_key, i.payload, i.pending, r.run_id, s.trigger_key IS NOT NULL
           FROM flow_native_v1.trigger_request_intent i
           LEFT JOIN flow_native_v1.trigger_logical_run r USING (trigger_key, request_key)
           LEFT JOIN flow_native_v1.daily_schedule_registration s USING (trigger_key)",
    )?;
    loop {
        let rows = tx.query("FETCH FORWARD 64 FROM restored_intents", &[])?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            let trigger: &str = row.try_get(0)?;
            let request = TriggerRequest {
                key: row.try_get(1)?,
                payload: row.try_get(2)?,
            };
            let pending: bool = row.try_get(3)?;
            let run: Option<&str> = row.try_get(4)?;
            if !request.is_valid() || !valid_key(trigger) {
                return Err(Error::Invariant);
            }
            if row.try_get::<_, bool>(5)? {
                // Already checked against the separate admission order above.
                continue;
            }
            let Some(run) = run else {
                if !pending {
                    return Err(Error::Invariant);
                }
                continue;
            };
            if trigger_run_id(&copied.namespace, trigger, &request.key).as_deref() != Some(run) {
                return Err(Error::Invariant);
            }
            let has_task: bool = tx
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM flow_native_v1.invocation WHERE run = $1)",
                    &[&run],
                )?
                .try_get(0)?;
            if has_task || !pending && request.catalog_cut()?.is_some() {
                let digest = request.catalog_cut()?.ok_or(Error::Invariant)?;
                let task = catalog_task::CatalogInvocation::load(tx, run, digest)?
                    .ok_or(Error::Invariant)?;
                match task.is_persisted(tx) {
                    Ok(true) => (),
                    Ok(false) | Err(Error::Rejected(_)) => return Err(Error::Invariant),
                    Err(other) => return Err(other),
                }
            }
        }
    }
    tx.batch_execute("CLOSE restored_intents;
        DECLARE restored_cuts NO SCROLL CURSOR FOR
        SELECT digest, task, definition, inputs, output_contract FROM flow_native_v1.catalog_task_cut")?;
    loop {
        let rows = tx.query("FETCH FORWARD 64 FROM restored_cuts", &[])?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            let cut = CatalogTaskCut {
                task: row.try_get(1)?,
                definition: row.try_get(2)?,
                inputs: row.try_get(3)?,
                output_contract: row.try_get(4)?,
            };
            if cut.digest().as_deref() != Some(row.try_get(0)?)
                || materialization::is_late_pin(&cut.output_contract)
            {
                return Err(Error::Invariant);
            }
        }
    }
    tx.batch_execute("CLOSE restored_cuts")?;
    ordinary_retry::validate_restore(tx, copied)?;
    checkpoint::validate_capture_history(tx)?;
    bundle::validate_history(tx, &copied.namespace)?;
    write_scope::validate_history(tx)?;
    hold::validate_release_history(tx, &copied.namespace)?;
    protected::validate_history(tx, &copied.namespace)?;
    once::validate_history(tx, &copied.namespace)?;
    once_recovery::validate_history(tx, &copied.namespace)?;
    preview_once::validate_history(tx, copied)?;
    non_start::validate_history(tx, &copied.namespace)?;
    repeat::validate_history(tx, &copied.namespace)?;
    held_resolution::validate_history(tx, &copied.namespace)?;
    consumption::validate_history(tx, &copied.namespace)?;
    reconciliation::validate_history(tx, &copied.namespace)?;
    retention_gap::validate_history(tx, &copied.namespace)?;
    plan_approval::validate_history(tx, &copied.namespace)?;
    Ok(())
}
