//! Passive catalog selection over a single native read transaction.
use super::*;
#[cfg(target_os = "linux")]
use flow_model::native_history::{ObjectPin, OutcomeBatch};
use flow_model::{native_hold::HoldReason, protected_admission::MAX_WRITE_SCOPES};
use flow_store::native_task::{
    CatalogAcceptedRun, CatalogAcceptedTask, CatalogSuppliedInputSelection, CatalogSuppliedInputs,
    MAX_CATALOG_BATCHES, MAX_CATALOG_INVOCATIONS, local_preview::valid_preview_asset_key,
};
use std::collections::BTreeSet;

mod checked;
mod ordered;
#[cfg(target_os = "linux")]
mod workspace;
pub use ordered::{CatalogOrderedPoint, CatalogOrderedRead, CatalogOrderedSelection};

const MAX: i64 = 64;

#[cfg(target_os = "linux")]
type ArchiveSelection<'a> = (&'a str, &'a [(String, ObjectPin)]);

impl PostgresTasks {
    /// Read acceptance and unresolved recovery evidence for one exact invocation
    /// in the expected active snapshot. `None` means the invocation is absent;
    /// absent hold evidence does not imply settlement, physical stop, or permission.
    /// The caller owns authentication and timeouts. The special preview
    /// materialization route remains on the accepted-run API.
    pub fn read_catalog_invocation(
        client: &mut Client,
        deployment: &Deployment,
        id: &InvocationId,
    ) -> Result<Option<CatalogInvocationEvidence>, Error> {
        validate(
            valid_deployment(deployment) && id.is_valid() && id.run != preview_materialization::RUN,
        )?;
        let mut tx = read_transaction(client)?;
        let captured_at = pin(&mut tx, deployment)?;
        let result = invocation_at(&mut tx, deployment, id, captured_at)?;
        tx.commit()?;
        Ok(result)
    }

    /// Read at most 64 accepted tasks and 64 total attempts for one exact run,
    /// plus up to four requested accepted preview materializations. Refuses
    /// missing evidence or overflow. The caller owns connection authentication
    /// and timeouts. No CAS, deployment mutations, or reusable watermark.
    pub fn read_accepted_catalog_run(
        client: &mut Client,
        deployment: &Deployment,
        run: &str,
        assets: &[String],
    ) -> Result<CatalogAcceptedRun, Error> {
        Self::read_catalog_export(client, deployment, run, assets, &[]).map(|(read, _)| read)
    }

    /// Internal static-catalog capture, not a public export or authority to
    /// publish. Select exact, strictly sorted same-run invocation IDs (up
    /// to 64) alongside the bounded accepted run. Named preview assets can
    /// still be read, but the preview materialization run has no point route.
    /// Returned points follow input order; `None` is an exact miss. Refuse
    /// the whole cut on inconsistent evidence. No archive or observation join.
    #[doc(hidden)]
    pub fn read_catalog_export(
        client: &mut Client,
        deployment: &Deployment,
        run: &str,
        assets: &[String],
        invocations: &[InvocationId],
    ) -> Result<(CatalogAcceptedRun, Vec<Option<CatalogInvocationEvidence>>), Error> {
        validate(
            valid_deployment(deployment)
                && valid_key(run)
                && assets.len() <= 4
                && (assets.is_empty()
                    || run == flow_store::native_task::preview_materialization::RUN)
                && assets.iter().all(|asset| valid_preview_asset_key(asset))
                && invocations.len() <= MAX_CATALOG_INVOCATIONS
                && invocations.iter().all(|id| {
                    id.is_valid() && id.run == run && id.run != preview_materialization::RUN
                })
                && invocations.windows(2).all(|ids| ids[0] < ids[1]),
        )?;
        let mut tx = read_transaction(client)?;
        let captured_at = pin(&mut tx, deployment)?;
        let result = read_at(&mut tx, deployment, run, assets, captured_at)?;
        let points = export_points_at(&mut tx, &result, invocations)?;
        tx.commit()?;
        Ok((result, points))
    }

    /// Capture the selected three-task scalar materialization and its
    /// supplied-input receipts alongside the same snapshot's accepted run.
    #[doc(hidden)]
    pub fn read_catalog_export_with_supplied_inputs(
        client: &mut Client,
        deployment: &Deployment,
        run: &str,
        asset: &str,
        selection: &CatalogSuppliedInputSelection,
    ) -> Result<(CatalogAcceptedRun, CatalogSuppliedInputs), Error> {
        validate(
            valid_deployment(deployment)
                && run == preview_materialization::RUN
                && valid_preview_asset_key(asset)
                && selection.is_valid(),
        )?;
        let mut tx = read_transaction(client)?;
        let captured_at = pin(&mut tx, deployment)?;
        // Read only the accepted run here; the exact selector below verifies
        // the one asset (including the named input pins) once in this cut.
        let mut read = read_at(&mut tx, deployment, run, &[], captured_at)?;
        let [report] = preview_materialization::catalog_materialization_reports(
            &mut tx,
            deployment,
            &[asset.into()],
        )?
        .try_into()
        .map_err(|_| Error::Invariant)?;
        let supplied = CatalogSuppliedInputs::from_materialization(
            &read,
            run,
            asset,
            &selection.materialization,
            &selection.commit,
            report,
        )
        .map_err(|_| Rejection::Conflict)?;
        read.assets
            .push((asset.into(), selection.materialization.clone()));
        tx.commit()?;
        Ok((read, supplied))
    }

    /// Select one configured JSON DATA ancestry root, stock named JSON
    /// consumer or its exact linked target alongside its accepted run in the
    /// same snapshot. A receipt origin pin selects only a fresh inactive
    /// stock named JSON copy. An explicit inactive linked selection keeps
    /// the original target incarnation and verifies settled metadata only.
    #[cfg(target_os = "linux")]
    #[doc(hidden)]
    pub fn read_catalog_export_with_ordinary_ancestry(
        client: &mut Client,
        deployment: &Deployment,
        root: &InvocationId,
        attempt: &str,
        scope: flow_store::native_task::CatalogAncestryScope<'_>,
    ) -> Result<
        (
            CatalogAcceptedRun,
            flow_store::native_task::OrdinaryAncestry,
        ),
        Error,
    > {
        use flow_store::native_task::CatalogAncestryScope::*;
        validate(
            valid_deployment(deployment)
                && root.is_valid()
                && root.run == flow_store::native_task::local_preview::RUN
                && valid_digest(&root.revision)
                && valid_key(attempt)
                && match scope {
                    Active => true,
                    InactiveLinked(pin) | InactivePlacedNamed(pin) => pin == deployment.incarnation,
                    PassiveNamedCopy(pin) => valid_key(pin) && pin != deployment.incarnation,
                },
        )?;
        let mut tx = read_transaction(client)?;
        let captured_at = pin_deployment(&mut tx, deployment, matches!(scope, Active))?;
        match scope {
            Active => {
                local_preview::require_preview_server(&mut tx)?;
                local_preview::require_preview(&mut tx, deployment)?;
            }
            InactiveLinked(_) => {
                local_preview::validate_inactive_named_link_metadata(&mut tx, deployment)?
            }
            InactivePlacedNamed(_) => {
                local_preview::validate_inactive_placed_named_metadata(&mut tx, deployment)?
            }
            PassiveNamedCopy(_) => (),
        }
        let read = read_at(&mut tx, deployment, &root.run, &[], captured_at)?;
        let ancestry = if let PassiveNamedCopy(origin) = scope {
            local_preview::read_passive_named_ancestry_at(
                &mut tx, deployment, origin, root, attempt, &read,
            )?
        } else {
            local_preview::read_ordinary_ancestry_at(
                &mut tx,
                deployment,
                &root.task,
                attempt,
                Some((root, &read)),
                matches!(scope, InactivePlacedNamed(_)),
            )?
        };
        let ancestry = if matches!(scope, InactiveLinked(_)) {
            ancestry.with_inactive_linked_target()?
        } else {
            ancestry
        };
        tx.commit()?;
        Ok((read, ancestry))
    }

    /// Select pre-acknowledged batches, accepted run and exact invocation points
    /// from the same snapshot. The caller separately verifies the local objects
    /// behind the checked archive binding before publishing anything.
    #[cfg(target_os = "linux")]
    #[doc(hidden)]
    pub fn read_catalog_export_with_archive(
        client: &mut Client,
        deployment: &Deployment,
        run: &str,
        archive_binding: &str,
        batches: &[(String, ObjectPin)],
        invocations: &[InvocationId],
    ) -> Result<(CatalogAcceptedRun, Vec<Option<CatalogInvocationEvidence>>), Error> {
        validate(
            valid_deployment(deployment)
                && valid_key(run)
                && run != preview_materialization::RUN
                && valid_digest(archive_binding)
                && (1..=MAX_CATALOG_BATCHES).contains(&batches.len())
                && batches.iter().all(|(id, _)| valid_digest(id))
                && batches.windows(2).all(|pair| pair[0].0 < pair[1].0)
                && invocations.len() <= MAX_CATALOG_INVOCATIONS
                && invocations.iter().all(|id| id.is_valid() && id.run == run)
                && invocations.windows(2).all(|ids| ids[0] < ids[1]),
        )?;
        let mut tx = read_transaction(client)?;
        let captured_at = pin(&mut tx, deployment)?;
        outbox::require_archive_binding(&mut tx, deployment, archive_binding)?;
        let mut read = read_at(&mut tx, deployment, run, &[], captured_at)?;
        let prior_commits: BTreeSet<_> = read
            .tasks
            .iter()
            .map(|task| &task.receipt.completion)
            .filter(|completion| &completion.fence.deployment != deployment)
            .map(|completion| completion.commit.as_str())
            .collect();
        let mut acknowledged = Vec::with_capacity(batches.len());
        for (id, manifest) in batches {
            let batch = acknowledged_catalog_batch(&mut tx, deployment, run, id, manifest)?;
            validate(
                batch
                    .events
                    .iter()
                    .all(|event| !prior_commits.contains(event.event_id.as_str())),
            )?;
            acknowledged.push(batch);
        }
        read.attach_acknowledged_archives(acknowledged)
            .map_err(|_| Rejection::Conflict)?;
        let points = export_points_at(&mut tx, &read, invocations)?;
        tx.commit()?;
        Ok((read, points))
    }

    /// Check the exact archive selections of two or three chain-verified roots
    /// in one SELECT-only snapshot. Does not reevaluate mutable catalog points.
    #[cfg(target_os = "linux")]
    #[doc(hidden)]
    pub fn read_catalog_archive_retention(
        client: &mut Client,
        deployment: &Deployment,
        binding: &str,
        generations: &[ArchiveSelection<'_>],
    ) -> Result<Vec<Vec<OutcomeBatch>>, Error> {
        validate(
            valid_deployment(deployment)
                && valid_digest(binding)
                && (2..=3).contains(&generations.len()),
        )?;
        let mut tx = read_transaction(client)?;
        pin(&mut tx, deployment)?;
        outbox::require_archive_binding(&mut tx, deployment, binding)?;
        let mut retained = Vec::with_capacity(generations.len());
        for &(run, pins) in generations {
            validate(
                valid_key(run)
                    && run != preview_materialization::RUN
                    && (1..=MAX_CATALOG_BATCHES).contains(&pins.len())
                    && pins.windows(2).all(|pair| pair[0].0 < pair[1].0),
            )?;
            let mut batches = Vec::with_capacity(pins.len());
            for (id, manifest) in pins {
                batches.push(acknowledged_catalog_batch(
                    &mut tx, deployment, run, id, manifest,
                )?);
            }
            retained.push(batches);
        }
        tx.commit()?;
        Ok(retained)
    }
}

#[cfg(target_os = "linux")]
fn acknowledged_catalog_batch(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    run: &str,
    id: &str,
    manifest: &ObjectPin,
) -> Result<OutcomeBatch, Error> {
    let batch = outbox::load_batch(tx, &deployment.namespace, id)?.ok_or(Rejection::Conflict)?;
    validate(
        &batch.source == deployment
            && batch.manifest.as_ref() == Some(manifest)
            && batch.events.iter().all(|event| event.invocation.run == run),
    )?;
    Ok(batch)
}

fn export_points_at(
    tx: &mut Transaction<'_>,
    read: &CatalogAcceptedRun,
    invocations: &[InvocationId],
) -> Result<Vec<Option<CatalogInvocationEvidence>>, Error> {
    invocations
        .iter()
        .map(|id| {
            // Use the independently checked current-epoch/hold point read,
            // then require full receipt parity with the accepted-run read.
            let point = invocation_at(tx, &read.deployment, id, read.captured_at)?;
            let accepted = read
                .tasks
                .iter()
                .map(|task| &task.receipt)
                .find(|receipt| &receipt.completion.fence.invocation == id);
            if accepted != point.as_ref().and_then(|point| point.accepted.as_ref()) {
                return Err(Error::Invariant);
            }
            Ok(point)
        })
        .collect()
}

fn invocation_at(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    id: &InvocationId,
    captured_at: u64,
) -> Result<Option<CatalogInvocationEvidence>, Error> {
    let Some(row) = tx.query_opt(include_str!("catalog_invocation.sql"), &params(id))? else {
        return Ok(None);
    };
    let state: &str = row.try_get("invocation_state")?;
    let epoch: i64 = row.try_get("epoch")?;
    let retry_safe: bool = row.try_get("retry_safe")?;
    let attempt: Option<String> = row.try_get("id")?;
    let attempt_state: Option<&str> = row.try_get("attempt_state")?;
    let commit: Option<&str> = row.try_get("commit_id")?;
    // Match the native terminal-state predicates against the current epoch,
    // not any prior attempt or the absence of an acceptance receipt alone.
    let consistent = match (state, attempt_state) {
        ("ready" | "cancelled", None) => epoch == 0,
        ("ready", Some("expired")) => retry_safe,
        ("active", Some("active")) | ("retry_waiting", Some("retry_scheduled")) => true,
        ("held" | "cancel_held", Some("held" | "retry_scheduled")) => true,
        ("held" | "cancel_held", Some("expired")) => retry_safe,
        ("complete", Some("complete")) => true,
        _ => false,
    };
    if !consistent
        || (epoch > 0) != attempt.is_some()
        || attempt.as_deref().is_some_and(|key| !valid_key(key))
        || (state == "complete") != commit.is_some()
    {
        return Err(Error::Invariant);
    }
    if let Some(commit) = commit
        && (!valid_key(commit)
            || row.try_get::<_, Option<&str>>("accepted_attempt")? != attempt.as_deref()
            || row.try_get::<_, Option<&str>>("deployment")?.is_none())
    {
        return Err(Error::Invariant);
    }
    let scope_count: i32 = row.try_get("scope_count")?;
    let generation: Option<i64> = row.try_get("generation")?;
    let released: Option<bool> = row.try_get("released")?;
    let resolutions: i32 = row.try_get("resolutions")?;
    if !(0..=MAX_WRITE_SCOPES as i32).contains(&scope_count)
        || (scope_count > 0 && epoch > 0) != generation.is_some()
        || generation.is_some_and(|g| g <= 0)
        || (generation.is_some()
            && (row.try_get::<_, Option<i64>>("reservation_epoch")? != Some(epoch)
                || epoch != 1
                || retry_safe
                || matches!(state, "ready" | "retry_waiting" | "cancelled")
                || (matches!(state, "held" | "cancel_held") && attempt_state != Some("held"))
                || resolutions > 1
                || released != Some(resolutions == 1)
                || (state == "active" && released == Some(true))))
    {
        return Err(Error::Invariant);
    }
    let reason = match state {
        "held" => Some(HoldReason::PriorDispatchUnresolved),
        "cancel_held" => Some(HoldReason::CancelledAfterAdmission),
        "complete" if released == Some(false) => {
            if row.try_get::<_, Option<bool>>("succeeded")? != Some(false) {
                return Err(Error::Invariant);
            }
            Some(HoldReason::AcceptedFailure {
                commit: commit.ok_or(Error::Invariant)?.into(),
            })
        }
        _ => None,
    };
    let recovery_hold = match (reason, generation, released) {
        (Some(reason), None, None) => Some(CatalogRecoveryHold::Unscoped {
            attempt: attempt.ok_or(Error::Invariant)?,
            epoch,
            reason,
        }),
        (Some(reason), Some(generation), Some(false)) => {
            let hold =
                hold::details(tx, &deployment.namespace, id, false)?.ok_or(Error::Invariant)?;
            if hold.summary.invocation != *id
                || Some(hold.summary.attempt.as_str()) != attempt.as_deref()
                || hold.summary.epoch != epoch
                || hold.summary.generation != generation
                || hold.summary.reason != reason
            {
                return Err(Error::Invariant);
            }
            Some(CatalogRecoveryHold::Scoped(hold))
        }
        _ => None,
    };
    let accepted = if commit.is_some() {
        let receipt = receipt(row, &deployment.namespace);
        if !valid_fence(&receipt.completion.fence) || !valid_digest(&receipt.completion.outcome) {
            return Err(Error::Invariant);
        }
        Some(receipt)
    } else {
        None
    };
    Ok(Some(CatalogInvocationEvidence {
        invocation: id.clone(),
        captured_at,
        accepted,
        recovery_hold,
    }))
}

fn pin(tx: &mut Transaction<'_>, deployment: &Deployment) -> Result<u64, Error> {
    pin_deployment(tx, deployment, true)
}

fn pin_deployment(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    active: bool,
) -> Result<u64, Error> {
    check_format(tx)?;
    // Active reads need effective authority: the stored flag on the physical
    // database that installed it. Inactive reads need the stored flag cleared,
    // as passive validation does. A logical reload that still stores `active`
    // is neither until it is explicitly deactivated.
    if tx
        .query_opt(
            concat!(
                "SELECT 1 FROM flow_native_v1.deployment
                 WHERE singleton AND namespace = $1 AND incarnation = $2
                   AND CASE WHEN $3 THEN active AND physical_binding = ",
                physical_binding!(),
                " ELSE NOT active END"
            ),
            &[&deployment.namespace, &deployment.incarnation, &active],
        )?
        .is_none()
    {
        return Err(Rejection::Inactive.into());
    }
    Ok(u64::try_from(clock_ms(tx)?).map_err(|_| Error::Invariant)? / 1000)
}

fn read_at(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    run: &str,
    assets: &[String],
    captured_at: u64,
) -> Result<CatalogAcceptedRun, Error> {
    // The acceptance unique key starts with run. Neither this query nor the
    // point receipt query selects bundle, consumption or other payloads.
    let commits = tx.query(
        "SELECT commit_id FROM flow_native_v1.acceptance WHERE run = $1
        ORDER BY revision, task LIMIT $2",
        &[&run, &(MAX + 1)],
    )?;
    validate(!commits.is_empty() && commits.len() as i64 <= MAX)?;
    let mut tasks = Vec::new();
    let mut remaining = MAX;
    for row in commits {
        let commit: String = row.try_get(0)?;
        if !valid_key(&commit) {
            return Err(Error::Invariant);
        }
        let row = tx.query_opt("SELECT ac.run, ac.revision, ac.task, a.worker, a.id, a.epoch,
                w.deployment, ac.commit_id, ac.succeeded, ac.outcome
            FROM flow_native_v1.acceptance ac
            JOIN flow_native_v1.attempt a ON (a.run,a.revision,a.task,a.id) = (ac.run,ac.revision,ac.task,ac.attempt)
            JOIN flow_native_v1.worker w ON w.incarnation = a.worker
            WHERE ac.commit_id = $1 AND a.state = 'complete'", &[&commit])?.ok_or(Error::Invariant)?;
        let receipt = receipt(row, &deployment.namespace);
        let c = &receipt.completion;
        let id = &c.fence.invocation;
        if id.run != run || !valid_fence(&c.fence) || !valid_digest(&c.outcome) {
            return Err(Error::Invariant);
        }
        let rows = tx.query(
            "SELECT id, state, epoch FROM flow_native_v1.attempt
            WHERE (run,revision,task) = ($1,$2,$3) ORDER BY epoch LIMIT $4",
            &[&id.run, &id.revision, &id.task, &(remaining + 1)],
        )?;
        validate(rows.len() as i64 <= remaining)?;
        remaining -= rows.len() as i64;
        let mut attempts = Vec::new();
        for (i, row) in rows.iter().enumerate() {
            let key: String = row.try_get(0)?;
            let state: &str = row.try_get(1)?;
            let epoch: i64 = row.try_get(2)?;
            if !valid_key(&key) || epoch != i as i64 + 1 {
                return Err(Error::Invariant);
            }
            let status = if i + 1 == rows.len() {
                if key != c.fence.attempt || epoch != c.fence.epoch || state != "complete" {
                    return Err(Error::Invariant);
                }
                if c.status == OutcomeStatus::Succeeded {
                    "accepted success"
                } else {
                    "accepted failure"
                }
            } else {
                match state {
                    "expired" | "held" => state,
                    "retry_scheduled" => "retry_failed",
                    _ => return Err(Error::Invariant),
                }
            };
            attempts.push((key, status.to_owned()));
        }
        if attempts.is_empty() {
            return Err(Error::Invariant);
        }
        tasks.push(CatalogAcceptedTask { receipt, attempts });
    }
    let mut selected = Vec::new();
    if !assets.is_empty() {
        for report in
            preview_materialization::catalog_materialization_reports(tx, deployment, assets)?
        {
            let evidence = report
                .materialization
                .as_ref()
                .or_else(|| report.materializations.as_ref()?.get(&report.asset))
                .or_else(|| {
                    report
                        .mixed_outputs
                        .as_ref()?
                        .materialized
                        .get(&report.asset)
                })
                .ok_or(Rejection::Conflict)?;
            if !tasks.iter().any(|task| {
                task.receipt.completion.commit == evidence.commit
                    && task.receipt.completion.status == OutcomeStatus::Succeeded
            }) {
                return Err(Error::Invariant);
            }
            selected.push((report.asset, evidence.id.clone()));
        }
    }
    Ok(CatalogAcceptedRun {
        deployment: deployment.clone(),
        captured_at,
        tasks,
        assets: selected,
        archives: Vec::new(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use flow_model::identity::blob_digest;
    use flow_model::native_hold::StoppedAndAssessed;
    use flow_model::protected_admission::{StableKey, WriteScope, WriteSet};
    use flow_store::{
        native_artifacts::LocalArtifacts,
        native_task::{
            local_preview::NAMESPACE,
            preview_materialization::{PreviewMaterialization, RUN},
        },
    };
    use postgres::{Config, NoTls};
    use std::{
        path::Path,
        time::{Duration, Instant},
    };

    fn connect(database: &str) -> Client {
        Config::new()
            .host_path(
                std::env::var_os("CATALOG_PG_SOCKET").expect("dedicated local fixture socket"),
            )
            .user("postgres")
            .dbname(database)
            .connect_timeout(Duration::from_secs(4))
            .options("-c statement_timeout=10000 -c lock_timeout=2000")
            .connect(NoTls)
            .unwrap()
    }

    #[test]
    #[ignore = "requires fresh catalog_holds database on a dedicated PostgreSQL fixture"]
    fn catalog_postgres_exact_invocation_recovery_evidence() {
        let deployment = Deployment {
            namespace: "catalog-test".into(),
            incarnation: "catalog-incarnation".into(),
        };
        let mut setup = connect("catalog_holds");
        PostgresTasks::initialize(&mut setup, &deployment).unwrap();
        setup
            .batch_execute(
                "CREATE ROLE catalog_hold_reader NOLOGIN;
            GRANT USAGE ON SCHEMA flow_native_v1 TO catalog_hold_reader;
            -- Only the hold relations: no history-only table (once reconciliation).
            GRANT SELECT ON flow_native_v1.deployment, flow_native_v1.attempt,
                flow_native_v1.worker, flow_native_v1.acceptance, flow_native_v1.invocation,
                flow_native_v1.write_reservation, flow_native_v1.write_exclusion_release,
                flow_native_v1.dispatch_gate_seal, flow_native_v1.non_start_use,
                flow_native_v1.deliberate_repeat, flow_native_v1.deliberate_repeat_use,
                flow_native_v1.once_recovery_use, flow_native_v1.declared_write
                TO catalog_hold_reader",
            )
            .unwrap();
        let mut reader = connect("catalog_holds");
        reader
            .batch_execute("SET ROLE catalog_hold_reader")
            .unwrap();
        let mut writer =
            PostgresTasks::attach(connect("catalog_holds"), deployment.clone()).unwrap();
        let worker = writer.register_worker("worker").unwrap();
        let writes = WriteSet::new(
            StableKey::new(&deployment.namespace).unwrap(),
            &[WriteScope::Resource(StableKey::new("sink").unwrap())],
        )
        .unwrap();
        let mut invocation = Invocation {
            id: InvocationId {
                run: "selected".into(),
                revision: "rev".into(),
                task: "scoped".into(),
            },
            definition: blob_digest(b"def"),
            inputs: blob_digest(b"inputs"),
            output_contract: blob_digest(b"outputs"),
            loss_policy: LossPolicy::Hold,
        };
        let scoped = invocation.id.clone();
        writer.submit_scoped(&invocation, &writes).unwrap();
        let fence = writer
            .claim(&scoped, &worker, 60_000)
            .unwrap()
            .unwrap()
            .fence;
        invocation.id.task = "unscoped".into();
        let unscoped = &invocation.id;
        writer.submit(&invocation).unwrap();
        let other_fence = writer
            .claim(unscoped, &worker, 60_000)
            .unwrap()
            .unwrap()
            .fence;
        assert_eq!(
            writer.cancel(unscoped).unwrap(),
            Cancellation::HeldForRecovery
        );

        let mut tx = read_transaction(&mut reader).unwrap();
        let at = pin(&mut tx, &deployment).unwrap();
        assert_eq!(
            tx.query_one("SHOW transaction_read_only", &[])
                .unwrap()
                .get::<_, &str>(0),
            "on"
        );
        let completion = Completion {
            fence,
            commit: "failed".into(),
            status: OutcomeStatus::Failed,
            outcome: blob_digest(b"result"),
        };
        let receipt = writer.complete(&completion).unwrap();
        let pinned = invocation_at(&mut tx, &deployment, &scoped, at)
            .unwrap()
            .unwrap();
        assert!(pinned.accepted.is_none() && pinned.recovery_hold.is_none());
        tx.commit().unwrap();
        let read = |reader: &mut Client, id: &InvocationId| {
            PostgresTasks::read_catalog_invocation(reader, &deployment, id)
        };
        let actual = read(&mut reader, &scoped).unwrap().unwrap();
        let expected = writer.inspect_hold(&scoped).unwrap().unwrap();
        assert_eq!(
            expected.summary.reason,
            HoldReason::AcceptedFailure {
                commit: completion.commit
            }
        );
        assert_eq!(expected.writes, writes);
        assert_eq!(actual.accepted.as_ref(), Some(&receipt));
        assert_eq!(
            actual.recovery_hold,
            Some(CatalogRecoveryHold::Scoped(expected.clone()))
        );
        let other = read(&mut reader, unscoped).unwrap().unwrap();
        assert_eq!(other.accepted, None);
        assert_eq!(
            other.recovery_hold,
            Some(CatalogRecoveryHold::Unscoped {
                attempt: other_fence.attempt,
                epoch: other_fence.epoch,
                reason: HoldReason::CancelledAfterAdmission,
            })
        );
        let miss = InvocationId {
            revision: "different-rev".into(),
            ..scoped.clone()
        };
        assert!(read(&mut reader, &miss).unwrap().is_none());
        let ids = [miss, scoped.clone(), unscoped.clone()];
        let export = |reader: &mut Client, ids: &[InvocationId]| {
            PostgresTasks::read_catalog_export(reader, &deployment, &scoped.run, &[], ids)
        };
        for bad in [
            vec![InvocationId {
                task: "*".into(),
                ..scoped.clone()
            }],
            vec![InvocationId {
                run: "another-run".into(),
                ..scoped.clone()
            }],
            vec![scoped.clone(), scoped.clone()],
            vec![unscoped.clone(), scoped.clone()],
            (0..=MAX_CATALOG_INVOCATIONS)
                .map(|i| InvocationId {
                    task: format!("task-{i:02}"),
                    ..scoped.clone()
                })
                .collect(),
        ] {
            assert!(matches!(
                export(&mut reader, &bad),
                Err(Error::Rejected(Rejection::Invalid))
            ));
        }
        let wrong = Deployment {
            incarnation: "wrong".into(),
            ..deployment.clone()
        };
        assert!(matches!(
            PostgresTasks::read_catalog_invocation(&mut reader, &wrong, &scoped),
            Err(Error::Rejected(Rejection::Inactive))
        ));
        assert!(matches!(
            PostgresTasks::read_catalog_export(&mut reader, &wrong, &scoped.run, &[], &ids),
            Err(Error::Rejected(Rejection::Inactive))
        ));
        // A release bit without any native resolution is inconsistent, not a miss.
        assert_eq!(
            setup
                .execute(
                    "UPDATE flow_native_v1.write_reservation SET released = true
            WHERE (run, revision, task) = ($1, $2, $3)",
                    &params(&scoped)
                )
                .unwrap(),
            1
        );
        assert!(matches!(read(&mut reader, &scoped), Err(Error::Invariant)));
        assert!(matches!(export(&mut reader, &ids), Err(Error::Invariant)));
        setup
            .execute(
                "UPDATE flow_native_v1.write_reservation SET released = false
            WHERE (run, revision, task) = ($1, $2, $3)",
                &params(&scoped),
            )
            .unwrap();
        // Hold the accepted-run half of the cut open on a SELECT-only
        // connection while the audited native release commits independently.
        let mut tx = read_transaction(&mut reader).unwrap();
        let at = pin(&mut tx, &deployment).unwrap();
        let mut accepted_cut = read_at(&mut tx, &deployment, &scoped.run, &[], at).unwrap();
        assert_eq!(accepted_cut.tasks.len(), 1);
        assert_eq!(accepted_cut.tasks[0].receipt, receipt);
        writer
            .release_stopped_and_assessed(
                &StoppedAndAssessed {
                    deployment: deployment.clone(),
                    hold: expected.clone(),
                    actor: StableKey::new("fixture-operator").unwrap(),
                    reason: StableKey::new("fixture-assessed").unwrap(),
                    evidence: blob_digest(b"fixture-evidence"),
                },
                |_| true,
            )
            .unwrap();
        let prior = export_points_at(&mut tx, &accepted_cut, &ids).unwrap();
        let [None, Some(held), Some(other_held)] = prior.as_slice() else {
            panic!("expected exact miss and two exact holds");
        };
        assert_eq!(held.captured_at, at);
        assert_eq!(held.accepted.as_ref(), Some(&receipt));
        assert_eq!(
            held.recovery_hold,
            Some(CatalogRecoveryHold::Scoped(expected))
        );
        assert_eq!(other_held.recovery_hold, other.recovery_hold);
        // Exercise the independent agreement check even when both halves
        // would be well-formed in isolation.
        accepted_cut.tasks[0].receipt.completion.outcome = blob_digest(b"wrong result");
        assert!(matches!(
            export_points_at(&mut tx, &accepted_cut, &ids),
            Err(Error::Invariant)
        ));
        tx.commit().unwrap();
        let (fresh, released) = export(&mut reader, &ids).unwrap();
        let [None, Some(point), Some(other_point)] = released.as_slice() else {
            panic!("expected same exact selection after release");
        };
        assert_eq!(fresh.tasks[0].receipt, receipt);
        assert_eq!(point.captured_at, fresh.captured_at);
        assert_eq!(point.accepted, held.accepted);
        assert!(point.recovery_hold.is_none());
        assert_eq!(other_point.recovery_hold, other.recovery_hold);
    }

    #[test]
    #[ignore = "requires two fresh databases on a dedicated PostgreSQL 16.4 fixture"]
    fn catalog_postgres_pins_acceptance_and_reads_exact_materialization() {
        let mut reader = connect("catalog_tasks");
        assert_eq!(
            reader
                .query_one("SHOW server_version_num", &[])
                .unwrap()
                .get::<_, String>(0),
            "160004"
        );
        let deployment = Deployment {
            namespace: "catalog-test".into(),
            incarnation: "catalog-incarnation".into(),
        };
        let mut setup = connect("catalog_tasks");
        PostgresTasks::initialize(&mut setup, &deployment).unwrap();
        setup.batch_execute("CREATE ROLE catalog_reader LOGIN; GRANT USAGE ON SCHEMA flow_native_v1 TO catalog_reader;
            GRANT SELECT ON ALL TABLES IN SCHEMA flow_native_v1 TO catalog_reader").unwrap();
        reader.batch_execute("SET ROLE catalog_reader").unwrap();
        let mut writer =
            PostgresTasks::attach(connect("catalog_tasks"), deployment.clone()).unwrap();
        let worker = writer.register_worker("worker").unwrap();
        let mut completions = Vec::new();
        for task in ["a", "b"] {
            let id = InvocationId {
                run: "selected-run".into(),
                revision: "revision".into(),
                task: task.into(),
            };
            writer
                .submit(&Invocation {
                    id: id.clone(),
                    definition: blob_digest(b"def"),
                    inputs: blob_digest(b"inputs"),
                    output_contract: blob_digest(b"outputs"),
                    loss_policy: LossPolicy::Hold,
                })
                .unwrap();
            let claimed = writer.claim(&id, &worker, 60_000).unwrap().unwrap();
            completions.push(Completion {
                fence: claimed.fence,
                commit: task.into(),
                status: if task == "a" {
                    OutcomeStatus::Succeeded
                } else {
                    OutcomeStatus::Failed
                },
                outcome: blob_digest(task.as_bytes()),
            });
        }
        writer.complete(&completions[0]).unwrap();
        let mut tx = read_transaction(&mut reader).unwrap();
        let at = pin(&mut tx, &deployment).unwrap();
        assert_eq!(
            tx.query_one("SHOW transaction_read_only", &[])
                .unwrap()
                .get::<_, String>(0),
            "on"
        );
        assert_eq!(
            tx.query_one("SHOW transaction_isolation", &[])
                .unwrap()
                .get::<_, String>(0),
            "repeatable read"
        );
        writer.complete(&completions[1]).unwrap();
        let pinned = read_at(&mut tx, &deployment, "selected-run", &[], at).unwrap();
        assert_eq!(pinned.tasks.len(), 1);
        assert_eq!(pinned.tasks[0].receipt.completion, completions[0]);
        assert_eq!(
            pinned.tasks[0].attempts,
            [(
                completions[0].fence.attempt.clone(),
                "accepted success".into()
            )]
        );
        tx.commit().unwrap();
        let fresh =
            PostgresTasks::read_accepted_catalog_run(&mut reader, &deployment, "selected-run", &[])
                .unwrap();
        assert_eq!(fresh.tasks.len(), 2);
        assert_eq!(fresh.tasks[1].receipt.completion, completions[1]);
        assert_eq!(fresh.tasks[1].attempts[0].1, "accepted failure");
        assert!(matches!(
            PostgresTasks::read_accepted_catalog_run(&mut reader, &deployment, "selected", &[]),
            Err(Error::Rejected(Rejection::Invalid))
        ));
        let wrong = Deployment {
            incarnation: "wrong".into(),
            ..deployment
        };
        assert!(matches!(
            PostgresTasks::read_accepted_catalog_run(&mut reader, &wrong, "selected-run", &[]),
            Err(Error::Rejected(Rejection::Inactive))
        ));

        let key = "warehouse:daily/snapshot";
        let plan = PreviewMaterialization::new("producer", &blob_digest(b"revision"), key).unwrap();
        let mut writer =
            PostgresTasks::initialize_preview_materialization(connect("catalog_assets"), &plan)
                .unwrap();
        let deployment = writer.deployment().clone();
        let mut reader = connect("catalog_assets");
        reader.batch_execute("GRANT USAGE ON SCHEMA flow_native_v1 TO catalog_reader;
            GRANT SELECT ON ALL TABLES IN SCHEMA flow_native_v1 TO catalog_reader; SET ROLE catalog_reader").unwrap();
        let worker = writer.register_worker("fixture-worker").unwrap();
        let claim = writer
            .claim_preview_materialization(&plan.invocation.id, &worker, 60_000)
            .unwrap()
            .unwrap();
        let cas_path =
            std::env::var_os("CATALOG_PG_CAS").expect("dedicated empty private CAS root");
        let cas = LocalArtifacts::initialize(Path::new(&cas_path), NAMESPACE).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        let artifact = cas
            .install(&b"catalog-accepted"[..], 1024, deadline)
            .unwrap();
        let bundle = plan.bundle(artifact).unwrap();
        let completion = Completion {
            fence: claim.fence,
            commit: "materialized".into(),
            status: bundle.status(),
            outcome: bundle.outcome_digest(),
        };
        writer
            .complete_local_materializations(&completion, &bundle, &cas, 1024, deadline)
            .unwrap();
        drop(cas);
        std::fs::rename(&cas_path, Path::new(&cas_path).with_extension("offline")).unwrap();
        let expected = PostgresTasks::inspect_preview_materialization(&mut reader, key)
            .unwrap()
            .materialization
            .unwrap();
        let actual =
            PostgresTasks::read_accepted_catalog_run(&mut reader, &deployment, RUN, &[key.into()])
                .unwrap();
        assert_eq!(actual.tasks.len(), 1);
        assert_eq!(actual.tasks[0].receipt.completion, completion);
        assert_eq!(actual.assets, [(key.into(), expected.id)]);
        assert!(
            PostgresTasks::read_accepted_catalog_run(
                &mut reader,
                &deployment,
                RUN,
                &["warehouse:daily".into()]
            )
            .is_err()
        );
    }
}
