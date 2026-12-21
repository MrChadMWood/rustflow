//! Exact, bounded passive catalog selections, not an execution-state catalogue.
use super::*;
use flow_model::{
    native_history::OutcomeBatch,
    native_hold::{HoldDetails, HoldReason},
    protected_admission::MAX_WRITE_SCOPES,
};

enum CatalogReadCut<'a> {
    Active,
    AttachedReadOnly,
    InactiveNamedLink(&'a str),
    InactivePlacedNamed(&'a str),
}

/// Exact ordinary ancestry attachment, selected before opening the read cut.
#[doc(hidden)]
#[derive(Clone, Copy)]
pub enum CatalogAncestryScope<'a> {
    Active,
    InactiveLinked(&'a str),
    InactivePlacedNamed(&'a str),
    PassiveNamedCopy(&'a str),
}

#[cfg(target_os = "linux")]
mod capture_freshness;
pub(super) use capture_freshness::capture_accepted_ms_at;
#[cfg(target_os = "linux")]
pub use capture_freshness::{
    CaptureFreshness, CaptureFreshnessStatus, CaptureRecency, CaptureRecencyPolicy,
};
mod capture_window;
#[cfg(target_os = "linux")]
pub use capture_window::CatalogSealedJsonInbox;
pub use capture_window::{
    CatalogBoundCaptureCheck, CatalogCaptureWindow, CatalogCaptureWindowCheck,
    CatalogCaptureWindowCheckSelection, CatalogCaptureWindowDeliverySelection,
    CatalogCaptureWindowSelection, CatalogCrossRunCaptureDeliverySelection,
    CatalogExportCaptureDelivery, CatalogIndependentDelivery, CatalogOrderedPass,
    CatalogOrderedPassSelection,
};
mod exact_check;
pub use exact_check::{
    CatalogExactCheckSelection, CatalogVersionCheckEvidence, CatalogVersionCheckPoint,
};
#[cfg(test)]
pub(crate) mod daily_predecessor_fixture;
mod exact_consumption;
#[cfg(any(test, feature = "sqlite-sensor-settled-reader-fixture"))]
pub use exact_consumption::settled_sensor_fixture;
pub use exact_consumption::{
    CatalogConfirmedConsumption, CatalogConsumptionEvidence, CatalogConsumptionPoint,
    CatalogConsumptionSelection, CatalogExportConsumption,
};
mod ordinary_ancestry;
pub use ordinary_ancestry::{CatalogReceiptLineage, OrdinaryAncestry};
mod supplied_inputs;
pub use supplied_inputs::{CatalogSuppliedInputSelection, CatalogSuppliedInputs};
mod workspace;
pub use workspace::{
    CatalogWorkspaceAttempt, CatalogWorkspaceBinding, CatalogWorkspaceCheck, CatalogWorkspaceEdge,
    CatalogWorkspaceEvaluation, CatalogWorkspaceHold, CatalogWorkspaceHoldRelease,
    CatalogWorkspaceInvocation, CatalogWorkspaceLifecycle, CatalogWorkspacePartition,
    CatalogWorkspacePlanBudgets, CatalogWorkspaceReceipt, CatalogWorkspaceSource,
    CatalogWorkspaceStructure, CatalogWorkspaceTrigger, CatalogWorkspaceWorker,
    MAX_WORKSPACE_ATTEMPTS, MAX_WORKSPACE_EVALUATIONS, MAX_WORKSPACE_HOLDS,
    MAX_WORKSPACE_INVOCATIONS, MAX_WORKSPACE_OUTPUTS, MAX_WORKSPACE_WORKERS, WorkspaceAttemptState,
    WorkspaceInvocationState, WorkspaceOutputKind,
};

pub const MAX_CATALOG_BATCHES: usize = 8;
pub const MAX_CATALOG_INVOCATIONS: usize = 64;

pub struct CatalogAcceptedTask {
    pub receipt: Receipt,
    pub attempts: Vec<(String, String)>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_scratch::Scratch;
    use flow_model::{
        identity::blob_digest,
        native_hold::StoppedAndAssessed,
        protected_admission::{StableKey, WriteScope, WriteSet},
    };

    #[test]
    fn sqlite_exact_invocation_recovery_evidence() {
        let scratch = Scratch::new("catalog-invocation");
        let path = scratch.path().join("native.sqlite");
        let mut writer = SqliteTaskStore::initialize(&path, "catalog-test").unwrap();
        let reader = SqliteTaskStore::open_read_only(&path).unwrap();
        let worker = writer.register_worker("worker").unwrap();
        let key = |s| StableKey::new(s).unwrap();
        let mut invocation = Invocation {
            id: InvocationId {
                run: "run".into(),
                revision: "rev".into(),
                task: "scoped".into(),
            },
            definition: blob_digest(b"def"),
            inputs: blob_digest(b"in"),
            output_contract: blob_digest(b"out"),
            loss_policy: LossPolicy::Hold,
        };
        let scoped = invocation.id.clone();
        let writes =
            WriteSet::new(key("catalog-test"), &[WriteScope::Resource(key("sink"))]).unwrap();
        writer.submit_scoped(&invocation, &writes).unwrap();
        let completion = Completion {
            fence: writer
                .claim(&scoped, &worker, 60_000)
                .unwrap()
                .unwrap()
                .fence,
            commit: "failed".to_owned(),
            status: OutcomeStatus::Failed,
            outcome: blob_digest(b"result"),
        };

        let pinned = reader.conn.unchecked_transaction().unwrap();
        require_active(&pinned, reader.deployment()).unwrap();
        let receipt = writer.complete(&completion).unwrap();
        let prior = reader
            .read_catalog_invocation_at(&pinned, &scoped, 0)
            .unwrap()
            .unwrap();
        assert!(prior.accepted.is_none() && prior.recovery_hold.is_none());
        pinned.commit().unwrap();

        let hold = reader.inspect_hold(&scoped).unwrap().unwrap();
        assert_eq!(
            hold.summary.reason,
            HoldReason::AcceptedFailure {
                commit: completion.commit
            }
        );
        assert_eq!(hold.writes, writes);
        let point = reader.read_catalog_invocation(&scoped).unwrap().unwrap();
        assert_eq!(point.accepted.as_ref(), Some(&receipt));
        assert_eq!(
            point.recovery_hold,
            Some(CatalogRecoveryHold::Scoped(hold.clone()))
        );

        let (export, points) = reader
            .read_catalog_export(&scoped.run, &[], &[], std::slice::from_ref(&scoped))
            .unwrap();
        let [Some(export_point)] = points.as_slice() else {
            panic!("selected invocation missing")
        };
        assert_eq!(export_point.captured_at, export.captured_at);
        assert_eq!(
            export_point.accepted.as_ref(),
            Some(&export.tasks[0].receipt)
        );
        assert_eq!(export_point.recovery_hold, point.recovery_hold);

        // Release suppresses only hold evidence, and only in a new snapshot.
        let pinned = reader.conn.unchecked_transaction().unwrap();
        require_active(&pinned, reader.deployment()).unwrap();
        let accepted_cut = reader
            .read_accepted_catalog_at(&pinned, &scoped.run, &[], point.captured_at)
            .unwrap();
        writer
            .release_stopped_and_assessed(
                &StoppedAndAssessed {
                    deployment: reader.deployment().clone(),
                    hold,
                    actor: key("operator"),
                    reason: key("assessed"),
                    evidence: blob_digest(b"assessment"),
                },
                |_| true,
            )
            .unwrap();
        let prior = reader
            .read_catalog_invocation_at(&pinned, &scoped, accepted_cut.captured_at)
            .unwrap()
            .unwrap();
        assert_eq!(prior, point);
        pinned.commit().unwrap();
        let released = reader.read_catalog_invocation(&scoped).unwrap().unwrap();
        assert_eq!(released.accepted, Some(receipt));
        assert!(released.recovery_hold.is_none());

        invocation.id.task = "scoped-lost".into();
        let lost = &invocation.id;
        writer.submit_scoped(&invocation, &writes).unwrap();
        let fence = writer.claim(lost, &worker, 60_000).unwrap().unwrap().fence;
        writer
            .conn
            .execute(
                "UPDATE attempt SET deadline = 0 WHERE id = ?1",
                [&fence.attempt],
            )
            .unwrap();
        assert_eq!(writer.recover_expired(lost).unwrap(), Recovery::Held);
        let point = reader.read_catalog_invocation(lost).unwrap().unwrap();
        let hold = reader.inspect_hold(lost).unwrap().unwrap();
        assert_eq!(hold.summary.reason, HoldReason::PriorDispatchUnresolved);
        assert_eq!(point.recovery_hold, Some(CatalogRecoveryHold::Scoped(hold)));
        assert!(point.accepted.is_none());
        writer
            .conn
            .execute(
                "UPDATE write_reservation SET released = 1 WHERE (run,revision,task) = (?1,?2,?3)",
                params![lost.run, lost.revision, lost.task],
            )
            .unwrap();
        assert!(matches!(
            reader.read_catalog_invocation(lost),
            Err(CommandError::Format)
        ));
        assert!(matches!(
            reader.read_catalog_export(&lost.run, &[], &[], std::slice::from_ref(lost)),
            Err(CommandError::Format)
        ));

        invocation.id.task = "unscoped".into();
        writer.submit(&invocation).unwrap();
        let fence = writer
            .claim(&invocation.id, &worker, 60_000)
            .unwrap()
            .unwrap()
            .fence;
        assert_eq!(
            writer.cancel(&invocation.id).unwrap(),
            Cancellation::HeldForRecovery
        );
        let point = reader
            .read_catalog_invocation(&invocation.id)
            .unwrap()
            .unwrap();
        assert!(point.accepted.is_none());
        assert_eq!(
            point.recovery_hold,
            Some(CatalogRecoveryHold::Unscoped {
                attempt: fence.attempt,
                epoch: fence.epoch,
                reason: HoldReason::CancelledAfterAdmission,
            })
        );
        let miss = InvocationId {
            revision: "other-rev".into(),
            ..scoped
        };
        assert!(reader.read_catalog_invocation(&miss).unwrap().is_none());
        let (read, points) = reader
            .read_catalog_export(&miss.run, &[], &[], std::slice::from_ref(&miss))
            .unwrap();
        assert_eq!(read.tasks.len(), 1);
        assert_eq!(points, [None]);
        for invalid in [
            vec![miss.clone(); MAX_CATALOG_INVOCATIONS + 1],
            vec![miss.clone(), miss.clone()],
            vec![InvocationId {
                run: "not-this-run".into(),
                ..miss.clone()
            }],
        ] {
            assert!(matches!(
                reader.read_catalog_export(&miss.run, &[], &[], &invalid),
                Err(CommandError::Rejected(Rejection::Invalid))
            ));
        }
        assert!(matches!(
            writer.read_catalog_invocation(&miss),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
    }
}

pub struct CatalogAcceptedRun {
    pub deployment: Deployment,
    pub captured_at: u64,
    pub tasks: Vec<CatalogAcceptedTask>,
    /// Exact named preview materializations requested by the caller. No object
    /// bytes, locations, completed-empty evidence or declared-only assets.
    pub assets: Vec<(String, String)>,
    pub archives: Vec<OutcomeBatch>,
}

impl CatalogAcceptedRun {
    /// Attach acknowledged batches whose rows agree with this cut, without
    /// counting any acceptance more than once across the complete selection.
    #[doc(hidden)]
    pub fn attach_acknowledged_archives(&mut self, batches: Vec<OutcomeBatch>) -> Result<()> {
        let receipts: std::collections::BTreeMap<_, _> = self
            .tasks
            .iter()
            .map(|task| {
                let completion = &task.receipt.completion;
                (completion.commit.as_str(), completion)
            })
            .collect();
        let mut seen = std::collections::BTreeSet::new();
        for batch in &batches {
            require(batch.manifest.is_some())?;
            for event in &batch.events {
                let completion = receipts
                    .get(event.event_id.as_str())
                    .ok_or(Rejection::Conflict)?;
                require(
                    event.invocation == completion.fence.invocation
                        && event.epoch == completion.fence.epoch
                        && event.succeeded == (completion.status == OutcomeStatus::Succeeded)
                        && event.outcome_digest == completion.outcome
                        && seen.insert(event.event_id.as_str()),
                )?;
            }
        }
        self.archives = batches;
        Ok(())
    }
}

/// The accepted run, exact invocation points, and optional selected subject
/// and evaluation evidence from the same read-only cut.
pub type CatalogExportExactCheck = (
    CatalogAcceptedRun,
    Vec<Option<CatalogInvocationEvidence>>,
    Option<CatalogVersionCheckEvidence>,
);

#[derive(Debug, PartialEq, Eq)]
pub struct CatalogInvocationEvidence {
    pub invocation: InvocationId,
    /// Observation time in Unix seconds, not a reusable cut or watermark.
    pub captured_at: u64,
    pub accepted: Option<Receipt>,
    /// Independent of acceptance: a scoped accepted failure may still hold exclusion.
    /// Absence does not establish settlement, physical stop, or authority.
    pub recovery_hold: Option<CatalogRecoveryHold>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum CatalogRecoveryHold {
    /// Native uncertainty without a declared write reservation.
    Unscoped {
        attempt: String,
        epoch: i64,
        reason: HoldReason,
    },
    /// Unreleased native write exclusion. Declared scopes are not asset coverage.
    Scoped(HoldDetails),
}

impl SqliteTaskStore {
    /// Read one exact invocation from a store opened with `open_read_only`.
    /// The loaded active deployment and evidence are checked in one snapshot.
    /// `None` means the invocation is missing. The special preview materialization
    /// route remains on the accepted-run API.
    pub fn read_catalog_invocation(
        &self,
        id: &InvocationId,
    ) -> Result<Option<CatalogInvocationEvidence>> {
        require(id.is_valid() && id.run != preview_materialization::RUN)?;
        require(self.conn.is_readonly(rusqlite::MAIN_DB)?)?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let captured_at = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| CommandError::Format)?
            .as_secs();
        let selection = self.read_catalog_invocation_at(&tx, id, captured_at)?;
        tx.commit()?;
        Ok(selection)
    }

    fn read_catalog_invocation_at(
        &self,
        tx: &Connection,
        id: &InvocationId,
        captured_at: u64,
    ) -> Result<Option<CatalogInvocationEvidence>> {
        Self::read_catalog_invocation_on(tx, &self.deployment.namespace, id, captured_at)
    }

    pub(super) fn read_catalog_invocation_on(
        tx: &Connection,
        namespace: &str,
        id: &InvocationId,
        captured_at: u64,
    ) -> Result<Option<CatalogInvocationEvidence>> {
        if super::ordinary_deferral::bound(tx, id)? {
            return Err(Rejection::Conflict.into());
        }
        let mut stmt = tx.prepare(include_str!("catalog_invocation.sql"))?;
        let mut rows = stmt.query(params![id.run, id.revision, id.task])?;
        let Some(row) = rows.next()? else {
            return Ok(None);
        };
        let state: String = row.get("invocation_state")?;
        let epoch: i64 = row.get("epoch")?;
        let attempt: Option<String> = row.get("attempt")?;
        let attempt_state: Option<String> = row.get("attempt_state")?;
        let retry_safe: bool = row.get("retry_safe")?;
        let retry_scheduled = row.get::<_, Option<i64>>("retry_delay_ms")?.is_some();
        let commit: Option<String> = row.get("commit_id")?;
        // SQLite restore may hold a formerly ready invocation whose latest
        // retry-safe attempt is already expired; do not synthesize a new attempt.
        let consistent = match (state.as_str(), attempt_state.as_deref()) {
            ("ready" | "cancelled", None) => epoch == 0,
            ("ready" | "held" | "cancel_held", Some("expired")) => retry_safe,
            ("ready" | "cancel_held", Some("retry_failed")) => retry_scheduled,
            ("claimed", Some("dispatch"))
            | ("held" | "cancel_held", Some("held"))
            | ("accepted", Some("accepted")) => true,
            _ => false,
        };
        if !consistent
            || row.get::<_, Option<i64>>("attempt_epoch")?.unwrap_or(0) != epoch
            || attempt.as_deref().is_some_and(|key| !valid_key(key))
            || (state == "accepted") != commit.is_some()
        {
            return Err(CommandError::Format);
        }
        let accepted = if let Some(commit) = &commit {
            if !valid_key(commit) {
                return Err(CommandError::Format);
            }
            let receipt = lookup(tx, namespace, commit)?.ok_or(CommandError::Format)?;
            let fence = &receipt.completion.fence;
            if &fence.invocation != id
                || fence.epoch != epoch
                || Some(fence.attempt.as_str()) != attempt.as_deref()
            {
                return Err(CommandError::Format);
            }
            Some(receipt)
        } else {
            None
        };

        let scope_count: i64 = row.get("scope_count")?;
        let generation: Option<i64> = row.get("generation")?;
        let released: Option<bool> = row.get("released")?;
        let resolutions: i64 = row.get("resolutions")?;
        if !(0..=MAX_WRITE_SCOPES as i64).contains(&scope_count)
            || (scope_count > 0 && epoch > 0) != generation.is_some()
            || generation.is_some_and(|g| g <= 0)
            || (generation.is_some()
                && (row.get::<_, Option<i64>>("reservation_epoch")? != Some(epoch)
                    || epoch != 1
                    || retry_safe
                    || matches!(state.as_str(), "ready" | "cancelled")
                    || (matches!(state.as_str(), "held" | "cancel_held")
                        && attempt_state.as_deref() != Some("held"))
                    || resolutions > 1
                    || released != Some(resolutions == 1)
                    || (state == "claimed" && released == Some(true))))
        {
            return Err(CommandError::Format);
        }
        let recovery_hold = if released == Some(false) && state != "claimed" {
            let hold = hold::read_details(tx, id, namespace, false)?.ok_or(CommandError::Format)?;
            if hold.summary.invocation != *id
                || Some(hold.summary.attempt.as_str()) != attempt.as_deref()
                || hold.summary.epoch != epoch
                || Some(hold.summary.generation) != generation
            {
                return Err(CommandError::Format);
            }
            Some(CatalogRecoveryHold::Scoped(hold))
        } else if generation.is_none() && matches!(state.as_str(), "held" | "cancel_held") {
            Some(CatalogRecoveryHold::Unscoped {
                attempt: attempt.ok_or(CommandError::Format)?,
                epoch,
                reason: if state == "held" {
                    HoldReason::PriorDispatchUnresolved
                } else {
                    HoldReason::CancelledAfterAdmission
                },
            })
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

    /// Read accepted tasks, their attempts and explicitly selected named assets
    /// under one SQLite read transaction. Refuse rather than truncate. The
    /// run-prefix unique index on accepted and the attempt PK bound discovery.
    pub fn read_accepted_catalog_run(
        &self,
        run: &str,
        assets: &[String],
    ) -> Result<CatalogAcceptedRun> {
        self.read_accepted_catalog_run_with_batches(run, assets, &[])
    }

    /// Explicit same-run batches only. Never use the batch IDs as a cursor or
    /// infer completeness from their presence. The caller must verify the
    /// external bytes against these SQL pins before publishing them.
    pub fn read_accepted_catalog_run_with_batches(
        &self,
        run: &str,
        assets: &[String],
        batches: &[String],
    ) -> Result<CatalogAcceptedRun> {
        self.read_catalog_run_selection(run, assets, batches, &[], |_, _| Ok(()))
            .map(|(read, _, _)| read)
    }

    /// Capture the accepted run, batch pins and exact invocation evidence in
    /// one read-only snapshot. IDs must be distinct, sorted, same-run and
    /// outside the preview materialization route. The result in input order
    /// distinguishes exact misses from failures that refuse the entire read.
    pub fn read_catalog_export(
        &self,
        run: &str,
        assets: &[String],
        batches: &[String],
        invocations: &[InvocationId],
    ) -> Result<(CatalogAcceptedRun, Vec<Option<CatalogInvocationEvidence>>)> {
        require(self.conn.is_readonly(rusqlite::MAIN_DB)?)?;
        self.read_catalog_run_selection(run, assets, batches, invocations, |_, _| Ok(()))
            .map(|(read, points, _)| (read, points))
    }

    /// Select exact ordinary ancestry in the same read-only snapshot as the
    /// run's accepted attempt list. Linked parent receipts are read from the
    /// validated target pins.
    #[doc(hidden)]
    pub fn read_catalog_export_with_ordinary_ancestry(
        &self,
        root: &InvocationId,
        attempt: &str,
        scope: CatalogAncestryScope<'_>,
    ) -> Result<(CatalogAcceptedRun, OrdinaryAncestry)> {
        require(
            self.conn.is_readonly(rusqlite::MAIN_DB)?
                && root.run == local_preview::RUN
                && valid_digest(&root.revision),
        )?;
        let cut = match scope {
            CatalogAncestryScope::Active => CatalogReadCut::Active,
            CatalogAncestryScope::InactiveLinked(expected) => {
                CatalogReadCut::InactiveNamedLink(expected)
            }
            CatalogAncestryScope::InactivePlacedNamed(expected) => {
                CatalogReadCut::InactivePlacedNamed(expected)
            }
            CatalogAncestryScope::PassiveNamedCopy(_) => return Err(Rejection::Conflict.into()),
        };
        self.read_catalog_run_selection_at(&root.run, &[], &[], &[], cut, |tx, read| {
            let ancestry = self.read_ordinary_ancestry_at(
                tx,
                &root.task,
                attempt,
                Some((root, read)),
                matches!(scope, CatalogAncestryScope::InactivePlacedNamed(_)),
            )?;
            if matches!(scope, CatalogAncestryScope::InactiveLinked(_)) {
                Ok(ancestry.with_inactive_linked_target()?)
            } else {
                Ok(ancestry)
            }
        })
        .and_then(|(mut read, _, ancestry)| {
            ancestry.select_capture_tasks(&mut read, root)?;
            Ok((read, ancestry))
        })
    }

    /// Extend the existing read-only export cut with one exact materialization
    /// and evaluation selection. These independent points need not belong to
    /// `run`; both are resolved by commit key in the same deployment database.
    /// No name/head lookup, CAS access, or dispatch/gating authority.
    ///
    /// `None` in the third field means the exact materialization is unavailable.
    /// See [`CatalogVersionCheckEvidence`] for absent evaluations and verdicts.
    /// Invalid selectors and inconsistent retained evidence refuse the whole cut.
    pub fn read_catalog_export_with_exact_check(
        &self,
        run: &str,
        assets: &[String],
        batches: &[String],
        invocations: &[InvocationId],
        check: &CatalogExactCheckSelection,
    ) -> Result<CatalogExportExactCheck> {
        require(self.conn.is_readonly(rusqlite::MAIN_DB)?)?;
        check.validate()?;
        self.read_catalog_run_selection(run, assets, batches, invocations, |tx, _| {
            self.read_catalog_version_check_at(tx, check)
        })
    }

    fn read_catalog_run_selection<T>(
        &self,
        run: &str,
        assets: &[String],
        batches: &[String],
        invocations: &[InvocationId],
        read_extra: impl FnOnce(&rusqlite::Transaction<'_>, &CatalogAcceptedRun) -> Result<T>,
    ) -> Result<(
        CatalogAcceptedRun,
        Vec<Option<CatalogInvocationEvidence>>,
        T,
    )> {
        self.read_catalog_run_selection_at(
            run,
            assets,
            batches,
            invocations,
            CatalogReadCut::Active,
            read_extra,
        )
    }

    fn read_catalog_run_selection_at<T>(
        &self,
        run: &str,
        assets: &[String],
        batches: &[String],
        invocations: &[InvocationId],
        cut: CatalogReadCut<'_>,
        read_extra: impl FnOnce(&rusqlite::Transaction<'_>, &CatalogAcceptedRun) -> Result<T>,
    ) -> Result<(
        CatalogAcceptedRun,
        Vec<Option<CatalogInvocationEvidence>>,
        T,
    )> {
        require(
            valid_key(run)
                && assets.len() <= 4
                && (assets.is_empty() || run == preview_materialization::RUN),
        )?;
        require(
            batches.len() <= MAX_CATALOG_BATCHES
                && batches.iter().all(|id| valid_digest(id))
                && batches.windows(2).all(|ids| ids[0] < ids[1]),
        )?;
        require(
            assets
                .iter()
                .all(|key| local_preview::valid_preview_asset_key(key)),
        )?;
        require(
            invocations.len() <= MAX_CATALOG_INVOCATIONS
                && invocations.iter().all(|id| {
                    id.is_valid() && id.run == run && id.run != preview_materialization::RUN
                })
                && invocations.windows(2).all(|ids| ids[0] < ids[1]),
        )?;
        let tx = self.conn.unchecked_transaction()?;
        // First read fixes the snapshot and verifies the loaded deployment is
        // still current. Never use a separately read header as a cut.
        match cut {
            CatalogReadCut::Active => require_active(&tx, &self.deployment)?,
            CatalogReadCut::AttachedReadOnly => {
                require(tx.is_readonly(rusqlite::MAIN_DB)?)?;
                consumption::require_consumption_snapshot(&tx, &self.deployment)?;
            }
            CatalogReadCut::InactiveNamedLink(expected) => {
                require(tx.is_readonly(rusqlite::MAIN_DB)?)?;
                preview_recovery::validate_inactive_named_link_metadata(
                    &tx,
                    &self.deployment,
                    expected,
                )?;
            }
            CatalogReadCut::InactivePlacedNamed(expected) => {
                require(
                    tx.is_readonly(rusqlite::MAIN_DB)? && self.deployment.incarnation == expected,
                )?;
                preview_recovery::read_inactive_placed_named_history(&tx, &self.deployment)?;
            }
        }
        let captured_at = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| CommandError::Format)?
            .as_secs();
        let mut selection = self.read_accepted_catalog_at(&tx, run, assets, captured_at)?;
        self.read_catalog_batches_at(&tx, &mut selection, batches)?;
        let points = invocations
            .iter()
            .map(|id| {
                let point = self.read_catalog_invocation_at(&tx, id, captured_at)?;
                let accepted = selection
                    .tasks
                    .iter()
                    .map(|task| &task.receipt)
                    .find(|receipt| &receipt.completion.fence.invocation == id);
                if accepted != point.as_ref().and_then(|point| point.accepted.as_ref()) {
                    return Err(CommandError::Format);
                }
                Ok(point)
            })
            .collect::<Result<Vec<_>>>()?;
        let extra = read_extra(&tx, &selection)?;
        tx.commit()?;
        Ok((selection, points, extra))
    }

    pub(super) fn read_catalog_batches_at(
        &self,
        tx: &Connection,
        selection: &mut CatalogAcceptedRun,
        ids: &[String],
    ) -> Result<()> {
        let mut batches = Vec::with_capacity(ids.len());
        for id in ids {
            let batch = outbox::load_batch(tx, &selection.deployment.namespace, id)?
                .ok_or(Rejection::Conflict)?;
            batches.push(batch);
        }
        selection.attach_acknowledged_archives(batches)
    }

    pub(super) fn read_accepted_catalog_at(
        &self,
        tx: &Connection,
        run: &str,
        assets: &[String],
        captured_at: u64,
    ) -> Result<CatalogAcceptedRun> {
        const LIMIT: usize = 64;
        let commits = tx
            .prepare(
                "SELECT commit_id FROM accepted WHERE run = ?1 ORDER BY revision, task LIMIT 65",
            )?
            .query_map([run], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        require(!commits.is_empty() && commits.len() <= LIMIT)?;
        let mut tasks = Vec::new();
        let mut total = 0;
        for commit in &commits {
            let receipt =
                lookup(tx, &self.deployment.namespace, commit)?.ok_or(CommandError::Format)?;
            let fence = &receipt.completion.fence;
            let id = &fence.invocation;
            let attempts = tx.prepare("SELECT id, state, epoch FROM attempt WHERE (run, revision, task) = (?1, ?2, ?3) ORDER BY epoch LIMIT 65")?
                .query_map(params![id.run, id.revision, id.task], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, i64>(2)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            total += attempts.len();
            require(total <= LIMIT)?;
            if attempts.iter().any(|(id, _, _)| !valid_key(id))
                || attempts.last().is_none_or(|(key, state, epoch)| {
                    key != &fence.attempt || state != "accepted" || *epoch != fence.epoch
                })
            {
                return Err(CommandError::Format);
            }
            let attempts = attempts
                .into_iter()
                .map(|(key, state, _)| {
                    let status = if key == fence.attempt {
                        if receipt.completion.status == OutcomeStatus::Succeeded {
                            "accepted success"
                        } else {
                            "accepted failure"
                        }
                        .to_owned()
                    } else {
                        state
                    };
                    (key, status)
                })
                .collect();
            tasks.push(CatalogAcceptedTask { receipt, attempts });
        }
        let mut named = Vec::new();
        for asset in assets {
            let report = preview_materialization::inspect(tx, &self.deployment, asset)?;
            let evidence = report
                .materialization
                .as_ref()
                .or_else(|| report.materializations.as_ref()?.get(asset))
                .or_else(|| report.mixed_outputs.as_ref()?.materialized.get(asset))
                .ok_or(Rejection::Conflict)?;
            // Join by native acceptance identity, not workflow or asset label.
            require(commits.contains(&evidence.commit))?;
            named.push((asset.clone(), evidence.id.clone()));
        }
        Ok(CatalogAcceptedRun {
            deployment: self.deployment.clone(),
            captured_at,
            tasks,
            assets: named,
            archives: Vec::new(),
        })
    }
}
