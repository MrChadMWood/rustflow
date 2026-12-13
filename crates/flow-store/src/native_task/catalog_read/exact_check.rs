//! Exact native materialization/check evidence in an already pinned export cut.
use super::*;
use flow_model::{
    asset::content_ref,
    result_bundle::{NativeMaterialization, ProposedCheck, ProposedOutcome, ResultBundle},
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogExactCheckSelection {
    pub subject_commit: String,
    pub materialization_id: String,
    pub evaluation_commit: String,
}

impl CatalogExactCheckSelection {
    pub(super) fn validate(&self) -> Result<()> {
        require(
            valid_key(&self.subject_commit)
                && content_ref(&self.materialization_id, "materialization").is_ok()
                && valid_key(&self.evaluation_commit),
        )
    }
}

/// Metadata for one exact accepted materialization. `None` in the second
/// position means no accepted evaluation at the selected commit. A receipt
/// with an empty vector means acceptance without a verdict for this subject.
/// All returned verdicts match both the materialization and its Result ID.
pub type CatalogVersionCheckEvidence =
    (NativeMaterialization, Option<(Receipt, Vec<ProposedCheck>)>);

/// A passive check point plus the original stock capture receipt and asset,
/// when applicable. Evaluation materializations belong to the selected
/// accepted bundle with evidence for this subject. They are bundle outputs;
/// there is no generic output-to-verdict association.
pub struct CatalogVersionCheckPoint {
    pub evidence: CatalogVersionCheckEvidence,
    pub stock_capture: Option<(Receipt, String)>,
    pub evaluation_materializations: Vec<NativeMaterialization>,
    #[cfg(target_os = "linux")]
    pub capture_evaluation_state: Option<PreviewTextCheckState>,
}

struct SelectedCheck {
    #[cfg(target_os = "linux")]
    producer: Receipt,
    subject: NativeMaterialization,
    evaluation: Option<(Receipt, Option<ResultBundle>)>,
}

impl SelectedCheck {
    fn into_evidence(self) -> CatalogVersionCheckEvidence {
        let subject = self.subject.check_subject();
        let evaluation = self.evaluation.map(|(receipt, bundle)| {
            let checks = match bundle.as_ref().map(ResultBundle::proposal) {
                Some(ProposedOutcome::Succeeded { checks, .. }) => checks
                    .iter()
                    .filter(|check| check.subject == subject)
                    .cloned()
                    .collect(),
                _ => Vec::new(),
            };
            (receipt, checks)
        });
        (self.subject, evaluation)
    }
}

impl SqliteTaskStore {
    /// Read the selected accepted subject and evaluation in one passive cut.
    /// Does not join the read to a run catalog or access artifact storage.
    pub fn read_exact_version_check(
        &self,
        selection: &CatalogExactCheckSelection,
    ) -> Result<Option<CatalogVersionCheckEvidence>> {
        selection.validate()?;
        let tx = self.conn.unchecked_transaction()?;
        let evidence = self.read_catalog_version_check_at(&tx, selection)?;
        tx.commit()?;
        Ok(evidence)
    }

    pub(in crate::native_task) fn read_catalog_version_check_at(
        &self,
        tx: &rusqlite::Transaction<'_>,
        selection: &CatalogExactCheckSelection,
    ) -> Result<Option<CatalogVersionCheckEvidence>> {
        Ok(self
            .read_check_selection(tx, selection)?
            .map(SelectedCheck::into_evidence))
    }

    /// Read exact check metadata and, for a stock scheduled batch, prove
    /// its original schedule admission and accepted landing declaration.
    /// This does not open the CAS or provide authority to run an evaluation.
    pub fn read_exact_version_check_point(
        &self,
        selection: &CatalogExactCheckSelection,
    ) -> Result<Option<CatalogVersionCheckPoint>> {
        selection.validate()?;
        let tx = self.conn.unchecked_transaction()?;
        let Some(selected) = self.read_check_selection(&tx, selection)? else {
            return Ok(None);
        };
        #[cfg(target_os = "linux")]
        let stock_capture = {
            let id = &selected.producer.completion.fence.invocation;
            let producer = read_invocation(&tx, id)?.ok_or(CommandError::Format)?;
            if producer.invocation.definition == checkpoint::scheduled_batch_definition() {
                let asset =
                    trigger::read_stock_batch_asset(&tx, &selected.producer, &producer.invocation)?;
                Some((selected.producer.clone(), asset))
            } else {
                None
            }
        };
        #[cfg(not(target_os = "linux"))]
        let stock_capture = None;
        #[cfg(target_os = "linux")]
        let capture_evaluation_state = if stock_capture.is_some() {
            super::super::materialization::local_text_check::capture::read_exact_check(
                &tx,
                &self.deployment,
                &selection.evaluation_commit,
            )?
            .filter(|binding| {
                binding.subject == selected.subject
                    && binding.evaluation_commit.as_str() == selection.evaluation_commit
            })
            .map(|binding| binding.state)
        } else {
            None
        };
        let evaluation_materializations = selected
            .evaluation
            .as_ref()
            .and_then(|(_, bundle)| bundle.as_ref())
            .filter(|bundle| {
                let subject = selected.subject.check_subject();
                matches!(bundle.proposal(), ProposedOutcome::Succeeded { checks, .. }
                    if checks.iter().any(|check| check.subject == subject))
            })
            .map(|bundle| {
                NativeMaterialization::from_accepted_bundle(&selection.evaluation_commit, bundle)
            })
            .unwrap_or_default();
        let evidence = selected.into_evidence();
        tx.commit()?;
        Ok(Some(CatalogVersionCheckPoint {
            evidence,
            stock_capture,
            evaluation_materializations,
            #[cfg(target_os = "linux")]
            capture_evaluation_state,
        }))
    }

    fn read_check_selection(
        &self,
        tx: &rusqlite::Transaction<'_>,
        selection: &CatalogExactCheckSelection,
    ) -> Result<Option<SelectedCheck>> {
        let Some((receipt, Some(bundle))) =
            self.read_catalog_check_commit(tx, &selection.subject_commit)?
        else {
            return Ok(None);
        };
        let Some(materialization) =
            NativeMaterialization::from_accepted_bundle(&selection.subject_commit, &bundle)
                .into_iter()
                .find(|candidate| candidate.id == selection.materialization_id)
        else {
            return Ok(None);
        };
        let evaluation = self.read_catalog_check_commit(tx, &selection.evaluation_commit)?;
        #[cfg(not(target_os = "linux"))]
        drop(receipt);
        Ok(Some(SelectedCheck {
            #[cfg(target_os = "linux")]
            producer: receipt,
            subject: materialization,
            evaluation,
        }))
    }

    fn read_catalog_check_commit(
        &self,
        tx: &rusqlite::Transaction<'_>,
        commit: &str,
    ) -> Result<Option<(Receipt, Option<ResultBundle>)>> {
        let namespace = &self.deployment.namespace;
        let Some(receipt) = lookup(tx, namespace, commit)? else {
            // The receipt lookup joins the attempt. An orphaned acceptance
            // is inconsistent history, not an unevaluated commit.
            if tx.query_row(
                "SELECT EXISTS (SELECT 1 FROM accepted WHERE commit_id = ?1)",
                [commit],
                |row| row.get::<_, bool>(0),
            )? {
                return Err(CommandError::Format);
            }
            return Ok(None);
        };
        let bundle = self.read_bundle(tx, commit)?;
        let completion = &receipt.completion;
        let checked = bundle
            .as_ref()
            .is_some_and(|bundle| bundle.checked_materialized_outputs().is_some());
        #[cfg(target_os = "linux")]
        if completion.fence.invocation.run
            == super::super::materialization::local_text_check::PREVIEW_CHECK_RUN
            && !checked
        {
            return Err(CommandError::Format);
        }
        if bundle
            .as_ref()
            .is_some_and(|b| b.status() != completion.status)
        {
            return Err(CommandError::Format);
        }
        // The canonical reader validates checked bundles (including their
        // subject pins). For a bound output without a checked bundle, also
        // enforce its pin so removed/replaced evidence is not a quiet miss.
        if !checked && coverage::read_contract(tx, &completion.fence.invocation)?.is_some() {
            coverage::validate_completion(tx, completion, bundle.as_ref(), namespace).map_err(
                |err| match err {
                    CommandError::Rejected(Rejection::Conflict) => CommandError::Format,
                    other => other,
                },
            )?;
        }
        Ok(Some((receipt, bundle)))
    }
}
