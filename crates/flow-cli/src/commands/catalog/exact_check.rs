//! An explicit native output and evaluator from the same SQLite catalog cut.
use super::{Details, Error, NativeBackend, catalog, export_selected_with_invocations};
use flow_model::{
    asset::content_ref,
    check::Verdict,
    native_task::{OutcomeStatus, valid_key},
    result_bundle::NativeMaterialization,
};
#[cfg(target_os = "linux")]
use flow_store::native_task::CatalogBoundCaptureCheck;
use flow_store::native_task::{
    CatalogAcceptedRun, CatalogExactCheckSelection, CatalogVersionCheckEvidence, SqliteTaskStore,
};
use serde_json::{Value, json};
use std::{ffi::OsStr, ffi::OsString, path::Path};

const INVALID: Error = Error("INVALID_ARGUMENTS");
const BINDING: Error = Error("CATALOG_EXACT_ASSET_BINDING");
const EVALUATION: Error = Error("CATALOG_EVALUATION_BINDING");

pub(super) fn execute(
    db: &Path,
    destination: &Path,
    run: &OsStr,
    args: &[OsString],
) -> Result<Value, Error> {
    let [
        flag,
        binding,
        coordinate,
        subject,
        materialization,
        evaluation,
    ] = args
    else {
        return Err(INVALID);
    };
    if flag != "--exact-check" {
        return Err(INVALID);
    }
    fn key(value: &OsStr) -> Result<&str, Error> {
        value.to_str().filter(|s| valid_key(s)).ok_or(INVALID)
    }
    fn reference<'a>(value: &'a OsStr, domain: &str) -> Result<&'a str, Error> {
        let value = value.to_str().ok_or(INVALID)?;
        content_ref(value, domain).map_err(|_| INVALID)?;
        Ok(value)
    }
    let run = key(run)?;
    let binding = reference(binding, "asset_binding")?;
    let coordinate = reference(coordinate, "asset_coordinate")?;
    let selection = CatalogExactCheckSelection {
        subject_commit: key(subject)?.into(),
        materialization_id: reference(materialization, "materialization")?.into(),
        evaluation_commit: key(evaluation)?.into(),
    };
    let store = SqliteTaskStore::open_read_only(db).map_err(|_| Error("CATALOG_SOURCE_FAILED"))?;
    let (read, _, evidence) = store
        .read_catalog_export_with_exact_check(run, &[], &[], &[], &selection)
        .map_err(|_| Error("CATALOG_SELECTION_UNAVAILABLE"))?;
    let evidence = evidence.ok_or(Error("CATALOG_VERSION_UNAVAILABLE"))?;
    let projected = project(run, &read, &selection, binding, coordinate, &evidence, None)?;
    export_selected_with_invocations(
        NativeBackend::Sqlite,
        destination,
        run,
        read,
        None,
        None,
        Details {
            exact_check: Some(projected),
            ..Details::default()
        },
    )
}

pub(super) struct Projection {
    pub(super) asset_detail: Value,
    pub(super) evidence: Value,
}

fn verdict_label(verdict: &Verdict) -> &'static str {
    match verdict {
        Verdict::Pass => "PASS",
        Verdict::Fail => "FAIL",
        Verdict::Error => "ERROR",
        Verdict::NotRun => "NOT_RUN",
    }
}

fn partition(
    materialization: &NativeMaterialization,
    checks: Option<Vec<String>>,
    source_schema: Option<&str>,
) -> Value {
    let mut partition = json!({
        "key": materialization.coordinate,
        "version": materialization.id,
        "schema": null,
        "checks": checks,
    });
    if let Some(digest) = source_schema {
        partition["source_schema"] = json!(digest);
    }
    partition
}

#[cfg(target_os = "linux")]
pub(super) fn project_bound_capture(
    materialization: &NativeMaterialization,
    check: &CatalogBoundCaptureCheck,
    source_schema: &str,
) -> Result<Projection, Error> {
    if materialization.commit != check.subject_commit
        || materialization.check_subject() != check.subject
    {
        return Err(BINDING);
    }
    let report = format!(
        "{}: {} (evaluation {})",
        check.contract,
        verdict_label(&check.verdict),
        check.evaluation_commit,
    );
    let asset_detail = json!({
        "id":materialization.binding,"label":materialization.binding,
        "status":"Retained checked capture (metadata only)",
        "source_url":null,"lineage":null,
        "partitions":[partition(materialization, Some(vec![report]), Some(source_schema))]
    });
    Ok(Projection {
        asset_detail,
        evidence: serde_json::to_value(check).map_err(|_| Error("INVALID_CATALOG_PAGE"))?,
    })
}

pub(super) fn project(
    run: &str,
    read: &CatalogAcceptedRun,
    selection: &CatalogExactCheckSelection,
    binding: &str,
    coordinate: &str,
    (m, evaluation): &CatalogVersionCheckEvidence,
    source_schema: Option<&str>,
) -> Result<Projection, Error> {
    let receipt = |commit: &str| {
        read.tasks
            .iter()
            .map(|task| &task.receipt)
            .find(|r| r.completion.commit == commit && r.completion.fence.invocation.run == run)
    };
    if m.commit != selection.subject_commit
        || m.id != selection.materialization_id
        || m.binding != binding
        || m.coordinate != coordinate
        || !receipt(&m.commit).is_some_and(|r| r.completion.status == OutcomeStatus::Succeeded)
    {
        return Err(BINDING);
    }
    if receipt(&selection.evaluation_commit) != evaluation.as_ref().map(|(r, _)| r) {
        return Err(EVALUATION);
    }

    let evidence = catalog::version_check_detail(
        m,
        &selection.evaluation_commit,
        evaluation
            .as_ref()
            .map(|(r, checks)| (r, checks.as_slice())),
    )?;
    let subject = m.check_subject();
    let reports = evaluation
        .iter()
        .flat_map(|(_, checks)| checks)
        .filter(|check| check.subject == subject)
        .map(|check| {
            let verdict = verdict_label(&check.verdict);
            format!(
                "{}: {verdict} (evaluation {})",
                check.contract, selection.evaluation_commit
            )
        })
        .collect::<Vec<_>>();
    if reports.len() > 32 {
        return Err(Error("INVALID_CATALOG_PAGE"));
    }
    // The native read proves binding and coordinate IDs, not a friendly name
    // or an unpartitioned scope. Neither is inferred from an opaque ID.
    let asset_detail = json!({
        "id":binding,"label":binding,"status":"Accepted native materialization (metadata only)",
        "source_url":null,"lineage":null,
        "partitions":[partition(m, (!reports.is_empty()).then_some(reports), source_schema)]
    });
    Ok(Projection {
        asset_detail,
        evidence,
    })
}
