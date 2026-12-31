//! Generation settings an attempt runs under (PC-09), on every backend: the
//! claim reads the applied `generation` resource and the run's flow
//! overrides, the admission carries them, the attempt's record keeps them
//! with their project generations, and the completion stores no failure
//! text or measurement the settings do not keep, whatever the worker sent.

use super::*;
use crate::generation::{FailureText, GenerationSettings};
use crate::project::{Desired, DesiredFlow, DesiredResource, Value as Setting};
use flow_model::native_lifecycle::AttemptReport;
use serde_json::{Value as Json, json};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "failure_text_class_stores_the_class_and_no_part_of_the_message",
            class_only,
        ),
        (
            "a_generation_override_reduces_its_own_flows_only_and_never_enables_what_the_deployment_disables",
            overrides,
        ),
    ]
}

const MARKER: &str = "generation-marker-7f3a";

fn setting(path: &str, value: Json) -> Setting {
    Setting {
        path: path.into(),
        value,
        origin: "explicit".into(),
        source: "rflow_project.yml:4".into(),
    }
}

fn flow(name: &str, task_name: &str, generate: &[(&str, Json)]) -> DesiredFlow {
    let mut values = vec![setting("file", json!(format!("flows/{name}.py")))];
    values.extend(
        generate
            .iter()
            .map(|(path, value)| setting(&format!("generate.{path}"), value.clone())),
    );
    DesiredFlow {
        name: name.into(),
        plan: plan_of(vec![task(task_name)]),
        values,
    }
}

fn apply<S: Store>(e: &mut Engine<S>, generation: Vec<Setting>, flows: Vec<DesiredFlow>) {
    let desired = Desired {
        project: "sales".into(),
        target: "dev".into(),
        namespace: "deployment".into(),
        flows,
        policy: crate::eligibility::PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources: vec![DesiredResource {
            kind: ResourceKind::Generation,
            name: crate::project::SINGLETON.into(),
            values: generation,
        }],
        warnings: Vec::new(),
        on_missing: Default::default(),
        take_ownership: false,
        automations: Vec::new(),
        automation_on_missing: crate::project::OnMissing::Retire,
        partitions: Default::default(),
    };
    let plan = e.plan_project(&desired).unwrap();
    e.apply_project(&plan.document, Some("ci"), None).unwrap();
}

/// What a worker that ignored the settings would send.
fn everything() -> Vec<u8> {
    serde_json::to_vec(&AttemptReport {
        started_at_ms: Some(1_000),
        finished_at_ms: Some(2_000),
        cpu_ms: Some(5),
        peak_rss_bytes: Some(1 << 20),
        failure_message: Some(format!("ValueError: row 7 holds {MARKER}")),
        limits: Vec::new(),
        consumption: None,
    })
    .unwrap()
}

/// Claim `id`, fail it with the full report and return its admission, the
/// stored report and the attempt's record.
fn fail_with_report<S: Store>(
    e: &mut Engine<S>,
    worker: &str,
    id: &InvocationId,
) -> (Admission, Vec<u8>, Json) {
    let admission = admit(e, worker, id);
    let mut envelope = fail(&admission, &format!("commit-{}", id.run), "task_error");
    envelope.report = everything();
    e.complete(&envelope).unwrap();
    let page = e.run_page(&id.run, None, 100).unwrap();
    let (_, attempt) = page
        .tasks
        .into_iter()
        .find(|(row, _)| row.id.task == id.task)
        .expect("task in run");
    let attempt = attempt.expect("attempt");
    let record = serde_json::from_str(&attempt.placement).expect("record parses");
    (admission, attempt.report, record)
}

fn stored(report: &[u8]) -> AttemptReport {
    serde_json::from_slice(report).expect("a stored attempt report")
}

fn class_only<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();

    // No project applied: the compiled defaults keep the report as sent.
    let before = e
        .submit(&plan_of(vec![task("t")]), &request("before"))
        .unwrap();
    let (admission, report, record) = fail_with_report(&mut e, &worker, &id(&before, "t"));
    assert_eq!(admission.generation, GenerationSettings::default());
    assert_eq!(report, everything(), "the defaults keep the report");
    assert_eq!(
        record["generate"],
        json!({"generation": 0, "flow_generation": null, "failure_text": "message",
               "resources": true, "observed_schema": true})
    );

    apply(
        &mut e,
        vec![setting("failure-text.store", json!("class"))],
        Vec::new(),
    );
    let run = e
        .submit(&plan_of(vec![task("t")]), &request("class"))
        .unwrap();
    let (admission, report, record) = fail_with_report(&mut e, &worker, &id(&run, "t"));
    assert_eq!(
        admission.generation,
        GenerationSettings {
            generation: 1,
            flow_generation: None,
            failure_text: FailureText::Class,
            resources: true,
            observed_schema: true,
        }
    );
    assert_eq!(record["generate"], admission.generation.record());
    let text = String::from_utf8(report.clone()).unwrap();
    assert!(!text.contains(MARKER), "the message was stored: {text}");
    let kept = stored(&report);
    assert_eq!(kept.failure_message.as_deref(), Some("ValueError"));
    assert_eq!((kept.cpu_ms, kept.peak_rss_bytes), (Some(5), Some(1 << 20)));
    // An attempt that ran before keeps the record of its own settings.
    let (_, earlier) = e.run_page("before", None, 100).unwrap().tasks.remove(0);
    let earlier: Json = serde_json::from_str(&earlier.unwrap().placement).unwrap();
    assert_eq!(earlier["generate"]["failure_text"], json!("message"));
}

fn overrides<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let flows = || {
        vec![
            flow(
                "hr.payroll",
                "pay",
                &[("failure-text.store", json!("class"))],
            ),
            // A stored override that would widen: it enables nothing.
            flow(
                "etl.orders",
                "load",
                &[
                    ("failure-text.store", json!("message")),
                    ("attempt-report.resources", json!(true)),
                ],
            ),
        ]
    };
    apply(
        &mut e,
        vec![
            setting("attempt-report.resources", json!(false)),
            setting("failure-text.store", json!("message")),
        ],
        flows(),
    );
    let hr = e.submit_flow("hr.payroll", &request("hr-1")).unwrap();
    let etl = e.submit_flow("etl.orders", &request("etl-1")).unwrap();
    let plain = e
        .submit(&plan_of(vec![task("t")]), &request("plain-1"))
        .unwrap();

    let (admission, report, _) = fail_with_report(&mut e, &worker, &id(&hr, "pay"));
    assert_eq!(
        (
            admission.generation.failure_text,
            admission.generation.resources
        ),
        (FailureText::Class, false)
    );
    assert_eq!(admission.generation.flow_generation, Some(1));
    assert_eq!(
        stored(&report),
        AttemptReport {
            failure_message: Some("ValueError".into()),
            ..AttemptReport::default()
        }
    );
    for (run, task_name) in [(&etl, "load"), (&plain, "t")] {
        let (admission, report, _) = fail_with_report(&mut e, &worker, &id(run, task_name));
        assert_eq!(
            (
                admission.generation.failure_text,
                admission.generation.resources
            ),
            (FailureText::Message, false),
            "{task_name}"
        );
        let kept = stored(&report);
        assert!(
            kept.failure_message.as_deref().unwrap().contains(MARKER),
            "the deployment keeps messages for {task_name}"
        );
        assert_eq!(
            (kept.started_at_ms, kept.cpu_ms, kept.peak_rss_bytes),
            (None, None, None),
            "an override enabled resources for {task_name}"
        );
    }

    // The deployment keeps classes only: the widening override keeps none.
    apply(
        &mut e,
        vec![setting("failure-text.store", json!("class"))],
        flows(),
    );
    let etl = e.submit_flow("etl.orders", &request("etl-2")).unwrap();
    let (admission, report, record) = fail_with_report(&mut e, &worker, &id(&etl, "load"));
    assert_eq!(
        (
            admission.generation.failure_text,
            admission.generation.resources
        ),
        (FailureText::Class, true)
    );
    assert_eq!(record["generate"]["generation"], json!(2));
    assert_eq!(
        stored(&report).failure_message.as_deref(),
        Some("ValueError")
    );
}

/// PC-09 exports: a flow with `history.export: false` is left out of
/// history export on every backend: its outcomes are never reserved, its
/// finished runs never batched, the pending probes do not count them, and
/// run retention removes them without waiting for an archive, while
/// another flow's runs keep the guard until they are archived.
pub(super) fn history_leaves_out_a_flow_with_history_export_off<B: Backend>(h: &mut Harness<B>)
where
    B::Store: flow_store_api::read::Sessions,
{
    use crate::retention::{Decision, Reason};
    use flow_store_api::history;
    use flow_store_api::read;
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let desired = Desired {
        project: "sales".into(),
        target: "dev".into(),
        namespace: "deployment".into(),
        flows: vec![
            flow("hr.payroll", "pay", &[("history.export", json!(false))]),
            flow("etl.orders", "load", &[]),
        ],
        policy: crate::eligibility::PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources: vec![
            DesiredResource {
                kind: ResourceKind::Generation,
                name: crate::project::SINGLETON.into(),
                values: super::history::with_destination(),
            },
            DesiredResource {
                kind: ResourceKind::RetentionPolicy,
                name: crate::retention::RUN_RETENTION.into(),
                values: super::history::keep_none(),
            },
        ],
        warnings: Vec::new(),
        on_missing: Default::default(),
        take_ownership: false,
        automations: Vec::new(),
        automation_on_missing: crate::project::OnMissing::Retire,
        partitions: Default::default(),
    };
    let plan = e.plan_project(&desired).unwrap();
    e.apply_project(&plan.document, Some("ci"), None).unwrap();
    let hr = e.submit_flow("hr.payroll", &request("hr-1")).unwrap();
    let etl = e.submit_flow("etl.orders", &request("etl-1")).unwrap();
    for (run, task) in [(&hr, "pay"), (&etl, "load")] {
        let admission = admit(&mut e, &worker, &id(run, task));
        e.complete(&succeed(&admission, &format!("commit-{}", run.run)))
            .unwrap();
    }
    drain(&mut e);
    let explained = |e: &mut E<B>, run: &str| {
        let mut report = e.explain_retention(Some(run), None, 1).unwrap().unwrap();
        report.runs.remove(0).decision
    };
    assert!(matches!(explained(&mut e, "hr-1"), Decision::Due(_)));
    assert!(
        matches!(explained(&mut e, "etl-1"), Decision::Kept(reasons) if reasons.contains(&Reason::UnexportedHistory))
    );

    let excluded = vec!["hr.payroll".to_owned()];
    let mut store = h.connect();
    let pending = |store: &mut B::Store, excluded: &[String]| {
        read::session(store, Intent::Read, |s| {
            Ok((
                history::pending_outcomes(s, excluded)?,
                read::pending_history(s, excluded)?,
            ))
        })
        .unwrap()
    };
    assert_eq!(pending(&mut store, &excluded), (true, 1));
    let batch = read::session(&mut store, Intent::Write, |s| {
        read::reserve_history(s, 10, &excluded)
    })
    .unwrap()
    .expect("etl-1's outcome");
    assert_eq!(
        batch
            .events
            .iter()
            .map(|event| event.invocation.run.as_str())
            .collect::<Vec<_>>(),
        ["etl-1"]
    );
    let mut published = batch.clone();
    published.manifest = Some(flow_model::native_history::ObjectPin {
        path: flow_model::native_history::OutcomeBatch::manifest_path(&batch.batch_id).unwrap(),
        sha256: format!("sha256:{}", "c".repeat(64)),
        size: 200,
    });
    read::session(&mut store, Intent::Write, |s| {
        read::acknowledge_history(s, &published)
    })
    .unwrap();
    // Nothing is pending for the export; hr-1's outcome stays unreserved.
    assert_eq!(pending(&mut store, &excluded), (false, 0));
    assert_eq!(pending(&mut store, &[]), (true, 1));
    let runs = read::session(&mut store, Intent::Write, |s| {
        history::reserve_runs(s, history::MAX_RUNS_BATCH, &excluded)
    })
    .unwrap()
    .expect("etl-1 is archivable");
    assert_eq!(
        runs.members
            .iter()
            .map(|member| member.run.as_str())
            .collect::<Vec<_>>(),
        ["etl-1"]
    );
}
