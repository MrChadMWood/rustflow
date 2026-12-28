//! Observed schemas on every backend (G-05): an accepted success stores each
//! observed schema once per digest and links every observed output to it
//! with its counts, in its own transaction; `generate.observed-schema:
//! false` (the deployment's, or a flow's override) records none; removing a
//! run removes its links and keeps the schemas.

use super::*;
use crate::generation::GenerationSettings;
use crate::observed::{Field, Observed};
use crate::project::{Desired, DesiredFlow, DesiredResource, Value as Setting};
use serde_json::{Value as Json, json};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "an_accepted_success_stores_each_observed_schema_once_per_digest",
            records,
        ),
        (
            "observed_schema_false_in_the_deployment_or_a_flow_override_records_none",
            disabled,
        ),
        (
            "removing_a_run_removes_its_output_schemas_and_keeps_the_schemas",
            retention,
        ),
    ]
}

fn field(name: &str, data_type: &str) -> Field {
    Field {
        name: name.into(),
        data_type: data_type.into(),
        nullable: true,
        fields: Vec::new(),
    }
}

fn orders(amount: &str, rows: i64) -> Observed {
    Observed::Arrow {
        fields: vec![field("order_id", "int64"), field("amount", amount)],
        rows,
    }
}

/// `return` an Arrow table, `matrix` an npy array, `note` a JSON value with
/// no observation.
fn plan() -> PlanSpec {
    let mut spec = task("load");
    spec.outputs = ["matrix", "note", "return"]
        .iter()
        .map(|slot| SlotContract {
            slot: (*slot).into(),
            codec_contract: codec(),
            required: true,
            keyed: false,
        })
        .collect();
    plan_of(vec![spec])
}

fn envelope(admission: &Admission, commit: &str, table: Observed) -> Envelope {
    let mut envelope = succeed(admission, commit);
    let matrix = Observed::Npy {
        dtype: "<f8".into(),
        shape: vec![2, 3],
    };
    envelope.outputs = vec![
        Output::inline("return", &codec(), *b"table").with_observed(Some(table)),
        Output::inline("matrix", &codec(), *b"matrix").with_observed(Some(matrix)),
        Output::inline("note", &codec(), *b"{\"a\":1}"),
    ];
    envelope
}

/// `(slot, digest, format, rows, shape)` of an acceptance's links.
type Link = (String, String, String, Option<i64>, Option<String>);

fn links<S: Store>(e: &mut Engine<S>, commit: &str) -> Vec<Link> {
    e.output_schemas(commit)
        .unwrap()
        .into_iter()
        .map(|(link, schema)| {
            assert_eq!(link.schema, schema.digest);
            assert_eq!(link.commit, commit);
            (
                link.slot,
                schema.digest,
                schema.format,
                link.rows,
                link.shape,
            )
        })
        .collect()
}

fn complete_load<S: Store>(e: &mut Engine<S>, worker: &str, run: &str, table: Observed) {
    let submitted = e.submit(&plan(), &request(run)).unwrap();
    let admission = admit(e, worker, &id(&submitted, "load"));
    let envelope = envelope(&admission, &format!("{run}-load"), table);
    let receipt = e.complete(&envelope).unwrap();
    // A replay returns the same receipt and stores nothing twice.
    assert_eq!(e.complete(&envelope).unwrap(), receipt);
    drain(e);
}

fn records<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    complete_load(&mut e, &worker, "r1", orders("int64", 3));
    complete_load(&mut e, &worker, "r2", orders("int64", 5));
    complete_load(&mut e, &worker, "r3", orders("double", 5));
    let (v1, v2) = (orders("int64", 0).digest(), orders("double", 0).digest());
    assert_ne!(v1, v2);
    let npy = Observed::Npy {
        dtype: "<f8".into(),
        shape: Vec::new(),
    }
    .digest();
    let expect = |digest: &str, rows| -> Vec<Link> {
        vec![
            (
                "matrix".into(),
                npy.clone(),
                "npy/1".into(),
                None,
                Some("[2,3]".into()),
            ),
            (
                "return".into(),
                digest.into(),
                "arrow/1".into(),
                Some(rows),
                None,
            ),
        ]
    };
    // More rows keep the digest; a changed column type gets another. The
    // JSON output has none.
    assert_eq!(links(&mut e, "r1-load"), expect(&v1, 3));
    assert_eq!(links(&mut e, "r2-load"), expect(&v1, 5));
    assert_eq!(links(&mut e, "r3-load"), expect(&v2, 5));
    let [(_, schema)] = <[_; 1]>::try_from(
        e.output_schemas("r3-load")
            .unwrap()
            .into_iter()
            .filter(|(link, _)| link.slot == "return")
            .collect::<Vec<_>>(),
    )
    .unwrap();
    assert_eq!(schema.body, orders("double", 5).body());
    // A success without observations, and a failure, record none.
    let run = e
        .submit(&plan_of(vec![task("t")]), &request("plain"))
        .unwrap();
    let admission = admit(&mut e, &worker, &id(&run, "t"));
    e.complete(&succeed(&admission, "plain-t")).unwrap();
    assert!(links(&mut e, "plain-t").is_empty());
}

fn setting(path: &str, value: Json) -> Setting {
    Setting {
        path: path.into(),
        value,
        origin: "explicit".into(),
        source: "rflow_project.yml:5".into(),
    }
}

fn apply<S: Store>(e: &mut Engine<S>, generation: Vec<Setting>, overrides: &[(&str, bool)]) {
    let flows = ["etl.orders", "hr.payroll"]
        .iter()
        .map(|name| {
            let mut values = vec![setting("file", json!(format!("flows/{name}.py")))];
            if let Some((_, on)) = overrides.iter().find(|(flow, _)| flow == name) {
                values.push(setting("generate.observed-schema", json!(on)));
            }
            DesiredFlow {
                name: (*name).into(),
                plan: plan(),
                values,
            }
        })
        .collect();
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

/// Run `flow` once and return its admission's settings and its links.
fn run_flow<S: Store>(
    e: &mut Engine<S>,
    worker: &str,
    flow: &str,
    run: &str,
) -> (GenerationSettings, Vec<Link>) {
    let submitted = e.submit_flow(flow, &request(run)).unwrap();
    let admission = admit(e, worker, &id(&submitted, "load"));
    let commit = format!("{run}-load");
    // What a worker that ignored the setting would send.
    e.complete(&envelope(&admission, &commit, orders("int64", 1)))
        .unwrap();
    let placement = e
        .run_page(run, None, 10)
        .unwrap()
        .tasks
        .remove(0)
        .1
        .unwrap()
        .placement;
    assert_eq!(
        GenerationSettings::of_record(&placement),
        admission.generation
    );
    (admission.generation, links(e, &commit))
}

fn disabled<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    // A flow override turns it off for that flow only; one that would turn
    // it on enables nothing.
    apply(&mut e, Vec::new(), &[("hr.payroll", false)]);
    let (hr, hr_links) = run_flow(&mut e, &worker, "hr.payroll", "hr-1");
    assert!(!hr.observed_schema && hr_links.is_empty(), "{hr_links:?}");
    let (etl, etl_links) = run_flow(&mut e, &worker, "etl.orders", "etl-1");
    assert!(etl.observed_schema && etl_links.len() == 2, "{etl_links:?}");
    apply(
        &mut e,
        vec![setting("observed-schema", json!(false))],
        &[("etl.orders", true)],
    );
    for (flow, run) in [("etl.orders", "etl-2"), ("hr.payroll", "hr-2")] {
        let (settings, found) = run_flow(&mut e, &worker, flow, run);
        assert!(
            !settings.observed_schema && found.is_empty(),
            "{flow}: {found:?}"
        );
    }
}

fn retention<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    for run in ["old", "new"] {
        complete_load(&mut e, &worker, run, orders("int64", 2));
        h.controls.advance(SLACK);
    }
    let desired = Desired {
        project: "retained".into(),
        target: "prod".into(),
        namespace: "deployment".into(),
        flows: Vec::new(),
        policy: crate::eligibility::PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources: vec![DesiredResource {
            kind: ResourceKind::RetentionPolicy,
            name: "runs".into(),
            values: vec![setting("keep-last", json!(1))],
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
    let kind = MaintenanceKind::RetentionRuns;
    h.controls
        .advance(e.maintenance_settings().interval_ms(kind));
    let mut removed = Vec::new();
    while let Some(claim) = e.claim_maintenance(&worker, &[kind], LEASE).unwrap() {
        let step = e.complete_maintenance(&claim.fence).unwrap();
        removed.extend(step.items);
        if !step.more {
            break;
        }
    }
    assert_eq!(removed, ["old"]);
    assert!(links(&mut e, "old-load").is_empty());
    // The shared schema row outlives the run that first stored it.
    let kept = links(&mut e, "new-load");
    assert_eq!(kept.len(), 2);
    assert_eq!(kept[1].1, orders("int64", 0).digest());
    let mut store = h.connect();
    let mut tx = store.begin(Intent::Read).unwrap();
    assert!(tx.load_run_extent("old").unwrap().is_empty());
    assert!(
        tx.load_run_extent("new")
            .unwrap()
            .iter()
            .any(|(table, _)| *table == RunTable::OutputSchema)
    );
}
