// One privately staged Definition, ordinary plan and native attempt.

use flow_store::native_artifacts::unbounded_deadline;
use super::*;
use flow_model::native_task::{Fence, Receipt, valid_digest};
use flow_store::native_task::SqliteTaskStore;
use serde::Deserialize;
use std::{
    fs::{self, DirBuilder, OpenOptions},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    process::{Command, Output},
};

const DOMAIN: &[u8] = b"rustflow/local/ordinary-config-definition/v1\0";
const PYTHON: &str = "/usr/bin/python3.14";

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let path =
            std::env::temp_dir().join(format!("rf-definition-worker-{}", std::process::id()));
        DirBuilder::new().mode(0o700).create(&path).unwrap();
        Self(path.canonicalize().unwrap())
    }

    fn helper(&self, mode: &str) -> Output {
        let script = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/installed/_ordinary_definition_provenance.py");
        Command::new(PYTHON)
            .env_clear()
            .args(["-I", "-B"])
            .arg(script)
            .arg(mode)
            .arg(&self.0)
            .current_dir(&self.0)
            .output()
            .unwrap()
    }

    fn measure(&self) -> Result<String> {
        let output = self.helper("measure");
        let digest = std::str::from_utf8(&output.stdout)
            .map_err(|_| Error::Contract)?
            .trim_end_matches('\n');
        if !output.status.success() || !valid_digest(digest) {
            return Err(Error::Contract);
        }
        Ok(digest.to_owned())
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

struct BoundPlan {
    definition: String,
    plan_bytes: String,
    plan: Plan,
}

impl BoundPlan {
    // Both retained operands came from the trusted source-side projection,
    // not from the submitter. A footer alone does not check a plan.
    fn bind(definition: &[u8], retained: &[u8], offered: &[u8]) -> Result<Self> {
        if retained != offered {
            return Err(Error::Contract);
        }
        let plan = Plan::read(retained)?;
        let definition = blob_digest(&[DOMAIN, definition].concat());
        if !plan.source.ends_with(&format!(
            "\n# RustFlow ordinary config Definition v1: {definition}\n"
        )) || plan.placement.is_some()
            || !plan.has_objects()
        {
            return Err(Error::Contract);
        }
        Ok(Self {
            definition,
            plan_bytes: blob_digest(retained),
            plan,
        })
    }
}

// Private owner evidence, written once before launch. Not a deployed schema,
// authenticated submission protocol, or replacement for the native receipt.
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Association {
    definition: String,
    plan_bytes: String,
    runtime: String,
    fence: Fence,
}

impl Association {
    fn bind(
        store: &mut SqliteTaskStore,
        bound: &BoundPlan,
        worker: (&str, &str), // registered incarnation and approved runtime
        scratch: &Scratch,
        claim: &mut Admission,
        graph: &Graph<'_>,
    ) -> Result<Self> {
        let (incarnation, runtime) = worker;
        if claim.fence.worker_incarnation != incarnation
            || &claim.fence.deployment != store.deployment()
            || claim.fence.epoch != 1
            || claim.fence.invocation.revision != bound.plan.digest()?
            || claim.fence.invocation.task != "configuration"
            || scratch.measure()? != runtime
        {
            return Err(Error::Contract);
        }
        let entry = &graph.entries[graph.by_name["configuration"]];
        check_claim(entry, claim)?;
        store.verify_local_object_plan(&graph.submissions(), graph.objects.as_ref().unwrap())?;
        // Native checks the complete live fence, not a label or a constructed
        // digest. An identical registration label does not grant this fence.
        claim.lease_until_ms = store.renew(&claim.fence, child::LEASE_MS)?;
        Ok(Self {
            definition: bound.definition.clone(),
            plan_bytes: bound.plan_bytes.clone(),
            runtime: runtime.into(),
            fence: claim.fence.clone(),
        })
    }

    fn commit(&self) -> String {
        format!("local:{}", self.fence.attempt)
    }

    fn replay(&self, reader: &SqliteTaskStore) -> Result<Receipt> {
        let receipt = reader.lookup(&self.commit())?.ok_or(Error::Native)?;
        if receipt.completion.fence != self.fence
            || receipt.completion.status != OutcomeStatus::Succeeded
        {
            return Err(Error::Native);
        }
        Ok(receipt)
    }
}

#[test]
#[ignore = "offline private fixture: fixed /usr/bin/python3.14 and private on-disk CAS"]
fn exact_definition_worker_and_original_receipt() {
    let scratch = Scratch::new();
    let root = &scratch.0;
    let setup = scratch.helper("stage");
    assert!(
        setup.status.success(),
        "{}",
        String::from_utf8_lossy(&setup.stderr)
    );
    let definition = fs::read(root.join("definition.json")).unwrap();
    let plan = |name| fs::read(root.join(format!("{name}.plan"))).unwrap();
    let original = plan("original");
    let bound = BoundPlan::bind(&definition, &original, &original).unwrap();
    let graph = Graph::new(&bound.plan).unwrap();
    let entry = &graph.entries[graph.by_name["configuration"]];
    assert!(entry.predecessors.is_empty());
    assert_eq!(graph.entries.len(), 2);
    let db = root.join("run.sqlite");
    let mut store = SqliteTaskStore::initialize(&db, NAMESPACE).unwrap();
    let cas_root = root.join("cas");
    DirBuilder::new().mode(0o700).create(&cas_root).unwrap();
    let cas = LocalArtifacts::initialize(&cas_root, NAMESPACE).unwrap();
    let objects = graph.objects.as_ref().unwrap();
    store
        .submit_local_object_plan(&graph.submissions(), objects)
        .unwrap();

    // The fixture owner measures the closed, approved worker code before
    // authorizing that registration. Check a real same-path code replacement.
    let runtime = scratch.measure().unwrap();
    let worker = store.register_worker("definition-worker").unwrap();
    let started = Instant::now();
    let mut claim = store
        .claim(&entry.invocation.id, &worker, child::LEASE_MS)
        .unwrap()
        .unwrap();
    let code = root.join("worker/lib/python3.14/site-packages/rflow/_local_worker.py");
    let checked_code = fs::read(&code).unwrap();
    fs::write(&code, [&checked_code[..], b"\n# replaced\n"].concat()).unwrap();
    assert!(matches!(
        Association::bind(
            &mut store,
            &bound,
            (&worker, &runtime),
            &scratch,
            &mut claim,
            &graph
        ),
        Err(Error::Contract)
    ));
    fs::write(&code, checked_code).unwrap();
    let wrong_worker = store.register_worker("other-definition-worker").unwrap();
    assert!(matches!(
        Association::bind(
            &mut store,
            &bound,
            (&wrong_worker, &runtime),
            &scratch,
            &mut claim,
            &graph,
        ),
        Err(Error::Contract)
    ));
    let mut wrong_attempt = claim.clone();
    wrong_attempt.fence.attempt.push('x');
    assert!(matches!(
        Association::bind(
            &mut store,
            &bound,
            (&worker, &runtime),
            &scratch,
            &mut wrong_attempt,
            &graph,
        ),
        Err(Error::CompletionStale)
    ));
    assert!(store.pending_outcomes(2).unwrap().is_empty());
    let association = Association::bind(
        &mut store,
        &bound,
        (&worker, &runtime),
        &scratch,
        &mut claim,
        &graph,
    )
    .unwrap();
    let owner_record = root.join("original-attempt.json");
    let mut evidence = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&owner_record)
        .unwrap();
    serde_json::to_writer(&mut evidence, &association).unwrap();
    evidence.sync_all().unwrap();
    drop(evidence);

    let python = root.join("worker/bin/python");
    let AttemptResult::Finished(value @ ReturnValue::Artifact(_), Some(limit)) = execute(
        &store,
        child::Launch::Direct(&python),
        entry,
        &claim,
        Preparation::Legacy(started),
        Some(&cas),
        Some(objects),
    )
    .unwrap() else {
        panic!("ordinary worker did not produce the checked JSON v1 result");
    };
    finish(
        &mut store,
        &claim,
        Some(value),
        None,
        Some(&cas),
        Some(limit),
        Publication::Legacy(started),
    )
    .unwrap();
    let original_receipt = association.replay(&store).unwrap();
    assert_eq!(original_receipt.completion.fence, claim.fence);
    let bundle = store.lookup_bundle(&association.commit()).unwrap().unwrap();
    assert_eq!(original_receipt.completion.outcome, bundle.outcome_digest());
    let bytes = cas
        .read_verified(
            object_reference(&bundle).unwrap(),
            limit,
            unbounded_deadline(),
        )
        .unwrap();
    let result: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        result,
        serde_json::json!({
            "enabled": false, "count": -9007199254740993_i64, "label": "Line \"1\" \\\nCafe\u{301}"
        })
    );
    drop(cas);
    drop(store);

    // Refuse valid but changed authority before any new registration/claim,
    // both at the private byte boundary and against the native graph pins.
    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    reader
        .verify_local_object_plan(&graph.submissions(), objects)
        .unwrap();
    for name in ["config", "implementation", "unmarked"] {
        let changed = plan(name);
        assert!(BoundPlan::bind(&definition, &original, &changed).is_err());
        let plan = Plan::read(changed.as_slice()).unwrap();
        let changed = Graph::new(&plan).unwrap();
        assert!(reader.verify_local_object_plan(
            &changed.submissions(), changed.objects.as_ref().unwrap(),
        ).is_err());
    }
    fs::remove_dir_all(root.join("worker")).unwrap();
    fs::remove_dir_all(&cas_root).unwrap();
    fs::remove_file(root.join("definition.json")).unwrap();
    for name in ["original", "config", "implementation", "unmarked"] {
        fs::remove_file(root.join(format!("{name}.plan"))).unwrap();
    }
    drop(graph);
    drop(bound);
    drop(reader);
    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    let mut reopened: Association =
        serde_json::from_slice(&fs::read(owner_record).unwrap()).unwrap();
    assert_eq!(reopened, association);
    assert_eq!(reopened.replay(&reader).unwrap(), original_receipt);
    reopened.fence.worker_incarnation = wrong_worker;
    assert!(reopened.replay(&reader).is_err());
    assert_eq!(reader.pending_outcomes(2).unwrap(), [association.commit()]);
    let [producer, consumer]: [_; 2] = reader
        .local_preview_snapshot()
        .unwrap()
        .try_into()
        .ok()
        .unwrap();
    assert_eq!(
        (producer.name.as_str(), consumer.name.as_str()),
        ("configuration", "consume")
    );
    assert!(matches!(producer.state, TaskState::ObjectSucceeded { .. }));
    assert!(matches!(consumer.state, TaskState::Queued));
}
