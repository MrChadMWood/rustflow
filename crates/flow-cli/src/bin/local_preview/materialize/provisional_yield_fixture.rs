//! P07: run the real worker and native consumer; only iteration is test-only.

use super::*;
use flow_store::native_task::preview_materialization::RUN;
use serde_json::json;
use std::{env, fs, os::unix::fs::DirBuilderExt};

const SOURCE: &str = include_str!("provisional_yield.py");

fn plan(source: &str) -> Plan {
    Plan::read_materialization(
        json!({
            "version": 1, "source": source, "artifacts": true,
            "tasks": [
                {"name": "producer", "inputs": {}, "assets": ["ns:a", "ns:b"]},
                {"name": "follower", "inputs": {}, "after": ["producer"]},
            ],
        })
        .to_string()
        .as_bytes(),
    )
    .unwrap()
}

#[test]
#[ignore = "requires P07_PYTHON (isolated source SDK) and P07_ROOT (fresh private disk directory)"]
fn provisional_yield_reaches_only_the_existing_terminal_transition() {
    let python = PathBuf::from(env::var_os("P07_PYTHON").expect("P07_PYTHON"));
    let root = fs::canonicalize(env::var_os("P07_ROOT").expect("P07_ROOT")).unwrap();
    assert!(python.is_absolute());

    let second = format!("buffered ns:b {}", MAX_ARTIFACT_BYTES - 1);
    let first = "buffered ns:a 1";
    let pre_terminal = "nothing accepted before terminal";
    let exhausted = "normally exhausted";
    for (mode, trace) in [
        (
            "raises",
            vec![first, &second, pre_terminal, "raise after both yields"],
        ),
        ("duplicate", vec![first, "duplicate refused"]),
        ("overflow", vec![first, "bound refused"]),
        ("incomplete", vec![first, pre_terminal, exhausted]),
        ("success", vec![first, &second, pre_terminal, exhausted]),
    ] {
        let dir = root.join(mode);
        let db = dir.join("tasks.sqlite");
        let cas_root = dir.join("cas");
        fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
        fs::DirBuilder::new().mode(0o700).create(&cas_root).unwrap();
        let cas = initialize_cas(&cas_root).unwrap();
        let source = SOURCE.replace(
            "\"FIXTURE_ROOT\"",
            &json!(dir.to_str().unwrap()).to_string(),
        );
        let declared = plan(&source);
        if mode == "raises" {
            let direct = plan(&source.replace("return collect(yields())", "yield from yields()"));
            assert!(matches!(
                child::verify_declarations(&python, &direct),
                Err(Error::Contract)
            ));
            assert!(!dir.join("trace").exists());
        }
        child::verify_declarations(&python, &declared).unwrap();
        let (_, producer, followers) = materialization_order(&declared).unwrap();
        let publication = PreviewMaterialization::new_batch(
            &producer.name,
            &declared.digest().unwrap(),
            &producer.assets,
        )
        .unwrap();
        let [follower] = followers.as_slice() else {
            panic!("fixture follower missing")
        };
        let downstream = publication.follower(&follower.name);
        let mut writer = store::initialize_sqlite(&db).unwrap();
        writer
            .submit_preview_materialization_dag(
                &publication,
                &[(follower.name.clone(), follower.predecessors())],
            )
            .unwrap();
        let worker = writer.register_worker("p07-fixture").unwrap();
        assert!(
            writer
                .claim(&downstream.id, &worker, child::LEASE_MS)
                .unwrap()
                .is_none()
        );

        let completion = publish(
            &mut writer,
            &worker,
            &publication,
            &cas,
            &declared,
            &python,
            false,
        )
        .unwrap_or_else(|err| panic!("{mode}: {err:?}"));
        drop(writer);
        assert_eq!(
            fs::read_to_string(dir.join("trace"))
                .unwrap()
                .lines()
                .collect::<Vec<_>>(),
            trace,
            "{mode}"
        );

        // Reopen after the full child exchange and fenced transition. A trace is
        // execution evidence only; the durable native state decides acceptance.
        let reader = store::open_sqlite_read_only(&db).unwrap();
        let commit = &completion.commit;
        let receipt = reader.lookup(commit).unwrap().unwrap();
        assert_eq!(receipt.completion, completion);
        assert_eq!(completion.fence.invocation, publication.invocation.id);
        assert_eq!(reader.pending_outcomes(10).unwrap(), [commit.as_str()]);
        assert!(reader.checks(commit).unwrap().is_empty());
        let cut = reader.read_accepted_catalog_run(RUN, &[]).unwrap();
        let [parent] = cut.tasks.as_slice() else {
            panic!("expected just the producer receipt")
        };
        assert_eq!(parent.receipt, receipt);
        let status = if mode == "success" {
            "accepted success"
        } else {
            "accepted failure"
        };
        assert_eq!(
            parent.attempts,
            [(completion.fence.attempt.clone(), status.to_owned())]
        );
        let materializations = reader.materializations(commit).unwrap();
        let bundle = reader.lookup_bundle(commit).unwrap();
        let mut writer = SqliteTaskStore::open(&db).unwrap();
        if mode != "success" {
            assert_eq!(completion.status, OutcomeStatus::Failed, "{mode}");
            assert_eq!(completion.outcome, failed_outcome());
            assert!(materializations.is_empty() && bundle.is_none(), "{mode}");
            for asset in publication.assets() {
                let report = reader.inspect_preview_materialization(asset).unwrap();
                assert_eq!(report.status, "failed");
                assert!(report.materialization.is_none() && report.materializations.is_none());
            }
            assert_eq!(
                fs::read_dir(cas_root.join(NAMESPACE)).unwrap().count(),
                0,
                "{mode}"
            );
            assert!(
                writer
                    .claim(&downstream.id, &worker, child::LEASE_MS)
                    .unwrap()
                    .is_none()
            );
            continue;
        }

        assert_eq!(completion.status, OutcomeStatus::Succeeded);
        let bundle = bundle.unwrap();
        assert_eq!(bundle.outcome_digest(), completion.outcome);
        // Exact declaration bindings, full immutable references and payloads,
        // not just success or a count of some outputs.
        let mut references = BTreeMap::new();
        assert_eq!(materializations.len(), 2);
        for (asset, bytes) in [
            ("ns:a", vec![b'a']),
            ("ns:b", vec![b'b'; (MAX_ARTIFACT_BYTES - 1) as usize]),
        ] {
            let inspected = reader.inspect_preview_materialization(asset).unwrap();
            assert_eq!(inspected.status, "succeeded");
            let outputs = inspected.materializations.unwrap();
            assert_eq!(outputs.len(), 2);
            let report = &outputs[asset];
            let row = materializations
                .iter()
                .find(|row| row.id == report.id)
                .unwrap();
            assert_eq!(row.commit, *commit);
            assert_eq!(
                cas.read_verified(
                    &row.artifact,
                    MAX_ARTIFACT_BYTES,
                    Instant::now() + Duration::from_secs(5)
                )
                .unwrap(),
                bytes
            );
            references.insert(asset.to_owned(), row.artifact.clone());
        }
        assert_eq!(bundle, publication.bundle_batch(references).unwrap());
        assert!(matches!(
            run_ordinary(
                &mut writer,
                &worker,
                &publication,
                follower,
                &declared,
                &python,
                None
            )
            .unwrap(),
            FollowerOutcome::Succeeded {
                value: Scalar::Bool(false)
            }
        ));
        assert_eq!(
            fs::read_to_string(dir.join("trace"))
                .unwrap()
                .lines()
                .last(),
            Some("follower ran")
        );
        let cut = reader.read_accepted_catalog_run(RUN, &[]).unwrap();
        let child = cut
            .tasks
            .iter()
            .find(|row| row.receipt.completion.fence.invocation == downstream.id)
            .unwrap();
        assert_eq!(child.receipt.completion.status, OutcomeStatus::Succeeded);
        assert_eq!(child.attempts.len(), 1);
    }
}
