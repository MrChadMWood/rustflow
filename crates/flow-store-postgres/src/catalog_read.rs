//! Passive exact-run catalog selection over a single native read transaction.
use super::*;
use flow_store::native_task::{
    CatalogAcceptedRun, CatalogAcceptedTask, local_preview::valid_preview_asset_key,
};

const MAX: i64 = 64;

impl PostgresTasks {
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
        validate(
            valid_deployment(deployment)
                && valid_key(run)
                && assets.len() <= 4
                && (assets.is_empty()
                    || run == flow_store::native_task::preview_materialization::RUN)
                && assets.iter().all(|asset| valid_preview_asset_key(asset)),
        )?;
        let mut tx = read_transaction(client)?;
        let captured_at = pin(&mut tx, deployment)?;
        let result = read_at(&mut tx, deployment, run, assets, captured_at)?;
        tx.commit()?;
        Ok(result)
    }
}

fn pin(tx: &mut Transaction<'_>, deployment: &Deployment) -> Result<u64, Error> {
    check_format(tx)?;
    if tx
        .query_opt(
            "SELECT 1 FROM flow_native_v1.deployment
        WHERE singleton AND namespace = $1 AND incarnation = $2 AND active",
            &[&deployment.namespace, &deployment.incarnation],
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
        for (asset, id, commit) in
            preview_materialization::catalog_materializations(tx, deployment, assets)?
        {
            if !tasks.iter().any(|task| {
                task.receipt.completion.commit == commit
                    && task.receipt.completion.status == OutcomeStatus::Succeeded
            }) {
                return Err(Error::Invariant);
            }
            selected.push((asset, id));
        }
    }
    Ok(CatalogAcceptedRun {
        deployment: deployment.clone(),
        captured_at,
        tasks,
        assets: selected,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use flow_model::identity::blob_digest;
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
